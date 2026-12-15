//! The coordinator's side of steered scans: the ledger of which pieces each task holds, the
//! tail of pieces it holds back, and the requests of the workers, which it answers from the tail
//! or with pieces it asks other workers to give up.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::datasource::listing::PartitionedFile;
use lakeserve_mesh::proto::{
    ErrorMessage, OwnedRange, ScanProgress, SteeredScan, WorkGrant, WorkRelease, WorkReleased,
    WorkRequest,
};
use lakeserve_mesh::{Frame, FrameKind, MeshError, RequestSink, StreamSender};
use prost::Message;
use tokio::sync::Notify;

use super::files::{PieceKey, bytes, encode_grant};
use super::model::{
    Access, Asker, MIN_RATE, Priors, Slots, Speed, could_gain, give_away, may_release,
};
use super::{STEERING, SteeringCounters};
use crate::cluster::Cluster;
use crate::locality::{RangeRead, worker_bit};

/// How long a request waits at the coordinator before it is answered with nothing, for the
/// worker to ask again with what it measured since.
const PARKED: Duration = Duration::from_millis(250);

/// How often a waiting request looks again for pieces to move, at first and at most: the wait
/// doubles while nothing changes.
const FIRST_LOOK: Duration = Duration::from_millis(2);
const LAST_LOOK: Duration = Duration::from_millis(100);

/// How long a request waits for a worker it asked to give up pieces before it looks elsewhere;
/// the answer, whenever it comes, goes to the tail.
const RELEASE_WAIT: Duration = Duration::from_millis(50);

/// A worker that took no piece for this long, while one that asks for more is idle, counts as
/// taking none of what it holds: as one whose output nobody reads, whose streams wait for it.
const STALLED: Duration = Duration::from_secs(2);

/// How long what a task reported rules out asking it to give up pieces, at most. A worker tells
/// its task's progress again once its queue would end later than it told, by more than the
/// coordinator allows for, so a report holds until a newer comes; this only bounds what a lost
/// report would cost.
const REPORT_TRUSTED: Duration = Duration::from_millis(500);

/// Give both readers the same window that a worker uses to measure its rate.
const RATE_WINDOW: Duration = Duration::from_micros(super::model::MIN_MEASURED_US);

/// The round trip of a release, until one is measured.
const PRIOR_LATENCY_US: f64 = 1_000.0;

/// The brokers of the steered scans running, by query and scan.
type ByScan = HashMap<(Arc<str>, u32), Weak<ScanBroker>>;

/// The steered scans of this coordinator's queries, by query and scan.
#[derive(Debug, Default)]
pub(crate) struct Brokers {
    brokers: Mutex<ByScan>,
    next_scan: AtomicU32,
}

impl Brokers {
    fn brokers(&self) -> MutexGuard<'_, ByScan> {
        self.brokers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// An id for a scan, unique among this coordinator's.
    pub(crate) fn next_scan(&self) -> u32 {
        self.next_scan.fetch_add(1, Ordering::Relaxed)
    }

    fn register(&self, broker: &Arc<ScanBroker>) {
        let mut brokers = self.brokers();
        brokers.retain(|_, broker| broker.strong_count() > 0);
        brokers.insert(
            (Arc::clone(&broker.query), broker.scan),
            Arc::downgrade(broker),
        );
    }

    fn get(&self, query: &str, scan: u32) -> Option<Arc<ScanBroker>> {
        self.brokers()
            .get(&(Arc::from(query), scan))
            .and_then(Weak::upgrade)
    }

    /// What the coordinator does with the workers' requests for more pieces.
    pub(crate) fn sink(self: &Arc<Self>) -> RequestSink {
        let brokers = Arc::downgrade(self);
        Arc::new(move |worker: &str, frame: Frame, sender: StreamSender| {
            let brokers = brokers.clone();
            let worker = worker.to_string();
            tokio::spawn(async move {
                let answer = match frame.decode_message::<WorkRequest>() {
                    Ok(request) => answer(&brokers, request).await,
                    Err(e) => Err(DataFusionError::External(Box::new(e))),
                };
                let sent = match answer {
                    Ok(grant) => send_one(sender, grant.encode_to_vec().into()).await,
                    Err(e) => {
                        log::warn!("cannot answer a request for pieces of worker {worker}: {e}");
                        sender
                            .fail(ErrorMessage {
                                message: e.to_string(),
                                ..Default::default()
                            })
                            .await
                    }
                };
                if let Err(e) = sent {
                    log::debug!("cannot answer worker {worker}: {e}");
                }
            });
        })
    }
}

async fn send_one(mut sender: StreamSender, message: Bytes) -> Result<(), MeshError> {
    sender.send(message).await?;
    sender.finish().await
}

/// What a task of a steered scan holds at planning.
#[derive(Debug)]
pub(crate) struct PlannedTask {
    pub(crate) worker: String,
    pub(crate) streams: usize,
    /// The pieces in its plan.
    pub(crate) up_front: Vec<PartitionedFile>,
    /// Its tail: the pieces the coordinator holds back for it.
    pub(crate) tail: Vec<PartitionedFile>,
}

/// A steered scan of a query, as the coordinator sees it.
#[derive(Debug)]
pub(crate) struct ScanBroker {
    cluster: Cluster,
    query: Arc<str>,
    scan: u32,
    /// The object store of the scan's files.
    store: String,
    priors: Priors,
    /// The file range each piece reads, and its owner.
    reads: HashMap<PieceKey, PieceRange>,
    any_local: u64,
    any_peer: bool,
    state: Mutex<BrokerState>,
    /// Wakes the requests waiting for pieces when the tail or a task changes.
    changed: Arc<Notify>,
}

#[derive(Debug)]
struct BrokerState {
    /// Every piece of the scan.
    pieces: HashMap<PieceKey, PartitionedFile>,
    tasks: Vec<TaskLedger>,
    tail: Vec<TailPiece>,
    /// The releases asked for and not answered, by id.
    releasing: HashMap<u64, Release>,
    next_release: u64,
    /// The round trip of a release, measured.
    latency_us: f64,
    /// Why the scan failed: a worker gave up pieces that the coordinator could not tell.
    failed: Option<String>,
    /// The pieces of each task's tail as planned.
    #[cfg(test)]
    planned_tail: Vec<usize>,
}

/// A piece the coordinator holds.
#[derive(Debug, Clone)]
struct TailPiece {
    key: PieceKey,
    bytes: u64,
    /// The task whose worker caches it, or that gave it up.
    home: usize,
    /// The task whose request it was given up for, which takes it first, for a while.
    reserved: Option<usize>,
    /// When it was given up.
    since: Instant,
}

/// A release asked of a task for another.
#[derive(Debug, Clone, Copy)]
struct Release {
    victim: usize,
    instance: u32,
    thief: usize,
    sent: Instant,
}

/// What the coordinator knows of a task of the scan.
#[derive(Debug)]
struct TaskLedger {
    /// The worker that runs the task's current run.
    worker: String,
    /// The task's run: a rerun is one more. A request or answer of an earlier run is stale.
    instance: u32,
    streams: usize,
    /// The pieces in the task's plan.
    initial: HashSet<PieceKey>,
    /// The pieces the task holds: the initial ones, less those it gave up, with those given to
    /// it.
    held: HashSet<PieceKey>,
    /// When the current run started, if it did.
    started: Option<Instant>,
    /// What the task last reported, and when.
    reported: Option<(ScanProgress, Instant)>,
    /// When its streams last took a piece, as far as reports tell.
    moved: Instant,
    /// Whether it was told that no more pieces come.
    done: bool,
    /// Whether its scan ended before it was told so, as when its rows were no longer needed:
    /// what it held counts as read.
    ended: bool,
    /// Whether the gather asked for its output: a task whose output nobody asked for may never
    /// start, and no request waits for it.
    expected: bool,
    /// When the task was first expected.
    expected_at: Option<Instant>,
    /// The release asked of it and not answered.
    releasing: Option<u64>,
    /// When it last gave up nothing, and how many times in a row: it is asked again only after
    /// a wait that doubles each time.
    refused: Option<(Instant, u32)>,
}

impl TaskLedger {
    fn current(&self, instance: u32) -> bool {
        self.instance == instance && self.started.is_some()
    }

    fn held_bytes(&self, pieces: &HashMap<PieceKey, PartitionedFile>) -> u64 {
        self.held
            .iter()
            .filter_map(|key| pieces.get(key))
            .map(bytes)
            .sum()
    }

    /// What it reported, with the times in it from now.
    /// Notes what the task reported, unless it already heard a later report of the same run;
    /// returns whether its queue just ran out.
    fn note(&mut self, progress: &ScanProgress, now: Instant) -> bool {
        if self.knows_later(progress) {
            return false;
        }
        let moved = self
            .reported
            .as_ref()
            .is_none_or(|(last, _)| last.taken_bytes != progress.taken_bytes);
        if moved {
            self.moved = now;
        }
        self.streams = (progress.streams as usize).max(1);
        let emptied = progress.queued == 0
            && self
                .reported
                .as_ref()
                .is_none_or(|(last, _)| last.queued > 0);
        self.reported = Some((progress.clone(), now));
        emptied
    }

    /// Whether it heard a report of the task's run later than `progress`.
    fn knows_later(&self, progress: &ScanProgress) -> bool {
        self.reported
            .as_ref()
            .is_some_and(|(last, _)| progress.sequence > 0 && last.sequence > progress.sequence)
    }

    fn progress_now(&self, now: Instant) -> Option<ScanProgress> {
        let (progress, at) = self.reported.as_ref()?;
        let elapsed = now.saturating_duration_since(*at).as_micros() as u64;
        let mut progress = progress.clone();
        progress.free_in = progress
            .free_in
            .iter()
            .map(|t| t.saturating_sub(elapsed))
            .collect();
        progress.finish_in = progress.finish_in.saturating_sub(elapsed);
        Some(progress)
    }

    /// Whether it holds no piece that could move: it has none queued, or it is stalled, or no
    /// one asked for its output (it may never start; it reads all it holds if it does).
    fn drained(&self, now: Instant, asker_idle: bool) -> bool {
        if !self.expected || self.ended {
            return true;
        }
        match &self.reported {
            // A task asked for that has not started gives nothing up until it does, and reads
            // all it holds once it does: those that ask wait for it only a while, as its stream
            // may wait for theirs to be read first.
            None => {
                self.started.is_none()
                    && self
                        .expected_at
                        .is_some_and(|at| now.saturating_duration_since(at) >= STALLED)
            }
            Some((progress, _)) => progress.queued == 0 || self.stalled(now, asker_idle),
        }
    }

    /// Whether it took no piece for long, as fresh reports tell, while the asker is idle: as a
    /// task whose output nobody reads now, whose streams wait for that.
    fn stalled(&self, now: Instant, asker_idle: bool) -> bool {
        asker_idle
            && self.started.is_some()
            && self
                .reported
                .as_ref()
                .is_some_and(|(_, at)| now.saturating_duration_since(*at) < 2 * LAST_LOOK)
            && now.saturating_duration_since(self.moved) > STALLED
    }

    /// A task reports once it has a measured rate. Until then, a large queue valued
    /// at the prior can look seconds behind even when most of it will be skipped.
    fn awaiting_rate(&self, now: Instant, grace: Duration) -> bool {
        let since = match &self.reported {
            Some((progress, _)) if progress.measured => return false,
            Some((_, at)) => Some(*at),
            None => self.started,
        };
        since.is_none_or(|at| now.saturating_duration_since(at) < grace)
    }

    /// How long to protect another task's tail while this task asks for work.
    /// A low queue can simply mean this task reported first. A measured reader
    /// with streams waiting for a full sampling window is losing capacity.
    /// Let it compete for pieces still at the coordinator once the home has
    /// also had a sampling window. Its worker's own queue stays protected.
    fn tail_grace(&self, now: Instant) -> Duration {
        if let Some((progress, at)) = &self.reported
            && progress.measured
            && progress.queued == 0
            && progress.waiting > 0
            && now.saturating_duration_since(*at) >= RATE_WINDOW
        {
            RATE_WINDOW
        } else {
            REPORT_TRUSTED
        }
    }

    /// Whether it may be asked to give up pieces now.
    fn may_give(&self, now: Instant) -> bool {
        self.started.is_some()
            && !self.ended
            && self.releasing.is_none()
            && self
                .reported
                .as_ref()
                .is_none_or(|(progress, _)| progress.queued > 0)
            && self.refused.is_none_or(|(at, times)| {
                let wait = FIRST_LOOK.saturating_mul(1 << times.min(6)).min(LAST_LOOK);
                now.saturating_duration_since(at) >= wait
            })
    }
}

/// The range of a file that a piece reads.
#[derive(Debug, Clone)]
pub(crate) struct PieceRange {
    /// The range as the cluster's locality knows ranges: a worker given the piece is recorded as
    /// its reader.
    pub(crate) read: RangeRead,
    /// The bytes the piece reads with the worker that owns them, from whose cache another worker
    /// given the piece reads them; none unless the scan's workers read their peers' caches.
    pub(crate) owned: Option<OwnedRange>,
    pub(crate) previous: Option<String>,
    pub(crate) holders: u64,
}

impl PieceRange {
    fn owner_held(&self) -> bool {
        self.holders != 0
            && self
                .owned
                .as_ref()
                .is_some_and(|range| self.holders & worker_bit(&range.owner) != 0)
    }

    fn access(&self, worker: u64) -> Access {
        Access::for_reader(self.holders, worker, || self.owner_held())
    }
}

/// The answer to a request, as far as the state tells it now.
enum Answer {
    /// The pieces, with the owners of those that other workers own.
    Grant(Vec<PartitionedFile>, Vec<OwnedRange>),
    Done,
    /// Ask the task's worker to give up pieces, with what it is told of the asker.
    Release(u64, String, Box<WorkRelease>),
    Wait,
    /// None now: ask again after a while.
    Later(Duration),
}

/// Which task of which steered scan a task of a gather runs, for the request that starts it.
#[derive(Debug, Clone)]
pub(crate) struct TaskSteering {
    pub(crate) broker: Arc<ScanBroker>,
    pub(crate) task: u32,
    /// The stage of the task's request that scans it: one of its producers, or its own.
    pub(crate) producer: Option<usize>,
}

impl ScanBroker {
    /// The broker of steered scan `scan` of `query`, registered with the cluster for its
    /// workers' requests.
    pub(crate) fn new(
        cluster: &Cluster,
        query: Arc<str>,
        scan: u32,
        store: String,
        priors: Priors,
        planned: Vec<PlannedTask>,
        reads: HashMap<PieceKey, PieceRange>,
    ) -> Arc<Self> {
        let now = Instant::now();
        let mut pieces = HashMap::new();
        let mut tasks = vec![];
        let mut tail = vec![];
        #[cfg(test)]
        let planned_tail: Vec<usize> = planned.iter().map(|task| task.tail.len()).collect();
        for (index, task) in planned.into_iter().enumerate() {
            let initial: HashSet<PieceKey> = task.up_front.iter().map(PieceKey::of).collect();
            for file in task.up_front {
                pieces.insert(PieceKey::of(&file), file);
            }
            for file in task.tail {
                let key = PieceKey::of(&file);
                tail.push(TailPiece {
                    key: key.clone(),
                    bytes: bytes(&file),
                    home: index,
                    reserved: None,
                    since: now,
                });
                pieces.insert(key, file);
            }
            tasks.push(TaskLedger {
                worker: task.worker,
                instance: 0,
                streams: task.streams.max(1),
                held: initial.clone(),
                initial,
                started: None,
                reported: None,
                moved: now,
                done: false,
                ended: false,
                expected: false,
                expected_at: None,
                releasing: None,
                refused: None,
            });
        }
        let broker = Arc::new(Self {
            cluster: cluster.clone(),
            query,
            scan,
            store,
            priors,
            any_local: reads.values().fold(0, |mask, read| mask | read.holders),
            any_peer: reads.values().any(PieceRange::owner_held),
            reads,
            state: Mutex::new(BrokerState {
                pieces,
                tasks,
                tail,
                releasing: HashMap::new(),
                next_release: 0,
                latency_us: PRIOR_LATENCY_US,
                failed: None,
                #[cfg(test)]
                planned_tail,
            }),
            changed: Arc::new(Notify::new()),
        });
        cluster.brokers().register(&broker);
        SteeringCounters::add(&STEERING.scans, 1);
        broker
    }

    pub(crate) fn scan(&self) -> u32 {
        self.scan
    }

    fn state(&self) -> MutexGuard<'_, BrokerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the request that starts a run of `task` on `worker` tells it of the scan: what the
    /// task holds that its plan does not, and what it no longer holds, and the run's instance.
    /// A task that started before, retried after a failure or executed again, runs anew from
    /// what the ledger holds for it; requests of its earlier runs are stale.
    pub(crate) fn start(&self, task: u32, worker: &str) -> Result<SteeredScan> {
        let mut state = self.state();
        let BrokerState { pieces, tasks, .. } = &mut *state;
        let Some(ledger) = tasks.get_mut(task as usize) else {
            return internal_err!("steered scan {} has no task {task}", self.scan);
        };
        if ledger.started.is_some() {
            ledger.instance += 1;
            ledger.reported = None;
            ledger.done = false;
            ledger.ended = false;
            ledger.releasing = None;
            ledger.refused = None;
        }
        ledger.expected = true;
        ledger.expected_at.get_or_insert_with(Instant::now);
        ledger.worker = worker.to_string();
        ledger.started = Some(Instant::now());
        ledger.moved = Instant::now();
        let mut removed: Vec<PieceKey> = ledger.initial.difference(&ledger.held).cloned().collect();
        removed.sort_unstable();
        let mut added: Vec<&PieceKey> = ledger.held.difference(&ledger.initial).collect();
        added.sort_unstable();
        let added: Vec<PartitionedFile> = added
            .into_iter()
            .filter_map(|key| pieces.get(key).cloned())
            .collect();
        // The new worker started none of them.
        let owned = self.given(worker, &added, |_| true);
        let entry = SteeredScan {
            scan: self.scan,
            task,
            peer_reads: self.tells_owners(),
            instance: ledger.instance,
            removed: removed.into_iter().map(PieceKey::released).collect(),
            added: match added.is_empty() {
                true => None,
                false => Some(WorkGrant {
                    owned_ranges: owned,
                    ..encode_grant(&self.store, &added)?
                }),
            },
        };
        drop(state);
        self.changed.notify_waiters();
        Ok(entry)
    }

    /// Whether the workers given pieces are told their owners.
    pub(crate) fn tells_owners(&self) -> bool {
        self.reads.values().any(|range| range.owned.is_some())
    }

    /// Records `worker`, given `files`, as the reader of their ranges, and returns the owners of
    /// those that other workers own, for `worker` to read them from their caches: a piece its own
    /// task's plan placed as any the plan places, and one that `moved` from another task only
    /// where its owner holds it. A moved piece is one another worker did not start, which its
    /// owner holds only if it read it before: the owner, likely busy, does not fetch it for
    /// another worker, nor is the store asked for it twice, by the owner and by the other worker's
    /// read that goes there too.
    fn given(
        &self,
        worker: &str,
        files: &[PartitionedFile],
        moved: impl Fn(&PieceKey) -> bool,
    ) -> Vec<OwnedRange> {
        let ranges: Vec<(PieceKey, &PieceRange)> = (files.iter())
            .map(PieceKey::of)
            .filter_map(|key| self.reads.get(&key).map(|range| (key, range)))
            .collect();
        let locality = self.cluster.locality();
        locality.record(worker, ranges.iter().map(|(_, range)| &range.read));
        (ranges.iter())
            .filter_map(|(key, range)| {
                let owned = range.owned.as_ref()?;
                if owned.owner == worker {
                    return Some(OwnedRange {
                        owner: range.previous.clone()?,
                        held_only: true,
                        keep: true,
                        ..owned.clone()
                    });
                }
                Some(OwnedRange {
                    held_only: moved(key),
                    ..owned.clone()
                })
            })
            .collect()
    }

    /// Notes that the gather asked for the output of `task`, which starts once it is read.
    pub(crate) fn expect(&self, task: u32) {
        if let Some(ledger) = self.state().tasks.get_mut(task as usize) {
            ledger.expected = true;
            ledger.expected_at.get_or_insert_with(Instant::now);
        }
    }

    /// Notes the progress a task told unasked: the held requests look again, as it may now be
    /// worth asking to give up pieces.
    fn note(&self, request: &WorkRequest) {
        let Some(progress) = &request.progress else {
            return;
        };
        let mut state = self.state();
        let Some(ledger) = state.tasks.get_mut(request.task as usize) else {
            return;
        };
        if !ledger.current(request.instance) || ledger.done {
            return;
        }
        ledger.note(progress, Instant::now());
        drop(state);
        self.changed.notify_waiters();
    }

    /// Notes that run `instance` of `task` ended, as its output did: it took all it held if it
    /// was told no more come, and otherwise ended early.
    pub(crate) fn ended(&self, task: u32, instance: u32) {
        let mut state = self.state();
        let now = Instant::now();
        match state.tasks.get_mut(task as usize) {
            Some(ledger) if ledger.current(instance) && ledger.done => ledger.drain(now),
            Some(ledger) if ledger.current(instance) => state.end(task as usize, now),
            _ => return,
        }
        drop(state);
        self.changed.notify_waiters();
    }

    /// An error if the scan failed, so that no task of it ends as if it read all it should: a
    /// worker gave up pieces the coordinator cannot tell, or every task is done while the tail
    /// holds pieces that none read, which no task's early end accounts for. A scan is steered
    /// only where a task's early end tells that no task needs more of its rows (no row limit
    /// stops one task alone), so that pieces left once one ended are not needed.
    pub(crate) fn check(&self) -> Result<()> {
        let state = self.state();
        if let Some(why) = &state.failed {
            return Err(exec_datafusion_err!("steered scan {}: {why}", self.scan));
        }
        let all_done = state.tasks.iter().all(|task| task.done);
        let any_ended = state.tasks.iter().any(|task| task.ended);
        if all_done && !any_ended && (!state.tail.is_empty() || !state.releasing.is_empty()) {
            return Err(exec_datafusion_err!(
                "steered scan {}: every task is done, with {} pieces unread",
                self.scan,
                state.tail.len()
            ));
        }
        Ok(())
    }

    /// What `request` gets now: pieces of the tail, that no more come, a release to ask of
    /// another task, or to wait. `fresh` tells whether its progress is the latest of the task.
    fn answer_now(
        &self,
        request: &WorkRequest,
        fresh: bool,
        tried: &HashSet<usize>,
    ) -> Result<Answer> {
        let now = Instant::now();
        let mut state = self.state();
        if let Some(why) = &state.failed {
            return Err(exec_datafusion_err!("steered scan {}: {why}", self.scan));
        }
        let asker = request.task as usize;
        let Some(ledger) = state.tasks.get_mut(asker) else {
            return internal_err!("steered scan {} has no task {asker}", self.scan);
        };
        if !ledger.current(request.instance) {
            return Ok(Answer::Done);
        }
        if request.ended || request.drained {
            match ledger.done {
                true => ledger.drain(now),
                false => state.end(asker, now),
            }
            drop(state);
            self.changed.notify_waiters();
            return Ok(Answer::Done);
        }
        if ledger.done {
            return Ok(Answer::Done);
        }
        if fresh && let Some(progress) = &request.progress {
            // A task that ran out may be the last the others' held requests wait for, to be told
            // that no more come: they look again now rather than when their back-off ends.
            if ledger.note(progress, now) {
                self.changed.notify_waiters();
            }
        }
        // How busy the asker's worker is: the share of the work that reading pieces cold there
        // adds that its other queries lose (all of it if unknown), from its CPU demand, which a
        // saturated CPU's waiting tasks carry past 1.
        let reports = self.cluster.routing();
        let routing = |task: &TaskLedger| reports.get(&task.worker).map(|report| &*report.routing);
        let reader = routing(&state.tasks[asker]);
        let busy = reader
            .and_then(|worker| worker.cpu_demand_permille.or(worker.cpu_busy_permille))
            .map(|load| f64::from(load.min(1000)) / 1000.0);
        let priors = self
            .priors
            .observed(reader.and_then(|worker| worker.scan_timings));
        let given = state.tail_for(asker, busy.unwrap_or(1.0), now, priors, &self.reads);
        if !given.is_empty() {
            let (files, moved) = state.grant(asker, &given);
            let worker = state.tasks[asker].worker.clone();
            drop(state);
            let owned = self.given(&worker, &files, |key| moved.contains(key));
            return Ok(Answer::Grant(files, owned));
        }
        let asker_idle = state.tasks[asker]
            .reported
            .as_ref()
            .is_some_and(|(progress, _)| progress.queued == 0);
        let all_drained = state
            .tasks
            .iter()
            .enumerate()
            .all(|(index, task)| index == asker || task.drained(now, asker_idle));
        if state.tail.is_empty() && state.releasing.is_empty() && all_drained {
            state.tasks[asker].done = true;
            return Ok(Answer::Done);
        }
        // A request asks one release at a time, of the task that would end last.
        if state
            .releasing
            .values()
            .any(|release| release.thief == asker)
        {
            return Ok(Answer::Wait);
        }
        // Only an asker with nothing queued takes pieces that another task holds, as in
        // ClickHouse's parallel replicas: one that still has its own reads those first, and asks
        // again once a stream of it would be free, when what it reports says how idle it is. It
        // is answered now rather than held: a held request's progress goes stale, and the others
        // wait for it to show it drained before they are told that no more come.
        if !asker_idle {
            let free_in = state.tasks[asker]
                .progress_now(now)
                .and_then(|progress| progress.free_in.iter().min().copied())
                .unwrap_or(0);
            let after = Duration::from_micros(free_in).clamp(FIRST_LOOK, LAST_LOOK);
            return Ok(Answer::Later(after));
        }
        let Some(mut thief) = state.tasks[asker].progress_now(now) else {
            return Ok(Answer::Wait);
        };
        if priors.measure {
            thief.cold_cost = priors.cold_us as u64;
            thief.cold_slowdown = (priors.cold_slowdown * 1000.0) as u32;
        }
        // Of the tasks whose last reports do not rule out a move to the asker, the one that would
        // end last; a task ruled out is skipped for the next, not asked.
        let worker = worker_bit(&state.tasks[asker].worker);
        let mut optimistic = thief.clone();
        if self.any_local & worker != 0 {
            optimistic.cold_cost = 0;
            optimistic.cold_slowdown = 1000;
        } else if !self.any_peer && !self.reads.is_empty() {
            optimistic.cold_cost = priors.store_costs.0 as u64;
            optimistic.cold_slowdown = (priors.store_costs.1 * 1000.0) as u32;
        }
        let asking = Asker {
            thief: &optimistic,
            // As the release tells it, in thousandths.
            busy: busy.map(|busy| f64::from((busy * 1000.0) as u32) / 1000.0),
            peer_rate: state.peer_rate(),
            thief_demand: reader.and_then(|worker| worker.cpu_demand_permille),
            latency_us: state.latency_us,
        };
        let demands: Vec<Option<u32>> = state
            .tasks
            .iter()
            .map(|task| routing(task).and_then(|worker| worker.cpu_demand_permille))
            .collect();
        let (victim, skipped) = state.victim(asker, &asking, &demands, now, tried, self.priors);
        if skipped && fresh {
            SteeringCounters::add(&STEERING.releases_skipped, 1);
        }
        let Some(victim) = victim else {
            // None to ask now: an idle asker waits with the slowest refusal's back-off.
            return Ok(Answer::Wait);
        };
        let id = state.next_release;
        state.next_release += 1;
        let instance = state.tasks[victim].instance;
        state.tasks[victim].releasing = Some(id);
        state.releasing.insert(
            id,
            Release {
                victim,
                instance,
                thief: asker,
                sent: now,
            },
        );
        let thief_busy_permille = busy.map(|busy| (busy * 1000.0) as u32);
        let peer_rate = asking.peer_rate;
        let thief_demand_permille = asking.thief_demand;
        let mut release = WorkRelease {
            query_id: self.query.to_string(),
            scan: self.scan,
            task: victim as u32,
            instance,
            thief: Some(thief),
            latency: state.latency_us as u64,
            thief_busy_permille,
            peer_rate,
            victim_demand_permille: demands[victim],
            thief_demand_permille,
            store_cost_us: priors.measure.then_some(priors.store_costs.0 as u64),
            ..Default::default()
        };
        if !self.reads.is_empty() {
            release.peer_default = Some(false);
            if self.any_peer || self.any_local & worker != 0 {
                let mut peers = vec![];
                let mut stores = vec![];
                for key in &state.tasks[victim].held {
                    match self.reads.get(key).map(|read| read.access(worker)) {
                        Some(Access::Local) => release.local_pieces.push(key.fingerprint()),
                        Some(Access::Peer) => peers.push(key),
                        _ => stores.push(key),
                    }
                }
                let peer_default = peers.len() > stores.len();
                release.peer_default = Some(peer_default);
                let exceptions = if peer_default { stores } else { peers };
                release.other_remote_pieces =
                    exceptions.into_iter().map(PieceKey::fingerprint).collect();
            }
        }
        Ok(Answer::Release(
            id,
            state.tasks[victim].worker.clone(),
            Box::new(release),
        ))
    }

    /// Asks `worker` to give up pieces as `release` says, and puts what it gives up in the
    /// tail, kept for the task that asked.
    async fn release(self: Arc<Self>, id: u64, worker: String, release: WorkRelease) {
        SteeringCounters::add(&STEERING.releases, 1);
        let answer = self.ask_release(&worker, &release).await;
        let mut state = self.state();
        let Some(asked) = state.releasing.remove(&id) else {
            return;
        };
        if state.tasks[asked.victim].releasing == Some(id) {
            state.tasks[asked.victim].releasing = None;
        }
        let latency = asked.sent.elapsed().as_micros() as f64;
        state.latency_us = 0.8 * state.latency_us + 0.2 * latency;
        let mut changed = true;
        match answer {
            Ok(released) => changed = state.released(asked, released, self.scan),
            // The worker is lost, and its task with it: the task fails, and its rerun, or the
            // query's, reads what the ledger holds for it.
            Err(e) if e.is_retryable() => {
                // Not asked again at once: the worker is likely gone, and its task with it.
                let victim = &mut state.tasks[asked.victim];
                let times = victim.refused.map_or(0, |(_, times)| times + 1);
                victim.refused = Some((Instant::now(), times));
                log::debug!(
                    "steered scan {} of query {}: worker {worker} did not answer a release: {e}",
                    self.scan,
                    self.query
                );
            }
            // Whether the worker gave up pieces is unknown: the scan cannot tell who reads them.
            Err(e) => {
                state.failed = Some(format!("worker {worker} answered a release with: {e}"));
            }
        }
        drop(state);
        // A refusal changes nothing the other requests wait for: they keep their back-off.
        if changed {
            self.changed.notify_waiters();
        }
    }

    async fn ask_release(
        &self,
        worker: &str,
        release: &WorkRelease,
    ) -> Result<WorkReleased, MeshError> {
        let mux = self.cluster.worker(worker).ok_or(MeshError::Closed)?;
        let mut receiver = mux.open();
        mux.send(Frame::new(
            FrameKind::WorkRelease,
            receiver.id(),
            release.encode_to_vec(),
        ))
        .await?;
        let message = match receiver.next().await {
            Some(message) => message?,
            None => return Err(MeshError::Closed),
        };
        WorkReleased::decode(message).map_err(|e| MeshError::Protocol(e.to_string()))
    }

    /// The state of each task and the tail, for logs.
    fn describe(&self) -> String {
        let state = self.state();
        let tasks: Vec<String> = state
            .tasks
            .iter()
            .map(|task| {
                format!(
                    "[held {} queued {:?} started {} expected {} done {} ended {} releasing {:?}]",
                    task.held.len(),
                    task.reported.as_ref().map(|(p, _)| p.queued),
                    task.started.is_some(),
                    task.expected,
                    task.done,
                    task.ended,
                    task.releasing
                )
            })
            .collect();
        format!(
            "tail {} releasing {} tasks {}",
            state.tail.len(),
            state.releasing.len(),
            tasks.join(" ")
        )
    }

    /// Each task's pieces as planned and as it holds them now, and the tail: the ledger must
    /// hold every piece exactly once.
    #[cfg(test)]
    pub(crate) fn ledger(&self) -> Ledger {
        let state = self.state();
        let mut seen: HashMap<&PieceKey, usize> = HashMap::new();
        for key in state.tasks.iter().flat_map(|task| &task.held) {
            *seen.entry(key).or_default() += 1;
        }
        for piece in &state.tail {
            *seen.entry(&piece.key).or_default() += 1;
        }
        Ledger {
            planned: (0..state.tasks.len())
                .map(|task| state.tasks[task].initial.len() + state.planned_tail[task])
                .collect(),
            held: state.tasks.iter().map(|task| task.held.len()).collect(),
            tail: state.tail.len(),
            pieces: state.pieces.len(),
            once: seen.len() == state.pieces.len() && seen.values().all(|&n| n == 1),
            done: state.tasks.iter().map(|task| task.done).collect(),
            instances: state.tasks.iter().map(|task| task.instance).collect(),
        }
    }
}

/// What a scan's ledger holds, for tests.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct Ledger {
    /// The pieces of each task's plan and its tail.
    pub(crate) planned: Vec<usize>,
    pub(crate) held: Vec<usize>,
    pub(crate) tail: usize,
    pub(crate) pieces: usize,
    /// Whether every piece is in exactly one task's holding or the tail.
    pub(crate) once: bool,
    pub(crate) done: Vec<bool>,
    /// Each task's run: above 0 once it reran.
    pub(crate) instances: Vec<u32>,
}

impl BrokerState {
    /// The tail pieces that `asker` gets now: those given up for it, its own tail largest first,
    /// and pieces of other tasks' tails it would finish before their own tasks, until its queue
    /// would hold two pieces per stream.
    fn tail_for(
        &self,
        asker: usize,
        busy: f64,
        now: Instant,
        priors: Priors,
        reads: &HashMap<PieceKey, PieceRange>,
    ) -> Vec<usize> {
        let task = &self.tasks[asker];
        let queued = task
            .reported
            .as_ref()
            .map_or(0, |(progress, _)| progress.queued as usize);
        let target = (2 * task.streams).saturating_sub(queued).max(1);
        // A piece given up for another task that still asks waits for it, for a while: one
        // whose output waits on the others' may not ask again until they end.
        let kept_for_other = |piece: &TailPiece| {
            piece.reserved.is_some_and(|thief| {
                thief != asker
                    && self.tasks[thief].asks()
                    && now.saturating_duration_since(piece.since) < STALLED
            })
        };
        let mut given = vec![];
        // Given up for it: the worker that gave them up decided it would finish them sooner.
        for (index, piece) in self.tail.iter().enumerate() {
            if piece.reserved == Some(asker) {
                given.push(index);
            }
        }
        let mut by_size: Vec<usize> = (0..self.tail.len()).collect();
        by_size.sort_by_key(|&index| std::cmp::Reverse(self.tail[index].bytes));
        for &index in &by_size {
            if given.len() >= target {
                break;
            }
            let piece = &self.tail[index];
            if piece.home == asker && piece.reserved != Some(asker) && !kept_for_other(piece) {
                given.push(index);
            }
        }
        if !given.is_empty() {
            return given;
        }
        let asker_idle = queued == 0;
        let asker_speed = self.speed(asker, priors);
        let worker = worker_bit(&self.tasks[asker].worker);
        let mut asker_slots = self.free_slots(asker, now, priors);
        static POLICY: std::sync::LazyLock<String> = std::sync::LazyLock::new(||
            std::env::var("TRIAL_POLICY").unwrap());
        let progress = task.reported.as_ref().map(|(p,_)|p);
        let grace = task.tail_grace(now);
        let mut denied = 0u64;
        let mut old = 0u64;
        let mut unmeasured = 0u64;
        let mut age = 0;
        // Each home's finish and speed, worked out once.
        let mut homes: Vec<Option<(f64, Speed)>> = vec![None; self.tasks.len()];
        for &index in &by_size {
            if given.len() >= target {
                break;
            }
            let piece = &self.tail[index];
            if kept_for_other(piece) {
                continue;
            }
            let home = &self.tasks[piece.home];
            let asker_speed = reads.get(&piece.key).map_or(asker_speed, |read| {
                asker_speed.for_access(read.access(worker), priors.store_costs)
            });
            // A home that reads no more, or that is stalled, leaves its pieces to whoever asks;
            // one that reads gets them unless the asker would finish them first, cache-cold.
            let give = if !home.asks() || home.stalled(now, asker_idle) {
                true
            } else {
                let (finish, speed) = *homes[piece.home].get_or_insert_with(|| {
                    (
                        self.finish_in(piece.home, now, priors),
                        self.speed(piece.home, priors),
                    )
                });
                give_away(
                    piece.bytes,
                    &asker_slots,
                    &asker_speed,
                    busy,
                    finish,
                    &speed,
                )
            };
            let waiting = home.asks() && !home.stalled(now,asker_idle) && home.awaiting_rate(now, REPORT_TRUSTED);
            if waiting {
                unmeasured += piece.bytes;
                age = home.started.unwrap().elapsed().as_micros();
            }
            let allow = !waiting || match POLICY.as_str() {
                "baseline" => true,
                "guard" => false,
                "candidate" => !home.awaiting_rate(now, grace),
                _ => unreachable!(),
            };
            if give && waiting {
                old += piece.bytes;
                if !allow {denied += piece.bytes;}
            }
            if give && allow {
                asker_slots.run(asker_speed.cold_us(piece.bytes));
                given.push(index);
            }
        }
        if unmeasured > 0 || !given.is_empty() {
            let p=progress.unwrap();
            eprintln!("AUDIT {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {}", asker, task.started.unwrap().elapsed().as_micros(), age, p.measured as u8, p.queued, p.waiting, p.rate, p.taken_bytes, p.inflight_bytes, p.finish_in, unmeasured, old, denied, given.len(), given.iter().map(|i|self.tail[*i].bytes).sum::<u64>(),task.streams);
        }
        given
    }

    /// Takes the tail pieces at `given` out of the tail, into the ledger of `asker`.
    /// Gives `asker` the pieces of the tail at `given`: the pieces, largest first, and the keys of
    /// those that moved from another task.
    fn grant(
        &mut self,
        asker: usize,
        given: &[usize],
    ) -> (Vec<PartitionedFile>, HashSet<PieceKey>) {
        let mut given = given.to_vec();
        given.sort_unstable_by(|a, b| b.cmp(a));
        let mut files = vec![];
        let (mut home, mut remote, mut stolen, mut moved) = (0, 0, 0, 0u64);
        let mut bytes = 0;
        let mut moved_keys = HashSet::new();
        for index in given {
            let piece = self.tail.swap_remove(index);
            match (piece.reserved, piece.home == asker) {
                (Some(_), _) => stolen += 1,
                (None, true) => home += 1,
                (None, false) => remote += 1,
            }
            if piece.home != asker {
                moved += piece.bytes;
                moved_keys.insert(piece.key.clone());
            }
            bytes += piece.bytes;
            if let Some(file) = self.pieces.get(&piece.key) {
                files.push(file.clone());
            }
            self.tasks[asker].held.insert(piece.key);
        }
        // Largest first, as the asker's queue orders them.
        files.sort_by_key(|file| std::cmp::Reverse(super::files::bytes(file)));
        if let Some((progress, _)) = &mut self.tasks[asker].reported {
            progress.queued += files.len() as u32;
            progress.queued_bytes += bytes;
        }
        SteeringCounters::add(&STEERING.granted_pieces, files.len());
        SteeringCounters::add(&STEERING.home_pieces, home);
        SteeringCounters::add(&STEERING.remote_pieces, remote);
        SteeringCounters::add(&STEERING.stolen_pieces, stolen);
        STEERING.moved_bytes.fetch_add(moved, Ordering::Relaxed);
        (files, moved_keys)
    }

    /// Records what a task gave up: its pieces go to the tail, for the task that asked. Whether
    /// it gave up any.
    fn released(&mut self, asked: Release, released: WorkReleased, scan: u32) -> bool {
        let now = Instant::now();
        let victim = &mut self.tasks[asked.victim];
        // A later run of the task reads what the ledger holds; the earlier run's queue is gone.
        if victim.instance != asked.instance {
            return false;
        }
        // The worker reports its queue as it stands after giving up what it gave.
        let reported = released.progress.is_some();
        let emptied = released
            .progress
            .as_ref()
            .is_some_and(|progress| victim.note(progress, now));
        // A task told that no more come whose queue is gone took all it held.
        if released.gone && victim.done {
            victim.drain(now);
            return true;
        }
        if released.ranges.is_empty() {
            let times = victim.refused.map_or(0, |(_, times)| times + 1);
            victim.refused = Some((now, times));
            SteeringCounters::add(&STEERING.releases_empty, 1);
            // A queue that ran out may be the last the held requests wait for.
            return emptied;
        }
        victim.refused = None;
        // The thief may have stopped asking meanwhile: then the pieces are anyone's.
        let reserved = self.tasks[asked.thief].asks().then_some(asked.thief);
        let mut count = 0;
        for range in released.ranges {
            let key = PieceKey::from_released(range);
            let victim = &mut self.tasks[asked.victim];
            if !victim.held.remove(&key) {
                self.failed = Some(format!(
                    "task {} gave up {key:?}, which it did not hold",
                    asked.victim
                ));
                continue;
            }
            let Some(file) = self.pieces.get(&key) else {
                self.failed = Some(format!("task {} gave up an unknown piece", asked.victim));
                continue;
            };
            let size = bytes(file);
            if !reported && let Some((progress, _)) = &mut victim.reported {
                progress.queued = progress.queued.saturating_sub(1);
                progress.queued_bytes = progress.queued_bytes.saturating_sub(size);
            }
            self.tail.push(TailPiece {
                key,
                bytes: size,
                home: asked.victim,
                reserved,
                since: now,
            });
            count += 1;
        }
        log::debug!(
            "steered scan {scan}: task {} gave up {count} pieces for task {}",
            asked.victim,
            asked.thief
        );
        true
    }

    /// The task `task` ended, early or told so: it takes no more, gives nothing up, and the
    /// pieces given up for it are anyone's.
    fn end(&mut self, task: usize, now: Instant) {
        self.tasks[task].end(now);
        for piece in &mut self.tail {
            if piece.reserved == Some(task) {
                piece.reserved = None;
            }
        }
    }

    /// Whether asking `victim` to give up pieces for the asker could pass the victim's test
    /// ([`Release::choose`]), by what the victim last reported: the same test on its queue as it
    /// would stand now had its streams read on at the rate it reported, less the slack that it
    /// may fall behind before it tells again ([`REPORT_SLACK`]). So what this rules out, the
    /// victim would refuse ([`may_release`]).
    ///
    /// A task tells its progress once its rate is measured: until then it gives nothing up, and
    /// it is not asked, unless it was silent since it started [`REPORT_TRUSTED`] ago. One that
    /// queues more pieces than it lists is asked if it would end late enough for the asker to
    /// finish any piece cold sooner by more than the noise ([`could_gain`]), by a report of the
    /// last [`LAST_LOOK`]. One whose report is older than [`REPORT_TRUSTED`] is asked, and its
    /// answer brings a new one; so is one told that no more come, which reports no more: the
    /// release is how the others learn that its queue is gone.
    ///
    /// [`Release::choose`]: super::model::Release::choose
    /// [`REPORT_SLACK`]: super::model::REPORT_SLACK
    fn may_pass(
        &self,
        victim: usize,
        asking: &Asker<'_>,
        victim_demand: Option<u32>,
        now: Instant,
    ) -> bool {
        let ledger = &self.tasks[victim];
        if ledger.done {
            return true;
        }
        if ledger.awaiting_rate(now, REPORT_TRUSTED) {
            return false;
        }
        let Some((progress, at)) = &ledger.reported else {
            // Silent for long enough to ask for a fresh report.
            return true;
        };
        let age = now.saturating_duration_since(*at);
        if age >= REPORT_TRUSTED {
            return true;
        }
        if progress.queued_pieces.len() != progress.queued as usize
            || progress.inflight_free_in.is_empty()
        {
            // A queue too long to list is judged by when it ends, as of a recent report.
            if age >= LAST_LOOK {
                return true;
            }
            let Some(progress) = ledger.progress_now(now) else {
                return true;
            };
            let thief_free = asking.thief.free_in.iter().min().copied().unwrap_or(0) as f64;
            return could_gain(
                progress.finish_in as f64,
                thief_free.max(asking.latency_us),
                asking.thief.cold_cost as f64,
            );
        }
        may_release(progress, age.as_micros() as f64, asking, victim_demand)
    }

    /// The median of the measured rates that the scan's tasks reported, if any did.
    fn peer_rate(&self) -> Option<u64> {
        let mut rates: Vec<u64> = self
            .tasks
            .iter()
            .filter_map(|task| task.reported.as_ref())
            .filter(|(progress, _)| progress.measured)
            .map(|(progress, _)| progress.rate)
            .collect();
        rates.sort_unstable();
        let middle = rates.len() / 2;
        match rates.len() {
            0 => None,
            n if n % 2 == 1 => Some(rates[middle]),
            _ => Some(rates[middle - 1] / 2 + rates[middle] / 2),
        }
    }

    /// The task to ask to give up pieces for `asker`: of those with pieces queued, or not heard
    /// from, the one that would end last, among those not `tried` and not asked already.
    ///
    /// Those whose last reports rule out a move to the asker ([`Self::may_pass`]) are left out;
    /// with them the second value tells whether any was.
    fn victim(
        &self,
        asker: usize,
        asking: &Asker<'_>,
        demands: &[Option<u32>],
        now: Instant,
        tried: &HashSet<usize>,
        priors: Priors,
    ) -> (Option<usize>, bool) {
        let mut skipped = false;
        let victim = self
            .tasks
            .iter()
            .enumerate()
            .filter(|(index, task)| *index != asker && !tried.contains(index) && task.may_give(now))
            .filter(|(index, _)| {
                let demand = demands.get(*index).copied().flatten();
                let pass = self.may_pass(*index, asking, demand, now);
                skipped |= !pass;
                pass
            })
            .map(|(index, _)| (self.finish_in(index, now, priors), index))
            .max_by(|a, b| a.0.total_cmp(&b.0))
            .map(|(_, index)| index);
        (victim, skipped)
    }

    /// When `task` is expected to end, from now, in microseconds.
    fn finish_in(&self, task: usize, now: Instant, priors: Priors) -> f64 {
        let ledger = &self.tasks[task];
        match ledger.progress_now(now) {
            Some(progress) => progress.finish_in as f64,
            None => {
                let bytes = ledger.held_bytes(&self.pieces) as f64;
                let elapsed = ledger.started.map_or(0.0, |at| {
                    now.saturating_duration_since(at).as_micros() as f64
                });
                (bytes * 1e6 / (ledger.streams as f64 * priors.rate.max(MIN_RATE)) - elapsed)
                    .max(0.0)
            }
        }
    }

    /// How fast `task` reads, as it reported or by the priors.
    fn speed(&self, task: usize, priors: Priors) -> Speed {
        let rate = self.tasks[task]
            .reported
            .as_ref()
            .map_or(priors.rate, |(progress, _)| progress.rate as f64);
        priors.speed(rate)
    }

    /// When the streams of `task` are free, from now.
    fn free_slots(&self, task: usize, now: Instant, priors: Priors) -> Slots {
        let ledger = &self.tasks[task];
        match ledger.progress_now(now) {
            Some(progress) if !progress.free_in.is_empty() => {
                Slots::new(progress.free_in.iter().map(|t| *t as f64))
            }
            _ => Slots::new(std::iter::repeat_n(
                self.finish_in(task, now, priors),
                ledger.streams,
            )),
        }
    }
}

impl TaskLedger {
    /// The task's scan ended early: it takes nothing more, and gives nothing up.
    fn end(&mut self, now: Instant) {
        self.ended = true;
        self.drain(now);
    }

    /// The task holds nothing that could move, nor takes more.
    fn drain(&mut self, now: Instant) {
        self.done = true;
        let mut progress = self
            .reported
            .take()
            .map_or_else(ScanProgress::default, |(p, _)| p);
        progress.queued = 0;
        progress.queued_bytes = 0;
        progress.free_in.clear();
        progress.finish_in = 0;
        self.reported = Some((progress, now));
    }

    /// Whether the task's current run may still get pieces.
    fn asks(&self) -> bool {
        self.started.is_some() && !self.done
    }
}

/// The answer to `request`: pieces, or that none come. A request waits while pieces may still
/// come, up to [`PARKED`]; then it is answered with none, for the worker to ask again.
async fn answer(brokers: &Weak<Brokers>, request: WorkRequest) -> Result<WorkGrant> {
    let done = WorkGrant {
        done: true,
        ..Default::default()
    };
    let Some(broker) = brokers
        .upgrade()
        .and_then(|brokers| brokers.get(&request.query_id, request.scan))
    else {
        // The query ended: the gather that holds a scan's broker holds it while any of its tasks
        // runs, so that a task told none come here is one whose rows nobody reads. None rather
        // than an error, which would log a failure for every query cancelled while it asked.
        return Ok(done);
    };
    if request.report {
        broker.note(&request);
        return Ok(WorkGrant::default());
    }
    let broker = Arc::downgrade(&broker);
    let parked = Instant::now() + PARKED;
    let mut look = FIRST_LOOK;
    let mut fresh = true;
    let mut tried = HashSet::new();
    loop {
        let Some(scan) = broker.upgrade() else {
            return Ok(done);
        };
        let notify = Arc::clone(&scan.changed);
        let changed = notify.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let answer = scan.answer_now(&request, fresh, &tried)?;
        fresh = false;
        match answer {
            Answer::Grant(files, owned) => {
                log::debug!(
                    "steered scan {} of query {}: task {} gets {} pieces, {} of others' ranges",
                    scan.scan,
                    scan.query,
                    request.task,
                    files.len(),
                    owned.len()
                );
                return Ok(WorkGrant {
                    owned_ranges: owned,
                    ..encode_grant(&scan.store, &files)?
                });
            }
            Answer::Done => {
                log::debug!(
                    "steered scan {} of query {}: task {} gets no more",
                    scan.scan,
                    scan.query,
                    request.task
                );
                return Ok(done);
            }
            Answer::Release(id, worker, release) => {
                let victim = release.task as usize;
                let mut asked = tokio::spawn(Arc::clone(&scan).release(id, worker, *release));
                drop(scan);
                // A slow answer goes to the tail when it comes; meanwhile, look elsewhere.
                tried.insert(victim);
                let wait = RELEASE_WAIT.min(parked.saturating_duration_since(Instant::now()));
                let _ = tokio::time::timeout(wait, &mut asked).await;
                if Instant::now() >= parked {
                    return Ok(WorkGrant::default());
                }
                continue;
            }
            Answer::Later(after) => {
                return Ok(WorkGrant {
                    retry_after: after.as_micros() as u64,
                    ..Default::default()
                });
            }
            Answer::Wait => {}
        }
        let now = Instant::now();
        if now >= parked {
            if log::log_enabled!(log::Level::Trace) {
                log::trace!(
                    "steered scan {} of query {}: task {} waits: {}",
                    scan.scan,
                    scan.query,
                    request.task,
                    scan.describe()
                );
            }
            return Ok(WorkGrant::default());
        }
        drop(scan);
        let wait = look.min(parked - now);
        if tokio::time::timeout(wait, changed).await.is_ok() {
            look = FIRST_LOOK;
        } else {
            look = (look * 2).min(LAST_LOOK);
        }
        tried.clear();
    }
}

/// The planned tasks' pieces of a steered scan, split into those each task's plan holds and its
/// tail: about `tail` of its bytes, its smallest pieces, while at least two pieces per stream
/// stay in its plan.
pub(crate) fn hold_back<T>(
    mut pieces: Vec<(T, u64)>,
    streams: usize,
    tail: f64,
) -> (Vec<(T, u64)>, Vec<T>) {
    let total: u64 = pieces.iter().map(|(_, bytes)| bytes).sum();
    let budget = (total as f64 * tail.clamp(0.0, 1.0)) as u64;
    let keep = (2 * streams.max(1)).min(pieces.len());
    // Smallest last.
    pieces.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
    let mut held = vec![];
    let mut bytes = 0;
    while pieces.len() > keep {
        let Some(&(_, last)) = pieces.last() else {
            break;
        };
        if bytes + last > budget {
            break;
        }
        bytes += last;
        if let Some((piece, _)) = pieces.pop() {
            held.push(piece);
        }
    }
    (pieces, held)
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use lakeserve_mesh::{Coordinator, Secret};
    use tokio::runtime::Handle;

    use super::*;

    const MIB: u64 = 1 << 20;

    #[test]
    fn only_the_asker_and_a_reachable_owner_lower_the_read_cost() {
        let mut planned = PieceRange {
            read: RangeRead {
                location: "part.parquet".into(),
                range: 0,
                columns: Arc::from([]),
            },
            owned: None,
            previous: None,
            holders: worker_bit("w0"),
        };
        assert_eq!(planned.access(worker_bit("w0")), Access::Local);
        assert_eq!(planned.access(worker_bit("w1")), Access::Store);
        planned.owned = Some(OwnedRange {
            owner: "w2".into(),
            ..Default::default()
        });
        assert_eq!(planned.access(worker_bit("w1")), Access::Store);
        planned.holders |= worker_bit("w2");
        assert_eq!(planned.access(worker_bit("w1")), Access::Peer);
        assert_eq!(planned.access(worker_bit("w0")), Access::Local);
    }

    fn file(name: &str, bytes: u64) -> (PartitionedFile, u64) {
        (PartitionedFile::new(name, bytes), bytes)
    }

    fn piece(name: &str, bytes: u64) -> PartitionedFile {
        PartitionedFile::new(name, bytes)
    }

    fn names(files: &[PartitionedFile]) -> Vec<String> {
        files
            .iter()
            .map(|f| f.object_meta.location.to_string())
            .collect()
    }

    async fn cluster() -> Cluster {
        let (coordinator, _) =
            Coordinator::bind("127.0.0.1:0", Secret::new(b"broker"), Handle::current())
                .await
                .unwrap();
        Cluster::new(coordinator)
    }

    /// A broker of tasks of one stream each, each with the pieces of its plan and its tail, all
    /// started.
    async fn broker(tasks: Vec<(Vec<PartitionedFile>, Vec<PartitionedFile>)>) -> Arc<ScanBroker> {
        broker_with_reads(tasks, HashMap::new()).await
    }

    async fn broker_with_reads(
        tasks: Vec<(Vec<PartitionedFile>, Vec<PartitionedFile>)>,
        reads: HashMap<PieceKey, PieceRange>,
    ) -> Arc<ScanBroker> {
        let planned = tasks
            .into_iter()
            .enumerate()
            .map(|(index, (up_front, tail))| PlannedTask {
                worker: format!("w{index}"),
                streams: 1,
                up_front,
                tail,
            })
            .collect();
        let priors = Priors {
            rate: 100.0 * MIB as f64,
            cold_us: 0.0,
            cold_slowdown: 1.0,
            store_costs: (0.0, 1.0),
            measure: false,
        };
        let broker = ScanBroker::new(
            &cluster().await,
            Arc::from("q"),
            7,
            "s3://b".into(),
            priors,
            planned,
            reads,
        );
        let count = broker.state().tasks.len();
        for task in 0..count {
            broker.start(task as u32, &format!("w{task}")).unwrap();
        }
        broker
    }

    /// A request of `task` whose one stream is busy for `busy_us` and that has `queued` pieces,
    /// reading at `rate_mib` MiB/s.
    fn request(task: u32, queued: u32, busy_us: u64, rate_mib: u64) -> WorkRequest {
        WorkRequest {
            query_id: "q".into(),
            scan: 7,
            task,
            instance: 0,
            progress: Some(ScanProgress {
                streams: 1,
                queued,
                rate: rate_mib * MIB,
                free_in: vec![busy_us],
                finish_in: busy_us,
                taken_bytes: 1,
                measured: true,
                ..Default::default()
            }),
            ended: false,
            drained: false,
            report: false,
        }
    }

    /// Records what `task` reports, as its request would, without asking for anything.
    fn report(broker: &ScanBroker, task: usize, queued: u32, busy_us: u64, rate_mib: u64) {
        let progress = request(task as u32, queued, busy_us, rate_mib).progress;
        broker.state().tasks[task].reported = progress.map(|p| (p, Instant::now()));
    }

    fn answer(broker: &ScanBroker, request: &WorkRequest) -> Answer {
        broker.answer_now(request, true, &HashSet::new()).unwrap()
    }

    fn granted(answer: Answer) -> Vec<String> {
        match answer {
            Answer::Grant(files, _) => names(&files),
            Answer::Done => vec!["done".into()],
            Answer::Release(..) => vec!["release".into()],
            Answer::Later(_) => vec!["later".into()],
            Answer::Wait => vec!["wait".into()],
        }
    }

    #[tokio::test]
    async fn a_worker_gets_its_own_tail_first_largest_first_up_to_two_pieces_per_stream() {
        let broker = broker(vec![
            (
                vec![piece("a0", MIB)],
                vec![piece("t1", MIB), piece("t3", 3 * MIB), piece("t2", 2 * MIB)],
            ),
            (vec![piece("b0", MIB)], vec![piece("u9", 9 * MIB)]),
        ])
        .await;
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 0, 100))),
            ["t3", "t2"]
        );
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["t1"]);
        assert!(broker.ledger().once);
    }

    #[tokio::test]
    async fn a_grant_tells_the_owners_of_the_pieces_that_other_workers_own() {
        let planned = vec![
            PlannedTask {
                worker: "w0".into(),
                streams: 1,
                up_front: vec![piece("a0", MIB)],
                tail: vec![piece("t1", 2 * MIB), piece("t2", MIB)],
            },
            PlannedTask {
                worker: "w1".into(),
                streams: 1,
                up_front: vec![piece("b0", MIB)],
                tail: vec![],
            },
        ];
        let range = |name: &str, bytes: u64, owner: Option<&str>| {
            let read = RangeRead {
                location: name.into(),
                range: 0,
                columns: Arc::from([]),
            };
            let owned = owner.map(|owner| OwnedRange {
                held_only: false,
                keep: false,
                store: "s3://b".into(),
                location: name.into(),
                start: 0,
                end: MIB,
                owner: owner.into(),
                placement: 0,
            });
            (
                PieceKey::of(&piece(name, bytes)),
                PieceRange {
                    read,
                    owned,
                    previous: None,
                    holders: 0,
                },
            )
        };
        // t1 is w2's, read cold anywhere else; t2 is the asker's own.
        let mut reads = HashMap::from([
            range("t1", 2 * MIB, Some("w2")),
            range("t2", MIB, Some("w0")),
        ]);
        reads
            .get_mut(&PieceKey::of(&piece("t2", MIB)))
            .unwrap()
            .previous = Some("w2".into());
        let cluster = cluster().await;
        let priors = Priors {
            rate: 100.0 * MIB as f64,
            cold_us: 0.0,
            cold_slowdown: 1.0,
            store_costs: (0.0, 1.0),
            measure: false,
        };
        let broker = ScanBroker::new(
            &cluster,
            Arc::from("q"),
            7,
            "s3://b".into(),
            priors,
            planned,
            reads,
        );
        assert!(broker.tells_owners());
        assert!(broker.start(0, "w0").unwrap().peer_reads);
        broker.start(1, "w1").unwrap();
        let Answer::Grant(files, owned) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a grant");
        };
        assert_eq!(names(&files), ["t1", "t2"]);
        // The task's own tail piece is read from its owner as the pieces its plan placed are.
        let owners = |owned: &[OwnedRange]| -> Vec<(String, String, bool)> {
            (owned.iter())
                .map(|o| (o.location.clone(), o.owner.clone(), o.held_only))
                .collect()
        };
        assert_eq!(
            owners(&owned),
            [
                ("t1".into(), "w2".into(), false),
                ("t2".into(), "w2".into(), true)
            ]
        );
        assert!(!owned[0].keep);
        assert!(owned[1].keep);
        assert!(
            broker
                .given("w2", &[piece("t1", 2 * MIB)], |_| true)
                .is_empty()
        );
        // A piece moved from another task is read from its owner only where the owner holds it.
        let moved = broker.given("w1", &[piece("t1", 2 * MIB)], |_| true);
        assert_eq!(owners(&moved), [("t1".into(), "w2".into(), true)]);
        // Each worker given a piece is recorded as its reader.
        let columns: Arc<[Arc<str>]> = Arc::from([]);
        let held = cluster
            .locality()
            .holders([("t1", 0, &*columns), ("t2", 0, &*columns)]);
        let (w0, w1) = (
            crate::locality::worker_bit("w0"),
            crate::locality::worker_bit("w1"),
        );
        assert_eq!(held, [w0 | w1 | crate::locality::worker_bit("w2"), w0]);
        // A broker of a scan whose workers do not read one another's caches tells none.
        let plain = self::broker(vec![(vec![piece("a0", MIB)], vec![piece("t1", MIB)])]).await;
        assert!(!plain.tells_owners());
        assert!(!plain.start(0, "w0").unwrap().peer_reads);
    }

    #[tokio::test]
    async fn another_tasks_tail_waits_for_its_first_measurement() {
        let broker = broker(vec![
            (vec![piece("a", MIB)], vec![]),
            (vec![piece("b", 500 * MIB)], vec![piece("tail", MIB)]),
        ])
        .await;
        let ask = request(0, 0, 0, 100);
        // The prior puts the other task five seconds behind. It may be just as fast
        // once its streams start, especially when the scan can skip most rows.
        assert_eq!(granted(answer(&broker, &ask)), ["wait"]);
        let mut progress = request(1, 1, 5_000_000, 100).progress.unwrap();
        progress.measured = false;
        broker.state().tasks[1].note(&progress, Instant::now());
        assert_eq!(granted(answer(&broker, &ask)), ["wait"]);
        // Once measured, a genuinely late task still gets help.
        progress.measured = true;
        broker.state().tasks[1].note(&progress, Instant::now());
        assert_eq!(granted(answer(&broker, &ask)), ["tail"]);
        assert!(broker.ledger().once);
    }

    #[tokio::test]
    async fn a_silent_task_cannot_hold_its_tail_indefinitely() {
        for reported in [false, true] {
            let broker = broker(vec![
                (vec![piece("a", MIB)], vec![]),
                (vec![piece("b", 500 * MIB)], vec![piece("tail", MIB)]),
            ])
            .await;
            let then = Instant::now() - REPORT_TRUSTED;
            broker.state().tasks[1].started = Some(then);
            if reported {
                let mut progress = request(1, 1, 5_000_000, 100).progress.unwrap();
                progress.measured = false;
                broker.state().tasks[1].note(&progress, then);
            }
            assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["tail"]);
            assert!(broker.ledger().once);
        }
    }

    #[tokio::test]
    async fn a_task_keeps_its_own_tail_while_it_starts_and_leaves_it_when_it_ends() {
        let broker = broker(vec![
            (vec![piece("a", MIB)], vec![]),
            (
                vec![piece("b", 500 * MIB)],
                vec![piece("u", 2 * MIB), piece("v", MIB)],
            ),
        ])
        .await;
        let mut home = request(1, 1, 5_000_000, 100);
        home.progress.as_mut().unwrap().measured = false;
        assert_eq!(granted(answer(&broker, &home)), ["u"]);
        let ask = request(0, 0, 0, 100);
        assert_eq!(granted(answer(&broker, &ask)), ["wait"]);
        broker.ended(1, 0);
        assert_eq!(granted(answer(&broker, &ask)), ["v"]);
        assert!(broker.ledger().once);
    }

    #[tokio::test]
    async fn another_tail_goes_to_an_idle_worker_only_if_it_ends_sooner_there() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB)], vec![piece("u", 10 * MIB)]),
        ])
        .await;
        // The home is free in a millisecond and reads at the same speed: it keeps its piece, and
        // ends too soon for any of its queue to move.
        report(&broker, 1, 1, 1_000, 100);
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["wait"]);
        // Busy for ten seconds, it gives it up.
        let broker2 = self::broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB)], vec![piece("u", 10 * MIB)]),
        ])
        .await;
        report(&broker2, 1, 1, 10_000_000, 100);
        assert_eq!(granted(answer(&broker2, &request(0, 0, 0, 100))), ["u"]);
        assert!(broker2.ledger().once);
    }

    #[tokio::test]
    async fn a_release_sends_local_pieces_and_only_the_minority_remote_tier() {
        let files = ["local", "peer1", "peer2", "store"].map(|name| piece(name, MIB));
        let reads = files
            .iter()
            .enumerate()
            .map(|(index, file)| {
                let holders = match index {
                    0 => worker_bit("w0"),
                    1 | 2 => worker_bit("w1"),
                    _ => 0,
                };
                (
                    PieceKey::of(file),
                    PieceRange {
                        read: RangeRead {
                            location: file.object_meta.location.to_string(),
                            range: 0,
                            columns: Arc::from([]),
                        },
                        holders,
                        owned: Some(OwnedRange {
                            owner: "w1".into(),
                            ..Default::default()
                        }),
                        previous: None,
                    },
                )
            })
            .collect();
        let broker = broker_with_reads(
            vec![(vec![piece("own", MIB)], vec![]), (files.to_vec(), vec![])],
            reads,
        )
        .await;
        report(&broker, 1, 4, 5_000_000, 1);
        let Answer::Release(_, _, release) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        let wire = WorkRelease::decode(release.encode_to_vec().as_slice()).unwrap();
        assert_eq!(wire.peer_default, Some(true));
        assert_eq!(wire.local_pieces, [PieceKey::of(&files[0]).fingerprint()]);
        assert_eq!(
            wire.other_remote_pieces,
            [PieceKey::of(&files[3]).fingerprint()]
        );
    }

    #[tokio::test]
    async fn a_release_tells_the_median_of_the_measured_rates() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
            (vec![piece("c0", MIB)], vec![]),
        ])
        .await;
        report(&broker, 1, 2, 5_000_000, 1);
        report(&broker, 2, 0, 0, 30);
        let Answer::Release(_, _, release) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        assert_eq!(release.peer_rate, Some(30 * MIB));
        // A rate not measured yet does not count.
        let mut unmeasured = request(2, 0, 0, 1000);
        if let Some(progress) = &mut unmeasured.progress {
            progress.measured = false;
        }
        broker.state().tasks[2].reported = unmeasured.progress.map(|p| (p, Instant::now()));
        assert_eq!(broker.state().peer_rate(), Some(MIB / 2 + 50 * MIB));
    }

    #[tokio::test]
    async fn a_victim_that_lists_no_pieces_is_judged_by_when_it_ends_while_its_report_is_recent() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        // It ends in half a millisecond: no move could gain.
        report(&broker, 1, 2, 500, 1);
        let skipped = STEERING.releases_skipped.load(Ordering::Relaxed);
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["wait"]);
        assert!(STEERING.releases_skipped.load(Ordering::Relaxed) > skipped);
        assert!(broker.state().releasing.is_empty());
        // Once its report is older than a look, it is asked, and its answer brings a new one.
        if let Some((_, at)) = broker.state().tasks[1].reported.as_mut() {
            *at -= LAST_LOOK;
        }
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 0, 100))),
            ["release"]
        );
    }

    #[tokio::test]
    async fn a_task_ruled_out_by_its_report_leaves_the_ask_to_the_next() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
            (vec![piece("c0", MIB), piece("c1", MIB)], vec![]),
        ])
        .await;
        // Task 1 would end last by the prior but has not measured its rate (its streams wait for
        // another input); task 2 is measured and ends in five seconds: it is the one asked.
        report(&broker, 1, 2, 8_000_000, 1);
        if let Some((progress, _)) = broker.state().tasks[1].reported.as_mut() {
            progress.measured = false;
        }
        report(&broker, 2, 2, 5_000_000, 1);
        let Answer::Release(_, _, release) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        assert_eq!(release.task, 2);
    }

    /// Records what `task` reports `ago`: its one stream free of its piece in `inflight_us`, then
    /// `pieces` of these bytes queued, read at `rate_mib` MiB/s.
    fn report_queue(
        broker: &ScanBroker,
        task: usize,
        inflight_us: u64,
        pieces: &[u64],
        rate_mib: u64,
        ago: Duration,
    ) {
        let rate = rate_mib * MIB;
        let read: u64 = pieces.iter().map(|bytes| bytes * 1_000_000 / rate).sum();
        let progress = ScanProgress {
            streams: 1,
            queued: pieces.len() as u32,
            queued_bytes: pieces.iter().sum(),
            rate,
            free_in: vec![inflight_us + read],
            finish_in: inflight_us + read,
            taken_bytes: 1,
            measured: true,
            inflight_free_in: vec![inflight_us],
            queued_pieces: pieces.to_vec(),
            ..Default::default()
        };
        let at = Instant::now().checked_sub(ago).unwrap();
        broker.state().tasks[task].reported = Some((progress, at));
    }

    #[tokio::test]
    async fn a_task_not_heard_from_is_not_asked_until_it_tells_a_queue_that_would_give() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        // Task 1 has not measured its rate, so it has told nothing: it is not asked.
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["wait"]);
        // It tells that its stream reads a slow piece for 200 ms, with 1 MiB queued behind it,
        // 10 ms at 100 MiB/s: the asker would read that much sooner.
        let mut told = request(1, 1, 0, 100);
        told.report = true;
        if let Some(progress) = told.progress.as_mut() {
            progress.inflight_free_in = vec![200_000];
            progress.queued_pieces = vec![MIB];
            progress.finish_in = 210_000;
        }
        broker.note(&told);
        let Answer::Release(_, _, release) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        assert_eq!(release.task, 1);
    }

    #[tokio::test]
    async fn a_task_silent_since_it_started_long_ago_is_asked() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["wait"]);
        // Its streams may wait for another input, or its reports may be lost: its answer tells.
        broker.state().tasks[1].started = Instant::now().checked_sub(REPORT_TRUSTED);
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 0, 100))),
            ["release"]
        );
    }

    #[tokio::test]
    async fn a_report_that_arrives_after_a_later_one_is_ignored() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        let told = |sequence: u64, queued: u32| {
            let mut told = request(1, queued, 0, 100);
            told.report = true;
            if let Some(progress) = told.progress.as_mut() {
                progress.sequence = sequence;
            }
            told
        };
        broker.note(&told(2, 5));
        broker.note(&told(1, 9));
        let queued = broker.state().tasks[1]
            .reported
            .as_ref()
            .map(|(p, _)| p.queued);
        assert_eq!(queued, Some(5));
        broker.note(&told(3, 4));
        let queued = broker.state().tasks[1]
            .reported
            .as_ref()
            .map(|(p, _)| p.queued);
        assert_eq!(queued, Some(4));
    }

    #[tokio::test]
    async fn a_queue_that_would_give_none_is_not_asked_while_its_report_holds() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        // 150 ms ago task 1's stream had 155 ms left of its piece and 1 MiB queued (10 ms): even
        // 10% slower, it ends in about 33 ms. The asker's stream is busy for 40 ms more: it could
        // not read the piece sooner. Not asked, though the report is older than a look.
        report_queue(&broker, 1, 155_000, &[MIB], 100, Duration::from_millis(150));
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 40_000, 100))),
            ["wait"]
        );
        // Had the piece in flight 200 ms left instead, the asker would end sooner with the
        // queued one: asked.
        report_queue(&broker, 1, 200_000, &[MIB], 100, Duration::from_millis(150));
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 40_000, 100))),
            ["release"]
        );
    }

    #[tokio::test]
    async fn a_report_older_than_it_is_trusted_for_is_asked_again() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        report_queue(&broker, 1, 155_000, &[MIB], 100, REPORT_TRUSTED);
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 40_000, 100))),
            ["release"]
        );
    }

    #[tokio::test]
    async fn only_an_asker_with_nothing_queued_has_another_task_asked_to_give_up_pieces() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (
                vec![piece("b0", MIB), piece("b1", MIB), piece("b2", MIB)],
                vec![],
            ),
        ])
        .await;
        report(&broker, 1, 2, 5_000_000, 1);
        // Answered at once, to ask again once a stream of it is free, as its progress says.
        let Answer::Later(after) = answer(&broker, &request(0, 1, 30_000, 100)) else {
            panic!("expected to ask again later");
        };
        assert_eq!(after, Duration::from_millis(30));
        assert_eq!(
            granted(answer(&broker, &request(0, 0, 0, 100))),
            ["release"]
        );
    }

    #[tokio::test]
    async fn pieces_given_up_go_to_the_task_they_were_given_up_for_and_a_rerun_reads_the_rest() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (
                vec![piece("b0", MIB), piece("b1", MIB), piece("b2", MIB)],
                vec![],
            ),
        ])
        .await;
        report(&broker, 1, 2, 5_000_000, 1);
        let Answer::Release(id, worker, release) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        assert_eq!((worker.as_str(), release.task), ("w1", 1));
        // While it is asked, the asker waits.
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["wait"]);
        let released = WorkReleased {
            ranges: vec![PieceKey::of(&piece("b2", MIB)).released()],
            progress: None,
            gone: false,
        };
        {
            let mut state = broker.state();
            let asked = state.releasing.remove(&id).unwrap();
            state.tasks[1].releasing = None;
            assert!(state.released(asked, released, 7));
        }
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["b2"]);
        let ledger = broker.ledger();
        assert!(ledger.once, "{ledger:?}");
        assert_eq!(ledger.held, [2, 2]);
        // Both reruns read what their first runs held.
        let rerun = broker.start(1, "w9").unwrap();
        assert_eq!(rerun.instance, 1);
        assert_eq!(rerun.removed, [PieceKey::of(&piece("b2", MIB)).released()]);
        assert!(rerun.added.is_none());
        let rerun = broker.start(0, "w8").unwrap();
        assert!(rerun.removed.is_empty());
        assert_eq!(rerun.added.unwrap().file_tables.len(), 0);
        // A request of a first run is stale.
        assert_eq!(granted(answer(&broker, &request(1, 0, 0, 100))), ["done"]);
    }

    #[tokio::test]
    async fn a_late_answer_of_an_earlier_run_moves_nothing() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        report(&broker, 1, 1, 5_000_000, 1);
        let Answer::Release(id, _, _) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        broker.start(1, "w9").unwrap();
        let released = WorkReleased {
            ranges: vec![PieceKey::of(&piece("b1", MIB)).released()],
            ..Default::default()
        };
        let mut state = broker.state();
        let asked = state.releasing.remove(&id).unwrap();
        assert!(!state.released(asked, released, 7));
        assert!(state.tail.is_empty());
        drop(state);
        assert_eq!(broker.ledger().held, [1, 2]);
    }

    #[tokio::test]
    async fn a_victim_s_queue_is_what_it_reports_after_giving_up_pieces() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (
                vec![piece("b0", MIB), piece("b1", MIB), piece("b2", MIB)],
                vec![],
            ),
        ])
        .await;
        report(&broker, 1, 3, 5_000_000, 1);
        let release = |queued: Option<u32>| {
            let Answer::Release(id, _, _) = answer(&broker, &request(0, 0, 0, 100)) else {
                panic!("expected a release");
            };
            let mut state = broker.state();
            let asked = state.releasing.remove(&id).unwrap();
            state.tasks[1].releasing = None;
            state.tasks[1].refused = None;
            let released = WorkReleased {
                ranges: vec![
                    PieceKey::of(&piece(if queued.is_some() { "b2" } else { "b1" }, MIB))
                        .released(),
                ],
                progress: queued.and_then(|queued| request(1, queued, 4_000_000, 1).progress),
                gone: false,
            };
            assert!(state.released(asked, released, 7));
            state.tasks[1].reported.as_ref().unwrap().0.queued
        };
        // Its report counts the queue after what it gave up.
        assert_eq!(release(Some(2)), 2);
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["b2"]);
        // Without one, what it gave up comes off what it last reported.
        assert_eq!(release(None), 1);
    }

    #[tokio::test]
    async fn a_piece_given_up_that_the_task_did_not_hold_fails_the_scan() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        report(&broker, 1, 1, 5_000_000, 1);
        let Answer::Release(id, _, _) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        let released = WorkReleased {
            ranges: vec![PieceKey::of(&piece("a0", MIB)).released()],
            ..Default::default()
        };
        let mut state = broker.state();
        let asked = state.releasing.remove(&id).unwrap();
        state.released(asked, released, 7);
        drop(state);
        assert!(broker.check().is_err());
    }

    #[tokio::test]
    async fn pieces_kept_for_a_task_that_ended_go_back_to_their_home() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        report(&broker, 1, 1, 5_000_000, 1);
        let Answer::Release(id, _, _) = answer(&broker, &request(0, 0, 0, 100)) else {
            panic!("expected a release");
        };
        {
            let mut state = broker.state();
            let asked = state.releasing.remove(&id).unwrap();
            state.tasks[1].releasing = None;
            let released = WorkReleased {
                ranges: vec![PieceKey::of(&piece("b1", MIB)).released()],
                ..Default::default()
            };
            state.released(asked, released, 7);
        }
        // The thief ends early, before it took them.
        let mut ended = request(0, 0, 0, 100);
        ended.ended = true;
        assert_eq!(granted(answer(&broker, &ended)), ["done"]);
        assert_eq!(granted(answer(&broker, &request(1, 0, 0, 100))), ["b1"]);
        assert!(broker.ledger().once);
    }

    #[tokio::test]
    async fn a_task_that_runs_out_wakes_the_requests_held_for_it() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        report(&broker, 1, 1, 1_000, 100);
        let woken = broker.changed.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        // Still holding one: no one is woken.
        let _ = answer(&broker, &request(1, 1, 1_000, 100));
        let waited = tokio::time::timeout(Duration::from_millis(1), woken.as_mut()).await;
        assert!(waited.is_err());
        // Out of pieces: the held requests look again.
        let _ = answer(&broker, &request(1, 0, 0, 100));
        let waited = tokio::time::timeout(Duration::from_millis(1), woken.as_mut()).await;
        assert!(waited.is_ok());
    }

    #[tokio::test]
    async fn no_more_come_only_once_the_tail_is_empty_and_the_others_drained() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB)], vec![]),
        ])
        .await;
        // The other has nothing queued: no more come.
        report(&broker, 1, 0, 1_000, 100);
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["done"]);
        // Until the other learns so too, its own request is answered the same.
        assert_eq!(granted(answer(&broker, &request(1, 0, 0, 100))), ["done"]);
        let ledger = broker.ledger();
        assert_eq!(ledger.done, [true, true]);
        broker.check().unwrap();
    }

    #[tokio::test]
    async fn a_task_whose_output_nobody_asked_for_is_not_waited_for() {
        let planned = vec![
            PlannedTask {
                worker: "w0".into(),
                streams: 1,
                up_front: vec![piece("a0", MIB)],
                tail: vec![],
            },
            PlannedTask {
                worker: "w1".into(),
                streams: 1,
                up_front: vec![piece("b0", MIB), piece("b1", MIB)],
                tail: vec![],
            },
        ];
        let priors = Priors {
            rate: 100.0 * MIB as f64,
            cold_us: 0.0,
            cold_slowdown: 1.0,
            store_costs: (0.0, 1.0),
            measure: false,
        };
        let broker = ScanBroker::new(
            &cluster().await,
            Arc::from("q"),
            7,
            "s3://b".into(),
            priors,
            planned,
            HashMap::new(),
        );
        broker.start(0, "w0").unwrap();
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["done"]);
        // One that was asked for and has yet to start is waited for.
        let broker = ScanBroker::new(
            &cluster().await,
            Arc::from("q"),
            7,
            "s3://b".into(),
            priors,
            vec![
                PlannedTask {
                    worker: "w0".into(),
                    streams: 1,
                    up_front: vec![piece("a0", MIB)],
                    tail: vec![],
                },
                PlannedTask {
                    worker: "w1".into(),
                    streams: 1,
                    up_front: vec![piece("b0", MIB)],
                    tail: vec![],
                },
            ],
            HashMap::new(),
        );
        broker.start(0, "w0").unwrap();
        broker.expect(1);
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["wait"]);
        // For a while: its stream may wait for the others' to be read first, and it reads all
        // it holds once it starts.
        broker.state().tasks[1].expected_at = Some(Instant::now() - 2 * STALLED);
        assert_eq!(granted(answer(&broker, &request(0, 0, 0, 100))), ["done"]);
    }

    #[tokio::test]
    async fn pieces_given_up_for_a_task_that_does_not_ask_go_back_after_a_while() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB)], vec![]),
            (vec![piece("c0", MIB)], vec![]),
        ])
        .await;
        // Task 1 gave up a piece for task 0, which is busy downstream and does not ask.
        {
            let mut state = broker.state();
            state.tasks[1].held.remove(&PieceKey::of(&piece("b0", MIB)));
            state.tail.push(TailPiece {
                key: PieceKey::of(&piece("b0", MIB)),
                bytes: MIB,
                home: 1,
                reserved: Some(0),
                since: Instant::now(),
            });
        }
        report(&broker, 0, 1, 1_000_000, 100);
        report(&broker, 1, 0, 0, 100);
        // Task 2 is idle: the piece waits for task 0 while it still may ask.
        assert_ne!(granted(answer(&broker, &request(2, 0, 0, 100))), ["b0"]);
        {
            let mut state = broker.state();
            state.releasing.clear();
            state.tasks[0].releasing = None;
            state.tail[0].since = Instant::now() - 2 * STALLED;
        }
        // Then it is its home's, which reads it warm.
        assert_eq!(granted(answer(&broker, &request(1, 0, 0, 100))), ["b0"]);
        assert!(broker.ledger().once);
    }

    #[tokio::test]
    async fn a_task_told_no_more_come_whose_queue_is_gone_is_drained() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![]),
            (vec![piece("b0", MIB), piece("b1", MIB)], vec![]),
        ])
        .await;
        // The first was told no more come, with a piece still queued as it last said.
        report(&broker, 0, 1, 0, 100);
        broker.state().tasks[0].done = true;
        let Answer::Release(id, _, _) = answer(&broker, &request(1, 0, 0, 100)) else {
            panic!("expected a release");
        };
        {
            let mut state = broker.state();
            let asked = state.releasing.remove(&id).unwrap();
            state.tasks[0].releasing = None;
            let gone = WorkReleased {
                gone: true,
                ..Default::default()
            };
            assert!(state.released(asked, gone, 7));
        }
        assert_eq!(granted(answer(&broker, &request(1, 0, 0, 100))), ["done"]);
    }

    #[tokio::test]
    async fn every_task_done_with_pieces_left_in_the_tail_fails_the_scan() {
        let broker = broker(vec![
            (vec![piece("a0", MIB)], vec![piece("t", MIB)]),
            (vec![piece("b0", MIB)], vec![]),
        ])
        .await;
        {
            let mut state = broker.state();
            for task in &mut state.tasks {
                task.done = true;
            }
        }
        assert!(broker.check().is_err());
        // Unless a task ended early, which takes its rows as not needed.
        broker.state().tasks[1].ended = true;
        broker.check().unwrap();
    }

    #[test]
    fn the_tail_is_the_smallest_pieces_within_its_share() {
        let pieces = vec![
            file("a", 100),
            file("b", 10),
            file("c", 50),
            file("d", 20),
            file("e", 5),
            file("f", 80),
        ];
        // 265 bytes; a quarter is 66: e, b and d (35), then c would pass it.
        let (kept, tail) = hold_back(pieces.clone(), 1, 0.25);
        let names = |files: &[PartitionedFile]| {
            files
                .iter()
                .map(|f| f.object_meta.location.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&tail), ["e", "b", "d"]);
        assert_eq!(kept.len(), 3);
        // Two pieces per stream stay.
        let (kept, tail) = hold_back(pieces.clone(), 3, 0.25);
        assert_eq!(kept.len(), 6);
        assert!(tail.is_empty());
        let (_, tail) = hold_back(pieces, 1, 0.0);
        assert!(tail.is_empty());
    }
}
