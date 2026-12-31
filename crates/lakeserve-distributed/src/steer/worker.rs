//! A worker's side of steered scans: the queue each steered scan's streams share, which the
//! worker fills from the coordinator as it runs low and from which it gives unstarted pieces to
//! other workers when the coordinator relays their requests.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_datasource::file_stream::{FileFeed, SharedWorkSource, WorkObserver};
use lakeserve_common_datafusion::scan::{Steered, steered};
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_mesh::proto::{
    OwnedRange, Peer, ScanProgress, SteeredScan, WorkGrant, WorkRelease, WorkReleased, WorkRequest,
};
use lakeserve_mesh::{Frame, FrameKind, MeshError, Mux};
use prost::Message;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::files::{PieceKey, bytes, cost, decode_grant, part_of};
use super::model::{
    Access, Candidate, REPORT_SLACK, REPORT_SLACK_US, RateEstimate, Release, Speed,
    candidates_from_back, thief_side,
};
use super::{STEERING, SteeringCounters};

/// The most queued pieces whose bytes a queue reports, for the coordinator to decide as the
/// queue would whether it gives any up: a longer queue is asked whatever it holds.
const MAX_REPORTED_PIECES: usize = 512;

/// How often a queue that takes no piece looks whether it ends later than it told the
/// coordinator, as when its streams read slow pieces.
const REPORT_TICK: Duration = Duration::from_millis(20);

/// A queued piece as a release decides on it: its bytes, the part of its range it is if it is
/// one, and its key.
type Queued = (u64, Option<(PieceKey, usize)>, PieceKey);
use crate::error::worker_lost;
use crate::peer_blocks::PeerBlocks;

/// Which steered scan a queue is, on this worker.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct QueueKey {
    /// The coordinator, which numbers its queries' scans.
    coordinator: String,
    query: String,
    scan: u32,
    task: u32,
}

/// The queues of the steered scans that run on this worker.
#[derive(Debug, Default)]
pub(crate) struct SteeredQueues {
    queues: Mutex<HashMap<QueueKey, Weak<ScanQueue>>>,
}

/// What a task holds of the steered scans of its stages: the queues stay registered, and their
/// requests run, until it is dropped with the task's stage.
#[derive(Debug, Default)]
pub(crate) struct Steering {
    queues: Vec<Arc<ScanQueue>>,
    loops: Vec<JoinHandle<()>>,
}

impl Drop for Steering {
    fn drop(&mut self) {
        for request in &self.loops {
            request.abort();
        }
        // The coordinator learns that each scan ended, so that no request waits for it: one that
        // ends before it was told no more pieces come took what it holds as read, as its
        // operators chose; one that was told took all it held.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        for queue in &self.queues {
            let early = queue.feed().take().is_some();
            let request = WorkRequest {
                query_id: queue.key.query.clone(),
                scan: queue.key.scan,
                task: queue.key.task,
                instance: queue.instance,
                progress: None,
                ended: early,
                drained: !early,
                report: false,
            };
            let mux = queue.mux.clone();
            runtime.spawn(async move {
                if let Err(e) = ask(&mux, &request).await {
                    log::debug!("cannot tell the coordinator a steered scan ended: {e}");
                }
            });
        }
    }
}

/// The queue of a steered scan on this worker, which its streams take pieces from.
#[derive(Debug)]
struct ScanQueue {
    key: QueueKey,
    instance: u32,
    source: SharedWorkSource,
    /// Until the coordinator says no more pieces come; then the streams end once the queue is
    /// empty.
    feed: Mutex<Option<FileFeed>>,
    progress: Arc<Progress>,
    streams: usize,
    /// The connection to the coordinator.
    mux: Mux,
    /// What a piece costs on this worker away from its cache, and what a stream is taken to read
    /// before it measured.
    cold_us: f64,
    cold_slowdown: f64,
    store_costs: (f64, f64),
    prior_rate: f64,
    /// What the coordinator was last told of the queue, and how many reports it made: the
    /// coordinator keeps the latest of those that cross on the way.
    told: Mutex<Told>,
    sequence: AtomicU64,
    /// Where the owners of the pieces given to the queue are learned, for the worker's cache to
    /// read them from theirs; none unless the workers read peers' caches.
    owners: Option<Owners>,
    /// Where it is learned that the coordinator planned the files given to the queue, of the store
    /// at the URL; none unless the session reads peers' caches.
    planned: Option<(Arc<PeerBlocks>, ObjectStoreUrl)>,
}

/// The worker's directory of the owners of ranges, with where to reach the task's peers.
#[derive(Debug)]
struct Owners {
    blocks: Arc<PeerBlocks>,
    peers: Arc<[Peer]>,
}

impl Owners {
    fn learn(&self, ranges: &[OwnedRange]) {
        if !ranges.is_empty() {
            self.blocks.learn(&self.peers, ranges);
        }
    }
}

/// What a queue last told the coordinator, in microseconds from its start: the coordinator
/// decides from it whether to ask the queue to give up pieces, so the queue tells again when
/// that would change.
#[derive(Debug, Default)]
struct Told {
    at: u64,
    /// When the queue said it would be read.
    finish_at: Option<u64>,
    measured: bool,
    /// Whether the coordinator should hear the queue's progress now.
    due: bool,
    /// When the queue last looked whether it should tell.
    checked: u64,
}

impl Told {
    fn tell(&mut self, progress: &ScanProgress, now: u64) {
        *self = Told {
            at: now,
            finish_at: Some(now + progress.finish_in),
            measured: progress.measured,
            due: false,
            checked: now,
        };
    }
}

/// What the streams of a queue did, as the queue tells it.
#[derive(Debug)]
struct Progress {
    started: Instant,
    state: Mutex<ProgressState>,
    /// Wakes the request loop when the queue runs low or a stream waits.
    changed: Notify,
    /// How few queued pieces count as running low: one per stream.
    low: usize,
}

#[derive(Debug, Default)]
struct ProgressState {
    estimate: RateEstimate,
}

impl Progress {
    fn now(&self) -> u64 {
        self.started.elapsed().as_micros() as u64
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ProgressState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl WorkObserver for Progress {
    // Runs under the queue's lock: the lock order is the queue's, then the progress's, never the
    // other way round.
    fn taken(&self, file: &PartitionedFile, queued: usize) {
        let now = self.now();
        self.state().estimate.taken(cost(file), bytes(file), now);
        if queued <= self.low {
            self.changed.notify_one();
        }
    }

    fn finished(&self, cost: u64) {
        self.state().estimate.finished(cost);
        // The request loop tells the coordinator if the queue now ends later than it said.
        self.changed.notify_one();
    }

    fn waiting(&self, _waiting: usize) {
        self.changed.notify_one();
    }
}

impl ScanQueue {
    /// What the queue holds and how fast its streams go, now: when each stream would be free
    /// once the queue is read, as a worker that asks for more is told to the one asked to give.
    fn progress(&self) -> ScanProgress {
        // The queue first: its lock is not taken under the progress's.
        let (queued, queued_bytes) = self.queued();
        let waiting = self.source.waiting();
        let now = self.progress.now();
        let state = self.progress.state();
        let rate = state.estimate.rate(now, self.streams, self.prior_rate);
        let measured = state.estimate.measured(now);
        let mut slots = state.estimate.slots(now, self.streams, rate);
        let (taken_bytes, inflight_bytes) = (
            state.estimate.taken_bytes(),
            state.estimate.inflight_bytes(),
        );
        drop(state);
        let inflight_free_in = slots.free_times().into_iter().map(|t| t as u64).collect();
        let speed = self.speed(rate);
        for bytes in &queued_bytes {
            slots.run(speed.warm_us(*bytes));
        }
        let finish_in = slots.makespan() as u64;
        ScanProgress {
            streams: self.streams as u32,
            waiting: waiting as u32,
            queued: queued as u32,
            queued_bytes: queued_bytes.iter().sum(),
            taken_bytes,
            inflight_bytes,
            rate: rate as u64,
            free_in: slots.free_times().into_iter().map(|t| t as u64).collect(),
            finish_in,
            cold_cost: self.cold_us as u64,
            cold_slowdown: (self.cold_slowdown * 1000.0) as u32,
            measured,
            inflight_free_in,
            queued_pieces: match queued_bytes.len() <= MAX_REPORTED_PIECES {
                true => queued_bytes,
                false => vec![],
            },
            sequence: self.sequence.fetch_add(1, Ordering::Relaxed) + 1,
        }
    }

    /// The progress to send the coordinator, noted as what it was last told.
    fn report(&self) -> ScanProgress {
        let progress = self.progress();
        self.told().tell(&progress, self.progress.now());
        progress
    }

    /// The progress to tell the coordinator unasked, if it should hear it: once the queue's rate
    /// is measured, after it was given pieces, and whenever it would end later than it last told
    /// by more than the slack the coordinator allows for ([`REPORT_SLACK`]), while it ends late
    /// enough that another worker could still read a piece of it sooner. Looked at once per
    /// [`REPORT_TICK`] at most, as working out the queue's end walks the queue.
    fn report_due(&self) -> Option<ScanProgress> {
        let now = self.progress.now();
        {
            let mut told = self.told();
            if !told.due && now.saturating_sub(told.checked) < REPORT_TICK.as_micros() as u64 {
                return None;
            }
            told.checked = now;
        }
        let progress = self.progress();
        let now = self.progress.now();
        let mut told = self.told();
        let finish_at = now + progress.finish_in;
        let late = told.finish_at.is_some_and(|told_finish| {
            let left = told_finish.saturating_sub(told.at) as f64;
            finish_at as f64 > told_finish as f64 + (left * REPORT_SLACK).max(REPORT_SLACK_US)
        });
        let could_move = progress.finish_in as f64 > self.cold_us + REPORT_SLACK_US;
        let due = told.due || (progress.measured && !told.measured) || (late && could_move);
        if !due {
            return None;
        }
        told.tell(&progress, now);
        Some(progress)
    }

    fn told(&self) -> std::sync::MutexGuard<'_, Told> {
        self.told.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the queue ran low, or a stream waits for a piece: the coordinator is asked for
    /// more.
    fn low(&self) -> bool {
        self.source.queued() <= self.progress.low || self.source.waiting() > 0
    }

    fn speed(&self, rate: f64) -> Speed {
        Speed {
            rate,
            cold_us: self.cold_us,
            cold_slowdown: self.cold_slowdown,
        }
    }

    /// The count of queued pieces and the bytes of each, in the order the streams take them.
    fn queued(&self) -> (usize, Vec<u64>) {
        let mut bytes = vec![];
        self.source.take_back(|queued| {
            bytes = queued.iter().map(super::files::bytes).collect();
            vec![]
        });
        (bytes.len(), bytes)
    }

    /// Gives up the unstarted pieces that the worker `thief`, which a piece reaches after the
    /// request's latency, would finish sooner than this one: their ranges.
    ///
    /// A queue whose rate is not measured yet gives up nothing: it has shown no slowness, as when
    /// its streams wait for the rows of another input before they read. And the thief is taken to
    /// read this queue's pieces no faster than the scan's other tasks read theirs, or than this
    /// one would without the CPU demand it has beyond the thief's ([`thief_rate`]).
    fn release(&self, thief: &ScanProgress, request: &WorkRelease) -> Vec<PieceKey> {
        let (latency, thief_busy) = (request.latency, request.thief_busy_permille);
        // Decided on a copy of the queue, so that the streams do not wait on the decision, and
        // taken back only as far as the copy still holds.
        let mut snapshot: Vec<Queued> = vec![];
        self.source.take_back(|queued| {
            snapshot = queued
                .iter()
                .map(|file| (bytes(file), part_of(file), PieceKey::of(file)))
                .collect();
            vec![]
        });
        if snapshot.is_empty() {
            return vec![];
        }
        let now = self.progress.now();
        let (rate, victim_slots) = {
            let state = self.progress.state();
            if !state.estimate.measured(now) {
                return vec![];
            }
            let rate = state.estimate.rate(now, self.streams, self.prior_rate);
            (rate, state.estimate.slots(now, self.streams, rate))
        };
        let (thief_slots, thief_speed) = thief_side(
            thief,
            latency as f64,
            rate,
            request.peer_rate,
            request.victim_demand_permille,
            request.thief_demand_permille,
        );
        let bytes: Vec<u64> = snapshot.iter().map(|(bytes, _, _)| *bytes).collect();
        let mut candidates: Vec<Candidate> =
            candidates_from_back(&bytes, |position| snapshot[position].1.clone());
        if let Some(peer_default) = request.peer_default {
            let local: HashSet<_> = request.local_pieces.iter().copied().collect();
            let exceptions: HashSet<_> = request.other_remote_pieces.iter().copied().collect();
            let access = |candidate: &Candidate| {
                let key = snapshot[candidate.positions[0]].2.fingerprint();
                if local.contains(&key) {
                    Access::Local
                } else if peer_default != exceptions.contains(&key) {
                    Access::Peer
                } else {
                    Access::Store
                }
            };
            candidates.sort_by_cached_key(access);
            let mut store = self.store_costs;
            if let Some(micros) = request.store_cost_us {
                store.0 = micros as f64;
            }
            for candidate in &mut candidates {
                let speed = thief_speed.for_access(access(candidate), store);
                candidate.read_us = Some(speed.cold_us(candidate.bytes));
            }
        }
        let release = Release {
            queue: &bytes,
            victim_slots,
            victim: self.speed(rate),
            thief_slots,
            thief: thief_speed,
            thief_busy: thief_busy.map_or(1.0, |permille| f64::from(permille) / 1000.0),
        };
        let chosen = release.choose(&candidates);
        if log::log_enabled!(log::Level::Debug) && !chosen.is_empty() {
            let moved: u64 = chosen.iter().map(|&c| candidates[c].bytes).sum();
            log::debug!(
                "steered scan {:?} gives up {} of {} pieces ({moved} of {} bytes): rate {:.0} B/s \
                 on {} streams, ends in {:.0} us; thief rate {:.0} B/s (own {}, peers {:?}) on {} \
                 streams, first free in {:.0} us, busy {:?}; demand victim {:?} thief {:?}; \
                 victim {}; thief taken {} inflight {} queued {} waiting {}",
                self.key,
                chosen.len(),
                bytes.len(),
                bytes.iter().sum::<u64>(),
                rate,
                self.streams,
                release
                    .victim_slots
                    .makespan_of(bytes.iter().map(|b| release.victim.warm_us(*b))),
                thief_speed.rate,
                thief.rate,
                request.peer_rate,
                release.thief_slots.len(),
                release.thief_slots.first_free(),
                thief_busy,
                request.victim_demand_permille,
                request.thief_demand_permille,
                self.progress.state().estimate.describe(now),
                thief.taken_bytes,
                thief.inflight_bytes,
                thief.queued,
                thief.waiting,
            );
        }
        let keys: HashSet<PieceKey> = chosen
            .iter()
            .flat_map(|&c| candidates[c].positions.iter())
            .map(|&p| snapshot[p].2.clone())
            .collect();
        if keys.is_empty() {
            return vec![];
        }
        // Each chosen range with all of its parts still queued; a range some of whose parts a
        // stream took meanwhile stays.
        let taken = self.source.take_back(|queued| {
            let mut found: HashMap<&PieceKey, (Vec<usize>, usize)> = HashMap::new();
            let held: Vec<PieceKey> = queued.iter().map(PieceKey::of).collect();
            for (position, (file, key)) in queued.iter().zip(&held).enumerate() {
                if keys.contains(key) {
                    let of = part_of(file).map_or(1, |(_, of)| of);
                    let entry = found.entry(key).or_insert((vec![], of));
                    entry.0.push(position);
                }
            }
            found
                .into_values()
                .filter(|(positions, of)| positions.len() == *of)
                .flat_map(|(positions, _)| positions)
                .collect()
        });
        let mut released: Vec<PieceKey> = taken.iter().map(PieceKey::of).collect();
        released.sort_unstable();
        released.dedup();
        SteeringCounters::add(&STEERING.released_pieces, released.len());
        // A queue that gave up much may run low: it asks for more as it would have.
        if !released.is_empty() && self.low() {
            self.progress.changed.notify_one();
        }
        released
    }

    fn feed(&self) -> std::sync::MutexGuard<'_, Option<FileFeed>> {
        self.feed.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl SteeredQueues {
    fn queues(&self) -> std::sync::MutexGuard<'_, HashMap<QueueKey, Weak<ScanQueue>>> {
        self.queues.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn register(&self, queue: &Arc<ScanQueue>) {
        let mut queues = self.queues();
        queues.retain(|_, queue| queue.strong_count() > 0);
        queues.insert(queue.key.clone(), Arc::downgrade(queue));
    }

    /// What the queue `request` names gives up for the worker it describes: nothing if the queue
    /// is not here, ended, or is of another run of its task.
    pub(crate) fn release(&self, coordinator: &str, request: &WorkRelease) -> WorkReleased {
        let key = QueueKey {
            coordinator: coordinator.to_string(),
            query: request.query_id.clone(),
            scan: request.scan,
            task: request.task,
        };
        let queue = self.queues().get(&key).and_then(Weak::upgrade);
        let Some(queue) = queue.filter(|queue| queue.instance == request.instance) else {
            return WorkReleased {
                gone: true,
                ..Default::default()
            };
        };
        let ranges = match &request.thief {
            Some(thief) => queue.release(thief, request),
            None => vec![],
        };
        WorkReleased {
            ranges: ranges.into_iter().map(PieceKey::released).collect(),
            progress: Some(queue.report()),
            gone: false,
        }
    }
}

/// Where a task's steered scans ask for more.
pub(crate) struct SteerContext<'a> {
    pub(crate) queues: &'a Arc<SteeredQueues>,
    pub(crate) coordinator: &'a str,
    pub(crate) mux: &'a Mux,
    pub(crate) query: &'a str,
    pub(crate) ctx: &'a Arc<TaskContext>,
    /// The worker's directory of the owners of ranges, if it reads peers' caches.
    pub(crate) blocks: Option<&'a Arc<PeerBlocks>>,
    /// The workers of the task's query, with where to reach them.
    pub(crate) peers: &'a [Peer],
}

/// `plan` with each scan of `scans` reading from a queue of its own, which this worker fills
/// from the coordinator and gives pieces from; and what keeps the queues running. Call it on the
/// plan as it executes, after every step that rebuilds scans: a rebuilt scan would not read the
/// queue.
pub(crate) fn install(
    plan: Arc<dyn ExecutionPlan>,
    scans: &[SteeredScan],
    steer: &SteerContext<'_>,
    steering: &mut Steering,
) -> Result<Arc<dyn ExecutionPlan>> {
    if scans.is_empty() {
        return Ok(plan);
    }
    let options = &LakeserveOptions::of(steer.ctx.session_config().options())?.distributed;
    // Two queues of one scan would each read every piece the task holds.
    let mut seen = HashSet::new();
    let peers: Arc<[Peer]> = Arc::from(steer.peers);
    let installed = plan
        .transform_up(|node| {
            let Some(exec) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            let Some(tag) = steered(config) else {
                return Ok(Transformed::no(node));
            };
            let Some(scan) = scans
                .iter()
                .find(|scan| scan.scan == tag.scan && scan.task == tag.task)
            else {
                return internal_err!("the steered scan {} has no request entry", tag.scan);
            };
            if !seen.insert((tag.scan, tag.task)) {
                return internal_err!("the steered scan {} is twice in the task's plan", tag.scan);
            }
            let Some(mut files) = config.shared_file_order(steer.ctx.session_config().options())
            else {
                return internal_err!(
                    "the steered scan {} does not share its files between its streams",
                    tag.scan
                );
            };
            // A rerun reads what the first run was left with.
            if !scan.removed.is_empty() {
                let removed: HashSet<PieceKey> = scan
                    .removed
                    .iter()
                    .cloned()
                    .map(PieceKey::from_released)
                    .collect();
                files.retain(|file| !removed.contains(&PieceKey::of(file)));
            }
            let owners = match (steer.blocks, peers.is_empty()) {
                (Some(blocks), false) => Some(Owners {
                    blocks: Arc::clone(blocks),
                    peers: Arc::clone(&peers),
                }),
                _ => None,
            };
            let planned = (steer.blocks.filter(|_| options.peer_cache_reads))
                .map(|blocks| (Arc::clone(blocks), config.object_store_url.clone()));
            let (cold_us, cold_slowdown) = super::model::cold_costs(
                options.dynamic_scans_cold_us as f64,
                options.dynamic_scans_cold_percent as f64 / 100.0,
                owners.is_some() && scan.peer_reads,
            );
            if let Some(added) = &scan.added {
                if let Some(owners) = &owners {
                    owners.learn(&added.owned_ranges);
                }
                let added = decode_grant(steer.ctx, added, tag)?;
                if let Some((blocks, store)) = &planned {
                    blocks.learn_planned(steer.coordinator, store, &added);
                }
                files.extend(added);
            }
            let streams = config.file_groups.len().max(1);
            let progress = Arc::new(Progress {
                started: Instant::now(),
                state: Mutex::default(),
                changed: Notify::new(),
                low: streams,
            });
            let (source, feed) = SharedWorkSource::seeded(
                files,
                streams,
                Some(Arc::clone(&progress) as Arc<dyn WorkObserver>),
            );
            let queue = Arc::new(ScanQueue {
                key: QueueKey {
                    coordinator: steer.coordinator.to_string(),
                    query: steer.query.to_string(),
                    scan: tag.scan,
                    task: tag.task,
                },
                instance: scan.instance,
                source: source.clone(),
                feed: Mutex::new(Some(feed)),
                progress,
                streams,
                mux: steer.mux.clone(),
                cold_us,
                cold_slowdown,
                store_costs: (
                    options.dynamic_scans_cold_us as f64,
                    options.dynamic_scans_cold_percent as f64 / 100.0,
                ),
                prior_rate: options.dynamic_scans_prior_rate as f64,
                told: Mutex::default(),
                sequence: AtomicU64::new(0),
                owners,
                planned,
            });
            steer.queues.register(&queue);
            steering.loops.push(tokio::spawn(request_more(
                Arc::clone(&queue),
                steer.mux.clone(),
                Arc::clone(steer.ctx),
                tag,
            )));
            steering.queues.push(queue);
            let exec = exec
                .clone()
                .with_execution_state(Arc::new(source) as Arc<dyn std::any::Any + Send + Sync>);
            Ok(Transformed::yes(Arc::new(exec) as Arc<dyn ExecutionPlan>))
        })?
        .data;
    let found = steering.queues.len();
    if found < scans.len() {
        return internal_err!(
            "{} of the task's {} steered scans are not in its plan",
            scans.len() - found,
            scans.len()
        );
    }
    Ok(installed)
}

/// Asks the coordinator for more pieces whenever the queue runs low, until it says none come:
/// then the streams end once they took what is queued. A request that fails ends the streams
/// with its error, since pieces the coordinator holds for this scan would otherwise go unread.
async fn request_more(queue: Arc<ScanQueue>, mux: Mux, ctx: Arc<TaskContext>, tag: Steered) {
    let error = loop {
        while !queue.low() {
            // The streams' progress wakes the loop, and at least every REPORT_TICK, as a stream
            // that reads a slow piece finishes none.
            let _ = tokio::time::timeout(REPORT_TICK, queue.progress.changed.notified()).await;
            if queue.low() {
                break;
            }
            if let Some(progress) = queue.report_due() {
                let report = WorkRequest {
                    query_id: queue.key.query.clone(),
                    scan: queue.key.scan,
                    task: queue.key.task,
                    instance: queue.instance,
                    progress: Some(progress),
                    ended: false,
                    drained: false,
                    report: true,
                };
                SteeringCounters::add(&STEERING.reports, 1);
                // Only advice: the streams read on whether or not it arrives, and a coordinator
                // that is gone fails the next request.
                let mux = mux.clone();
                tokio::spawn(async move {
                    if let Err(e) = ask(&mux, &report).await {
                        log::debug!("cannot tell the coordinator a steered scan's progress: {e}");
                    }
                });
            }
        }
        let request = WorkRequest {
            query_id: queue.key.query.clone(),
            scan: queue.key.scan,
            task: queue.key.task,
            instance: queue.instance,
            progress: Some(queue.report()),
            ended: false,
            drained: false,
            report: false,
        };
        SteeringCounters::add(&STEERING.requests, 1);
        let grant = match ask(&mux, &request).await {
            Ok(grant) => grant,
            Err(e) => break e,
        };
        let files = match decode_grant(&ctx, &grant, tag) {
            Ok(files) => files,
            Err(e) => break e,
        };
        // Before the streams can take them: the cache reads the blocks of those that others own
        // from their owners.
        if let Some(owners) = &queue.owners {
            owners.learn(&grant.owned_ranges);
        }
        if let Some((blocks, store)) = &queue.planned {
            blocks.learn_planned(&queue.key.coordinator, store, &files);
        }
        {
            let mut feed = queue.feed();
            let Some(open) = feed.as_ref() else {
                return;
            };
            if !files.is_empty() {
                open.push(files);
                // The coordinator's view of the queue lacks them.
                queue.told().due = true;
            }
            if grant.done {
                if let Some(feed) = feed.take() {
                    feed.finish();
                }
                return;
            }
        }
        if grant.files.is_empty() {
            wait_for_retry(&queue.source, &queue.progress.changed, grant.retry_after).await;
        }
    };
    log::warn!(
        "steered scan {} of query {}: asking for more failed: {error}",
        queue.key.scan,
        queue.key.query
    );
    if let Some(feed) = queue.feed().take() {
        feed.fail(error);
    }
}

/// A nonzero retry delay estimates when a stream will be free. If the last
/// queued piece is taken or released sooner, ask again now: other workers
/// can be waiting for this worker to report that it has no more to give up.
async fn wait_for_retry(source: &SharedWorkSource, changed: &Notify, retry_after: u64) {
    let wait = Duration::from_micros(retry_after.clamp(1_000, 1_000_000));
    if retry_after == 0 {
        // An empty answer to a parked request still needs its backoff.
        tokio::time::sleep(wait).await;
        return;
    }
    // Progress notifications coalesce. Check the queue before the first
    // wait too, in case it emptied while the reply was in flight.
    let _ = tokio::time::timeout(wait, async {
        while source.queued() > 0 {
            changed.notified().await;
        }
    })
    .await;
}

/// Sends `request` to the coordinator and returns its answer.
async fn ask(mux: &Mux, request: &WorkRequest) -> Result<WorkGrant> {
    let mut receiver = mux.open();
    let frame = Frame::new(
        FrameKind::WorkRequest,
        receiver.id(),
        request.encode_to_vec(),
    );
    mux.send(frame).await.map_err(lost)?;
    let message: Bytes = match receiver.next().await {
        Some(Ok(message)) => message,
        Some(Err(e)) => return Err(lost(e)),
        None => return Err(exec_datafusion_err!("the coordinator answered nothing")),
    };
    WorkGrant::decode(message).map_err(|e| DataFusionError::External(Box::new(e)))
}

fn lost(error: MeshError) -> DataFusionError {
    if error.is_retryable() {
        worker_lost(format!("asking the coordinator for more files: {error}"))
    } else {
        DataFusionError::External(Box::new(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_last_piece_wakes_a_retry_even_before_the_reply_arrives() {
        let source = SharedWorkSource::new([PartitionedFile::new("one", 1)], 1);
        let changed = Notify::new();
        let start = tokio::time::Instant::now();
        let retry = wait_for_retry(&source, &changed, 100_000);
        tokio::pin!(retry);
        assert!(futures::poll!(&mut retry).is_pending());
        changed.notify_one();
        assert!(futures::poll!(&mut retry).is_pending());
        source.take_back(|_| vec![0]);
        changed.notify_one();
        retry.await;
        wait_for_retry(&source, &changed, 100_000).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        wait_for_retry(&source, &changed, 0).await;
        assert_eq!(start.elapsed(), Duration::from_millis(1));
    }

    #[tokio::test(start_paused = true)]
    async fn progress_does_not_extend_the_retry_deadline() {
        let source = SharedWorkSource::new([PartitionedFile::new("one", 1)], 1);
        let changed = Notify::new();
        let start = tokio::time::Instant::now();
        let retry = wait_for_retry(&source, &changed, 100_000);
        tokio::pin!(retry);
        assert!(futures::poll!(&mut retry).is_pending());
        tokio::time::advance(Duration::from_millis(80)).await;
        changed.notify_one();
        retry.await;
        assert_eq!(start.elapsed(), Duration::from_millis(100));
    }
}
