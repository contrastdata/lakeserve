//! Background queries: they run on a runtime of lower OS priority, under a shared hold on a gate
//! that a query running again after it ran out of memory holds alone.
//!
//! On a node that runs its queries itself, a background query also starts only once the server's
//! memory has room for what it needs, beside the background queries that run: each counts as
//! needing what its plan held at most when it last ran, as SQL Server's memory grant feedback
//! sizes a plan's grant, or a heavy query's floor if it has not run. What the budget leaves must
//! hold that, the needs of the queries that started too recently for their memory to show, and
//! those of the queries that wait longer. Background queries each use every core, so one that
//! waits for another to end costs the node little, where ones that start together beyond the
//! memory spill to disk, which costs each of them many times its run. A query whose plan holds
//! little starts as soon as it fits, the first always starts, and none waits past
//! [`MEMORY_WAIT`].

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use futures::StreamExt;
use lakeserve_common_datafusion::error::UnavailableError;
use lakeserve_execution::memory_pool::ServerMemoryPool;
use lakeserve_memory::QueryMemory;
use tokio::runtime::Handle;
use tokio::sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, watch};
use tokio::time::Instant;
use twox_hash::XxHash3_64;

/// How long a query that ran out of memory waits to run alone among background queries before it
/// fails with its error.
pub(super) const RERUN_MEMORY_WAIT: Duration = Duration::from_secs(60);

/// How long a background query that started counts as needing what it needs beyond what the
/// server's memory shows: its operators allocate once it reads its first batches.
const SETTLING: Duration = Duration::from_secs(2);
/// How often a background query that waits for memory looks again, besides when one starts or
/// ends.
const MEMORY_POLL: Duration = Duration::from_millis(20);
/// The longest a background query waits for memory: past it, it starts as it would without the
/// wait, and spills what does not fit.
const MEMORY_WAIT: Duration = Duration::from_secs(60);
/// A query whose plan needs at most this share of a heavy query's floor starts as soon as the
/// memory holds it, ahead of queries that wait for more.
const SMALL_DIVISOR: usize = 8;
/// The plans whose needs the gate keeps; the least recently run are forgotten first.
const KEPT_NEEDS: usize = 4096;

/// The server's memory, as a background query's start asks about it.
pub(super) trait Room: Send + Sync {
    /// What the budget leaves now beyond what the process uses; `None` without a budget.
    fn room(&self) -> Option<usize>;
    /// What a heavy query may always hold: what a query whose plan has not run counts as needing.
    fn floor(&self) -> usize;
    /// What the process holds beyond what the allocator counts, and what it counts.
    fn slack(&self) -> (usize, usize) {
        (0, 1)
    }
}

impl Room for ServerMemoryPool {
    fn room(&self) -> Option<usize> {
        ServerMemoryPool::room(self)
    }

    fn floor(&self) -> usize {
        self.query_floor()
    }

    fn slack(&self) -> (usize, usize) {
        ServerMemoryPool::slack(self)
    }
}

/// What a query that takes `bytes` at its peak takes of the budget, with the slack the allocator
/// keeps beside them in the proportion it keeps beside all it counts now, at most as much again.
fn with_slack(bytes: usize, (slack, allocated): (usize, usize)) -> usize {
    let slack = (bytes as u128 * slack.min(allocated) as u128 / allocated.max(1) as u128) as usize;
    bytes.saturating_add(slack)
}

/// The memory of the query that a background query's plan runs as, once it runs.
pub(super) type QueryMemoryCell = Arc<OnceLock<Arc<QueryMemory>>>;

tokio::task_local! {
    /// Where the task that starts a background query keeps the memory of the query it runs as.
    pub(super) static RUNNING_QUERY: QueryMemoryCell;
}

/// Keeps `memory` as that of the background query whose task runs this, if it is one.
pub(super) fn running_as(memory: Option<Arc<QueryMemory>>) {
    if let Some(memory) = memory {
        let _ = RUNNING_QUERY.try_with(|cell| cell.set(memory));
    }
}

/// What tells a plan's runs apart from other plans': its display, which names its operators,
/// expressions and files.
pub(super) fn plan_key(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    XxHash3_64::oneshot(shown.as_bytes())
}

/// How a server runs background queries.
pub struct BackgroundOptions {
    /// A runtime whose threads have a lower OS priority than the others.
    pub runtime: Handle,
    /// Queries whose scans read more bytes than this run in the background.
    pub scan_bytes_threshold: u64,
    /// Background queries that may wait for a shared or exclusive hold to be released.
    pub max_waiting: usize,
}

/// Where background queries run, and the gate they pass.
#[derive(Debug)]
pub(super) struct Background {
    pub(super) runtime: Handle,
    pub(super) scan_bytes_threshold: u64,
    pub(super) gate: BackgroundGate,
    pub(super) fanout_writes: BackgroundGate,
}

impl Background {
    pub(super) fn new(options: BackgroundOptions, max_running: u16) -> Self {
        let BackgroundOptions {
            runtime,
            scan_bytes_threshold,
            max_waiting,
        } = options;
        Self {
            runtime,
            scan_bytes_threshold,
            gate: BackgroundGate::new(max_waiting, max_running),
            fanout_writes: BackgroundGate {
                progress: Some(watch::channel(()).0),
                ..BackgroundGate::new(max_waiting, 1)
            },
        }
    }
}

/// Background queries run under a shared hold on the gate, and a query that ran out of memory
/// runs again under an exclusive one, after the background queries running then.
#[derive(Debug)]
pub(super) struct BackgroundGate {
    lock: Arc<RwLock<()>>,
    progress: Option<watch::Sender<()>>,
    waiting: AtomicUsize,
    max_waiting: usize,
    /// The background queries that start once the memory has room for them.
    admission: Arc<Admission>,
}

/// The background queries that wait for memory and those that started, and what plans needed.
#[derive(Debug, Default)]
struct Admission {
    queries: Mutex<Queries>,
    needs: Mutex<Needs>,
    /// Woken as a query starts or ends.
    changed: Notify,
}

#[derive(Debug, Default)]
struct Queries {
    /// What each query that waits needs, in turn.
    waiting: BTreeMap<u64, usize>,
    /// When each query that runs started, and what it counts as needing.
    started: HashMap<u64, (Instant, usize)>,
    next: u64,
}

/// What plans held at most when they last ran, and when they last ran.
#[derive(Debug, Default)]
struct Needs {
    needs: HashMap<u64, (usize, u64)>,
    runs: u64,
}

impl Needs {
    fn get(&mut self, plan: u64) -> Option<usize> {
        self.runs += 1;
        let runs = self.runs;
        self.needs.get_mut(&plan).map(|(need, ran)| {
            *ran = runs;
            *need
        })
    }

    /// Keeps that a run of `plan` held `peak` at most: its need rises to that at once and falls
    /// by at most an eighth per run, since a run that spilled for want of memory held less than
    /// its plan needs.
    fn keep(&mut self, plan: u64, peak: usize) {
        self.runs += 1;
        let need = match self.needs.get(&plan) {
            Some((need, _)) => peak.max(need - need / 8),
            None => peak,
        };
        self.needs.insert(plan, (need, self.runs));
        if self.needs.len() > KEPT_NEEDS
            && let Some(oldest) = self
                .needs
                .iter()
                .min_by_key(|(_, (_, ran))| *ran)
                .map(|(plan, _)| *plan)
        {
            self.needs.remove(&oldest);
        }
    }
}

impl Admission {
    fn queries(&self) -> MutexGuard<'_, Queries> {
        self.queries.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn needs(&self) -> MutexGuard<'_, Needs> {
        self.needs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the query of `turn`, which needs `need`, starts now: it is the first to wait and
    /// none runs, or what the budget leaves holds its need with those of the queries that
    /// started within [`SETTLING`] and of those that wait longer; or, if `small`, with only the
    /// former.
    fn admits(&self, memory: &dyn Room, turn: u64, need: usize, small: bool, now: Instant) -> bool {
        let queries = self.queries();
        let mut earlier = queries.waiting.range(..turn).peekable();
        if queries.started.is_empty() && earlier.peek().is_none() {
            return true;
        }
        let Some(room) = memory.room() else {
            return true;
        };
        let waiting: usize = earlier.map(|(_, need)| *need).sum();
        let settling: usize = queries
            .started
            .values()
            .filter(|(at, _)| now.duration_since(*at) < SETTLING)
            .map(|(_, need)| *need)
            .sum();
        let fits = |more: usize| room >= need.saturating_add(settling).saturating_add(more);
        fits(waiting) || (small && fits(0))
    }
}

/// A background query's hold on the gate, and on its place among those that started once the
/// memory had room.
pub(super) struct BackgroundHold {
    _slot: OwnedRwLockReadGuard<()>,
    started: Option<Started>,
}

struct Started {
    admission: Arc<Admission>,
    turn: u64,
    plan: u64,
    memory: QueryMemoryCell,
}

impl Drop for BackgroundHold {
    fn drop(&mut self) {
        let Some(started) = self.started.take() else {
            return;
        };
        let admission = &started.admission;
        admission.queries().started.remove(&started.turn);
        if let Some(memory) = started.memory.get() {
            admission.needs().keep(started.plan, memory.peak());
        }
        admission.changed.notify_waiters();
    }
}

/// A query's turn among those that wait for memory, given up if it stops waiting.
struct Turn<'a>(&'a Admission, u64);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.queries().waiting.remove(&self.1);
        self.0.changed.notify_waiters();
    }
}

impl BackgroundGate {
    fn new(max_waiting: usize, max_running: u16) -> Self {
        let lock = if max_running == 0 {
            RwLock::new(())
        } else {
            RwLock::with_max_readers((), u32::from(max_running))
        };
        Self {
            lock: Arc::new(lock),
            progress: None,
            waiting: AtomicUsize::new(0),
            max_waiting,
            admission: Arc::default(),
        }
    }

    /// A shared hold, as [`Self::shared`] gives, once `memory`, if any, has room for the query of
    /// `plan` beside the background queries that run: see the module's documentation. Once the
    /// query ends, what `running` holds at most is what `plan` needs when it runs again.
    pub(super) async fn admitted(
        &self,
        memory: Option<&dyn Room>,
        plan: u64,
        running: QueryMemoryCell,
    ) -> Result<BackgroundHold> {
        let slot = self.shared().await?;
        let Some(memory) = memory else {
            return Ok(BackgroundHold {
                _slot: slot,
                started: None,
            });
        };
        let admission = &self.admission;
        let known = admission.needs().get(plan);
        let small = known.is_some_and(|need| need <= memory.floor() / SMALL_DIVISOR);
        let need = with_slack(known.unwrap_or_else(|| memory.floor()), memory.slack());
        let turn = {
            let mut queries = admission.queries();
            let turn = queries.next;
            queries.next += 1;
            queries.waiting.insert(turn, need);
            Turn(admission, turn)
        };
        let deadline = Instant::now() + MEMORY_WAIT;
        loop {
            let changed = admission.changed.notified();
            let now = Instant::now();
            if now >= deadline || admission.admits(memory, turn.1, need, small, now) {
                break;
            }
            tokio::select! {
                () = changed => {}
                () = tokio::time::sleep(MEMORY_POLL) => {}
            }
        }
        let id = turn.1;
        admission
            .queries()
            .started
            .insert(id, (Instant::now(), need));
        // Its turn ends, which wakes the queries that wait after it.
        drop(turn);
        Ok(BackgroundHold {
            _slot: slot,
            started: Some(Started {
                admission: Arc::clone(admission),
                turn: id,
                plan,
                memory: running,
            }),
        })
    }

    /// A shared hold, unless too many queries wait for one already or none comes within
    /// [`RERUN_MEMORY_WAIT`]; either way the query fails with an error that clients retry.
    pub(super) async fn shared(&self) -> Result<OwnedRwLockReadGuard<()>> {
        if let Ok(hold) = Arc::clone(&self.lock).try_read_owned() {
            return Ok(hold);
        }
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let waiting = self.waiting.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting(&self.waiting);
        let busy = |reason: &str| {
            DataFusionError::External(Box::new(UnavailableError::new(format!(
                "background capacity busy: {reason}; retry later"
            ))))
        };
        if waiting >= self.max_waiting {
            return Err(busy("the background queue is full"));
        }
        let mut hold = std::pin::pin!(Arc::clone(&self.lock).read_owned());
        let mut progress = self.progress.as_ref().map(watch::Sender::subscribe);
        loop {
            let advanced = async {
                match &mut progress {
                    Some(progress) => {
                        let _ = progress.changed().await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                guard = &mut hold => {
                    if let Some(progress) = &self.progress {
                        progress.send_replace(());
                    }
                    return Ok(guard);
                }
                // The dedicated writer queue can span several writes. Keep this query's position
                // while a predecessor gets its turn within the wait interval.
                () = advanced => {}
                () = tokio::time::sleep(RERUN_MEMORY_WAIT) => {
                    return Err(busy(&format!(
                        "no background execution slot became available within {}s",
                        RERUN_MEMORY_WAIT.as_secs()
                    )));
                }
            }
        }
    }

    /// An exclusive hold, or `None` if none comes within `timeout`.
    pub(super) async fn exclusive(&self, timeout: Duration) -> Option<OwnedRwLockWriteGuard<()>> {
        tokio::time::timeout(timeout, Arc::clone(&self.lock).write_owned())
            .await
            .ok()
    }
}

/// `stream`, polled by a task on `runtime` until it ends or is dropped, which drops `hold` after
/// the stream; a panic of the task ends the stream with an error.
pub(super) fn polled_on<T: Send + 'static>(
    runtime: &Handle,
    stream: SendableRecordBatchStream,
    hold: T,
) -> SendableRecordBatchStream {
    let schema = stream.schema();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let task = runtime.spawn(async move {
        let _hold = hold;
        let mut stream = stream;
        loop {
            tokio::select! {
                () = sender.closed() => break,
                batch = stream.next() => match batch {
                    Some(batch) => {
                        let failed = batch.is_err();
                        if sender.send(batch).await.is_err() || failed {
                            break;
                        }
                    }
                    None => break,
                },
            }
        }
    });
    let batches = futures::stream::poll_fn(move |cx| receiver.poll_recv(cx));
    // The channel also closes when the task panics, which must not read as the stream's end.
    let ended = futures::stream::once(task).filter_map(|joined| {
        futures::future::ready(
            joined
                .err()
                .map(|e| Err(DataFusionError::ExecutionJoin(Box::new(e)))),
        )
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches.chain(ended)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use futures::FutureExt;

    use super::*;

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap()
    }

    #[tokio::test]
    async fn empty_and_cancelled_streams_release_their_holds() {
        let (hold, released) = tokio::sync::oneshot::channel::<()>();
        let empty = Box::pin(RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::empty(),
        ));
        assert!(
            polled_on(&Handle::current(), empty, hold)
                .next()
                .await
                .is_none()
        );
        assert!(released.await.is_err());

        let (hold, released) = tokio::sync::oneshot::channel::<()>();
        let (input_hold, input_released) = tokio::sync::oneshot::channel::<()>();
        let pending = futures::stream::unfold(input_hold, |hold| async move {
            futures::future::pending::<()>().await;
            Some((Ok(batch()), hold))
        });
        let input = Box::pin(RecordBatchStreamAdapter::new(batch().schema(), pending));
        drop(polled_on(&Handle::current(), input, hold));
        tokio::time::timeout(Duration::from_secs(5), async move {
            assert!(released.await.is_err());
            assert!(input_released.await.is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_error_releases_the_background_slot_without_polling_the_failed_input_again() {
        let (hold, released) = tokio::sync::oneshot::channel::<()>();
        let failure = DataFusionError::ResourcesExhausted("first attempt".into());
        let input = futures::stream::iter([Err(failure)]).chain(futures::stream::once(async {
            panic!("polled after an error")
        }));
        let input = Box::pin(RecordBatchStreamAdapter::new(batch().schema(), input));
        let mut stream = polled_on(&Handle::current(), input, hold);
        assert!(matches!(
            stream.next().await,
            Some(Err(DataFusionError::ResourcesExhausted(_)))
        ));
        assert!(released.await.is_err());
        assert!(stream.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn releasing_a_background_slot_wakes_the_next_reader() {
        let gate = BackgroundGate::new(1, 2);
        let first = gate.shared().await.unwrap();
        let second = gate.shared().await.unwrap();
        let mut third = Box::pin(gate.shared());
        assert!((&mut third).now_or_never().is_none());
        assert!(UnavailableError::caused(&gate.shared().await.unwrap_err()));
        drop(first);
        let third = third.await.unwrap();
        assert!(gate.exclusive(Duration::ZERO).await.is_none());
        drop((second, third));
        assert!(gate.exclusive(Duration::ZERO).await.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_fanout_writer_keeps_its_place_while_the_queue_advances() {
        let gate = BackgroundGate {
            progress: Some(watch::channel(()).0),
            ..BackgroundGate::new(2, 1)
        };
        let first = gate.shared().await.unwrap();
        let mut second = Box::pin(gate.shared());
        let mut third = Box::pin(gate.shared());
        assert!((&mut second).now_or_never().is_none());
        assert!((&mut third).now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(40)).await;
        drop(first);
        let second = second.await.unwrap();
        assert!((&mut third).now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(40)).await;
        assert!((&mut third).now_or_never().is_none());
        drop(second);
        assert!(third.await.is_ok());
        let held = gate.shared().await.unwrap();
        assert!(UnavailableError::caused(&gate.shared().await.unwrap_err()));
        drop(held);
    }

    #[tokio::test(start_paused = true)]
    async fn shared_waiters_fail_after_the_deadline_while_the_exclusive_hold_lasts() {
        let gate = BackgroundGate::new(4, 0);
        let exclusive = gate.exclusive(Duration::ZERO).await.unwrap();
        let started = tokio::time::Instant::now();
        let waiters = futures::future::join_all((0..3).map(|_| gate.shared())).await;
        assert!(started.elapsed() >= RERUN_MEMORY_WAIT);
        assert!(started.elapsed() < RERUN_MEMORY_WAIT + Duration::from_secs(1));
        for waiter in waiters {
            let error = waiter.unwrap_err();
            assert!(UnavailableError::caused(&error), "{error}");
            assert!(
                error.to_string().contains("background capacity busy"),
                "{error}"
            );
        }
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);

        drop(exclusive);
        assert!(gate.shared().now_or_never().unwrap().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_shared_waiter_leaves_no_state_behind() {
        let gate = BackgroundGate::new(1, 0);
        let exclusive = gate.exclusive(Duration::ZERO).await.unwrap();
        let references = Arc::strong_count(&gate.lock);
        let mut waiter = Box::pin(gate.shared());
        assert!((&mut waiter).now_or_never().is_none());
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 1);
        drop(waiter);
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&gate.lock), references);

        // The one waiting place is free again, and the lock holds no permit of the dropped waiter.
        let mut second = Box::pin(gate.shared());
        assert!((&mut second).now_or_never().is_none());
        drop(exclusive);
        drop(second.await.unwrap());
        assert!(gate.exclusive(Duration::ZERO).await.is_some());
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&gate.lock), 1);
    }

    /// Memory that leaves `room` and counts each query as needing `need`.
    struct Fixed {
        room: AtomicUsize,
        need: usize,
    }

    impl Room for Fixed {
        fn room(&self) -> Option<usize> {
            Some(self.room.load(Ordering::Relaxed))
        }

        fn floor(&self) -> usize {
            self.need
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_background_query_waits_for_the_memory_another_holds() {
        let gate = BackgroundGate::new(4, 0);
        let memory = Fixed {
            room: AtomicUsize::new(0),
            need: 10,
        };
        // The first starts whatever the memory leaves.
        let first = gate
            .admitted(Some(&memory), 0, QueryMemoryCell::default())
            .await
            .unwrap();
        let mut second = Box::pin(gate.admitted(Some(&memory), 0, QueryMemoryCell::default()));
        tokio::time::advance(SETTLING * 2).await;
        assert!((&mut second).now_or_never().is_none());
        drop(first);
        drop(second.await.unwrap());
        // Without a budget, nothing waits.
        let _first = gate
            .admitted(None, 0, QueryMemoryCell::default())
            .await
            .unwrap();
        let _second = gate
            .admitted(None, 0, QueryMemoryCell::default())
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn background_queries_start_together_as_far_as_the_room_holds_each_one_s_need() {
        let gate = BackgroundGate::new(4, 0);
        let memory = Fixed {
            room: AtomicUsize::new(25),
            need: 10,
        };
        let _first = gate
            .admitted(Some(&memory), 0, QueryMemoryCell::default())
            .await
            .unwrap();
        // Room for its need and that of the first, whose memory does not show yet.
        let _second = gate
            .admitted(Some(&memory), 0, QueryMemoryCell::default())
            .now_or_never()
            .unwrap()
            .unwrap();
        let mut third = Box::pin(gate.admitted(Some(&memory), 0, QueryMemoryCell::default()));
        assert!((&mut third).now_or_never().is_none());
        // Once the others' memory shows, what the budget leaves is all that counts.
        tokio::time::advance(SETTLING).await;
        let _third = third.await.unwrap();
        memory.room.store(5, Ordering::Relaxed);
        tokio::time::advance(SETTLING).await;
        let started = Instant::now();
        let fourth = gate
            .admitted(Some(&memory), 0, QueryMemoryCell::default())
            .await;
        assert!(fourth.is_ok());
        assert!(started.elapsed() >= MEMORY_WAIT, "{:?}", started.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn a_plan_that_held_little_starts_ahead_of_one_that_waits_for_more() {
        let gate = BackgroundGate::new(4, 0);
        let memory = Fixed {
            room: AtomicUsize::new(15),
            need: 8,
        };
        gate.admission.needs().keep(3, 1);
        let cell = QueryMemoryCell::default;
        let _first = gate.admitted(Some(&memory), 1, cell()).await.unwrap();
        // An unknown plan counts as needing the floor, beside the first's while it settles.
        let mut second = Box::pin(gate.admitted(Some(&memory), 2, cell()));
        assert!((&mut second).now_or_never().is_none());
        // A plan known to need little fits beside them, though the second waits.
        let _third = gate
            .admitted(Some(&memory), 3, cell())
            .now_or_never()
            .unwrap()
            .unwrap();
        // A plan that needs more than a little waits behind the second.
        gate.admission.needs().keep(4, 2);
        let mut fourth = Box::pin(gate.admitted(Some(&memory), 4, cell()));
        assert!((&mut fourth).now_or_never().is_none());
        // Once the first two settle, the second fits, and then the fourth beside it.
        tokio::time::advance(SETTLING).await;
        let _second = second.await.unwrap();
        memory.room.store(9, Ordering::Relaxed);
        assert!((&mut fourth).now_or_never().is_none());
        memory.room.store(10, Ordering::Relaxed);
        let _fourth = fourth.await.unwrap();
    }

    #[test]
    fn a_need_counts_the_allocator_s_slack_in_proportion_at_most_as_much_again() {
        assert_eq!(with_slack(100, (0, 1)), 100);
        assert_eq!(with_slack(100, (1, 4)), 125);
        assert_eq!(with_slack(100, (8, 4)), 200);
        assert_eq!(with_slack(100, (1, 0)), 100);
    }

    #[test]
    fn a_plan_s_need_rises_at_once_and_falls_by_an_eighth_a_run() {
        let mut needs = Needs::default();
        assert_eq!(needs.get(1), None);
        needs.keep(1, 100);
        assert_eq!(needs.get(1), Some(100));
        needs.keep(1, 10);
        assert_eq!(needs.get(1), Some(88));
        needs.keep(1, 200);
        assert_eq!(needs.get(1), Some(200));
        for plan in 2..=KEPT_NEEDS as u64 {
            needs.keep(plan, 1);
        }
        // Plan 2 runs again; the plan run least recently, now 1, is forgotten first.
        assert_eq!(needs.get(2), Some(1));
        needs.keep(KEPT_NEEDS as u64 + 1, 1);
        assert_eq!(needs.needs.len(), KEPT_NEEDS);
        assert_eq!(needs.get(1), None);
        assert_eq!(needs.get(2), Some(1));
    }

    #[tokio::test]
    async fn a_stream_that_panics_ends_with_an_error() {
        let panics = futures::stream::iter([Ok(batch())]).chain(futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<RecordBatch>>> { panic!("writer failed") },
        ));
        let stream = Box::pin(RecordBatchStreamAdapter::new(batch().schema(), panics));
        let out: Vec<_> = polled_on(&Handle::current(), stream, ()).collect().await;
        assert_eq!(out.len(), 2);
        assert!(out[0].is_ok());
        assert!(matches!(out[1], Err(DataFusionError::ExecutionJoin(_))));

        let stream = Box::pin(RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::iter([Ok(batch())]),
        ));
        let out: Vec<_> = polled_on(&Handle::current(), stream, ()).collect().await;
        assert_eq!(out.len(), 1);
        assert!(out[0].is_ok());
    }
}
