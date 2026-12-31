//! The memory governor: keeps the process within its budget as queries grow, leaving decoded
//! metadata room to grow into.
//!
//! The allocator counts what the process holds (see `lakeserve_memory`), at most a batch per
//! thread behind; the governor adds the slack it measures, what the process holds beyond that
//! count: freed pages the allocator keeps and memory allocated around it.
//!
//! Past the budget an operator that can spill is refused, scans' reads wait at the scan gate,
//! and an operator that cannot spill may grow up to the hard limit. Above the hard limit all
//! growth is refused (light queries aside, see `lakeserve_execution::memory_pool`), unless the
//! caches make room for it within the budget, and freed memory goes back to the OS at once; if
//! the process stays above it, the query that holds the most is cancelled, which fails it as out
//! of memory so that it may run again alone.
//!
//! The governor's thread wakes as the allocator's count crosses the gate's level or the hard
//! limit, either way, and every tick otherwise.
//!
//! Decompressed Parquet pages and the artifacts kept for later queries fill what queries leave:
//! before a query is refused they give back what it lacks, the pages first, and they grow again
//! toward their limits once the process is a margin below its budget.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use lakeserve_execution::memory_pool::{Held, MemoryArbiter, ServerMemoryPool};
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_memory::{ScanGate, ServerMemory};
use log::{info, warn};

use crate::metadata::DecodedMetadata;
use crate::os::ProcessMemory;

/// How often the governor measures the process when nothing wakes it sooner.
const TICK: Duration = Duration::from_millis(100);
/// The governor measures the process at most this often, however often it is woken.
const MIN_INTERVAL: Duration = Duration::from_millis(10);
/// How often freed memory is returned to the OS when nothing else asks for it: as often as it
/// becomes due, as the threads that run queries leave it to this one.
const RELEASE_EVERY: Duration = TICK;
/// How often instead while the process holds at most [`ROOMY_SHARE`] of its budget, where freed
/// memory takes nothing that queries need: a return takes all of it, also what the next query
/// would allocate again, which then faults it back in page by page.
const RELEASE_WITH_ROOM_EVERY: Duration = Duration::from_secs(10);
/// See [`RELEASE_WITH_ROOM_EVERY`]: this many quarters of the budget.
const ROOMY_SHARE: usize = 3;
/// A refusal measures the slack again at most this often: measuring returns freed memory to the
/// OS first, which takes the allocator's locks.
const REMEASURE_EVERY: Duration = Duration::from_millis(50);
/// Refusals of operators that cannot spill are logged at most this often.
const REPORT_EVERY: Duration = Duration::from_secs(1);
/// The slack falls only by what the process freed within this long: how far its anonymous
/// memory fell from its highest since.
const SLACK_MEMORY: Duration = Duration::from_secs(2);
/// After slack past the share of `memory.huge_pages = "auto"` turns out not to be in huge pages,
/// the governor looks again no sooner than this.
const HUGE_PAGE_RECHECK: Duration = Duration::from_secs(30);
/// The process stays above its hard limit this long before a query is cancelled, so that what
/// queries are freeing and the spikes of a moment do not cost a query.
const CANCEL_AFTER: Duration = TICK;
/// Reads that wait for a full read room are refused the memory to go ahead of it this long, with
/// no read moving, before a query is cancelled, as Trino's low-memory killer cancels a query once
/// a node's memory blocks its operators: only a cancellation frees what they wait for.
const READS_BLOCKED: Duration = Duration::from_secs(1);
/// The governor takes memory back from operators that can spill at most this often: the bytes a
/// reclaim frees leave the count only once written.
const RECLAIM_EVERY: Duration = Duration::from_millis(200);
/// Idle threads are woken to give memory back once the slack that a return of freed memory left is
/// this share of the budget, at most this often; each time it frees less than a quarter of that
/// slack, half as often as before, down to the least.
const WAKE_SLACK_DIVISOR: usize = 8;
const WAKE_EVERY: Duration = Duration::from_millis(500);
const WAKE_AT_LEAST_EVERY: Duration = Duration::from_secs(16);
/// An operator that cannot spill leaves this share of the budget free below the hard limit, and
/// at least [`MIN_MARGIN`].
const MARGIN_DIVISOR: usize = 16;
const MIN_MARGIN: usize = 256 << 20;
/// A grant of at least this share of the budget, and [`MIN_LARGE_GRANT`], is decided on a
/// measurement no older than [`MIN_INTERVAL`]: it may be what takes the process past its limit.
const LARGE_GRANT_DIVISOR: usize = 64;
const MIN_LARGE_GRANT: usize = 64 << 20;
/// Freed bytes not yet credited wake the governor once they reach this share of the budget, and
/// [`MIN_CREDIT_LEVEL`]: see [`ServerMemory`].
const CREDIT_DIVISOR: usize = 128;
const MIN_CREDIT_LEVEL: usize = 32 << 20;

#[derive(Debug, Clone)]
pub(crate) struct GovernorOptions {
    /// What the process may hold: queries and everything else.
    pub budget: usize,
    /// Above this, queries may not grow, and the one holding the most is cancelled.
    pub hard_limit: usize,
    /// The most room queries leave decoded metadata to grow into.
    pub metadata_room: usize,
    /// What light queries may hold together without being asked, even above the hard limit.
    pub light_allowance: usize,
    /// Under `memory.huge_pages = "auto"`: the slack past which, within the margin of the
    /// budget, the process gives transparent huge pages up.
    pub huge_page_slack: Option<usize>,
}

/// What decoded metadata may still take: [`DecodedMetadata::room`] in a server.
type MetadataRoom = Box<dyn Fn() -> usize + Send + Sync>;
/// Measures the process: [`ProcessMemory::read`] in a server.
type ReadMemory = Box<dyn Fn() -> Option<ProcessMemory> + Send + Sync>;
/// The resident bytes of freed memory that allocations took for reuse, ever, wrapping around:
/// [`reused_memory`] in a server.
type ReusedMemory = Box<dyn Fn() -> usize + Send + Sync>;
/// Returns freed memory to the OS, all of it if told to, else if it is time; returns whether it
/// did: [`release_freed_memory`] in a server.
type Release = fn(bool) -> bool;
/// Wakes the threads that wait for work, which give back what the allocator keeps for them if
/// memory was released since they began to wait.
type WakeIdle = Box<dyn Fn() + Send>;

/// Memory the server holds for itself that it gives back to queries that need it: the
/// decompressed Parquet pages, and the artifacts kept for later queries.
pub(crate) trait ElasticMemory: Send + Sync {
    /// What it holds.
    fn held(&self) -> usize;
    /// The most the governor lets it hold now.
    fn capacity(&self) -> usize;
    /// The most it may hold when queries leave it room.
    fn limit(&self) -> usize;
    /// Lets it hold at most `capacity`, up to its limit; returns what it gave back.
    fn resize(&self, capacity: usize) -> usize;
}

impl ElasticMemory for ArtifactCache {
    fn held(&self) -> usize {
        self.held()
    }

    fn capacity(&self) -> usize {
        self.capacity()
    }

    fn limit(&self) -> usize {
        self.limit()
    }

    fn resize(&self, capacity: usize) -> usize {
        self.resize(capacity)
    }
}

/// What the governor and the queries' reservations share.
struct Shared {
    options: GovernorOptions,
    /// What the allocator counts the process holding.
    server: &'static ServerMemory,
    read_memory: ReadMemory,
    reused_memory: ReusedMemory,
    /// What `reused_memory` returned at the last measurement.
    reused_seen: AtomicUsize,
    metadata: MetadataRoom,
    /// What gives memory back to queries, in the order it does: what costs least to compute
    /// again first.
    elastic: Vec<Arc<dyn ElasticMemory>>,
    /// Held while elastic memory is resized: its new capacity follows from what it held.
    resizing: Mutex<()>,
    gate: Arc<ScanGate>,
    /// What the process holds beyond what the allocator counts, as last measured.
    slack: AtomicUsize,
    /// The least slack measured since freed memory last went back to the OS, or since the first
    /// measurement. What the slack has beyond it was freed since, and waits for allocations to
    /// reuse it or for the next return.
    kept_slack: AtomicUsize,
    /// The process's anonymous memory as measured within [`SLACK_MEMORY`], oldest first.
    recent: Mutex<VecDeque<(Instant, usize)>>,
    /// The room queries leave decoded metadata, as last measured.
    metadata_room: AtomicUsize,
    /// Whether the process is above its hard limit.
    pressure: AtomicBool,
    /// When a refusal last measured the slack.
    remeasured: Mutex<Option<Instant>>,
    /// When the process was last measured.
    measured: Mutex<Option<Instant>>,
    /// When a refusal was last logged.
    reported: Mutex<Option<Instant>>,
}

impl Shared {
    fn new(
        options: GovernorOptions,
        server: &'static ServerMemory,
        read_memory: ReadMemory,
        reused_memory: ReusedMemory,
        metadata: MetadataRoom,
        elastic: Vec<Arc<dyn ElasticMemory>>,
    ) -> Self {
        let metadata_room = metadata().min(options.metadata_room);
        let reused_seen = AtomicUsize::new(reused_memory());
        Self {
            gate: ScanGate::new(server),
            options,
            server,
            read_memory,
            reused_memory,
            reused_seen,
            metadata,
            elastic,
            resizing: Mutex::new(()),
            slack: AtomicUsize::new(0),
            kept_slack: AtomicUsize::new(usize::MAX),
            recent: Mutex::new(VecDeque::new()),
            metadata_room: AtomicUsize::new(metadata_room),
            pressure: AtomicBool::new(false),
            remeasured: Mutex::new(None),
            measured: Mutex::new(None),
            reported: Mutex::new(None),
        }
    }

    /// What the process holds while queries hold `held`: what it holds in memory, what the
    /// allocator counts, what was freed since the last measurement, whose pages may still be
    /// resident, and the slack, with what queries reserved ahead of their allocation; or what
    /// queries reserve, if more.
    ///
    /// Between measurements this is never less than the process's anonymous memory for what was
    /// allocated through the allocator: only allocations and promises raise it, and frees lower
    /// it only through a measurement. The slack is memory the process holds, not what queries
    /// reserve: reservations beyond what operators allocate, as a merge's for the batches of its
    /// runs, are not counted with it twice.
    fn used(&self, held: Held) -> usize {
        self.server
            .used()
            .saturating_add(self.server.uncredited())
            .saturating_add(self.slack.load(Ordering::Relaxed))
            .saturating_add(held.ahead)
            .max(held.reserved)
    }

    fn margin(&self) -> usize {
        (self.options.budget / MARGIN_DIVISOR).max(MIN_MARGIN)
    }

    /// Past this, the process is within the margin of its budget: the budget less the margin and
    /// the room left to decoded metadata.
    fn watermark(&self) -> usize {
        self.options
            .budget
            .saturating_sub(self.margin())
            .saturating_sub(self.metadata_room.load(Ordering::Relaxed))
    }

    /// Whether queries that hold `held` may hold `additional` more within the budget, beside the
    /// room left to decoded metadata.
    fn fits(&self, held: Held, additional: usize) -> bool {
        self.excess(held, additional) == 0
    }

    /// What `additional` more bytes take beyond the budget while queries hold `held`.
    fn excess(&self, held: Held, additional: usize) -> usize {
        self.used(held)
            .saturating_add(additional)
            .saturating_add(self.metadata_room.load(Ordering::Relaxed))
            .saturating_sub(self.options.budget)
    }

    /// The most the allocator may count before scans' reads wait: the budget less the slack and
    /// the room left to decoded metadata.
    fn gate_level(&self) -> usize {
        self.options
            .budget
            .saturating_sub(self.slack.load(Ordering::Relaxed))
            .saturating_sub(self.metadata_room.load(Ordering::Relaxed))
    }

    /// Has elastic memory give back what queries that reserve `reserved` bytes lack to hold
    /// `wanted`, if it can; returns whether they fit then, as the process measures after.
    ///
    /// It gives until they fit or it has nothing left to give: to refuse a query a few kilobytes
    /// makes it spill gigabytes, which costs far more than to fill a cache again.
    ///
    /// The threads of a query run out of room together. They take turns, so that each counts what
    /// the ones before it had given back rather than asking for it again.
    fn make_room(&self, queries: Held, wanted: usize) -> bool {
        let _turn = self.resizing.lock().unwrap_or_else(|e| e.into_inner());
        let mut excess = self.excess(queries, wanted);
        let mut ask = excess;
        while excess > 0 {
            let gave = self.shed(ask) < ask;
            self.measure();
            // What it gave may not be enough: the process may have grown since the excess was
            // estimated, and what queries still read is not free until they are done with it.
            // Even if it gave nothing, what was freed meanwhile may be enough.
            let lacking = self.excess(queries, wanted);
            if lacking > 0 && !gave {
                return false;
            }
            // While that helps little it gives twice as much each time, rather than have the
            // process measured for one entry after another.
            ask = if lacking > excess / 2 {
                lacking.max(ask.saturating_mul(2))
            } else {
                lacking
            };
            excess = lacking;
        }
        true
    }

    /// What elastic memory holds.
    fn elastic_held(&self) -> usize {
        self.elastic.iter().map(|elastic| elastic.held()).sum()
    }

    /// Has elastic memory give back `excess` bytes, each part in its turn what the ones before
    /// it could not, and hold no more than it then does; returns what of `excess` none gave. A
    /// part that is asked for nothing keeps what it may hold: one that holds nothing, as the
    /// artifacts of a server whose sessions reuse none, then lacks nothing when the others
    /// grow again. What is given back goes to the OS at once, so that a measurement finds the
    /// process holding that much less. The caller holds `resizing`.
    fn shed(&self, mut excess: usize) -> usize {
        for elastic in &self.elastic {
            let held = elastic.held();
            let give = excess.min(held);
            if give > 0 {
                // What queries still use, a part does not give.
                excess -= returning_freed(|| elastic.resize(held - give)).min(give);
            }
        }
        excess
    }

    /// Measures the process again, without returning freed memory to the OS first, unless it was
    /// measured within [`MIN_INTERVAL`] and has freed nothing since; returns whether it measured.
    ///
    /// Between measurements the count holds what the process freed as if it were still held, and
    /// what it allocates on top: the allocations that follow a free reuse the pages it left,
    /// which the count then holds twice. As one query frees its tables and the next builds its
    /// own, or an aggregation's final stage builds what its partial stage freed, the count runs
    /// gigabytes ahead of the process. A measurement settles it at what the process holds.
    fn refresh(&self) -> bool {
        let recent = self
            .measured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|at| at.elapsed() < MIN_INTERVAL);
        if recent && self.server.uncredited() == 0 {
            return false;
        }
        self.measure().is_some()
    }

    /// Measures the slack again once freed memory is returned to the OS, unless another refusal
    /// just did.
    fn remeasure(&self, release: Release) {
        {
            let mut remeasured = self.remeasured.lock().unwrap_or_else(|e| e.into_inner());
            if remeasured.is_some_and(|at| at.elapsed() < REMEASURE_EVERY) {
                return;
            }
            *remeasured = Some(Instant::now());
        }
        release(true);
        self.measure_returned();
    }

    /// Measures the process, and from it the slack.
    ///
    /// The allocator counts a block when it is allocated, but its pages are resident only once
    /// written: a hash table being filled, counted in full, makes the process look as if it held
    /// less beyond the count than it does. So a measurement lowers the slack only by what the
    /// process freed, how far its anonymous memory fell from its highest of the last
    /// [`SLACK_MEMORY`], as after a query ends, and by what allocations took again of the freed
    /// memory it held: the allocator counts that now.
    fn measure(&self) -> Option<ProcessMemory> {
        // What was freed before this measurement shows in it: either the pages went, or the slack
        // has them.
        let uncredited = self.server.uncredited();
        let memory = (self.read_memory)()?;
        self.server.credit(uncredited);
        let now = Instant::now();
        *self.measured.lock().unwrap_or_else(|e| e.into_inner()) = Some(now);
        let fresh = memory.charged().saturating_sub(self.server.used());
        let mut recent = self.recent.lock().unwrap_or_else(|e| e.into_inner());
        while recent
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) > SLACK_MEMORY)
        {
            recent.pop_front();
        }
        recent.push_back((now, memory.charged()));
        let highest = recent.iter().map(|(_, anonymous)| *anonymous).max();
        let freed = highest.map_or(0, |highest| highest.saturating_sub(memory.charged()));
        let reused = (self.reused_memory)();
        let reused = reused.wrapping_sub(self.reused_seen.swap(reused, Ordering::Relaxed));
        let kept = self
            .slack
            .load(Ordering::Relaxed)
            .saturating_sub(freed)
            .saturating_sub(reused);
        let slack = fresh.max(kept);
        self.slack.store(slack, Ordering::Relaxed);
        self.kept_slack.fetch_min(slack, Ordering::Relaxed);
        Some(memory)
    }

    /// Measures the process once freed memory went back to the OS: the slack left is none that
    /// was freed.
    fn measure_returned(&self) -> Option<ProcessMemory> {
        let memory = self.measure();
        self.kept_slack
            .store(self.slack.load(Ordering::Relaxed), Ordering::Relaxed);
        memory
    }

    /// What the process holds while queries hold `held`, less what was freed since freed memory
    /// last went back to the OS: what allocations take next reuses that, or the next return takes
    /// it. All of it counts within half the margin of the hard limit, as allocations may not fit
    /// in what was freed.
    fn used_beside_freed(&self, held: Held) -> usize {
        let used = self.used(held);
        if used > self.options.hard_limit.saturating_sub(self.margin() / 2) {
            return used;
        }
        let slack = self.slack.load(Ordering::Relaxed);
        used.saturating_sub(slack.saturating_sub(self.kept_slack.load(Ordering::Relaxed)))
    }

    /// Whether `additional` more bytes fit in the budget beside what queries that hold `held`
    /// freed, and below the hard limit less half the margin with it.
    ///
    /// Returning gigabytes takes tenths of a second. The first operator to grow after a query
    /// freed them would do that on its own thread while its query waits, and then fault in again
    /// what it asked for.
    fn fits_in_freed(&self, held: Held, additional: usize) -> bool {
        self.used_beside_freed(held)
            .saturating_add(additional)
            .saturating_add(self.metadata_room.load(Ordering::Relaxed))
            <= self.options.budget
            && self.admit_below_hard_limit(held, additional)
    }

    /// Logs the governor's view of the process when it refuses an operator that cannot spill,
    /// unless it did shortly before.
    fn report_refusal(&self, why: &str, queries: Held, additional: usize) {
        {
            let mut reported = self.reported.lock().unwrap_or_else(|e| e.into_inner());
            if reported.is_some_and(|at| at.elapsed() < REPORT_EVERY) {
                return;
            }
            *reported = Some(Instant::now());
        }
        let anonymous = (self.read_memory)().map_or(0, |memory| memory.charged());
        info!(
            "governor refused {} KiB to an operator that cannot spill, {why}: anonymous {} MiB, \
             allocated {} MiB, freed {} MiB, slack {} MiB, queries reserve {} MiB of which {} \
             MiB ahead, elastic {} MiB; budget {} MiB, hard limit {} MiB, margin {} MiB",
            additional >> 10,
            anonymous >> 20,
            self.server.used() >> 20,
            self.server.uncredited() >> 20,
            self.slack.load(Ordering::Relaxed) >> 20,
            queries.reserved >> 20,
            queries.ahead >> 20,
            self.elastic_held() >> 20,
            self.options.budget >> 20,
            self.options.hard_limit >> 20,
            self.margin() >> 20
        );
    }

    /// Whether the process can hold `additional` more bytes for an operator that cannot spill
    /// while queries hold `held`: below its hard limit less half the margin, and never below
    /// where one that can spill is refused, so that one that can spill never keeps one that
    /// cannot from memory it would get.
    fn admit_below_hard_limit(&self, held: Held, additional: usize) -> bool {
        let limit = self
            .options
            .hard_limit
            .saturating_sub(self.margin() / 2)
            .max(
                self.options
                    .budget
                    .saturating_sub(self.metadata_room.load(Ordering::Relaxed)),
            );
        self.used(held).saturating_add(additional) <= limit
    }

    /// Measures the process before deciding on a grant of `additional`, if it is large and the
    /// last measurement is not recent: such a grant may be what takes the process past its
    /// limit.
    fn measure_for(&self, additional: usize) {
        let large = (self.options.budget / LARGE_GRANT_DIVISOR).max(MIN_LARGE_GRANT);
        let stale = self
            .measured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none_or(|at| at.elapsed() >= MIN_INTERVAL);
        if additional >= large && stale {
            self.measure();
        }
    }
}

struct Arbiter {
    shared: Arc<Shared>,
    release: Release,
}

impl MemoryArbiter for Arbiter {
    fn admit(&self, held: Held, additional: usize, can_spill: bool) -> bool {
        let shared = &self.shared;
        if shared.pressure.load(Ordering::Relaxed) {
            // What elastic memory holds is no reason to refuse a query, above the hard limit
            // either, if the process is back within its budget without it.
            if shared.elastic_held() > 0 && shared.make_room(held, additional) {
                return true;
            }
            if !can_spill {
                shared.report_refusal("above the hard limit", held, additional);
            }
            return false;
        }
        shared.measure_for(additional);
        if shared.fits(held, additional) {
            return true;
        }
        // Measured before anything returns to the OS: the growth asked for reuses the pages the
        // process freed, which it would only fault in again.
        if shared.refresh() && shared.fits(held, additional) {
            return true;
        }
        if shared.fits_in_freed(held, additional) {
            return true;
        }
        shared.remeasure(self.release);
        if shared.fits(held, additional) || shared.make_room(held, additional) {
            return true;
        }
        if can_spill {
            return false;
        }
        let admitted = shared.admit_below_hard_limit(held, additional);
        if !admitted {
            shared.report_refusal("past the hard limit less half the margin", held, additional);
        }
        admitted
    }

    fn light_allowance(&self) -> usize {
        self.shared.options.light_allowance
    }

    fn slack(&self) -> (usize, usize) {
        let shared = &self.shared;
        (
            shared.slack.load(Ordering::Relaxed),
            shared.server.used().max(1),
        )
    }

    fn room(&self, held: Held) -> Option<usize> {
        let shared = &self.shared;
        Some(
            shared
                .options
                .budget
                .saturating_add(shared.elastic_held())
                .saturating_sub(shared.metadata_room.load(Ordering::Relaxed))
                .saturating_sub(shared.used(held)),
        )
    }
}

/// Keeps the server within its budget: the arbiter of queries' growth, the gate of their scans'
/// reads, then the thread that watches the process.
pub(crate) struct MemoryGovernor(Arc<Shared>);

impl MemoryGovernor {
    /// The governor of a process of `options` whose allocator reports to `server`, and that
    /// keeps `metadata`.
    pub(crate) fn new(
        options: GovernorOptions,
        server: &'static ServerMemory,
        metadata: DecodedMetadata,
        artifacts: Option<Arc<ArtifactCache>>,
    ) -> Self {
        info!(
            "memory governor: budget {} MiB, hard limit {} MiB, room for decoded metadata {} MiB",
            options.budget >> 20,
            options.hard_limit >> 20,
            options.metadata_room >> 20
        );
        let elastic = metadata
            .elastic()
            .into_iter()
            .chain(artifacts.map(|artifacts| artifacts as Arc<dyn ElasticMemory>))
            .collect();
        let metadata = Box::new(move || metadata.room());
        let shared = Shared::new(
            options,
            server,
            Box::new(ProcessMemory::read),
            Box::new(reused_memory),
            metadata,
            elastic,
        );
        Self(Arc::new(shared))
    }

    /// The arbiter of the growth of the queries in the server's pool.
    pub(crate) fn arbiter(&self) -> Box<dyn MemoryArbiter> {
        Box::new(Arbiter {
            shared: Arc::clone(&self.0),
            release: release_freed_memory,
        })
    }

    /// The gate that scans' reads wait at while the process is past its budget.
    pub(crate) fn scan_gate(&self) -> Arc<ScanGate> {
        Arc::clone(&self.0.gate)
    }

    /// What the process holds beyond what its allocator counts, as last measured.
    pub(crate) fn slack(&self) -> Arc<dyn Fn() -> usize + Send + Sync> {
        let shared = Arc::clone(&self.0);
        Arc::new(move || shared.slack.load(Ordering::Relaxed))
    }

    /// Starts the governor's thread for the queries in `pool`, on a thread of its own, so that
    /// busy query threads never delay it. It stops when the handle is dropped.
    /// `wake_idle` wakes the server's threads that wait for work.
    pub(crate) fn start(
        self,
        pool: Arc<ServerMemoryPool>,
        wake_idle: WakeIdle,
    ) -> std::io::Result<GovernorHandle> {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let mut watch = Watch::new(self.0, pool, Instant::now());
        watch.wake_idle = wake_idle;
        let thread = std::thread::Builder::new()
            .name("memory-governor".to_string())
            .spawn(move || {
                let server = watch.shared.server;
                server.watch(std::thread::current(), usize::MAX, usize::MAX);
                let budget = watch.shared.options.budget;
                server.set_credit_level((budget / CREDIT_DIVISOR).max(MIN_CREDIT_LEVEL));
                while !stopped.load(Ordering::Acquire) {
                    let sampled = Instant::now();
                    watch.sample(sampled, release_freed_memory);
                    std::thread::park_timeout(TICK);
                    let since = sampled.elapsed();
                    if since < MIN_INTERVAL {
                        std::thread::sleep(MIN_INTERVAL - since);
                    }
                }
                server.unwatch(&std::thread::current());
            })?;
        Ok(GovernorHandle {
            stop,
            thread: Some(thread),
        })
    }
}

/// The running governor; stops it when dropped.
pub(crate) struct GovernorHandle {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for GovernorHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

/// The governor thread's view of the process between its measurements.
struct Watch {
    shared: Arc<Shared>,
    pool: Arc<ServerMemoryPool>,
    last_release: Instant,
    /// How often freed memory returns to the OS while the process has room.
    release_with_room_every: Duration,
    /// Whether the process had room when last measured.
    roomy: bool,
    /// Since when the process has been above its hard limit.
    over_since: Option<Instant>,
    /// When the governor last took memory back from operators.
    reclaimed: Option<Instant>,
    /// Gives transparent huge pages up for the rest of the process and returns what they held,
    /// off this thread: see [`Watch::keep_huge_pages_within_slack`].
    give_up_huge_pages: fn(),
    /// What the process holds in transparent huge pages, if known.
    huge_page_bytes: fn() -> Option<usize>,
    huge_pages: HugePageWatch,
    wake_idle: WakeIdle,
    idle: IdleWatch,
}

/// When idle threads were last woken to give memory back.
#[derive(Debug, Clone, Copy)]
struct IdleWatch {
    /// The slack that was left as they were woken, until it is measured again.
    woken_at: Option<usize>,
    /// Not to wake them before.
    after: Option<Instant>,
    every: Duration,
}

impl Default for IdleWatch {
    fn default() -> Self {
        Self {
            woken_at: None,
            after: None,
            every: WAKE_EVERY,
        }
    }
}

/// What the governor knows of the huge pages of `memory.huge_pages = "auto"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HugePageWatch {
    /// Kept; looked at again no sooner than then, if set.
    Kept(Option<Instant>),
    /// Kept while a slack past their share, measured then, is measured again: it may be memory
    /// freed but not yet returned, or a spike that a measurement holds for [`SLACK_MEMORY`].
    Checking(Instant),
    GivenUp,
}

impl Watch {
    fn new(shared: Arc<Shared>, pool: Arc<ServerMemoryPool>, now: Instant) -> Self {
        Self {
            shared,
            pool,
            last_release: now,
            // An operator who sets mimalloc's delay has mimalloc keep the time: see
            // `configure_allocator`.
            release_with_room_every: match std::env::var_os("MIMALLOC_PURGE_DELAY") {
                Some(_) => RELEASE_EVERY,
                None => RELEASE_WITH_ROOM_EVERY,
            },
            roomy: false,
            over_since: None,
            reclaimed: None,
            give_up_huge_pages,
            huge_page_bytes: crate::os::anonymous_huge_page_bytes,
            huge_pages: HugePageWatch::Kept(None),
            wake_idle: Box::new(|| {}),
            idle: IdleWatch::default(),
        }
    }

    /// Wakes idle threads if a return of freed memory left much slack while the process is near
    /// its budget: pages that they own and others emptied, which only they can give back. The next
    /// sample returns what they gave.
    ///
    /// Slack of another kind stays, so each time that it does, they sleep for longer, until the
    /// process has had room again.
    fn wake_idle_threads(&mut self, now: Instant, release: Release) {
        if self.roomy {
            self.idle = IdleWatch::default();
            return;
        }
        let shared = &self.shared;
        let slack = shared.kept_slack.load(Ordering::Relaxed);
        if slack < shared.options.budget / WAKE_SLACK_DIVISOR
            || self.idle.after.is_some_and(|after| now < after)
        {
            return;
        }
        // They give back only what was asked for since they began to wait.
        release(true);
        (self.wake_idle)();
        self.idle.woken_at = Some(slack);
        self.idle.after = Some(now + self.idle.every);
    }

    /// Notes how much of the slack that was left as idle threads were woken went since.
    fn note_woken(&mut self, before: usize) {
        let left = self.shared.kept_slack.load(Ordering::Relaxed);
        self.idle.every = if left <= before / 4 * 3 {
            WAKE_EVERY
        } else {
            (self.idle.every * 2).min(WAKE_AT_LEAST_EVERY)
        };
    }

    /// Takes memory back from operators that can spill once the process is within the margin of
    /// its budget, so that the memory is free before an operator that cannot spill asks for it:
    /// what operators allocate meanwhile fits in the margin.
    fn reclaim_ahead(&mut self, now: Instant) {
        let shared = &self.shared;
        let watermark = shared.watermark();
        let used = shared.used_beside_freed(self.pool.held_by_queries());
        if used <= watermark
            || self
                .reclaimed
                .is_some_and(|at| now.duration_since(at) < RECLAIM_EVERY)
        {
            return;
        }
        if self.pool.reclaim(used - watermark, None, None) > 0 {
            self.reclaimed = Some(now);
        }
    }

    /// Measures the process once `release` returned freed memory to the OS: what has been free
    /// for the allocator's purge delay on every tick, or every [`RELEASE_WITH_ROOM_EVERY`] while
    /// the process has room, and all of it at once whenever the process is above its hard limit.
    fn sample(&mut self, now: Instant, release: Release) {
        let every = if self.roomy {
            self.release_with_room_every
        } else {
            RELEASE_EVERY
        };
        let woken_at = self.idle.woken_at.take();
        let due = now.duration_since(self.last_release) >= every;
        let returned = (due || woken_at.is_some()) && {
            self.last_release = now;
            // What woken threads gave back returns at once.
            release(woken_at.is_some())
        };
        let shared = &self.shared;
        let measured = if returned {
            shared.measure_returned()
        } else {
            shared.measure()
        };
        let Some(mut memory) = measured else {
            return;
        };
        if memory.charged() > shared.options.hard_limit {
            release(true);
            memory = shared.measure_returned().unwrap_or(memory);
        }
        self.roomy = memory.charged() <= shared.options.budget / 4 * ROOMY_SHARE;
        if let Some(before) = woken_at {
            self.note_woken(before);
        }
        self.wake_idle_threads(now, release);
        self.tick(now, memory.charged(), release);
    }

    /// Acts on a measurement of the process's anonymous memory, resident or swapped out, the
    /// slack already taken from it.
    fn tick(&mut self, now: Instant, anonymous: usize, release: Release) {
        let shared = &self.shared;
        let options = &shared.options;
        let over = anonymous > options.hard_limit;
        self.set_pressure(over);
        lakeserve_memory::slots::set_memory_pressure(anonymous > options.budget, over);
        shared.metadata_room.store(
            (shared.metadata)().min(options.metadata_room),
            Ordering::Relaxed,
        );
        let blocked = shared
            .gate
            .reads_blocked_for()
            .is_some_and(|blocked| blocked >= READS_BLOCKED);
        let short = over || blocked;
        self.over_since = match self.over_since {
            Some(since) if short && now.duration_since(since) >= CANCEL_AFTER => {
                let why = match over {
                    true => "memory above the hard limit",
                    false => "reads waited for memory that a full read room could not give them",
                };
                if self.pool.cancel_largest_for(why).is_some() {
                    shared.gate.wake();
                }
                Some(since)
            }
            Some(since) if short => Some(since),
            _ if short => Some(now),
            _ => None,
        };
        self.resize_elastic();
        let level = shared.gate_level();
        shared.gate.set_level(level);
        if shared.server.used() <= level {
            shared.gate.wake();
        }
        let slack = shared.slack.load(Ordering::Relaxed);
        let hard_level = options.hard_limit.saturating_sub(slack);
        shared.gate.set_hard_level(hard_level);
        shared.server.set_levels(level, hard_level);
        self.keep_huge_pages_within_slack(now, slack, release);
        self.reclaim_ahead(now);
    }

    /// Under `memory.huge_pages = "auto"`, keeps transparent huge pages for the rest of the process
    /// only as `advised` does once its `slack` passes the share of the budget that they may cost
    /// while the process is within the margin of its budget: a huge page stays resident whole
    /// while any allocation in it lives, and the slack it holds is memory queries lack. Further
    /// from the budget, the slack takes nothing queries use.
    ///
    /// The slack must outlast a return of the freed memory and a measurement's hold of its
    /// spikes, and huge pages must hold at least what it exceeds the share by: else they are not
    /// what costs the memory, and are kept. They are not taken up again once given up: the kernel
    /// would make them only as it collapses ranges, and the queries that left the slack may
    /// return.
    fn keep_huge_pages_within_slack(&mut self, now: Instant, slack: usize, release: Release) {
        let shared = &self.shared;
        let Some(limit) = shared.options.huge_page_slack else {
            return;
        };
        let over = slack > limit && shared.used(self.pool.held_by_queries()) > shared.watermark();
        self.huge_pages = match self.huge_pages {
            HugePageWatch::GivenUp => HugePageWatch::GivenUp,
            HugePageWatch::Kept(Some(after)) if now < after => self.huge_pages,
            HugePageWatch::Kept(_) if over => {
                release(true);
                HugePageWatch::Checking(now)
            }
            HugePageWatch::Kept(after) => HugePageWatch::Kept(after),
            HugePageWatch::Checking(since) if now.duration_since(since) < SLACK_MEMORY + TICK => {
                self.huge_pages
            }
            HugePageWatch::Checking(_) if !over => HugePageWatch::Kept(None),
            HugePageWatch::Checking(_) => {
                let huge = (self.huge_page_bytes)();
                if huge.is_none_or(|huge| huge >= slack - limit) {
                    (self.give_up_huge_pages)();
                    warn!(
                        "huge pages given up: the process holds {} MiB beyond its allocations, \
                         past {} MiB, {} MiB of it in huge pages, within {} MiB of its budget",
                        slack >> 20,
                        limit >> 20,
                        huge.map_or_else(|| "unknown".to_string(), |huge| (huge >> 20).to_string()),
                        shared.margin() >> 20
                    );
                    HugePageWatch::GivenUp
                } else {
                    info!(
                        "huge pages kept: the process holds {} MiB beyond its allocations, past {} \
                         MiB, but only {} MiB in huge pages",
                        slack >> 20,
                        limit >> 20,
                        huge.unwrap_or(0) >> 20
                    );
                    HugePageWatch::Kept(Some(now + HUGE_PAGE_RECHECK))
                }
            }
        };
    }

    /// Shrinks elastic memory by what the process holds beyond its budget; grows it toward its
    /// limit by what the process leaves below its budget less the margin and the room left to
    /// decoded metadata.
    fn resize_elastic(&self) {
        let shared = &self.shared;
        let _turn = shared.resizing.lock().unwrap_or_else(|e| e.into_inner());
        let budget = shared.options.budget;
        let queries = self.pool.held_by_queries();
        let held = shared.used(queries);
        if held > budget {
            let lacking = shared.used_beside_freed(queries).saturating_sub(budget);
            if lacking > 0 {
                shared.shed(lacking);
            }
            return;
        }
        let free = budget
            .saturating_sub(held)
            .saturating_sub(shared.margin())
            .saturating_sub(shared.metadata_room.load(Ordering::Relaxed));
        let lacking =
            |elastic: &Arc<dyn ElasticMemory>| elastic.limit().saturating_sub(elastic.capacity());
        let lacked: usize = shared.elastic.iter().map(lacking).sum();
        if free == 0 || lacked == 0 {
            return;
        }
        for elastic in &shared.elastic {
            let lacking = lacking(elastic);
            let more = if lacked <= free {
                lacking
            } else {
                (free as u128 * lacking as u128 / lacked as u128) as usize
            };
            if more > 0 {
                elastic.resize(elastic.capacity().saturating_add(more));
            }
        }
    }

    fn set_pressure(&self, pressure: bool) {
        if self.shared.pressure.swap(pressure, Ordering::Relaxed) != pressure {
            if pressure {
                warn!("memory above the hard limit: queries may not grow");
            } else {
                info!("memory back under the hard limit");
            }
        }
    }
}

/// Gives transparent huge pages up for the rest of the process, and returns the freed memory
/// that they hold to the OS, on a thread of its own: it takes a moment the governor does not have.
fn give_up_huge_pages() {
    let spawned = std::thread::Builder::new()
        .name("huge-pages".to_string())
        .spawn(|| {
            crate::huge_pages::give_up();
            release_freed_memory(true);
        });
    if let Err(e) = spawned {
        warn!("cannot give huge pages up: {e}");
    }
}

/// The resident bytes of freed memory that allocations took for reuse, ever, wrapping around.
fn reused_memory() -> usize {
    #[cfg(feature = "mimalloc")]
    return lakeserve_memory::mimalloc::reused_resident_bytes();
    #[cfg(not(feature = "mimalloc"))]
    0
}

/// Runs `f`, in which what this thread frees goes back to the OS at once.
fn returning_freed<R>(f: impl FnOnce() -> R) -> R {
    #[cfg(feature = "mimalloc")]
    return lakeserve_memory::mimalloc::returning_freed(f);
    #[cfg(not(feature = "mimalloc"))]
    f()
}

/// Returns freed memory to the OS if it is time, and with `force` all of it now; returns whether
/// it did.
fn release_freed_memory(force: bool) -> bool {
    #[cfg(feature = "mimalloc")]
    return lakeserve_memory::mimalloc::collect(force);
    #[cfg(not(feature = "mimalloc"))]
    force
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
