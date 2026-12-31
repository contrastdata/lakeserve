//! The server's query memory pool, the per-query pools within it, and the task context that
//! gives a query its own pool.
//!
//! A query is light until it holds more than a small allowance, then heavy until it ends; heavy
//! queries share equally what the pool leaves after light ones, never less than a floor. A
//! [`MemoryArbiter`] decides whether queries may take more of the server's memory. Within the
//! server's pool, a [`SpillSharePool`] shares memory among the operators of all queries.
//!
//! Reservations are what operators ask for; what a query holds is counted at the allocator, in
//! its [`QueryMemory`], which its task context carries. Past the server's hard limit the governor
//! cancels the query that holds the most beyond its grant, [`ServerMemoryPool::cancel_largest`];
//! its pool refuses all growth from then on and its stream fails.
//!
//! A query admitted on memory holds a [`Grant`] in its pool: the server's pool charges it what it
//! was granted until it held that, or what it holds, and reports how much it held at most
//! once it ends (see [`grants`]).

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use datafusion::common::{DataFusionError, Result, resources_datafusion_err};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReclaimer, MemoryReservation,
    human_readable_size,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SessionState, SessionStateBuilder, TaskContext};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::session::policy::{Grant, QueryPolicy};
use lakeserve_memory::{MemoryExceeded, QueryMemory, Work};
use log::{info, warn};

pub mod grants;
mod optional;
mod spill_share;
mod stream;

pub use grants::Ended;
pub use optional::optional_query_pool;
pub use spill_share::SpillSharePool;
pub use stream::{
    MemoryJoinSetTracer, QueryStream, execute_query, execute_query_partitioned, query_memory,
};

/// What queries hold in the server's pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    /// The bytes they reserved.
    pub reserved: usize,
    /// The bytes of those reserved ahead of their allocation, as room for a copy or a table about
    /// to be built: they count on top of what the allocator counts.
    pub ahead: usize,
}

impl Held {
    /// `reserved` bytes, none of them ahead.
    pub fn reserved(reserved: usize) -> Self {
        Self { reserved, ahead: 0 }
    }
}

/// Decides whether queries may hold more of the server's memory.
pub trait MemoryArbiter: Send + Sync {
    /// Whether queries, which hold `held`, may hold `additional` more for an operator that can
    /// spill what it holds or not; it may make room first, as by evicting cached data.
    fn admit(&self, held: Held, additional: usize, can_spill: bool) -> bool;

    /// What light queries may hold together without being asked.
    fn light_allowance(&self) -> usize;

    /// What the budget leaves beyond what the process uses while queries hold `held`, counting
    /// what caches would give back as free; `None` without a budget.
    fn room(&self, held: Held) -> Option<usize> {
        let _ = held;
        None
    }

    /// What the process holds beyond what the allocator counts, and what it counts: the slack
    /// beside each allocated byte.
    fn slack(&self) -> (usize, usize) {
        (0, 1)
    }
}

/// The most a query holds while it is light; less in a small pool.
const LIGHT_BYTES: usize = 64 << 20;

/// Refusals of operators that cannot spill are logged at most this often.
const REPORT_EVERY: Duration = Duration::from_secs(1);

/// How long a query the server cancelled has to end, freeing what it held, before the server
/// cancels another.
pub const CANCEL_GRACE: Duration = Duration::from_secs(5);

/// How long a refused request waits for what reclaims started to be written, and how often it
/// asks again meanwhile.
const RECLAIM_WAIT: Duration = Duration::from_millis(250);
const RECLAIM_POLL: Duration = Duration::from_millis(5);
/// A refused operator that cannot spill waits while memory is being freed; once this long passes
/// in which queries never held less than they had before, the one that holds the most gives way.
const NO_PROGRESS: Duration = Duration::from_secs(1);
/// What an operator may always hold, as the share of the pool [`ServerMemoryPool::floor`] gives
/// it, and at most [`MAX_FLOOR`]: a batch, a merge's cursors, an empty table.
const FLOOR_DIVISOR: usize = 2048;
const MAX_FLOOR: usize = 8 << 20;

/// The pool all queries of a server share: decorates the pool that bounds them with what the
/// queries hold, and with the arbiter of their growth.
pub struct ServerMemoryPool {
    inner: Arc<dyn MemoryPool>,
    /// What one query may always hold.
    query_floor: usize,
    arbiter: Option<Box<dyn MemoryArbiter>>,
    /// What queries hold.
    reserved: AtomicUsize,
    /// What of that queries reserved ahead of its allocation.
    ahead: AtomicUsize,
    /// What light queries hold.
    light_reserved: AtomicUsize,
    running: AtomicUsize,
    heavy: AtomicUsize,
    /// The running queries, for the governor to choose one to cancel.
    queries: Mutex<Vec<Weak<QueryMemoryPool>>>,
    /// How many queries the server cancelled, and when it last did.
    cancelled: AtomicU64,
    /// Reclaims that took memory back, the bytes they took, and the requests that waited for
    /// them.
    reclaims: AtomicU64,
    reclaimed: AtomicU64,
    reclaim_waits: AtomicU64,
    last_cancelled: Mutex<Option<Instant>>,
    /// When a refusal was last logged.
    reported: Mutex<Option<Instant>>,
    /// The grants that queries' pools hold, and those that ended.
    grants: Mutex<grants::Book>,
}

impl std::fmt::Debug for ServerMemoryPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerMemoryPool")
            .field("inner", &self.inner)
            .field("query_floor", &self.query_floor)
            .finish_non_exhaustive()
    }
}

impl ServerMemoryPool {
    pub fn new(
        inner: Arc<dyn MemoryPool>,
        query_floor: usize,
        arbiter: Option<Box<dyn MemoryArbiter>>,
    ) -> Self {
        Self {
            inner,
            query_floor,
            arbiter,
            reserved: AtomicUsize::new(0),
            ahead: AtomicUsize::new(0),
            light_reserved: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            heavy: AtomicUsize::new(0),
            queries: Mutex::new(Vec::new()),
            cancelled: AtomicU64::new(0),
            reclaims: AtomicU64::new(0),
            reclaimed: AtomicU64::new(0),
            reclaim_waits: AtomicU64::new(0),
            last_cancelled: Mutex::new(None),
            reported: Mutex::new(None),
            grants: Mutex::default(),
        }
    }

    /// Cancels the heavy query that holds the most beyond what it may hold, what it allocated or
    /// what it reserved; returns what the cancelled query held. A query may hold the floor every
    /// query may hold, or its grant if more: a query that holds what it was admitted with kept
    /// its promise, and the one furthest beyond its own is the one whose need was misjudged. A
    /// grant is in bytes as the allocator counts them, as what a query holds is. If every heavy
    /// query holds within its grant, the one furthest beyond the floor is cancelled: past the
    /// hard limit, one must be. While a query the server cancelled still runs, freeing what it
    /// held, no other is cancelled for [`CANCEL_GRACE`].
    ///
    /// Light queries are never chosen: they hold little and end soon.
    pub fn cancel_largest(&self) -> Option<usize> {
        self.cancel_largest_for("memory above the hard limit")
    }

    /// Cancels the heavy query that holds the most, as [`Self::cancel_largest`] does, for the
    /// reason `why` that the log gives.
    pub fn cancel_largest_for(&self, why: &str) -> Option<usize> {
        let queries = self.running_queries();
        let mut last = self
            .last_cancelled
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let unwinding = queries.iter().any(|query| query.memory.is_cancelled());
        if unwinding && last.is_some_and(|at| at.elapsed() < CANCEL_GRACE) {
            return None;
        }
        let heavy: Vec<&Arc<QueryMemoryPool>> = queries
            .iter()
            .filter(|query| query.heavy.load(Ordering::Relaxed) && !query.memory.is_cancelled())
            .collect();
        // The heavy query furthest beyond the floor, or beyond its grant if more and `granted`.
        let furthest_beyond = |granted: bool| {
            heavy
                .iter()
                .map(|query| {
                    let grant = query.grant.filter(|_| granted);
                    let may_hold = self
                        .query_floor
                        .max(grant.map_or(0, |grant| grant.bytes as usize));
                    (query.held().saturating_sub(may_hold), *query)
                })
                .filter(|(beyond, _)| *beyond > 0)
                .max_by_key(|(beyond, _)| *beyond)
                .map(|(_, query)| query)
        };
        let largest = furthest_beyond(true).or_else(|| furthest_beyond(false))?;
        let held = largest.held();
        if !largest.memory.cancel_with_held(held) {
            return None;
        }
        *last = Some(Instant::now());
        self.cancelled.fetch_add(1, Ordering::Relaxed);
        warn!(
            "{why}: cancelled the query that holds the most beyond its grant, {} \
             (allocated {}, reserved {}), of {} running",
            human_readable_size(held),
            human_readable_size(largest.memory.held()),
            human_readable_size(largest.reserved.load(Ordering::Relaxed)),
            queries.len()
        );
        Some(held)
    }

    /// Takes back at least `bytes`, if operators that can give memory back hold them, by having
    /// them spill: first from `requester`'s query if it holds more than its share, then from the
    /// queries furthest over their shares, then from `requester`'s, then from the rest. Within a
    /// query, reclaim proactively spillable operators first, largest first in each class. An
    /// operator keeps its floor: below it, a spill frees next to nothing of the pool and can
    /// cost its query far more, as a join's build side that spills sends its probe side to disk
    /// too. Returns the bytes the spills it started will free; `consumer`, the operator asking,
    /// is not asked.
    pub fn reclaim(
        &self,
        bytes: usize,
        requester: Option<&QueryMemoryPool>,
        consumer: Option<usize>,
    ) -> usize {
        let queries = self.running_queries();
        let is_requester =
            |query: &QueryMemoryPool| requester.is_some_and(|r| std::ptr::eq(r, query));
        // Read once each: queries grow and shrink meanwhile, and a sort whose keys change under it
        // panics.
        let mut others: Vec<((usize, usize), &QueryMemoryPool)> = queries
            .iter()
            .filter(|query| !is_requester(query))
            .map(|query| ((query.over_share(), query.held()), query.as_ref()))
            .collect();
        others.sort_by_key(|(size, _)| std::cmp::Reverse(*size));
        let mut order = Vec::with_capacity(queries.len());
        if let Some(requester) = requester.filter(|r| r.over_share() > 0) {
            order.push(requester);
        }
        order.extend(
            others
                .iter()
                .filter(|((over, _), _)| *over > 0)
                .map(|(_, q)| *q),
        );
        if let Some(requester) = requester.filter(|r| r.over_share() == 0) {
            order.push(requester);
        }
        order.extend(
            others
                .iter()
                .filter(|((over, _), _)| *over == 0)
                .map(|(_, q)| *q),
        );
        let mut started = 0;
        for query in order {
            if started >= bytes {
                break;
            }
            started += query.reclaim(bytes - started, consumer, requester.is_none());
        }
        if started > 0 {
            self.reclaims.fetch_add(1, Ordering::Relaxed);
            self.reclaimed.fetch_add(started as u64, Ordering::Relaxed);
        }
        started
    }

    /// What [`Self::reclaim`] could take back now for `consumer`, which is not asked.
    fn reclaimable(&self, consumer: Option<usize>) -> usize {
        self.running_queries()
            .iter()
            .map(|query| query.reclaimable(consumer))
            .sum()
    }

    /// Reclaims that took memory back, the bytes they took, and the requests that waited for
    /// them.
    pub fn reclaim_counters(&self) -> (u64, u64, u64) {
        (
            self.reclaims.load(Ordering::Relaxed),
            self.reclaimed.load(Ordering::Relaxed),
            self.reclaim_waits.load(Ordering::Relaxed),
        )
    }

    /// How many queries the server cancelled to stay below its hard limit.
    pub fn cancelled_queries(&self) -> u64 {
        self.cancelled.load(Ordering::Relaxed)
    }

    /// The queries that run now, with what each holds.
    pub fn query_memory(&self) -> Vec<Arc<QueryMemory>> {
        self.running_queries()
            .into_iter()
            .map(|query| Arc::clone(&query.memory))
            .collect()
    }

    fn running_queries(&self) -> Vec<Arc<QueryMemoryPool>> {
        let mut queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        queries.retain(|query| query.strong_count() > 0);
        queries.iter().filter_map(Weak::upgrade).collect()
    }

    /// The bytes that running queries hold.
    pub fn reserved_by_queries(&self) -> usize {
        self.reserved.load(Ordering::Relaxed)
    }

    /// What running queries hold: the bytes they reserved, and of those the bytes reserved ahead.
    pub fn held_by_queries(&self) -> Held {
        Held {
            reserved: self.reserved.load(Ordering::Relaxed),
            ahead: self.ahead.load(Ordering::Relaxed),
        }
    }

    /// What an operator may always hold, without its query's share or the arbiter, and what a
    /// reclaim leaves it: so little that what every operator holds this way the arbiter sees
    /// counted, and enough for an operator that has spilled what it can to go on.
    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    fn floor(&self) -> usize {
        match self.inner.memory_limit() {
            MemoryLimit::Finite(total) => (total / FLOOR_DIVISOR).min(MAX_FLOOR),
            _ => MAX_FLOOR,
        }
    }

    /// Whether `query` is the heavy query that holds the most, which gives way when memory runs
    /// out: [`Self::cancel_largest`] would choose it.
    fn holds_the_most(&self, query: &QueryMemoryPool) -> bool {
        self.running_queries()
            .iter()
            .filter(|other| other.heavy.load(Ordering::Relaxed) && !other.memory.is_cancelled())
            .max_by_key(|other| other.held())
            .is_none_or(|largest| std::ptr::eq(Arc::as_ptr(largest), query))
    }

    /// What the server's budget leaves now, beyond what queries hold and what else the process
    /// uses; `None` without an arbiter, which keeps no budget.
    pub fn room(&self) -> Option<usize> {
        self.arbiter.as_ref()?.room(self.held_by_queries())
    }

    /// What the process holds beyond what the allocator counts, and what it counts: see
    /// [`MemoryArbiter::slack`].
    pub fn slack(&self) -> (usize, usize) {
        self.arbiter
            .as_ref()
            .map_or((0, 1), |arbiter| arbiter.slack())
    }

    /// What a heavy query may always hold, whatever the others hold.
    pub fn query_floor(&self) -> usize {
        self.query_floor
    }

    /// The server's pool, if `pool` is one.
    pub fn of(pool: &Arc<dyn MemoryPool>) -> Option<Arc<Self>> {
        (Arc::clone(pool) as Arc<dyn Any + Send + Sync>)
            .downcast::<Self>()
            .ok()
    }

    /// The running queries that hold more than a light query may.
    pub fn heavy_queries(&self) -> usize {
        self.heavy.load(Ordering::Relaxed)
    }

    /// Whether a refusal is to be logged: none was shortly before.
    fn report_due(&self) -> bool {
        let mut reported = self.reported.lock().unwrap_or_else(|e| e.into_inner());
        if reported.is_some_and(|at| at.elapsed() < REPORT_EVERY) {
            return false;
        }
        *reported = Some(Instant::now());
        true
    }

    /// The most a light query holds in this pool.
    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    pub fn light_bytes(&self) -> usize {
        match self.inner.memory_limit() {
            MemoryLimit::Finite(total) => (total / 256).min(LIGHT_BYTES),
            _ => LIGHT_BYTES,
        }
    }
}

impl std::fmt::Display for ServerMemoryPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ServerMemoryPool(query floor: {}, inner: {})",
            human_readable_size(self.query_floor),
            self.inner
        )
    }
}

impl MemoryPool for ServerMemoryPool {
    fn name(&self) -> &str {
        "server"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

/// One query's pool within the server's: refuses growth that would take the query past its share,
/// and all growth once the server cancelled the query.
#[derive(Debug)]
pub struct QueryMemoryPool {
    retry: bool,
    server: Arc<ServerMemoryPool>,
    /// What the query holds, as its allocations count it.
    memory: Arc<QueryMemory>,
    reserved: AtomicUsize,
    /// Whether this query has held more than a light query may.
    heavy: AtomicBool,
    /// What this query holds as a light query, counted in the server's light reservations.
    light: AtomicUsize,
    /// The operators of the query that can give memory back, by consumer id.
    reclaimers: Mutex<Vec<(usize, Arc<dyn MemoryReclaimer>)>>,
    /// What the query was admitted with, which the server charges it until it held it and the
    /// governor weighs it against when it cancels a query.
    grant: Option<Grant>,
    /// Whether the query held less than it would have: it was refused memory, as an operator
    /// spilled or failed for, or gave some back for other queries.
    short: AtomicBool,
}

impl QueryMemoryPool {
    /// The pool of a query of `server`, which counts what it holds in `memory`.
    pub fn new(server: Arc<ServerMemoryPool>, memory: Arc<QueryMemory>) -> Arc<Self> {
        Self::for_attempt(server, memory, false, None)
    }

    /// The pool of a query of `server` admitted with `grant`, which `server` charges it until the
    /// pool is dropped.
    pub fn granted(
        server: Arc<ServerMemoryPool>,
        memory: Arc<QueryMemory>,
        grant: Grant,
    ) -> Arc<Self> {
        Self::for_attempt(server, memory, false, Some(grant))
    }

    fn for_attempt(
        server: Arc<ServerMemoryPool>,
        memory: Arc<QueryMemory>,
        retry: bool,
        grant: Option<Grant>,
    ) -> Arc<Self> {
        server.running.fetch_add(1, Ordering::Relaxed);
        let pool = Arc::new(Self {
            retry,
            server: Arc::clone(&server),
            memory,
            reserved: AtomicUsize::new(0),
            heavy: AtomicBool::new(false),
            light: AtomicUsize::new(0),
            reclaimers: Mutex::new(Vec::new()),
            grant,
            short: AtomicBool::new(false),
        });
        if let Some(grant) = grant {
            server.grant_started(grant.id);
        }
        let mut queries = server.queries.lock().unwrap_or_else(|e| e.into_inner());
        queries.retain(|query| query.strong_count() > 0);
        queries.push(Arc::downgrade(&pool));
        drop(queries);
        pool
    }

    pub fn memory(&self) -> &Arc<QueryMemory> {
        &self.memory
    }

    /// What the query holds beyond its share of the server's pool.
    fn over_share(&self) -> usize {
        self.held().saturating_sub(self.limit())
    }

    /// The query's operators that can give memory back now, but `exclude`, with what each can
    /// give: what it holds beyond the floor. Only those that give it back before it is needed if
    /// `ahead`.
    fn reclaimers(
        &self,
        exclude: Option<usize>,
        ahead: bool,
    ) -> Vec<((bool, usize), Arc<dyn MemoryReclaimer>)> {
        // Probing a sorter can release its last owner and unregister its reservation.
        // Snapshot the handles before invoking any operator code.
        let registered = self
            .reclaimers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let floor = self.server.floor();
        registered
            .into_iter()
            .filter(|(id, _)| Some(*id) != exclude)
            .filter_map(|(_, reclaimer)| {
                let proactive = reclaimer.can_reclaim_ahead();
                if ahead && !proactive {
                    return None;
                }
                let bytes = reclaimer.reclaimable().saturating_sub(floor);
                (bytes > 0).then_some(((proactive, bytes), reclaimer))
            })
            .collect()
    }

    /// What the query's operators, but `exclude`, can give back now.
    fn reclaimable(&self, exclude: Option<usize>) -> usize {
        self.reclaimers(exclude, false)
            .iter()
            .map(|((_, bytes), _)| bytes)
            .sum()
    }

    /// Has the query's operators that hold the most spill at least `bytes`, but `exclude`;
    /// returns the bytes the spills will free.
    fn reclaim(&self, bytes: usize, exclude: Option<usize>, ahead: bool) -> usize {
        let mut reclaimers = self.reclaimers(exclude, ahead);
        reclaimers.sort_by_key(|(priority, _)| std::cmp::Reverse(*priority));
        let mut started = 0;
        for ((_, give), reclaimer) in reclaimers {
            if started >= bytes {
                break;
            }
            started += reclaimer.reclaim((bytes - started).min(give));
        }
        if started > 0 {
            // Its operators spill when next polled: on more than the few CPU slots a query that
            // did much keeps, as others wait for what the spills free.
            self.memory.slots().spill_requested();
            self.short.store(true, Ordering::Relaxed);
        }
        started
    }

    /// Whether a request refused for `consumer` waits for what reclaims free: one that cannot
    /// spill would fail its query; one that can spills itself instead once its query holds more
    /// than its share.
    fn waits_for_reclaim(&self, consumer: &MemoryConsumer) -> bool {
        !consumer.can_spill() || self.over_share() == 0
    }

    /// What the query holds: what it allocated, or what it reserved if more.
    fn held(&self) -> usize {
        self.memory
            .held()
            .max(self.reserved.load(Ordering::Relaxed))
    }

    /// Whether this query is heavy once it holds `next` bytes.
    fn heavy_at(&self, next: usize) -> bool {
        self.heavy.load(Ordering::Relaxed) || next > self.server.light_bytes()
    }

    /// What this query may hold now, as a heavy query.
    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    fn limit(&self) -> usize {
        let server = &self.server;
        let MemoryLimit::Finite(total) = server.inner.memory_limit() else {
            return server.query_floor;
        };
        let running = server.running.load(Ordering::Relaxed);
        // Counted as heavy even before it is, since the limit is what it may grow to.
        let heavy = (server.heavy.load(Ordering::Relaxed)
            + usize::from(!self.heavy.load(Ordering::Relaxed)))
        .max(1);
        let light = running.saturating_sub(heavy);
        let shared = total.saturating_sub(light.saturating_mul(server.light_bytes()));
        (shared / heavy).max(server.query_floor)
    }

    /// Counts this query as heavy, once, when it is about to hold `next` bytes.
    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    fn mark_heavy(&self, next: usize) {
        if !matches!(self.server.inner.memory_limit(), MemoryLimit::Finite(_)) {
            return;
        }
        if next > self.server.light_bytes()
            && self
                .heavy
                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            self.server.heavy.fetch_add(1, Ordering::Relaxed);
            self.forget_light();
        }
    }

    /// Accounts `additional` bytes this query now holds, `held` in all.
    fn hold(&self, additional: usize, held: usize) {
        self.memory.note_reserved(held);
        self.mark_heavy(held);
        self.server
            .reserved
            .fetch_add(additional, Ordering::Relaxed);
        if !self.heavy.load(Ordering::Relaxed) {
            self.light.fetch_add(additional, Ordering::Relaxed);
            self.server
                .light_reserved
                .fetch_add(additional, Ordering::Relaxed);
            // Turned heavy meanwhile: what it counted as light is no longer.
            if self.heavy.load(Ordering::Relaxed) {
                self.forget_light();
            }
        }
    }

    /// Accounts `shrink` bytes this query no longer holds.
    fn release(&self, shrink: usize) {
        self.reserved.fetch_sub(shrink, Ordering::Relaxed);
        self.server.reserved.fetch_sub(shrink, Ordering::Relaxed);
        if let Ok(light) = self
            .light
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |light| {
                (light > 0).then(|| light.saturating_sub(shrink))
            })
        {
            self.server
                .light_reserved
                .fetch_sub(light.min(shrink), Ordering::Relaxed);
        }
    }

    /// Logs what holds the server's memory when `by` refuses an operator that cannot spill,
    /// unless the server did shortly before.
    fn report_refusal(&self, reservation: &MemoryReservation, additional: usize, by: &str) {
        if !can_spill_now(reservation) && self.server.report_due() {
            info!(
                "{by} refused {} to {} (holding {}); the query holds {} of {}, queries {}: {}",
                human_readable_size(additional),
                reservation.consumer().name(),
                human_readable_size(reservation.size()),
                human_readable_size(self.reserved.load(Ordering::Relaxed)),
                human_readable_size(self.limit()),
                human_readable_size(self.server.reserved_by_queries()),
                self.server
            );
        }
    }

    /// Stops counting what this query holds as light.
    fn forget_light(&self) {
        self.server
            .light_reserved
            .fetch_sub(self.light.swap(0, Ordering::Relaxed), Ordering::Relaxed);
    }

    /// Whether `arbiter` decides on growth to `next` bytes of which `additional` are new: always
    /// for a heavy query; for a light one, once light queries would hold more than its allowance.
    fn needs_admission(&self, arbiter: &dyn MemoryArbiter, additional: usize, next: usize) -> bool {
        additional > 0
            && (self.heavy_at(next)
                || self
                    .server
                    .light_reserved
                    .load(Ordering::Relaxed)
                    .saturating_add(additional)
                    > arbiter.light_allowance())
    }
}

impl Drop for QueryMemoryPool {
    fn drop(&mut self) {
        self.end_grant();
        self.forget_light();
        if self.heavy.load(Ordering::Relaxed) {
            self.server.heavy.fetch_sub(1, Ordering::Relaxed);
        }
        self.server.running.fetch_sub(1, Ordering::Relaxed);
    }
}

impl std::fmt::Display for QueryMemoryPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "QueryMemoryPool(limit: {}, server: {})",
            human_readable_size(self.limit()),
            self.server
        )
    }
}

impl MemoryPool for QueryMemoryPool {
    fn name(&self) -> &str {
        "query"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.server.register(consumer);
        if let Some(reclaimer) = consumer.reclaimer() {
            self.reclaimers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((consumer.id(), Arc::clone(reclaimer)));
        }
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.server.unregister(consumer);
        if consumer.reclaimer().is_some() {
            self.reclaimers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|(id, _)| *id != consumer.id());
        }
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.server.grow(reservation, additional);
        let held = self.reserved.fetch_add(additional, Ordering::Relaxed) + additional;
        self.hold(additional, held);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.server.shrink(reservation, shrink);
        self.release(shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.grow_with(reservation, additional, false)
    }

    fn try_grow_ahead(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.grow_with(reservation, additional, true)
    }

    /// Optional growth, such as a table sized ahead for the groups an earlier run reached, gets
    /// one admission decision: an operator that holds nothing yet would otherwise wait for
    /// memory as one that cannot spill, and have others spill or be cancelled for an
    /// optimization it can skip.
    fn try_grow_optional(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.memory.check().map_err(cancelled)?;
        self.try_grow_once(reservation, additional, false, true)
    }

    fn backed(&self, _reservation: &MemoryReservation, bytes: usize) {
        let _ = self
            .server
            .ahead
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |ahead| {
                Some(ahead.saturating_sub(bytes))
            });
    }

    fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit())
    }
}

impl QueryMemoryPool {
    /// Grows `reservation` by `additional`, ahead of their allocation if `ahead`, and notes a
    /// refusal as the query being short of memory. A refused request has an answer other than an
    /// error where one exists:
    /// - an operator that can spill is refused once its query is over its share, and spills;
    ///   within its share, it waits a moment for what reclaims take back from others, if they
    ///   can give all it asks for;
    /// - an operator that cannot spill waits while memory is being freed, taking it back from
    ///   operators that can give it; once none is, the query that holds the most gives way: this
    ///   one fails, if it is that query, or that one is cancelled while this one waits on.
    fn grow_with(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
        ahead: bool,
    ) -> Result<()> {
        let grown = self.try_grow_with(reservation, additional, ahead);
        if grown.is_err() {
            self.short.store(true, Ordering::Relaxed);
        }
        grown
    }

    fn try_grow_with(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
        ahead: bool,
    ) -> Result<()> {
        self.memory.check().map_err(cancelled)?;
        let refused = match self.try_grow_once(reservation, additional, ahead, false) {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        // One that holds nothing to spill waits as one that cannot spill.
        let consumer = reservation.consumer();
        if !can_spill_now(reservation) {
            return self.wait_for_memory(reservation, additional, ahead, refused);
        }
        // Refusing this request already makes the caller spill. Asking another
        // operator to spill as well would start two spills for the same bytes.
        if !self.waits_for_reclaim(consumer) {
            return Err(refused);
        }
        // Nor do others spill for part of it: refused all the same, the caller would spill too.
        if self.server.reclaimable(Some(consumer.id())) < additional {
            return Err(refused);
        }
        let started = self
            .server
            .reclaim(additional, Some(self), Some(consumer.id()));
        if started == 0 {
            return Err(refused);
        }
        self.server.reclaim_waits.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + RECLAIM_WAIT;
        while Instant::now() < deadline {
            wait(RECLAIM_POLL);
            self.memory.check().map_err(cancelled)?;
            if self
                .try_grow_once(reservation, additional, ahead, false)
                .is_ok()
            {
                return Ok(());
            }
        }
        Err(refused)
    }

    /// Waits for memory for an operator that cannot spill: see [`Self::grow_with`].
    fn wait_for_memory(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
        ahead: bool,
        refused: DataFusionError,
    ) -> Result<()> {
        let consumer = reservation.consumer().id();
        self.server.reclaim_waits.fetch_add(1, Ordering::Relaxed);
        // The least that queries held since the wait began. Other queries that come and go free
        // only what they took: a stream of them must not keep this one waiting for ever.
        let mut least = self.server.reserved_by_queries();
        let mut freed_at = Instant::now();
        let mut reclaimed_at: Option<Instant> = None;
        let mut gave_way_at: Option<Instant> = None;
        loop {
            let now = Instant::now();
            if reclaimed_at.is_none_or(|at| now.duration_since(at) >= RECLAIM_WAIT) {
                // An accepted spill request may still be waiting for its operator to run.
                self.server.reclaim(additional, Some(self), Some(consumer));
                reclaimed_at = Some(now);
            }
            wait(RECLAIM_POLL);
            self.memory.check().map_err(cancelled)?;
            if self
                .try_grow_once(reservation, additional, ahead, false)
                .is_ok()
            {
                return Ok(());
            }
            let now = Instant::now();
            let reserved = self.server.reserved_by_queries();
            if reserved < least {
                freed_at = now;
                least = reserved;
            }
            if now.duration_since(freed_at) < NO_PROGRESS {
                continue;
            }
            match gave_way_at {
                _ if self.server.holds_the_most(self) => return Err(refused),
                None => {
                    self.server.cancel_largest();
                    gave_way_at = Some(now);
                    freed_at = now;
                }
                Some(at) if now.duration_since(at) >= CANCEL_GRACE => return Err(refused),
                Some(_) => {}
            }
        }
    }

    /// Grows `reservation` by `additional` if the query's share, the arbiter and the server's
    /// pool allow it. An operator that can give memory back may grow beyond the query's share:
    /// what it holds beyond it is taken back when others need it.
    fn try_grow_once(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
        ahead: bool,
        optional: bool,
    ) -> Result<()> {
        let consumer = reservation.consumer();
        // What an operator may always hold is neither refused nor asked about.
        if !optional && reservation.size().saturating_add(additional) <= self.server.floor() {
            // Fixed-size accumulators can report zero growth after every batch. Cancellation
            // was checked by the caller. Only here is admission unconditional, so leave the
            // shared counters and the consumer registry untouched when nothing changed.
            if additional == 0 {
                return Ok(());
            }
            self.server.inner.grow(reservation, additional);
            let held = self.reserved.fetch_add(additional, Ordering::Relaxed) + additional;
            self.hold(additional, held);
            if ahead {
                self.server.ahead.fetch_add(additional, Ordering::Relaxed);
            }
            return Ok(());
        }
        // Take the bytes from this query's share before asking the arbiter, so that it decides on
        // what the query holds with them, even while the query's other operators grow at once.
        // The share bounds what spills: an operator that cannot spill, or that gives memory back
        // when others need it, is bounded by the arbiter alone.
        // A retry already exhausted memory with the usual share. Spill existing state at the
        // query's guaranteed allowance, leaving room for partitioning copies and input buffers.
        let limit = if self.retry && can_spill_now(reservation) && self.server.query_floor > 0 {
            self.server.query_floor
        } else if optional || (consumer.can_spill() && consumer.reclaimer().is_none()) {
            self.limit()
        } else {
            usize::MAX
        };
        let mut current = self.reserved.load(Ordering::Relaxed);
        let next = loop {
            let next = current.saturating_add(additional);
            if next > limit {
                return Err(resources_datafusion_err!(
                    "the query needs more than its memory limit of {} ({} requested by {}, {} held)",
                    human_readable_size(limit),
                    human_readable_size(additional),
                    reservation.consumer().name(),
                    human_readable_size(current)
                ));
            }
            match self.reserved.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break next,
                Err(actual) => current = actual,
            }
        };
        // A promise counts before the arbiter decides on it, so that promises asked for at once,
        // as by the joins of a query's partitions finishing their build sides together, are
        // decided on together rather than each as if it were the only one.
        let promised = if ahead { additional } else { 0 };
        self.server.ahead.fetch_add(promised, Ordering::Relaxed);
        let refuse = |reason: DataFusionError, by: &str| {
            self.reserved.fetch_sub(additional, Ordering::Relaxed);
            let _ = self
                .server
                .ahead
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |ahead| {
                    Some(ahead.saturating_sub(promised))
                });
            self.report_refusal(reservation, additional, by);
            Err(reason)
        };
        if let Some(arbiter) = &self.server.arbiter
            && self.needs_admission(arbiter.as_ref(), additional, next)
        {
            // What others promised, without this request, which the arbiter adds.
            let mut held = self.server.held_by_queries();
            held.ahead = held.ahead.saturating_sub(promised);
            if !arbiter.admit(held, additional, optional || can_spill_now(reservation)) {
                return refuse(
                    resources_datafusion_err!(
                        "the server is short of memory ({} requested by {})",
                        human_readable_size(additional),
                        reservation.consumer().name()
                    ),
                    "the arbiter",
                );
            }
        }
        if let Err(e) = self.server.try_grow(reservation, additional) {
            return refuse(e, "the pool");
        }
        self.hold(additional, next);
        Ok(())
    }
}

/// Whether refusing `reservation` more makes its operator spill: only if the operator can spill
/// and holds something. A sort refused its first batch has nothing to spill and fails the query,
/// while the operators that hold the memory are refused in turn when they next grow, and spill.
fn can_spill_now(reservation: &MemoryReservation) -> bool {
    reservation.consumer().can_spill() && reservation.size() > 0
}

/// Waits `duration` on the calling thread, telling a multi-threaded runtime first, so that the
/// tasks a reclaim spawned to free memory run on its other threads meanwhile.
fn wait(duration: Duration) {
    // The operators whose spills make room may need the CPU slot this poll holds.
    lakeserve_memory::slots::without_slot(|| sleep(duration));
}

fn sleep(duration: Duration) {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| std::thread::sleep(duration));
        }
        _ => std::thread::sleep(duration),
    }
}

/// The error of a query the server cancelled to stay below its hard limit: out of memory, so that
/// the query may run again alone.
pub fn cancelled(e: MemoryExceeded) -> DataFusionError {
    DataFusionError::ResourcesExhausted(e.to_string())
}

/// The task context of one query of the session `state` builds, which counts what the query holds
/// in a [`QueryMemory`] of its own: with a memory pool of its own within the server's too, if the
/// session runs in a server's pool, which holds the grant of the session's [`QueryPolicy`]. A
/// session whose configuration holds a [`Work`] runs its queries as queries of that work.
pub fn query_task_context(mut state: SessionStateBuilder) -> Result<Arc<TaskContext>> {
    let mut config = state.config().take().unwrap_or_default();
    if let Some(runtime) = state.runtime_env() {
        *runtime = query_runtime(&mut config, runtime)?;
    }
    let state = state.with_config(config).build();
    Ok(Arc::new(TaskContext::from(&state)))
}

/// As [`query_task_context`], the context of one query, with the session ID `id`, that runs with
/// `config` and the functions and runtime of `state`: for a `state` whose functions have the
/// options of `config`.
pub fn task_context_in(
    state: &SessionState,
    id: String,
    mut config: SessionConfig,
) -> Result<Arc<TaskContext>> {
    let runtime = query_runtime(&mut config, state.runtime_env())?;
    Ok(Arc::new(TaskContext::new(
        None,
        id,
        config,
        state.scalar_functions().clone(),
        state.higher_order_functions().clone(),
        state.aggregate_functions().clone(),
        state.window_functions().clone(),
        runtime,
    )))
}

/// `runtime` with a memory pool for one query, whose memory `config` then carries.
fn query_runtime(config: &mut SessionConfig, runtime: &Arc<RuntimeEnv>) -> Result<Arc<RuntimeEnv>> {
    let memory = match config.get_extension::<Work>() {
        Some(work) => work.query(),
        None => QueryMemory::new(),
    };
    let policy = QueryPolicy::of(config);
    let runtime = match ServerMemoryPool::of(&runtime.memory_pool) {
        Some(server) => RuntimeEnvBuilder::from_runtime_env(runtime)
            .with_memory_pool(QueryMemoryPool::for_attempt(
                server,
                Arc::clone(&memory),
                policy.memory_retry,
                policy.memory_grant,
            ))
            .build_arc()?,
        None => Arc::clone(runtime),
    };
    config.set_extension(memory);
    Ok(runtime)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    use super::*;

    /// Refuses all growth it is asked about while the server is short of memory.
    struct Arbiter(Arc<AtomicBool>);

    impl MemoryArbiter for Arbiter {
        fn admit(&self, _held: Held, _additional: usize, _can_spill: bool) -> bool {
            !self.0.load(Ordering::Relaxed)
        }

        fn light_allowance(&self) -> usize {
            4
        }
    }

    /// A server pool of `size` bytes in which a query may always hold 300.
    fn server(size: usize, arbiter: Option<Box<dyn MemoryArbiter>>) -> Arc<ServerMemoryPool> {
        Arc::new(ServerMemoryPool::new(
            Arc::new(GreedyMemoryPool::new(size)),
            300,
            arbiter,
        ))
    }

    fn query(server: &Arc<ServerMemoryPool>) -> Arc<dyn MemoryPool> {
        QueryMemoryPool::new(Arc::clone(server), QueryMemory::new())
    }

    #[test]
    fn optional_reads_refuse_pressure_without_waiting_or_cancelling() {
        let server = server(
            1000,
            Some(Box::new(Arbiter(Arc::new(AtomicBool::new(true))))),
        );
        let pool = query(&server);
        let copy = MemoryConsumer::new("optional read").register(&optional_query_pool(&pool));
        assert!(copy.try_grow_ahead(701).is_err());
        assert_eq!(server.reclaim_waits.load(Ordering::Relaxed), 0);
        assert_eq!(server.cancelled.load(Ordering::Relaxed), 0);
        assert_eq!(server.held_by_queries().ahead, 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn optional_growth_refuses_pressure_without_waiting_or_cancelling() {
        let server = server(
            1000,
            Some(Box::new(Arbiter(Arc::new(AtomicBool::new(true))))),
        );
        let pool = query(&server);
        // An operator that holds nothing would wait for memory on an ordinary request.
        let table = MemoryConsumer::new("table sized ahead").register(&pool);
        assert!(table.try_grow_optional(701).is_err());
        assert_eq!(server.reclaim_waits.load(Ordering::Relaxed), 0);
        assert_eq!(server.cancelled.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(table.size(), 0);
    }

    #[test]
    fn an_oom_retry_spills_at_its_guaranteed_allowance() {
        let server = server(1000, None);
        let pool: Arc<dyn MemoryPool> =
            QueryMemoryPool::for_attempt(server, QueryMemory::new(), true, None);
        let spillable = MemoryConsumer::new("aggregate")
            .with_can_spill(true)
            .register(&pool);
        spillable.try_grow(300).unwrap();
        assert!(spillable.try_grow(1).is_err());
        let input = MemoryConsumer::new("input").register(&pool);
        input.try_grow(100).unwrap();
    }

    #[test]
    fn a_heavy_query_beside_light_ones_may_hold_most_of_the_pool() {
        // A pool of 1000 bytes, where a light query holds at most 3.
        let server = server(1000, None);
        let (first, second, third) = (query(&server), query(&server), query(&server));
        let a = MemoryConsumer::new("a")
            .with_can_spill(true)
            .register(&first);
        let b = MemoryConsumer::new("b")
            .with_can_spill(true)
            .register(&second);
        b.try_grow(2).unwrap();
        // The light queries keep their allowance; the heavy one may hold the rest.
        a.try_grow(994).unwrap();
        assert!(a.try_grow(1).is_err());
        drop((a, b, third));
        assert_eq!(server.reserved(), 0);
        assert_eq!(server.reserved_by_queries(), 0);
    }

    #[test]
    fn a_server_short_of_memory_refuses_heavy_queries_only() {
        let short = Arc::new(AtomicBool::new(false));
        let server = server(1000, Some(Box::new(Arbiter(Arc::clone(&short)))));
        let (light, heavy) = (query(&server), query(&server));
        let a = MemoryConsumer::new("a").register(&light);
        let b = MemoryConsumer::new("b").register(&heavy);
        b.try_grow(100).unwrap();
        short.store(true, Ordering::Relaxed);
        a.try_grow(3).unwrap();
        // Past its allowance it would be heavy.
        assert!(a.try_grow(1).is_err());
        assert!(b.try_grow(1).is_err());
        b.try_grow(0).unwrap();
        // Light queries together may hold the arbiter's allowance for them, and no more.
        let other = query(&server);
        let c = MemoryConsumer::new("c").register(&other);
        c.try_grow(1).unwrap();
        assert!(c.try_grow(1).is_err());
        // What a light query frees no longer counts against the allowance.
        drop(c);
        let c = MemoryConsumer::new("c").register(&other);
        c.try_grow(1).unwrap();
        short.store(false, Ordering::Relaxed);
        // Turning heavy, a query stops counting as light.
        a.try_grow(1).unwrap();
        assert_eq!(server.light_reserved.load(Ordering::Relaxed), 1);
        assert_eq!(server.heavy_queries(), 2);
        drop((a, b, c, light, heavy, other));
        assert_eq!(server.reserved(), 0);
        assert_eq!(server.light_reserved.load(Ordering::Relaxed), 0);
        assert_eq!(server.heavy_queries(), 0);
    }

    /// Refuses the growth of operators that can spill while the server is short of memory.
    struct SpillArbiter(Arc<AtomicBool>);

    impl MemoryArbiter for SpillArbiter {
        fn admit(&self, _held: Held, _additional: usize, can_spill: bool) -> bool {
            !(can_spill && self.0.load(Ordering::Relaxed))
        }

        fn light_allowance(&self) -> usize {
            0
        }
    }

    #[test]
    fn an_operator_that_holds_nothing_to_spill_is_not_refused_as_one_that_can_spill() {
        let short = Arc::new(AtomicBool::new(false));
        let server = server(1000, Some(Box::new(SpillArbiter(Arc::clone(&short)))));
        let pool = query(&server);
        let holder = MemoryConsumer::new("holder")
            .with_can_spill(true)
            .register(&pool);
        holder.try_grow(100).unwrap();
        short.store(true, Ordering::Relaxed);
        // The operator that holds memory is refused, and spills.
        assert!(holder.try_grow(10).is_err());
        // One that holds nothing yet could not spill: it is asked about as one that cannot.
        let empty = MemoryConsumer::new("empty")
            .with_can_spill(true)
            .register(&pool);
        empty.try_grow(10).unwrap();
        assert!(empty.try_grow(10).is_err());
        // Having spilled everything, an operator may take its next batch.
        holder.free();
        holder.try_grow(10).unwrap();
    }

    /// Admits what queries promise and what they hold, up to `budget` bytes.
    struct Budget(usize);

    impl MemoryArbiter for Budget {
        fn admit(&self, held: Held, additional: usize, _can_spill: bool) -> bool {
            held.reserved.max(held.ahead) + additional <= self.0
        }

        fn light_allowance(&self) -> usize {
            0
        }
    }

    #[test]
    fn a_promise_counts_against_the_next_and_not_twice_against_its_own() {
        let server = server(10_000, Some(Box::new(Budget(1000))));
        let pool = query(&server);
        let first = MemoryConsumer::new("first").register(&pool);
        let second = MemoryConsumer::new("second").register(&pool);
        // Each fits alone: the arbiter does not count a request's own promise with it.
        first.try_grow_ahead(600).unwrap();
        assert_eq!(server.held_by_queries().ahead, 600);
        // The first promise counts against the second.
        assert!(second.try_grow_ahead(600).is_err());
        assert_eq!(server.held_by_queries().ahead, 600);
        // Backed, or given up, it no longer does.
        first.backed(600);
        first.free();
        second.try_grow_ahead(600).unwrap();
        drop((first, second));
        assert_eq!(server.held_by_queries(), Held::default());
    }

    #[test]
    fn heavy_queries_share_the_pool_until_one_ends() {
        let server = server(1000, None);
        let first = query(&server);
        let a = MemoryConsumer::new("a")
            .with_can_spill(true)
            .register(&first);
        a.try_grow(450).unwrap();
        let second = query(&server);
        let b = MemoryConsumer::new("b")
            .with_can_spill(true)
            .register(&second);
        b.try_grow(100).unwrap();
        // Two heavy queries: each may hold half.
        assert!(a.try_grow(60).is_err());
        a.try_grow(50).unwrap();
        // A query that shrinks stays heavy.
        b.shrink(100);
        assert!(a.try_grow(1).is_err());
        // Its share comes back once the other query is done.
        drop((b, second));
        a.try_grow(400).unwrap();
        drop(a);
        assert_eq!(server.reserved(), 0);
        assert_eq!(first.reserved(), 0);
    }

    #[test]
    fn zero_growth_still_checks_cancellation_and_the_current_share() {
        let server = server(10_000, None);
        let memory = QueryMemory::new();
        let first: Arc<dyn MemoryPool> =
            QueryMemoryPool::new(Arc::clone(&server), Arc::clone(&memory));
        let small = MemoryConsumer::new("small").register(&first);
        let large = MemoryConsumer::new("large")
            .with_can_spill(true)
            .register(&first);
        large.try_grow(6000).unwrap();
        small.try_grow_ahead(server.floor()).unwrap();
        // A second heavy query takes half the pool. The first now exceeds its share.
        let second = query(&server);
        let other = MemoryConsumer::new("other").register(&second);
        other.try_grow(100).unwrap();
        let held = server.held_by_queries();
        small.try_grow(0).unwrap();
        small.try_grow_ahead(0).unwrap();
        assert!(small.try_grow_optional(0).is_err());
        assert!(large.try_grow(0).is_err());
        memory.cancel();
        assert!(small.try_grow(0).is_err());
        assert!(small.try_grow_ahead(0).is_err());
        assert_eq!(server.held_by_queries(), held);
        drop((large, small, other));
        assert_eq!(server.held_by_queries(), Held::default());
    }

    #[test]
    fn a_query_may_always_hold_its_floor() {
        let server = server(1000, None);
        let queries: Vec<Arc<dyn MemoryPool>> = (0..5).map(|_| query(&server)).collect();
        let consumers: Vec<_> = queries
            .iter()
            .map(|q| MemoryConsumer::new("c").with_can_spill(true).register(q))
            .collect();
        for consumer in &consumers[1..] {
            consumer.try_grow(10).unwrap();
        }
        // A fifth of the pool among five heavy queries is below the floor.
        consumers[0].try_grow(300).unwrap();
        assert!(consumers[0].try_grow(1).is_err());
    }

    #[test]
    fn the_server_pool_still_applies() {
        let server = server(100, None);
        let query = query(&server);
        let a = MemoryConsumer::new("a").register(&query);
        assert!(a.try_grow(150).is_err());
        assert_eq!(query.reserved(), 0);
    }

    #[test]
    fn the_server_cancels_the_heavy_query_that_holds_the_most_once() {
        let server = server(1000, None);
        let pools: Vec<_> = (0..3)
            .map(|_| QueryMemoryPool::new(Arc::clone(&server), QueryMemory::new()))
            .collect();
        let as_pool = |n: usize| Arc::clone(&pools[n]) as Arc<dyn MemoryPool>;
        let (a, b, c) = (
            MemoryConsumer::new("a").register(&as_pool(0)),
            MemoryConsumer::new("b").register(&as_pool(1)),
            MemoryConsumer::new("c").register(&as_pool(2)),
        );
        a.try_grow(320).unwrap();
        b.try_grow(310).unwrap();
        // Light: never chosen.
        c.try_grow(2).unwrap();
        assert_eq!(server.cancel_largest(), Some(320));
        assert_eq!(pools[0].memory().check().unwrap_err().held, 320);
        // One at a time: the cancelled query ends first, or has its grace to.
        assert_eq!(server.cancel_largest(), None);
        let error = a.try_grow(1).unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "{error}"
        );
        let mut pools = pools;
        drop((a, pools.remove(0)));
        assert_eq!(server.cancel_largest(), Some(310));
        assert_eq!(server.query_memory().len(), 2);
    }

    #[test]
    fn within_their_grants_the_query_furthest_beyond_the_floor_is_cancelled() {
        let server = server(1000, None);
        let granted = |id, bytes| -> Arc<dyn MemoryPool> {
            QueryMemoryPool::granted(Arc::clone(&server), QueryMemory::new(), Grant { id, bytes })
        };
        let (first, second) = (granted(1, 600), granted(2, 500));
        let a = MemoryConsumer::new("a").register(&first);
        let b = MemoryConsumer::new("b").register(&second);
        // Each holds within its grant: `a` is 200 beyond the floor of 300, `b` 100.
        a.try_grow(500).unwrap();
        b.try_grow(400).unwrap();
        assert_eq!(server.cancel_largest(), Some(500));
    }

    #[test]
    fn the_server_cancels_the_query_furthest_beyond_its_grant_not_the_largest() {
        let server = server(1000, None);
        let grant = Grant { id: 1, bytes: 600 };
        let granted: Arc<dyn MemoryPool> =
            QueryMemoryPool::granted(Arc::clone(&server), QueryMemory::new(), grant);
        let other = query(&server);
        let a = MemoryConsumer::new("a").register(&granted);
        let b = MemoryConsumer::new("b").register(&other);
        // `a` holds more, within what it was granted; `b` holds 100 beyond the floor.
        a.try_grow(500).unwrap();
        b.try_grow(400).unwrap();
        assert_eq!(server.cancel_largest(), Some(400));
    }

    /// An operator that gives back all it holds when asked.
    #[derive(Debug)]
    struct Giving {
        held: Mutex<Option<MemoryReservation>>,
        proactive: bool,
    }

    impl MemoryReclaimer for Giving {
        fn can_reclaim_ahead(&self) -> bool {
            self.proactive
        }

        fn reclaimable(&self) -> usize {
            self.held
                .lock()
                .unwrap()
                .as_ref()
                .map_or(0, MemoryReservation::size)
        }

        fn reclaim(&self, _bytes: usize) -> usize {
            let mut held = self.held.lock().unwrap();
            let bytes = held.as_ref().map_or(0, MemoryReservation::size);
            if let Some(reservation) = held.as_mut() {
                reservation.free();
            }
            bytes
        }
    }

    /// An operator of `pool` that can give memory back, holding `bytes`.
    fn giving(
        pool: &Arc<dyn MemoryPool>,
        name: &str,
        bytes: usize,
        proactive: bool,
    ) -> Arc<Giving> {
        let giving = Arc::new(Giving {
            held: Mutex::new(None),
            proactive,
        });
        let reservation = MemoryConsumer::new(name)
            .with_reclaimer(Arc::clone(&giving) as Arc<dyn MemoryReclaimer>)
            .register(pool);
        reservation.try_grow(bytes).unwrap();
        *giving.held.lock().unwrap() = Some(reservation);
        giving
    }

    #[test]
    fn probing_reclaimers_releases_the_registry_lock() {
        #[derive(Debug)]
        struct Probe(Weak<QueryMemoryPool>);
        impl MemoryReclaimer for Probe {
            fn can_reclaim_ahead(&self) -> bool {
                false
            }
            fn reclaimable(&self) -> usize {
                assert!(self.0.upgrade().unwrap().reclaimers.try_lock().is_ok());
                1
            }
            fn reclaim(&self, _: usize) -> usize {
                1
            }
        }

        let query = QueryMemoryPool::new(server(1000, None), QueryMemory::new());
        let probe = Arc::new(Probe(Arc::downgrade(&query)));
        let _held = MemoryConsumer::new("probe")
            .with_reclaimer(probe)
            .register(&(Arc::clone(&query) as Arc<dyn MemoryPool>));
        assert_eq!(query.reclaim(1, None, true), 0);
        assert_eq!(query.reclaim(1, None, false), 1);
    }

    #[test]
    fn a_request_that_cannot_spill_takes_memory_back_from_operators_that_can() {
        let server = server(1000, None);
        let (sorting, joining) = (query(&server), query(&server));
        // Beyond its share: what an operator that can give memory back holds is not capped.
        let sort = giving(&sorting, "sort", 900, true);
        let join = MemoryConsumer::new("join").register(&joining);
        join.try_grow(500).unwrap();
        assert_eq!(sort.reclaimable(), 0);
        assert_eq!(server.reclaim_counters(), (1, 900, 1));
    }

    #[test]
    fn a_parked_build_can_borrow_idle_bytes_and_yield_them_on_demand() {
        let server = server(1000, None);
        let (building, asking) = (query(&server), query(&server));
        let other = MemoryConsumer::new("other").register(&asking);
        other.try_grow(200).unwrap();
        // Two heavy queries would each receive 500 bytes. The build can borrow 700.
        let build = giving(&building, "parked build", 700, false);
        assert_eq!(server.reclaim(200, None, None), 0);
        other.try_grow(200).unwrap();
        assert_eq!(build.reclaimable(), 0);
    }

    #[test]
    fn accepted_spills_without_freed_memory_do_not_extend_a_wait() {
        #[derive(Debug)]
        struct Stalled(AtomicUsize);

        impl MemoryReclaimer for Stalled {
            fn reclaimable(&self) -> usize {
                self.0.load(Ordering::Relaxed)
            }

            fn reclaim(&self, _bytes: usize) -> usize {
                self.0
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .map_or(0, |_| 1)
            }
        }

        let server = server(1000, None);
        let pool = query(&server);
        let stalled = Arc::new(Stalled(AtomicUsize::new(10)));
        let held = MemoryConsumer::new("pending spill")
            .with_reclaimer(Arc::clone(&stalled) as Arc<dyn MemoryReclaimer>)
            .register(&pool);
        held.try_grow(900).unwrap();
        let request = MemoryConsumer::new("join").register(&pool);
        assert!(request.try_grow(200).is_err());
        assert!(stalled.reclaimable() > 0);
    }

    #[test]
    fn queries_that_come_and_go_do_not_extend_a_wait() {
        let server = server(1000, None);
        let (large, small) = (query(&server), query(&server));
        let table = MemoryConsumer::new("join").register(&large);
        table.try_grow(900).unwrap();
        let (done, waited) = (AtomicBool::new(false), Instant::now());
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let batch = MemoryConsumer::new("scan").register(&small);
                while !done.load(Ordering::Relaxed) && waited.elapsed() < 10 * NO_PROGRESS {
                    batch.grow(50);
                    std::thread::sleep(4 * RECLAIM_POLL);
                    batch.free();
                    std::thread::sleep(4 * RECLAIM_POLL);
                }
            });
            let grown = table.try_grow(200);
            done.store(true, Ordering::Relaxed);
            assert!(grown.is_err());
        });
        assert!(waited.elapsed() < 5 * NO_PROGRESS);
    }

    #[test]
    fn the_query_furthest_over_its_share_gives_memory_back_first() {
        let server = server(1000, None);
        let (over, within, asking) = (query(&server), query(&server), query(&server));
        let big = giving(&over, "big sort", 700, true);
        let small = giving(&within, "small sort", 200, true);
        let join = MemoryConsumer::new("join").register(&asking);
        join.try_grow(150).unwrap();
        assert_eq!(big.reclaimable(), 0);
        assert_eq!(small.reclaimable(), 200);
    }

    #[test]
    fn queries_may_grow_and_shrink_while_a_reclaim_orders_them() {
        let server = server(1 << 30, None);
        let queries: Vec<_> = (0..200).map(|_| query(&server)).collect();
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for part in queries.chunks(100) {
                let done = &done;
                scope.spawn(move || {
                    let held: Vec<_> = part
                        .iter()
                        .map(|query| MemoryConsumer::new("build").register(query))
                        .collect();
                    for round in 1_usize.. {
                        if done.load(Ordering::Relaxed) {
                            break;
                        }
                        for (i, held) in held.iter().enumerate() {
                            held.resize((i * 7919 + round * 104_729) % 4096);
                        }
                    }
                });
            }
            let reclaims = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                for _ in 0..2000 {
                    assert_eq!(server.reclaim(1, None, None), 0);
                }
            }));
            done.store(true, Ordering::Relaxed);
            assert!(reclaims.is_ok());
        });
    }

    #[test]
    fn a_request_that_can_spill_from_a_query_over_its_share_spills_itself() {
        let server = server(1000, None);
        let (other, asking) = (query(&server), query(&server));
        let held = giving(&other, "sort", 400, true);
        // It holds something to spill.
        let spilling = MemoryConsumer::new("aggregate")
            .with_can_spill(true)
            .register(&asking);
        spilling.try_grow(5).unwrap();
        let own = giving(&asking, "own sort", 590, true);
        assert!(spilling.try_grow(100).is_err());
        // The caller will spill, so neither parked sort should lose its batches.
        assert_eq!(own.reclaimable(), 590);
        assert_eq!(held.reclaimable(), 400);
        assert_eq!(server.reclaim_counters(), (0, 0, 0));
    }

    #[test]
    fn a_reclaim_leaves_an_operator_its_floor() {
        // A pool whose operators may always hold 100 bytes.
        let server = server(FLOOR_DIVISOR * 100, None);
        let pool = query(&server);
        // A build side of a few rows waits for input, within its floor.
        let build = giving(&pool, "parked build", 80, true);
        let aggregate = MemoryConsumer::new("aggregate")
            .with_can_spill(true)
            .register(&pool);
        aggregate.try_grow(FLOOR_DIVISOR * 100 - 100).unwrap();
        // Refused, the aggregate spills; the build keeps its rows.
        assert!(aggregate.try_grow(50).is_err());
        assert_eq!(server.reclaim(50, None, None), 0);
        assert_eq!(build.reclaimable(), 80);
        assert_eq!(server.reclaim_counters(), (0, 0, 0));
    }

    #[test]
    fn others_spill_for_a_request_that_can_spill_only_if_they_can_give_all_of_it() {
        let server = server(1000, None);
        let pool = query(&server);
        let build = giving(&pool, "parked build", 100, false);
        let aggregate = MemoryConsumer::new("aggregate")
            .with_can_spill(true)
            .register(&pool);
        aggregate.try_grow(850).unwrap();
        // The build's 100 bytes are not the 200 asked for: the aggregate spills, and only it.
        assert!(aggregate.try_grow(200).is_err());
        assert_eq!(build.reclaimable(), 100);
        assert_eq!(server.reclaim_counters(), (0, 0, 0));
        // They are the 100 asked for.
        aggregate.try_grow(100).unwrap();
        assert_eq!(build.reclaimable(), 0);
        assert_eq!(server.reclaim_counters(), (1, 100, 1));
    }
}
