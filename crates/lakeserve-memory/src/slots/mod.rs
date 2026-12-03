//! CPU slots: how many of the cores each query's work may run on at once, decided at every poll of
//! a task a query spawned, so that a short query beside long ones keeps its latency without the
//! long ones losing the cores it leaves idle.
//!
//! The node has a slot per core. A query's weight falls smoothly with the time its work has run
//! (see [`Decay`]): a query that has done little outranks one that has done much, as in
//! least-attained-service scheduling, and no threshold makes a query's share drop at once. While
//! the queries that want slots want no more than the node has, or are about as heavy as each
//! other, nothing is limited. Otherwise every query that wants slots keeps at least
//! [`SlotOptions::fair_floor`] of an equal share of them, so that no query runs on less than
//! that; the queries whose weight is within [`SlotOptions::older_ratio`] of the greatest, those
//! that have done the least, take what they can use of the rest, and the older queries divide
//! what they leave by weighted max-min over what each can use. A query stays older
//! until well within that ratio of the greatest weight again, so that its allowance does not flap.
//! A task of a query at its allowance does not run its poll but waits (see `gate`), and its thread
//! runs other tasks meanwhile.
//!
//! A query's demand is its polls running now, its tasks waiting for a slot and its tasks that were
//! woken and have not been polled since (`Readiness`), held at its peak for
//! [`SlotOptions::demand_hold`]. The division is computed every [`SlotOptions::tick`] by the poll
//! that ends once it is due, when a query starts or ends while queries are limited, and by a
//! backstop thread every `BACKSTOP` while the node knows any query.
//!
//! Only tasks a query spawns are gated ([`Tracked::gated`](crate::Tracked::gated)), and a thread
//! inside a gated poll runs nested work within that poll. Every poll of a query's work outside
//! another counts toward the time its work ran; ungated work also takes the slots it uses from
//! those divided. Work that blocks to wait for other work, as for memory, gives its slot back for
//! the wait, and the wait does not count as run time ([`without_slot`]). The time is the node's:
//! each node of a cluster ranks the queries whose tasks it runs by the work they did there.
//!
//! The slots apply once the server installs them ([`install`]); tests and clients poll freely.

mod gate;
mod share;

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError};
use std::task::Waker;
use std::time::{Duration, Instant};

pub(crate) use gate::Ticket;
use gate::{Gate, UNLIMITED};
pub use share::Decay;
use share::{Claim, beside_the_least_done};

/// How the slots apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotMode {
    /// No accounting and no limits.
    Off,
    /// The division is computed and reported, and nothing waits for it.
    Observe,
    /// Polls beyond their query's allowance wait for a slot.
    Enforce,
}

/// The memory pressure at which the slots stop limiting queries, so that tasks waiting for a slot,
/// which hold what they had in flight, run and let it go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryYield {
    /// Whatever the memory.
    Never,
    /// Once the process is above its hard limit.
    HardLimit,
    /// Once the process is past its budget, where operators that can spill are refused.
    Budget,
}

/// How the slots are shared.
#[derive(Debug, Clone, Copy)]
pub struct SlotOptions {
    pub mode: SlotMode,
    /// The cores the slots stand for.
    pub slots: usize,
    /// How a query's weight falls as its work runs.
    pub decay: Decay,
    /// How often the division is computed again while slots are divided.
    pub tick: Duration,
    /// How long a query's demand is held at its peak.
    pub demand_hold: Duration,
    /// The share of an equal division of the slots that every query that wants slots keeps,
    /// whatever the others did.
    pub fair_floor: f64,
    /// How many times a query's weight the greatest is once the query counts as older.
    pub older_ratio: f64,
    /// The memory pressure at which nothing is limited.
    pub memory_yield: MemoryYield,
}

static SLOTS: OnceLock<CpuSlots> = OnceLock::new();

/// Installs the server's slots, and the thread that keeps a divided node from waiting on a
/// division nobody computes. Later calls have no effect.
pub fn install(options: SlotOptions) {
    if options.mode == SlotMode::Off || SLOTS.set(CpuSlots::new(options)).is_err() {
        return;
    }
    log::info!("CPU slots: {options:?}");
    let spawned = std::thread::Builder::new()
        .name("cpu-slots".into())
        .spawn(|| {
            let Some(slots) = SLOTS.get() else {
                return;
            };
            loop {
                std::thread::sleep(BACKSTOP);
                if slots.stats.queries_known.load(Ordering::Relaxed) > 0 {
                    slots.divide(slots.now());
                }
            }
        });
    if let Err(e) = spawned {
        log::warn!("CPU slots are not divided again without a poll: {e}");
    }
}

pub(crate) fn installed() -> Option<&'static CpuSlots> {
    SLOTS.get()
}

/// Tells the slots how the process's memory stands against its budget and its hard limit: at the
/// pressure [`SlotOptions::memory_yield`] names, nothing is limited, at once.
pub fn set_memory_pressure(past_budget: bool, past_hard_limit: bool) {
    let Some(slots) = installed() else {
        return;
    };
    let pressure = match slots.options.memory_yield {
        MemoryYield::Never => false,
        MemoryYield::HardLimit => past_hard_limit,
        MemoryYield::Budget => past_budget || past_hard_limit,
    };
    if slots.memory_pressure.swap(pressure, Ordering::AcqRel) != pressure && pressure {
        slots.stats.memory_yields.fetch_add(1, Ordering::Relaxed);
        if slots.contended.load(Ordering::Acquire) {
            slots.tick(slots.now(), Duration::ZERO);
        }
    }
}

/// What the slots of the node did, since they were installed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SlotStats {
    /// Divisions of the slots, and those that limited a query.
    pub divisions: u64,
    pub contended_divisions: u64,
    /// Times a task waited for a slot, and the time tasks waited, in nanoseconds.
    pub parks: u64,
    pub waited_ns: u64,
    /// Queries the slots know, and tasks waiting for a slot at the last division.
    pub queries: usize,
    pub waiting: usize,
    /// Whether the last division limited a query.
    pub contended: bool,
    /// Gated polls that held their slot longer than [`LONG_POLL`], and the longest, in
    /// nanoseconds, leaving out the time they lent it ([`without_slot`]): a poll holds its slot
    /// until it returns, however the division changes meanwhile.
    pub long_polls: u64,
    pub longest_poll_ns: u64,
    /// Times memory pressure lifted every limit.
    pub memory_yields: u64,
}

/// A gated poll this long or longer counts as long.
pub const LONG_POLL: Duration = Duration::from_millis(10);

/// What the node's slots did, if it has any.
pub fn stats() -> Option<SlotStats> {
    let slots = installed()?;
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    Some(SlotStats {
        divisions: load(&slots.stats.divisions),
        contended_divisions: load(&slots.stats.contended_divisions),
        parks: load(&slots.stats.parks),
        waited_ns: load(&slots.stats.waited_ns),
        queries: load(&slots.stats.queries) as usize,
        waiting: load(&slots.stats.waiting) as usize,
        contended: slots.contended.load(Ordering::Relaxed),
        long_polls: load(&slots.stats.long_polls),
        longest_poll_ns: load(&slots.stats.longest_poll_ns),
        memory_yields: load(&slots.stats.memory_yields),
    })
}

#[derive(Debug, Default)]
struct Counters {
    divisions: AtomicU64,
    contended_divisions: AtomicU64,
    parks: AtomicU64,
    waited_ns: AtomicU64,
    queries: AtomicU64,
    waiting: AtomicU64,
    /// Queries registered now.
    queries_known: AtomicU64,
    long_polls: AtomicU64,
    longest_poll_ns: AtomicU64,
    memory_yields: AtomicU64,
}

/// How often the backstop thread divides the slots while they are divided.
const BACKSTOP: Duration = Duration::from_millis(10);
/// The time over which the slots that ungated work runs on are averaged.
const UNGATED_AVERAGE: Duration = Duration::from_millis(10);
/// The least time between two divisions that a task waiting for a slot asks for.
const PARK_TICK: Duration = Duration::from_micros(100);
/// How long a query asked to spill ranks as a new one: past the time a refused request waits
/// for reclaimed memory before the server cancels a query.
pub const URGENT: Duration = Duration::from_secs(2);
/// The run time a task gathers before adding it to its query's, so that short polls do not all
/// write the query's counter.
pub(crate) const FLUSH_RAN: Duration = Duration::from_millis(1);

/// The poll of a query's work that this thread runs, if any.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Frame {
    /// Whether the thread runs a poll of a query's work: work nested in it is that poll's.
    inside: bool,
    /// The query whose slot the poll holds, for a gated poll.
    holding: *const QuerySlots,
    /// The time, in nanoseconds, the poll waited in [`without_slot`].
    lent: u64,
}

impl Frame {
    const NONE: Self = Self {
        inside: false,
        holding: std::ptr::null(),
        lent: 0,
    };
}

thread_local! {
    static FRAME: Cell<Frame> = const { Cell::new(Frame::NONE) };
}

/// Whether this thread runs a poll of a query's work, within which nested work is that poll's.
pub(crate) fn inside() -> bool {
    FRAME.with(|frame| frame.get().inside)
}

/// Starts a poll of a query's work on this thread, gated if `holding` is the query whose slot it
/// holds; returns the frame to [`end_frame`] it with.
pub(crate) fn begin_frame(holding: *const QuerySlots) -> Frame {
    FRAME.with(|frame| {
        frame.replace(Frame {
            inside: true,
            holding,
            lent: 0,
        })
    })
}

/// Ends the poll [`begin_frame`] started, restoring `previous`; returns the time the poll lent.
pub(crate) fn end_frame(previous: Frame) -> Duration {
    Duration::from_nanos(FRAME.with(|frame| frame.replace(previous)).lent)
}

/// Runs `f`, which blocks this thread to wait for other work, such as a memory reservation that
/// others' spills make room for, without the slot that the poll running it holds: the work it waits
/// for may need it. The wait does not count as the time the query's work ran, in a gated poll or
/// an ungated one.
pub fn without_slot<R>(f: impl FnOnce() -> R) -> R {
    let frame = FRAME.with(|frame| frame.replace(Frame::NONE));
    if !frame.inside {
        return f();
    }
    if !frame.holding.is_null() {
        // SAFETY: a non-null `holding` points to the query of the poll on this thread's stack,
        // whose `Tracked` keeps it alive until the poll ends.
        unsafe { &*frame.holding }.gate.leave();
    }
    let _restore = Restore {
        frame,
        start: Instant::now(),
    };
    f()
}

/// Takes the slot back after [`without_slot`], unwinding included, and restores the poll's frame.
/// The poll ends soon after and gives the slot up, so it is taken even beyond the query's allowance
/// rather than waited for.
struct Restore {
    frame: Frame,
    start: Instant,
}

impl Drop for Restore {
    fn drop(&mut self) {
        if !self.frame.holding.is_null() {
            // SAFETY: as in `without_slot`.
            unsafe { &*self.frame.holding }.gate.force_enter();
        }
        let lent = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        FRAME.with(|frame| {
            frame.set(Frame {
                lent: self.frame.lent.saturating_add(lent),
                ..self.frame
            });
        });
    }
}

/// What the slots know of one query: its gate, and what its work ran and waited.
#[derive(Debug, Default)]
#[repr(align(128))]
pub struct QuerySlots {
    gate: Gate,
    /// The counters below change with every poll and wake: kept apart from the gate's word,
    /// which every poll of the query's tasks reads and writes too.
    _apart: Apart,
    /// Gated tasks of the query that were woken and have not been polled since: work it has ready
    /// beyond what runs and what waits for a slot. A wake and the poll after it count from
    /// different threads, so the count may dip below zero for a moment; it is read as at least 0.
    runnable: AtomicIsize,
    _apart_runnable: Apart,
    /// The time the query's work ran, in nanoseconds, on this node.
    ran: AtomicU64,
    /// The time the query's tasks waited for a slot, in nanoseconds.
    waited: AtomicU64,
    /// The times a task of the query waited for a slot.
    parks: AtomicU64,
    /// Until when, in nanoseconds since the slots were installed, the query ranks as a new one:
    /// while others wait for memory that its spills free.
    urgent_until: AtomicU64,
    registered: AtomicBool,
}

impl QuerySlots {
    /// The time the query's work ran on this node.
    pub fn ran(&self) -> Duration {
        Duration::from_nanos(self.ran.load(Ordering::Relaxed))
    }

    /// The time the query's tasks waited for a slot, and how many times they did.
    pub fn waited(&self) -> (Duration, u64) {
        (
            Duration::from_nanos(self.waited.load(Ordering::Relaxed)),
            self.parks.load(Ordering::Relaxed),
        )
    }

    /// Has the query's work rank as a new query's for [`URGENT`], from now: other work waits for
    /// memory that the spills it was asked for free, and a query that did much would otherwise
    /// spill on the few slots it keeps. A division follows at once if queries are limited.
    pub fn spill_requested(&self) {
        let Some(slots) = installed() else {
            return;
        };
        let now = slots.now();
        let until = now.saturating_add(u64::try_from(URGENT.as_nanos()).unwrap_or(u64::MAX));
        self.urgent_until.fetch_max(until, Ordering::Relaxed);
        if slots.contended.load(Ordering::Acquire) {
            slots.tick(now, Duration::ZERO);
        }
    }

    #[cfg(test)]
    pub(crate) fn add_ran(&self, ran: Duration) {
        let ran = u64::try_from(ran.as_nanos()).unwrap_or(u64::MAX);
        self.ran.fetch_add(ran, Ordering::Relaxed);
    }

    fn runnable(&self) -> usize {
        usize::try_from(self.runnable.load(Ordering::Relaxed)).unwrap_or(0)
    }
}

/// The waker a gated task polls its work with, which counts the task as ready to run from a wake
/// until its next poll: with the polls running and the tasks waiting for a slot, how many slots
/// the query could use now. A task is counted once: not while it runs a poll or waits at the gate,
/// which count it already, and never after it is dropped, whatever wakes it then.
#[derive(Debug)]
pub(crate) struct Readiness {
    query: Arc<QuerySlots>,
    state: AtomicU8,
    waker: futures::task::AtomicWaker,
}

/// Woken since its last poll began.
const WOKEN: u8 = 1;
/// Counted among the query's tasks ready to run.
const COUNTED: u8 = 2;
/// Running a poll, or waiting at the gate: counted there.
const BUSY: u8 = 4;
/// Dropped: no longer counted, whatever wakes it.
const CLOSED: u8 = 8;

impl Readiness {
    pub(crate) fn new(query: Arc<QuerySlots>) -> Arc<Self> {
        Arc::new(Self {
            query,
            state: AtomicU8::new(0),
            waker: futures::task::AtomicWaker::new(),
        })
    }

    /// Changes the state by `f`, and the query's count of tasks ready to run as the state's
    /// `COUNTED` changes.
    fn update(&self, f: impl Fn(u8) -> u8) {
        let mut state = self.state.load(Ordering::Acquire);
        loop {
            let next = f(state);
            if next == state {
                return;
            }
            match self
                .state
                .compare_exchange_weak(state, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    match (state & COUNTED != 0, next & COUNTED != 0) {
                        (false, true) => {
                            self.query.runnable.fetch_add(1, Ordering::Relaxed);
                        }
                        (true, false) => {
                            self.query.runnable.fetch_sub(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                    return;
                }
                Err(now) => state = now,
            }
        }
    }

    /// Starts a poll of the task, which `waker` wakes from now on.
    pub(crate) fn begin(&self, waker: &Waker) {
        self.waker.register(waker);
        self.update(|state| (state & !(WOKEN | COUNTED)) | BUSY);
    }

    /// Ends a poll of the task: one woken while it ran is ready to run again.
    pub(crate) fn end(&self) {
        self.update(|state| {
            let state = state & !BUSY;
            if state & (WOKEN | CLOSED) == WOKEN {
                state | COUNTED
            } else {
                state
            }
        });
    }

    /// Stops counting a task that is dropped.
    pub(crate) fn close(&self) {
        self.update(|state| (state & !COUNTED) | CLOSED);
    }
}

impl std::task::Wake for Readiness {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.update(|state| {
            if state & CLOSED != 0 {
                state
            } else if state & BUSY != 0 {
                state | WOKEN
            } else {
                state | WOKEN | COUNTED
            }
        });
        self.waker.wake();
    }
}

/// Room that keeps the fields after it on another cache line than those before it.
#[derive(Debug)]
#[expect(dead_code, reason = "the bytes are only room")]
struct Apart([u8; 128]);

impl Default for Apart {
    fn default() -> Self {
        Self([0; 128])
    }
}

/// A query the slots divide, and its demand held at its peak.
#[derive(Debug)]
struct Entry {
    query: Arc<QuerySlots>,
    peak: usize,
    peak_at: u64,
    /// Whether the last division counted the query among those that did much more than others.
    older: bool,
    /// The allowance the query's gate has.
    allowed: usize,
}

/// The server's slots and the queries that use them.
#[derive(Debug)]
pub(crate) struct CpuSlots {
    options: SlotOptions,
    queries: Mutex<Vec<Entry>>,
    /// When the slots were installed: the origin of their times.
    epoch: Instant,
    /// When the slots were last divided, since `epoch`, in nanoseconds.
    divided_at: AtomicU64,
    /// Whether the last division limited a query.
    contended: AtomicBool,
    /// Whether memory pressure lifts every limit now.
    memory_pressure: AtomicBool,
    mode: AtomicU8,
    /// The time ungated polls of queries' work ran, in nanoseconds, and its rate in slots, kept
    /// by the division: the slots that ungated work takes from those divided. Apart from the
    /// fields every poll reads.
    _apart: Apart,
    ungated: AtomicU64,
    ungated_rate: Mutex<UngatedRate>,
    _apart_stats: Apart,
    stats: Counters,
}

/// The rate at which ungated work of queries runs, in slots, as a moving average.
#[derive(Debug, Default)]
struct UngatedRate {
    at: u64,
    total: u64,
    slots: f64,
}

impl CpuSlots {
    fn new(options: SlotOptions) -> Self {
        Self {
            options: SlotOptions {
                slots: options.slots.max(1),
                ..options
            },
            queries: Mutex::new(Vec::new()),
            epoch: Instant::now(),
            divided_at: AtomicU64::new(0),
            contended: AtomicBool::new(false),
            memory_pressure: AtomicBool::new(false),
            mode: AtomicU8::new(options.mode as u8),
            _apart: Apart::default(),
            ungated: AtomicU64::new(0),
            ungated_rate: Mutex::new(UngatedRate::default()),
            _apart_stats: Apart::default(),
            stats: Counters::default(),
        }
    }

    fn mode(&self) -> SlotMode {
        match self.mode.load(Ordering::Relaxed) {
            0 => SlotMode::Off,
            1 => SlotMode::Observe,
            _ => SlotMode::Enforce,
        }
    }

    fn now(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Starts a gated poll of `query`'s work if its allowance has room, or lists the task to be
    /// woken with `waker`, and returns false.
    pub(crate) fn enter(
        &'static self,
        query: &Arc<QuerySlots>,
        ticket: &mut Ticket,
        waker: &Waker,
    ) -> bool {
        if !query.registered.load(Ordering::Acquire)
            && !query.registered.swap(true, Ordering::AcqRel)
        {
            self.register(query);
        }
        let entered = match self.mode() {
            SlotMode::Off => return true,
            SlotMode::Observe => {
                query.gate.force_enter();
                true
            }
            SlotMode::Enforce => query.gate.enter(ticket, waker),
        };
        if !entered {
            // A task that waits may be waiting on a division due sooner than the next tick.
            self.tick(self.now(), PARK_TICK);
        }
        entered
    }

    /// Ends a gated poll of `query`'s work that held its slot for `held`, ending at `end`, and
    /// adds that to the task's run time not yet counted, `pending`. Whichever poll ends once a
    /// division is due divides the slots.
    pub(crate) fn end(
        &'static self,
        query: &QuerySlots,
        held: Duration,
        end: Instant,
        pending: &mut Duration,
    ) {
        if self.mode() != SlotMode::Off {
            query.gate.leave();
        }
        if held >= LONG_POLL {
            let nanos = u64::try_from(held.as_nanos()).unwrap_or(u64::MAX);
            self.stats.long_polls.fetch_add(1, Ordering::Relaxed);
            self.stats
                .longest_poll_ns
                .fetch_max(nanos, Ordering::Relaxed);
        }
        *pending += held;
        if *pending >= FLUSH_RAN {
            self.ran(query, std::mem::take(pending), true);
        }
        let now =
            u64::try_from(end.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX);
        self.tick(now, self.options.tick);
    }

    /// Counts `ran` of `query`'s work, run by a gated poll or not: ungated work also takes the
    /// slots it runs on from those divided.
    pub(crate) fn ran(&self, query: &QuerySlots, ran: Duration, gated: bool) {
        let nanos = u64::try_from(ran.as_nanos()).unwrap_or(u64::MAX);
        query.ran.fetch_add(nanos, Ordering::Relaxed);
        if !gated {
            self.ungated.fetch_add(nanos, Ordering::Relaxed);
        }
    }

    /// Forgets a task that stops waiting for a slot of `query` without entering.
    pub(crate) fn abandon(&self, query: &QuerySlots, ticket: &mut Ticket) {
        query.gate.abandon(ticket);
    }

    /// Records that a task of `query` began to wait for a slot.
    pub(crate) fn parked(&self, query: &QuerySlots) {
        query.parks.fetch_add(1, Ordering::Relaxed);
        self.stats.parks.fetch_add(1, Ordering::Relaxed);
    }

    /// Records the time a task of `query` waited for a slot.
    pub(crate) fn waited(&self, query: &QuerySlots, waited: Duration) {
        let waited = u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX);
        query.waited.fetch_add(waited, Ordering::Relaxed);
        self.stats.waited_ns.fetch_add(waited, Ordering::Relaxed);
    }

    /// Divides the slots if they were last divided at least `interval` ago; one thread does.
    fn tick(&self, now: u64, interval: Duration) {
        let last = self.divided_at.load(Ordering::Relaxed);
        let interval = u64::try_from(interval.as_nanos()).unwrap_or(u64::MAX);
        if now.saturating_sub(last) < interval {
            return;
        }
        if self
            .divided_at
            .compare_exchange(last, now, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
            && !self.divide(now)
        {
            // Another thread holds the queries: the division stays due.
            let _ =
                self.divided_at
                    .compare_exchange(now, last, Ordering::AcqRel, Ordering::Relaxed);
        }
    }

    fn register(&self, query: &Arc<QuerySlots>) {
        let mut queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        queries.push(Entry {
            query: Arc::clone(query),
            peak: 0,
            peak_at: 0,
            older: false,
            allowed: UNLIMITED,
        });
        self.known(queries.len());
        drop(queries);
        // While the node is divided a new query takes its share at once.
        if self.contended.load(Ordering::Acquire) {
            self.divide(self.now());
        }
    }

    /// Forgets a query that ended, and gives its slots to the others.
    pub(crate) fn unregister(&self, query: &QuerySlots) {
        let mut queries = self.queries.lock().unwrap_or_else(|e| e.into_inner());
        queries.retain(|entry| !std::ptr::eq(Arc::as_ptr(&entry.query), query));
        self.known(queries.len());
        if queries.is_empty() {
            self.stats.waiting.store(0, Ordering::Relaxed);
        }
        drop(queries);
        if self.contended.load(Ordering::Acquire) {
            self.divide(self.now());
        }
    }

    fn known(&self, queries: usize) {
        self.stats
            .queries_known
            .store(queries as u64, Ordering::Relaxed);
        self.stats.queries.store(queries as u64, Ordering::Relaxed);
    }

    /// The slots that the gated work of queries may divide: the node's, less what ungated work of
    /// queries runs on, and at least half.
    fn capacity(&self, now: u64) -> usize {
        let slots = self.options.slots as f64;
        let mut rate = self.ungated_rate.lock().unwrap_or_else(|e| e.into_inner());
        let ungated = self.ungated.load(Ordering::Relaxed);
        if now > rate.at {
            let elapsed = (now - rate.at) as f64;
            let busy = (ungated.saturating_sub(rate.total) as f64 / elapsed).min(slots);
            // A moving average over the last ten milliseconds or so, however irregular the
            // divisions that update it.
            let weight = 1.0 - (-elapsed / UNGATED_AVERAGE.as_nanos() as f64).exp();
            rate.slots += (busy - rate.slots) * weight;
            rate.at = now;
            rate.total = ungated;
        }
        (slots - rate.slots.round()).clamp(slots / 2.0, slots) as usize
    }

    /// Divides the slots between the queries that want them, or lifts every limit while they want
    /// no more than the node has, unless another thread holds the queries; returns whether it did.
    fn divide(&self, now: u64) -> bool {
        let mut queries = match self.queries.try_lock() {
            Ok(queries) => queries,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) => return false,
        };
        let hold = u64::try_from(self.options.demand_hold.as_nanos()).unwrap_or(u64::MAX);
        let mut wanted = 0usize;
        let mut all_waiting = 0usize;
        let mut claims = Vec::with_capacity(queries.len());
        for entry in queries.iter_mut() {
            let (running, waiting) = entry.query.gate.demand();
            all_waiting += waiting;
            let demand = running + waiting + entry.query.runnable();
            if demand >= entry.peak || now.saturating_sub(entry.peak_at) > hold {
                entry.peak = demand;
                entry.peak_at = now;
            }
            let demand = demand.max(entry.peak);
            wanted += demand;
            let urgent = entry.query.urgent_until.load(Ordering::Relaxed) > now;
            claims.push(Claim {
                demand,
                weight: if urgent {
                    1.0
                } else {
                    self.options
                        .decay
                        .weight(entry.query.ran.load(Ordering::Relaxed), self.options.slots)
                },
            });
        }
        let capacity = self.capacity(now);
        let enforce = self.mode() == SlotMode::Enforce;
        self.stats.divisions.fetch_add(1, Ordering::Relaxed);
        self.stats
            .queries
            .store(queries.len() as u64, Ordering::Relaxed);
        self.stats
            .waiting
            .store(all_waiting as u64, Ordering::Relaxed);
        let mut allowances = Vec::with_capacity(claims.len());
        let mut older: Vec<bool> = queries.iter().map(|entry| entry.older).collect();
        if wanted > capacity && !self.memory_pressure.load(Ordering::Acquire) {
            beside_the_least_done(
                &claims,
                capacity,
                self.options.fair_floor,
                self.options.older_ratio,
                &mut older,
                &mut allowances,
            );
        }
        for (entry, older) in queries.iter_mut().zip(older) {
            entry.older = older;
        }
        // Nothing to divide while queries want no more than the node has, or while none that wants
        // slots has done much more than another.
        let limited = claims
            .iter()
            .zip(&allowances)
            .any(|(claim, allowance)| claim.demand > 0 && allowance.is_some());
        if !limited {
            if self.contended.swap(false, Ordering::AcqRel) && enforce {
                for entry in queries.iter_mut() {
                    entry.allowed = UNLIMITED;
                    entry.query.gate.set_allowed(UNLIMITED);
                }
            }
            return true;
        }
        self.contended.store(true, Ordering::Release);
        self.stats
            .contended_divisions
            .fetch_add(1, Ordering::Relaxed);
        if enforce {
            for (entry, allowance) in queries.iter_mut().zip(allowances) {
                let allowance = allowance.unwrap_or(UNLIMITED);
                if allowance != entry.allowed {
                    entry.allowed = allowance;
                    entry.query.gate.set_allowed(allowance);
                }
            }
        }
        true
    }
}

/// Unregisters a query from the slots once it ends.
pub(crate) fn query_ended(query: &QuerySlots) {
    if query.registered.load(Ordering::Acquire)
        && let Some(slots) = installed()
    {
        slots.unregister(query);
        let (waited, parks) = query.waited();
        log::debug!(
            "a query's work ran {:?} on this node, and its tasks waited {waited:?} for CPU slots \
             {parks} times",
            query.ran()
        );
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
