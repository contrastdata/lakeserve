//! Admission control: a bound on the queries the server runs at once, and a queue for those that
//! find every place taken, which absorbs a burst and sheds sustained overload.
//!
//! The bounds follow the cores that run the queries, which change as workers join and leave a
//! cluster. A query that finds a place free and nobody waiting runs at once. Otherwise it waits in
//! the queue, and a place that frees up goes straight to a waiter, so that newcomers never pass
//! those who wait. How long a query may wait follows how long queries hold their places:
//!
//! - **Bursts wait.** A waiter may wait up to a budget of [`WAIT_FACTOR`] times the time queries
//!   hold a place (at least `min_wait`, at most `max_wait`), or until its client's deadline. A
//!   query that would wait longer than that by the queue ahead of it is refused at once. A burst of
//!   slow queries therefore waits its turn, while a queue of short ones stays short.
//! - **Sustained overload is shed.** As in CoDel and Facebook's adaptive LIFO, the queue is
//!   overloaded once every query granted a place over an interval waited longer than a target,
//!   both scaled to the time queries hold their places. While overloaded, places go to the newest
//!   waiters, whose clients still wait for them, and waiters older than twice the target are
//!   refused: what is admitted keeps a short wait, and clients retry the rest. The queue stops
//!   being overloaded once its oldest waiter waited no longer than the target, or nobody waits.
//!
//! The time queries hold their places is a time-decayed mean of what they held; while queries wait,
//! so that every place is taken, it is at least what the rate at which places free up implies by
//! Little's law (the places over that rate), or the places times the time since one last freed
//! up, once that is far longer than the rate implies. A burst of slow queries is therefore judged
//! by how slowly it frees the places, at once, not by the short queries that came before it.
//!
//! A refusal is retryable; it names how long the client should wait before it retries, about the
//! time for the queue to drain, with jitter, so that refused clients do not all come back at once.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use datafusion::common::{DataFusionError, Result};
use lakeserve_common::config::deserialize_non_zero;
use lakeserve_common_datafusion::error::UnavailableError;
use serde::Deserialize;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// How many times the time queries hold their places a query may wait, by default.
pub const WAIT_FACTOR: u32 = 10;
/// How long the time a query holds its place counts in the mean of them: its weight halves every
/// `SERVICE_HALF_LIFE`.
const SERVICE_HALF_LIFE: Duration = Duration::from_secs(7);
/// The overload target: the wait above which queries count as waiting too long, the time queries
/// hold their places but at least this.
const TARGET_MIN: Duration = Duration::from_millis(5);
/// The interval over which every query granted a place must wait longer than the target for the
/// queue to be overloaded: this many times the time queries hold their places, within bounds.
/// Queries of seconds and more therefore wait within their budget rather than being shed.
const INTERVAL_FACTOR: u32 = 20;
const INTERVAL_MIN: Duration = Duration::from_millis(100);
const INTERVAL_MAX: Duration = Duration::from_secs(600);
/// How long the places that freed up count in the rate at which they do: their weight halves every
/// `RELEASE_HALF_LIFE`.
const RELEASE_HALF_LIFE: Duration = Duration::from_secs(1);
/// How many times longer than the mean gap between places freeing up the gap open now must be to
/// count.
const OPEN_GAP_FACTOR: f64 = 4.0;
/// The places freed up recently, as `released` counts them, at and above which their rate is
/// measured from that count; with fewer, as when queries hold their places for seconds, it is
/// measured over all the time queries have waited.
const RECENT_RELEASES: f64 = 4.0;
/// The bounds of the delay a refused client is asked to wait before it retries.
const RETRY_MIN: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(30);

/// The `admission` section of the server's configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AdmissionConfig {
    /// The queries that run at once; `0` for twice the cores that run queries, which are the
    /// workers' on a coordinator with workers.
    #[serde(deserialize_with = "deserialize_non_zero")]
    pub max_running: Option<usize>,
    /// The queries that may wait for a place, beyond which they are refused at once with a
    /// retryable error; `0` for [`DEFAULT_MAX_QUEUED`].
    #[serde(deserialize_with = "deserialize_non_zero")]
    pub max_queued: Option<usize>,
    /// A fixed time a query waits for a place before it is refused, in milliseconds, instead of a
    /// wait that follows how long queries hold their places, and without shedding: unset by
    /// default.
    pub queue_timeout_ms: Option<u64>,
    /// The least a query may wait for a place, in milliseconds, however short queries are.
    pub min_wait_ms: u64,
    /// The most a query may wait for a place, in milliseconds, however long queries are.
    pub max_wait_ms: u64,
    /// Queries whose scans read more bytes than this run in the background, at a lower OS
    /// priority than other queries.
    pub background_scan_bytes: u64,
    /// Concurrent background queries. Zero adds no limit beyond overall admission.
    pub background_max_running: u16,
    /// Background queries that may wait for an execution slot or an exclusive memory retry.
    pub background_max_queued: usize,
    /// Whether queries start once the memory has room for what their plans need (`on`), or at
    /// once (`off`).
    pub memory: MemoryAdmissionMode,
    /// Sharing of a blocking aggregate among overlapping local queries.
    pub inflight: crate::inflight::InflightConfig,
    /// How queries share the node's cores: each poll of a query's spawned work holds one of a slot
    /// per core, divided between queries by their demand and by a weight that falls as their work
    /// runs, so that short queries beside long ones keep their latency. See
    /// `lakeserve_memory::slots`.
    pub cpu_slots: CpuSlotsConfig,
}

/// The queries that may wait for a place by default: a bound on what waiting requests hold, not
/// on how long they wait.
pub const DEFAULT_MAX_QUEUED: usize = 1000;

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            max_running: None,
            max_queued: None,
            queue_timeout_ms: None,
            min_wait_ms: 1000,
            max_wait_ms: 300_000,
            background_scan_bytes: 1 << 30,
            background_max_running: 0,
            background_max_queued: 4,
            memory: MemoryAdmissionMode::On,
            inflight: crate::inflight::InflightConfig::default(),
            cpu_slots: CpuSlotsConfig::default(),
        }
    }
}

/// Whether queries wait for memory before they start: `admission.memory`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryAdmissionMode {
    On,
    Off,
}

/// The `admission.cpu_slots` section: how queries share the node's cores.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CpuSlotsConfig {
    /// `enforce` (polls beyond their query's allowance wait), `observe` (the division is computed
    /// and nothing waits) or `off`.
    pub mode: CpuSlotsMode,
    /// The slots: `0` for one per core of the node.
    pub slots: usize,
    /// The time, in milliseconds per slot, after which a query's weight is half a new query's.
    pub weight_half_ms: u64,
    /// How steeply a query's weight falls past that time.
    pub weight_exponent: f64,
    /// The least weight of a query, relative to a new one's.
    pub weight_floor: f64,
    /// How often, in microseconds, the slots are divided again while queries want more than the
    /// node has.
    pub tick_us: u64,
    /// How long, in milliseconds, a query's demand for slots is held at its peak.
    pub demand_hold_ms: u64,
    /// The share of an equal division of the slots that every query that wants slots keeps,
    /// whatever the others did: a bound on how far a query that has done much gives way.
    pub fair_floor: f64,
    /// How many times a query's weight the greatest weight of a query that wants slots is once the
    /// query counts as older, giving way to those that did less.
    pub older_ratio: f64,
    /// The memory pressure at which nothing is limited, so that tasks that wait for a slot let
    /// go of what they hold: `budget` (the process is past its budget), `hard_limit` or `never`.
    pub memory_yield: CpuSlotsMemoryYield,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CpuSlotsMemoryYield {
    Never,
    HardLimit,
    Budget,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CpuSlotsMode {
    Off,
    Observe,
    Enforce,
}

impl Default for CpuSlotsConfig {
    fn default() -> Self {
        Self {
            mode: CpuSlotsMode::Enforce,
            slots: 0,
            weight_half_ms: 500,
            weight_exponent: 1.0,
            weight_floor: 1.0 / 16.0,
            tick_us: 1_000,
            demand_hold_ms: 5,
            fair_floor: 0.5,
            older_ratio: 8.0,
            memory_yield: CpuSlotsMemoryYield::Budget,
        }
    }
}

impl CpuSlotsConfig {
    /// Installs the slots of a node of `cores` cores, unless they are off.
    pub fn install(&self, cores: usize) {
        use lakeserve_memory::slots::{Decay, MemoryYield, SlotMode, SlotOptions, install};
        let mode = match self.mode {
            CpuSlotsMode::Off => return,
            CpuSlotsMode::Observe => SlotMode::Observe,
            CpuSlotsMode::Enforce => SlotMode::Enforce,
        };
        // A setting that is not a number takes its default.
        let defaults = Self::default();
        let finite = |value: f64, default: f64| if value.is_finite() { value } else { default };
        install(SlotOptions {
            mode,
            slots: match self.slots {
                0 => cores,
                slots => slots,
            },
            decay: Decay {
                half_ns_per_slot: self.weight_half_ms.max(1) as f64 * 1e6,
                exponent: finite(self.weight_exponent, defaults.weight_exponent).max(0.0),
                floor: finite(self.weight_floor, defaults.weight_floor).clamp(1e-6, 1.0),
            },
            tick: Duration::from_micros(self.tick_us.max(100)),
            demand_hold: Duration::from_millis(self.demand_hold_ms),
            fair_floor: finite(self.fair_floor, defaults.fair_floor).clamp(0.0, 1.0),
            older_ratio: finite(self.older_ratio, defaults.older_ratio).max(1.5),
            memory_yield: match self.memory_yield {
                CpuSlotsMemoryYield::Never => MemoryYield::Never,
                CpuSlotsMemoryYield::HardLimit => MemoryYield::HardLimit,
                CpuSlotsMemoryYield::Budget => MemoryYield::Budget,
            },
        });
    }
}

impl AdmissionConfig {
    /// Installs the CPU slots of a node of `cores` cores, unless they are off.
    pub fn install_cpu_slots(&self, cores: usize) {
        self.cpu_slots.install(cores);
    }

    /// How long queries may wait, as configured.
    pub fn wait(&self) -> Wait {
        match self.queue_timeout_ms {
            Some(timeout) => Wait::Fixed(Duration::from_millis(timeout)),
            None => Wait::Adaptive {
                min: Duration::from_millis(self.min_wait_ms),
                max: Duration::from_millis(self.max_wait_ms.max(self.min_wait_ms)),
            },
        }
    }
}

/// How long a query may wait for a place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// Up to this long, in the order queries came, without shedding.
    Fixed(Duration),
    /// Up to [`WAIT_FACTOR`] times the time queries hold their places, within these bounds, with
    /// overload shed.
    Adaptive { min: Duration, max: Duration },
}

#[derive(Debug, Clone)]
pub struct AdmissionOptions {
    /// Queries that run at once.
    pub max_running: usize,
    /// Queries that may wait for a place; more are refused at once.
    pub max_queued: usize,
    pub wait: Wait,
}

/// The bounds on a server's queries.
#[derive(Debug)]
pub struct Admission {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    state: Mutex<State>,
    wait: Wait,
    counters: Counters,
}

#[derive(Debug)]
struct State {
    closed: bool,
    running: usize,
    max_running: usize,
    max_queued: usize,
    queue: VecDeque<Waiter>,
    next_ticket: u64,
    service: ServiceTime,
    /// Places that freed up since queries began to wait, each counted less as it gets older: its
    /// weight halves every [`RELEASE_HALF_LIFE`]. It measures the rate at which places free up.
    released: f64,
    /// How many places freed up since queries began to wait.
    busy_releases: u64,
    /// When `released` was last brought up to date, and when a place last freed up.
    released_at: Instant,
    last_release: Instant,
    /// Since when queries have waited without the queue emptying, if they do.
    queued_since: Option<Instant>,
    /// Since when every query granted a place waited longer than the target, if it did.
    above_since: Option<Instant>,
    overloaded: bool,
    /// Whether overload is shed: not under a fixed wait.
    sheds: bool,
}

#[derive(Debug)]
struct Waiter {
    /// A commit finishes work accepted before shutdown. It still needs a place.
    buffered_commit: bool,
    ticket: u64,
    since: Instant,
    /// Receives the place, with when it was granted, or is dropped to refuse it.
    grant: oneshot::Sender<Instant>,
}

/// What a server's admission did, for its metrics.
#[derive(Debug, Default)]
struct Counters {
    admitted: AtomicU64,
    waited: AtomicU64,
    wait_micros: AtomicU64,
    refused_full: AtomicU64,
    refused_wait: AtomicU64,
    refused_timeout: AtomicU64,
    refused_shed: AtomicU64,
    running: AtomicUsize,
    queued: AtomicUsize,
    overloaded: AtomicBool,
}

/// A point-in-time copy of what a server's admission did and holds.
#[derive(Debug, Clone, Copy, Default)]
pub struct AdmissionSnapshot {
    /// Queries admitted, at once or after they waited.
    pub admitted: u64,
    /// Queries admitted after they waited, and the seconds they waited in all.
    pub waited: u64,
    pub wait_seconds: f64,
    /// Queries refused: because the queue was full, because they would have waited longer than
    /// they may, because they waited as long as they may, and because they were shed while the
    /// queue was overloaded.
    pub refused_full: u64,
    pub refused_wait: u64,
    pub refused_timeout: u64,
    pub refused_shed: u64,
    pub running: usize,
    pub queued: usize,
    pub overloaded: bool,
}

/// A time-decayed mean of the time queries held their places.
#[derive(Debug)]
struct ServiceTime {
    sum: f64,
    weight: f64,
    at: Instant,
}

impl ServiceTime {
    fn new(now: Instant) -> Self {
        Self {
            sum: 0.0,
            weight: 0.0,
            at: now,
        }
    }

    fn decay(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        let factor = 0.5f64.powf(elapsed / SERVICE_HALF_LIFE.as_secs_f64());
        self.sum *= factor;
        self.weight *= factor;
        self.at = now;
    }

    fn observe(&mut self, now: Instant, held: Duration) {
        self.decay(now);
        self.sum += held.as_secs_f64();
        self.weight += 1.0;
    }

    /// The mean now, with one query of no time beside those observed: once the observed ones
    /// decayed away, as after a long idle time, how long they held their places no longer counts.
    fn mean(&self, now: Instant) -> Duration {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        let factor = 0.5f64.powf(elapsed / SERVICE_HALF_LIFE.as_secs_f64());
        Duration::from_secs_f64(self.sum * factor / (self.weight * factor + 1.0))
    }
}

impl State {
    /// The places that freed up, as counted now.
    fn released(&self, now: Instant) -> f64 {
        let elapsed = now
            .saturating_duration_since(self.released_at)
            .as_secs_f64();
        self.released * 0.5f64.powf(elapsed / RELEASE_HALF_LIFE.as_secs_f64())
    }

    /// Notes that a place freed up now.
    fn count_release(&mut self, now: Instant) {
        if self.queued_since.is_some() {
            self.released = self.released(now) + 1.0;
            self.released_at = now;
            self.busy_releases += 1;
        }
        self.last_release = now;
    }

    /// The time queries hold their places, as judged now.
    fn service(&self, now: Instant) -> Duration {
        let mean = self.service.mean(now);
        let Some(queued_since) = self.queued_since else {
            return mean;
        };
        // Every place is taken while queries wait: they hold the places for as long as the rate
        // at which places free up implies, the mean gap between them freeing up times the places.
        // The rate is measured from the places that freed up recently while they are many, else
        // over all the time queries have waited. A gap open now far longer than that, as when a
        // burst of slow queries took every place, is the least the next one will be.
        let busy = now.saturating_duration_since(queued_since).as_secs_f64();
        let released = self.released(now);
        let gap = if released >= RECENT_RELEASES {
            RELEASE_HALF_LIFE.as_secs_f64() / (released * std::f64::consts::LN_2)
        } else {
            busy / self.busy_releases.max(1) as f64
        };
        let open = now
            .saturating_duration_since(self.last_release.max(queued_since))
            .as_secs_f64();
        let gap = if open > OPEN_GAP_FACTOR * gap {
            open
        } else {
            gap
        };
        let held = gap * self.max_running as f64;
        mean.max(Duration::from_secs_f64(
            held.min(INTERVAL_MAX.as_secs_f64()),
        ))
    }

    /// Notes a change in the queue: it may have emptied, or a first waiter joined it.
    fn queue_changed(&mut self, now: Instant) {
        if self.queue.is_empty() {
            self.queued_since = None;
        } else if self.queued_since.is_none() {
            // Queries begin to wait: the rate at which places free up is measured afresh.
            self.queued_since = Some(now);
            self.released = 0.0;
            self.released_at = now;
            self.busy_releases = 0;
        }
    }

    fn target(&self, now: Instant) -> Duration {
        self.service(now).max(TARGET_MIN)
    }

    fn interval(&self, now: Instant) -> Duration {
        self.service(now)
            .saturating_mul(INTERVAL_FACTOR)
            .clamp(INTERVAL_MIN, INTERVAL_MAX)
    }

    /// How long a query may wait from `since` under `wait`, as judged now.
    fn budget(&self, now: Instant, wait: Wait) -> Duration {
        match wait {
            Wait::Fixed(timeout) => timeout,
            Wait::Adaptive { min, max } => self
                .service(now)
                .saturating_mul(WAIT_FACTOR)
                .clamp(min, max),
        }
    }

    /// How long a query that joins the queue now would wait for the queue ahead of it.
    fn expected_wait(&self, now: Instant) -> Duration {
        self.service(now)
            .saturating_mul(self.queue.len() as u32 + 1)
            .checked_div(self.max_running.max(1) as u32)
            .unwrap_or_default()
    }

    /// How long a refused client should wait before it retries: about the time the queue takes to
    /// drain, jittered.
    fn retry_delay(&self, now: Instant, jitter: f64) -> Duration {
        let drain = self
            .service(now)
            .saturating_mul(self.queue.len() as u32 + 1)
            .checked_div(self.max_running.max(1) as u32)
            .unwrap_or_default()
            .clamp(RETRY_MIN, RETRY_MAX);
        drain.mul_f64(1.0 + jitter)
    }

    /// Notes that a query waited `waited` for the place it was granted now.
    fn granted(&mut self, now: Instant, waited: Duration) {
        if !self.sheds {
            return;
        }
        let target = self.target(now);
        if self.overloaded {
            // Places go to the newest waiters, who waited little: the queue stays overloaded
            // until its oldest waiter waited no longer than the target.
            let oldest = self
                .queue
                .front()
                .map_or(Duration::ZERO, |w| now.saturating_duration_since(w.since));
            if oldest <= target {
                self.above_since = None;
                self.overloaded = false;
            }
        } else if waited <= target {
            self.above_since = None;
        } else {
            match self.above_since {
                None => self.above_since = Some(now),
                Some(since) if now.saturating_duration_since(since) >= self.interval(now) => {
                    self.overloaded = true;
                }
                Some(_) => {}
            }
        }
    }

    /// The waiter the place that freed up goes to: the oldest, or the newest when overloaded.
    fn next_waiter(&mut self) -> Option<Waiter> {
        if self.overloaded {
            self.queue.pop_back()
        } else {
            self.queue.pop_front()
        }
    }

    /// Takes the waiter `ticket` out of the queue, if it is still there.
    fn forget(&mut self, ticket: u64) -> bool {
        match self.queue.iter().position(|waiter| waiter.ticket == ticket) {
            Some(position) => {
                self.queue.remove(position);
                self.queue_changed(Instant::now());
                true
            }
            None => false,
        }
    }
}

/// Why a query was refused.
#[derive(Debug, Clone, Copy)]
enum Refusal {
    Full,
    Wait,
    Timeout,
    Shed,
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, state: &State) {
        self.counters
            .running
            .store(state.running, Ordering::Relaxed);
        self.counters
            .queued
            .store(state.queue.len(), Ordering::Relaxed);
        self.counters
            .overloaded
            .store(state.overloaded, Ordering::Relaxed);
    }

    /// Gives up a place taken at `since`, by a query that ran in it if `ran` (else granted to a
    /// waiter that did not take it): to a waiter, or back to the free places.
    fn release(&self, since: Instant, ran: bool) {
        let now = Instant::now();
        let mut state = self.state();
        if ran {
            state
                .service
                .observe(now, now.saturating_duration_since(since));
            state.count_release(now);
        }
        if state.overloaded {
            // Waiters older than twice the target are refused: their clients have likely retried
            // or given up.
            let oldest = now.checked_sub(state.target(now).saturating_mul(2));
            while let Some(oldest) = oldest
                && state.queue.front().is_some_and(|w| w.since < oldest)
            {
                // Dropping its sender refuses the waiter.
                state.queue.pop_front();
                self.counters.refused_shed.fetch_add(1, Ordering::Relaxed);
            }
            state.queue_changed(now);
        }
        // Once the bounds shrank below the queries running, a place that frees up goes.
        while state.running <= state.max_running
            && let Some(waiter) = state.next_waiter()
        {
            let waited = now.saturating_duration_since(waiter.since);
            if waiter.grant.send(now).is_ok() {
                state.queue_changed(now);
                state.granted(now, waited);
                self.publish(&state);
                return;
            }
        }
        state.running -= 1;
        state.queue_changed(now);
        if state.queue.is_empty() {
            state.above_since = None;
            state.overloaded = false;
        }
        self.publish(&state);
    }

    fn refuse(&self, state: &State, now: Instant, reason: Refusal, jitter: f64) -> DataFusionError {
        let counter = match reason {
            Refusal::Full => &self.counters.refused_full,
            Refusal::Wait => &self.counters.refused_wait,
            Refusal::Timeout => &self.counters.refused_timeout,
            Refusal::Shed => &self.counters.refused_shed,
        };
        // Shed waiters are counted as they are shed.
        if !matches!(reason, Refusal::Shed) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        let (code, why) = match reason {
            Refusal::Full => ("ADMISSION_FULL", "too many queries are waiting"),
            Refusal::Wait => ("ADMISSION_WAIT", "it would wait longer than queries may"),
            Refusal::Timeout => (
                "ADMISSION_TIMEOUT",
                "no query finished in time to make room",
            ),
            Refusal::Shed => ("ADMISSION_SHED", "the queue is overloaded"),
        };
        let retry_after = state.retry_delay(now, jitter);
        DataFusionError::External(Box::new(UnavailableError {
            admission_reason: Some(code),
            message: format!(
                "the server is at capacity ({} running queries): {why}; retry later",
                state.max_running
            ),
            retry_after: Some(retry_after),
        }))
    }
}

/// A place among the running queries, held until dropped.
pub struct Admitted {
    inner: Arc<Inner>,
    since: Instant,
}

impl std::fmt::Debug for Admitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Admitted")
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        self.inner.release(self.since, true);
    }
}

/// A query waiting for a place: leaves the queue if dropped, and gives back a place granted to it
/// that it did not take.
struct Waiting<'a> {
    inner: &'a Arc<Inner>,
    ticket: u64,
    grant: Option<oneshot::Receiver<Instant>>,
}

impl Waiting<'_> {
    fn take(&mut self, since: Instant) -> Admitted {
        self.grant = None;
        Admitted {
            inner: Arc::clone(self.inner),
            since,
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let Some(mut grant) = self.grant.take() else {
            return;
        };
        let mut state = self.inner.state();
        if state.forget(self.ticket) {
            self.inner.publish(&state);
            return;
        }
        drop(state);
        // It was granted a place it will not take: the place goes to the next waiter.
        if let Ok(since) = grant.try_recv() {
            self.inner.release(since, false);
        }
    }
}

impl Admission {
    pub fn new(options: AdmissionOptions) -> Self {
        let now = Instant::now();
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    closed: false,
                    running: 0,
                    max_running: options.max_running.max(1),
                    max_queued: options.max_queued,
                    queue: VecDeque::new(),
                    next_ticket: 0,
                    service: ServiceTime::new(now),
                    released: 0.0,
                    busy_releases: 0,
                    released_at: now,
                    last_release: now,
                    queued_since: None,
                    above_since: None,
                    overloaded: false,
                    sheds: matches!(options.wait, Wait::Adaptive { .. }),
                }),
                wait: options.wait,
                counters: Counters::default(),
            }),
        }
    }

    /// Refuses queued and future requests when the coordinator begins to shut down.
    /// Leave commits of already buffered inserts in line, under the same capacity limits.
    pub fn close(&self) {
        let mut state = self.inner.state();
        state.closed = true;
        state.queue.retain(|waiter| waiter.buffered_commit);
        state.queue_changed(Instant::now());
        state.above_since = None;
        state.overloaded = false;
        self.inner.publish(&state);
    }

    /// Changes the bounds. Queries already running keep their places; if fewer may run now,
    /// new ones wait until enough have finished.
    pub fn resize(&self, max_running: usize, max_queued: usize) {
        let mut state = self.inner.state();
        state.max_running = max_running.max(1);
        state.max_queued = max_queued;
        // Places that the bounds add go to those who wait.
        while state.running < state.max_running {
            let Some(waiter) = state.queue.pop_front() else {
                break;
            };
            let now = Instant::now();
            let waited = now.saturating_duration_since(waiter.since);
            state.queue_changed(now);
            if waiter.grant.send(now).is_ok() {
                state.running += 1;
                state.granted(now, waited);
            }
        }
        self.inner.publish(&state);
    }

    /// Requests that hold a place, including those still planning. A hint
    /// for sharing work. Only the admission queue can grant a place.
    pub fn running(&self) -> usize {
        self.inner.counters.running.load(Ordering::Relaxed)
    }

    /// What admission did and holds now.
    pub fn snapshot(&self) -> AdmissionSnapshot {
        let counters = &self.inner.counters;
        AdmissionSnapshot {
            admitted: counters.admitted.load(Ordering::Relaxed),
            waited: counters.waited.load(Ordering::Relaxed),
            wait_seconds: counters.wait_micros.load(Ordering::Relaxed) as f64 / 1e6,
            refused_full: counters.refused_full.load(Ordering::Relaxed),
            refused_wait: counters.refused_wait.load(Ordering::Relaxed),
            refused_timeout: counters.refused_timeout.load(Ordering::Relaxed),
            refused_shed: counters.refused_shed.load(Ordering::Relaxed),
            running: self.running(),
            queued: counters.queued.load(Ordering::Relaxed),
            overloaded: counters.overloaded.load(Ordering::Relaxed),
        }
    }

    /// Waits for a place for a query, until `deadline` at the latest, or refuses it.
    pub async fn admit(&self, deadline: Option<Instant>) -> Result<Admitted> {
        self.acquire(deadline, false).await
    }

    /// Waits for a place to finish inserts already accepted by the server, including
    /// those flushed when it stops. Queue limits, shedding and timeouts still apply.
    pub async fn admit_buffered_commit(&self) -> Result<Admitted> {
        self.acquire(None, true).await
    }

    async fn acquire(&self, deadline: Option<Instant>, buffered_commit: bool) -> Result<Admitted> {
        let inner = &self.inner;
        let jitter = jitter();
        let now = Instant::now();
        let (ticket, grant, mut until) = {
            let mut state = inner.state();
            if state.closed && !buffered_commit {
                return Err(server_stopping());
            }
            if state.running < state.max_running && state.queue.is_empty() {
                state.running += 1;
                state.granted(now, Duration::ZERO);
                inner.counters.admitted.fetch_add(1, Ordering::Relaxed);
                inner.publish(&state);
                return Ok(Admitted {
                    inner: Arc::clone(inner),
                    since: now,
                });
            }
            if state.queue.len() >= state.max_queued {
                return Err(inner.refuse(&state, now, Refusal::Full, jitter));
            }
            let budget = state.budget(now, inner.wait);
            let until = deadline.map_or(now + budget, |deadline| deadline.min(now + budget));
            let adaptive = matches!(inner.wait, Wait::Adaptive { .. });
            if until <= now || (adaptive && now + state.expected_wait(now) > until) {
                return Err(inner.refuse(&state, now, Refusal::Wait, jitter));
            }
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            let (sender, receiver) = oneshot::channel();
            state.queue.push_back(Waiter {
                buffered_commit,
                ticket,
                since: now,
                grant: sender,
            });
            state.queue_changed(now);
            inner.publish(&state);
            (ticket, receiver, until)
        };
        let mut waiting = Waiting {
            inner,
            ticket,
            grant: Some(grant),
        };
        loop {
            let Some(grant) = waiting.grant.as_mut() else {
                unreachable!("a waiter waits for its grant");
            };
            match tokio::time::timeout_at(until, grant).await {
                Ok(Ok(granted)) => {
                    let counters = &inner.counters;
                    let waited = granted.saturating_duration_since(now);
                    counters.admitted.fetch_add(1, Ordering::Relaxed);
                    counters.waited.fetch_add(1, Ordering::Relaxed);
                    counters
                        .wait_micros
                        .fetch_add(waited.as_micros() as u64, Ordering::Relaxed);
                    return Ok(waiting.take(granted));
                }
                Ok(Err(_)) => {
                    waiting.grant = None;
                    let state = inner.state();
                    if state.closed && !buffered_commit {
                        return Err(server_stopping());
                    }
                    return Err(inner.refuse(&state, Instant::now(), Refusal::Shed, jitter));
                }
                Err(_) => {
                    let now = Instant::now();
                    let mut state = inner.state();
                    if !state.queue.iter().any(|w| w.ticket == ticket) {
                        // Granted just now.
                        continue;
                    }
                    // A burst of slow queries makes the budget longer as it holds the places:
                    // the waiter may wait on, as long as its deadline allows.
                    let budget = state.budget(now, inner.wait);
                    let extended = state
                        .queue
                        .iter()
                        .find(|w| w.ticket == ticket)
                        .map(|w| w.since + budget)
                        .map(|end| deadline.map_or(end, |deadline| deadline.min(end)));
                    match extended {
                        Some(end) if end > now => until = end,
                        _ => {
                            state.forget(ticket);
                            inner.publish(&state);
                            waiting.grant = None;
                            return Err(inner.refuse(&state, now, Refusal::Timeout, jitter));
                        }
                    }
                }
            }
        }
    }
}

fn server_stopping() -> DataFusionError {
    DataFusionError::External(Box::new(UnavailableError::new(
        "the server is shutting down",
    )))
}

/// A random fraction in [0, 1), from the standard library's random hasher keys.
fn jitter() -> f64 {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u8(0);
    (hasher.finish() >> 11) as f64 / (1u64 << 53) as f64
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn admission(max_running: usize, max_queued: usize, wait: Wait) -> Arc<Admission> {
        Arc::new(Admission::new(AdmissionOptions {
            max_running,
            max_queued,
            wait,
        }))
    }

    const ADAPTIVE: Wait = Wait::Adaptive {
        min: Duration::from_secs(1),
        max: Duration::from_secs(300),
    };

    fn queued(admission: &Admission) -> usize {
        admission.inner.state().queue.len()
    }

    /// A query that waits for a place, once it waits.
    async fn waiting(admission: &Arc<Admission>) -> tokio::task::JoinHandle<Result<Admitted>> {
        let before = queued(admission);
        let waiter = tokio::spawn({
            let admission = Arc::clone(admission);
            async move { admission.admit(None).await }
        });
        while queued(admission) == before {
            tokio::task::yield_now().await;
        }
        waiter
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_refuses_queued_and_new_queries() {
        let admission = admission(1, 2, Wait::Fixed(Duration::from_secs(60)));
        let running = admission.admit(None).await.unwrap();
        let first = waiting(&admission).await;
        let second = waiting(&admission).await;

        admission.close();
        assert_eq!(admission.snapshot().queued, 0);
        assert_eq!(admission.snapshot().running, 1);
        drop(running);
        admission.resize(3, 2);
        let fresh = admission.admit(None).await;
        for result in [first.await.unwrap(), second.await.unwrap(), fresh] {
            let error = result.unwrap_err();
            assert_eq!(
                UnavailableError::of(&error).unwrap().message,
                "the server is shutting down"
            );
        }
        let counts = admission.snapshot();
        assert_eq!(counts.admitted, 1);
        assert_eq!(counts.running, 0);
        assert_eq!(counts.refused_shed, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn closing_preserves_queued_commits_and_allows_the_final_flush_under_the_same_limit() {
        let admission = admission(1, 2, Wait::Fixed(Duration::from_secs(60)));
        let running = admission.admit(None).await.unwrap();
        let request = waiting(&admission).await;
        let queued_commit = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move { admission.admit_buffered_commit().await }
        });
        while queued(&admission) < 2 {
            tokio::task::yield_now().await;
        }
        admission.close();
        assert!(request.await.unwrap().is_err());
        assert_eq!(admission.snapshot().queued, 1);
        assert_eq!(admission.snapshot().running, 1);
        drop(running);
        let commit = queued_commit.await.unwrap().unwrap();
        let final_flush = admission.admit_buffered_commit();
        tokio::pin!(final_flush);
        assert!(futures::poll!(&mut final_flush).is_pending());
        assert_eq!(admission.snapshot().queued, 1);
        drop(commit);
        drop(final_flush.await.unwrap());
        assert_eq!(admission.snapshot().running, 0);
        assert!(admission.admit(None).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn queries_beyond_capacity_wait_then_are_refused() {
        let admission = admission(1, 1, Wait::Fixed(Duration::from_secs(1)));
        let first = admission.admit(None).await.unwrap();
        // One may wait; it is refused when nothing finishes in time.
        let error = admission.admit(None).await.unwrap_err();
        assert_eq!(
            UnavailableError::of(&error).unwrap().admission_reason,
            Some("ADMISSION_TIMEOUT")
        );
        // A waiting query gets the place that frees up.
        let waiter = waiting(&admission).await;
        // With one waiting, a further query is refused at once.
        let full = admission.admit(None).await.unwrap_err();
        assert_eq!(
            UnavailableError::of(&full).unwrap().admission_reason,
            Some("ADMISSION_FULL")
        );
        drop(first);
        waiter.await.unwrap().unwrap();
        let s = admission.snapshot();
        assert_eq!((s.admitted, s.waited), (2, 1));
        assert_eq!((s.refused_timeout, s.refused_full), (1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_place_that_frees_up_goes_to_a_waiter_not_a_newcomer() {
        let admission = admission(1, 4, Wait::Fixed(Duration::from_secs(5)));
        let first = admission.admit(None).await.unwrap();
        let waiter = waiting(&admission).await;
        drop(first);
        // The place went to the waiter: a newcomer finds it taken.
        assert_eq!(admission.snapshot().running, 1);
        let newcomer = admission.admit(Some(Instant::now())).await.unwrap_err();
        assert!(UnavailableError::caused(&newcomer));
        drop(waiter.await.unwrap().unwrap());
        assert_eq!(admission.snapshot().running, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_that_stops_waiting_leaves_its_place_in_the_queue() {
        let admission = admission(1, 1, ADAPTIVE);
        let first = admission.admit(None).await.unwrap();
        // Waiters whose clients go away while they wait, as a request is dropped when its client
        // disconnects, leave the queue.
        for _ in 0..3 {
            let waiter = waiting(&admission).await;
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            assert_eq!(queued(&admission), 0);
        }
        // So one more may wait, and it gets the place that frees up.
        let waiter = waiting(&admission).await;
        drop(first);
        waiter.await.unwrap().unwrap();
        assert_eq!(queued(&admission), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_place_granted_to_a_waiter_that_went_away_goes_to_the_next() {
        let admission = admission(1, 4, ADAPTIVE);
        let first = admission.admit(None).await.unwrap();
        let gone = waiting(&admission).await;
        let next = waiting(&admission).await;
        // The place goes to the first waiter, whose client goes away before it takes it.
        drop(first);
        gone.abort();
        let _ = gone.await;
        drop(next.await.unwrap().unwrap());
        assert_eq!(admission.snapshot().running, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn more_places_admit_waiting_queries_and_fewer_hold_new_ones_back() {
        let admission = admission(1, 4, Wait::Fixed(Duration::from_secs(5)));
        let first = admission.admit(None).await.unwrap();
        let waiter = waiting(&admission).await;
        // A worker joins: the waiting query runs beside the first.
        admission.resize(2, 4);
        waiter.await.unwrap().unwrap();
        let second = admission.admit(None).await.unwrap();
        // It leaves: the two keep running; a third waits for both but one to finish.
        admission.resize(1, 0);
        assert!(UnavailableError::caused(
            &admission.admit(None).await.unwrap_err()
        ));
        drop((first, second));
        admission.admit(None).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_waits_no_longer_than_its_deadline_and_is_told_when_to_retry() {
        let admission = admission(1, 4, ADAPTIVE);
        let _first = admission.admit(None).await.unwrap();
        let start = Instant::now();
        let error = admission
            .admit(Some(start + Duration::from_millis(50)))
            .await
            .unwrap_err();
        assert!(Instant::now() - start <= Duration::from_millis(50));
        let retry_after = UnavailableError::of(&error).unwrap().retry_after.unwrap();
        assert!(
            (RETRY_MIN..=RETRY_MAX * 2).contains(&retry_after),
            "{retry_after:?}"
        );
    }

    /// What happened to a query that arrived `at` after the start: whether it ran, and how long
    /// it waited.
    struct Arrival {
        at: Duration,
        ran: bool,
        waited: Duration,
    }

    /// Queries arriving at `rate` a second for `seconds`, each holding its place `hold`.
    async fn arrive(
        admission: &Arc<Admission>,
        rate: f64,
        seconds: f64,
        hold: Duration,
    ) -> Vec<Arrival> {
        let start = Instant::now();
        let count = (rate * seconds) as usize;
        let tasks: Vec<_> = (0..count)
            .map(|i| {
                let admission = Arc::clone(admission);
                tokio::spawn(async move {
                    let at = Duration::from_secs_f64(i as f64 / rate);
                    tokio::time::sleep_until(start + at).await;
                    let arrived = Instant::now();
                    let admitted = admission.admit(None).await;
                    let waited = arrived.elapsed();
                    if admitted.is_ok() {
                        tokio::time::sleep(hold).await;
                    }
                    Arrival {
                        at,
                        ran: admitted.is_ok(),
                        waited,
                    }
                })
            })
            .collect();
        let mut arrivals = vec![];
        for task in tasks {
            arrivals.push(task.await.unwrap());
        }
        arrivals
    }

    /// How many ran, how many were refused, and the longest any that ran waited.
    async fn arrivals(
        admission: &Arc<Admission>,
        rate: f64,
        seconds: f64,
        hold: Duration,
    ) -> (usize, usize, Duration) {
        let arrivals = arrive(admission, rate, seconds, hold).await;
        let ran = arrivals.iter().filter(|a| a.ran).count();
        let longest = arrivals
            .iter()
            .filter(|a| a.ran)
            .map(|a| a.waited)
            .max()
            .unwrap_or_default();
        (ran, arrivals.len() - ran, longest)
    }

    /// Ten slow dashboard tiles at once on two places, with no traffic before: all wait their
    /// turn.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_slow_queries_waits_its_turn() {
        let admission = admission(2, 1000, ADAPTIVE);
        let (ran, refused, longest) =
            arrivals(&admission, 1e6, 10e-6, Duration::from_secs(3)).await;
        assert_eq!((ran, refused), (10, 0));
        assert!(longest >= Duration::from_secs(12), "{longest:?}");
    }

    /// The same burst after a long run of short queries, which made the time queries hold their
    /// places short: the burst is judged by how long it holds them, and waits its turn too.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_slow_queries_after_short_ones_waits_its_turn() {
        let admission = admission(2, 1000, ADAPTIVE);
        let (ran, refused, _) = arrivals(&admission, 100.0, 10.0, Duration::from_millis(5)).await;
        assert_eq!((ran, refused), (1000, 0));
        let (ran, refused, _) = arrivals(&admission, 1e6, 10e-6, Duration::from_secs(3)).await;
        assert_eq!((ran, refused), (10, 0));
    }

    /// Short queries arriving at twice what the places serve, for a while: the queue serves what
    /// it can, with short waits once it is overloaded, stays overloaded, and sheds the rest.
    #[tokio::test(start_paused = true)]
    async fn sustained_overload_is_shed_and_what_runs_waits_little() {
        let admission = admission(4, 1000, ADAPTIVE);
        // Sample whether the queue is overloaded every 10 ms.
        let sampler = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move {
                let mut samples = vec![];
                for _ in 0..600 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    samples.push(admission.snapshot().overloaded);
                }
                samples
            }
        });
        // Four places of 10 ms serve 400 queries a second; 800 arrive for 6 s.
        let arrivals = arrive(&admission, 800.0, 6.0, Duration::from_millis(10)).await;
        let samples = sampler.await.unwrap();
        // It serves what the places can, all along.
        let ran = arrivals.iter().filter(|a| a.ran).count();
        assert!(ran >= 2300, "{ran} of {} ran", arrivals.len());
        // Once overloaded, from the second second, it stays so, and what runs waits about one
        // gap between places freeing up, far below the target of one query's time.
        let late: Vec<_> = arrivals
            .iter()
            .filter(|a| a.ran && a.at >= Duration::from_secs(1) && a.at < Duration::from_secs(5))
            .map(|a| a.waited)
            .collect();
        let mut sorted = late.clone();
        sorted.sort();
        let p50 = sorted[sorted.len() / 2];
        let p99 = sorted[sorted.len() * 99 / 100];
        assert!(p50 <= Duration::from_millis(5), "p50 {p50:?}");
        assert!(p99 <= Duration::from_millis(25), "p99 {p99:?}");
        let overloaded = samples[100..500].iter().filter(|o| **o).count();
        assert!(
            overloaded >= 380,
            "overloaded in {overloaded} of 400 samples"
        );
        let s = admission.snapshot();
        assert!(s.refused_shed > 0 && s.refused_wait + s.refused_shed + s.refused_timeout > 1500);
        // Once arrivals stop, it drains and is no longer overloaded.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!admission.snapshot().overloaded);
        assert_eq!(admission.snapshot().running, 0);
    }

    /// The same at a server's scale: 128 places of 14.7 ms serve about 8,700 queries a second,
    /// and 12,000 arrive; places free up in batches, as all the queries of a burst hold theirs as
    /// long.
    #[tokio::test(start_paused = true)]
    async fn sustained_overload_at_a_servers_scale_is_shed() {
        let admission = admission(128, 1000, ADAPTIVE);
        let sampler = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move {
                let mut samples = vec![];
                for _ in 0..400 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    samples.push(admission.snapshot().overloaded);
                }
                samples
            }
        });
        let arrivals = arrive(&admission, 12_000.0, 4.0, Duration::from_micros(14_700)).await;
        let samples = sampler.await.unwrap();
        let ran = arrivals.iter().filter(|a| a.ran).count();
        assert!(ran >= 33_000, "{ran} of {} ran", arrivals.len());
        let mut late: Vec<_> = arrivals
            .iter()
            .filter(|a| a.ran && a.at >= Duration::from_secs(1))
            .map(|a| a.waited)
            .collect();
        late.sort();
        let p50 = late[late.len() / 2];
        let p90 = late[late.len() * 9 / 10];
        assert!(p50 <= Duration::from_millis(15), "p50 {p50:?}");
        assert!(p90 <= Duration::from_millis(30), "p90 {p90:?}");
        let overloaded = samples[100..400].iter().filter(|o| **o).count();
        assert!(
            overloaded >= 270,
            "overloaded in {overloaded} of 300 samples"
        );
    }

    /// Fewer places once workers leave take effect while queries wait: places that free up go,
    /// not to waiters, until no more run than may.
    #[tokio::test(start_paused = true)]
    async fn fewer_places_take_effect_while_queries_wait() {
        let admission = admission(4, 10, ADAPTIVE);
        let running: Vec<_> = futures::future::join_all((0..4).map(|_| admission.admit(None)))
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        let waiters = [waiting(&admission).await, waiting(&admission).await];
        admission.resize(1, 10);
        let mut running = running.into_iter();
        for left in [3, 2, 1] {
            drop(running.next());
            assert_eq!(admission.snapshot().running, left);
            assert_eq!(admission.snapshot().queued, 2);
        }
        // One runs, as many as may: the next place that frees up goes to a waiter.
        drop(running.next());
        assert_eq!(admission.snapshot().running, 1);
        assert_eq!(admission.snapshot().queued, 1);
        let [first, second] = waiters;
        drop(first.await.unwrap().unwrap());
        drop(second.await.unwrap().unwrap());
        assert_eq!(admission.snapshot().running, 0);
    }

    /// After a slow burst and a long idle time, how slow the burst was no longer counts against a
    /// newcomer that may wait a little.
    #[tokio::test(start_paused = true)]
    async fn a_burst_long_past_does_not_hold_newcomers_back() {
        let admission = admission(2, 1000, ADAPTIVE);
        let (ran, refused, _) = arrivals(&admission, 1e6, 10e-6, Duration::from_secs(3)).await;
        assert_eq!((ran, refused), (10, 0));
        tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
        // Two short queries hold the places, and one waits: a newcomer that may wait 2 s waits.
        let held = [
            admission.admit(None).await.unwrap(),
            admission.admit(None).await.unwrap(),
        ];
        let waiter = waiting(&admission).await;
        let newcomer = tokio::spawn({
            let admission = Arc::clone(&admission);
            async move {
                admission
                    .admit(Some(Instant::now() + Duration::from_secs(2)))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(5)).await;
        drop(held);
        waiter.await.unwrap().unwrap();
        newcomer.await.unwrap().unwrap();
    }

    /// With a fixed wait, queries wait in the order they came, up to it, and none is shed.
    #[tokio::test(start_paused = true)]
    async fn a_fixed_wait_is_first_come_first_served_without_shedding() {
        let admission = admission(4, 1000, Wait::Fixed(Duration::from_millis(200)));
        let (ran, refused, longest) =
            arrivals(&admission, 800.0, 3.0, Duration::from_millis(10)).await;
        assert!(ran >= 1100 && refused > 0, "{ran} ran, {refused} refused");
        assert!(longest <= Duration::from_millis(210), "{longest:?}");
        assert_eq!(admission.snapshot().refused_shed, 0);
    }
}
