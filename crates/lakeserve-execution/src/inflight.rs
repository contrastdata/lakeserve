//! One live, blocking aggregate per local read. Like QPipe, admission closes
//! when output begins. There is no input replay, delay to form a batch, change
//! to the producer's plan below the boundary, or cache of past results.
//!
//! A job either produces or waits, once, after placement and admission. There
//! are no waits within execution streams, no chains of producers and no
//! partition-level decisions. A reader keeps its original plan until all
//! partitions succeed. No registry lock is held across a wait.

mod counters;
mod operator;
mod shape;

use std::collections::VecDeque;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError, TryLockError, Weak};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::physical_plan::fingerprint::{Fingerprint, Fingerprinter, PlanFingerprints};
use datafusion::physical_plan::reuse::PlanReuse;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::fingerprint::{SessionSalt, query_fingerprints};
use lakeserve_common_datafusion::options::SessionDefaults;
use lakeserve_common_datafusion::session::config::SessionConfigService;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use serde::Deserialize;
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use self::counters::Counters;
use self::operator::{Boundary, Capture, Replay};
use self::shape::{Mapping, Shape};
use crate::memory_pool::ServerMemoryPool;
use crate::options::LakeserveOptions;

pub static INFLIGHT: LazyLock<Counters> = LazyLock::new(Counters::default);
const MAX_OPEN: usize = 64;
const MAX_READERS: usize = 32;
const MAX_DECLINES: usize = 256;
const COOLDOWN: Duration = Duration::from_secs(30);
const LIFETIME: Duration = Duration::from_millis(500);
const MAX_OUTPUT: usize = 16 << 20;
type Plan = Arc<dyn ExecutionPlan>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Operator policy, read at startup. Keep this out of the per-query options:
/// every session extension is cloned and every option is formatted when salting plans.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InflightConfig {
    pub mode: InflightMode,
    pub max_size: usize,
}

impl Default for InflightConfig {
    fn default() -> Self {
        Self {
            mode: InflightMode::Off,
            max_size: 8 << 20,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum InflightMode {
    Off,
    Observe,
    Exact,
    Compatible,
}

/// Each server owns a separate directory. An offer contains no query, session,
/// producer, stream or strong reference back to the directory.
pub struct Flights {
    directory: Mutex<Directory>,
    salts: Salts,
    policy: InflightConfig,
}

/// Only needed when neither rows nor join builds carry a query fingerprint.
/// As in GroupsMemo, a weak reference prevents address reuse. SessionConfig
/// changes options via Arc::make_mut, which breaks the weak association even
/// when there is only one strong owner. Never retain the session or its plan.
#[derive(Default)]
struct Salts(Mutex<VecDeque<(Weak<ConfigOptions>, SessionSalt)>>);

impl Salts {
    fn for_query(&self, options: &Arc<ConfigOptions>) -> PlanFingerprints {
        // Foreign extensions can change what they report through &self.
        if !LakeserveOptions::can_share(options) {
            return query_fingerprints(options);
        }

        let same = |key: &Weak<ConfigOptions>| std::ptr::eq(key.as_ptr(), Arc::as_ptr(options));
        let cached = self.0.try_lock().ok().and_then(|entries| {
            entries
                .iter()
                .find(|(key, _)| same(key))
                .map(|(_, salt)| *salt)
        });
        if let Some(salt) = cached {
            return salt.for_query();
        }

        // Never serialize or hash options under a lock. Concurrent misses
        // can simply do the same work as an uncached lookup.
        let salt = SessionSalt::of(options);
        if let Ok(mut entries) = self.0.try_lock() {
            // Drop expired entries and coalesce concurrent fills.
            entries.retain(|(key, _)| key.strong_count() != 0 && !same(key));
            if entries.len() == MAX_OPEN {
                entries.pop_front();
            }
            entries.push_back((Arc::downgrade(options), salt));
        }
        salt.for_query()
    }
}

#[derive(Default)]
struct Directory {
    open: Vec<Offer>,
    declined: VecDeque<(Fingerprint, Instant)>,
}

struct Offer {
    token: Arc<()>,
    shape: Shape,
    until: Instant,
    sender: watch::Sender<Option<Arc<Rows>>>,
    budget: Weak<Budget>,
}

/// Charge once, from before the first reader may wait through the last replay.
/// The server pool outlives both jobs. The query allocator still counts the
/// producer's original outputs while they are live.
struct Budget(MemoryReservation);

impl Budget {
    #[expect(
        clippy::disallowed_methods,
        reason = "cap optional live rows by the server pool"
    )]
    fn reserve(pool: &Arc<dyn MemoryPool>, bytes: usize) -> Option<Self> {
        let limit = match pool.memory_limit() {
            MemoryLimit::Finite(n) => n,
            _ => return None,
        };
        if bytes == 0
            || bytes > limit / 128
            || ServerMemoryPool::of(pool)
                .and_then(|server| server.room())
                .is_some_and(|room| room / 4 < bytes)
        {
            return None;
        }
        let reservation = MemoryConsumer::new("Live aggregate").register(pool);
        if INFLIGHT
            .reserved
            .try_update(Relaxed, Relaxed, |held| {
                held.checked_add(bytes as u64)
                    .filter(|&n| n <= (limit / 32) as u64)
            })
            .is_err()
        {
            return None;
        }
        if reservation.try_grow_optional(bytes).is_err() {
            INFLIGHT.reserved.fetch_sub(bytes as u64, Relaxed);
            return None;
        }
        Some(Self(reservation))
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        INFLIGHT.reserved.fetch_sub(self.0.size() as u64, Relaxed);
    }
}

struct Rows {
    parts: Vec<Vec<RecordBatch>>,
    _budget: Arc<Budget>,
}

enum Choice {
    Produce(Arc<Capture>),
    Wait(Waiting),
    Observe(Arc<Capture>),
}

impl Flights {
    pub fn new(policy: InflightConfig) -> Option<Arc<Self>> {
        if policy.mode == InflightMode::Off || policy.max_size < 4096 {
            return None;
        }
        Some(Arc::new(Self {
            directory: Mutex::default(),
            salts: Salts::default(),
            policy,
        }))
    }

    // Concurrent arrivals often reach this lock together. A single failed
    // try_lock can cost a full second scan. Back off briefly between probes
    // without parking an executor thread or waiting for a producer to run.
    fn start(self: &Arc<Self>, shape: Shape, pool: &Arc<dyn MemoryPool>) -> Option<Choice> {
        // At most 1,023 processor hints in total, even for a stalled holder.
        const RETRIES: u32 = 10;
        for step in 0..=RETRIES {
            if step > 0 {
                for _ in 0..(1 << (step - 1)) {
                    std::hint::spin_loop();
                }
            }
            match self.directory.try_lock() {
                Ok(mut dir) => return self.lookup(&mut dir, shape, pool, step == 0),
                Err(TryLockError::Poisoned(_)) => return None,
                Err(TryLockError::WouldBlock) if step == 0 => {
                    INFLIGHT.contended.fetch_add(1, Relaxed);
                }
                Err(TryLockError::WouldBlock) => {}
            }
        }
        INFLIGHT.busy.fetch_add(1, Relaxed);
        None
    }

    fn lookup(
        self: &Arc<Self>,
        dir: &mut Directory,
        shape: Shape,
        pool: &Arc<dyn MemoryPool>,
        may_offer: bool,
    ) -> Option<Choice> {
        let now = Instant::now();
        if dir
            .declined
            .iter()
            .any(|(key, until)| *key == shape.exact && *until > now)
        {
            INFLIGHT.cooldowns.fetch_add(1, Relaxed);
            return None;
        }
        for offer in &mut dir.open {
            let Some(mapping) = offer.shape.covers(&shape) else {
                continue;
            };
            if now >= offer.until || offer.sender.receiver_count() >= MAX_READERS {
                return None;
            }
            if shape.observe {
                INFLIGHT.observed.fetch_add(1, Relaxed);
                return Some(Choice::Observe(Capture::observe(shape.partitions)));
            }
            let reserve = || {
                Budget::reserve(pool, offer.shape.bytes).or_else(|| {
                    INFLIGHT.refused.fetch_add(1, Relaxed);
                    None
                })
            };
            // A projected replay needs batch metadata. Filtering also
            // materializes arrays. Reserve before waiting in either case.
            let mapping_budget = if mapping.filter.is_some() || mapping.project.is_some() {
                Some(reserve()?)
            } else {
                None
            };
            let budget = match offer.budget.upgrade() {
                Some(budget) => budget,
                None => {
                    let budget = Arc::new(reserve()?);
                    offer.budget = Arc::downgrade(&budget);
                    budget
                }
            };
            INFLIGHT.joins.fetch_add(1, Relaxed);
            INFLIGHT.waiting.fetch_add(1, Relaxed);
            return Some(Choice::Wait(Waiting {
                receiver: offer.sender.subscribe(),
                _budget: budget,
                mapping_budget,
                mapping,
                since: now,
                until: offer.until,
                finished: false,
            }));
        }
        // A retry can save work by joining an existing offer. On a miss,
        // release the contended directory without installing a new producer.
        if !may_offer || dir.open.len() >= MAX_OPEN {
            return None;
        }
        let token = Arc::new(());
        let owner = Capture::new(Arc::clone(self), Arc::clone(&token), shape.partitions);
        dir.open.push(Offer {
            shape,
            token,
            until: now + LIFETIME,
            sender: watch::Sender::new(None),
            budget: Weak::new(),
        });
        INFLIGHT.active.fetch_add(1, Relaxed);
        INFLIGHT.offers.fetch_add(1, Relaxed);
        Some(Choice::Produce(owner))
    }

    fn close(&self, token: &Arc<()>) -> Option<Offer> {
        let mut dir = lock(&self.directory);
        let index = dir.open.iter().position(|o| Arc::ptr_eq(&o.token, token))?;
        INFLIGHT.active.fetch_sub(1, Relaxed);
        Some(dir.open.swap_remove(index))
    }

    fn decline(&self, key: Fingerprint) {
        INFLIGHT.declined.fetch_add(1, Relaxed);
        let mut dir = lock(&self.directory);
        if dir.declined.len() >= MAX_DECLINES {
            dir.declined.pop_front();
        }
        dir.declined.push_back((key, Instant::now() + COOLDOWN));
    }
}

struct Waiting {
    _budget: Arc<Budget>,
    mapping_budget: Option<Budget>,
    receiver: watch::Receiver<Option<Arc<Rows>>>,
    mapping: Mapping,
    since: Instant,
    until: Instant,
    finished: bool,
}

impl Waiting {
    async fn read(mut self, plan: &Plan) -> Option<Replay> {
        let rows = match timeout_at(self.until, self.receiver.changed()).await {
            Ok(Ok(())) => self.receiver.borrow_and_update().clone(),
            Ok(Err(_)) => None,
            Err(_) => {
                INFLIGHT.timeouts.fetch_add(1, Relaxed);
                None
            }
        };
        self.finished = true;
        let replay = rows
            .and_then(|rows| Replay::new(rows, &self.mapping, plan, self.mapping_budget.take()));
        if replay.is_none() {
            INFLIGHT.fallbacks.fetch_add(1, Relaxed);
        }
        replay
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        INFLIGHT.waiting.fetch_sub(1, Relaxed);
        INFLIGHT.wait_ns.fetch_add(
            self.since.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Relaxed,
        );
        if !self.finished {
            INFLIGHT.cancelled.fetch_add(1, Relaxed);
        }
    }
}

/// Called after the current job joined other admitted work. A failure to prove,
/// reserve, publish or install a substitute leaves the original execution intact.
pub async fn share(
    flights: &Arc<Flights>,
    ctx: &SessionContext,
    plan: Plan,
    background: bool,
) -> Plan {
    let (target, choice) = {
        let state = ctx.state_ref();
        let state = state.read();
        let config = state.config();
        let Ok(options) = LakeserveOptions::of(config.options()) else {
            return plan;
        };
        let opts = &options.reuse;
        if !opts.enabled || opts.verify || opts.subplans {
            return plan;
        }
        let policy = QueryPolicy::of(config);
        if policy.analyze || policy.memory_retry {
            return plan;
        }
        let Some(defaults) = config.get_extension::<SessionDefaults>() else {
            return plan;
        };
        if !LakeserveOptions::of(defaults.options()).is_ok_and(|o| o.reuse.enabled) {
            return plan;
        }
        let Some(artifacts) = config.get_extension::<PlanReuse>() else {
            return plan;
        };
        let Some(target) = shape::boundary(&plan) else {
            return plan;
        };
        let Some(session) = config.get_extension::<SessionConfigService>() else {
            return plan;
        };
        let Some(user) = session.session_user() else {
            return plan;
        };
        let bytes = flights
            .policy
            .max_size
            .min(MAX_OUTPUT)
            .min(artifacts.0.room());
        let Some(shape) = Shape::of(target, config, user, background, bytes, flights) else {
            return plan;
        };
        let Some(choice) = flights.start(shape, &state.runtime_env().memory_pool) else {
            return plan;
        };
        (Arc::clone(target), choice)
    };
    let boundary = match choice {
        Choice::Produce(capture) | Choice::Observe(capture) => Boundary::Capture(capture),
        Choice::Wait(wait) => {
            let Some(rows) = wait.read(&target).await else {
                return plan;
            };
            Boundary::Replay(Arc::new(rows))
        }
    };
    operator::install(&plan, &target, boundary).unwrap_or(plan)
}

#[cfg(test)]
mod tests;
