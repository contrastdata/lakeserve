//! Memory admission: a query starts once the memory of each process it runs in has room for what
//! its plan needs there, beside what the queries that run were granted.
//!
//! - A plan needs about what its larger runs held ([`NeedModel`]), here and on the worker that
//!   held the most, or for a plan never seen, what planning estimates its state takes if it holds
//!   state and little if it streams ([`prior`]). A query that waits takes its plan's need anew
//!   as each run of its plan, or of its shape, is kept: the queries that came before a plan's
//!   first run ended would otherwise start with the need that run disproved.
//! - A query starts with a grant of its need on each process ([`Site`]) it runs in: this one, and
//!   in a cluster ([`ClusterSites`]), each worker its stages run on, or the one worker it runs on.
//!   Each process charges the grant until the query held it there, and what it holds after
//!   ([`ServerMemoryPool::free`]): a query's peak can come long after it starts, and queries hold
//!   their peaks for a small part of their runs and rarely together. A grant that a process does
//!   not show yet, as its query has not created its memory pool there, counts against that
//!   process's free memory here.
//! - A query starts when, on each of its processes, what is free less the needs of the queries that
//!   wait ahead of it holds its need. Queries wait in the order of how long they count as having
//!   waited: the time they waited, and [`AGING`] more for each halving of their need below a heavy
//!   query's floor ([`head_start`]), and [`AGING`] more for an interactive query, at most
//!   [`MAX_WAIT`] more in all. So of two queries below the floor, one that needs a quarter as much
//!   as the other starts ahead of it unless the other waited twice [`AGING`] longer: the queue is
//!   shortest first, as SQL Server serves its queues of cheaper queries first and the CPU slots
//!   serve the queries that did the least, and no need waits for the whole queue while one a little
//!   smaller waits for none of it. Queries of similar needs wait in the order they came, and a
//!   query once ahead of another of more need for long enough waits ahead of all that come later.
//! - A query that needs at most what a light query holds on each process, as one whose plan
//!   streams its rows, starts at once, whatever the memory: the governor lets light queries hold
//!   their allowance even past the budget.
//! - The first to wait starts while only small queries this process granted run, those that need at
//!   most an eighth of a heavy query's floor, or none: a query that needs more than a process's
//!   budget runs alone, and wrong needs make queries run one at a time. A background query waits
//!   for no interactive query: those read little and end soon, and a stream of them would hold it
//!   back for as long as it lasts.
//! - The first to wait starts once it waited [`MAX_WAIT`], whatever the memory, but at most one
//!   query starts so every [`OVERDUE_GAP`]: a query that holds its grant without running, as one
//!   whose client stopped reading, delays the others a minute, not for ever.
//! - A query that runs again alone after running out of memory starts at once, with a grant of what
//!   its plan needs once the run that failed is kept, or the need it started with if more. A run
//!   cut short raises a need to what it held, the least its plan needs, and lowers none. One that
//!   runs again after losing a worker keeps its grants, and what its first run held here no longer
//!   counts.
//! - Once a query's output ends, or it fails for want of memory, what it held at most on each
//!   process it reached is kept for its plan, as each reports it. A query that stopped before,
//!   as one whose client went away or that failed otherwise, held what it happened to, and
//!   nothing is kept.
//! - Needs, grants and budgets are bytes as the allocator counts them. What is free counts what a
//!   process holds beyond that count, its slack, as used, and is what a new query may allocate
//!   with the slack it brings, as the allocator keeps it now beside each byte it counts: the
//!   slack grows with what queries allocate together.
//!
//! Queries that each use every core lose little waiting for one another, where ones that start
//! together beyond the memory spill to disk, which costs each many times its run.

mod cluster;
#[cfg(test)]
mod cluster_tests;
mod fingerprint;
mod needs;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::session::policy::Grant;
use lakeserve_execution::memory_pool::{Ended, ServerMemoryPool};
use tokio::sync::Notify;
use tokio::time::Instant;

pub(crate) use self::cluster::ClusterSites;
pub(crate) use self::fingerprint::{PlacementKind, PlanKeys};
use self::needs::prior;
pub(crate) use self::needs::{Need, NeedModel, NeedSource, Run, estimated_state};
use crate::priority::QueryPriority;

/// How much longer than it waited a query counts as having waited for each halving of its need
/// below a heavy query's floor, and an interactive query for being one.
pub(crate) const AGING: Duration = Duration::from_secs(10);
/// How long the first waiting query waits before it starts whatever the memory: a query that
/// holds its grant without running, as one whose client stopped reading, would make it wait for
/// ever.
const MAX_WAIT: Duration = Duration::from_secs(60);
/// The least time between two queries that start for having waited [`MAX_WAIT`]: queries that
/// waited long together start one at a time.
const OVERDUE_GAP: Duration = Duration::from_secs(5);
/// How often a query that waits for memory looks again, besides when a query starts or ends: what
/// running queries hold changes without either.
const MEMORY_POLL: Duration = Duration::from_millis(20);
/// A query whose plan needs at most this share of a heavy query's floor is small: it holds back
/// no first waiter.
const SMALL_DIVISOR: usize = 8;
/// How long after a query ends what it held is waited for from its processes: a part of it that
/// never created its memory pool reports nothing.
const REPORT_WAIT: Duration = Duration::from_secs(60);

/// The grants' identities, unique in the process. They start at a random point, so that the
/// grants a worker still holds for a coordinator that restarted are not taken for its new ones.
static NEXT_GRANT: LazyLock<AtomicU64> =
    LazyLock::new(|| AtomicU64::new((u64::from(uuid::Uuid::new_v4().as_fields().0) << 32) | 1));

/// What a query was admitted with: here, and on each worker that runs a part of it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueryGrants {
    /// Here, in bytes as the allocator counts them, as needs are.
    pub(crate) here: Option<Grant>,
    /// On each worker, in bytes as the allocator counts them: see [`QueryPolicy::worker_grant`].
    ///
    /// [`QueryPolicy::worker_grant`]: lakeserve_common_datafusion::session::policy::QueryPolicy::worker_grant
    pub(crate) worker: Option<Grant>,
}

/// The grants of the query whose task holds them, and its grant here until the first memory pool
/// prepared for it takes it.
struct HeldGrants {
    grants: QueryGrants,
    here: Mutex<Option<Grant>>,
}

tokio::task_local! {
    static QUERY_GRANTS: Arc<HeldGrants>;
}

/// Runs `task` as the task of a query admitted with `grants`: see [`take_grant`] and
/// [`query_grants`].
pub(crate) async fn with_grant<T>(grants: QueryGrants, task: impl Future<Output = T>) -> T {
    let held = HeldGrants {
        grants,
        here: Mutex::new(grants.here),
    };
    QUERY_GRANTS.scope(Arc::new(held), task).await
}

/// The grant here of the query whose task runs this, if it has one that no memory pool prepared
/// for it took yet: the pool of the first plan a query runs here holds its grant.
pub(crate) fn take_grant() -> Option<Grant> {
    QUERY_GRANTS
        .try_with(|held| held.here.lock().unwrap_or_else(|e| e.into_inner()).take())
        .ok()
        .flatten()
}

/// The grants of the query whose task runs this, taken or not: what a run of it again after
/// losing a worker holds too.
pub(crate) fn query_grants() -> QueryGrants {
    QUERY_GRANTS
        .try_with(|held| held.grants)
        .unwrap_or_default()
}

/// A process that runs parts of queries against a memory budget of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Site(pub(crate) u64);

impl Site {
    /// The process that admits queries: a node that runs them, or a coordinator, for what it runs
    /// of them.
    pub(crate) const HERE: Self = Self(0);
}

/// A process's memory, as it last showed it.
#[derive(Debug, Clone)]
pub(crate) struct SiteMemory {
    pub(crate) site: Site,
    /// What its budget leaves for queries to start with: see [`ServerMemoryPool::free`].
    pub(crate) free: usize,
    /// What its budget leaves beyond what it uses, whatever granted queries have yet to take:
    /// see [`ServerMemoryPool::room`].
    pub(crate) room: usize,
    /// The grants it holds.
    pub(crate) grants: Vec<u64>,
    /// Whether it showed its memory too long ago to wait for, as a worker whose reports stopped:
    /// queries take nothing of it, and what they were to take stays to take until it shows again.
    pub(crate) stale: bool,
}

/// What the processes' budgets give queries, here and on a worker, in bytes as the allocator
/// counts them, as needs are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    pub(crate) budget: Need,
    /// What a heavy query may always hold.
    pub(crate) floor: Need,
    /// What a light query holds at most.
    pub(crate) light: Need,
}

/// The processes that queries run in, as their admission sees their memory.
pub(crate) trait Sites: Send + Sync {
    /// Each process's memory; `None` if there is no budget to wait for.
    fn memory(&self) -> Option<Vec<SiteMemory>>;
    /// What a query of `need` that runs as `placement` takes of each process it runs in, given
    /// what is `free` of each.
    fn takes(
        &self,
        need: Need,
        placement: PlacementKind,
        free: &HashMap<Site, usize>,
    ) -> Vec<(Site, usize)>;
    /// The grants that ended since this was last asked, with the process of each.
    fn ended(&self) -> Vec<(Site, Ended)>;
    /// The processes that the query of the grant `id`, which ended here, reached, which are to
    /// report what it held there; `None` if all it was to take memory of. Asked once per grant.
    fn reached(&self, id: u64) -> Option<Vec<Site>>;
    /// What the budgets that queries run in give them.
    fn limits(&self) -> Limits;
}

/// A node, or a coordinator's own memory: the one site of this process's pool.
pub(crate) struct LocalSites(pub(crate) Arc<ServerMemoryPool>);

impl Sites for LocalSites {
    /// The grants are read before what is free: one that starts between the two counts against
    /// what is free twice at most, never not at all.
    fn memory(&self) -> Option<Vec<SiteMemory>> {
        let grants = self.0.grants().iter().map(|grant| grant.id).collect();
        let free = self.0.free()?;
        let room = self.0.room()?.max(free);
        Some(vec![SiteMemory {
            site: Site::HERE,
            free,
            room,
            grants,
            stale: false,
        }])
    }

    fn takes(&self, need: Need, _: PlacementKind, _: &HashMap<Site, usize>) -> Vec<(Site, usize)> {
        vec![(Site::HERE, need.here)]
    }

    fn ended(&self) -> Vec<(Site, Ended)> {
        let ended = self.0.take_ended().into_iter();
        ended.map(|ended| (Site::HERE, ended)).collect()
    }

    fn reached(&self, _: u64) -> Option<Vec<Site>> {
        None
    }

    fn limits(&self) -> Limits {
        Limits {
            budget: Need::both(self.0.budget().unwrap_or(usize::MAX)),
            floor: Need::both(self.0.query_floor()),
            light: Need::both(self.0.light_bytes()),
        }
    }
}

/// A query to admit: its plan's keys and need, where it runs and at what priority.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Query {
    pub(crate) keys: PlanKeys,
    pub(crate) need: Need,
    pub(crate) placement: PlacementKind,
    pub(crate) priority: QueryPriority,
}

/// Why a query started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    /// Its need fits.
    Fits,
    /// It is the first to wait, and only small queries this process granted run, or for a
    /// background query, only small and interactive ones.
    Progress,
    /// It is the first to wait and waited [`MAX_WAIT`].
    Overdue,
}

/// The queries that wait for memory and those that run with grants, and what plans need.
#[derive(Default)]
pub(crate) struct MemoryAdmission {
    state: Mutex<State>,
    /// Woken as a query starts, stops waiting or ends.
    changed: Notify,
}

#[derive(Default)]
struct State {
    waiting: BTreeMap<u64, Waiter>,
    /// The queries that run with grants.
    running: HashMap<u64, Running>,
    /// The queries whose processes have yet to report what they held.
    finishing: HashMap<u64, Finishing>,
    /// The queries that ended, in the order they ended, until [`REPORT_WAIT`] later.
    ended: VecDeque<(Instant, u64)>,
    /// When a query last started for having waited [`MAX_WAIT`].
    last_overdue: Option<Instant>,
    needs: NeedModel,
}

struct Waiter {
    priority: QueryPriority,
    since: Instant,
    keys: PlanKeys,
    need: Need,
    placement: PlacementKind,
    limits: Limits,
    /// How much longer than it waited it counts as having waited: see [`head_start`], and
    /// [`AGING`] more if it is interactive, at most [`MAX_WAIT`] in all.
    head_start: Duration,
    /// Whether it needs at most what a light query holds on each process.
    light: bool,
}

impl Waiter {
    fn set_need(&mut self, need: Need) {
        let Limits { floor, light, .. } = self.limits;
        self.need = need;
        let interactive = match self.priority {
            QueryPriority::Interactive => AGING,
            QueryPriority::Background => Duration::ZERO,
        };
        self.head_start = (head_start(need, floor) + interactive).min(MAX_WAIT);
        self.light = need.here <= light.here && need.worker <= light.worker;
    }

    /// Whether it needs at most an eighth of a heavy query's floor on each process.
    fn small(&self) -> bool {
        let Limits { floor, .. } = self.limits;
        self.need.here <= floor.here / SMALL_DIVISOR
            && self.need.worker <= floor.worker / SMALL_DIVISOR
    }

    /// How long it counts as having waited at `now`.
    fn waited(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.since) + self.head_start
    }
}

/// How much longer than it waited a query that needs `need` counts as having waited, given a
/// heavy query's `floor`: [`AGING`] for each halving of its need below the floor, on the process
/// where its need is the largest share of the floor, smoothly in between, and at most
/// [`MAX_WAIT`], after which the first to wait starts anyway. A need of the floor or more counts
/// as no more.
fn head_start(need: Need, floor: Need) -> Duration {
    let share = |need: usize, floor: usize| match (need, floor) {
        (0, _) => 0.0,
        (_, 0) => f64::INFINITY,
        (need, floor) => need as f64 / floor as f64,
    };
    let share = share(need.here, floor.here).max(share(need.worker, floor.worker));
    let most = MAX_WAIT.as_secs_f64() / AGING.as_secs_f64();
    AGING.mul_f64((-share.log2()).clamp(0.0, most))
}

/// When a query first came to wait for memory, and its place among those that wait: a query that
/// gave up its grant to wait for something else waits again from there.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Arrival {
    id: u64,
    since: Instant,
}

struct Running {
    /// What it takes of each process, and whether the process shows it yet.
    takes: Vec<Taken>,
    placement: PlacementKind,
    priority: QueryPriority,
    small: bool,
}

struct Taken {
    site: Site,
    bytes: usize,
    shown: bool,
}

struct Finishing {
    keys: PlanKeys,
    placement: PlacementKind,
    /// The processes that have yet to report.
    unreported: Vec<Site>,
    /// The processes that reported.
    reported: Vec<Site>,
    run: Run,
    /// Whether the query ended.
    ended: bool,
}

impl MemoryAdmission {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// What `plan`, of `keys`, needs where it runs as `placement`, fanned out over `workers` if
    /// it is: from its runs, or else what [`prior`] gives it where it runs, here or on each
    /// worker. A plan whose stages run on workers needs little here.
    pub(crate) fn need(
        &self,
        sites: &dyn Sites,
        plan: &Arc<dyn ExecutionPlan>,
        keys: PlanKeys,
        placement: PlacementKind,
        workers: usize,
        estimated: impl Fn() -> Option<usize>,
    ) -> (Need, NeedSource) {
        let known = {
            let mut state = self.state();
            state.take_ended(sites);
            state.needs.need(keys)
        };
        let (need, source) = known.unwrap_or_else(|| {
            let Limits {
                light,
                floor,
                budget,
            } = sites.limits();
            let on_workers = |parts| {
                let limits = (light.worker, floor.worker, budget.worker);
                prior(plan, limits, parts, &estimated)
            };
            let ((here, worker), source) = match placement {
                PlacementKind::Local => {
                    let limits = (light.here, floor.here, budget.here);
                    let (here, source) = prior(plan, limits, 1, &estimated);
                    ((here, 0), source)
                }
                PlacementKind::SingleWorker => {
                    let (worker, source) = on_workers(1);
                    ((light.here, worker), source)
                }
                PlacementKind::FanOut => {
                    let (worker, source) = on_workers(workers.max(1));
                    ((light.here, worker), source)
                }
            };
            (Need { here, worker }, source)
        });
        (need, source)
    }

    /// Waits until `query` may start, as the module's documentation says, and returns its
    /// grant. Dropping the future gives up its place.
    pub(crate) async fn admitted(
        self: &Arc<Self>,
        sites: Arc<dyn Sites>,
        query: Query,
    ) -> Admitted {
        self.admit(sites, query, None).await
    }

    /// Waits until `query`, which gave up the grant it was admitted with at `arrival`, may start
    /// again, as [`Self::admitted`] does: in the place, and with the wait, it had then. Its wait
    /// was counted then.
    pub(crate) async fn admitted_again(
        self: &Arc<Self>,
        sites: Arc<dyn Sites>,
        query: Query,
        arrival: Arrival,
    ) -> Admitted {
        self.admit(sites, query, Some(arrival)).await
    }

    async fn admit(
        self: &Arc<Self>,
        sites: Arc<dyn Sites>,
        query: Query,
        arrival: Option<Arrival>,
    ) -> Admitted {
        let Arrival { id, since } = arrival.unwrap_or_else(|| Arrival {
            id: NEXT_GRANT.fetch_add(1, Ordering::Relaxed),
            since: Instant::now(),
        });
        let waiting = Waiting::new(self, id, query, since, sites.limits());
        let (start, grants, need) = loop {
            let changed = self.changed.notified();
            if let Some(started) = self.starts(sites.as_ref(), id, &query) {
                break started;
            }
            tokio::select! {
                () = changed => {}
                () = tokio::time::sleep(MEMORY_POLL) => {}
            }
        };
        drop(waiting);
        if arrival.is_none() {
            MEMORY_ADMISSION.waits[query.priority as usize].observe(since.elapsed());
        }
        let counted = match start {
            Start::Fits => None,
            Start::Progress => Some(&MEMORY_ADMISSION.progress_starts),
            Start::Overdue => Some(&MEMORY_ADMISSION.overdue_starts),
        };
        if let Some(counted) = counted {
            counted.fetch_add(1, Ordering::Relaxed);
        }
        log::debug!(
            "memory grant {id} of plan {:x} ({:?}) starts after {:?} ({start:?}): needs {:?}, \
             takes {grants:?}",
            query.keys.exact,
            query.priority,
            since.elapsed(),
            need,
        );
        Admitted {
            admission: Arc::clone(self),
            sites,
            id,
            since,
            grants,
            counts: false,
        }
    }

    /// Starts `query`, which runs again alone after running out of memory, without waiting, and
    /// what it holds is kept for the plan. The run that failed is kept first with what its
    /// processes reported of it. The rerun holds a grant of what its plan needs then on each
    /// process, or of the need it started with if that is more.
    pub(crate) fn rerun(self: &Arc<Self>, sites: Arc<dyn Sites>, mut query: Query) -> Admitted {
        let id = NEXT_GRANT.fetch_add(1, Ordering::Relaxed);
        let since = Instant::now();
        let grants = {
            let mut state = self.state();
            state.take_ended(sites.as_ref());
            state.keep_ended(query.keys);
            if let Some((need, _)) = state.needs.need(query.keys) {
                query.need = Need {
                    here: query.need.here.max(need.here),
                    worker: query.need.worker.max(need.worker),
                };
            }
            let memory = sites.memory().unwrap_or_default();
            let free = memory.iter().map(|site| (site.site, site.free)).collect();
            let takes = sites.takes(query.need, query.placement, &free);
            state.start(id, &query, takes, false)
        };
        MEMORY_ADMISSION.waits[query.priority as usize].observe(Duration::ZERO);
        Admitted {
            admission: Arc::clone(self),
            sites,
            id,
            since,
            grants,
            counts: false,
        }
    }

    /// Notes that the query of the grant `id` runs again here after losing a worker, before its
    /// run again creates its memory pool here: what its first run held here no longer counts, and
    /// its need is kept only once the run again reports here too. What ended is taken first, so
    /// that a report of the first run is not taken for one of the run again. If the first run's
    /// pool here still lives, the server reports the grant once both pools ended, with the more
    /// either held.
    pub(crate) fn again(&self, sites: &dyn Sites, id: u64) {
        let mut state = self.state();
        state.take_ended(sites);
        if let Some(finishing) = state.finishing.get_mut(&id) {
            finishing.run.peak.here = 0;
            finishing.reported.retain(|site| *site != Site::HERE);
            if !finishing.unreported.contains(&Site::HERE) {
                finishing.unreported.push(Site::HERE);
            }
        }
        if let Some(running) = state.running.get_mut(&id) {
            let here = running.takes.iter_mut();
            for taken in here.filter(|taken| taken.site == Site::HERE) {
                taken.shown = false;
            }
        }
    }

    /// Starts the waiting query `id` if it may start now, with why, its grants and the need it
    /// waited with last.
    fn starts(
        &self,
        sites: &dyn Sites,
        id: u64,
        query: &Query,
    ) -> Option<(Start, QueryGrants, Need)> {
        let mut state = self.state();
        state.take_ended(sites);
        let now = Instant::now();
        let (start, takes) = state.may_start(sites, id, now)?;
        let waiter = state.waiting.remove(&id)?;
        if start == Start::Overdue {
            state.last_overdue = Some(now);
        }
        let grants = state.start(id, query, takes, waiter.small() || waiter.light);
        drop(state);
        self.changed.notify_waiters();
        Some((start, grants, waiter.need))
    }

    #[cfg(test)]
    fn waiting(&self) -> usize {
        self.state().waiting.len()
    }

    #[cfg(test)]
    fn running(&self) -> usize {
        self.state().running.len()
    }
}

impl State {
    /// Why the waiting query `id` may start now, if it may, and what it takes of each process.
    fn may_start(
        &mut self,
        sites: &dyn Sites,
        id: u64,
        now: Instant,
    ) -> Option<(Start, Vec<(Site, usize)>)> {
        let order = self.order(now);
        let position = order.iter().position(|waiter| *waiter == id)?;
        let memory = sites.memory();
        let (free, room) = memory
            .as_deref()
            .map(|memory| self.free(memory))
            .unwrap_or_default();
        let waiter = self.waiting.get(&id)?;
        let takes = sites.takes(waiter.need, waiter.placement, &free);
        if memory.is_none() || waiter.light {
            return Some((Start::Fits, takes));
        }
        let fits = |free: &HashMap<Site, usize>, ahead: &HashMap<Site, usize>| {
            takes.iter().all(|(site, bytes)| {
                let reserved = ahead.get(site).copied().unwrap_or(0);
                free.get(site).copied().unwrap_or(0) >= reserved.saturating_add(*bytes)
            })
        };
        let mut ahead = HashMap::new();
        for earlier in &order[..position] {
            let Some(earlier) = self.waiting.get(earlier) else {
                continue;
            };
            for (site, bytes) in sites.takes(earlier.need, earlier.placement, &free) {
                let reserved: &mut usize = ahead.entry(site).or_default();
                *reserved = reserved.saturating_add(bytes);
            }
        }
        if fits(&free, &ahead) {
            return Some((Start::Fits, takes));
        }
        if position != 0 {
            return None;
        }
        // Interactive queries read little and end soon: a background query waits for none of
        // them to start once no other background query that is not small runs.
        let holds_back = |running: &Running| {
            !running.small
                && (waiter.priority == QueryPriority::Interactive
                    || running.priority == QueryPriority::Background)
        };
        if !self.running.values().any(holds_back) {
            log::debug!(
                "memory grant {id} starts as the first to wait: takes {takes:?}, free {free:?}, \
                 room {room:?}, {} queries run",
                self.running.len()
            );
            return Some((Start::Progress, takes));
        }
        let overdue = now.duration_since(waiter.since) >= MAX_WAIT
            && self
                .last_overdue
                .is_none_or(|last| now.duration_since(last) >= OVERDUE_GAP);
        overdue.then_some((Start::Overdue, takes))
    }

    /// The waiting queries in the order they start: the one that counts as having waited the
    /// longest first ([`Waiter::waited`]), and of those that count as having waited as long, the
    /// one that came first.
    fn order(&self, now: Instant) -> Vec<u64> {
        let mut order: Vec<(Duration, u64)> = self
            .waiting
            .iter()
            .map(|(id, waiter)| (waiter.waited(now), *id))
            .collect();
        order.sort_unstable_by(|(a, a_id), (b, b_id)| b.cmp(a).then(a_id.cmp(b_id)));
        order.into_iter().map(|(_, id)| id).collect()
    }

    /// What is free of each process that shows its memory, and its room, each less what it does
    /// not show yet of the grants of the queries that run. A grant on a process that left is
    /// forgotten; one on a process whose memory is stale stays to take, uncounted until it shows
    /// again. One on a worker of a query that runs on one worker is forgotten once another worker
    /// shows it, as the query was placed there.
    fn free(&mut self, memory: &[SiteMemory]) -> (HashMap<Site, usize>, HashMap<Site, usize>) {
        let fresh = memory.iter().filter(|site| !site.stale);
        let mut free: HashMap<Site, usize> =
            fresh.clone().map(|site| (site.site, site.free)).collect();
        let mut room: HashMap<Site, usize> = fresh.map(|site| (site.site, site.room)).collect();
        for (id, running) in &mut self.running {
            let placed = running.placement == PlacementKind::SingleWorker
                && memory
                    .iter()
                    .any(|site| site.site != Site::HERE && !site.stale && site.grants.contains(id));
            for taken in &mut running.takes {
                match memory.iter().find(|site| site.site == taken.site) {
                    None => taken.shown = true,
                    Some(site) if site.stale => continue,
                    Some(site) => {
                        taken.shown |=
                            site.grants.contains(id) || (placed && taken.site != Site::HERE);
                    }
                }
                if taken.shown {
                    continue;
                }
                for left in [&mut free, &mut room] {
                    if let Some(left) = left.get_mut(&taken.site) {
                        *left = left.saturating_sub(taken.bytes);
                    }
                }
            }
        }
        (free, room)
    }

    /// Starts the query `id`, which takes `takes` and is `small` or not; returns its grants.
    fn start(
        &mut self,
        id: u64,
        query: &Query,
        takes: Vec<(Site, usize)>,
        small: bool,
    ) -> QueryGrants {
        let here = takes
            .iter()
            .filter(|(site, _)| *site == Site::HERE)
            .map(|(_, bytes)| *bytes)
            .sum::<usize>();
        self.finishing.insert(
            id,
            Finishing {
                keys: query.keys,
                placement: query.placement,
                unreported: takes.iter().map(|(site, _)| *site).collect(),
                reported: vec![],
                run: Run {
                    peak: Need::default(),
                    clean: true,
                },
                ended: false,
            },
        );
        let takes = takes.into_iter();
        let takes = takes.map(|(site, bytes)| Taken {
            site,
            bytes,
            shown: false,
        });
        self.running.insert(
            id,
            Running {
                takes: takes.collect(),
                placement: query.placement,
                priority: query.priority,
                small,
            },
        );
        QueryGrants {
            here: Some(Grant {
                id,
                bytes: here as u64,
            }),
            worker: (query.placement != PlacementKind::Local).then_some(Grant {
                id,
                bytes: query.need.worker as u64,
            }),
        }
    }

    /// Notes that the query of the grant `id` ended here, and that of the processes it was to
    /// report from, it reached those `sites` gives; what it held is kept for its plan if it
    /// `counts`, and forgotten if not.
    fn query_ended(&mut self, sites: &dyn Sites, id: u64, counts: bool) {
        self.running.remove(&id);
        let reached = sites.reached(id);
        if !counts {
            self.finishing.remove(&id);
            return;
        }
        let Some(finishing) = self.finishing.get_mut(&id) else {
            return;
        };
        finishing.ended = true;
        self.ended.push_back((Instant::now(), id));
        if let Some(reached) = reached {
            finishing.unreported = reached;
            let reported = &finishing.reported;
            finishing.unreported.retain(|site| !reported.contains(site));
        }
        self.settle(id);
    }

    /// Takes what the grants that ended held, and keeps it for their plans once every process of
    /// a query reported, or with what reported [`REPORT_WAIT`] after the query ended.
    fn take_ended(&mut self, sites: &dyn Sites) {
        for (site, ended) in sites.ended() {
            self.ended(site, ended);
        }
        let now = Instant::now();
        while let Some(&(at, id)) = self.ended.front() {
            if now.duration_since(at) < REPORT_WAIT {
                break;
            }
            self.ended.pop_front();
            if let Some(finishing) = self.finishing.remove(&id) {
                self.keep(finishing);
            }
        }
    }

    /// Notes that the grant `ended` ended on `site`.
    fn ended(&mut self, site: Site, ended: Ended) {
        if let Some(running) = self.running.get_mut(&ended.id) {
            for taken in running.takes.iter_mut().filter(|taken| taken.site == site) {
                taken.shown = true;
            }
        }
        let Some(finishing) = self.finishing.get_mut(&ended.id) else {
            return;
        };
        let peak = &mut finishing.run.peak;
        if site == Site::HERE {
            peak.here = peak.here.max(ended.peak);
        } else {
            peak.worker = peak.worker.max(ended.peak);
        }
        finishing.run.clean &= ended.clean;
        finishing.reported.push(site);
        finishing
            .unreported
            .retain(|unreported| *unreported != site);
        self.settle(ended.id);
    }

    /// Keeps what the query of the grant `id` held for its plan once it ended and each process
    /// it reached reported.
    fn settle(&mut self, id: u64) {
        let Some(finishing) = self.finishing.get(&id) else {
            return;
        };
        if !finishing.ended || !finishing.unreported.is_empty() {
            return;
        }
        if let Some(finishing) = self.finishing.remove(&id) {
            self.keep(finishing);
        }
    }

    /// Keeps at once, with what their processes reported so far, the queries of the plan of
    /// `keys` that ended.
    fn keep_ended(&mut self, keys: PlanKeys) {
        let ids: Vec<u64> = self
            .finishing
            .iter()
            .filter(|(_, finishing)| finishing.ended && finishing.keys == keys)
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            if let Some(finishing) = self.finishing.remove(&id) {
                self.keep(finishing);
            }
        }
    }

    /// Keeps what the query of `finishing` held for its plan. Where it ran
    /// but nothing reported what it held, here or on the workers, as a worker that does not
    /// report its memory, the plan keeps the need it had there: without one, nothing is kept, as
    /// a part that reported nothing did not hold nothing.
    fn keep(&mut self, finishing: Finishing) {
        if finishing.reported.is_empty() {
            return;
        }
        let unreported = |worker: bool| {
            finishing
                .unreported
                .iter()
                .any(|site| (*site != Site::HERE) == worker)
        };
        let reported = |worker: bool| {
            finishing
                .reported
                .iter()
                .any(|site| (*site != Site::HERE) == worker)
        };
        let here = unreported(false) || !reported(false);
        let worker =
            finishing.placement != PlacementKind::Local && (unreported(true) || !reported(true));
        let mut run = finishing.run;
        if here || worker {
            let Some((before, _)) = self.needs.need(finishing.keys) else {
                return;
            };
            if here {
                run.peak.here = run.peak.here.max(before.here);
            }
            if worker {
                run.peak.worker = run.peak.worker.max(before.worker);
            }
        }
        self.needs.record(finishing.keys, run);
        // Queries of the plan, or of its shape, that wait take what it needs now: those that
        // came before its first run ended would otherwise start with a need it disproved.
        let keys = finishing.keys;
        for waiter in self.waiting.values_mut() {
            if waiter.keys.exact != keys.exact && waiter.keys.shape != keys.shape {
                continue;
            }
            if let Some((need, _)) = self.needs.need(waiter.keys) {
                waiter.set_need(need);
            }
        }
    }
}

/// A query's place among those that wait for memory, given up if it stops waiting.
struct Waiting<'a> {
    admission: &'a MemoryAdmission,
    id: u64,
    priority: QueryPriority,
}

impl<'a> Waiting<'a> {
    fn new(
        admission: &'a MemoryAdmission,
        id: u64,
        query: Query,
        since: Instant,
        limits: Limits,
    ) -> Self {
        let mut waiter = Waiter {
            priority: query.priority,
            since,
            keys: query.keys,
            need: query.need,
            placement: query.placement,
            limits,
            head_start: Duration::ZERO,
            light: false,
        };
        waiter.set_need(query.need);
        admission.state().waiting.insert(id, waiter);
        MEMORY_ADMISSION.waiting[query.priority as usize].fetch_add(1, Ordering::Relaxed);
        Self {
            admission,
            id,
            priority: query.priority,
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        MEMORY_ADMISSION.waiting[self.priority as usize].fetch_sub(1, Ordering::Relaxed);
        if self.admission.state().waiting.remove(&self.id).is_some() {
            self.admission.changed.notify_waiters();
        }
    }
}

/// A query's grants, held while it runs: once dropped, what it held is kept for its plan as its
/// processes report it, if it [`Self::finished`] as a run that counts.
pub(crate) struct Admitted {
    admission: Arc<MemoryAdmission>,
    sites: Arc<dyn Sites>,
    id: u64,
    since: Instant,
    grants: QueryGrants,
    /// Whether what the query held is kept for its plan.
    counts: bool,
}

impl Admitted {
    /// Ends the query's grants; what it held is kept for its plan if it `counts`, as a query whose
    /// output ended or that failed for want of memory does.
    pub(crate) fn finished(mut self, counts: bool) {
        self.counts = counts;
    }

    /// When the query came to wait for memory, and its place among those that wait.
    pub(crate) fn arrival(&self) -> Arrival {
        Arrival {
            id: self.id,
            since: self.since,
        }
    }

    /// The grant of the query in this process, which its memory pool holds.
    #[cfg(test)]
    pub(crate) fn grant(&self) -> Grant {
        let bytes = self.grants.here.map_or(0, |grant| grant.bytes);
        Grant { id: self.id, bytes }
    }

    /// The grants of the query, here and on its workers.
    pub(crate) fn grants(&self) -> QueryGrants {
        self.grants
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        let mut state = self.admission.state();
        state.query_ended(self.sites.as_ref(), self.id, self.counts);
        state.take_ended(self.sites.as_ref());
        drop(state);
        self.admission.changed.notify_waiters();
    }
}

/// The upper bounds, in seconds, of the buckets of the times queries waited for memory.
pub const WAIT_BUCKETS: [f64; 10] = [0.001, 0.01, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0];

/// The times queries of one priority waited for memory.
pub struct WaitHistogram {
    /// The queries that waited at most each bound of [`WAIT_BUCKETS`] and more than the one
    /// before, and the queries that waited longer.
    pub buckets: [AtomicU64; WAIT_BUCKETS.len() + 1],
    pub micros: AtomicU64,
}

impl WaitHistogram {
    pub const fn new() -> Self {
        Self {
            buckets: [const { AtomicU64::new(0) }; WAIT_BUCKETS.len() + 1],
            micros: AtomicU64::new(0),
        }
    }

    /// Counts a query that waited `waited`.
    pub fn observe(&self, waited: Duration) {
        let seconds = waited.as_secs_f64();
        let bucket = WAIT_BUCKETS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(WAIT_BUCKETS.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        let micros = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
        self.micros.fetch_add(micros, Ordering::Relaxed);
    }
}

impl Default for WaitHistogram {
    fn default() -> Self {
        Self::new()
    }
}

/// Process counters of memory admission, reported at `/metrics`.
pub struct MemoryAdmissionCounters {
    /// How long queries waited for memory, interactive then background.
    pub waits: [WaitHistogram; 2],
    /// The queries whose needs came from each source: exact, shape, prior and small.
    pub needs: [AtomicU64; 4],
    /// The queries that wait for memory now, interactive then background.
    pub waiting: [AtomicU64; 2],
    /// The queries that started as the first to wait while no granted query ran.
    pub progress_starts: AtomicU64,
    /// The queries that started as the first to wait once they waited a minute.
    pub overdue_starts: AtomicU64,
}

impl MemoryAdmissionCounters {
    pub const fn new() -> Self {
        Self {
            waits: [WaitHistogram::new(), WaitHistogram::new()],
            needs: [const { AtomicU64::new(0) }; 4],
            waiting: [const { AtomicU64::new(0) }; 2],
            progress_starts: AtomicU64::new(0),
            overdue_starts: AtomicU64::new(0),
        }
    }

    /// The labels of the sources of needs, in the order of [`Self::needs`].
    pub fn need_sources() -> [&'static str; 4] {
        NeedSource::ALL.map(NeedSource::label)
    }
}

impl Default for MemoryAdmissionCounters {
    fn default() -> Self {
        Self::new()
    }
}

/// What memory admission did in this process.
pub static MEMORY_ADMISSION: MemoryAdmissionCounters = MemoryAdmissionCounters::new();
