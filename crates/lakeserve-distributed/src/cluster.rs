//! The coordinator's view of its workers.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use datafusion::config::ConfigOptions;
use datafusion::physical_plan::fingerprint::Fingerprint;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_common_datafusion::session::policy::Grant;
use lakeserve_execution::options::MadeOfOptions;
use lakeserve_execution::reuse::build_savings_bytes;
use lakeserve_mesh::proto::{
    EndedGrant, StageMetrics, StageObservations, WorkerMemory, WorkerRouting,
};
use lakeserve_mesh::{Coordinator, FrameKind, Membership, Mux, WorkerInfo};
use tokio::sync::watch;

use crate::analyze::StageMetricsReports;
use crate::key_outcomes::KeyOutcomes;
use crate::load::{Running, WorkerLoad};
use crate::locality::ReadLocality;
use crate::options::{OptionChanges, changed_options, default_entries};
use crate::placements::Placements;
use crate::reports::Reports;
use crate::shedding::{Shares, Shedding};
use crate::steer::Brokers;
use crate::task_times::{QueryLoad, Recent, TaskTimer, TaskTimes};

/// The coordinator's handle on the cluster; cheap to clone.
#[derive(Clone)]
pub struct Cluster(Arc<State>);

struct State {
    codecs: Arc<crate::ExecutionCodecs>,
    coordinator: Coordinator,
    membership: watch::Receiver<Membership>,
    /// The session options at their defaults, which workers run a query with but for those its
    /// session changed.
    default_options: HashMap<String, String>,
    /// The changes that make the options of recent queries.
    changed_options: MadeOfOptions<OptionChanges>,
    /// Distinguishes this process's query ids from those of an earlier coordinator, whose
    /// exchanges a worker may still hold.
    instance: String,
    next_query: AtomicU64,
    load: Arc<WorkerLoad>,
    /// Which workers shed, across this coordinator's queries.
    shedding: Shedding,
    /// The workers known to have read each file range.
    locality: ReadLocality,
    /// How long the tasks of this coordinator took on each worker lately.
    task_times: Arc<TaskTimes>,
    /// Whether each piece of work small enough for one worker was last spread.
    choices: std::sync::Mutex<Choices>,
    /// What the workers' stages observe, for the coordinator's history, if it keeps one.
    reports: Option<Arc<Reports>>,
    /// What the stages of queries that run for EXPLAIN ANALYZE measured.
    metrics: Arc<StageMetricsReports>,
    /// Where the cluster ran its queries.
    placements: Arc<Placements>,
    /// What the queries of the keys of group limits found that took their limits out.
    key_outcomes: KeyOutcomes,
    /// The last membership version whose workers of another build were reported.
    reported_other_builds: AtomicU64,
    /// The grants of this coordinator's queries that went to workers, by grant.
    sent_grants: Mutex<BTreeMap<u64, SentGrant>>,
    /// The steered scans of this coordinator's queries, whose workers ask it for pieces.
    brokers: Arc<Brokers>,
    /// The weights by which the workers own exchanges' partitions, for tests, in place of their
    /// cores and shares.
    #[cfg(test)]
    owner_weights: Mutex<Option<Vec<f64>>>,
}

/// Where a grant of a query went.
#[derive(Debug, Default)]
struct SentGrant {
    /// The workers that report their memory and that it was sent to.
    workers: BTreeSet<String>,
}

/// The grants whose workers the coordinator keeps; the oldest are forgotten first.
const KEPT_GRANTS: usize = 4096;

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let membership = self.0.membership.borrow();
        f.debug_struct("Cluster")
            .field("version", &membership.version)
            .field("workers", &membership.workers.len())
            .finish()
    }
}

/// Placement history is shared by queries that read the same data. Their CPU costs
/// can differ, so keep them separately by the operations on that data.
#[derive(Default, Debug)]
struct Choices {
    placements: HashMap<u64, crate::planner::Memory>,
    executions: HashMap<u64, crate::planner::History>,
    queries: QueryLoad,
}

const MAX_CHOICES: usize = 1 << 16;

/// Held through execution, including a rerun after losing a worker.
pub(crate) struct RunningQuery(Cluster);

impl Drop for RunningQuery {
    fn drop(&mut self) {
        self.0.choices().queries.finish(Instant::now());
    }
}

impl Cluster {
    /// The cluster of `coordinator`'s workers.
    pub fn new(coordinator: Coordinator) -> Self {
        Self::with_history(coordinator, None, Arc::default())
    }

    /// The cluster of `coordinator`'s workers, whose stages report what they observe to
    /// `history` if given, and which counts in `placements` where it runs its queries.
    pub fn with_history(
        coordinator: Coordinator,
        history: Option<Arc<CardinalityHistory>>,
        placements: Arc<Placements>,
    ) -> Self {
        Self::with_codecs(coordinator, history, placements, Arc::default())
    }

    /// As [`Self::with_history`], with additional execution codecs shared with workers.
    pub fn with_codecs(
        coordinator: Coordinator,
        history: Option<Arc<CardinalityHistory>>,
        placements: Arc<Placements>,
        codecs: Arc<crate::ExecutionCodecs>,
    ) -> Self {
        let reports = history.map(|history| Arc::new(Reports::new(history)));
        let metrics = Arc::new(StageMetricsReports::default());
        {
            let (reports, metrics) = (reports.clone(), Arc::clone(&metrics));
            coordinator.on_reports(Arc::new(move |worker, frame| match frame.kind {
                FrameKind::Observations => {
                    let Some(reports) = &reports else {
                        return;
                    };
                    match frame.decode_message::<StageObservations>() {
                        Ok(report) => reports.receive(report),
                        Err(e) => log::debug!("ignoring a report from worker {worker}: {e}"),
                    }
                }
                FrameKind::StageMetrics => match frame.decode_message::<StageMetrics>() {
                    Ok(report) => metrics.receive(worker, report),
                    Err(e) => log::debug!("ignoring stage metrics from worker {worker}: {e}"),
                },
                _ => {}
            }));
        }
        let brokers = Arc::new(Brokers::default());
        coordinator.on_requests(brokers.sink());
        Self(Arc::new(State {
            codecs,
            membership: coordinator.membership(),
            coordinator,
            default_options: default_entries(),
            changed_options: MadeOfOptions::new(),
            instance: uuid::Uuid::new_v4().simple().to_string()[..12].to_string(),
            next_query: AtomicU64::new(1),
            load: Arc::default(),
            shedding: Shedding::default(),
            locality: ReadLocality::default(),
            task_times: Arc::default(),
            choices: std::sync::Mutex::default(),
            reports,
            metrics,
            placements,
            key_outcomes: KeyOutcomes::default(),
            reported_other_builds: AtomicU64::new(0),
            sent_grants: Mutex::default(),
            brokers,
            #[cfg(test)]
            owner_weights: Mutex::default(),
        }))
    }

    /// Has the workers own exchanges' partitions by `weights`, in their order, for tests.
    #[cfg(test)]
    pub(crate) fn weigh_owners(&self, weights: Vec<f64>) {
        *self
            .0
            .owner_weights
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(weights);
    }

    #[cfg(test)]
    pub(crate) fn owner_weights(&self) -> Option<Vec<f64>> {
        self.0
            .owner_weights
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The steered scans of this coordinator's queries.
    pub(crate) fn brokers(&self) -> &Arc<Brokers> {
        &self.0.brokers
    }

    /// Where the cluster ran its queries.
    pub fn placements(&self) -> &Placements {
        &self.0.placements
    }

    /// What the workers' stages report of their rows, if the coordinator keeps a history.
    pub(crate) fn reports(&self) -> Option<&Arc<Reports>> {
        self.0.reports.as_ref()
    }

    /// What the queries of the keys of group limits found that took their limits out.
    pub(crate) fn key_outcomes(&self) -> &KeyOutcomes {
        &self.0.key_outcomes
    }

    /// What the stages of queries that run for EXPLAIN ANALYZE measured.
    pub(crate) fn stage_metrics(&self) -> &Arc<StageMetricsReports> {
        &self.0.metrics
    }

    /// The changes from the default session options that make `options`.
    pub(crate) fn changed_options(&self, options: &ConfigOptions) -> OptionChanges {
        self.0.changed_options.get(options, |options| {
            changed_options(options, &self.0.default_options)
        })
    }

    /// The work this coordinator has running on each worker.
    pub(crate) fn load(&self) -> &Arc<WorkerLoad> {
        &self.0.load
    }

    /// The workers known to have read each file range.
    pub(crate) fn locality(&self) -> &ReadLocality {
        &self.0.locality
    }

    /// Counts a task as running on `worker` until the returned timer finishes or drops.
    pub(crate) fn start_task(&self, worker: &str) -> TaskTimer {
        self.0.task_times.start(worker, self.others_running(worker))
    }

    /// Records that the task of `timer` finished now, estimated to take `expected` seconds on an
    /// idle worker, if it was. Returns whether other coordinators left the worker idle.
    pub(crate) fn finish_task(&self, timer: TaskTimer, expected: Option<f64>) -> bool {
        let others = self.others_running(timer.worker());
        timer.finish(expected, others)
    }

    /// The tasks that other coordinators run on `worker`, as its last report gave them; none if
    /// it serves this coordinator alone.
    fn others_running(&self, worker: &str) -> f64 {
        let workers = self.workers();
        let Some(info) = workers
            .iter()
            .find(|info| info.id == worker && info.coordinators > 1)
        else {
            return 0.0;
        };
        let reports = self.0.coordinator.routing();
        reports.get(worker).map_or(0.0, |report| {
            tasks_of_others(report.routing.other_running, info)
        })
    }

    /// What the latest tasks on each of `workers` show of its load; on a worker that serves
    /// several coordinators, with the others' work as its last report gave it, a task of theirs
    /// counted as all of the worker's cores and a whole query as one.
    pub(crate) fn recent(&self, workers: &[WorkerInfo]) -> Vec<Recent> {
        let reports = if workers.iter().any(|w| w.coordinators > 1) {
            self.0.coordinator.routing()
        } else {
            HashMap::new()
        };
        workers
            .iter()
            .map(|worker| {
                let others = reports.get(&worker.id).map_or(0.0, |report| {
                    tasks_of_others(report.routing.other_running, worker)
                });
                let mut recent = self.0.task_times.recent(&worker.id);
                recent.jobs += others;
                recent.running += others;
                recent
            })
            .collect()
    }

    fn choices(&self) -> std::sync::MutexGuard<'_, Choices> {
        self.0
            .choices
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn start_query(&self) -> RunningQuery {
        self.choices().queries.start();
        RunningQuery(self.clone())
    }

    pub(crate) fn quiet(&self, counted: bool) -> bool {
        self.choices().queries.quiet(counted, Instant::now())
    }

    pub(crate) fn previous_choice(
        &self,
        key: u64,
        work: Option<u64>,
    ) -> (
        Option<crate::planner::Memory>,
        Option<crate::planner::History>,
    ) {
        let choices = self.choices();
        (
            choices.placements.get(&key).copied(),
            work.and_then(|work| choices.executions.get(&work).copied()),
        )
    }

    pub(crate) fn remember_choice(
        &self,
        key: u64,
        measured: Option<u64>,
        memory: crate::planner::Memory,
    ) {
        let mut choices = self.choices();
        if let Some(work) = measured {
            if let Some(history) = choices.executions.get_mut(&work) {
                history.placement = memory;
            }
            return;
        }
        let placements = &mut choices.placements;
        if placements.len() >= MAX_CHOICES {
            placements.clear();
        }
        placements.insert(key, memory);
    }

    pub(crate) fn observe_work(&self, key: u64, sample: lakeserve_mesh::proto::TaskCost) {
        let mut choices = self.choices();
        let now = Instant::now();
        // A query that arrived later may already have finished.
        if !choices.queries.quiet(true, now) {
            return;
        }
        let executions = &mut choices.executions;
        if executions.len() >= MAX_CHOICES {
            executions.clear();
        }
        let history = crate::planner::History::observe(executions.get(&key).copied(), sample, now);
        executions.insert(key, history);
    }

    pub(crate) fn routing(&self) -> HashMap<String, lakeserve_mesh::RoutingReport> {
        self.0.coordinator.routing()
    }

    /// The share each worker takes of work placed on the workers now, from how busy their CPUs
    /// last reported being, among the workers that run this coordinator's build.
    pub(crate) fn shares(&self) -> Shares {
        let fingerprint = self.codecs().fingerprint();
        let members: Vec<WorkerInfo> = self
            .membership()
            .workers
            .iter()
            .filter(|w| w.build_fingerprint == fingerprint)
            .cloned()
            .collect();
        self.0
            .shedding
            .shares(&members, &self.0.coordinator.routing(), Instant::now())
    }

    /// Picks the worker of a single-worker query, ranked by `ranking` and the bytes its cached
    /// `builds` save on each worker, and counts the query on it: see
    /// [`WorkerLoad::start_single`]. A query admitted with `grant` on its worker goes first to the
    /// workers whose memory, as they last reported it, has room for the grant, ranked as they
    /// are: one that would spill elsewhere loses more than its cached data saves. With
    /// `load_aware`, a worker that sheds for work the running counts do not see, as other
    /// programs', has room for fewer ([`Shares::uncounted`]).
    ///
    /// [`Shares::uncounted`]: crate::shedding::Shares::uncounted
    pub(crate) fn start_single(
        &self,
        ranking: &[(String, u64)],
        builds: &[Vec<u8>],
        live: &[WorkerInfo],
        grant: Option<Grant>,
        load_aware: bool,
    ) -> Option<(String, Running)> {
        let roomy = grant.map_or_else(HashSet::new, |grant| self.with_room_for(grant));
        let reports = if live.len() > 1
            && (load_aware || !builds.is_empty() || live.iter().any(|w| w.coordinators > 1))
        {
            self.0.coordinator.routing()
        } else {
            HashMap::new()
        };
        let now = Instant::now();
        let shares = load_aware.then(|| self.shares().uncounted(live)).flatten();
        let mut ranked: Vec<_> = ranking.iter().collect();
        if builds.is_empty()
            || reports
                .values()
                .all(|report| report.routing.builds.is_empty())
        {
            ranked.sort_by_key(|(id, _)| !roomy.contains(id));
        } else {
            let needed: HashSet<_> = builds
                .iter()
                .filter_map(|bytes| {
                    Some(Fingerprint::from_bytes(bytes.as_slice().try_into().ok()?))
                })
                .collect();
            ranked.sort_by_cached_key(|(id, bytes)| {
                let saved = reports
                    .get(id)
                    .map_or(0, |r| saved_build_bytes(&r.routing, &needed));
                (
                    !roomy.contains(id),
                    std::cmp::Reverse(u128::from(*bytes) + saved),
                )
            });
        }
        self.load().start_single(
            ranked.into_iter().map(|(id, _)| id),
            live,
            &reports,
            shares.as_deref(),
            now,
        )
    }

    /// The live workers whose free memory, as they last reported it, holds `grant`.
    fn with_room_for(&self, grant: Grant) -> HashSet<String> {
        self.worker_memory()
            .into_iter()
            .filter(|(_, memory)| memory.free >= grant.bytes)
            .map(|(id, _)| id)
            .collect()
    }

    /// What the live workers that report their memory and have a budget last reported of it, by
    /// worker, unless the report is a few seconds old.
    pub(crate) fn worker_memory(&self) -> Vec<(String, WorkerMemory)> {
        let reports = self.0.coordinator.routing();
        self.workers()
            .iter()
            .filter_map(|worker| {
                let memory = reports.get(&worker.id)?.routing.memory.as_ref()?;
                (memory.budget > 0).then(|| (worker.id.clone(), memory.clone()))
            })
            .collect()
    }

    /// The grants of this coordinator's queries that ended on the workers since this was last
    /// asked, oldest first, with the worker of each.
    pub(crate) fn take_ended_grants(&self) -> Vec<(String, EndedGrant)> {
        self.0.coordinator.take_ended_grants()
    }

    fn sent_grants(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, SentGrant>> {
        self.0
            .sent_grants
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Where the grant `id` went, kept until [`Self::reached`] is asked.
    fn sent_grant(sent: &mut BTreeMap<u64, SentGrant>, id: u64) -> &mut SentGrant {
        if !sent.contains_key(&id) {
            while sent.len() >= KEPT_GRANTS {
                sent.pop_first();
            }
        }
        sent.entry(id).or_default()
    }

    /// Notes that the grant `id` was sent to `worker`. A worker that reports its memory, or that
    /// registered a budget for its queries and so reports its memory from its first
    /// heartbeat, will report what the query held: it counts as reached by the grant
    /// until [`Self::reached`] is asked. One that does not is never waited for.
    pub(crate) fn grant_sent(&self, worker: &str, id: u64) {
        let reports = self.0.coordinator.routing();
        let reports_memory = reports
            .get(worker)
            .and_then(|report| report.routing.memory.as_ref())
            .is_some_and(|memory| memory.budget > 0)
            || self
                .workers()
                .iter()
                .any(|live| live.id == worker && live.memory_limit.is_some());
        if reports_memory {
            let mut sent = self.sent_grants();
            Self::sent_grant(&mut sent, id)
                .workers
                .insert(worker.to_string());
        }
    }

    /// The live workers that report their memory that the grant `id` was sent to, which it is
    /// forgotten for.
    pub(crate) fn reached(&self, id: u64) -> Vec<String> {
        let sent = self.sent_grants().remove(&id).unwrap_or_default();
        let live = self.workers();
        sent.workers
            .into_iter()
            .filter(|worker| live.iter().any(|live| &live.id == worker))
            .collect()
    }

    pub(crate) fn compression(&self) -> lakeserve_mesh::MeshCompression {
        self.0.coordinator.compression
    }

    pub(crate) fn codecs(&self) -> &Arc<crate::ExecutionCodecs> {
        &self.0.codecs
    }

    /// The live workers.
    pub(crate) fn workers(&self) -> Arc<[WorkerInfo]> {
        Arc::clone(&self.0.membership.borrow().workers)
    }

    /// The live workers and the version of the membership they belong to.
    pub(crate) fn membership(&self) -> Membership {
        self.0.membership.borrow().clone()
    }

    /// Whether the workers of another build at membership `version` are yet to be reported, which
    /// is true once per version and never for a version older than one reported.
    pub(crate) fn report_other_builds(&self, version: u64) -> bool {
        self.0
            .reported_other_builds
            .fetch_max(version, Ordering::Relaxed)
            < version
    }

    /// The version of the membership, which changes when a worker joins or leaves.
    pub(crate) fn membership_version(&self) -> u64 {
        self.0.membership.borrow().version
    }

    /// Waits, at most `timeout`, for the membership to change from `version`.
    pub(crate) async fn wait_for_membership_change(&self, version: u64, timeout: Duration) {
        let mut membership = self.0.membership.clone();
        let _ = tokio::time::timeout(timeout, membership.wait_for(|m| m.version != version)).await;
    }

    /// The connection to a live worker.
    pub(crate) fn worker(&self, id: &str) -> Option<Mux> {
        self.0
            .coordinator
            .compatible_worker(id, self.codecs().fingerprint())
    }

    /// A query id unique across this coordinator's lifetimes.
    pub(crate) fn next_query_id(&self) -> Arc<str> {
        let query = self.0.next_query.fetch_add(1, Ordering::Relaxed);
        Arc::from(format!("{}-{query}", self.0.instance))
    }
}

/// The equivalent scan bytes saved by this worker's confirmed, reusable builds.
fn saved_build_bytes(report: &WorkerRouting, needed: &HashSet<Fingerprint>) -> u128 {
    report
        .builds
        .iter()
        .filter_map(|build| {
            let key = Fingerprint::from_bytes(build.key.as_slice().try_into().ok()?);
            needed.contains(&key).then(|| {
                build_savings_bytes(
                    Duration::from_micros(build.build_micros),
                    build.resident_bytes,
                )
            })
        })
        .sum()
}

/// The tasks of other coordinators on `worker` that it reports as `running`, where a task of theirs
/// counts as all of the worker's cores and a whole query as one.
fn tasks_of_others(running: u32, worker: &WorkerInfo) -> f64 {
    (running as usize).div_ceil(worker.cores.max(1) as usize) as f64
}

#[cfg(test)]
mod tests {
    use lakeserve_mesh::proto::CachedBuild;

    use super::*;

    #[test]
    fn only_the_requested_resident_tables_contribute_their_saved_time() {
        let key = |byte| Fingerprint::from_bytes([byte; 16]);
        let report = WorkerRouting {
            builds: vec![
                CachedBuild {
                    key: vec![1; 16],
                    build_micros: 250_000,
                    resident_bytes: 1 << 20,
                },
                CachedBuild {
                    key: vec![2; 16],
                    build_micros: 1,
                    resident_bytes: 100 << 20,
                },
                CachedBuild {
                    key: vec![3; 16],
                    build_micros: 250_000,
                    resident_bytes: 1 << 20,
                },
                CachedBuild {
                    key: vec![1; 4],
                    build_micros: u64::MAX,
                    resident_bytes: u64::MAX,
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            saved_build_bytes(&report, &[key(1), key(3)].into()),
            64 << 20
        );
        assert_eq!(saved_build_bytes(&report, &[key(2)].into()), 100 << 20);
        assert_eq!(saved_build_bytes(&report, &[key(4)].into()), 0);
    }
}
