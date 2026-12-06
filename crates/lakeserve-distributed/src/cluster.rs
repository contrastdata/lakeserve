//! The coordinator's view of its workers.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use datafusion::config::ConfigOptions;
use datafusion::physical_plan::fingerprint::Fingerprint;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_execution::reuse::build_savings_bytes;
use lakeserve_mesh::proto::{StageMetrics, StageObservations, WorkerRouting};
use lakeserve_mesh::{Coordinator, FrameKind, Membership, Mux, WorkerInfo};
use tokio::sync::watch;

use crate::analyze::StageMetricsReports;
use crate::key_outcomes::KeyOutcomes;
use crate::load::{Running, WorkerLoad};
use crate::options::{OptionChanges, changed_options, default_entries};
use crate::placements::Placements;
use crate::reports::Reports;
use crate::shedding::{Shares, Shedding};

/// The coordinator's handle on the cluster; cheap to clone.
#[derive(Clone)]
pub struct Cluster(Arc<State>);

struct State {
    coordinator: Coordinator,
    membership: watch::Receiver<Membership>,
    /// The session options at their defaults, which workers run a query with but for those its
    /// session changed.
    default_options: HashMap<String, String>,
    /// Distinguishes this process's query ids from those of an earlier coordinator, whose
    /// exchanges a worker may still hold.
    instance: String,
    next_query: AtomicU64,
    load: Arc<WorkerLoad>,
    /// Which workers shed, across this coordinator's queries.
    shedding: Shedding,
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
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let membership = self.0.membership.borrow();
        f.debug_struct("Cluster")
            .field("version", &membership.version)
            .field("workers", &membership.workers.len())
            .finish()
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
        Self(Arc::new(State {
            membership: coordinator.membership(),
            coordinator,
            default_options: default_entries(),
            instance: uuid::Uuid::new_v4().simple().to_string()[..12].to_string(),
            next_query: AtomicU64::new(1),
            load: Arc::default(),
            shedding: Shedding::default(),
            reports,
            metrics,
            placements,
            key_outcomes: KeyOutcomes::default(),
            reported_other_builds: AtomicU64::new(0),
        }))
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
        changed_options(options, &self.0.default_options)
    }

    /// The work this coordinator has running on each worker.
    pub(crate) fn load(&self) -> &Arc<WorkerLoad> {
        &self.0.load
    }

    /// The share each worker takes of work placed on the workers now, from how busy their CPUs
    /// last reported being, among the workers that run this coordinator's build.
    pub(crate) fn shares(&self) -> Shares {
        let fingerprint = crate::fingerprint::build_fingerprint();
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

    /// Starts a single-worker query on the first worker of `ranking` with room for it (see
    /// [`WorkerLoad::start_single`]), those that keep builds it needs first; with `load_aware`,
    /// a worker whose host stays much busier than the others' has room for fewer.
    pub(crate) fn start_single(
        &self,
        ranking: &[(String, u64)],
        builds: &[Vec<u8>],
        live: &[WorkerInfo],
        load_aware: bool,
    ) -> Option<(String, Running)> {
        let reports = if live.len() > 1
            && (load_aware || !builds.is_empty() || live.iter().any(|w| w.coordinators > 1))
        {
            self.0.coordinator.routing()
        } else {
            HashMap::new()
        };
        let now = Instant::now();
        let shares = load_aware.then(|| self.shares().of(live)).flatten();
        if builds.is_empty()
            || reports
                .values()
                .all(|report| report.routing.builds.is_empty())
        {
            return self.load().start_single(
                ranking.iter().map(|(id, _)| id),
                live,
                &reports,
                shares.as_deref(),
                now,
            );
        }
        let needed: std::collections::HashSet<_> = builds
            .iter()
            .filter_map(|bytes| Some(Fingerprint::from_bytes(bytes.as_slice().try_into().ok()?)))
            .collect();
        let mut ranked: Vec<_> = ranking.iter().collect();
        ranked.sort_by_cached_key(|(id, bytes)| {
            let saved = reports
                .get(id)
                .map_or(0, |r| saved_build_bytes(&r.routing, &needed));
            std::cmp::Reverse(u128::from(*bytes) + saved)
        });
        self.load().start_single(
            ranked.into_iter().map(|(id, _)| id),
            live,
            &reports,
            shares.as_deref(),
            now,
        )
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
        self.0.coordinator.worker(id)
    }

    /// A query id unique across this coordinator's lifetimes.
    pub(crate) fn next_query_id(&self) -> Arc<str> {
        let query = self.0.next_query.fetch_add(1, Ordering::Relaxed);
        Arc::from(format!("{}-{query}", self.0.instance))
    }
}

/// The equivalent scan bytes saved by this worker's confirmed, reusable builds.
fn saved_build_bytes(
    report: &WorkerRouting,
    needed: &std::collections::HashSet<Fingerprint>,
) -> u128 {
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
