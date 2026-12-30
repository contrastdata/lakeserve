//! Turning stage plans into the tasks of their gathers: what each worker runs, encoded.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::{Partitioning, PhysicalExpr, PhysicalExprRef};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::fingerprint::{
    Fingerprint, Fingerprinter, PlanFingerprint, PlanFingerprints,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use lakeserve_common_datafusion::scan::parquet_scan;
use lakeserve_common_datafusion::session::topology::Role;
use lakeserve_common_datafusion::utils::plan::node_id;
use lakeserve_mesh::proto::{
    HistoryRead, OwnedRange, Peer, RuntimeFilterBuild, RuntimeFilterUse, ShuffleInput, ShuffleStage,
};

use super::placement::planned_files;
use super::qualify::{ExtensionScan, PartitionedScan};
use super::runtime_filters::{
    PlannedFilter, ScanFilters, keyed_scans, rows_read, runtime_filters, scan_tables, size_filters,
};
use super::split::owned_ranges;
use super::write::{resize_leaf_writer, size_writer_assignments, writer_partitions};
use super::{Reason, StagePlanner, WhyNot};
use crate::extension::{BUILTINS, ExecutionCodecs};
use crate::gather::{GatherExec, GatherMode, Placement, StageTask};
use crate::locality::RangeRead;
use crate::ownership::Ownership;
use crate::proto::{
    RemoteExecutionCodec, encode_remote_physical_expr, encode_remote_physical_plan,
};
use crate::reports::{UNKNOWN_REDUCTION, history_read};
use crate::scan_predicates::FilteredScan;
use crate::shared_build::{SharedRows, with_shared_references};
use crate::stage_input::{StageInputExec, exchanged, share_of};
use crate::steer::TaskSteering;

/// How a subtree runs on the workers, so that the union of their outputs is its output.
pub(super) enum StagePlan<'a> {
    /// Where its partitioned scans' splits are.
    Leaf {
        plan: &'a Arc<dyn ExecutionPlan>,
        partitioned: Vec<PartitionedScan<'a>>,
    },
    /// On workers assigned complete partitions from a single provider.
    Extension {
        plan: &'a Arc<dyn ExecutionPlan>,
        scans: Vec<ExtensionScan<'a>>,
    },
    /// On every worker, over the partitions of its exchanges that the worker owns.
    Intermediate {
        plan: &'a Arc<dyn ExecutionPlan>,
        inputs: Vec<PlannedExchange<'a>>,
        partitions: usize,
    },
}

impl<'a> StagePlan<'a> {
    fn plan(&self) -> &'a Arc<dyn ExecutionPlan> {
        match self {
            Self::Leaf { plan, .. }
            | Self::Extension { plan, .. }
            | Self::Intermediate { plan, .. } => plan,
        }
    }

    fn inputs(&self) -> &[PlannedExchange<'a>] {
        match self {
            Self::Intermediate { inputs, .. } => inputs,
            _ => &[],
        }
    }
}

/// A hash repartition of an intermediate stage, run as an exchange between workers.
pub(super) struct PlannedExchange<'a> {
    pub(super) id: u32,
    /// The estimated rows of the exchange's input.
    pub(super) rows: Option<usize>,
    /// The repartition node in the stage's plan.
    pub(super) node: usize,
    pub(super) hash_exprs: &'a [PhysicalExprRef],
    pub(super) schema: SchemaRef,
    pub(super) input: StagePlan<'a>,
}

/// The stages that feed a query's exchanges.
struct Producers {
    /// The stages each worker runs.
    by_worker: Vec<Vec<ShuffleStage>>,
    /// The shared builds those stages read.
    builds_by_worker: Vec<Vec<Arc<SharedRows>>>,
    /// The steered scans of those stages, by the stage of each.
    steering_by_worker: Vec<Vec<TaskSteering>>,
    /// The workers that produce each exchange.
    by_exchange: BTreeMap<u32, Vec<usize>>,
    /// What the stages each worker runs read of file ranges.
    reads_by_worker: Vec<Vec<RangeRead>>,
    /// The ranges those stages read that other workers own, with their owners.
    owned_by_worker: Vec<Vec<OwnedRange>>,
    /// The owners of each exchange's partitions.
    ownerships: BTreeMap<u32, Ownership>,
}

impl Producers {
    /// Nothing produced yet, for `workers` workers.
    fn for_workers(workers: usize) -> Self {
        Self {
            by_worker: vec![vec![]; workers],
            builds_by_worker: vec![vec![]; workers],
            steering_by_worker: vec![vec![]; workers],
            by_exchange: BTreeMap::new(),
            reads_by_worker: vec![vec![]; workers],
            owned_by_worker: vec![vec![]; workers],
            ownerships: BTreeMap::new(),
        }
    }
}

impl StagePlanner<'_> {
    /// A split using shared file pages does not put them in another worker's
    /// block cache. Recording that affinity would make unrelated scans reuse
    /// an idle-only choice even after CPU learning stops under load.
    pub(super) fn shared_pages(&self, node: usize) -> bool {
        self.single_scan
            .borrow()
            .as_ref()
            .is_some_and(|saved| saved.shared_pages && saved.scan_node == Some(node))
    }

    /// A task owns complete provider units. It can retry that same plan on another
    /// compatible worker, but file steering may never move pieces of a unit.
    pub(super) fn extension_gather(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        scans: &[ExtensionScan<'_>],
        gather: GatherMode,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let mut tasks = Vec::new();
        for assignment in self.place_extension(plan, scans)? {
            let stage = gather.on_worker(assignment.plan);
            let file_tables = self.file_tables(&stage);
            let Some(encoded) = self.encode_stage(stage, &HashSet::new())? else {
                self.refuse(WhyNot::of(Reason::Unencodable));
                return Ok(None);
            };
            let placement = Placement::Fixed {
                worker: self.workers[assignment.worker].id.clone(),
                fallbacks: self.worker_ids(&assignment.fallbacks),
            };
            tasks.push(StageTask {
                splits: assignment.units,
                bytes: assignment.bytes,
                observe: self.observes(&file_tables, false),
                file_tables,
                shared_builds: encoded.builds,
                routing_builds: encoded.routing_builds,
                ..StageTask::new(Role::WorkerStage, placement, encoded.plan)
            });
        }
        let gather = GatherExec::try_new(Arc::clone(&self.query), Arc::clone(plan), gather, tasks)?
            .with_fingerprint(self.fingerprint_of(plan)?.map(of_node));
        Ok(Some(Arc::new(gather)))
    }

    /// The gather of a leaf stage placed where its scans' splits are; `None` if it cannot be
    /// encoded.
    pub(super) fn leaf_gather(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        partitioned: &[PartitionedScan<'_>],
        gather: GatherMode,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let urls: BTreeMap<usize, &str> = partitioned
            .iter()
            .map(|scan| (scan.node, scan.config.object_store_url.as_str()))
            .collect();
        let mut tasks = vec![];
        let writers = writer_partitions(plan)?;
        let assignments = self.place_leaf(partitioned, writers.is_some());
        let assignments = match writers {
            Some(writers) => size_writer_assignments(assignments, writers)
                .into_iter()
                .map(|(assignment, count)| (assignment, Some(count)))
                .collect(),
            None => assignments
                .into_iter()
                .map(|assignment| (assignment, None))
                .collect::<Vec<_>>(),
        };
        // What planning read of each task's files, its size and its estimate, before steering
        // holds back a tail of them, which may come back to the task.
        let sized: Vec<_> = assignments
            .iter()
            .map(|(assignment, _)| Sized {
                planned_files: planned_files(assignment.files(&urls)),
                expected: assignment.expected,
                splits: assignment.split_count(),
                bytes: assignment.bytes(),
            })
            .collect();
        let (mut assignments, writers): (Vec<_>, Vec<_>) = assignments.into_iter().unzip();
        let steering = self.steer_leaf(plan, partitioned, &mut assignments)?;
        let shared_pages = matches!(partitioned, [scan] if self.shared_pages(scan.node));
        let steered = steering.marks.into_iter().zip(steering.tasks);
        for (((assignment, writers), sized), (marks, steering)) in
            assignments.into_iter().zip(writers).zip(sized).zip(steered)
        {
            let Sized {
                planned_files,
                expected,
                splits,
                bytes,
            } = sized;
            let placement = Placement::Fixed {
                worker: self.workers[assignment.worker].id.clone(),
                // A rerun reads what the task held when its worker was lost, as the coordinator's
                // ledger of its steered scans holds it.
                fallbacks: self.worker_ids(&assignment.fallbacks),
            };
            let worker = assignment.worker;
            // The ranges the task reads from the start; those of its tail are recorded as read by
            // the worker that is given them.
            let reads = if shared_pages {
                Arc::from([])
            } else {
                assignment.reads()
            };
            let stage = self.with_steered_splits(plan, partitioned, assignment, &marks)?;
            let owned_ranges = self.owned_ranges(&stage, Some(worker));
            let stage = match writers {
                Some(writers) => resize_leaf_writer(stage, writers)?,
                None => stage,
            };
            let stage = gather.on_worker(stage);
            let file_tables = self.file_tables(&stage);
            let Some(encoded) = self.encode_stage(stage, &HashSet::new())? else {
                self.refuse(WhyNot::of(Reason::Unencodable));
                return Ok(None);
            };
            tasks.push(StageTask {
                splits,
                bytes,
                planned_files,
                observe: self.observes(&file_tables, false),
                file_tables,
                shared_builds: encoded.builds,
                routing_builds: encoded.routing_builds,
                reads,
                expected,
                owned_ranges: owned_ranges.into(),
                steering,
                ..StageTask::new(Role::WorkerStage, placement, encoded.plan)
            });
        }
        log::debug!(
            "query {}: a leaf stage's bytes by worker: {:?}",
            self.query.id,
            tasks
                .iter()
                .map(|task| match &task.placement {
                    Placement::Fixed { worker, .. } => (worker.as_str(), task.bytes),
                    Placement::Balanced { .. } => ("any", task.bytes),
                })
                .collect::<Vec<_>>()
        );
        // Where to reach the owners of the ranges the tasks read from their caches, those of
        // their plans and those they are given as they run.
        let peers = match tasks.iter().any(|task| {
            !task.owned_ranges.is_empty()
                || (task.steering.iter()).any(|steered| steered.broker.tells_owners())
        }) {
            true => self.peers(),
            false => vec![],
        };
        let gather = GatherExec::try_new(Arc::clone(&self.query), Arc::clone(plan), gather, tasks)?
            .with_peers(peers)
            .with_fingerprint(self.fingerprint_of(plan)?.map(of_node));
        Ok(Some(Arc::new(gather)))
    }

    /// The ranges that the scans of `plan` read, with the workers that own them, those of the
    /// worker `except` left out, for the worker that runs it to read the rest from their owners'
    /// caches; none unless the session reads peers' caches.
    pub(super) fn owned_ranges(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        except: Option<usize>,
    ) -> Vec<OwnedRange> {
        match self.options.peer_cache_reads
            && self.workers.len() > 1
            && super::split::serve_peers(self.workers)
        {
            true => owned_ranges(plan, self.workers, except, self.query.cluster.locality()),
            false => vec![],
        }
    }

    /// The [`stage_fingerprint`] of `plan` with those of the nodes under it, for a session that
    /// reuses what the parts of its plans compute.
    pub(super) fn fingerprint_of(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<PlanFingerprint>> {
        self.reuse
            .map(|fingerprints| stage_fingerprint(plan, fingerprints, self.query.cluster.codecs()))
            .transpose()
    }

    /// The gather of an intermediate stage on every worker, each of which runs the stages that
    /// feed its exchanges and the stage over the exchange partitions it owns; `None` if a stage
    /// cannot be encoded.
    pub(super) fn intermediate_gather(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        inputs: &[PlannedExchange<'_>],
        partitions: usize,
        gather: GatherMode,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let owners = self.workers.len();
        let mut producers = Producers::for_workers(owners);
        let ownership = self.ownership(partitions, writer_partitions(plan)?.is_some());
        let mut filters = runtime_filters(plan, inputs, 0, self.scan_filters(), &self.estimates)?;
        if !self.collect_producers(inputs, &ownership, &mut producers, &mut filters)? {
            return Ok(None);
        }
        if !self.options.enable_runtime_filters {
            filters.clear();
        }
        let Producers {
            by_worker,
            builds_by_worker,
            steering_by_worker,
            by_exchange,
            reads_by_worker,
            owned_by_worker,
            ownerships,
        } = producers;
        let max_bytes = self.options.runtime_filter_max_size;
        size_filters(
            &mut filters,
            &by_exchange,
            owners,
            max_bytes,
            &self.query.id,
        );
        let producer_ids: BTreeMap<u32, Vec<String>> = by_exchange
            .iter()
            .map(|(&exchange, workers)| (exchange, self.worker_ids(workers)))
            .collect();
        // One walk of the stage tells its rows apart, and those of the exchanges under it.
        let of_stage = self.fingerprint_of(plan)?;
        let mut fingerprints = BTreeMap::new();
        if let (Some(of_query), Some(of_stage)) = (self.reuse, &of_stage) {
            exchange_fingerprints(
                plan,
                of_stage,
                inputs,
                of_query,
                self.query.cluster.codecs(),
                &mut fingerprints,
            )?;
        }
        let mut histories = BTreeMap::new();
        if self.query.cluster.reports().is_some() {
            history_reads(inputs, &filters, &mut histories);
        }
        let read = Read {
            producers: &producer_ids,
            ownerships: &ownerships,
            fingerprints: &fingerprints,
            filters: if self.reuse.is_some() { &filters } else { &[] },
            histories: &histories,
        };
        let mut tasks = vec![];
        let workers = by_worker
            .into_iter()
            .zip(builds_by_worker)
            .zip(reads_by_worker)
            .zip(owned_by_worker)
            .zip(steering_by_worker);
        for (index, ((((stages, mut builds), reads), mut owned), steering)) in workers.enumerate() {
            let stage = gather.on_worker(self.bind_stage_inputs(plan, inputs, index, &ownership)?);
            owned.extend(self.owned_ranges(&stage, Some(index)));
            // The table versions of the stage's own scans, as a build side's, for what it
            // observes; not their identities, which reuse would read (see `file_tables`).
            let file_tables = match self.query.cluster.reports() {
                Some(_) => crate::reports::file_tables(&stage, false),
                None => vec![],
            };
            let Some(encoded) = self.encode_stage(stage, &HashSet::new())? else {
                self.refuse(WhyNot::of(Reason::Unencodable));
                return Ok(None);
            };
            for build in encoded.builds {
                if !builds.iter().any(|known| known.id == build.id) {
                    builds.push(build);
                }
            }
            let (filter_builds, filter_uses) = task_filters(
                &filters,
                index,
                owners,
                &by_exchange,
                &producer_ids,
                &ownerships,
            );
            // Rows streamed through an exchange cannot be read again: no task of a query with
            // exchanges reruns on its own.
            let placement = Placement::Fixed {
                worker: self.workers[index].id.clone(),
                fallbacks: vec![],
            };
            tasks.push(StageTask {
                producers: stages,
                shared_builds: builds,
                inputs: read.inputs(index),
                observe: self.observes(&file_tables, true),
                file_tables,
                filter_builds,
                filter_uses,
                routing_builds: encoded.routing_builds,
                reads: reads.into(),
                owned_ranges: owned.into(),
                steering,
                ..StageTask::new(Role::WorkerStage, placement, encoded.plan)
            });
        }
        let gather = GatherExec::try_new(Arc::clone(&self.query), Arc::clone(plan), gather, tasks)?
            .with_peers(self.peers())
            .with_fingerprint(of_stage.map(of_node));
        Ok(Some(Arc::new(gather)))
    }

    /// Which runtime filters the producers of this query's stages apply in their scans.
    fn scan_filters(&self) -> ScanFilters {
        ScanFilters {
            wait_ms: self.options.runtime_filter_scan_wait_ms,
            max_rows: self.options.runtime_filter_scan_max_rows,
            partitioned_wait_ms: self.options.runtime_filter_scan_partitioned_wait_ms,
            partitioned_max_rows: self.options.runtime_filter_scan_partitioned_max_rows,
            summary_wait_ms: self.options.runtime_filter_scan_summary_wait_ms,
            summaries: self.summaries,
            owners: self.workers.len(),
            inject: self.options.runtime_filter_scan_inject,
        }
    }

    pub(super) fn peers(&self) -> Vec<Peer> {
        self.workers
            .iter()
            .map(|w| Peer {
                worker_id: w.id.clone(),
                address: w.address.clone(),
            })
            .collect()
    }

    /// Adds the stages that feed `inputs` to the workers that run them, recursively, with their
    /// runtime filters; `false` if one cannot be encoded.
    fn collect_producers(
        &self,
        inputs: &[PlannedExchange<'_>],
        ownership: &Ownership,
        producers: &mut Producers,
        filters: &mut Vec<PlannedFilter>,
    ) -> Result<bool> {
        let partitions = ownership.partitions();
        for exchange in inputs {
            producers.ownerships.insert(exchange.id, ownership.clone());
            let Some(hash_exprs) = exchange
                .hash_exprs
                .iter()
                .map(|e| encode_remote_physical_expr(&RemoteExecutionCodec, e).ok())
                .collect::<Option<Vec<_>>>()
            else {
                self.refuse(WhyNot::of(Reason::Unencodable));
                return Ok(false);
            };
            // The dynamic filters of the joins whose runtime filters the producers apply in their
            // scans stay there, for the producers to fill; the others go, as nothing fills them.
            // A filter traced to an exchange whose scans do not read its join's dynamic filter
            // is applied by the writer alone.
            let scans = stage_scans(&exchange.input, self.query.cluster.codecs())?;
            let mut filled = HashSet::new();
            let mut waits = false;
            let mut injected = vec![];
            let enabled = self.options.enable_runtime_filters;
            for filter in filters
                .iter_mut()
                .filter(|filter| filter.probe == exchange.id)
            {
                // A partitioned join's filter needs a part from every worker, which only a worker
                // that owns a partition of the exchange builds.
                if !filter.local && !ownership.every_owner(self.workers.len()) {
                    filter.not_in_scans();
                    continue;
                }
                // No scan of the producers reads the join's dynamic filter, but the scans of a
                // stage under them do: the producers aggregate what those scans read by the
                // join's keys, say. Those scans wait for the filter instead.
                if let Some(id) = filter.join_filter()
                    && enabled
                    && !scans.read.contains(&id)
                {
                    let targets = self.forward_targets(&exchange.input, id, filter)?;
                    if !targets.is_empty() {
                        log::debug!(
                            "query {}: the runtime filter {} of exchange {} goes to the scans of \
                             exchanges (with the rows they read) {targets:?}",
                            self.query.id,
                            filter.id(),
                            exchange.id
                        );
                        let wait = self.options.runtime_filter_scan_forwarded_wait_ms;
                        filter.forward_to(targets, wait, partitions);
                        continue;
                    }
                }
                match filter.scan_filter {
                    Some(id)
                        if scans.read.contains(&id)
                            && enabled
                            && (filter.local || scans.apply_in(&scans.reading(id))) =>
                    {
                        filled.insert(id);
                        if !filter.local && scans.gated {
                            filter.without_wait();
                        }
                        if scans.read_by_extension(&scans.reading(id)) {
                            filter.in_extension_scans(
                                self.options.runtime_filter_scan_summary_wait_ms,
                            );
                        }
                        waits |= filter.waited_for();
                    }
                    // No dynamic filter of the join reached the scans: the coordinator places one
                    // in the scans that the filter's keys come from, but not a collected join's
                    // in a stage that its own joins gate.
                    _ if filter.inject && enabled && (!filter.local || !scans.gated) => {
                        match Injection::of(filter, exchange, self.query.cluster.codecs())? {
                            Some(injection)
                                if filter.local || scans.apply_in(&injection.places()) =>
                            {
                                let id = injection.id();
                                filter.scan_filter = Some(id);
                                filled.insert(id);
                                if !filter.local && scans.gated {
                                    filter.without_wait();
                                }
                                if scans.read_by_extension(&injection.places()) {
                                    filter.in_extension_scans(
                                        self.options.runtime_filter_scan_summary_wait_ms,
                                    );
                                }
                                waits |= filter.waited_for();
                                injected.push(injection);
                            }
                            _ => filter.not_in_scans(),
                        }
                    }
                    _ => filter.not_in_scans(),
                }
            }
            // The filters of joins above, forwarded to these producers' scans.
            for filter in filters
                .iter()
                .filter(|filter| enabled && filter.forwarded.contains(&exchange.id))
            {
                if let Some(id) = filter.scan_filter {
                    filled.insert(id);
                    waits = true;
                }
            }
            for ProducerPlan {
                worker,
                plan,
                reads,
                steering,
            } in self.producer_plans(&exchange.input)?
            {
                producers.reads_by_worker[worker].extend(reads.iter().cloned());
                producers.owned_by_worker[worker].extend(self.owned_ranges(&plan, Some(worker)));
                let plan = inject_scan_filters(plan, &injected, self.query.cluster.codecs())?;
                let file_tables = self.file_tables(&plan);
                let Some(encoded) = self.encode_stage(plan, &filled)? else {
                    self.refuse(WhyNot::of(Reason::Unencodable));
                    return Ok(false);
                };
                let builds = &mut producers.builds_by_worker[worker];
                for build in encoded.builds {
                    if !builds.iter().any(|known| known.id == build.id) {
                        builds.push(build);
                    }
                }
                let producer = producers.by_worker[worker].len();
                producers.steering_by_worker[worker].extend(steering.into_iter().map(|steered| {
                    TaskSteering {
                        producer: Some(producer),
                        ..steered
                    }
                }));
                producers.by_worker[worker].push(ShuffleStage {
                    exchange: exchange.id,
                    plan: encoded.plan,
                    routing_builds: encoded.routing_builds,
                    hash_exprs: hash_exprs.clone(),
                    partition_count: partitions as u32,
                    steered: vec![],
                    observe: self.observes(
                        &file_tables,
                        matches!(exchange.input, StagePlan::Intermediate { .. }),
                    ),
                    file_tables,
                });
                producers
                    .by_exchange
                    .entry(exchange.id)
                    .or_default()
                    .push(worker);
            }
            if let StagePlan::Intermediate {
                plan,
                inputs,
                partitions: input_partitions,
            } = &exchange.input
            {
                // A stage whose scans wait for filters runs its joins after the wait: the
                // producers of its inputs do not wait for theirs.
                let scans = match waits {
                    false => self.scan_filters(),
                    true => self.scan_filters().not_waited_for(),
                };
                filters.extend(runtime_filters(
                    plan,
                    inputs,
                    exchange.id,
                    scans,
                    &self.estimates,
                )?);
                let owners = self.ownership(*input_partitions, writer_partitions(plan)?.is_some());
                if !self.collect_producers(inputs, &owners, producers, filters)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// The exchanges that `stage`, the producers of a join's probe exchange, reads and whose
    /// producers should apply `filter` in their scans: those whose scans read the join's dynamic
    /// filter `id`, if they read at least `runtime_filter_scan_forwarded_min_ratio` times the
    /// rows the join is estimated to build, so that its build costs little next to what it saves,
    /// and the join's build waits for none of them ([`StagePlanner::waits_for`]). Only the
    /// exchanges the probe stage reads: the rows of each exchange between would depend on the
    /// filter too, which the readers that reuse them would have to tell apart. Each target found
    /// is recorded as waiting for the join's build side.
    fn forward_targets(
        &self,
        stage: &StagePlan<'_>,
        id: u64,
        filter: &PlannedFilter,
    ) -> Result<Vec<(u32, usize)>> {
        let StagePlan::Intermediate { inputs, .. } = stage else {
            return Ok(vec![]);
        };
        let ratio = self.options.runtime_filter_scan_forwarded_min_ratio;
        if self.options.runtime_filter_scan_forwarded_wait_ms == 0 || ratio == 0 {
            return Ok(vec![]);
        }
        let Some(&build_rows) = filter.build_rows().get_value() else {
            log::debug!(
                "query {}: the runtime filter {} has no estimate of its build rows to forward it by",
                self.query.id,
                filter.id()
            );
            return Ok(vec![]);
        };
        let mut targets = vec![];
        for input in inputs {
            if self.waits_for(&filter.under_build, input.node) {
                continue;
            }
            let plan = input.input.plan();
            if stage_scans(&input.input, self.query.cluster.codecs())?
                .read
                .contains(&id)
            {
                // A build that aggregates by the keys a table these scans read holds every key
                // they see: waiting for its filter would hold them back for nothing, as when a
                // query compares two aggregations of one table by the same keys.
                if let Some(aggregated) = &filter.build_aggregates
                    && scanned_tables(plan, id).any(|table| aggregated.contains(&table))
                {
                    log::debug!(
                        "query {}: the runtime filter {} aggregates a table the scans of exchange \
                         {} read",
                        self.query.id,
                        filter.id(),
                        input.id
                    );
                    continue;
                }
                let read = rows_read(plan).unwrap_or(0);
                log::debug!(
                    "query {}: the scans of exchange {} read {read} rows and the runtime filter {} \
                     of {build_rows} build rows",
                    self.query.id,
                    input.id,
                    filter.id()
                );
                if read >= build_rows.max(1).saturating_mul(ratio) {
                    targets.push((input.id, read));
                    self.forwarded_waits
                        .borrow_mut()
                        .push((input.node, Arc::clone(&filter.under_build)));
                }
            }
        }
        Ok(targets)
    }

    /// Whether a build side of the nodes `build` waits, before it completes, for the producers of
    /// the exchange `node`: when `node` is under it, or under the build side of a join whose
    /// forwarded filter the producers of an exchange under it wait for, and so on. Producers of
    /// `node` that waited for such a build would wait for themselves: two joins of aggregations
    /// on the same keys, say, each forwarding its filter into the other's input.
    fn waits_for(&self, build: &HashSet<usize>, node: usize) -> bool {
        let waits = self.forwarded_waits.borrow();
        let mut reached: Vec<&HashSet<usize>> = vec![build];
        let mut seen = vec![false; waits.len()];
        while let Some(nodes) = reached.pop() {
            if nodes.contains(&node) {
                return true;
            }
            for (index, (waiting, on)) in waits.iter().enumerate() {
                if !seen[index] && nodes.contains(waiting) {
                    seen[index] = true;
                    reached.push(on);
                }
            }
        }
        false
    }

    /// The plan each worker runs of a stage that feeds an exchange, the file ranges it reads and
    /// its steered scans.
    fn producer_plans(&self, stage: &StagePlan<'_>) -> Result<Vec<ProducerPlan>> {
        match stage {
            StagePlan::Extension { plan, scans } => Ok(self
                .place_extension(plan, scans)?
                .into_iter()
                .map(|task| ProducerPlan {
                    worker: task.worker,
                    plan: task.plan,
                    reads: Arc::from([]),
                    steering: vec![],
                })
                .collect()),
            StagePlan::Leaf { plan, partitioned } => {
                let mut assignments =
                    self.place_leaf(partitioned, writer_partitions(plan)?.is_some());
                let steering = self.steer_leaf(plan, partitioned, &mut assignments)?;
                assignments
                    .into_iter()
                    .zip(steering.marks.into_iter().zip(steering.tasks))
                    .map(|(a, (marks, steering))| {
                        let (worker, reads) = (a.worker, a.reads());
                        Ok(ProducerPlan {
                            worker,
                            plan: self.with_steered_splits(plan, partitioned, a, &marks)?,
                            reads,
                            steering,
                        })
                    })
                    .collect()
            }
            StagePlan::Intermediate {
                plan,
                inputs,
                partitions,
            } => {
                let ownership = self.ownership(*partitions, writer_partitions(plan)?.is_some());
                (0..self.workers.len())
                    .map(|w| {
                        let plan = self.bind_stage_inputs(plan, inputs, w, &ownership)?;
                        Ok(ProducerPlan {
                            worker: w,
                            plan,
                            reads: Arc::from([]),
                            steering: vec![],
                        })
                    })
                    .collect()
            }
        }
    }

    /// An intermediate stage as worker `index` runs it: each exchange's repartition replaced by a
    /// stage input that the worker binds to its readers of the exchange.
    fn bind_stage_inputs(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        inputs: &[PlannedExchange<'_>],
        index: usize,
        ownership: &Ownership,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let owned = ownership.owned(index).len();
        Arc::clone(plan)
            .transform_up(|node| {
                let Some(exchange) = inputs.iter().find(|x| x.node == node_id(&node)) else {
                    return Ok(Transformed::no(node));
                };
                let properties = PlanProperties::new(
                    exchanged(node.properties().equivalence_properties()),
                    Partitioning::UnknownPartitioning(owned),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                );
                let mut input = StageInputExec::new(exchange.id as usize, Arc::new(properties));
                if let Ok(statistics) = self.estimates.statistics(&node) {
                    let partitions = node.output_partitioning().partition_count();
                    let share = share_of(&statistics, owned, partitions);
                    input = input.with_statistics(Arc::new(share));
                }
                Ok(Transformed::yes(Arc::new(input) as Arc<dyn ExecutionPlan>))
            })
            .map(|t| t.data)
    }
}

/// The fingerprint of the rows that `plan`, a stage of the query of `fingerprints`, returns
/// over all of its files, as the workers run it: without the dynamic filters that nodes above it
/// fill. With it are those of the nodes under the plan, each in the place of its node.
fn stage_fingerprint(
    plan: &Arc<dyn ExecutionPlan>,
    fingerprints: &PlanFingerprints,
    codecs: &ExecutionCodecs,
) -> Result<PlanFingerprint> {
    let plan = strip_orphaned_dynamic_filters(Arc::clone(plan), codecs)?;
    Ok(fingerprints.plan(&plan))
}

/// `fingerprint` without those of the nodes under its node.
fn of_node(mut fingerprint: PlanFingerprint) -> PlanFingerprint {
    fingerprint.inputs.clear();
    fingerprint
}

/// The fingerprint of `node` among `of_plan`, the fingerprints of `plan` and of the nodes under
/// it.
fn fingerprint_of_node<'a>(
    plan: &Arc<dyn ExecutionPlan>,
    of_plan: &'a PlanFingerprint,
    node: usize,
) -> Option<&'a PlanFingerprint> {
    if node_id(plan) == node {
        return Some(of_plan);
    }
    let mut inputs = plan.children().into_iter().zip(&of_plan.inputs);
    inputs.find_map(|(input, of_input)| fingerprint_of_node(input, of_input, node))
}

/// Adds to `fingerprints` that of the rows of each exchange among `inputs` and under them,
/// with whether they are the states of an aggregation: of the exchanges whose rows follow from
/// the plan that feeds them and the keys they are hashed by. A worker may compute what it read
/// of another run of such an exchange only if no other worker could have read other rows of it.
/// The reader of an exchange adds the partitions it reads, and of how many.
///
/// `of_stage` is the [`stage_fingerprint`] of `stage`, the plan that reads `inputs`, which
/// holds that of the plan that feeds each exchange: the files of a scan are hashed once, however
/// many exchanges are above it. A plan that reads a filter that the stage fills above its
/// exchange has no fingerprint there, and is walked again as the workers run it, without the
/// filter.
fn exchange_fingerprints(
    stage: &Arc<dyn ExecutionPlan>,
    of_stage: &PlanFingerprint,
    inputs: &[PlannedExchange<'_>],
    of_query: &PlanFingerprints,
    codecs: &ExecutionCodecs,
    fingerprints: &mut BTreeMap<u32, (Fingerprint, bool)>,
) -> Result<()> {
    for exchange in inputs {
        let plan = exchange.input.plan();
        let alone;
        let of_plan = match fingerprint_of_node(stage, of_stage, node_id(plan)) {
            Some(of_plan) if of_plan.fingerprint.is_ok() => of_plan,
            _ => {
                alone = stage_fingerprint(plan, of_query, codecs)?;
                &alone
            }
        };
        if let (Ok(fingerprint), false) = (&of_plan.fingerprint, of_plan.any_valid) {
            let mut state = Fingerprinter::part();
            state.write_str("exchange");
            state.write_fingerprint(fingerprint);
            state.write_usize(exchange.hash_exprs.len());
            let keys = exchange.hash_exprs.iter();
            if keys.map(|key| state.write_expr(key)).all(|key| key.is_ok()) {
                fingerprints.insert(exchange.id, (state.finish(), of_plan.partial));
            }
        }
        if let StagePlan::Intermediate { inputs, .. } = &exchange.input {
            exchange_fingerprints(plan, of_plan, inputs, of_query, codecs, fingerprints)?;
        }
    }
    Ok(())
}

/// What the readers of each exchange under `inputs` key its rows as, for the history: the plan
/// that feeds it, as planning described it, and the runtime filters that reduced its rows, by the
/// id of the join's dynamic filter that accounts for what they drop, or [`UNKNOWN_REDUCTION`] if
/// the join has none. A filter forwarded to an exchange further down reduces its rows too, which
/// no join of the stage that reads them accounts for.
fn history_reads(
    inputs: &[PlannedExchange<'_>],
    filters: &[PlannedFilter],
    reads: &mut BTreeMap<u32, HistoryRead>,
) {
    for exchange in inputs {
        let plan = exchange.input.plan();
        let reductions = filters
            .iter()
            .filter(|filter| filter.probe == exchange.id || filter.forwarded.contains(&exchange.id))
            .map(|filter| filter.join_filter().unwrap_or(UNKNOWN_REDUCTION))
            .collect();
        reads.insert(exchange.id, history_read(plan.as_ref(), reductions));
        if let StagePlan::Intermediate { inputs, .. } = &exchange.input {
            history_reads(inputs, filters, reads);
        }
    }
}

/// The tables of the Parquet scans of `plan` that read the dynamic filter `id`.
fn scanned_tables(plan: &Arc<dyn ExecutionPlan>, id: u64) -> impl Iterator<Item = String> {
    let mut tables = vec![];
    let _ = plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node)
            && super::node_scan_dynamic_filters(node, &BUILTINS).contains(&id)
        {
            tables.extend(scan_tables(config));
        }
        Ok(TreeNodeRecursion::Continue)
    });
    tables.into_iter()
}

/// The runtime filters worker `index` of `owners` builds, and those its producers apply;
/// `producers` and `producer_ids` are the workers that produce each exchange, `ownerships` the
/// owners of the partitions of each.
fn task_filters(
    filters: &[PlannedFilter],
    index: usize,
    owners: usize,
    producers: &BTreeMap<u32, Vec<usize>>,
    producer_ids: &BTreeMap<u32, Vec<String>>,
    ownerships: &BTreeMap<u32, Ownership>,
) -> (Vec<RuntimeFilterBuild>, Vec<RuntimeFilterUse>) {
    let ownership = |exchange: &u32| ownerships.get(exchange);
    let builds = filters
        .iter()
        .map(|filter| {
            let share = ownership(&filter.probe).map_or(1.0, |o| o.relative_share(index));
            filter.build_message(index, owners, share, producer_ids)
        })
        .collect();
    let produces = |exchange: &u32| producers.get(exchange).is_some_and(|w| w.contains(&index));
    // The join's stage reads the probe exchange's partitions: a worker that owns none runs no
    // partition of the join, which builds no part of its filter. A collected join's filter is
    // this worker's own; a partitioned join's needs every worker's part.
    let builds_here = |filter: &PlannedFilter| {
        ownership(&filter.probe).is_some_and(|ownership| match filter.local {
            true => !ownership.owned(index).is_empty(),
            false => ownership.every_owner(owners),
        })
    };
    // A partitioned join's part holds the keys of its owner's partitions.
    let owners_of = |filter: &PlannedFilter| match filter.local {
        true => vec![],
        false => ownership(&filter.probe).map_or(vec![], Ownership::message),
    };
    let forwarded = filters.iter().flat_map(|filter| {
        filter
            .forwarded
            .iter()
            .filter(|exchange| produces(exchange) && builds_here(filter))
            .map(|&exchange| RuntimeFilterUse {
                partition_owners: owners_of(filter),
                ..filter.forwarded_use_message(owners, exchange)
            })
    });
    let uses = filters
        .iter()
        .filter(|filter| produces(&filter.probe))
        .map(|filter| {
            let mut used = filter.use_message(owners);
            used.partition_owners = owners_of(filter);
            if !builds_here(filter) {
                used.scan_filter = None;
                used.scan_wait_ms = 0;
            }
            used
        })
        .chain(forwarded)
        .collect();
    (builds, uses)
}

/// What the workers of a stage read of its exchanges.
struct Read<'a> {
    /// The workers that produce each exchange.
    producers: &'a BTreeMap<u32, Vec<String>>,
    /// The owners of each exchange's partitions.
    ownerships: &'a BTreeMap<u32, Ownership>,
    /// The fingerprint of the rows of each exchange that has one, and whether they are the
    /// states of an aggregation.
    fingerprints: &'a BTreeMap<u32, (Fingerprint, bool)>,
    /// The runtime filters of a session that reuses what the parts of its plans compute, whose
    /// ids tell the rows read through them from the rows of the exchange.
    filters: &'a [PlannedFilter],
    /// What the history keys the rows of each exchange as, if the coordinator keeps one.
    histories: &'a BTreeMap<u32, HistoryRead>,
}

impl Read<'_> {
    /// What `worker` of `workers` reads of each exchange: the partitions it owns, from every
    /// producer.
    fn inputs(&self, worker: usize) -> Vec<ShuffleInput> {
        let input = |(&exchange, producers): (&u32, &Vec<String>)| {
            let fingerprint = self.fingerprints.get(&exchange);
            // Rows its producers' scans filtered by a forwarded filter are told apart as well.
            let filters = self
                .filters
                .iter()
                .filter(|filter| filter.probe == exchange || filter.forwarded.contains(&exchange));
            ShuffleInput {
                exchange,
                partitions: self.ownerships[&exchange].owned(worker),
                producers: producers.clone(),
                partition_count: self.ownerships[&exchange].partitions() as u32,
                fingerprint: fingerprint.map_or(vec![], |(rows, _)| rows.as_bytes().to_vec()),
                partial: fingerprint.is_some_and(|(_, partial)| *partial),
                filters: filters.map(PlannedFilter::id).collect(),
                history: self.histories.get(&exchange).cloned(),
            }
        };
        self.producers.iter().map(input).collect()
    }
}

/// The plan a worker runs of a stage that feeds an exchange.
struct ProducerPlan {
    worker: usize,
    plan: Arc<dyn ExecutionPlan>,
    /// The file ranges it reads.
    reads: Arc<[RangeRead]>,
    /// Its steered scans.
    steering: Vec<TaskSteering>,
}

/// What planning gave a leaf stage's task, before steering held back a tail of its ranges.
struct Sized {
    planned_files: Vec<lakeserve_mesh::proto::PlannedFile>,
    expected: Option<f64>,
    splits: usize,
    bytes: u64,
}

/// A runtime filter that the coordinator places in the scans of the stage that produces its
/// exchange: a dynamic filter of its keys as the exchange's rows hold them, and the scans those
/// keys come from, by their place among the stage's scans that take predicates, each with the
/// columns of its predicate that the keys are.
struct Injection {
    filter: Arc<DynamicFilterPhysicalExpr>,
    scans: Vec<(usize, Vec<Arc<dyn PhysicalExpr>>)>,
}

impl Injection {
    /// The filter's injection into the scans of `exchange`'s stage, if its keys come from any.
    fn of(
        filter: &PlannedFilter,
        exchange: &PlannedExchange<'_>,
        codecs: &ExecutionCodecs,
    ) -> Result<Option<Self>> {
        // A collected join's filter checks its key columns, a partitioned join's the hash keys.
        let columns: Option<Vec<usize>> = match filter.local {
            true => Some(filter.key_columns.iter().map(|&c| c as usize).collect()),
            false => exchange
                .hash_exprs
                .iter()
                .map(|expr| expr.downcast_ref::<Column>().map(Column::index))
                .collect::<Option<Vec<_>>>(),
        };
        Ok(Self::of_columns(columns, exchange, codecs))
    }

    /// The injection into the scans of `exchange`'s stage of a filter of `columns` of its rows.
    fn of_columns(
        columns: Option<Vec<usize>>,
        exchange: &PlannedExchange<'_>,
        codecs: &ExecutionCodecs,
    ) -> Option<Self> {
        let plan = exchange.input.plan();
        let inputs = exchange.input.inputs();
        let schema = plan.schema();
        let keys: Option<Vec<Arc<dyn PhysicalExpr>>> = columns.and_then(|columns| {
            columns
                .iter()
                .map(|&c| {
                    let field = schema.fields().get(c)?;
                    Some(Arc::new(Column::new(field.name(), c)) as Arc<dyn PhysicalExpr>)
                })
                .collect()
        });
        let keys = keys?;
        let stops: HashSet<usize> = inputs.iter().map(|input| input.node).collect();
        let mut found = vec![];
        keyed_scans(plan, &keys, &stops, codecs, &mut found);
        let order = scan_order(plan, &stops, codecs);
        let scans: Vec<_> = found
            .into_iter()
            .filter_map(|(node, columns)| {
                // A scan that the stage reads twice, through one node, takes no filter: one
                // place could not tell which of its reads the filter is for.
                let mut places = order.iter().enumerate().filter(|(_, (id, _))| *id == node);
                let (place, (_, scan)) = places.next()?;
                if places.next().is_some() {
                    return None;
                }
                let columns = FilteredScan::of(scan, codecs)?.predicate_columns(&columns)?;
                Some((place, columns))
            })
            .collect();
        if scans.is_empty() {
            return None;
        }
        Some(Self {
            filter: Arc::new(DynamicFilterPhysicalExpr::new(keys, lit(true))),
            scans,
        })
    }

    fn id(&self) -> u64 {
        PhysicalExpr::expression_id(self.filter.as_ref()).unwrap_or_default()
    }

    /// The places, in [`scan_order`], of the scans the filter goes into.
    fn places(&self) -> Vec<usize> {
        self.scans.iter().map(|(place, _)| *place).collect()
    }
}

/// The scans of `plan` that take predicates, in the order a walk of its leaves meets them, by
/// node, without those under `stops`.
fn scan_order(
    plan: &Arc<dyn ExecutionPlan>,
    stops: &HashSet<usize>,
    codecs: &ExecutionCodecs,
) -> Vec<(usize, Arc<dyn ExecutionPlan>)> {
    let mut order = vec![];
    let _ = plan.apply(|node| {
        if stops.contains(&node_id(node)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if FilteredScan::of(node, codecs).is_some() {
            order.push((node_id(node), Arc::clone(node)));
        }
        Ok(TreeNodeRecursion::Continue)
    });
    order
}

/// `plan`, a producer's copy of a stage, with the dynamic filters of `injected` in the scans
/// they are for: each scan reads the filter with its own columns of the keys.
fn inject_scan_filters(
    plan: Arc<dyn ExecutionPlan>,
    injected: &[Injection],
    codecs: &ExecutionCodecs,
) -> Result<Arc<dyn ExecutionPlan>> {
    if injected.is_empty() {
        return Ok(plan);
    }
    let mut place = 0;
    plan.transform_up(|node| {
        let Some(scan) = FilteredScan::of(&node, codecs) else {
            return Ok(Transformed::no(node));
        };
        let here = place;
        place += 1;
        let mut conjuncts = scan.conjuncts();
        let before = conjuncts.len();
        for injection in injected {
            for (_, children) in injection.scans.iter().filter(|(scan, _)| *scan == here) {
                let filter = Arc::clone(&injection.filter) as Arc<dyn PhysicalExpr>;
                conjuncts.push(filter.with_new_children(children.clone())?);
            }
        }
        if conjuncts.len() == before {
            return Ok(Transformed::no(node));
        }
        scan.with_conjuncts(conjuncts).map(Transformed::yes)
    })
    .map(|t| t.data)
}

/// The dynamic filters that the scans of a stage read, not those of the stages under it.
fn stage_scans(stage: &StagePlan<'_>, codecs: &ExecutionCodecs) -> Result<StageScans> {
    let plan = stage.plan();
    let inputs = stage.inputs();
    let mut reads = vec![];
    let mut extensions = vec![];
    let mut produced = HashSet::new();
    plan.apply(|node| {
        if inputs.iter().any(|input| input.node == node_id(node)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        produced.extend(
            node.dynamic_expressions_produced()
                .iter()
                .filter_map(|expr| expr.expression_id()),
        );
        if let Some(scan) = FilteredScan::of(node, codecs) {
            extensions.push(matches!(scan, FilteredScan::Extension(..)));
            reads.push(scan.dynamic_filters());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let scans: Vec<(Vec<u64>, bool)> = reads
        .into_iter()
        .map(|read| {
            let gated = read.iter().any(|id| produced.contains(id));
            (read, gated)
        })
        .collect();
    Ok(StageScans {
        read: scans
            .iter()
            .flat_map(|(read, _)| read.iter().copied())
            .collect(),
        gated: scans.iter().any(|(_, gated)| *gated),
        aggregated: ends_in_partial_aggregate(plan),
        extensions,
        scans,
    })
}

/// Whether `plan` ends in a partial aggregate, under projections.
fn ends_in_partial_aggregate(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return ends_in_partial_aggregate(projection.input());
    }
    plan.downcast_ref::<AggregateExec>()
        .is_some_and(|aggregate| *aggregate.mode() == AggregateMode::Partial)
}

/// The dynamic filters that the scans of a stage read.
struct StageScans {
    /// The ids of the dynamic filters the scans read.
    read: HashSet<u64>,
    /// Whether a scan reads a dynamic filter that a node of the stage fills, such as a join's.
    /// Such a scan reads once that join has built its side, with its filter; a stage that also
    /// waits for another stage's filter holds it back, and has it test every row against the
    /// stage's own filters from the start, which costs more than the wait saves.
    gated: bool,
    /// Whether the stage ends in a partial aggregate, which its writer's filters follow.
    aggregated: bool,
    /// Each scan that takes predicates, in the order [`scan_order`] meets them: the ids of the
    /// dynamic filters it reads, and whether one of them is filled by a node of the stage.
    scans: Vec<(Vec<u64>, bool)>,
    /// Which of `scans` are an embedding server's.
    extensions: Vec<bool>,
}

impl StageScans {
    /// The places, in [`scan_order`], of the scans that read the dynamic filter `id`.
    fn reading(&self, id: u64) -> Vec<usize> {
        (0..self.scans.len())
            .filter(|&place| self.scans[place].0.contains(&id))
            .collect()
    }

    /// Whether a scan at `places` is an embedding server's: it takes a filter however late, as it
    /// finds rows by key without decoding the others first.
    fn read_by_extension(&self, places: &[usize]) -> bool {
        places.iter().any(|&place| self.extensions[place])
    }

    /// Whether the producers apply a partitioned join's filter in the scans at `places`. In a
    /// stage that its own joins gate, which a wait for the filter would hold back, they apply it
    /// as it arrives, without waiting, where it spares most: in the scans those joins gate, the
    /// stage's largest inputs, under a partial aggregate that the writer's filters follow.
    fn apply_in(&self, places: &[usize]) -> bool {
        !self.gated
            || (self.aggregated
                && places
                    .iter()
                    .all(|&place| self.scans.get(place).is_some_and(|(_, gated)| *gated)))
    }
}

impl StagePlanner<'_> {
    /// Encode a stage with this cluster's codecs, or decline it if a node cannot travel.
    /// Keep the dynamic filters fed by the stage or by a runtime filter in `filled`.
    /// Shared references send each evaluated build's rows once per worker.
    pub(super) fn encode_stage(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        filled: &HashSet<u64>,
    ) -> Result<Option<EncodedStage>> {
        let session = self.build_session;
        let plan = strip_dynamic_filters_but(plan, filled, self.query.cluster.codecs())?;
        let (plan, builds) = with_shared_references(plan)?;
        let routing_builds = match session {
            Some(session) => super::join_build_keys(&plan, session)?
                .into_iter()
                .map(|key| key.map_or_else(Vec::new, |key| key.as_bytes().to_vec()))
                .collect(),
            None => vec![],
        };
        Ok(
            encode_remote_physical_plan(self.query.cluster.codecs().as_ref(), plan)
                .inspect_err(|e| log::debug!("a stage stays on the coordinator: {e}"))
                .ok()
                .map(|plan| EncodedStage {
                    plan,
                    builds,
                    routing_builds,
                }),
        )
    }
}

/// A stage encoded for a worker, and the shared builds it reads.
pub(super) struct EncodedStage {
    pub(super) plan: Vec<u8>,
    pub(super) builds: Vec<Arc<SharedRows>>,
    pub(super) routing_builds: Vec<Vec<u8>>,
}

/// `plan` with its scans' predicates rid of the dynamic filters that no node of `plan` produces:
/// those never update, and a filter still waiting costs a scan its early fetch and a check of
/// every row group.
pub(crate) fn strip_orphaned_dynamic_filters(
    plan: Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
) -> Result<Arc<dyn ExecutionPlan>> {
    strip_dynamic_filters_but(plan, &HashSet::new(), codecs)
}

/// [`strip_orphaned_dynamic_filters`], but for those of `kept`.
fn strip_dynamic_filters_but(
    plan: Arc<dyn ExecutionPlan>,
    kept: &HashSet<u64>,
    codecs: &ExecutionCodecs,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut produced = kept.clone();
    plan.apply(|node| {
        produced.extend(
            node.dynamic_expressions_produced()
                .iter()
                .filter_map(|expr| expr.expression_id()),
        );
        Ok(TreeNodeRecursion::Continue)
    })?;
    let orphaned = |expr: &Arc<dyn PhysicalExpr>| {
        expr.is::<DynamicFilterPhysicalExpr>()
            && !expr
                .expression_id()
                .is_some_and(|id| produced.contains(&id))
    };
    plan.transform_up(|node| {
        let Some(scan) = FilteredScan::of(&node, codecs) else {
            return Ok(Transformed::no(node));
        };
        let mut conjuncts = scan.conjuncts();
        let before = conjuncts.len();
        conjuncts.retain(|expr| !orphaned(expr));
        if conjuncts.len() == before {
            return Ok(Transformed::no(node));
        }
        scan.with_conjuncts(conjuncts).map(Transformed::yes)
    })
    .map(|t| t.data)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::JoinType;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};
    use datafusion::physical_expr::utils::{conjunction, split_conjunction};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
    use datafusion::physical_plan::limit::LocalLimitExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use lakeserve_execution::options::{DistributedOptions, default_session_options};
    use lakeserve_execution::reuse::query_fingerprints;
    use lakeserve_mesh::{Coordinator, Secret, WorkerInfo};
    use tokio::runtime::Handle;

    use super::*;
    use crate::cluster::Cluster;
    use crate::options::OptionChanges;
    use crate::planner::replace_children;
    use crate::query::Query;
    use crate::test::{batch, files, parquet_scan_of, worker};

    fn parquet_scan_with(predicate: Arc<dyn PhysicalExpr>) -> Arc<dyn ExecutionPlan> {
        parquet_scan_of(vec![], Some(predicate))
    }

    fn scan_predicate(plan: &Arc<dyn ExecutionPlan>) -> Option<String> {
        let mut found = None;
        plan.apply(|node| {
            if let Some((_, source)) = parquet_scan(node) {
                found = source.filter().map(|p| p.to_string());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    /// A Parquet scan of the Int64 `columns` of a file.
    fn scan_of_columns(columns: &[&str]) -> Arc<dyn ExecutionPlan> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion::execution::object_store::ObjectStoreUrl;
        let fields = columns
            .iter()
            .map(|c| Field::new(*c, DataType::Int64, true));
        let source = ParquetSource::new(Arc::new(Schema::new(fields.collect::<Vec<_>>())));
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .build();
        DataSourceExec::from_data_source(config)
    }

    /// `input`'s `column` as `k`.
    fn keyed(input: &Arc<dyn ExecutionPlan>, column: &str) -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_plan::projection::ProjectionExec;
        let index = input.schema().index_of(column).unwrap();
        let k: Arc<dyn PhysicalExpr> = Arc::new(Column::new(column, index));
        Arc::new(ProjectionExec::try_new(vec![(k, "k".to_string())], Arc::clone(input)).unwrap())
    }

    /// The dynamic filters that the scans of `plan` read, in order: their ids and children.
    fn scan_dynamic_filters(plan: &Arc<dyn ExecutionPlan>) -> Vec<(u64, Vec<String>)> {
        let mut found = vec![];
        plan.apply(|node| {
            if let Some((_, source)) = parquet_scan(node)
                && let Some(predicate) = source.filter()
            {
                for conjunct in split_conjunction(&predicate) {
                    if conjunct.is::<DynamicFilterPhysicalExpr>() {
                        let children = conjunct.children().iter().map(|c| c.to_string()).collect();
                        found.push((conjunct.expression_id().unwrap(), children));
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    /// The column `k` of a stage's rows, by which its exchange hashes them.
    fn k() -> [Arc<dyn PhysicalExpr>; 1] {
        [Arc::new(Column::new("k", 0))]
    }

    /// The exchange that hashes the rows of `stage` by `keys`, produced by `stage`.
    fn exchange_of<'a>(
        stage: &'a Arc<dyn ExecutionPlan>,
        keys: &'a [Arc<dyn PhysicalExpr>],
    ) -> PlannedExchange<'a> {
        PlannedExchange {
            id: 1,
            rows: None,
            node: usize::MAX,
            hash_exprs: keys,
            schema: stage.schema(),
            input: StagePlan::Leaf {
                plan: stage,
                partitioned: vec![],
            },
        }
    }

    #[test]
    fn runtime_filters_go_into_the_scans_their_keys_come_from() {
        use datafusion::physical_plan::union::UnionExec;
        // SELECT b AS k FROM s UNION ALL SELECT c AS k FROM t: each scan takes the filter, of its
        // own column, the one filter of both.
        let union = UnionExec::try_new(vec![
            keyed(&scan_of_columns(&["a", "b"]), "b"),
            keyed(&scan_of_columns(&["c"]), "c"),
        ])
        .unwrap();
        let keys = k();
        let exchange = exchange_of(&union, &keys);
        let injection = Injection::of_columns(Some(vec![0]), &exchange, &BUILTINS).unwrap();
        let id = injection.id();
        let injected = inject_scan_filters(Arc::clone(&union), &[injection], &BUILTINS).unwrap();
        assert_eq!(
            scan_dynamic_filters(&injected),
            vec![(id, vec!["b@1".to_string()]), (id, vec!["c@0".to_string()])]
        );
        // Each worker's copy of the stage is the same: a second copy takes the same filter.
        let again = Injection::of_columns(Some(vec![0]), &exchange, &BUILTINS).unwrap();
        assert_ne!(again.id(), id, "every planning makes its own filter");
    }

    #[test]
    fn a_scan_the_stage_reads_twice_takes_no_filter() {
        use datafusion::physical_plan::union::UnionExec;
        // SELECT a AS k FROM s UNION ALL SELECT b AS k FROM s, through one node of the scan: a
        // filter of `a` for one read and of `b` for the other cannot both go in it.
        let scan = scan_of_columns(&["a", "b"]);
        let union = UnionExec::try_new(vec![keyed(&scan, "a"), keyed(&scan, "b")]).unwrap();
        let keys = k();
        assert!(
            Injection::of_columns(Some(vec![0]), &exchange_of(&union, &keys), &BUILTINS).is_none()
        );
        // Two scans of the same table, each its own node, take one each.
        let union = UnionExec::try_new(vec![
            keyed(&scan_of_columns(&["a", "b"]), "a"),
            keyed(&scan_of_columns(&["a", "b"]), "b"),
        ])
        .unwrap();
        let injection =
            Injection::of_columns(Some(vec![0]), &exchange_of(&union, &keys), &BUILTINS).unwrap();
        assert_eq!(injection.scans.len(), 2);
    }

    #[test]
    fn dynamic_filters_produced_in_another_stage_are_stripped() {
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let orphan: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&a)],
            lit(true),
        ));
        let positive: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(Arc::clone(&a), Operator::Gt, lit(1i64)));
        let scan = parquet_scan_with(conjunction([Arc::clone(&positive), Arc::clone(&orphan)]));
        let stripped = strip_orphaned_dynamic_filters(scan, &BUILTINS).unwrap();
        assert_eq!(scan_predicate(&stripped), Some(positive.to_string()));
        let stripped =
            strip_orphaned_dynamic_filters(parquet_scan_with(orphan), &BUILTINS).unwrap();
        assert_eq!(scan_predicate(&stripped), Some("true".to_string()));
    }

    #[test]
    fn dynamic_filters_produced_in_the_stage_are_kept() {
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(a)]).unwrap();
        let sort = SortExec::new(ordering, parquet_scan_with(lit(true))).with_fetch(Some(10));
        let filter = sort.dynamic_expressions_produced().pop().unwrap();
        let plan =
            replace_children(Arc::new(sort), vec![parquet_scan_with(Arc::clone(&filter))]).unwrap();
        let kept = strip_orphaned_dynamic_filters(plan, &BUILTINS).unwrap();
        assert_eq!(scan_predicate(&kept), Some(filter.to_string()));
    }

    #[test]
    fn an_exchange_has_the_fingerprint_of_the_plan_that_feeds_it_and_of_its_keys() {
        let config = query_fingerprints(&default_session_options());
        let scan = |path: &str| parquet_scan_of(files(&[path]), None);
        let a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        fn exchange<'a>(
            id: u32,
            plan: &'a Arc<dyn ExecutionPlan>,
            keys: &'a [PhysicalExprRef],
            input: StagePlan<'a>,
        ) -> PlannedExchange<'a> {
            PlannedExchange {
                id,
                rows: None,
                node: 0,
                hash_exprs: keys,
                schema: plan.schema(),
                input,
            }
        }
        // The fingerprint of an exchange of the rows of `plan` hashed by `keys`, which a stage
        // that sorts them reads, and whether they are the states of an aggregation.
        let a_sort = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::clone(&a))]).unwrap();
        let sorted = |plan: &Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            Arc::new(SortExec::new(a_sort.clone(), Arc::clone(plan)))
        };
        let of = |plan: &Arc<dyn ExecutionPlan>, keys: &[PhysicalExprRef]| {
            let input = StagePlan::Leaf {
                plan,
                partitioned: vec![],
            };
            let stage = sorted(plan);
            let of_stage = stage_fingerprint(&stage, &config, &BUILTINS).unwrap();
            // The walk of the stage holds what a walk of the plan alone returns.
            let of_plan = fingerprint_of_node(&stage, &of_stage, node_id(plan));
            assert_eq!(
                of_plan,
                Some(&stage_fingerprint(plan, &config, &BUILTINS).unwrap())
            );
            let inputs = [exchange(1, plan, keys, input)];
            let mut fingerprints = BTreeMap::new();
            exchange_fingerprints(
                &stage,
                &of_stage,
                &inputs,
                &config,
                &BUILTINS,
                &mut fingerprints,
            )
            .unwrap();
            fingerprints.remove(&1)
        };
        let table = scan("t.parquet");
        let (rows, partial) = of(&table, &[Arc::clone(&a)]).unwrap();
        assert!(!partial);
        assert_eq!(
            of(&scan("t.parquet"), &[Arc::clone(&a)]),
            Some((rows, false))
        );
        // Other rows, and the same rows hashed by another key, by more keys and by none.
        let next: PhysicalExprRef =
            Arc::new(BinaryExpr::new(Arc::clone(&a), Operator::Plus, lit(1i64)));
        let others = [
            (scan("u.parquet"), vec![Arc::clone(&a)]),
            (Arc::clone(&table), vec![next]),
            (Arc::clone(&table), vec![Arc::clone(&a), Arc::clone(&a)]),
            (Arc::clone(&table), vec![]),
        ];
        for (plan, keys) in others {
            assert_ne!(of(&plan, &keys).unwrap().0, rows);
        }
        // Of one of several valid results, each worker could read other rows in another run.
        let first: Arc<dyn ExecutionPlan> = Arc::new(LocalLimitExec::new(Arc::clone(&table), 5));
        assert_eq!(of(&first, &[Arc::clone(&a)]), None);
        // The states of an aggregation are told as such to the readers of the exchange.
        let groups = PhysicalGroupBy::new_single(vec![(Arc::clone(&a), "a".to_string())]);
        let states: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                groups,
                vec![],
                vec![],
                Arc::clone(&table),
                table.schema(),
            )
            .unwrap(),
        );
        let (of_states, partial) = of(&states, &[Arc::clone(&a)]).unwrap();
        assert!(partial);
        assert_ne!(of_states, rows);
        // An exchange that feeds the stage of another has a fingerprint of its own.
        let keys = [a];
        let fed = StagePlan::Intermediate {
            plan: &states,
            inputs: vec![exchange(
                2,
                &table,
                &keys,
                StagePlan::Leaf {
                    plan: &table,
                    partitioned: vec![],
                },
            )],
            partitions: 4,
        };
        let stage = sorted(&states);
        let of_stage = stage_fingerprint(&stage, &config, &BUILTINS).unwrap();
        let inputs = [exchange(1, &states, &keys, fed)];
        let mut fingerprints = BTreeMap::new();
        exchange_fingerprints(
            &stage,
            &of_stage,
            &inputs,
            &config,
            &BUILTINS,
            &mut fingerprints,
        )
        .unwrap();
        assert_eq!(fingerprints.get(&1), Some(&(of_states, true)));
        assert_eq!(fingerprints.get(&2), Some(&(rows, false)));
        // A scan that reads the filter of the sort above its exchange has no fingerprint in the
        // walk of the sort, and has that of the scan without the filter, as its worker runs it.
        let unfiltered = parquet_scan_of(files(&["t.parquet"]), Some(lit(true)));
        let top = SortExec::new(a_sort.clone(), Arc::clone(&unfiltered)).with_fetch(Some(10));
        let filter = top.dynamic_expressions_produced().pop().unwrap();
        let filtered = parquet_scan_of(files(&["t.parquet"]), Some(filter));
        let stage = replace_children(Arc::new(top), vec![filtered]).unwrap();
        let of_stage = stage_fingerprint(&stage, &config, &BUILTINS).unwrap();
        let filtered = stage.children()[0];
        let of_filtered = fingerprint_of_node(&stage, &of_stage, node_id(filtered)).unwrap();
        assert!(of_filtered.fingerprint.is_err());
        let input = StagePlan::Leaf {
            plan: filtered,
            partitioned: vec![],
        };
        let inputs = [exchange(1, filtered, &keys, input)];
        let mut fingerprints = BTreeMap::new();
        exchange_fingerprints(
            &stage,
            &of_stage,
            &inputs,
            &config,
            &BUILTINS,
            &mut fingerprints,
        )
        .unwrap();
        assert_eq!(fingerprints.remove(&1), of(&unfiltered, &keys));
    }

    /// A planner of a query on `workers`, with `options`.
    async fn planner<'a>(
        workers: &'a [WorkerInfo],
        options: &'a DistributedOptions,
    ) -> StagePlanner<'a> {
        let (coordinator, _) =
            Coordinator::bind("127.0.0.1:0", Secret::new(b"test"), Handle::current())
                .await
                .unwrap();
        let query = Arc::new(Query {
            id: Arc::from("q"),
            cluster: Cluster::new(coordinator),
            policy: Default::default(),
            options: OptionChanges::default(),
            shared_sent: Default::default(),
        });
        StagePlanner::new(query, workers, options)
    }

    /// The column `a` of the rows of a probe stage, by which its exchange hashes them.
    fn a() -> [PhysicalExprRef; 1] {
        [Arc::new(Column::new("a", 0))]
    }

    /// `plan` hashed by its first column into four partitions.
    fn hashed_by_first(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let key: PhysicalExprRef = Arc::new(Column::new(plan.schema().field(0).name(), 0));
        let partitioning = Partitioning::Hash(vec![key], 4);
        Arc::new(RepartitionExec::try_new(Arc::clone(plan), partitioning).unwrap())
    }

    /// A dynamic filter of `a`, as a join creates it, still `true`.
    fn filter_of_a() -> Arc<DynamicFilterPhysicalExpr> {
        Arc::new(DynamicFilterPhysicalExpr::new(
            a().into_iter().collect(),
            lit(true),
        ))
    }

    /// A hash join of `build` and `probe` on their first columns, in `mode`, that fills `filter`.
    #[expect(deprecated)]
    fn join_filling(
        build: &Arc<dyn ExecutionPlan>,
        probe: &Arc<dyn ExecutionPlan>,
        mode: PartitionMode,
        filter: &Arc<DynamicFilterPhysicalExpr>,
    ) -> HashJoinExec {
        let first = |plan: &Arc<dyn ExecutionPlan>| -> PhysicalExprRef {
            Arc::new(Column::new(plan.schema().field(0).name(), 0))
        };
        let on = vec![(first(build), first(probe))];
        HashJoinExecBuilder::new(Arc::clone(build), Arc::clone(probe), on, JoinType::Inner)
            .with_partition_mode(mode)
            .build()
            .unwrap()
            .with_dynamic_filter_expr(Arc::clone(filter))
            .unwrap()
    }

    /// Ten rows of `k` in memory, whose statistics count them exactly.
    fn ten_rows() -> Arc<dyn ExecutionPlan> {
        let rows = batch((0..10).collect());
        let schema = rows.schema();
        MemorySourceConfig::try_new_exec(&[vec![rows]], schema, None).unwrap()
    }

    /// The dynamic filters that a stage's scans read, and whether a join of the stage fills one.
    fn scans_of(plan: &Arc<dyn ExecutionPlan>) -> (HashSet<u64>, bool) {
        let stage = StagePlan::Leaf {
            plan,
            partitioned: vec![],
        };
        let scans = stage_scans(&stage, &BUILTINS).unwrap();
        (scans.read, scans.gated)
    }

    #[test]
    fn a_stage_whose_own_join_fills_a_filter_its_scans_read_is_gated() {
        // A scan that reads the filter of a join in another stage.
        let other = filter_of_a();
        let id = other.expression_id().unwrap();
        let scan = parquet_scan_with(Arc::clone(&other) as Arc<dyn PhysicalExpr>);
        assert_eq!(scans_of(&scan), (HashSet::from([id]), false));
        // The same scan under a join of the stage that fills its own filter, which the scan
        // reads too: the scan reads once that join has built its side.
        let own = filter_of_a();
        let own_id = own.expression_id().unwrap();
        let both = conjunction([
            Arc::clone(&other) as Arc<dyn PhysicalExpr>,
            Arc::clone(&own) as Arc<dyn PhysicalExpr>,
        ]);
        let scan = parquet_scan_with(both);
        let join: Arc<dyn ExecutionPlan> = Arc::new(join_filling(
            &ten_rows(),
            &scan,
            PartitionMode::CollectLeft,
            &own,
        ));
        assert_eq!(scans_of(&join), (HashSet::from([id, own_id]), true));
        // A join of the stage whose filter its scans do not read gates nothing.
        let unread = filter_of_a();
        let join: Arc<dyn ExecutionPlan> = Arc::new(join_filling(
            &ten_rows(),
            &parquet_scan_with(Arc::clone(&other) as Arc<dyn PhysicalExpr>),
            PartitionMode::CollectLeft,
            &unread,
        ));
        assert_eq!(scans_of(&join), (HashSet::from([id]), false));
    }

    #[test]
    fn a_gated_stage_applies_partitioned_filters_only_under_a_partial_aggregate() {
        let own = filter_of_a();
        let scan = parquet_scan_with(Arc::clone(&own) as Arc<dyn PhysicalExpr>);
        let join: Arc<dyn ExecutionPlan> = Arc::new(join_filling(
            &ten_rows(),
            &scan,
            PartitionMode::CollectLeft,
            &own,
        ));
        let stage = |plan| StagePlan::Leaf {
            plan,
            partitioned: vec![],
        };
        let scans = stage_scans(&stage(&join), &BUILTINS).unwrap();
        assert!(scans.gated && !scans.apply_in(&[0]));
        let groups = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("k", 0)) as PhysicalExprRef,
            "k".to_string(),
        )]);
        let aggregated: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                groups,
                vec![],
                vec![],
                Arc::clone(&join),
                join.schema(),
            )
            .unwrap(),
        );
        let scans = stage_scans(&stage(&aggregated), &BUILTINS).unwrap();
        assert!(scans.gated && scans.apply_in(&[0]));
        // A stage that reads an exchange too: the filter, applied without a wait, holds back
        // neither its joins nor the waits of the exchange's producers.
        let (keys, input) = (a(), ten_rows());
        let reading = StagePlan::Intermediate {
            plan: &aggregated,
            inputs: vec![PlannedExchange {
                id: 1,
                rows: None,
                node: node_id(&input),
                hash_exprs: &keys,
                schema: input.schema(),
                input: stage(&input),
            }],
            partitions: 4,
        };
        let scans = stage_scans(&reading, &BUILTINS).unwrap();
        assert!(scans.gated && scans.apply_in(&[0]));
    }

    /// The runtime filters of a partitioned join of ten rows in memory, exchanged as exchange 1,
    /// with the rows of `probe_stage` exchanged by `a` as exchange 2, the join filling `filter`:
    /// the filter of exchange 2 only, as planned, or after the producers of both exchanges are
    /// collected for `partitions` partitions on the two workers of `planner`.
    fn partitioned_join_filters(
        planner: &StagePlanner<'_>,
        probe_stage: &Arc<dyn ExecutionPlan>,
        filter: &Arc<DynamicFilterPhysicalExpr>,
        partitions: Option<usize>,
    ) -> Vec<PlannedFilter> {
        let build_stage = ten_rows();
        let (build, probe) = (hashed_by_first(&build_stage), hashed_by_first(probe_stage));
        let join: Arc<dyn ExecutionPlan> = Arc::new(join_filling(
            &build,
            &probe,
            PartitionMode::Partitioned,
            filter,
        ));
        let (keys, build_keys) = (a(), [Arc::new(Column::new("k", 0)) as PhysicalExprRef]);
        // The probe exchange first: its filters are decided before the build's producers are
        // encoded.
        let inputs = [
            PlannedExchange {
                id: 2,
                rows: None,
                node: node_id(&probe),
                hash_exprs: &keys,
                schema: probe_stage.schema(),
                input: StagePlan::Leaf {
                    plan: probe_stage,
                    partitioned: vec![],
                },
            },
            PlannedExchange {
                id: 1,
                rows: None,
                node: node_id(&build),
                hash_exprs: &build_keys,
                schema: build_stage.schema(),
                input: StagePlan::Leaf {
                    plan: &build_stage,
                    partitioned: vec![],
                },
            },
        ];
        let mut filters = runtime_filters(
            &join,
            &inputs,
            0,
            planner.scan_filters(),
            &planner.estimates,
        )
        .unwrap();
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].probe, 2);
        if let Some(partitions) = partitions {
            let workers = planner.workers.len();
            let mut producers = Producers::for_workers(workers);
            // Whether the stages could be encoded decides nothing of the filters.
            let ownership = Ownership::round_robin(partitions, workers);
            let _ = planner
                .collect_producers(&inputs, &ownership, &mut producers, &mut filters)
                .unwrap();
        }
        filters
    }

    #[tokio::test]
    #[expect(deprecated)]
    async fn producers_wait_for_a_partitioned_joins_filter_only_where_every_worker_builds_a_part() {
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let filter = filter_of_a();
        let id = filter.expression_id().unwrap();
        let scan = parquet_scan_with(Arc::clone(&filter) as Arc<dyn PhysicalExpr>);
        // Four partitions on two workers: each builds a part, and the producers' scans, which
        // read the join's filter, wait for it.
        let filters = partitioned_join_filters(&planner, &scan, &filter, Some(4));
        assert_eq!(filters[0].scan_filter, Some(id));
        assert!(filters[0].waited_for());
        // One partition on two workers: one of them builds no part, and the filter would never
        // be whole; the writers apply what arrives, and the scans read every row.
        let filters = partitioned_join_filters(&planner, &scan, &filter, Some(1));
        assert_eq!(filters[0].scan_filter, None);
        assert!(!filters[0].waited_for());
        assert!(!filters[0].inject);
        // A probe stage whose own join gates its scans waits for no filter of another stage.
        let own = filter_of_a();
        let both = conjunction([
            Arc::clone(&filter) as Arc<dyn PhysicalExpr>,
            Arc::clone(&own) as Arc<dyn PhysicalExpr>,
        ]);
        let gated = HashJoinExecBuilder::new(
            ten_rows(),
            parquet_scan_with(both),
            vec![(
                Arc::new(Column::new("k", 0)) as PhysicalExprRef,
                Arc::new(Column::new("a", 0)) as PhysicalExprRef,
            )],
            JoinType::Inner,
        )
        .with_partition_mode(PartitionMode::CollectLeft)
        .with_projection(Some(vec![1]))
        .build()
        .unwrap()
        .with_dynamic_filter_expr(own)
        .unwrap();
        let gated: Arc<dyn ExecutionPlan> = Arc::new(gated);
        assert_eq!(gated.schema().field(0).name(), "a");
        assert!(scans_of(&gated).1);
        let filters = partitioned_join_filters(&planner, &gated, &filter, Some(4));
        assert_eq!(filters[0].scan_filter, None);
        assert!(!filters[0].waited_for());
        // Unless the stage aggregates its rows by the key, which the writers would drop only once
        // they are aggregated, and the filter goes into the scans its own join gates: there the
        // producers apply it as it arrives, without holding the stage back for it.
        let aggregated = |plan: &Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let groups = PhysicalGroupBy::new_single(vec![(a()[0].clone(), "a".to_string())]);
            Arc::new(
                AggregateExec::try_new(
                    AggregateMode::Partial,
                    groups,
                    vec![],
                    vec![],
                    Arc::clone(plan),
                    plan.schema(),
                )
                .unwrap(),
            )
        };
        let filters = partitioned_join_filters(&planner, &aggregated(&gated), &filter, Some(4));
        assert_eq!(filters[0].scan_filter, Some(id));
        assert!(!filters[0].waited_for());
        // A filter that would go into the build side of the stage's own join, which its gated
        // scans wait for, is not applied in the scans.
        let own = filter_of_a();
        let build_side = HashJoinExecBuilder::new(
            parquet_scan_with(Arc::clone(&filter) as Arc<dyn PhysicalExpr>),
            parquet_scan_with(Arc::clone(&own) as Arc<dyn PhysicalExpr>),
            vec![(a()[0].clone(), a()[0].clone())],
            JoinType::Inner,
        )
        .with_partition_mode(PartitionMode::CollectLeft)
        .with_projection(Some(vec![0]))
        .build()
        .unwrap()
        .with_dynamic_filter_expr(own)
        .unwrap();
        let build_side: Arc<dyn ExecutionPlan> = Arc::new(build_side);
        assert!(scans_of(&build_side).1);
        let filters =
            partitioned_join_filters(&planner, &aggregated(&build_side), &filter, Some(4));
        assert_eq!(filters[0].scan_filter, None);
        assert!(!filters[0].waited_for());
    }

    #[tokio::test]
    async fn producers_apply_a_partitioned_joins_filter_in_scans_only_with_a_part_of_every_owner() {
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let filter = filter_of_a();
        let id = filter.expression_id().unwrap();
        let scan = parquet_scan_with(Arc::clone(&filter) as Arc<dyn PhysicalExpr>);
        let filters = partitioned_join_filters(&planner, &scan, &filter, None);
        assert_eq!(filters[0].scan_filter, Some(id));
        // What each of the two workers' producers of exchange 2 receive of the filter, by the
        // exchange's partitions.
        let producers = BTreeMap::from([(2, vec![0, 1])]);
        let producer_ids = BTreeMap::from([(2, vec!["a".to_string(), "b".to_string()])]);
        let uses = |partitions: usize| {
            let counts = BTreeMap::from([(2, Ownership::round_robin(partitions, workers.len()))]);
            (0..workers.len())
                .map(|index| {
                    let (_, uses) = task_filters(
                        &filters,
                        index,
                        workers.len(),
                        &producers,
                        &producer_ids,
                        &counts,
                    );
                    assert_eq!(uses.len(), 1);
                    (uses[0].owners, uses[0].scan_filter, uses[0].scan_wait_ms)
                })
                .collect::<Vec<_>>()
        };
        // The join keeps its summaries, as one the physical optimizer has not turned them off
        // for, but without an estimate of the probe side they are not waited for longer than
        // any partitioned join's filter.
        let wait = options.runtime_filter_scan_partitioned_wait_ms;
        assert_eq!(uses(4), [(2, Some(id), wait), (2, Some(id), wait)]);
        assert_eq!(uses(2), [(2, Some(id), wait), (2, Some(id), wait)]);
        // With fewer partitions than workers, the writers alone apply the filter.
        assert_eq!(uses(1), [(2, None, 0), (2, None, 0)]);
    }

    /// A Parquet scan of `a` of a file of `rows` rows that reads `predicate`.
    fn counted_scan_with(predicate: Arc<dyn PhysicalExpr>, rows: usize) -> Arc<dyn ExecutionPlan> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::Statistics;
        use datafusion::common::stats::Precision;
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion::execution::object_store::ObjectStoreUrl;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(predicate);
        let mut statistics = Statistics::new_unknown(&schema);
        statistics.num_rows = Precision::Exact(rows);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_group(crate::test::files(&["t.parquet"]).into_iter().collect())
                .with_statistics(statistics)
                .build();
        DataSourceExec::from_data_source(config)
    }

    /// `input` aggregated by its column `a` in `mode`.
    fn grouped_by_a(mode: AggregateMode, input: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let groups = PhysicalGroupBy::new_single(vec![(a()[0].clone(), "a".to_string())]);
        let schema = input.schema();
        Arc::new(
            AggregateExec::try_new(mode, groups, vec![], vec![], Arc::clone(input), schema)
                .unwrap(),
        )
    }

    /// The filters of a partitioned join over the aggregation by `a` of a leaf stage scanning
    /// `rows` rows that read the join's `filter`, partial in the leaf stage (exchange 3) and final
    /// in the probe stage (exchange 2), with the uses each of two workers' tasks get of them.
    fn filters_through_an_aggregation(
        planner: &StagePlanner<'_>,
        filter: &Arc<DynamicFilterPhysicalExpr>,
        rows: usize,
    ) -> (Vec<PlannedFilter>, Vec<Vec<RuntimeFilterUse>>) {
        filters_through_an_aggregation_building(planner, filter, rows, ten_rows())
    }

    /// [`filters_through_an_aggregation`] with the join building on `build_stage`.
    fn filters_through_an_aggregation_building(
        planner: &StagePlanner<'_>,
        filter: &Arc<DynamicFilterPhysicalExpr>,
        rows: usize,
        build_stage: Arc<dyn ExecutionPlan>,
    ) -> (Vec<PlannedFilter>, Vec<Vec<RuntimeFilterUse>>) {
        let ownership = Ownership::round_robin(4, planner.workers.len());
        filters_through_an_aggregation_owned(planner, filter, rows, build_stage, &ownership)
    }

    /// [`filters_through_an_aggregation_building`] with the workers owning the partitions of
    /// both exchanges as `ownership` says.
    fn filters_through_an_aggregation_owned(
        planner: &StagePlanner<'_>,
        filter: &Arc<DynamicFilterPhysicalExpr>,
        rows: usize,
        build_stage: Arc<dyn ExecutionPlan>,
        ownership: &Ownership,
    ) -> (Vec<PlannedFilter>, Vec<Vec<RuntimeFilterUse>>) {
        let scan = counted_scan_with(Arc::clone(filter) as Arc<dyn PhysicalExpr>, rows);
        let partial = grouped_by_a(AggregateMode::Partial, &scan);
        let shuffled = hashed_by_first(&partial);
        let total = grouped_by_a(AggregateMode::FinalPartitioned, &shuffled);
        let (build, probe) = (hashed_by_first(&build_stage), hashed_by_first(&total));
        let join: Arc<dyn ExecutionPlan> = Arc::new(join_filling(
            &build,
            &probe,
            PartitionMode::Partitioned,
            filter,
        ));
        let (keys, build_keys) = (a(), [Arc::new(Column::new("k", 0)) as PhysicalExprRef]);
        let inputs = [
            PlannedExchange {
                id: 2,
                rows: None,
                node: node_id(&probe),
                hash_exprs: &keys,
                schema: total.schema(),
                input: StagePlan::Intermediate {
                    plan: &total,
                    inputs: vec![PlannedExchange {
                        id: 3,
                        rows: None,
                        node: node_id(&shuffled),
                        hash_exprs: &keys,
                        schema: partial.schema(),
                        input: StagePlan::Leaf {
                            plan: &partial,
                            partitioned: vec![],
                        },
                    }],
                    partitions: 4,
                },
            },
            PlannedExchange {
                id: 1,
                rows: None,
                node: node_id(&build),
                hash_exprs: &build_keys,
                schema: build_stage.schema(),
                input: StagePlan::Leaf {
                    plan: &build_stage,
                    partitioned: vec![],
                },
            },
        ];
        let mut filters = runtime_filters(
            &join,
            &inputs,
            0,
            planner.scan_filters(),
            &planner.estimates,
        )
        .unwrap();
        let workers = planner.workers.len();
        let mut producers = Producers::for_workers(workers);
        let _ = planner
            .collect_producers(&inputs, ownership, &mut producers, &mut filters)
            .unwrap();
        let every = vec![0, 1];
        let by_exchange = BTreeMap::from([(2, every.clone()), (3, every)]);
        let ids = vec!["a".to_string(), "b".to_string()];
        let producer_ids = BTreeMap::from([(2, ids.clone()), (3, ids)]);
        let counts = BTreeMap::from([(2, ownership.clone()), (3, ownership.clone())]);
        let uses = (0..workers)
            .map(|index| {
                task_filters(
                    &filters,
                    index,
                    workers,
                    &by_exchange,
                    &producer_ids,
                    &counts,
                )
                .1
            })
            .collect();
        (filters, uses)
    }

    #[tokio::test]
    async fn a_forwarded_filter_finds_a_row_s_owner_as_the_probe_exchange_s_owners_say() {
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let filter = filter_of_a();
        // The second worker owns three of the probe exchange's four partitions.
        let ownership = Ownership::weighted(4, &[1.0, 3.0]);
        let owners = ownership.message();
        assert!(!owners.is_empty());
        let (filters, uses) = filters_through_an_aggregation_owned(
            &planner,
            &filter,
            1_000_000,
            ten_rows(),
            &ownership,
        );
        assert_eq!(filters[0].forwarded, [3]);
        // The scans under the aggregation check a row against the part of the owner of its
        // partition of the probe exchange, as the probe exchange's writers do.
        for uses in &uses {
            for used in uses.iter().filter(|used| used.owners > 1) {
                assert_eq!(used.partition_owners, owners, "{used:?}");
            }
            let forwarded = uses
                .iter()
                .find(|used| used.scan_exchange.is_some())
                .unwrap();
            assert_eq!(forwarded.partitions, 4);
        }
        // Each owner's part holds keys in proportion to its partitions.
        let producers = BTreeMap::from([(2, vec!["a".to_string()]), (3, vec!["b".to_string()])]);
        let light = filters[0].build_message(0, 2, ownership.relative_share(0), &producers);
        let heavy = filters[0].build_message(1, 2, ownership.relative_share(1), &producers);
        assert_eq!((light.share, heavy.share), (0.5, 1.5));
    }

    #[tokio::test]
    async fn a_joins_filter_reaches_the_scans_an_aggregation_by_its_keys_reads() {
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let filter = filter_of_a();
        let id = filter.expression_id().unwrap();
        // The probe exchange's producers aggregate what the scans under them read: those scans
        // wait for the filter, and find a row's owner by the probe exchange's partitions.
        let (filters, uses) = filters_through_an_aggregation(&planner, &filter, 1_000_000);
        assert_eq!(filters[0].forwarded, [3]);
        let wait = options.runtime_filter_scan_forwarded_wait_ms;
        assert!(wait > 0);
        for uses in &uses {
            let probe = uses
                .iter()
                .find(|used| used.scan_exchange.is_none())
                .unwrap();
            assert_eq!((probe.exchange, probe.scan_filter), (2, None));
            let forwarded = uses
                .iter()
                .find(|used| used.scan_exchange.is_some())
                .unwrap();
            assert_eq!(
                (
                    forwarded.exchange,
                    forwarded.scan_exchange,
                    forwarded.scan_filter,
                    forwarded.scan_wait_ms,
                    forwarded.partitions
                ),
                (2, Some(3), Some(id), wait, 4)
            );
        }
        // Its parts go to the producers of both exchanges.
        let build = filters[0].build_message(
            0,
            2,
            1.0,
            &BTreeMap::from([(2, vec!["a".to_string()]), (3, vec!["b".to_string()])]),
        );
        assert_eq!(build.producers, ["a", "b"]);
        // A session that reuses what exchanges carry tells the rows of both exchanges, as the
        // filter cut them, from those of runs without it.
        let ids = vec!["a".to_string(), "b".to_string()];
        let read = Read {
            producers: &BTreeMap::from([(2, ids.clone()), (3, ids)]),
            ownerships: &BTreeMap::from([
                (2, Ownership::round_robin(4, 2)),
                (3, Ownership::round_robin(4, 2)),
            ]),
            fingerprints: &BTreeMap::new(),
            filters: &filters,
            histories: &BTreeMap::new(),
        };
        for input in read.inputs(0) {
            assert_eq!(
                input.filters,
                [filters[0].id()],
                "exchange {}",
                input.exchange
            );
        }
        // Nor for another aggregation of their table by the same keys, which holds every key
        // they read.
        let same_table = grouped_by_a(
            AggregateMode::Single,
            &counted_scan_with(lit(true), 1_000_000),
        );
        let (filters, _) = filters_through_an_aggregation_building(
            &planner,
            &filter,
            1_000_000,
            Arc::clone(&same_table),
        );
        assert!(filters[0].forwarded.is_empty());
        // Nor for a join of two such aggregations on those keys, which holds the keys of both.
        let other = grouped_by_a(
            AggregateMode::Single,
            &counted_scan_with(lit(true), 1_000_000),
        );
        let on = vec![(a()[0].clone(), a()[0].clone())];
        let joined: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExecBuilder::new(same_table, other, on, JoinType::Inner)
                .with_partition_mode(PartitionMode::CollectLeft)
                .with_projection(Some(vec![0]))
                .build()
                .unwrap(),
        );
        let (filters, _) =
            filters_through_an_aggregation_building(&planner, &filter, 1_000_000, joined);
        assert!(filters[0].forwarded.is_empty());
        // Scans that read few rows more than the build has do not wait for it.
        let (filters, uses) = filters_through_an_aggregation(&planner, &filter, 100);
        assert!(filters[0].forwarded.is_empty());
        assert!(
            uses.iter()
                .flatten()
                .all(|used| used.scan_exchange.is_none())
        );
        // Nor do they when forwarding is off.
        let options = DistributedOptions {
            runtime_filter_scan_forwarded_wait_ms: 0,
            ..DistributedOptions::default()
        };
        let planner = self::planner(&workers, &options).await;
        let (filters, _) = filters_through_an_aggregation(&planner, &filter, 1_000_000);
        assert!(filters[0].forwarded.is_empty());
    }

    #[tokio::test]
    async fn no_producers_wait_for_a_build_that_waits_for_them() {
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let build = HashSet::from([10, 11]);
        // Under its own build side, an exchange's producers would wait for themselves.
        assert!(planner.waits_for(&build, 11));
        assert!(!planner.waits_for(&build, 20));
        // Once the producers of exchange 11, under that build side, wait for another join's
        // build, which reads exchange 20, the producers of 20 may not wait for the first.
        planner
            .forwarded_waits
            .borrow_mut()
            .push((11, Arc::new(HashSet::from([20, 21]))));
        assert!(planner.waits_for(&build, 20));
        // Nor, through a third join, those of an exchange under that one's build side.
        planner
            .forwarded_waits
            .borrow_mut()
            .push((21, Arc::new(HashSet::from([30]))));
        assert!(planner.waits_for(&build, 30));
        assert!(!planner.waits_for(&build, 40));
    }

    #[test]
    fn workers_own_every_partition_once() {
        let ownership = Ownership::round_robin(8, 3);
        let owned: Vec<Vec<u32>> = (0..3).map(|w| ownership.owned(w)).collect();
        assert_eq!(owned, [vec![0, 3, 6], vec![1, 4, 7], vec![2, 5]]);
    }
}
