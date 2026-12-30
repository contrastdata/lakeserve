//! What a plan goes through after placement, wherever a piece of it runs: one ordered list of
//! steps for every [`Role`].
//!
//! A query's operators run in one of four roles: the whole plan in the process that planned it
//! ([`Role::Local`]), the whole plan on one worker ([`Role::WorkerWhole`]), one stage of a plan
//! spread over several workers ([`Role::WorkerStage`]), or what a coordinator keeps above the
//! gathers of a plan it placed ([`Role::CoordinatorRemainder`]). Every [`Step`] states, for every
//! role, that it applies or why it does not ([`Step::applies`] matches every pair, so a new step or
//! role does not compile until it is decided). A step that should apply to a role and does not yet
//! is [`Applies::Pending`], with what the role goes without.
//!
//! Decoding a worker's stage comes before the steps, and the guard that shares repeated reads,
//! which is not a plan, after them.
//!
//! EXPLAIN shows plans before these steps; EXPLAIN ANALYZE shows the plan that this process
//! prepared and ran.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::scan::parquet_scan;
use lakeserve_common_datafusion::session::parallelism::Parallelism;
use lakeserve_common_datafusion::session::topology::{Role, Site};
use lakeserve_execution::optimizer::compression::compress;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_execution::reuse_rows::reuse_stage;
use lakeserve_execution::row_fetch::RowFetchExec;
use lakeserve_execution::shared_subplans::share_subplans;
use lakeserve_mesh::proto::FileTable;
use lakeserve_physical_optimizer::parallelism::local_scan_cores;

use crate::large_scans::{files_ahead_by_size, large_scans_apart};
use crate::orderings::restore_orderings;
use crate::parts::{Cached, largest_part, overlap_remote_reads, scans_in_parts};
use crate::planner::{Effects, effects};
use crate::reports::attach_file_tables;
use crate::runtime_filter::attach_filter_builds;
use crate::shared_build::bind_shared_builds;
use crate::shuffle::{TaskInputs, bind_inputs, reads_exchange};
use crate::spilling::{ordered_join_budget, spilling_joins};
use crate::steal_joins::{StealJoinExec, steal_worker_joins};
use crate::worker::SharedBinding;

/// Whether a step applies to a role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applies {
    Yes,
    /// Deliberately not for this role, for this reason.
    No(&'static str),
    /// Should apply, and does not yet: what the role goes without meanwhile.
    Pending(&'static str),
}

/// A step of preparation, in the order they run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    BindSharedBuilds,
    AttachFileTables,
    LargeScansApart,
    RankedDistinct,
    ScansInParts,
    OverlapRemoteReads,
    PruneExtrema,
    BindInputs,
    AttachFilterBuilds,
    StealJoins,
    ReuseStage,
    SpillingJoins,
    RestoreOrderings,
    ShareSubplans,
    CompressColumns,
}

impl Step {
    /// Every step, in the order they run. The order is constrained:
    /// - binding shared builds comes first, as every later step may read a leaf;
    /// - a stage's scans know their table versions before they are split or reused, as both key on
    ///   them;
    /// - large scans are taken apart before scans are read in parts, and ranked-distinct pruning
    ///   matches the scans as planned, so it comes before either splits them;
    /// - remote reads overlap the parts that splitting made, then extrema pruning estimates
    ///   what remains after that many readers start work;
    /// - runtime filters attach to the joins as planned, after inputs are bound and before the
    ///   joins may spill;
    /// - joins steal after their runtime filters attach, which decide when they read their probe
    ///   sides;
    /// - a stage is reused before its joins spill. Orderings are restored after
    ///   spilling, as a join that spills does not keep its order;
    /// - identify repeated work on the original, shareable columns before adding
    ///   any execution-local dictionary. Encoding checks the new plan's input
    ///   requirements and never changes the layout of shared rows.
    pub(crate) const ORDER: [Step; 15] = [
        Step::BindSharedBuilds,
        Step::AttachFileTables,
        Step::LargeScansApart,
        Step::RankedDistinct,
        Step::ScansInParts,
        Step::OverlapRemoteReads,
        Step::PruneExtrema,
        Step::BindInputs,
        Step::AttachFilterBuilds,
        Step::StealJoins,
        Step::ReuseStage,
        Step::SpillingJoins,
        Step::RestoreOrderings,
        Step::ShareSubplans,
        Step::CompressColumns,
    ];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Step::BindSharedBuilds => "bind_shared_builds",
            Step::AttachFileTables => "attach_file_tables",
            Step::LargeScansApart => "large_scans_apart",
            Step::RankedDistinct => "ranked_distinct",
            Step::ScansInParts => "scans_in_parts",
            Step::OverlapRemoteReads => "overlap_remote_reads",
            Step::PruneExtrema => "prune_extrema",
            Step::BindInputs => "bind_inputs",
            Step::AttachFilterBuilds => "attach_filter_builds",
            Step::StealJoins => "steal_joins",
            Step::ReuseStage => "reuse_stage",
            Step::ShareSubplans => "share_subplans",
            Step::CompressColumns => "compress_columns",
            Step::SpillingJoins => "spilling_joins",
            Step::RestoreOrderings => "restore_orderings",
        }
    }

    /// Whether the step applies to a piece of a plan in `role`.
    pub(crate) fn applies(self, role: Role) -> Applies {
        use Applies::*;
        use Role::*;
        match (self, role) {
            (Step::BindSharedBuilds | Step::AttachFileTables, WorkerWhole | WorkerStage) => Yes,
            (Step::BindSharedBuilds, Local | CoordinatorRemainder) => {
                No("nothing was shipped: the plan holds its build rows")
            }
            (Step::AttachFileTables, Local | CoordinatorRemainder) => {
                No("the scans carry their table versions as planned")
            }
            (
                Step::LargeScansApart | Step::ScansInParts,
                Local | WorkerWhole | WorkerStage | CoordinatorRemainder,
            ) => Yes,
            (Step::RankedDistinct, Local) => Yes,
            (Step::RankedDistinct, WorkerWhole) => {
                Pending("a plan that one worker runs whole aggregates every group, unpruned")
            }
            (Step::RankedDistinct, WorkerStage) => {
                No("the shape spans the exchange between the partial and final aggregates")
            }
            (Step::RankedDistinct, CoordinatorRemainder) => {
                No("the aggregate the rule replaces runs below the gathers")
            }
            (Step::PruneExtrema, Local) => Yes,
            (Step::PruneExtrema, WorkerWhole | WorkerStage) => {
                No("a worker gets a different queue of ranges and may lack their statistics")
            }
            (Step::PruneExtrema, CoordinatorRemainder) => {
                No("the partial aggregate runs below the gather")
            }
            // Of a worker's scans, those that no other worker shares: a scan split between
            // workers already reads several partitions per core.
            (Step::OverlapRemoteReads, Local | WorkerWhole | WorkerStage) => Yes,
            (Step::OverlapRemoteReads, CoordinatorRemainder) => {
                No("the scans left here are small or cannot be split")
            }
            (
                Step::BindInputs | Step::AttachFilterBuilds | Step::ReuseStage,
                WorkerWhole | WorkerStage,
            ) => Yes,
            (Step::BindInputs | Step::AttachFilterBuilds, Local | CoordinatorRemainder) => {
                No("no exchange feeds it; gathers bind their own inputs")
            }
            (Step::ReuseStage, Local | CoordinatorRemainder) => {
                No("the coordinator reuses subplans of the placed query")
            }
            (Step::ShareSubplans, Local | CoordinatorRemainder) => Yes,
            (Step::ShareSubplans, WorkerWhole | WorkerStage) => {
                No("the coordinator placed the repeated work")
            }
            (Step::StealJoins, WorkerWhole | WorkerStage) => Yes,
            (Step::StealJoins, Local | CoordinatorRemainder) => {
                No("its partitions are not hashed by an exchange")
            }
            (
                Step::CompressColumns | Step::SpillingJoins | Step::RestoreOrderings,
                Local | WorkerWhole | WorkerStage | CoordinatorRemainder,
            ) => Yes,
        }
    }
}

/// What a worker's stage binds to.
pub(crate) struct StageBinding<'a> {
    /// The task's stage (0) or the stage producing this exchange.
    pub(crate) stage: u32,
    pub(crate) task: &'a Arc<TaskInputs>,
    pub(crate) file_tables: &'a [FileTable],
    pub(crate) shared: &'a SharedBinding<'a>,
    pub(crate) ctx: &'a TaskContext,
}

/// What preparing a piece of a plan reads.
pub(crate) struct PrepareEnv<'a> {
    /// Where the piece runs.
    pub(crate) site: Site,
    /// The queries that run in the process, the piece's with them. On a worker, `site` divides
    /// the cores as if the piece ran alone.
    pub(crate) running: usize,
    pub(crate) config: &'a SessionConfig,
    pub(crate) runtime: &'a Arc<RuntimeEnv>,
    /// What a worker's stage binds to; `None` on a coordinator.
    pub(crate) stage: Option<StageBinding<'a>>,
}

/// The names of the steps that run for `role`, in order.
#[cfg(test)]
pub(crate) fn steps_for(role: Role) -> Vec<&'static str> {
    Step::ORDER
        .iter()
        .filter(|step| step.applies(role) == Applies::Yes)
        .map(|step| step.name())
        .collect()
}

/// The local optimizer sizes a top-N before late materialization adds a fetch and
/// row-id expressions. The prepared plan no longer matches the original reduction,
/// so keep its planned scan width when splitting the scan into parts. Follow only
/// a single input down to a partition-local top-N directly over Parquet.
fn fetched_scan_width(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let mut node = plan;
    let mut fetched = false;
    loop {
        fetched |= node.is::<RowFetchExec>();
        if let Some(sort) = node.downcast_ref::<SortExec>() {
            return (fetched
                && sort.preserve_partitioning()
                && sort.fetch().is_some()
                && parquet_scan(sort.input()).is_some())
            .then(|| sort.input().output_partitioning().partition_count());
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return None;
        };
        node = child;
    }
}

/// `plan` prepared to run where `env` says.
pub(crate) async fn prepare(
    mut plan: Arc<dyn ExecutionPlan>,
    env: &PrepareEnv<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    for step in Step::ORDER {
        if step.applies(env.site.role) == Applies::Yes {
            plan = run(step, plan, env).await?;
        }
    }
    Ok(plan)
}

#[expect(
    clippy::disallowed_methods,
    reason = "preparation runs in the process that runs the piece of the plan"
)]
async fn run(
    step: Step,
    plan: Arc<dyn ExecutionPlan>,
    env: &PrepareEnv<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let stage = || {
        env.stage.as_ref().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(format!(
                "the step {} needs a worker's stage",
                step.name()
            ))
        })
    };
    match step {
        Step::BindSharedBuilds => {
            let stage = stage()?;
            bind_shared_builds(
                plan,
                stage.shared.store,
                &stage.shared.query,
                &stage.shared.coordinator,
                &stage.shared.ended,
            )
            .await
        }
        Step::AttachFileTables => attach_file_tables(plan, stage()?.file_tables),
        // Each scan then plans as many files ahead as hold what its streams keep in flight.
        Step::LargeScansApart => files_ahead_by_size(
            env.config,
            large_scans_apart(env.config, env.runtime, plan)?,
        ),
        Step::RankedDistinct => crate::runner::ranked_distinct::prune(plan),
        Step::ScansInParts => {
            let top_n_parts = LakeserveOptions::of(env.config.options())?
                .distributed
                .top_n_scan_parts;
            // The process's room for ranged reads, which its block cache keeps, bounds the parts.
            let largest_part = env
                .config
                .get_extension::<lakeserve_common_datafusion::scan::ParquetReaderFactoryProvider>()
                .and_then(|provider| provider.read_room.as_ref().map(|room| room()))
                .map(|room| largest_part(room, env.site.process.cores));
            let mut cores = env.site.cores_for_query();
            if env.site.role == Role::Local {
                cores = local_scan_cores(&plan, env.config, cores);
                if env
                    .config
                    .get_extension::<Parallelism>()
                    .is_some_and(|p| !p.is_set())
                    && let Some(width) = fetched_scan_width(&plan)
                {
                    cores = cores.min(width);
                }
            }
            scans_in_parts(env.runtime, plan, cores, top_n_parts, largest_part).await
        }
        Step::OverlapRemoteReads => {
            // A reader managing its own I/O can still overlap remote reads
            // if its cache tells us how much of the scan it holds. An
            // ordinary reader can always overlap, including when a store
            // combines small page misses within a single request.
            let provider = env
                .config
                .get_extension::<lakeserve_common_datafusion::scan::ParquetReaderFactoryProvider>(
            );
            let cached = provider.as_ref().and_then(|provider| {
                Some(Cached {
                    runtime: env.runtime,
                    bytes: provider.cached_bytes.as_ref()?,
                })
            });
            let custom_reader = cached.is_none()
                && provider
                    .as_ref()
                    .is_some_and(|provider| provider.manages_io);
            let partitions_set = env
                .config
                .get_extension::<lakeserve_common_datafusion::session::parallelism::Parallelism>()
                .is_some_and(|p| p.is_set());
            let pool = &env.runtime.memory_pool;
            match pool.memory_limit() {
                MemoryLimit::Finite(limit)
                    if !custom_reader
                        && !partitions_set
                        && env.running <= 1
                        && effects(&plan)? == Effects::None =>
                {
                    overlap_remote_reads(
                        plan,
                        env.site.cores_for_query(),
                        limit.saturating_sub(pool.reserved()),
                        env.runtime,
                        cached,
                    )
                }
                _ => Ok(plan),
            }
        }
        Step::BindInputs => bind_inputs(plan, stage()?.task),
        Step::AttachFilterBuilds => {
            let stage = stage()?;
            attach_filter_builds(plan, stage.stage, stage.task, stage.ctx)
        }
        Step::StealJoins => {
            if LakeserveOptions::of(env.config.options())?
                .distributed
                .steal_partitioned_joins
            {
                steal_worker_joins(plan)
            } else {
                Ok(plan)
            }
        }
        Step::ReuseStage => {
            // What this worker keeps of the stage, and of parts of it, for the stages of later
            // queries that compute the same of the same files and exchanges, and takes of earlier
            // ones. No part of a stage that writes is kept or taken.
            let reuse = &LakeserveOptions::of(env.config.options())?.reuse;
            match reuse.enabled && reuse.subplans && effects(&plan)? == Effects::None {
                true => reuse_stage(plan, env.config.options(), &reads_exchange),
                false => Ok(plan),
            }
        }
        Step::PruneExtrema => {
            lakeserve_physical_optimizer::prune_extrema(plan, env.config.options())
        }
        Step::ShareSubplans => match effects(&plan)? {
            Effects::None => share_subplans(plan, env.config.options(), &crate::runner::gathers),
            _ => Ok(plan),
        },
        Step::CompressColumns => {
            // Joins steal by now: such a join returns the rows of the join that it runs.
            compress(plan, env.config, &env.site, &|node| {
                node.is::<StealJoinExec>()
            })
        }
        Step::SpillingJoins => spilling_joins(
            plan,
            ordered_join_budget(
                env.runtime,
                env.config.options().execution.sort_spill_reservation_bytes,
            ),
        ),
        Step::RestoreOrderings => restore_orderings(plan),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(clippy::unwrap_used)]
    fn a_fetch_preserves_the_partition_count_of_its_top_n_scan() {
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

        use crate::test::{fetched_schema, scan_with_row_id};

        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))])
                .unwrap();
        let sort = SortExec::new(ordering.clone(), scan_with_row_id("a"))
            .with_fetch(Some(10))
            .with_preserve_partitioning(true);
        let merge: Arc<dyn ExecutionPlan> = Arc::new(
            SortPreservingMergeExec::new(ordering.clone(), Arc::new(sort)).with_fetch(Some(10)),
        );
        assert_eq!(fetched_scan_width(&merge), None);
        let fetch = RowFetchExec::try_new(
            merge,
            scan_with_row_id("b"),
            1,
            24,
            vec![(1, 0)],
            fetched_schema(),
        )
        .unwrap();
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(SortPreservingMergeExec::new(ordering, Arc::new(fetch)).with_fetch(Some(10)));
        assert_eq!(fetched_scan_width(&plan), Some(1));
    }

    #[tokio::test]
    async fn memory_only_reader_keeps_parallel_and_repeated_reads() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{
            FileGroup, FileScanConfigBuilder, ParquetSource,
        };
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::object_store::memory::InMemory;
        use datafusion::physical_plan::union::UnionExec;
        use lakeserve_common_datafusion::scan::ScanTable;
        use lakeserve_common_datafusion::session::topology::ProcessResources;
        use lakeserve_storage::{BlockCache, BlockCacheConfig};

        let cache = Arc::new(BlockCache::try_new(
            &BlockCacheConfig::default(),
            None,
            tokio::runtime::Handle::current(),
        )?);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(256 << 20)))
            .build_arc()?;
        let url = ObjectStoreUrl::parse("s3://bucket")?;
        let store = cache.serve(Arc::new(InMemory::new()), url.as_ref());
        let mut provider = cache.memory_reader_factory();
        let factory =
            (provider.create)(store, runtime.cache_manager.get_file_metadata_cache(), None);
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let source = ParquetSource::new(schema).with_parquet_file_reader_factory(factory);
        let file = |name: &str| {
            PartitionedFile::new(name.to_string(), 12 << 20).with_extension(ScanTable {
                table: "logs".into(),
                snapshot: 7,
                rows: Some(1000),
            })
        };
        let scan = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file_groups(vec![FileGroup::new(vec![file("a"), file("b")])])
            .build();
        let input: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        let repeated = UnionExec::try_new(vec![input.clone(), input.clone()])?;
        // The memory reader should behave like the default. A provider
        // that manages its own I/O keeps control of both optimizations.
        let memory = provider.clone();
        provider.manages_io = true;
        for (reader, ordinary) in [(None, true), (Some(memory), true), (Some(provider), false)] {
            let mut config = SessionConfig::new();
            if let Some(reader) = reader {
                config = config.with_extension(Arc::new(reader));
            }
            // Only the query that runs alone reads in more partitions, on a worker too.
            for role in [Role::Local, Role::WorkerWhole, Role::WorkerStage] {
                for running in [1, 2] {
                    let env = PrepareEnv {
                        site: Site {
                            role,
                            process: ProcessResources::with_cores(2),
                            processes: 1,
                            concurrent: 1,
                        },
                        running,
                        config: &config,
                        runtime: &runtime,
                        stage: None,
                    };
                    let plan = run(Step::OverlapRemoteReads, input.clone(), &env).await?;
                    assert_eq!(
                        plan.output_partitioning().partition_count(),
                        if ordinary && running == 1 { 2 } else { 1 },
                        "{role:?} {running}"
                    );
                }
            }
            let ctx = TaskContext::default()
                .with_runtime(Arc::clone(&runtime))
                .with_session_config(config);
            let (_, ranges) = crate::repeated_reads::share(&ctx, repeated.clone())?;
            assert_eq!(ranges.is_some(), ordinary);
        }
        Ok(())
    }

    #[test]
    fn each_role_runs_its_steps_in_order() {
        assert_eq!(
            steps_for(Role::Local),
            [
                "large_scans_apart",
                "ranked_distinct",
                "scans_in_parts",
                "overlap_remote_reads",
                "prune_extrema",
                "spilling_joins",
                "restore_orderings",
                "share_subplans",
                "compress_columns"
            ]
        );
        let worker = [
            "bind_shared_builds",
            "attach_file_tables",
            "large_scans_apart",
            "scans_in_parts",
            "overlap_remote_reads",
            "bind_inputs",
            "attach_filter_builds",
            "steal_joins",
            "reuse_stage",
            "spilling_joins",
            "restore_orderings",
            "compress_columns",
        ];
        assert_eq!(steps_for(Role::WorkerWhole), worker);
        assert_eq!(steps_for(Role::WorkerStage), worker);
        assert_eq!(
            steps_for(Role::CoordinatorRemainder),
            [
                "large_scans_apart",
                "scans_in_parts",
                "spilling_joins",
                "restore_orderings",
                "share_subplans",
                "compress_columns"
            ]
        );
    }

    #[test]
    fn every_exception_says_why() {
        for step in Step::ORDER {
            for role in Role::ALL {
                match step.applies(role) {
                    Applies::Yes => {}
                    Applies::No(reason) => assert!(!reason.is_empty(), "{step:?} {role:?}"),
                    Applies::Pending(without) => {
                        assert!(!without.is_empty(), "{step:?} {role:?}")
                    }
                }
            }
        }
    }
}
