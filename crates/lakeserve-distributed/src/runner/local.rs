//! Queries that a coordinator without a cluster runs whole in its own process.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::{ProcessResources, Role, Site};
use lakeserve_execution::admission::Admission;
use lakeserve_execution::inflight::Flights;

use crate::prepare::{PrepareEnv, prepare};

/// Whose work a query does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Work {
    User,
    /// The server's own, such as table maintenance. It runs in the background whatever it reads,
    /// and its threads give way to those of the users' queries.
    Server,
}

impl Work {
    /// The work that the session of `ctx` does.
    pub(super) fn of(ctx: &SessionContext) -> Self {
        match QueryPolicy::of(ctx.state_ref().read().config()).background {
            true => Self::Server,
            false => Self::User,
        }
    }
}

/// The queries running in this process, which share its cores.
#[derive(Default)]
pub(super) struct LocalQueries {
    users: AtomicUsize,
    server: AtomicUsize,
    flights: Option<(Arc<Flights>, Arc<Admission>)>,
}

/// One of the queries running in this process, until dropped.
pub(super) struct LocalQuery {
    queries: Arc<LocalQueries>,
    work: Work,
}

/// The queries running in this process as one of them started, itself included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Running {
    pub(super) all: usize,
    /// Those that the query shares the cores with: a user's query plans as if the server's own
    /// work, which gives way to it, did not run.
    pub(super) sharing: usize,
}

impl LocalQueries {
    pub(super) fn with_flights(flights: Arc<Flights>, admission: Arc<Admission>) -> Self {
        Self {
            flights: Some((flights, admission)),
            ..Self::default()
        }
    }

    // The first local job can already have a peer planning its read. It
    // can offer an aggregate before that peer starts execution. Neither
    // waits for a peer to arrive. A solo read skips matching as before.
    pub(super) fn overlap(&self, running: Running) -> Option<&Arc<Flights>> {
        let (flights, admission) = self.flights.as_ref()?;
        (running.all > 1 || admission.running() > 1).then_some(flights)
    }

    /// The users' queries running in this process now, which a next one shares the cores with.
    pub(super) fn running(&self) -> usize {
        self.users.load(Ordering::Relaxed)
    }

    fn count(&self, work: Work) -> &AtomicUsize {
        match work {
            Work::User => &self.users,
            Work::Server => &self.server,
        }
    }

    /// Counts a query that does `work` in, and returns it with those running.
    pub(super) fn start(self: &Arc<Self>, work: Work) -> (LocalQuery, Running) {
        self.count(work).fetch_add(1, Ordering::Relaxed);
        let users = self.users.load(Ordering::Relaxed);
        let all = users + self.server.load(Ordering::Relaxed);
        let sharing = match work {
            Work::User => users,
            Work::Server => all,
        };
        let query = LocalQuery {
            queries: Arc::clone(self),
            work,
        };
        (query, Running { all, sharing })
    }
}

impl Drop for LocalQuery {
    fn drop(&mut self) {
        self.queries
            .count(self.work)
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// `plan`, or what this process keeps of it, prepared to run here in `role` beside the other of
/// `running` queries (see [`crate::prepare`]): a whole plan run here reads a scan's few file ranges
/// in parts, for its share of the cores, and large scans apart, like a worker. Its hash joins spill
/// what does not fit, unless the plan relies on the order of a join's output, which a join that
/// spills does not keep.
pub(super) async fn prepare_here(
    ctx: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    role: Role,
    running: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let config = ctx.state_ref().read().config().clone();
    let runtime = ctx.runtime_env();
    let env = PrepareEnv {
        site: Site {
            role,
            // A plan run here is planned in the session's partitions, which are its cores here.
            process: ProcessResources::of_runtime(&runtime, config.target_partitions()),
            processes: 1,
            concurrent: running.max(1),
        },
        running,
        config: &config,
        runtime: &runtime,
        stage: None,
    };
    prepare(plan, &env).await
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::prelude::SessionConfig;
    use lakeserve_execution::options::default_session_options;

    use super::*;

    #[tokio::test]
    async fn inflight_includes_an_admitted_peer_still_planning_but_skips_solo_jobs() {
        use std::time::Duration;

        use lakeserve_execution::admission::{AdmissionOptions, Wait};
        use lakeserve_execution::inflight::InflightConfig;
        use lakeserve_execution::reuse::ArtifactCache;

        let two = Running { all: 2, sharing: 2 };
        assert!(LocalQueries::default().overlap(two).is_none());
        let flights = Flights::new(
            InflightConfig::default(),
            ArtifactCache::new(64 << 20).unwrap(),
        )
        .unwrap();
        let admission = Arc::new(Admission::new(AdmissionOptions {
            max_running: 2,
            max_queued: 0,
            wait: Wait::Fixed(Duration::from_secs(1)),
        }));
        let queries = Arc::new(LocalQueries::with_flights(flights, Arc::clone(&admission)));
        let _place = admission.admit(None).await.unwrap();
        let (first, running) = queries.start(Work::User);
        assert!(queries.overlap(running).is_none());

        // Another request is planning. The scan still sizes itself for
        // one local job. Cancellation removes the opportunity to share.
        let planning = admission.admit(None).await.unwrap();
        assert_eq!(queries.running(), 1);
        assert!(queries.overlap(running).is_some());
        drop(planning);
        assert!(queries.overlap(running).is_none());

        // A queued request cannot reach the aggregate until the other
        // finishes, so it should not make a solo job open an offer.
        admission.resize(1, 1);
        {
            let mut waiting = std::pin::pin!(admission.admit(None));
            assert!(futures::poll!(&mut waiting).is_pending());
            assert_eq!(admission.snapshot().queued, 1);
            assert!(queries.overlap(running).is_none());
        }

        // Preserve overlap of local jobs independent of server places.
        let (second, concurrent) = queries.start(Work::User);
        assert!(queries.overlap(concurrent).is_some());
        assert!(queries.overlap(running).is_none());
        drop((first, second));
        let (_next, running) = queries.start(Work::User);
        assert!(queries.overlap(running).is_none());
    }

    #[test]
    fn queries_are_counted_while_they_run() {
        let queries = Arc::new(LocalQueries::default());
        assert_eq!(queries.running(), 0);
        let (first, running) = queries.start(Work::User);
        assert_eq!(queries.running(), 1);
        assert_eq!(running, Running { all: 1, sharing: 1 });
        let (_second, running) = queries.start(Work::User);
        assert_eq!(running, Running { all: 2, sharing: 2 });
        drop(first);
        let (_third, running) = queries.start(Work::User);
        assert_eq!(running, Running { all: 2, sharing: 2 });
    }

    #[test]
    fn a_users_query_does_not_count_the_servers_own_work() {
        let queries = Arc::new(LocalQueries::default());
        let (_maintenance, running) = queries.start(Work::Server);
        assert_eq!(running, Running { all: 1, sharing: 1 });
        assert_eq!(queries.running(), 0);
        let (query, running) = queries.start(Work::User);
        assert_eq!(running, Running { all: 2, sharing: 1 });
        assert_eq!(queries.running(), 1);
        let (_statistics, running) = queries.start(Work::Server);
        assert_eq!(running, Running { all: 3, sharing: 3 });
        drop(query);
        assert_eq!(queries.running(), 0);
    }

    #[tokio::test]
    async fn a_query_reads_its_scans_in_parts_for_its_share_of_the_cores() {
        let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..10));
        let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = bytes.len() as u64;
        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("a.parquet"), bytes.into())
            .await
            .unwrap();
        let config = SessionConfig::from(default_session_options()).with_target_partitions(4);
        let ctx = SessionContext::new_with_config(config);
        let url = ObjectStoreUrl::parse("memory://").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), store as Arc<dyn ObjectStore>);

        let source = Arc::new(ParquetSource::new(batch.schema()));
        let config = FileScanConfigBuilder::new(url, source)
            .with_file(PartitionedFile::new("a.parquet", size))
            .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        // A file of ten rows is one slice, read in one part however many cores the query has.
        let alone = prepare_here(&ctx, scan, Role::Local, 1).await.unwrap();
        assert_eq!(alone.output_partitioning().partition_count(), 1);
        // Alone, a query has the four cores; beside another two, and one among eight queries.
        let share = |cores, running| {
            Site {
                role: Role::Local,
                process: ProcessResources::with_cores(cores),
                processes: 1,
                concurrent: running,
            }
            .cores_for_query()
        };
        assert_eq!(share(4, 1), 4);
        assert_eq!(share(4, 2), 2);
        assert_eq!(share(4, 8), 1);
        assert_eq!(share(4, 0), 4);
    }

    /// A scan of a store that a read registered with storage credentials of its own keeps its
    /// uncached reader through local planning, which would otherwise read it through the factory
    /// of large scans and plan its parts with the shared footer cache: nothing it reads reaches the
    /// footer, condition or page caches that other sessions share.
    #[tokio::test]
    async fn scoped_scans_stay_out_of_the_shared_caches() {
        use datafusion::common::tree_node::TreeNode;
        use datafusion::datasource::physical_plan::parquet::{
            CachedParquetFileReaderFactory, ParquetFileReaderFactory,
        };
        use datafusion::parquet::file::properties::WriterProperties;
        use datafusion::physical_plan::collect;
        use lakeserve_common_datafusion::scan::{
            ParquetReaderFactoryProvider, parquet_scan, uncached_parquet_reader_factory,
        };

        let rows = 200_000;
        let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
        let mut bytes = vec![];
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(10_000))
            .build();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = bytes.len() as u64;
        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("a.parquet"), bytes.into())
            .await
            .unwrap();

        // The factory of large scans, which reads through the shared footer cache.
        let shared = SessionContext::new();
        let large: Arc<dyn ParquetFileReaderFactory> =
            Arc::new(CachedParquetFileReaderFactory::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                shared.runtime_env().cache_manager.get_file_metadata_cache(),
            ));
        let provider = ParquetReaderFactoryProvider {
            manages_io: true,
            create: Arc::new({
                let large = Arc::clone(&large);
                move |_, _, _| Arc::clone(&large)
            }),
            large_scans: Some((
                0,
                Arc::new({
                    let large = Arc::clone(&large);
                    move |_, _, _| Arc::clone(&large)
                }),
            )),
            bytes_in_flight: None,
            read_room: None,
            cached_bytes: None,
            probe_cache: None,
        };
        let config = SessionConfig::from(default_session_options())
            .with_target_partitions(4)
            .with_extension(Arc::new(provider));
        let ctx = SessionContext::new_with_config(config);
        let url = ObjectStoreUrl::parse("s3+scoped-0000000000000001://bucket").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);

        let uncached = uncached_parquet_reader_factory(&ctx.copied_config(), store);
        let source = Arc::new(
            ParquetSource::new(batch.schema())
                .with_parquet_file_reader_factory(Arc::clone(&uncached)),
        );
        let config = FileScanConfigBuilder::new(url, source)
            .with_file(PartitionedFile::new("a.parquet", size))
            .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let plan = prepare_here(&ctx, scan, Role::Local, 1).await.unwrap();
        let mut factories = vec![];
        plan.apply(|node| {
            if let Some((_, source)) = parquet_scan(node) {
                factories.push(source.parquet_file_reader_factory().cloned());
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(!factories.is_empty());
        for factory in factories {
            assert!(Arc::ptr_eq(&factory.unwrap(), &uncached));
        }
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            rows as usize
        );
        for runtime in [ctx.runtime_env(), shared.runtime_env()] {
            assert_eq!(runtime.cache_manager.get_file_metadata_cache().len(), 0);
            if let Some(conditions) = runtime.cache_manager.get_condition_cache() {
                assert_eq!(conditions.memory_used(), 0);
            }
        }
    }

    /// `rows` rows of a key and a padded name in four partitions, hash-partitioned on the key.
    fn keyed(prefix: &str, rows: i64) -> Arc<dyn ExecutionPlan> {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::repartition::RepartitionExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}_key"), DataType::Int64, false),
            Field::new(format!("{prefix}_name"), DataType::Utf8, false),
        ]));
        let partitions = (0..4)
            .map(|part| {
                let keys = (part..rows).step_by(4).collect::<Vec<_>>();
                let names = keys.iter().map(|key| format!("{prefix}-{key:0>64}"));
                vec![
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int64Array::from(keys.clone())),
                            Arc::new(StringArray::from_iter_values(names)),
                        ],
                    )
                    .unwrap(),
                ]
            })
            .collect::<Vec<_>>();
        let source = MemorySourceConfig::try_new_exec(&partitions, schema, None).unwrap();
        let key = Arc::new(Column::new(&format!("{prefix}_key"), 0)) as _;
        Arc::new(RepartitionExec::try_new(source, Partitioning::Hash(vec![key], 4)).unwrap())
    }

    #[tokio::test]
    async fn a_query_s_joins_spill_what_does_not_fit_from_its_first_run() {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::execution::memory_pool::FairSpillPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

        let join: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                keyed("l", 40_000),
                keyed("r", 60_000),
                vec![(
                    Arc::new(Column::new("l_key", 0)) as _,
                    Arc::new(Column::new("r_key", 0)) as _,
                )],
                None,
                &JoinType::Inner,
                Some(vec![3, 0]),
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        );
        // The join's build side, some 4 MB, does not fit a pool of 2 MB.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(2 << 20)))
            .build_arc()
            .unwrap();
        let config = SessionConfig::from(default_session_options())
            .with_target_partitions(4)
            .with_batch_size(1024);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        let spilling = |plan: &Arc<dyn ExecutionPlan>| {
            let mut found = false;
            plan.apply(|node| {
                found |= node
                    .downcast_ref::<HashJoinExec>()
                    .is_some_and(|join| join.spill_level().is_some());
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            found
        };
        // The join spills what does not fit from its first run.
        let first = prepare_here(&ctx, join, Role::Local, 1).await.unwrap();
        assert!(spilling(&first));
        let rows = collect(Arc::clone(&first), ctx.task_ctx()).await.unwrap();
        assert_eq!(
            rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
            40_000
        );
        let spilled = first
            .apply(|node| {
                let bytes = node.metrics().and_then(|m| m.spilled_bytes()).unwrap_or(0);
                Ok(if bytes > 0 {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })
            .unwrap();
        assert_eq!(spilled, TreeNodeRecursion::Stop);
    }
}
