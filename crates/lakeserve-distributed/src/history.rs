//! Keeping what a query's scans and joins output in the session's history of row counts (see
//! `lakeserve_common_datafusion::history`): once the query has run to its end, as observed; and if
//! it fails or is stopped first, as lower bounds only, which its operators' rows so far are. A
//! plan that runs out of memory teaches the next plan that its joins are at least that large, so
//! that the failure is not repeated.
//!
//! The coordinator keeps what it ran itself: a plan that runs in this process whole, or the
//! part of a distributed plan above its stages, whose operators on workers report no rows here.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::Stream;
use lakeserve_common_datafusion::history::{CardinalityHistory, observe, observe_in};

use crate::reports::GatheredKeys;
use crate::runner::rerun::drop_in_background;

/// `stream`, the output of `plan` run in `task`, keeping what `plan`'s scans and joins output once it ends,
/// fails or is dropped, if the session keeps a history.
pub(crate) fn observed(
    ctx: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    task: Arc<TaskContext>,
    stream: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let history = ctx
        .state_ref()
        .read()
        .config()
        .get_extension::<CardinalityHistory>();
    match history {
        Some(history) => Box::pin(ObservedStream {
            schema: stream.schema(),
            plan: Some(plan),
            inner: Some(stream),
            task,
            history,
        }),
        None => stream,
    }
}

struct ObservedStream {
    schema: SchemaRef,
    /// The plan until what it output is kept.
    plan: Option<Arc<dyn ExecutionPlan>>,
    /// The output of the plan until it ends.
    inner: Option<SendableRecordBatchStream>,
    /// The query's task context, whose memory pool is how the server knows what the query holds.
    /// It goes after the plan, whose operators may hold what they built, and after the output.
    task: Arc<TaskContext>,
    history: Arc<CardinalityHistory>,
}

impl ObservedStream {
    /// Keeps what the plan's operators output, as lower bounds only unless it ran to its end, and
    /// returns the plan if this is the first call.
    fn keep(&mut self, ended: bool) -> Option<Arc<dyn ExecutionPlan>> {
        let plan = self.plan.take()?;
        // What the history keeps is the server's, not the query's that ends.
        let history = &self.history;
        lakeserve_memory::detached(|| {
            // The operators over the stages that workers ran are keyed by what the stages are.
            let gathered = GatheredKeys::of(&plan);
            let mut observations = match gathered.is_empty() {
                true => observe(&plan),
                false => observe_in(&plan, &gathered),
            };
            if !ended {
                for observation in &mut observations {
                    observation.exact = false;
                }
            }
            log::debug!(
                "history: keeping {} observations, {} exact{}",
                observations.len(),
                observations.iter().filter(|o| o.exact).count(),
                if ended {
                    ""
                } else {
                    ", of a plan that did not end"
                }
            );
            history.record(observations);
        });
        Some(plan)
    }
}

impl Stream for ObservedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(inner) = &mut self.inner else {
            return Poll::Ready(None);
        };
        let poll = inner.as_mut().poll_next(cx);
        match &poll {
            Poll::Ready(None) => {
                // The plan of many files and partitions is slow to drop, and the client waits for
                // the end of the output.
                let plan = self.keep(true);
                let task = Arc::clone(&self.task);
                drop_in_background((plan, self.inner.take(), task));
            }
            Poll::Ready(Some(Err(_))) => drop(self.keep(false)),
            Poll::Ready(Some(Ok(_))) | Poll::Pending => {}
        }
        poll
    }
}

impl Drop for ObservedStream {
    fn drop(&mut self) {
        // Dropped before its end: cancelled, or no longer read.
        self.keep(false);
    }
}

impl RecordBatchStream for ObservedStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::{Mutex, Weak, mpsc};
    use std::thread::ThreadId;
    use std::time::Duration;

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::compute::SortOptions;
    use datafusion::common::DataFusionError;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{col, lit};
    use datafusion::physical_expr::{
        EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
    };
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::topk_aggregation::TopKAggregation;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, PlanProperties, ReplaceChildrenOptions, execute_stream,
    };
    use datafusion::prelude::SessionConfig;
    use futures::{StreamExt, TryStreamExt};
    use lakeserve_common_datafusion::history::{Feedback, HistoryOptions, describe};
    use lakeserve_execution::memory_pool::ServerMemoryPool;
    use lakeserve_execution::options::default_session_options;
    use lakeserve_session::session_factory::SessionJobRunnerFactory;

    use super::*;
    use crate::reports::tests::scan_of_written;
    use crate::runner::{BackgroundOptions, DistributedJobRunnerFactory};

    fn session() -> (SessionContext, Arc<CardinalityHistory>) {
        let history = Arc::new(CardinalityHistory::new(HistoryOptions {
            size_limit: 1 << 20,
            max_drift: 0.2,
            switch_margin: 2.0,
            join_reorder: true,
            validate_plans: false,
        }));
        let config = SessionConfig::new().with_extension(Arc::clone(&history));
        (SessionContext::new_with_config(config), history)
    }

    /// What `history` knows of the rows of `plan`.
    fn known(history: &CardinalityHistory, plan: &Arc<dyn ExecutionPlan>) -> Option<Feedback> {
        let described = describe(plan.as_ref()).unwrap();
        history.lookup(described.key(), &described.tables())
    }

    #[tokio::test]
    async fn the_next_run_of_a_query_knows_what_the_last_one_output() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, history) = session();
        // Each run reads more rows of the table's snapshot than the one before.
        for rows in [10, 20, 30] {
            let plan = scan_of_written(dir.path(), "k", rows, |i| i);
            let stream = execute_stream(Arc::clone(&plan), ctx.task_ctx()).unwrap();
            let mut stream = observed(&ctx, Arc::clone(&plan), ctx.task_ctx(), stream);
            while let Some(batch) = stream.next().await {
                batch.unwrap();
            }
            // The client has the end of the output, and may send the query again at once.
            assert_eq!(known(&history, &plan), Some(Feedback::Exact(rows as f64)));
        }
    }

    #[tokio::test]
    async fn a_grouping_below_a_top_k_is_known_by_all_its_groups() {
        const ROWS: usize = 20_000;
        let dir = tempfile::tempdir().unwrap();
        let (ctx, history) = session();
        // 10,000 groups of one row, and one of all the others.
        let scan = scan_of_written(dir.path(), "k", ROWS as i64, |i| i.min(10_000));
        let schema = scan.schema();
        let count = AggregateExprBuilder::new(count_udaf(), vec![lit(1i64)])
            .schema(Arc::clone(&schema))
            .alias("rows")
            .build()
            .unwrap();
        let k = col("k", &schema).unwrap();
        let grouping = |mode, input: Arc<dyn ExecutionPlan>| {
            let keys = PhysicalGroupBy::new_single(vec![(Arc::clone(&k), "k".to_string())]);
            let count = vec![Arc::new(count.clone())];
            let schema = Arc::clone(&schema);
            Arc::new(AggregateExec::try_new(mode, keys, count, vec![None], input, schema).unwrap())
        };
        let partial = grouping(AggregateMode::Partial, scan);
        let by = Partitioning::Hash(vec![Arc::clone(&k)], 2);
        let exchange = Arc::new(RepartitionExec::try_new(partial, by).unwrap());
        let groups = grouping(AggregateMode::FinalPartitioned, exchange);
        let order = LexOrdering::from([PhysicalSortExpr::new(
            col("rows", &groups.schema()).unwrap(),
            SortOptions::new(true, false),
        )]);
        let sort = SortExec::new(order.clone(), groups)
            .with_preserve_partitioning(true)
            .with_fetch(Some(3));
        let top = SortPreservingMergeExec::new(order, Arc::new(sort)).with_fetch(Some(3));
        let options = ctx.copied_config().options().as_ref().clone();
        let top = TopKAggregation::new()
            .optimize(Arc::new(top), &options)
            .unwrap();

        let stream = execute_stream(Arc::clone(&top), ctx.task_ctx()).unwrap();
        let stream = observed(&ctx, Arc::clone(&top), ctx.task_ctx(), stream);
        stream.try_collect::<Vec<_>>().await.unwrap();

        let groups = Arc::clone(top.children()[0].children()[0]);
        let output = groups.metrics().unwrap().output_rows().unwrap();
        assert!(output < 10_001, "no group was left out");
        assert_eq!(known(&history, &groups), Some(Feedback::Exact(10_001.0)));
    }

    /// A leaf that outputs `batches`, or fails if there are none. Dropped, it sends whether the
    /// memory pool it ran in is still there, and the thread it is dropped on.
    #[derive(Debug)]
    struct Leaf {
        batches: Vec<RecordBatch>,
        properties: Arc<PlanProperties>,
        pool: Mutex<Option<Weak<dyn MemoryPool>>>,
        dropped: mpsc::Sender<(bool, ThreadId)>,
    }

    impl Drop for Leaf {
        fn drop(&mut self) {
            let pool = self.pool.get_mut().unwrap().take().unwrap();
            let counted = pool.upgrade().is_some();
            let _ = self.dropped.send((counted, std::thread::current().id()));
        }
    }

    impl DisplayAs for Leaf {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "Leaf")
        }
    }

    impl ExecutionPlan for Leaf {
        fn name(&self) -> &'static str {
            "Leaf"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
        fn replace_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(&self, _: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
            *self.pool.lock().unwrap() = Some(Arc::downgrade(task.memory_pool()));
            let error = DataFusionError::Execution("no".to_string());
            let error = self.batches.is_empty().then_some(Err(error));
            let output = self.batches.clone().into_iter().map(Ok).chain(error);
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                futures::stream::iter(output.collect::<Vec<_>>()),
            )))
        }
    }

    #[tokio::test]
    async fn the_plan_of_a_query_that_ended_goes_off_its_client_s_path_before_its_memory_pool() {
        let (_, history) = session();
        let config = SessionConfig::from(default_session_options()).with_extension(history);
        let pool: Arc<dyn MemoryPool> = Arc::new(ServerMemoryPool::new(
            Arc::new(UnboundedMemoryPool::default()),
            0,
            None,
        ));
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(pool);
        let ctx = SessionContext::new_with_config_rt(config, runtime.build_arc().unwrap());
        let background = BackgroundOptions {
            runtime: tokio::runtime::Handle::current(),
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        };
        let runner = DistributedJobRunnerFactory::new(None, background)
            .create("end".into())
            .unwrap();
        let here = std::thread::current().id();
        let column: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("a", column)]).unwrap();
        for (batches, read) in [
            (vec![batch.clone(); 2], 3),
            // Stopped after a batch.
            (vec![batch.clone(); 2], 1),
            (vec![], 1),
        ] {
            let (dropped, drops) = mpsc::channel();
            let failed = batches.is_empty();
            let plan = Arc::new(Leaf {
                batches,
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(batch.schema()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
                pool: Mutex::default(),
                dropped,
            });
            let mut stream = runner.execute(&ctx, plan).await.unwrap();
            let mut last = None;
            for _ in 0..read {
                last = stream.next().await;
            }
            assert_eq!(matches!(last, Some(Err(_))), failed);
            assert_eq!(last.is_none(), read == 3);
            drop(stream);
            let (counted, thread) = drops.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(counted, "reads: {read}, fails: {failed}");
            assert!(thread != here || last.is_some());
        }
    }

    #[tokio::test]
    async fn only_scans_of_table_versions_are_observed() {
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::union::UnionExec;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plain.parquet");
        let (ctx, history) = session();
        let table = scan_of_written(dir.path(), "k", 10, |i| i);
        std::fs::copy(dir.path().join("k.parquet"), &path).unwrap();
        let read = ctx
            .read_parquet(path.to_str().unwrap(), Default::default())
            .await
            .unwrap();
        let files = async || read.clone().create_physical_plan().await.unwrap();
        let run = async |plan: Arc<dyn ExecutionPlan>| {
            let stream = execute_stream(Arc::clone(&plan), ctx.task_ctx()).unwrap();
            let rows = observed(&ctx, plan, ctx.task_ctx(), stream)
                .try_fold(0, async |rows, batch| Ok(rows + batch.num_rows()));
            rows.await.unwrap()
        };
        assert_eq!(run(files().await).await, 10);
        assert!(history.is_empty());
        // Beside a scan of files, the scan of a table version is.
        let both = UnionExec::try_new(vec![files().await, Arc::clone(&table)]).unwrap();
        assert_eq!(run(Arc::new(CoalescePartitionsExec::new(both))).await, 20);
        assert_eq!(known(&history, &table), Some(Feedback::Exact(10.0)));
    }

    #[tokio::test]
    async fn a_query_that_is_stopped_keeps_what_it_output_so_far() {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, history) = session();
        let plan = scan_of_written(dir.path(), "k", 20_000, |i| i);
        let stream = execute_stream(Arc::clone(&plan), ctx.task_ctx()).unwrap();
        let mut stream = observed(&ctx, Arc::clone(&plan), ctx.task_ctx(), stream);
        let first = stream.next().await.unwrap().unwrap().num_rows();
        assert!(first < 20_000);
        assert_eq!(known(&history, &plan), None);
        drop(stream);
        assert!(matches!(
            known(&history, &plan),
            Some(Feedback::AtLeast(rows)) if rows >= first as f64 && rows < 20_000.0
        ));
    }
}
