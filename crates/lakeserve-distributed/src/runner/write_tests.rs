#![expect(clippy::unwrap_used)]

use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{internal_err, resources_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::reuse::PlanReuse;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryLink;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, PlanProperties, ReplaceChildrenOptions, common,
};
use datafusion::prelude::SessionConfig;
use lakeserve_execution::options::default_session_options;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_mesh::{Coordinator, Secret};
use tokio::runtime::Handle;

use super::*;
use crate::error::worker_lost;

#[derive(Debug)]
struct CommitFailure {
    /// The name of the node: that of a commit, unless it fails as a node that reads.
    name: &'static str,
    executions: Arc<AtomicUsize>,
    memory: bool,
    properties: Arc<PlanProperties>,
}

const COMMIT: &str = "IcebergCommitExec";

fn runner(coordinator: Coordinator) -> DistributedJobRunner {
    DistributedJobRunner {
        local: Arc::new(LocalJobRunner::new("commit-test".into())),
        cluster: Some(Cluster::new(coordinator)),
        background: Arc::new(Background::new(
            BackgroundOptions {
                runtime: Handle::current(),
                scan_bytes_threshold: u64::MAX,
                max_waiting: 1,
            },
            0,
        )),
        local_queries: Arc::default(),
        here: lakeserve_common_datafusion::session::topology::ProcessResources::with_cores(4),
        warm_written: true,
        analysis: None,
    }
}

fn failure(
    name: &'static str,
    memory: bool,
    schema: Schema,
) -> (Arc<CommitFailure>, Arc<AtomicUsize>) {
    let executions = Arc::new(AtomicUsize::new(0));
    let properties = Arc::new(PlanProperties::new(
        EquivalenceProperties::new(Arc::new(schema)),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Final,
        Boundedness::Bounded,
    ));
    let failure = CommitFailure {
        name,
        executions: Arc::clone(&executions),
        memory,
        properties,
    };
    (Arc::new(failure), executions)
}

impl DisplayAs for CommitFailure {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "commit failure")
    }
}

impl ExecutionPlan for CommitFailure {
    fn name(&self) -> &'static str {
        self.name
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
        children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("commit failure has no children");
        }
        Ok(self)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }
    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let error = if self.memory {
            resources_datafusion_err!("commit failed")
        } else {
            worker_lost("commit failed".into())
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            futures::stream::once(async move { Err(error) }),
        )))
    }
}

#[tokio::test(start_paused = true)]
async fn commit_failures_never_rerun_the_statement() {
    let (coordinator, _) =
        Coordinator::bind("127.0.0.1:0", Secret::new(b"commit"), Handle::current())
            .await
            .unwrap();
    let runner = runner(coordinator);
    let context = SessionContext::new_with_config(SessionConfig::from(default_session_options()));
    for memory in [false, true] {
        let (plan, executions) = failure(COMMIT, memory, Schema::empty());
        let mut stream = runner.execute(&context, plan).await.unwrap();
        assert!(stream.next().await.unwrap().is_err());
        assert_eq!(executions.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_scalar_subquery_that_runs_out_of_memory_fails_its_statement_and_never_reruns() {
    let (coordinator, _) =
        Coordinator::bind("127.0.0.1:0", Secret::new(b"subquery"), Handle::current())
            .await
            .unwrap();
    let runner = runner(coordinator);
    let context = SessionContext::new_with_config(SessionConfig::from(default_session_options()));
    let value = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let (subquery, executions) = failure("Failure", true, value.clone());
    let subquery = ScalarSubqueryLink {
        plan: subquery,
        index: SubqueryIndex::new(0),
    };
    let input = Arc::new(EmptyExec::new(Arc::new(value)));
    let results = ScalarSubqueryResults::new(1);
    let plan = Arc::new(ScalarSubqueryExec::new(input, vec![subquery], results));
    // Only the statement itself runs again alone, once its own rows run out of memory.
    let error = runner.execute(&context, plan).await.err().unwrap();
    assert!(matches!(
        error.find_root(),
        DataFusionError::ResourcesExhausted(_)
    ));
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

/// A statement that commits the rows of its input, if `name` is that of a commit: it returns
/// them, and counts the times it ran. It has the fingerprint that no node that writes has, so
/// that what the runner does with a statement that writes is all that keeps a session from
/// taking its rows.
#[derive(Debug)]
struct Commit {
    name: &'static str,
    input: Arc<dyn ExecutionPlan>,
    executions: Arc<AtomicUsize>,
}

impl DisplayAs for Commit {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "commit")
    }
}

impl ExecutionPlan for Commit {
    fn name(&self) -> &'static str {
        self.name
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn fingerprint(&self, _: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        Ok(NodeFingerprint::Deterministic)
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("commit has one child");
        };
        Ok(Arc::new(Self {
            name: self.name,
            input,
            executions: Arc::clone(&self.executions),
        }))
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        self.input.execute(partition, context)
    }
}

/// The sum of no rows, which is one row: an aggregation that finishes, which is a part of a
/// plan whose rows a session keeps.
fn sum() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let sum = AggregateExprBuilder::new(sum_udaf(), vec![Arc::new(Column::new("v", 0))])
        .schema(Arc::clone(&schema))
        .alias("v")
        .build();
    let sum = AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::default(),
        vec![Arc::new(sum.unwrap())],
        vec![None],
        Arc::new(EmptyExec::new(Arc::clone(&schema))),
        schema,
    );
    Arc::new(sum.unwrap())
}

#[tokio::test]
async fn a_statement_that_writes_runs_each_time_and_takes_no_rows_kept_of_what_it_reads() {
    let (coordinator, _) =
        Coordinator::bind("127.0.0.1:0", Secret::new(b"written"), Handle::current())
            .await
            .unwrap();
    let runner = runner(coordinator);
    let kept = ArtifactCache::new(64 << 20).unwrap();
    // A session that keeps all it can: the rows of its queries, those of the parts of their
    // plans and the tables of their joins.
    let mut options = default_session_options();
    options.set("lakeserve.reuse.enabled", "true").unwrap();
    options.set("lakeserve.reuse.subplans", "true").unwrap();
    options.set("lakeserve.reuse.join_builds", "true").unwrap();
    let config =
        SessionConfig::from(options).with_extension(Arc::new(PlanReuse(Arc::clone(&kept) as _)));
    let context = SessionContext::new_with_config(config);
    let read = sum();
    let executions = Arc::new(AtomicUsize::new(0));
    let named = |name| -> Arc<dyn ExecutionPlan> {
        Arc::new(Commit {
            name,
            input: Arc::clone(&read),
            executions: Arc::clone(&executions),
        })
    };
    let write = named(COMMIT);
    let run = async |plan: &Arc<dyn ExecutionPlan>| {
        let rows = runner.execute(&context, Arc::clone(plan)).await.unwrap();
        let rows = common::collect(rows).await.unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
        let stats = kept.stats();
        (stats.stored, stats.hits)
    };
    // The statement commits each time it runs, and keeps neither its rows nor the sum that it
    // reads.
    for ran in 1..=2 {
        assert_eq!(run(&write).await, (0, 0));
        assert_eq!(executions.load(Ordering::SeqCst), ran);
    }
    // A query of the sum keeps it, once, as its rows, and the next takes it.
    assert_eq!(run(&read).await, (1, 0));
    assert_eq!(run(&read).await, (1, 1));
    // The statement computes it all the same, and commits.
    assert_eq!(run(&write).await, (1, 1));
    assert_eq!(executions.load(Ordering::SeqCst), 3);
    // Under a name that is not a commit's, the node is a query: it takes the sum and keeps its
    // rows, and the next run of it takes those and runs nothing.
    let query = named("Query");
    assert_eq!(run(&query).await, (2, 2));
    assert_eq!(run(&query).await, (2, 3));
    assert_eq!(executions.load(Ordering::SeqCst), 4);
}

/// Records the session that its task context names when it runs.
#[derive(Debug)]
struct SessionProbe {
    seen: Arc<std::sync::Mutex<Option<String>>>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for SessionProbe {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "session probe")
    }
}

impl ExecutionPlan for SessionProbe {
    fn name(&self) -> &'static str {
        "SessionProbe"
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
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("session probe has no children");
        }
        Ok(self)
    }
    fn execute(&self, _: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        *self.seen.lock().unwrap() = Some(context.session_id());
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            futures::stream::empty(),
        )))
    }
}

/// A commit tells the server's commit observers the session that made it, as its task context
/// names it: a query that runs on this process keeps the id of its session.
#[tokio::test]
async fn a_query_runs_in_a_task_of_its_session() {
    let runner = DistributedJobRunnerFactory::new(
        None,
        BackgroundOptions {
            runtime: Handle::current(),
            scan_bytes_threshold: u64::MAX,
            max_waiting: 1,
        },
    )
    .create("probe".into())
    .unwrap();
    let context = SessionContext::new_with_config(SessionConfig::from(default_session_options()));
    let seen = Arc::default();
    let probe = Arc::new(SessionProbe {
        seen: Arc::clone(&seen),
        properties: Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::new(Schema::empty())),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        )),
    });
    let stream = runner.execute(&context, probe).await.unwrap();
    common::collect(stream).await.unwrap();
    assert_eq!(*seen.lock().unwrap(), Some(context.session_id()));
}
