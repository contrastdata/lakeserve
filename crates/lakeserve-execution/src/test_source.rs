//! A plan for the tests of reuse: it returns the rows of another plan as a plan with a
//! fingerprint of the test's choosing would, and counts what it is asked and told.

use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics, exec_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, ReplaceChildrenOptions,
};
use futures::StreamExt;

/// The schema of the rows of [`Source::new`]: one column of numbers.
pub(crate) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

#[expect(clippy::unwrap_used)]
pub(crate) fn batch(values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
}

/// Returns the rows of a plan as a plan with the fingerprint `id` would, and counts what it is
/// asked and told.
#[derive(Debug)]
pub(crate) struct Source {
    /// Without one, it has no fingerprint, as a plan whose rows change.
    id: Option<u64>,
    plan: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    /// How long each partition takes to return its first rows.
    wait: Duration,
    /// Whether it fails when it is told that it does not run, or that its rows were taken.
    deaf: bool,
    /// The partitions that ran.
    pub ran: Arc<AtomicUsize>,
    /// The times it was told that it does not run.
    pub told: Arc<AtomicUsize>,
    /// The rows it was told that a consumer took in its place.
    pub reused: Arc<AtomicUsize>,
    /// The times it was asked for its fingerprint.
    pub fingerprinted: Arc<AtomicUsize>,
}

impl Source {
    /// One that returns the rows of `plan`, laid out as `plan` lays them out.
    pub fn over(id: Option<u64>, plan: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            id,
            properties: Arc::clone(plan.properties()),
            plan,
            wait: Duration::ZERO,
            deaf: false,
            ran: Arc::default(),
            told: Arc::default(),
            reused: Arc::default(),
            fingerprinted: Arc::default(),
        }
    }

    /// One that returns `partitions` of batches of the numbers of [`schema`].
    pub fn new(id: Option<u64>, partitions: &[&[&[i64]]]) -> Self {
        let partitioning = Partitioning::UnknownPartitioning(partitions.len());
        Self::laid_out(id, partitions, partitioning, false)
    }

    /// As [`new`](Self::new), of rows that it says are laid out by `partitioning`, and in the
    /// order of their numbers if `ordered`.
    #[expect(clippy::unwrap_used)]
    pub fn laid_out(
        id: Option<u64>,
        partitions: &[&[&[i64]]],
        partitioning: Partitioning,
        ordered: bool,
    ) -> Self {
        let mut orders = EquivalenceProperties::new(schema());
        if ordered {
            let v = col("v", &schema()).unwrap();
            orders.add_ordering([PhysicalSortExpr::new(v, SortOptions::default())]);
        }
        let batches = |batches: &&[&[i64]]| batches.iter().map(|rows| batch(rows)).collect();
        let partitions: Vec<Vec<RecordBatch>> = partitions.iter().map(batches).collect();
        let plan = MemorySourceConfig::try_new_exec(&partitions, schema(), None).unwrap();
        let mut source = Self::over(id, plan);
        source.properties = Arc::new(PlanProperties::new(
            orders,
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        source
    }

    pub fn waiting(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }

    pub fn deaf(mut self) -> Self {
        self.deaf = true;
        self
    }
}

impl DisplayAs for Source {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "Source")
    }
}

impl ExecutionPlan for Source {
    fn name(&self) -> &'static str {
        "Source"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute_arc(&self.plan, args)
    }

    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        self.fingerprinted.fetch_add(1, Ordering::Relaxed);
        let id = self
            .id
            .ok_or_else(|| NoFingerprint::new("rows that change"))?;
        state.write_u64(id);
        Ok(NodeFingerprint::Deterministic)
    }

    fn output_reused(&self, rows: &[RecordBatch], _context: &Arc<TaskContext>) -> Result<()> {
        if self.deaf {
            return exec_err!("no one to tell");
        }
        let rows = rows.iter().map(RecordBatch::num_rows).sum();
        self.reused.fetch_add(rows, Ordering::Relaxed);
        Ok(())
    }

    fn not_run(&self, _context: &Arc<TaskContext>) -> Result<()> {
        if self.deaf {
            return exec_err!("no one to tell");
        }
        self.told.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.ran.fetch_add(1, Ordering::Relaxed);
        let rows = self.plan.execute(partition, context)?;
        if self.wait.is_zero() {
            return Ok(rows);
        }
        let (schema, wait) = (rows.schema(), self.wait);
        let waited = futures::stream::once(async move {
            tokio::time::sleep(wait).await;
            rows
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            waited.flatten(),
        )))
    }
}
