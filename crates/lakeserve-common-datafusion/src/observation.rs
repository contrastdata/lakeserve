//! Aggregates over the rows that flow through a point of a query: what `DataFrame.observe`
//! collects.
//!
//! An [`Observation`] is the named result. Its metrics are an ordinary plan over a scan of
//! [`ObservedRows`], so that they take every aggregate that a query does. The operator that
//! observes runs this plan next to the query, and hands it the rows through the scan's
//! [`RowFeed`].

use std::fmt::{self, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result, exec_err, internal_err, project_schema};
use datafusion_expr::{Expr, TableType};
use futures::{StreamExt, TryFutureExt};
use tokio::sync::{mpsc, watch};

/// The batches that wait for the metrics at most, before the query waits too.
const WAITING_BATCHES: usize = 2;

/// The metrics' row, or why there is none.
type Outcome = std::result::Result<RecordBatch, Arc<DataFusionError>>;

/// Named metrics of a query, computed while it runs.
#[derive(Debug)]
pub struct Observation {
    name: String,
    /// The id that the client gave the observed relation.
    plan_id: Option<i64>,
    /// The names of the metrics, in order.
    keys: Vec<String>,
    /// A digest of what is observed, which two observations of the same have in common.
    source: u64,
    run: Mutex<Option<Run>>,
}

#[derive(Debug)]
struct Run {
    observing: Observing,
    /// Stops the computation once the observation is dropped, or computed anew.
    _task: SpawnedTask<()>,
}

/// One computation of the metrics.
#[derive(Debug, Clone)]
pub struct Observing {
    feed: Option<Arc<RowFeed>>,
    outcome: watch::Receiver<Option<Outcome>>,
}

impl Observing {
    /// Where the metrics read the rows from, if they read any.
    pub fn feed(&self) -> Option<&Arc<RowFeed>> {
        self.feed.as_ref()
    }

    /// Ends the rows, and waits for the metrics over them. `None` if they are not computed any
    /// more, such as because the query runs again.
    pub async fn finish(mut self) -> Option<Result<RecordBatch>> {
        if let Some(feed) = &self.feed {
            feed.close();
        }
        let outcome = self.outcome.wait_for(Option::is_some).await.ok()?;
        let row = outcome.clone()?;
        Some(row.map_err(DataFusionError::Shared))
    }
}

impl Observation {
    pub fn new(name: String, plan_id: Option<i64>, keys: Vec<String>, source: u64) -> Self {
        Self {
            name,
            plan_id,
            keys,
            source,
            run: Mutex::new(None),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn plan_id(&self) -> Option<i64> {
        self.plan_id
    }

    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    /// Whether this observes the same as `other`, such as in a join of a DataFrame with itself.
    pub fn same_source(&self, other: &Self) -> bool {
        self.source == other.source && self.keys == other.keys
    }

    /// Starts to compute the metrics with `plan`. A query that runs again, such as after it ran
    /// out of memory, starts over.
    pub fn start(&self, plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> Observing {
        let feed = RowFeed::of(&plan);
        let (sender, outcome) = watch::channel(None);
        let task = SpawnedTask::spawn(async move {
            let row = datafusion::physical_plan::collect(plan, context)
                .map_err(Arc::new)
                .await
                .and_then(|batches| match batches.as_slice() {
                    [batch] if batch.num_rows() == 1 => Ok(batch.clone()),
                    _ => {
                        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                        Err(Arc::new(DataFusionError::Internal(format!(
                            "observed metrics have {rows} rows in {} batches",
                            batches.len()
                        ))))
                    }
                });
            sender.send_replace(Some(row));
        });
        let observing = Observing { feed, outcome };
        let run = Run {
            observing: observing.clone(),
            _task: task,
        };
        *self.run.lock().unwrap_or_else(PoisonError::into_inner) = Some(run);
        observing
    }

    /// The row of metrics over the rows that the query read, which it reads no more of. `None` if
    /// it never ran the operator that observes, such as under `LIMIT 0`.
    pub async fn finish(&self) -> Result<Option<RecordBatch>> {
        let observing = {
            let run = self.run.lock().unwrap_or_else(PoisonError::into_inner);
            run.as_ref().map(|run| run.observing.clone())
        };
        match observing {
            Some(observing) => observing.finish().await.transpose(),
            None => Ok(None),
        }
    }
}

/// The way of the observed rows from the query to the metrics.
#[derive(Debug)]
pub struct RowFeed {
    schema: SchemaRef,
    sender: Mutex<Option<mpsc::Sender<RecordBatch>>>,
    receiver: Mutex<Option<mpsc::Receiver<RecordBatch>>>,
}

impl RowFeed {
    fn new(schema: SchemaRef) -> Self {
        let (sender, receiver) = mpsc::channel(WAITING_BATCHES);
        Self {
            schema,
            sender: Mutex::new(Some(sender)),
            receiver: Mutex::new(Some(receiver)),
        }
    }

    /// The feed that `plan` reads, if it reads one.
    fn of(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<Self>> {
        match plan.downcast_ref::<ObservedRowsExec>() {
            Some(rows) => Some(Arc::clone(&rows.feed)),
            None => plan.children().into_iter().find_map(Self::of),
        }
    }

    /// The columns to give, in order.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Where to give the rows, unless the feed is closed.
    pub fn sender(&self) -> Option<mpsc::Sender<RecordBatch>> {
        self.sender
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Ends the rows, once the senders given out are dropped.
    pub fn close(&self) {
        *self.sender.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// The observed rows as a table, which the plan of the metrics scans. Each plan made of a scan
/// has a [`RowFeed`] of its own.
#[derive(Debug)]
pub struct ObservedRows {
    schema: SchemaRef,
}

impl ObservedRows {
    pub fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }
}

#[async_trait]
impl TableProvider for ObservedRows {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let feed = Arc::new(RowFeed::new(Arc::clone(&self.schema)));
        Ok(Arc::new(ObservedRowsExec::try_new(feed, projection)?))
    }
}

/// Reads the rows given to a [`RowFeed`], in the process that gives them.
#[derive(Debug)]
pub struct ObservedRowsExec {
    feed: Arc<RowFeed>,
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl ObservedRowsExec {
    fn try_new(feed: Arc<RowFeed>, projection: Option<&[usize]>) -> Result<Self> {
        let schema = project_schema(&feed.schema, projection)?;
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Self {
            feed,
            projection: projection.map(<[usize]>::to_vec),
            properties: Arc::new(properties),
        })
    }
}

impl DisplayAs for ObservedRowsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "ObservedRowsExec")
    }
}

impl ExecutionPlan for ObservedRowsExec {
    fn name(&self) -> &'static str {
        "ObservedRowsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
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

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match children.is_empty() {
            true => Ok(self),
            false => internal_err!("ObservedRowsExec has no children"),
        }
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let receiver = self
            .feed
            .receiver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(receiver) = receiver else {
            return exec_err!("the observed rows can be read only once");
        };
        let projection = self.projection.clone();
        let batches = futures::stream::unfold(receiver, async |mut receiver| {
            receiver.recv().await.map(|batch| (batch, receiver))
        })
        .map(move |batch| match &projection {
            Some(projection) => Ok(batch.project(projection)?),
            None => Ok(batch),
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

impl PartialEq for Observation {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.same_source(other)
    }
}

impl Eq for Observation {}

impl PartialOrd for Observation {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let key = |x: &Self| (x.name.clone(), x.keys.clone(), x.source);
        key(self).partial_cmp(&key(other))
    }
}

impl Hash for Observation {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (&self.name, &self.keys, self.source).hash(state);
    }
}
