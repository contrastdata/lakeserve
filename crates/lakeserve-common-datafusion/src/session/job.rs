use std::sync::{Arc, Mutex, PoisonError};

use datafusion::common::{Result, not_impl_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::reuse::NotRunNodes;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use futures::future::BoxFuture;

use crate::extension::SessionExtension;
use crate::session::topology::{Classification, Topology};

/// Plans a job's query again, as it would be planned now: from its logical plan, with what the
/// session has learned since, such as the rows a failed run of the job observed.
pub type Replan = Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<dyn ExecutionPlan>>> + Send + Sync>;

#[async_trait::async_trait]
pub trait JobRunner: Send + Sync + 'static {
    /// Executes a plan.
    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream>;

    /// Executes a plan as [`Self::execute`] does, for EXPLAIN ANALYZE, which reads all of its
    /// rows and then shows what `analysis` recorded of how it ran.
    async fn execute_analyzed(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Arc<JobAnalysis>,
    ) -> Result<SendableRecordBatchStream> {
        analysis.ran(Arc::clone(&plan));
        self.execute(ctx, plan).await
    }

    /// Executes a plan that `replan` plans again: a runner that runs a job again, as once it ran
    /// out of memory, runs the plan that `replan` makes then, not the one that failed.
    async fn execute_replannable(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        _replan: Replan,
    ) -> Result<SendableRecordBatchStream> {
        self.execute(ctx, plan).await
    }

    /// The plan as this runner would execute it in the session `ctx`, for EXPLAIN output, or
    /// `None` if it executes the physical plan as it is.
    fn explain(&self, ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>)
    -> Result<Option<String>>;

    /// Runs `plan` to its end for EXPLAIN ANALYZE, as [`JobRunner::execute`] runs it, wherever
    /// that is, and drops its rows. What the operators measured describes that run.
    async fn analyze(
        &self,
        _ctx: &SessionContext,
        _plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Analyzed> {
        not_impl_err!("EXPLAIN ANALYZE is not supported by this job runner")
    }

    /// Analyze a query with reuse metrics, retaining any worker-stage reports.
    async fn analyze_reusing(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Arc<JobAnalysis>,
    ) -> Result<Analyzed> {
        self.execute_analyzed(ctx, Arc::clone(&plan), analysis)
            .await?
            .try_for_each(|_| futures::future::ready(Ok(())))
            .await?;
        Ok(Analyzed {
            plan,
            elsewhere: None,
        })
    }

    /// Whether a buffered write of this size can run on a worker. Planning
    /// may leave work to the writer even before final placement is known.
    fn can_place_buffered_write(&self, _config: &SessionConfig, _bytes: u64) -> bool {
        false
    }

    /// The processes that run this runner's queries, as of now. Planning sizes plans for them,
    /// never for the process that plans: see [`Topology`].
    fn topology(&self) -> Arc<Topology>;

    /// Where `plan` would run if it ran now, planned with the session options of `config`. Exact
    /// when the runner places the plan; a prediction while it is planned.
    fn classify(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        config: &SessionConfig,
    ) -> Result<Classification>;

    async fn stop(&self);

    /// Data files that a job committed, which the runner may make ready for the reads that
    /// follow.
    fn written(&self, _files: Vec<WrittenFile>) {}
}

/// What a job runner records of how it ran a plan, for EXPLAIN ANALYZE to show.
#[derive(Debug, Default)]
pub struct JobAnalysis {
    /// The plan as this process ran it last, whose nodes hold the metrics of the run.
    plan: Mutex<Option<Arc<dyn ExecutionPlan>>>,
    /// The nodes of it that were told that they do not run.
    not_run: Arc<NotRunNodes>,
    /// What the job did with the rows of the plan as those of a query: `rows_reused` if it
    /// took them from what an earlier query kept, and did not run the plan, and `rows_kept` if
    /// it kept them for later queries.
    metrics: ExecutionPlanMetricsSet,
}

impl JobAnalysis {
    /// Records `plan` as the plan that runs, as this process runs it.
    pub fn ran(&self, plan: Arc<dyn ExecutionPlan>) {
        *self.plan.lock().unwrap_or_else(PoisonError::into_inner) = Some(plan);
    }

    /// The plan that ran last, if any did.
    pub fn plan(&self) -> Option<Arc<dyn ExecutionPlan>> {
        self.plan
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Where the nodes that are told that they do not run are recorded: see [`NotRunNodes`].
    pub fn not_run(&self) -> &Arc<NotRunNodes> {
        &self.not_run
    }

    pub fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }
}

/// A job that [`JobRunner::analyze`] ran.
#[derive(Debug, Clone)]
pub struct Analyzed {
    /// The plan as it ran in this process, whose operators hold what they measured.
    pub plan: Arc<dyn ExecutionPlan>,
    /// What ran elsewhere, with what it measured there, such as the stages that workers ran;
    /// `None` if all of it ran in this process.
    pub elsewhere: Option<String>,
}

/// A Parquet data file that a commit added.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenFile {
    /// The URL of the object store, such as `s3://bucket`.
    pub store: String,
    /// The location of the file in the store, as scans of the table name it.
    pub location: String,
    pub size: u64,
    /// Where the file's row groups start, ascending; empty if the commit does not know.
    pub row_groups: Vec<u64>,
}

pub struct JobService {
    runner: Box<dyn JobRunner>,
}

impl JobService {
    pub fn new(runner: Box<dyn JobRunner>) -> Self {
        Self { runner }
    }

    pub fn runner(&self) -> &dyn JobRunner {
        self.runner.as_ref()
    }
}

impl SessionExtension for JobService {
    fn name() -> &'static str {
        "JobService"
    }
}
