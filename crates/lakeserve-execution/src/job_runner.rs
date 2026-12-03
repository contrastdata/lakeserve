use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use datafusion::common::{Result, internal_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use lakeserve_common_datafusion::session::job::{Analyzed, JobAnalysis, JobRunner};
use lakeserve_common_datafusion::session::topology::{Classification, ProcessResources, Topology};
use lakeserve_telemetry::{TracingExecOptions, trace_execution_plan, traced_plan_as_run};

/// Executes the plan of a job of the session.
pub type ExecuteJob =
    fn(&SessionContext, Arc<dyn ExecutionPlan>) -> Result<SendableRecordBatchStream>;

type PrepareJob<T> =
    fn(&SessionContext, Arc<dyn ExecutionPlan>) -> Result<(T, Arc<dyn ExecutionPlan>)>;
type RanJob = (Arc<dyn ExecutionPlan>, SendableRecordBatchStream);
type RunJob = dyn Fn(&SessionContext, Arc<dyn ExecutionPlan>, TracingExecOptions) -> Result<RanJob>
    + Send
    + Sync;

/// Runs each job in the current process.
pub struct LocalJobRunner {
    session_id: String,
    stopped: AtomicBool,
    run_job: Box<RunJob>,
}

impl LocalJobRunner {
    /// A runner whose jobs run in their session's task context.
    pub fn new(session_id: String) -> Self {
        Self::with_execution(session_id, |ctx, plan| execute_stream(plan, ctx.task_ctx()))
    }

    /// A runner whose jobs `execute` runs, such as in a task context of their own.
    pub fn with_execution(session_id: String, execute: ExecuteJob) -> Self {
        Self::with_prepared_execution(
            session_id,
            |_, plan| Ok(((), plan)),
            move |ctx, plan, ()| execute(ctx, plan),
        )
    }

    /// Prepares the plan and its execution context together, before instrumentation wraps
    /// the operators whose metrics EXPLAIN ANALYZE will report.
    pub fn with_prepared_execution<T: 'static>(
        session_id: String,
        prepare: PrepareJob<T>,
        execute: impl Fn(
            &SessionContext,
            Arc<dyn ExecutionPlan>,
            T,
        ) -> Result<SendableRecordBatchStream>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            session_id,
            stopped: AtomicBool::new(false),
            run_job: Box::new(move |ctx, plan, options| {
                let (task, plan) = prepare(ctx, plan)?;
                let plan = trace_execution_plan(plan, options)?;
                let stream = execute(ctx, Arc::clone(&plan), task)?;
                Ok((plan, stream))
            }),
        }
    }

    /// Runs `plan` as [`JobRunner::execute`] does, counting in `progress` each batch that any of
    /// its operators returns.
    pub async fn execute_counting(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        progress: Arc<AtomicU64>,
    ) -> Result<SendableRecordBatchStream> {
        self.run(ctx, plan, Some(progress))
            .map(|(_, stream)| stream)
    }

    /// Runs `plan` as [`JobRunner::execute`] does, counting in `progress` if given, and returns
    /// the plan as it runs, whose operators hold what they measure, for display once its stream
    /// ends.
    pub fn execute_as_run(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        progress: Option<Arc<AtomicU64>>,
        analysis: Option<&JobAnalysis>,
    ) -> Result<(Arc<dyn ExecutionPlan>, SendableRecordBatchStream)> {
        let (traced, stream) = self.run_analyzed(ctx, plan, progress, analysis)?;
        Ok((traced_plan_as_run(&traced), stream))
    }

    pub async fn execute_with(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        progress: Option<Arc<AtomicU64>>,
        analysis: Option<&JobAnalysis>,
    ) -> Result<SendableRecordBatchStream> {
        self.run_analyzed(ctx, plan, progress, analysis)
            .map(|(_, stream)| stream)
    }

    fn run_analyzed(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        progress: Option<Arc<AtomicU64>>,
        analysis: Option<&JobAnalysis>,
    ) -> Result<(Arc<dyn ExecutionPlan>, SendableRecordBatchStream)> {
        let Some(analysis) = analysis else {
            return self.run(ctx, plan, progress);
        };
        let mut state = ctx.state();
        state
            .config_mut()
            .set_extension(Arc::clone(analysis.not_run()));
        let (ran, stream) = self.run(&SessionContext::new_with_state(state), plan, progress)?;
        analysis.ran(Arc::clone(&ran));
        Ok((ran, stream))
    }

    fn run(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        progress: Option<Arc<AtomicU64>>,
    ) -> Result<(Arc<dyn ExecutionPlan>, SendableRecordBatchStream)> {
        if self.stopped.load(Ordering::Relaxed) {
            return internal_err!("job runner is stopped");
        }
        let options = TracingExecOptions {
            session_id: Some(self.session_id.clone()),
            progress,
        };
        (self.run_job)(ctx, plan, options)
    }
}

#[async_trait]
impl JobRunner for LocalJobRunner {
    fn explain(
        &self,
        _ctx: &SessionContext,
        _plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        self.run(ctx, plan, None).map(|(_, stream)| stream)
    }

    async fn execute_analyzed(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Arc<JobAnalysis>,
    ) -> Result<SendableRecordBatchStream> {
        self.execute_with(ctx, plan, None, Some(&analysis)).await
    }

    async fn analyze(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Analyzed> {
        let (plan, stream) = self.execute_as_run(ctx, plan, None, None)?;
        stream.try_for_each(|_| async { Ok(()) }).await?;
        Ok(Analyzed {
            plan,
            elsewhere: None,
        })
    }

    async fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "a local job runner's topology is this process"
    )]
    fn topology(&self) -> Arc<Topology> {
        // scope: a runner whose every job runs in this process, on all its cores.
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Arc::new(Topology::local(ProcessResources::with_cores(cores), 0))
    }

    fn classify(
        &self,
        _plan: &Arc<dyn ExecutionPlan>,
        _config: &SessionConfig,
    ) -> Result<Classification> {
        Ok(Classification::local())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::common::collect;

    use super::*;

    #[tokio::test]
    async fn a_counted_job_counts_the_batches_of_every_operator() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .unwrap();
        let partitions = [vec![batch.clone()], vec![batch]];
        let scan = MemorySourceConfig::try_new_exec(&partitions, schema, None).unwrap();
        let plan = Arc::new(CoalescePartitionsExec::new(scan));
        let runner = LocalJobRunner::new("session".to_string());
        let progress = Arc::new(AtomicU64::new(0));
        let ctx = SessionContext::new();
        let stream = runner
            .execute_counting(&ctx, plan, Arc::clone(&progress))
            .await
            .unwrap();
        assert_eq!(collect(stream).await.unwrap().len(), 2);
        // Two batches out of the scan and the same two out of the coalesce.
        assert_eq!(progress.load(Ordering::Relaxed), 4);
    }
}
