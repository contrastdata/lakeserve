use std::cell::RefCell;
use std::future::Future;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion_common::Result;
use datafusion_common::tree_node::Transformed;
use datafusion_expr::LogicalPlan;

/// A trait for rewriting logical plans after logical optimization.
/// This is needed so that the rewritten plan does not confuse the multi-pass
/// logical optimization process.
#[async_trait]
pub trait LogicalRewriter: Send + Sync {
    fn name(&self) -> &str;

    async fn rewrite(
        &self,
        plan: LogicalPlan,
        session: &dyn Session,
    ) -> Result<Transformed<LogicalPlan>>;
}

/// The plans that logical rewriters produced while a session planned a query, for EXPLAIN.
///
/// The rewriters run inside the query planner, after the logical optimizer whose trace EXPLAIN
/// records. A session whose config carries this extension has [`rewrite_plan`] record the name
/// of each rewriter that changed the plan and the plan it produced.
#[derive(Debug, Default)]
pub struct LogicalRewriteTrace {
    steps: Mutex<Vec<(String, LogicalPlan)>>,
}

impl LogicalRewriteTrace {
    fn record(&self, rewriter: &str, plan: &LogicalPlan) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((rewriter.to_string(), plan.clone()));
    }

    /// Forgets what was recorded, as when the query is planned again.
    pub fn clear(&self) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// The rewriters that changed the plan, in order, each with the plan it produced.
    pub fn take(&self) -> Vec<(String, LogicalPlan)> {
        std::mem::take(&mut *self.steps.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

tokio::task_local! {
    static REWRITTEN: RefCell<Vec<LogicalPlan>>;
}

/// `planning` run, with the logical plans that [`rewrite_plan`] gave it, from which the physical
/// plans were made.
pub async fn rewriting<F: Future>(planning: F) -> (F::Output, Vec<LogicalPlan>) {
    REWRITTEN
        .scope(RefCell::default(), async {
            let planned = planning.await;
            (planned, REWRITTEN.with(RefCell::take))
        })
        .await
}

/// `plan` rewritten by each of `rewriters` in turn, each step that changed it recorded in the
/// session's [`LogicalRewriteTrace`] if it has one.
pub async fn rewrite_plan(
    rewriters: &[impl AsRef<dyn LogicalRewriter> + Sync],
    mut plan: LogicalPlan,
    session: &dyn Session,
) -> Result<LogicalPlan> {
    let trace = session.config().get_extension::<LogicalRewriteTrace>();
    for rewriter in rewriters {
        let rewriter = rewriter.as_ref();
        let rewritten = rewriter.rewrite(plan, session).await?;
        if rewritten.transformed
            && let Some(trace) = &trace
        {
            trace.record(rewriter.name(), &rewritten.data);
        }
        plan = rewritten.data;
    }
    // Nothing asks for it, unless the physical plan is to be kept.
    let _ = REWRITTEN.try_with(|rewritten| rewritten.borrow_mut().push(plan.clone()));
    Ok(plan)
}
