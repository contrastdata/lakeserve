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
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::Stream;
use lakeserve_common_datafusion::history::{CardinalityHistory, observe, observe_in};

use crate::reports::GatheredKeys;

/// `stream`, the output of `plan`, keeping what `plan`'s scans and joins output once it ends,
/// fails or is dropped, if the session keeps a history.
pub(crate) fn observed(
    ctx: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    stream: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let history = ctx
        .state_ref()
        .read()
        .config()
        .get_extension::<CardinalityHistory>();
    match history {
        Some(history) => Box::pin(ObservedStream {
            inner: stream,
            plan: Some(plan),
            history,
        }),
        None => stream,
    }
}

struct ObservedStream {
    inner: SendableRecordBatchStream,
    /// The plan until what it output is kept.
    plan: Option<Arc<dyn ExecutionPlan>>,
    history: Arc<CardinalityHistory>,
}

impl ObservedStream {
    /// Keeps what the plan's operators output, as lower bounds only unless it ran to its end.
    fn keep(&mut self, ended: bool) {
        let Some(plan) = self.plan.take() else {
            return;
        };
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
    }
}

impl Stream for ObservedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let poll = self.inner.as_mut().poll_next(cx);
        match &poll {
            Poll::Ready(None) => self.keep(true),
            Poll::Ready(Some(Err(_))) => self.keep(false),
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
        self.inner.schema()
    }
}
