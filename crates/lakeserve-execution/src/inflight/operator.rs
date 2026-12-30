//! The producer sends its batches upstream as usual. Only a reader arriving
//! before the first output can cause those batches to be retained. Sending
//! the complete vector once makes it impossible to mix runs across partitions.

use std::fmt::{self, Debug, Formatter};
use std::pin::Pin;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::task::{Context, Poll};

use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, internal_err};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::reuse::output_reused;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, PlanProperties, ReplaceChildrenOptions,
};
use futures::{Stream, StreamExt};

use super::*;

struct Collect {
    offer: Offer,
    budget: Arc<Budget>,
    parts: Vec<Vec<RecordBatch>>,
    used: usize,
}

/// The only owning path to this object is through the producer's execution.
/// Readers hold just receivers. Even if no partition is ever polled, losing
/// the last producer closes all receivers.
pub(super) struct Capture {
    registration: Option<(Arc<Flights>, Arc<()>)>,
    started: Vec<AtomicBool>,
    open: AtomicUsize,
    sealed: OnceLock<Option<Mutex<Option<Collect>>>>,
}

impl Capture {
    pub(super) fn new(flights: Arc<Flights>, token: Arc<()>, partitions: usize) -> Arc<Self> {
        let mut capture = Self::empty(partitions);
        capture.registration = Some((flights, token));
        Arc::new(capture)
    }

    fn empty(partitions: usize) -> Self {
        Self {
            registration: None,
            started: (0..partitions).map(|_| AtomicBool::new(false)).collect(),
            open: AtomicUsize::new(partitions),
            sealed: OnceLock::new(),
        }
    }

    pub(super) fn observe(partitions: usize) -> Arc<Self> {
        Arc::new(Self::empty(partitions))
    }

    fn seal(&self) -> Option<&Mutex<Option<Collect>>> {
        self.sealed
            .get_or_init(|| {
                let (book, token) = self.registration.as_ref()?;
                let offer = book.close(token)?;
                if offer.sender.receiver_count() == 0 {
                    return None;
                }
                let budget = offer.budget.upgrade()?;
                let parts = (0..self.started.len()).map(|_| vec![]).collect();
                Some(Mutex::new(Some(Collect {
                    offer,
                    budget,
                    parts,
                    used: size_of::<Rows>() + self.started.len() * size_of::<Vec<RecordBatch>>(),
                })))
            })
            .as_ref()
    }

    fn abort(&self) {
        if let Some(data) = self.seal()
            && lock(data).take().is_some()
        {
            INFLIGHT.abandoned.fetch_add(1, Relaxed);
        }
    }

    fn begin(&self, partition: usize) -> bool {
        if self
            .started
            .get(partition)
            .is_some_and(|s| !s.swap(true, Relaxed))
        {
            true
        } else {
            self.abort();
            false
        }
    }

    fn pass(&self, partition: usize, batch: &RecordBatch) {
        if batch.num_rows() == 0 {
            return;
        }
        let Some(data) = self.seal() else { return };
        let mut guard = lock(data);
        let Some(collected) = guard.as_mut() else {
            return;
        };
        let charge = batch
            .get_array_memory_size()
            .saturating_add(2 * size_of::<RecordBatch>())
            .saturating_add(batch.num_columns() * 256);
        collected.used = collected.used.saturating_add(charge);
        if collected.offer.sender.receiver_count() == 0 {
            guard.take();
        } else if collected.used > collected.offer.shape.bytes {
            if let Some((book, _)) = &self.registration {
                book.decline(collected.offer.shape.exact);
            }
            INFLIGHT.abandoned.fetch_add(1, Relaxed);
            guard.take();
        } else {
            collected.parts[partition].push(batch.clone());
        }
    }

    fn end(&self, input: &Plan) {
        let data = self.seal();
        if self.open.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) != 1 {
            return;
        }
        if self.registration.is_none() {
            // Shadow readers run normally. DataFusion's compute timers are
            // useful for weighting overlap, distinct from process CPU time.
            let mut ns = 0_u64;
            let _ = input.apply(|node| {
                if node.name() != "TracingExec"
                    && let Some(metrics) = node.metrics()
                {
                    ns = ns.saturating_add(metrics.elapsed_compute().unwrap_or_default() as u64);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            INFLIGHT.observed_compute_ns.fetch_add(ns, Relaxed);
        }
        let Some(data) = data else { return };
        let Some(collected) = lock(data).take() else {
            return;
        };
        let budget = collected.budget;
        INFLIGHT
            .buffered_bytes
            .fetch_add(collected.used as u64, Relaxed);
        // Retain only the actual charge for the lifetime of the replays.
        budget.0.shrink(budget.0.size() - collected.used);
        INFLIGHT.reserved.fetch_sub(
            (collected.offer.shape.bytes - collected.used) as u64,
            Relaxed,
        );
        let _ = collected.offer.sender.send(Some(Arc::new(Rows {
            parts: collected.parts,
            _budget: budget,
        })));
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        self.abort();
    }
}

struct Tapped {
    input: SendableRecordBatchStream,
    plan: Plan,
    capture: Arc<Capture>,
    partition: usize,
    done: bool,
}

impl Stream for Tapped {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let item = self.input.poll_next_unpin(cx);
        match &item {
            Poll::Ready(Some(Ok(batch))) => self.capture.pass(self.partition, batch),
            Poll::Ready(Some(Err(_))) => self.capture.abort(),
            Poll::Ready(None) => {
                self.done = true;
                self.capture.end(&self.plan);
            }
            Poll::Pending => {}
        }
        item
    }
}

impl RecordBatchStream for Tapped {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

impl Drop for Tapped {
    fn drop(&mut self) {
        if !self.done {
            self.capture.abort();
        }
    }
}

pub(super) struct Replay {
    owner: Arc<Rows>,
    _mapping_budget: Option<Budget>,
    mapped: Option<Vec<Vec<RecordBatch>>>,
    notified: OnceLock<()>,
}

impl Replay {
    pub(super) fn new(
        rows: Arc<Rows>,
        mapping: &Mapping,
        target: &Plan,
        mapping_budget: Option<Budget>,
    ) -> Option<Self> {
        if rows.parts.len() != target.output_partitioning().partition_count() {
            return None;
        }
        let schema = target.schema();
        if mapping.filter.is_none() && mapping.project.is_none() {
            return Some(Self {
                owner: rows,
                _mapping_budget: None,
                mapped: None,
                notified: OnceLock::new(),
            });
        }
        let budget = mapping_budget?;
        let map = |batch: &RecordBatch| -> Option<RecordBatch> {
            let batch = match &mapping.project {
                None => batch.clone(),
                Some(ids) => batch.project(ids).ok()?,
            };
            if batch.schema() != schema {
                return None;
            }
            let Some(expr) = &mapping.filter else {
                return Some(batch);
            };
            let mask = expr
                .evaluate(&batch)
                .ok()?
                .into_array(batch.num_rows())
                .ok()?;
            let mask = mask.as_any().downcast_ref()?;
            filter_record_batch(&batch, mask).ok()
        };
        let parts = rows
            .parts
            .iter()
            .map(|p| p.iter().map(map).collect::<Option<Vec<_>>>())
            .collect::<Option<Vec<_>>>()?;
        if mapping.project.is_some() {
            INFLIGHT.projected.fetch_add(1, Relaxed);
        }
        if mapping.filter.is_some() {
            INFLIGHT.filtered.fetch_add(1, Relaxed);
        }
        Some(Self {
            owner: rows,
            _mapping_budget: Some(budget),
            mapped: Some(parts),
            notified: OnceLock::new(),
        })
    }

    fn parts(&self) -> &[Vec<RecordBatch>] {
        self.mapped.as_deref().unwrap_or(&self.owner.parts)
    }

    fn stream(
        self: &Arc<Self>,
        input: &Plan,
        partition: usize,
        context: &Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(part) = self.parts().get(partition) else {
            return internal_err!("invalid live aggregate partition {partition}");
        };
        self.notified.get_or_init(|| {
            INFLIGHT.replays.fetch_add(1, Relaxed);
            let batches = self.parts().iter().flatten().cloned().collect::<Vec<_>>();
            if let Err(err) = output_reused(input, &batches, context) {
                log::warn!("could not notify skipped aggregate: {err}");
            }
        });
        let owner = Arc::clone(self);
        let batches = (0..part.len()).map(move |i| Ok(owner.parts()[partition][i].clone()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            input.schema(),
            futures::stream::iter(batches),
        )))
    }
}

#[derive(Clone)]
pub(super) enum Boundary {
    Capture(Arc<Capture>),
    Replay(Arc<Replay>),
}

struct LiveAggregateExec {
    input: Plan,
    boundary: Boundary,
}

impl Debug for LiveAggregateExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct(self.name()).finish_non_exhaustive()
    }
}

impl DisplayAs for LiveAggregateExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl ExecutionPlan for LiveAggregateExec {
    fn name(&self) -> &'static str {
        "LiveAggregateExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Plan> {
        match self.boundary {
            Boundary::Capture(_) => vec![&self.input],
            Boundary::Replay(_) => vec![],
        }
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Plan>,
        _: ReplaceChildrenOptions,
    ) -> Result<Plan> {
        match (&self.boundary, children.as_slice()) {
            (Boundary::Replay(_), []) => Ok(self),
            (Boundary::Capture(_), [input]) => Ok(Arc::new(Self {
                input: Arc::clone(input),
                boundary: self.boundary.clone(),
            })),
            _ => internal_err!("invalid children of live aggregate"),
        }
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        match &self.boundary {
            Boundary::Capture(capture) => {
                let input = self
                    .input
                    .execute(partition, context)
                    .inspect_err(|_| capture.abort())?;
                if !capture.begin(partition) {
                    return Ok(input);
                }
                Ok(Box::pin(Tapped {
                    input,
                    plan: Arc::clone(&self.input),
                    capture: Arc::clone(capture),
                    partition,
                    done: false,
                }))
            }
            Boundary::Replay(replay) => replay.stream(&self.input, partition, &context),
        }
    }
}

// The path was checked by boundary(). Preserve the consumer's original
// properties and rebuild only that unary path after all optimizer passes.
pub(super) fn install(plan: &Plan, target: &Plan, boundary: Boundary) -> Option<Plan> {
    if Arc::ptr_eq(plan, target) {
        return Some(Arc::new(LiveAggregateExec {
            input: Arc::clone(plan),
            boundary,
        }));
    }
    let children = plan.children();
    let [child] = children.as_slice() else {
        return None;
    };
    let input = install(child, target, boundary)?;
    Arc::clone(plan)
        .replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
        .ok()
}
