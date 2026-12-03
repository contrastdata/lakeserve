//! The operators of a transfer tree: [`PredicateTransferExec`] on its top join, which starts a run
//! for each execution, and [`TransferLeafExec`] on each leaf that takes part.

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, internal_datafusion_err, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_plan::execution_plan::{CardinalityEffect, apply_expression_roots};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions,
};
use futures::{StreamExt, TryStreamExt};

use super::run::{LeafMetrics, LeafParts, Run, apply_filter};
use super::{LeafRole, TransferTree, lock};

/// The top of a tree of joins whose leaves pass filters: each execution of the plan starts a run
/// of the tree here, over its leaves as the plan below holds them, and the run's eager leaves
/// start when any part of the tree is first read.
#[derive(Debug)]
pub struct PredicateTransferExec {
    input: Arc<dyn ExecutionPlan>,
    tree: Arc<TransferTree>,
}

impl PredicateTransferExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, tree: Arc<TransferTree>) -> Self {
        Self { input, tree }
    }

    pub fn tree(&self) -> &Arc<TransferTree> {
        &self.tree
    }

    /// The run of the current execution, which the first partition to execute starts.
    fn run(&self, context: &Arc<TaskContext>) -> Result<Option<Arc<Run>>> {
        let mut run = lock(&self.tree.run);
        if run.is_none() {
            *run = Run::try_new(&self.tree, &self.input, Arc::clone(context))?.map(Arc::new);
        }
        Ok(run.clone())
    }
}

impl DisplayAs for PredicateTransferExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let leaves = self.tree.leaves();
        let root = leaves
            .iter()
            .position(|leaf| leaf.role == LeafRole::Root)
            .unwrap_or_default();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "{}: tree={}, leaves={}, root={}",
                self.name(),
                self.tree.id,
                leaves.len(),
                root
            ),
            DisplayFormatType::TreeRender => {
                writeln!(f, "tree={}", self.tree.id)?;
                writeln!(f, "leaves={}", leaves.len())
            }
        }
    }
}

impl ExecutionPlan for PredicateTransferExec {
    fn name(&self) -> &'static str {
        "PredicateTransferExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(std::iter::empty::<Arc<dyn PhysicalExpr>>(), f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            Arc::clone(&self.tree),
        )))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        self.tree.reset();
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let run = self.run(&context)?;
        // The run starts with the first stream of the tree, before any of the leaves' streams
        // below exist, and each stream of the tree holds the run's driver from its creation to
        // its end: the eager leaves keep going while any part of the tree may still be read,
        // whatever order the operators above poll the streams in.
        let driver = run.as_ref().and_then(|run| run.start());
        // Operators make the streams of their inputs' partitions as their tasks start: the run
        // holds its driver until every partition of the tree has made its stream.
        if let (Some(run), Some(driver)) = (&run, &driver) {
            let partitions = self.input.output_partitioning().partition_count();
            run.hold_for_top(driver, partition, partitions);
        }
        let input = self.input.execute(partition, context)?;
        if run.is_none() {
            return Ok(input);
        }
        let schema = input.schema();
        let stream = input.map(move |batch| {
            let _held = &driver;
            batch
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        // It passes every row of its input: filters from above apply below as well.
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}

/// A leaf of a transfer tree: its input passes through it, once the filters of the leaf's
/// children are in, and an eager leaf's rows are read ahead by the run.
///
/// Its filter, a [`DynamicFilterPhysicalExpr`] over the columns its children's keys are tested
/// against, goes into its input's scans by filter pushdown, where it prunes files, row groups
/// and pages and may be evaluated while decoding. A scan may still leave a dynamic filter to the
/// operator that made it where the filter does not pay for the operators right after the scan:
/// the leaf applies it to the rows its input returns, so that the keys it passes on and the rows
/// it holds are those of the filtered input.
#[derive(Debug)]
pub struct TransferLeafExec {
    input: Arc<dyn ExecutionPlan>,
    tree: Arc<TransferTree>,
    index: usize,
    filter: Option<Arc<DynamicFilterPhysicalExpr>>,
    metrics: ExecutionPlanMetricsSet,
}

impl TransferLeafExec {
    /// Leaf `index` of `tree`, over `input`.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        tree: Arc<TransferTree>,
        index: usize,
    ) -> Result<Self> {
        let Some(schedule) = tree.leaves().get(index) else {
            return internal_err!("predicate transfer: no leaf {index} in its tree");
        };
        let schema = input.schema();
        let mut columns: Vec<usize> = schedule
            .children
            .iter()
            .flat_map(|(_, columns)| columns.iter().copied())
            .collect();
        columns.sort_unstable();
        columns.dedup();
        let filter = (!columns.is_empty()).then(|| {
            let children = columns
                .iter()
                .map(|&index| {
                    Arc::new(Column::new(schema.field(index).name(), index))
                        as Arc<dyn PhysicalExpr>
                })
                .collect();
            Arc::new(DynamicFilterPhysicalExpr::new(children, lit(true)))
        });
        Ok(Self {
            input,
            tree,
            index,
            filter,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub(super) fn tree(&self) -> &Arc<TransferTree> {
        &self.tree
    }

    pub(super) fn index(&self) -> usize {
        self.index
    }

    pub(super) fn parts(&self) -> LeafParts {
        LeafParts {
            input: Arc::clone(&self.input),
            filter: self.filter.clone(),
            metrics: LeafMetrics::new(&self.metrics),
        }
    }

    fn role(&self) -> LeafRole {
        self.tree.leaves()[self.index].role
    }

    fn with_input(&self, input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            input,
            tree: Arc::clone(&self.tree),
            index: self.index,
            filter: self.filter.clone(),
            metrics: self.metrics.clone(),
        }
    }
}

impl DisplayAs for TransferLeafExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let schedule = &self.tree.leaves()[self.index];
        let schema = self.input.schema();
        let names = |columns: &[usize]| {
            columns
                .iter()
                .map(|&c| schema.field(c).name().clone())
                .collect::<Vec<_>>()
                .join(", ")
        };
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "{}: tree={}, leaf={} ({}), role={}",
                    self.name(),
                    self.tree.id,
                    self.index,
                    schedule.label,
                    schedule.role
                )?;
                if let Some((parent, keys)) = &schedule.parent {
                    write!(f, ", to=leaf {parent} on [{}]", names(keys))?;
                }
                if !schedule.children.is_empty() {
                    let children = schedule
                        .children
                        .iter()
                        .map(|(child, columns)| format!("leaf {child} on [{}]", names(columns)))
                        .collect::<Vec<_>>()
                        .join(", ");
                    write!(f, ", from=[{children}]")?;
                }
                if let Some(filter) = &self.filter {
                    write!(f, ", filter={filter}")?;
                }
                Ok(())
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "tree={}", self.tree.id)?;
                writeln!(f, "leaf={}", self.index)?;
                writeln!(f, "role={}", schedule.role)
            }
        }
    }
}

impl ExecutionPlan for TransferLeafExec {
    fn name(&self) -> &'static str {
        "TransferLeafExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(
            self.filter
                .iter()
                .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>),
            f,
        )
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.filter
            .iter()
            .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>)
            .collect()
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
        // The scans below keep the filter they were handed.
        Ok(Arc::new(self.with_input(Arc::clone(input))))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // The run of the last execution ends with it; the filter is reset by whoever resets the
        // plan's dynamic filters, and updated again by the next run.
        self.tree.reset();
        let mut leaf = self.with_input(Arc::clone(&self.input));
        leaf.metrics = ExecutionPlanMetricsSet::new();
        Ok(Arc::new(leaf))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.input.schema();
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let Some(run) = self.tree.current_run() else {
            // No run: the leaf passes its input through, filtered by whatever its filter holds.
            let metrics = LeafMetrics::new(&self.metrics);
            let filter = self.filter.clone();
            let input = self.input.execute(partition, context)?;
            let stream = input.and_then(move |batch| {
                futures::future::ready(apply_filter(filter.as_ref(), &metrics, batch))
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)));
        };
        let (input, index, role) = (Arc::clone(&self.input), self.index, self.role());
        let stream_schema = Arc::clone(&schema);
        // The driver is taken when the stream is made, as the top's stream takes it.
        let driver = run.start();
        let stream = futures::stream::once(async move {
            let stream: Result<SendableRecordBatchStream> = match (role, &driver) {
                // The run's producer read this partition of the input: its rows are only in
                // what it held. An input is not read twice in one run, since a scan's
                // partitions may share the work of one execution.
                (LeafRole::Eager, Some(_)) => run
                    .take_output(index, partition, Arc::clone(&stream_schema))
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "predicate transfer: partition {partition} of leaf {index} was read twice in one run"
                        )
                    }),
                (LeafRole::Eager, None) if run.started() => Err(internal_datafusion_err!(
                    "predicate transfer: leaf {index} was read after its run ended"
                )),
                _ => {
                    if driver.is_some() {
                        run.wait_ready(index).await;
                    }
                    input.execute(partition, context).map(|input| {
                        let run = Arc::clone(&run);
                        let stream = input.and_then(move |batch| {
                            futures::future::ready(run.filter_locally(index, batch))
                        });
                        Box::pin(RecordBatchStreamAdapter::new(stream_schema, stream))
                            as SendableRecordBatchStream
                    })
                }
            };
            match stream {
                Ok(stream) => stream
                    .map(move |batch| {
                        let _held = &driver;
                        batch
                    })
                    .boxed(),
                Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
            }
        })
        .flatten()
        .inspect_ok(move |batch| baseline.record_output(batch.num_rows()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        // It passes the rows of its input that its filter keeps: filters from above apply below
        // as well, and its own goes below in the phase that hands scans dynamic filters.
        let mut child = ChildFilterDescription::from_child(&parent_filters, &self.input)?;
        if phase == FilterPushdownPhase::Post
            && let Some(filter) = &self.filter
        {
            child = child.with_self_filter(Arc::clone(filter) as Arc<dyn PhysicalExpr>);
        }
        Ok(FilterDescription::new().with_child(child))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }
}
