//! The rows of the first groups of an aggregation under a limit without an ordering.
//!
//! `GROUP BY ... LIMIT n` without `ORDER BY` may return any `n` groups, each with its aggregates
//! over all of its rows. [`GroupLimitExec`] sits below the aggregation and passes on the rows of
//! the first `n` groups that any of its partitions sees, so that the aggregation builds `n`
//! groups rather than every group of its input. Once it has them, it hands the scan below a
//! filter of the values they take in the grouped columns, so that the scan skips the rows of
//! other groups before it decodes their other columns.
//!
//! The first partition of a wide scan admits the groups of its first batch before the others
//! admit any (see [`FirstBatch`]), so that a query that runs again returns the same groups, whose
//! rows it finds in the caches, wherever a batch holds enough of them.
//!
//! If 65,536 rows leave room for more groups, the groups are taken to be fewer than the limit
//! and every row passes. The partitions of one process share the admitted groups, so the
//! operator that admits them as it sees them never runs on several workers of one query. On a
//! cluster a query of the keys of `n` groups runs first, and the operator admits those groups
//! (see [`GroupLimitExec::admit`]): on every worker the same ones, whose rows it passes on
//! wherever they are.

use std::any::Any;
use std::fmt::Formatter;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::Duration;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{HashSet, Result, ScalarValue, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileSource;
use datafusion::datasource::source::DataSource;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, FilterRenewal, in_list, is_null, lit,
};
use datafusion::physical_expr::utils::{conjunction, split_conjunction};
use datafusion::physical_expr_common::packed_keys::{Key128, KeyPacking};
use datafusion::physical_plan::execution_plan::apply_expression_roots;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint, NodeFingerprint};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions,
};
use futures::StreamExt;
use lakeserve_common_datafusion::scan::{is_sampled_type, parquet_scan};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

/// Rows seen while fewer groups than the limit are admitted, past which every row passes: the
/// groups are taken to be fewer than the limit, which admitting them would not cut, and the scan
/// stops waiting for a filter that would keep every row.
const PASS_ALL_AFTER_ROWS: usize = 1 << 16;

/// Passes on the rows of the first `limit` groups that its partitions see together, by the
/// values of `groups` over its input, or of the groups admitted before it runs.
#[derive(Debug)]
pub struct GroupLimitExec {
    input: Arc<dyn ExecutionPlan>,
    groups: Vec<Arc<dyn PhysicalExpr>>,
    limit: usize,
    admitting: Admitting,
    /// The filter it hands the scan below, if any group is a column of the input.
    filter: Option<Arc<KeyFilter>>,
    admitted: Arc<AdmittedGroups>,
    scan_start: Option<Arc<ScanStart>>,
    metrics: ExecutionPlanMetricsSet,
}

/// How a [`GroupLimitExec`] admits its groups.
#[derive(Debug, Clone)]
enum Admitting {
    /// The first groups its partitions see, in one process.
    AsSeen,
    /// The groups whose values of the grouped expressions are a row of the batch each, admitted
    /// before it runs: the same groups in every process that runs one of its partitions.
    Keys(RecordBatch),
    /// The groups that a query of their keys returns before it runs, as EXPLAIN shows a plan
    /// that has not run it. It does not run.
    Later,
}

impl GroupLimitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        groups: Vec<Arc<dyn PhysicalExpr>>,
        limit: usize,
    ) -> Result<Self> {
        let filter = KeyFilter::try_new(&groups, input.schema())?.map(Arc::new);
        Ok(Self::with_filter(input, groups, limit, filter))
    }

    /// Admits the groups its partitions see, as [`Self::new`] does, without a filter for the scans
    /// below: for an input that keeps some of its rows only, as under a limit, whose kept rows a
    /// filter below it would change.
    pub fn without_scan_filters(
        input: Arc<dyn ExecutionPlan>,
        groups: Vec<Arc<dyn PhysicalExpr>>,
        limit: usize,
    ) -> Self {
        Self::with_filter(input, groups, limit, None)
    }

    /// Admits the groups its partitions see, as [`Self::new`] does, handing the scans below
    /// `filters`: the dynamic filters that the scans of `input` hold, as decoded with them, one
    /// per grouped column it filters on (see [`Self::scan_filters`]). Filters of another number
    /// or kind are left alone, and it hands the scans new ones, which they do not hold.
    pub fn with_scan_filters(
        input: Arc<dyn ExecutionPlan>,
        groups: Vec<Arc<dyn PhysicalExpr>>,
        limit: usize,
        filters: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Self> {
        let Some(mut filter) = KeyFilter::try_new(&groups, input.schema())? else {
            return Self::new(input, groups, limit);
        };
        if filters.len() == filter.exprs.len()
            && let Some(exprs) = filters
                .into_iter()
                .map(|expr| {
                    let expr: Arc<dyn Any + Send + Sync> = expr;
                    expr.downcast::<DynamicFilterPhysicalExpr>().ok()
                })
                .collect::<Option<Vec<_>>>()
        {
            filter.exprs = exprs;
        }
        Ok(Self::with_filter(
            input,
            groups,
            limit,
            Some(Arc::new(filter)),
        ))
    }

    /// The dynamic filters it hands the scans below, if it admits the groups it sees: one per
    /// grouped column it filters on, in their order.
    pub fn scan_filters(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.filter
            .iter()
            .flat_map(|filter| filter.dynamic())
            .collect()
    }

    /// Passes on the rows of the groups of `keys` only, whose columns hold the values of
    /// `groups` of each group, in their order, and any number of whose rows may be equal: in each
    /// process that runs a partition of it, without a filter of its own for the scan below.
    pub fn with_keys(
        input: Arc<dyn ExecutionPlan>,
        groups: Vec<Arc<dyn PhysicalExpr>>,
        keys: RecordBatch,
    ) -> Result<Self> {
        let schema = input.schema();
        let admitted = AdmittedGroups::of_keys(&groups, &schema, &keys)?;
        Ok(Self {
            limit: admitted.limit,
            admitting: Admitting::Keys(keys),
            input,
            groups,
            filter: None,
            scan_start: None,
            admitted: Arc::new(admitted),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// This operator, which admits the first groups it sees, as it shows once a query of `limit`
    /// keys is to admit them before it runs, in a plan that EXPLAIN shows; it does not run.
    pub fn admitted_later(&self) -> Self {
        Self {
            input: Arc::clone(&self.input),
            groups: self.groups.clone(),
            limit: self.limit,
            admitting: Admitting::Later,
            filter: None,
            scan_start: None,
            admitted: Arc::new(AdmittedGroups::new(
                self.limit,
                self.groups.len(),
                None,
                None,
            )),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// This operator, which admits the first groups it sees, admitting the groups of `keys`
    /// instead (see [`Self::with_keys`]), with the filters it handed the scans below set to the
    /// values that those groups take: the same filters in every process.
    pub fn admit(&self, keys: RecordBatch) -> Result<Self> {
        let keys = typed_keys(&self.groups, &self.input.schema(), keys)?;
        let admitted = Self::with_keys(Arc::clone(&self.input), self.groups.clone(), keys.clone())?;
        if let Some(filter) = &self.filter {
            let values = filter
                .groups
                .iter()
                .map(|&group| {
                    (0..keys.num_rows())
                        .map(|row| ScalarValue::try_from_array(keys.column(group), row))
                        .collect::<Result<HashSet<_>>>()
                })
                .collect::<Result<Vec<_>>>()?;
            filter.restrict(filter.tests(&values)?)?;
        }
        Ok(admitted)
    }

    /// Leaves the filters it handed the scans below keeping every row, as once it is taken out
    /// of the plan.
    pub fn keep_all(&self) {
        if let Some(filter) = &self.filter {
            filter.keep_all();
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The grouped expressions, over its input.
    pub fn groups(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.groups
    }

    /// The most groups whose rows it passes on.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// The keys of the groups it admits, if they were admitted before it runs.
    pub fn keys(&self) -> Option<&RecordBatch> {
        match &self.admitting {
            Admitting::Keys(keys) => Some(keys),
            Admitting::AsSeen | Admitting::Later => None,
        }
    }

    /// Whether it admits the first groups its partitions see, in one process; otherwise the
    /// groups are admitted before it runs, and it may run on several.
    pub fn admits_as_seen(&self) -> bool {
        matches!(self.admitting, Admitting::AsSeen)
    }

    fn with_filter(
        input: Arc<dyn ExecutionPlan>,
        groups: Vec<Arc<dyn PhysicalExpr>>,
        limit: usize,
        filter: Option<Arc<KeyFilter>>,
    ) -> Self {
        let packing = packing(&groups, &input.schema());
        Self {
            scan_start: filter
                .as_ref()
                .and_then(|filter| ScanStart::for_input(&input, filter, limit))
                .map(Arc::new),
            input,
            admitted: Arc::new(AdmittedGroups::new(
                limit,
                groups.len(),
                filter.clone(),
                packing,
            )),
            groups,
            limit,
            admitting: Admitting::AsSeen,
            filter,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for GroupLimitExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let groups = self
            .groups
            .iter()
            .map(|expr| expr.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let admitted = match &self.admitting {
            Admitting::AsSeen => "",
            Admitting::Keys(_) => "the keys of a query run first",
            Admitting::Later => "the keys of a query run first, if it finds enough",
        };
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "{}: limit={}, groups=[{groups}]",
                    self.name(),
                    self.limit
                )?;
                if !admitted.is_empty() {
                    write!(f, ", admitted=[{admitted}]")?;
                }
                Ok(())
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "limit={}", self.limit)?;
                writeln!(f, "groups=[{groups}]")?;
                if !admitted.is_empty() {
                    writeln!(f, "admitted=[{admitted}]")?;
                }
                Ok(())
            }
        }
    }
}

impl ExecutionPlan for GroupLimitExec {
    fn name(&self) -> &'static str {
        "GroupLimitExec"
    }

    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<NodeFingerprint, NoFingerprint> {
        state.write_usize(self.groups.len());
        for group in &self.groups {
            state.write_expr(group)?;
        }
        state.write_usize(self.limit);
        Ok(match &self.admitting {
            // The rows of any `limit` groups, each with all of its rows, are a valid answer
            // under the limit; which ones the partitions see first changes from run to run.
            Admitting::AsSeen | Admitting::Later => {
                state.write_u8(0);
                for filter in self.filter.iter().flat_map(|filter| filter.exprs.iter()) {
                    let Some(id) = filter.expression_id() else {
                        return Err(NoFingerprint::new(
                            "the scan filter of a group limit has no expression id",
                        ));
                    };
                    state.produce_dynamic(id);
                }
                NodeFingerprint::AnyValid
            }
            // A filter of the rows of the groups of its keys.
            Admitting::Keys(keys) => {
                state.write_u8(1);
                state.write_usize(keys.num_rows());
                for column in keys.columns() {
                    for row in 0..keys.num_rows() {
                        let value = ScalarValue::try_from_array(column, row).map_err(|e| {
                            NoFingerprint::new(format!("a key of a group limit: {e}"))
                        })?;
                        state.write_scalar(&value)?;
                    }
                }
                NodeFingerprint::Deterministic
            }
        })
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        // A subset of each partition's rows, in their order.
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let filter = self.filter.iter().flat_map(|filter| filter.dynamic());
        apply_expression_roots(self.groups.iter().cloned().chain(filter), f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.filter
            .iter()
            .flat_map(|filter| filter.dynamic())
            .collect()
    }

    fn renewed(
        &self,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        renewal: &mut FilterRenewal,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // One with keys was given them by a run.
        if !matches!(self.admitting, Admitting::AsSeen) {
            return Ok(None);
        }
        let filter = self.filter.as_ref().map(|filter| {
            Arc::new(KeyFilter {
                exprs: filter
                    .exprs
                    .iter()
                    .map(|expr| renewal.filter(expr))
                    .collect(),
                groups: filter.groups.clone(),
                columns: filter.columns.clone(),
                schema: Arc::clone(&filter.schema),
            })
        });
        Ok(Some(Arc::new(Self::with_filter(
            children.swap_remove(0),
            self.groups.clone(),
            self.limit,
            filter,
        ))))
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
        let input = Arc::clone(input);
        Ok(match &self.admitting {
            // The scan below keeps the filter it was handed.
            Admitting::AsSeen => Arc::new(Self::with_filter(
                input,
                self.groups.clone(),
                self.limit,
                self.filter.clone(),
            )),
            Admitting::Keys(keys) => {
                Arc::new(Self::with_keys(input, self.groups.clone(), keys.clone())?)
            }
            Admitting::Later => Arc::new(Self {
                input,
                ..self.admitted_later()
            }),
        })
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
        let input = Arc::clone(&self.input);
        Ok(match &self.admitting {
            // A filter left from an earlier execution only rules out groups by their values in
            // the grouped columns, so the groups the next one admits keep all their rows.
            Admitting::AsSeen => match &self.filter {
                Some(_) => Arc::new(Self::new(input, self.groups.clone(), self.limit)?),
                None => Arc::new(Self::without_scan_filters(
                    input,
                    self.groups.clone(),
                    self.limit,
                )),
            },
            // The groups admitted before it ran stay admitted, as the filters of the scans below
            // stay set to them.
            Admitting::Keys(keys) => {
                Arc::new(Self::with_keys(input, self.groups.clone(), keys.clone())?)
            }
            Admitting::Later => Arc::new(self.admitted_later()),
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if matches!(self.admitting, Admitting::Later) {
            return internal_err!(
                "{} runs once the query of the keys it admits has run",
                self.name()
            );
        }
        let schema = self.input.schema();
        let fields = self
            .groups
            .iter()
            .map(|expr| Ok(SortField::new(expr.data_type(&schema)?)))
            .collect::<Result<Vec<_>>>()?;
        let mut admission = Admission {
            groups: self.groups.clone(),
            converter: RowConverter::new(fields)?,
            admitted: Arc::clone(&self.admitted),
            known: HashSet::default(),
            metrics: BaselineMetrics::new(&self.metrics, partition),
        };
        let mut input = self.input.execute(partition, context)?;
        let start = self.scan_start.as_ref().filter(|start| start.spreads());
        if let Some(start) = start
            && partition > 0
        {
            input = start.first_batch.wait_for(start.schedule(input));
        }
        let stream = input.filter_map(move |batch| {
            let batch = batch.and_then(|batch| admission.filter(&batch));
            futures::future::ready(match batch {
                Ok(batch) if batch.num_rows() == 0 => None,
                batch => Some(batch),
            })
        });
        let stream: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        Ok(match start {
            Some(start) if partition == 0 => start.first_batch.follow(stream),
            _ => stream,
        })
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        // Like any limit, it keeps filters from above: below, they would change which rows it
        // passes on.
        let mut child = ChildFilterDescription::all_unsupported(&parent_filters);
        if phase == FilterPushdownPhase::Post
            && config.optimizer.enable_dynamic_filter_pushdown
            && let Some(filter) = &self.filter
        {
            child = child.with_self_filters(filter.dynamic().collect());
        }
        Ok(FilterDescription::new().with_child(child))
    }
}

/// `keys`, a column per grouped expression of `groups` over `schema`, with each column of the
/// type of its expression.
fn typed_keys(
    groups: &[Arc<dyn PhysicalExpr>],
    schema: &SchemaRef,
    keys: RecordBatch,
) -> Result<RecordBatch> {
    if keys.num_columns() != groups.len() {
        return internal_err!(
            "{} keys of groups by {} expressions",
            keys.num_columns(),
            groups.len()
        );
    }
    let types = groups
        .iter()
        .map(|expr| expr.data_type(schema))
        .collect::<Result<Vec<_>>>()?;
    if keys
        .columns()
        .iter()
        .zip(&types)
        .all(|(column, data_type)| column.data_type() == data_type)
    {
        return Ok(keys);
    }
    let columns = keys
        .columns()
        .iter()
        .zip(&types)
        .map(|(column, data_type)| Ok(cast(column, data_type)?))
        .collect::<Result<Vec<ArrayRef>>>()?;
    let fields = keys
        .schema()
        .fields()
        .iter()
        .zip(types)
        .map(|(field, data_type)| Field::new(field.name(), data_type, true))
        .collect::<Vec<_>>();
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// The packing of the keys of several `groups` into one integer, if they pack.
fn packing(groups: &[Arc<dyn PhysicalExpr>], schema: &SchemaRef) -> Option<KeyPacking> {
    if groups.len() < 2 {
        return None;
    }
    let fields = groups
        .iter()
        .map(|expr| {
            Ok(Field::new(
                "",
                expr.data_type(schema)?,
                expr.nullable(schema)?,
            ))
        })
        .collect::<Result<Vec<_>>>()
        .ok()?;
    KeyPacking::try_new(&fields)
}

/// The groups whose rows pass, shared by the partitions of one execution.
///
/// A group is admitted when a partition first sees it while fewer than `limit` are, and never
/// after: every row of an admitted group passes in every partition, and no row of another.
#[derive(Debug)]
struct AdmittedGroups {
    limit: usize,
    /// The number of group expressions.
    groups_len: usize,
    /// The groups admitted while there are fewer than `limit`.
    filling: Mutex<Filling>,
    /// The groups once there are `limit` of them, read without the lock.
    full: OnceLock<HashSet<Box<[u8]>>>,
    filter: Option<Arc<KeyFilter>>,
    /// The rows seen while there is room, and those of them in admitted groups.
    rows: AtomicUsize,
    admitted_rows: AtomicUsize,
    /// Once full, the test of a row's group by the values of its single key, when the filter
    /// covers it: the same test as the admitted keys, without encoding rows.
    membership: OnceLock<Arc<dyn PhysicalExpr>>,
    /// The packing of several keys into one integer, if they pack, and the packed keys of the
    /// groups once full: a row's group is then tested by its packed key, without encoding rows.
    packing: Option<KeyPacking>,
    full_packed: OnceLock<HashSet<Key128>>,
    /// Whether every row passes from now on: no row was left out while there was room, so every
    /// group keeps all its rows.
    passing_all: AtomicBool,
}

#[derive(Debug, Default)]
struct Filling {
    keys: HashSet<Box<[u8]>>,
    /// The packed keys of the admitted groups, if the keys pack.
    packed: HashSet<Key128>,
    /// The values the admitted groups take in each column of the filter.
    values: Vec<HashSet<ScalarValue>>,
}

impl AdmittedGroups {
    fn new(
        limit: usize,
        groups_len: usize,
        filter: Option<Arc<KeyFilter>>,
        packing: Option<KeyPacking>,
    ) -> Self {
        let full = OnceLock::new();
        if limit == 0 {
            let _ = full.set(HashSet::default());
        }
        let values = filter.as_ref().map_or(0, |filter| filter.columns.len());
        Self {
            limit,
            groups_len,
            filling: Mutex::new(Filling {
                values: vec![HashSet::default(); values],
                ..Default::default()
            }),
            full,
            filter,
            rows: AtomicUsize::new(0),
            admitted_rows: AtomicUsize::new(0),
            membership: OnceLock::new(),
            packing,
            full_packed: OnceLock::new(),
            passing_all: AtomicBool::new(false),
        }
    }

    /// The groups whose values of `groups`, over `schema`, are the rows of `keys`, admitted:
    /// tested by their packed keys if they pack, or with one key that the scan could filter on,
    /// by its values.
    fn of_keys(
        groups: &[Arc<dyn PhysicalExpr>],
        schema: &SchemaRef,
        keys: &RecordBatch,
    ) -> Result<Self> {
        let keys = typed_keys(groups, schema, keys.clone())?;
        let columns = keys.columns();
        let fields = groups
            .iter()
            .map(|expr| Ok(SortField::new(expr.data_type(schema)?)))
            .collect::<Result<Vec<_>>>()?;
        let rows = RowConverter::new(fields)?.convert_columns(columns)?;
        let full: HashSet<Box<[u8]>> = rows.iter().map(|row| row.as_ref().into()).collect();
        let mut admitted = Self::new(full.len(), groups.len(), None, packing(groups, schema));
        if let Some(packed) = admitted.pack(columns)? {
            let _ = admitted.full_packed.set(packed.into_iter().collect());
        }
        if groups.len() == 1
            && let Some(filter) = KeyFilter::try_new(groups, Arc::clone(schema))?
        {
            let values = (0..keys.num_rows())
                .map(|row| ScalarValue::try_from_array(&columns[0], row))
                .collect::<Result<HashSet<_>>>()?;
            let _ = admitted
                .membership
                .set(conjunction(filter.tests(&[values])?));
        }
        admitted.full = OnceLock::from(full);
        Ok(admitted)
    }

    /// Whether each of `rows` belongs to an admitted group, admitting its group while there is
    /// room; `columns` are the values of the groups in the rows, and `known` the groups the
    /// partition saw admitted.
    fn admit(
        &self,
        rows: &Rows,
        columns: &[ArrayRef],
        known: &mut HashSet<Box<[u8]>>,
    ) -> Result<BooleanArray> {
        if let Some(full) = self.full.get() {
            return Ok(Self::members(full, rows));
        }
        let all = || BooleanArray::from(BooleanBuffer::new_set(rows.num_rows()));
        if self.passes_all() {
            return Ok(all());
        }
        let seen = self.rows.fetch_add(rows.num_rows(), Ordering::Relaxed) + rows.num_rows();
        if seen < PASS_ALL_AFTER_ROWS && rows.iter().all(|row| known.contains(row.as_ref())) {
            self.admitted_rows
                .fetch_add(rows.num_rows(), Ordering::Relaxed);
            return Ok(all());
        }
        let mut filling = self.filling.lock().unwrap_or_else(|e| e.into_inner());
        // Another partition may have admitted the last group, or let every row pass, while this
        // one waited.
        if let Some(full) = self.full.get() {
            // The final set is immutable. Other partitions can look up their rows too.
            drop(filling);
            return Ok(Self::members(full, rows));
        }
        if self.passes_all() {
            return Ok(all());
        }
        if seen >= PASS_ALL_AFTER_ROWS {
            self.passing_all.store(true, Ordering::Release);
            if let Some(filter) = &self.filter {
                filter.keep_all();
            }
            return Ok(all());
        }
        let packed = self.pack(columns)?;
        // Every row up to and including the last new group passes. Only the
        // remaining rows need a membership test, and the set can no longer grow.
        let mut prefix = rows.num_rows();
        for (index, row) in rows.iter().enumerate() {
            let key = row.as_ref();
            if known.contains(key) {
                continue;
            }
            if !filling.keys.contains(key) {
                self.record_values(&mut filling, columns, index)?;
                filling.keys.insert(key.into());
                if let Some(packed) = &packed {
                    filling.packed.insert(packed[index]);
                }
                if filling.keys.len() == self.limit {
                    prefix = index + 1;
                    break;
                }
            }
            known.insert(key.into());
        }
        let admitted = if prefix == rows.num_rows() {
            BooleanBuffer::new_set(prefix)
        } else {
            BooleanBuffer::collect_bool(rows.num_rows(), |index| {
                index < prefix || filling.keys.contains(rows.row(index).as_ref())
            })
        };
        let members = admitted.count_set_bits();
        let admitted_rows = self.admitted_rows.fetch_add(members, Ordering::Relaxed) + members;
        if filling.keys.len() == self.limit {
            let Filling {
                keys,
                packed,
                values,
            } = std::mem::take(&mut *filling);
            if let Some(filter) = &self.filter {
                let tests = filter.tests(&values)?;
                // With one key, its values are the admitted groups; with several, the
                // values of each are a superset of them.
                if self.groups_len == 1 && filter.groups.len() == 1 {
                    let _ = self.membership.set(conjunction(tests.clone()));
                }
                // A filter that keeps most of the rows costs the scan more than it spares.
                if admitted_rows * 2 <= seen {
                    filter.restrict(tests)?;
                } else {
                    filter.keep_all();
                }
            }
            if self.packing.is_some() {
                let _ = self.full_packed.set(packed);
            }
            let _ = self.full.set(keys);
        }
        Ok(BooleanArray::from(admitted))
    }

    /// Whether every row passes, without its groups being admitted.
    fn passes_all(&self) -> bool {
        self.passing_all.load(Ordering::Acquire)
    }

    fn record_values(&self, filling: &mut Filling, columns: &[ArrayRef], row: usize) -> Result<()> {
        let Some(filter) = &self.filter else {
            return Ok(());
        };
        for (values, &group) in filling.values.iter_mut().zip(&filter.groups) {
            values.insert(ScalarValue::try_from_array(&columns[group], row)?);
        }
        Ok(())
    }

    /// The packed keys of the rows of `columns`, if the keys pack.
    fn pack(&self, columns: &[ArrayRef]) -> Result<Option<Vec<Key128>>> {
        let Some(packing) = &self.packing else {
            return Ok(None);
        };
        let mut keys = vec![];
        packing.pack(columns, &mut keys)?;
        Ok(Some(keys))
    }

    /// Whether each row of `columns` belongs to an admitted group, if the groups are all admitted
    /// and their keys pack.
    fn members_by_packed_keys(&self, columns: &[ArrayRef]) -> Option<Result<BooleanArray>> {
        self.full.get()?;
        let groups = self.full_packed.get()?;
        Some(self.pack(columns).map(|keys| {
            let keys = keys.unwrap_or_default();
            BooleanBuffer::collect_bool(keys.len(), |row| groups.contains(&keys[row])).into()
        }))
    }

    fn members(groups: &HashSet<Box<[u8]>>, rows: &Rows) -> BooleanArray {
        BooleanBuffer::collect_bool(rows.num_rows(), |row| {
            groups.contains(rows.row(row).as_ref())
        })
        .into()
    }

    /// Whether each row of `batch` belongs to an admitted group, if the groups are all admitted
    /// and their single key is tested by its values.
    fn members_by_values(&self, batch: &RecordBatch) -> Option<Result<BooleanArray>> {
        self.full.get()?;
        let test = self.membership.get()?;
        Some(test.evaluate(batch).and_then(|kept| {
            let kept = kept.into_array(batch.num_rows())?;
            let kept = kept.as_boolean();
            // A null result is a row whose key no admitted group takes.
            Ok(match kept.nulls() {
                Some(nulls) => BooleanArray::from(kept.values() & nulls.inner()),
                None => kept.clone(),
            })
        }))
    }
}

/// The filter of the scan below, over the groups that are columns of the input other than
/// floating-point ones: Parquet statistics leave NaN out of their bounds, so the scan could rule
/// out the row groups of a NaN group by them.
///
/// Each column has a filter of its own, so that the scan places each by what it costs and spares:
/// one over a cheap column, evaluated first, spares decoding the others for the rows it rejects.
#[derive(Debug)]
struct KeyFilter {
    /// For each column, true until the groups are admitted, then the values they take in it.
    exprs: Vec<Arc<DynamicFilterPhysicalExpr>>,
    /// The positions of the filtered groups among all, and their columns.
    groups: Vec<usize>,
    columns: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
}

impl KeyFilter {
    fn try_new(groups: &[Arc<dyn PhysicalExpr>], schema: SchemaRef) -> Result<Option<Self>> {
        let mut filtered = vec![];
        for (position, expr) in groups.iter().enumerate() {
            if expr.is::<Column>() && !expr.data_type(&schema)?.is_floating() {
                filtered.push((position, Arc::clone(expr)));
            }
        }
        if filtered.is_empty() {
            return Ok(None);
        }
        let (groups, columns): (Vec<_>, Vec<_>) = filtered.into_iter().unzip();
        Ok(Some(Self {
            exprs: columns
                .iter()
                .map(|column| {
                    Arc::new(DynamicFilterPhysicalExpr::new(
                        vec![Arc::clone(column)],
                        lit(true),
                    ))
                })
                .collect(),
            groups,
            columns,
            schema,
        }))
    }

    fn dynamic(&self) -> impl Iterator<Item = Arc<dyn PhysicalExpr>> + '_ {
        self.exprs.iter().map(|expr| Arc::clone(expr) as _)
    }

    /// The tests that a row's columns take the `values` of the admitted groups, one per column.
    fn tests(&self, values: &[HashSet<ScalarValue>]) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        self.columns
            .iter()
            .zip(values)
            .map(|(column, values)| {
                let list: Vec<_> = values
                    .iter()
                    .filter(|value| !value.is_null())
                    .map(|value| lit(value.clone()))
                    .collect();
                let nulls = values.iter().any(ScalarValue::is_null);
                let in_list = (!list.is_empty())
                    .then(|| in_list(Arc::clone(column), list, &false, &self.schema))
                    .transpose()?;
                Ok(match (in_list, nulls) {
                    (Some(in_list), false) => in_list,
                    (Some(in_list), true) => Arc::new(BinaryExpr::new(
                        is_null(Arc::clone(column))?,
                        Operator::Or,
                        in_list,
                    )),
                    (None, _) => is_null(Arc::clone(column))?,
                })
            })
            .collect()
    }

    /// Sets the filter of each column to its test.
    fn restrict(&self, tests: Vec<Arc<dyn PhysicalExpr>>) -> Result<()> {
        for (expr, test) in self.exprs.iter().zip(tests) {
            expr.update(test)?;
            expr.mark_complete();
        }
        Ok(())
    }

    /// Leaves the filters keeping every row.
    fn keep_all(&self) {
        for expr in &self.exprs {
            expr.mark_complete();
        }
    }
}

/// A Parquet file planned before the group filter arrives cannot use it to prune row groups or
/// skip decoding other columns. With many readers this can be most of the scan. Let a few
/// readers find the groups and start sampling the filter before the others plan their files.
#[derive(Debug)]
struct ScanStart {
    filter: Arc<DynamicFilterPhysicalExpr>,
    readers: usize,
    started: AtomicUsize,
    deadline: OnceLock<Instant>,
    first_batch: Arc<FirstBatch>,
}

impl ScanStart {
    /// One shared budget, including time already spent reading. Empty, slow or cancelled
    /// readers must never hold the rest of the scan up indefinitely.
    const MAX_WAIT: Duration = Duration::from_millis(10);

    fn for_input(input: &Arc<dyn ExecutionPlan>, filter: &KeyFilter, limit: usize) -> Option<Self> {
        let (scan, source) = parquet_scan(input)?;
        let partitions = scan.file_groups.len();
        // On narrower scans there are fewer files in flight, or no other column to spare.
        if limit == 0 || partitions < 32 || input.schema().fields().len() < 2 {
            return None;
        }
        // Only a filter that the scan accepted can spare it work. Use the original column
        // index for the projected statistics, even when pushdown remapped the scan predicate.
        let predicate = source.filter()?;
        let statistics = scan.partition_statistics(None).ok()?;
        // The first readers should have enough rows between them to release the rest
        // even when there are fewer groups than the limit. Avoid waiting on small files.
        let readers = (partitions / 4).min(16);
        if *statistics.num_rows.get_value()? / partitions < PASS_ALL_AFTER_ROWS.div_ceil(readers) {
            return None;
        }
        let mut selected = None;
        for term in split_conjunction(&predicate) {
            // Another predicate can leave the first readers with too few rows to publish
            // anything. Let all readers start immediately in that case.
            let dynamic = term.downcast_ref::<DynamicFilterPhysicalExpr>()?;
            let (expr, key) = filter
                .exprs
                .iter()
                .zip(&filter.columns)
                .find(|(expr, _)| expr.expression_id() == dynamic.expression_id())?;
            let column = key.downcast_ref::<Column>()?;
            let distinct = statistics
                .column_statistics
                .get(column.index())
                .and_then(|stats| stats.distinct_count.get_value());
            // The Parquet decoder skips runs averaging at least 32 rows. Scattered matches
            // create two runs apiece. Allow a factor of two for skew before delaying readers,
            // so at most one row in 128 should match. Without a distinct estimate, only
            // try cheap fixed-width keys.
            let selective = match distinct {
                Some(&values) => values >= limit.saturating_mul(128),
                None => is_sampled_type(filter.schema.field(column.index()).data_type()),
            };
            if selective {
                selected = Some(expr);
            }
        }
        Some(Self {
            filter: Arc::clone(selected?),
            readers,
            started: AtomicUsize::new(0),
            deadline: OnceLock::new(),
            first_batch: Arc::default(),
        })
    }

    /// Whether the runtime has workers for more partitions than the first readers. Explicit
    /// partition counts can far exceed the available parallelism. When the first readers already
    /// occupy every worker, let the runtime schedule the rest.
    fn spreads(&self) -> bool {
        tokio::runtime::Handle::try_current()
            .is_ok_and(|runtime| runtime.metrics().num_workers() > self.readers)
    }

    fn schedule(self: &Arc<Self>, input: SendableRecordBatchStream) -> SendableRecordBatchStream {
        // Pick the first readers on poll. A partition can be executed without ever being polled.
        let schema = input.schema();
        let start = Arc::clone(self);
        let stream = futures::stream::once(async move {
            start.wait().await;
            input
        })
        .flatten();
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    async fn wait(&self) {
        let deadline = *self
            .deadline
            .get_or_init(|| Instant::now() + Self::MAX_WAIT);
        if self.started.fetch_add(1, Ordering::Relaxed) < self.readers
            || self.filter.is_complete()
            || Instant::now() >= deadline
        {
            return;
        }
        let _ = timeout_at(deadline, self.filter.wait_complete()).await;
    }
}

/// Lets the first partition of a wide scan (see [`ScanStart`]) admit the groups of its first batch
/// before the others admit any. The scan's partitions take its files from one queue, or each its
/// own, so the partition that starts first reads the same rows whenever the query runs, and admits
/// the same groups if they fill the limit: the rows of these are then in the caches, while the
/// first groups of whichever partition is fastest would have others read each time. On a scan of
/// few partitions, holding the others back costs more than that spares.
#[derive(Debug, Default)]
struct FirstBatch {
    stage: watch::Sender<Stage>,
    deadline: OnceLock<Instant>,
}

/// How far the first partition is.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    #[default]
    Waiting,
    /// It took its first file.
    Started,
    /// The groups of its first batch are admitted, or it ended without one.
    Admitted,
}

impl FirstBatch {
    /// One budget of all the waiting of the partitions, from when the first of them waits: a first
    /// partition that is slow, or never polled, holds the others up no longer.
    const MAX_WAIT: Duration = Duration::from_millis(10);

    /// `stream`, of the first partition, telling the others how far it is.
    fn follow(
        self: &Arc<Self>,
        mut stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        /// A partition dropped before its first batch holds no other up.
        struct Following(Arc<FirstBatch>);
        impl Drop for Following {
            fn drop(&mut self) {
                self.0.reach(Stage::Admitted);
            }
        }
        let schema = stream.schema();
        let following = Following(Arc::clone(self));
        let stream = futures::stream::poll_fn(move |cx| {
            let polled = stream.poll_next_unpin(cx);
            following.0.reach(match &polled {
                Poll::Pending => Stage::Started,
                Poll::Ready(_) => Stage::Admitted,
            });
            polled
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    /// `input`, of another partition, started after the first one, and with its first batch held
    /// back until the first one admitted the groups of its own.
    fn wait_for(
        self: &Arc<Self>,
        mut input: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        let schema = input.schema();
        let first = Arc::clone(self);
        let stream = futures::stream::once(async move {
            first.wait(Stage::Started).await;
            let batch = input.next().await;
            first.wait(Stage::Admitted).await;
            futures::stream::iter(batch).chain(input)
        })
        .flatten();
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    fn reach(&self, stage: Stage) {
        if *self.stage.borrow() < stage {
            self.stage
                .send_modify(|reached| *reached = stage.max(*reached));
        }
    }

    async fn wait(&self, stage: Stage) {
        if *self.stage.borrow() >= stage {
            return;
        }
        let deadline = *self
            .deadline
            .get_or_init(|| Instant::now() + Self::MAX_WAIT);
        if Instant::now() >= deadline {
            return;
        }
        let mut reached = self.stage.subscribe();
        let _ = timeout_at(deadline, reached.wait_for(|reached| *reached >= stage)).await;
    }
}

/// One partition's filtering of its batches.
struct Admission {
    groups: Vec<Arc<dyn PhysicalExpr>>,
    converter: RowConverter,
    admitted: Arc<AdmittedGroups>,
    /// The groups this partition saw admitted.
    known: HashSet<Box<[u8]>>,
    metrics: BaselineMetrics,
}

impl Admission {
    fn filter(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let _timer = self.metrics.elapsed_compute().timer();
        if self.admitted.passes_all() {
            self.metrics.record_output(batch.num_rows());
            return Ok(batch.clone());
        }
        if let Some(admitted) = self.admitted.members_by_values(batch) {
            let batch = filter_record_batch(batch, &admitted?)?;
            self.metrics.record_output(batch.num_rows());
            return Ok(batch);
        }
        let columns = self
            .groups
            .iter()
            .map(|expr| expr.evaluate(batch)?.into_array(batch.num_rows()))
            .collect::<Result<Vec<ArrayRef>>>()?;
        if let Some(admitted) = self.admitted.members_by_packed_keys(&columns) {
            let batch = filter_record_batch(batch, &admitted?)?;
            self.metrics.record_output(batch.num_rows());
            return Ok(batch);
        }
        let rows = self.converter.convert_columns(&columns)?;
        let admitted = self.admitted.admit(&rows, &columns, &mut self.known)?;
        let batch = filter_record_batch(batch, &admitted)?;
        self.metrics.record_output(batch.num_rows());
        Ok(batch)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::utils::collect_columns;

    use super::*;

    fn columns(keys: &[(i64, Option<&str>)]) -> Vec<ArrayRef> {
        let k1: ArrayRef = Arc::new(Int64Array::from_iter_values(keys.iter().map(|k| k.0)));
        let k2: ArrayRef = Arc::new(StringArray::from_iter(keys.iter().map(|k| k.1)));
        vec![k1, k2]
    }

    fn values(admitted: BooleanArray) -> Vec<bool> {
        admitted.iter().map(Option::unwrap).collect()
    }

    /// The test of the filters of all the columns as they are now.
    fn current(filter: &KeyFilter) -> Arc<dyn PhysicalExpr> {
        conjunction(filter.exprs.iter().map(|expr| expr.current().unwrap()))
    }

    /// Groups by `k1` and `k2` and their filter, with the converter of their rows.
    fn admitted(limit: usize) -> (AdmittedGroups, Arc<KeyFilter>, RowConverter) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int64, false),
            Field::new("k2", DataType::Utf8, true),
        ]));
        let groups: Vec<Arc<dyn PhysicalExpr>> = vec![
            Arc::new(Column::new("k1", 0)),
            Arc::new(Column::new("k2", 1)),
        ];
        let filter = Arc::new(KeyFilter::try_new(&groups, schema).unwrap().unwrap());
        let groups = AdmittedGroups::new(limit, 2, Some(Arc::clone(&filter)), None);
        let converter = RowConverter::new(vec![
            SortField::new(DataType::Int64),
            SortField::new(DataType::Utf8),
        ])
        .unwrap();
        (groups, filter, converter)
    }

    fn admit(
        groups: &AdmittedGroups,
        converter: &RowConverter,
        keys: &[(i64, Option<&str>)],
    ) -> Vec<bool> {
        let columns = columns(keys);
        let rows = converter.convert_columns(&columns).unwrap();
        values(
            groups
                .admit(&rows, &columns, &mut HashSet::default())
                .unwrap(),
        )
    }

    /// A direct Parquet scan with empty partitions. No partition can publish a filter by
    /// itself, so we can drive publication and the timeout independently of the reader.
    fn empty_scan(
        schema: SchemaRef,
        partitions: usize,
        predicate: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn ExecutionPlan> {
        use datafusion::datasource::physical_plan::{
            FileGroup, FileScanConfigBuilder, ParquetSource,
        };
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;

        // Model a large input whose readers unexpectedly find no rows.
        let mut statistics = datafusion::common::Statistics::new_unknown(&schema);
        statistics.num_rows = datafusion::common::stats::Precision::Inexact(1_000_000);
        let source = ParquetSource::new(schema)
            .with_predicate(predicate)
            .with_pushdown_filters(true);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_statistics(statistics)
                .with_file_groups(vec![FileGroup::new(vec![]); partitions])
                .build();
        DataSourceExec::from_data_source(config)
    }

    #[test]
    fn only_a_scan_with_our_filter_and_other_columns_to_spare_waits() {
        let (_, filter, _) = admitted(2);
        let (_, other, _) = admitted(2);
        let scan =
            |n, f: &KeyFilter| empty_scan(Arc::clone(&filter.schema), n, conjunction(f.dynamic()));
        assert!(ScanStart::for_input(&scan(32, &other), &filter, 2).is_none());
        assert!(ScanStart::for_input(&scan(4, &filter), &filter, 2).is_none());
        let one = Arc::new(filter.schema.project(&[0]).unwrap());
        let input = empty_scan(one, 32, filter.exprs[0].clone());
        assert!(ScanStart::for_input(&input, &filter, 2).is_none());
        // Pushdown may accept only some columns.
        let input = empty_scan(Arc::clone(&filter.schema), 32, filter.exprs[0].clone());
        let start = ScanStart::for_input(&input, &filter, 2).unwrap();
        assert!(Arc::ptr_eq(&start.filter, &filter.exprs[0]));
    }

    #[test]
    fn another_predicate_can_leave_too_few_rows_to_fill_the_limit() {
        let (_, filter, _) = admitted(2);
        let (_, other, _) = admitted(2);
        for predicate in [
            is_null(Arc::clone(&filter.columns[1])).unwrap(),
            other.exprs[0].clone() as Arc<dyn PhysicalExpr>,
        ] {
            let input = empty_scan(
                Arc::clone(&filter.schema),
                32,
                conjunction(filter.dynamic().chain([predicate])),
            );
            assert!(ScanStart::for_input(&input, &filter, 2).is_none());
        }
    }

    #[test]
    fn the_filter_must_be_likely_to_skip_other_columns() {
        use datafusion::common::Statistics;
        use datafusion::common::stats::Precision;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::datasource::source::DataSourceExec;

        let (_, filter, _) = admitted(2);
        let scan = |key: usize,
                    distinct: Option<usize>,
                    rows: Precision<usize>|
         -> Arc<dyn ExecutionPlan> {
            let input = empty_scan(Arc::clone(&filter.schema), 32, filter.exprs[key].clone());
            let (config, _) = parquet_scan(&input).unwrap();
            let mut statistics = Statistics::new_unknown(&filter.schema);
            statistics.num_rows = rows;
            if let Some(values) = distinct {
                statistics.column_statistics[key].distinct_count = Precision::Inexact(values);
            }
            DataSourceExec::from_data_source(
                FileScanConfigBuilder::from(config.clone())
                    .with_statistics(statistics)
                    .build(),
            )
        };
        // Eight of the 32 readers must have a chance to reach the keep-all threshold.
        let enough = Precision::Inexact(4 * PASS_ALL_AFTER_ROWS);
        let short = Precision::Inexact(4 * PASS_ALL_AFTER_ROWS - 1);
        assert!(ScanStart::for_input(&scan(0, None, short), &filter, 2).is_none());
        assert!(ScanStart::for_input(&scan(0, None, Precision::Absent), &filter, 2).is_none());
        // No useful distinct estimate for the string. A fixed-width column that did not
        // reach the scan is no reason to wait for it.
        assert!(ScanStart::for_input(&scan(1, None, enough), &filter, 2).is_none());
        assert!(ScanStart::for_input(&scan(1, Some(1024), enough), &filter, 2).is_some());
        // The same key can be selective for a small limit and dense for a larger one.
        let input = scan(0, Some(256), enough);
        assert!(ScanStart::for_input(&input, &filter, 2).is_some());
        assert!(ScanStart::for_input(&input, &filter, 3).is_none());
        assert!(ScanStart::for_input(&input, &filter, 0).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn readers_start_on_poll_and_resume_when_the_scan_filter_completes() {
        use futures::FutureExt;

        for restrict in [false, true] {
            let (_, filter, converter) = admitted(2);
            let input = empty_scan(
                Arc::clone(&filter.schema),
                32,
                conjunction(filter.dynamic()),
            );
            let limit = GroupLimitExec::with_scan_filters(
                input,
                filter.columns.clone(),
                2,
                filter.dynamic().collect(),
            )
            .unwrap();
            let start = limit.scan_start.as_ref().unwrap();
            let context = Arc::new(TaskContext::default());
            // This test runtime has one worker. Even with 32 partitions it should never wait.
            let mut single = limit.execute(0, Arc::clone(&context)).unwrap();
            assert!(matches!(single.next().now_or_never(), Some(None)));
            assert!(start.deadline.get().is_none());
            let mut streams = (0..32)
                .map(|p| {
                    let input = limit.input.execute(p, Arc::clone(&context)).unwrap();
                    start.schedule(input)
                })
                .collect::<Vec<_>>();
            assert!(start.deadline.get().is_none());
            // The last streams constructed are the first to be polled.
            for stream in streams.iter_mut().rev().take(start.readers) {
                assert!(matches!(stream.next().now_or_never(), Some(None)));
            }
            let mut next = std::pin::pin!(streams[0].next());
            assert!(futures::poll!(&mut next).is_pending());
            if restrict {
                let rows = [(1, None), (2, Some("x")), (3, None), (4, None)];
                assert_eq!(
                    admit(&limit.admitted, &converter, &rows),
                    [true, true, false, false]
                );
            } else {
                limit.keep_all();
            }
            assert!(matches!(
                futures::poll!(&mut next),
                std::task::Poll::Ready(None)
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn empty_or_cancelled_readers_cost_at_most_one_wait_for_the_whole_scan() {
        use futures::FutureExt;

        let (_, filter, _) = admitted(2);
        let input = empty_scan(
            Arc::clone(&filter.schema),
            64,
            conjunction(filter.dynamic()),
        );
        let start = ScanStart::for_input(&input, &filter, 2).unwrap();
        for _ in 0..start.readers {
            assert!(start.wait().now_or_never().is_some());
        }
        let mut waiting = std::pin::pin!(start.wait());
        assert!(futures::poll!(&mut waiting).is_pending());
        tokio::time::advance(ScanStart::MAX_WAIT / 2).await;
        let mut later = std::pin::pin!(start.wait());
        assert!(futures::poll!(&mut later).is_pending());
        tokio::time::advance(ScanStart::MAX_WAIT / 2 + Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut waiting).is_ready());
        assert!(futures::poll!(&mut later).is_ready());
        assert!(start.wait().now_or_never().is_some());
        // The wait only schedules readers. The producer can still publish the real filter.
        assert!(!start.filter.is_complete());
    }

    /// A stream of `batches`, and what makes it yield the next one, or end after the last.
    fn stepped(
        batches: Vec<RecordBatch>,
    ) -> (
        SendableRecordBatchStream,
        tokio::sync::mpsc::UnboundedSender<()>,
    ) {
        let schema = crate::test_source::batch(&[]).schema();
        let (step, mut steps) = tokio::sync::mpsc::unbounded_channel();
        let mut batches = batches.into_iter();
        let stream =
            futures::stream::poll_fn(move |cx| steps.poll_recv(cx).map(|_| batches.next().map(Ok)));
        (
            Box::pin(RecordBatchStreamAdapter::new(schema, stream)),
            step,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_partition_admits_its_first_batch_before_the_others() {
        use crate::test_source::batch;

        // What the first partition does while another holds its first batch: yields one, ends
        // without one, or is dropped.
        for case in 0..3 {
            let first = Arc::new(FirstBatch::default());
            let (stream, step) = stepped(if case == 0 { vec![batch(&[1])] } else { vec![] });
            let mut lead = Some(first.follow(stream));
            let (stream, other_step) = stepped(vec![batch(&[2]), batch(&[3])]);
            let mut other = first.wait_for(stream);
            other_step.send(()).unwrap();
            let mut next = other.next();
            assert!(futures::poll!(&mut next).is_pending());
            assert!(futures::poll!(lead.as_mut().unwrap().next()).is_pending());
            assert_eq!(*first.stage.borrow(), Stage::Started);
            // The other one reads its first batch, which it holds back.
            assert!(futures::poll!(&mut next).is_pending());
            if case == 2 {
                lead = None;
            } else {
                step.send(()).unwrap();
                assert!(futures::poll!(lead.as_mut().unwrap().next()).is_ready());
            }
            assert_eq!(lead.is_none(), case == 2);
            let polled = futures::poll!(&mut next);
            assert!(matches!(polled, Poll::Ready(Some(Ok(held))) if held == batch(&[2])));
            // And no batch after it.
            other_step.send(()).unwrap();
            let polled = futures::poll!(other.next());
            assert!(matches!(polled, Poll::Ready(Some(Ok(later))) if later == batch(&[3])));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_first_partition_costs_at_most_one_wait() {
        use crate::test_source::batch;

        let first = Arc::new(FirstBatch::default());
        let mut others: Vec<_> = (0..3)
            .map(|_| {
                let (stream, step) = stepped(vec![batch(&[1])]);
                step.send(()).unwrap();
                first.wait_for(stream)
            })
            .collect();
        let began = Instant::now();
        for other in &mut others {
            assert!(other.next().await.unwrap().is_ok());
        }
        assert_eq!(began.elapsed(), FirstBatch::MAX_WAIT);
    }

    #[test]
    fn groups_are_admitted_while_there_is_room_and_then_only_those() {
        let (groups, filter, converter) = admitted(2);
        // One partition admits two groups; the rows of three others in the same batch are left
        // out.
        let first = [
            (1, Some("a")),
            (2, None),
            (3, Some("c")),
            (4, Some("d")),
            (5, Some("e")),
        ];
        assert_eq!(
            admit(&groups, &converter, &first),
            [true, true, false, false, false]
        );
        // Another partition passes the rows of the admitted groups only.
        let second = [(3, Some("c")), (2, None), (1, Some("b"))];
        assert_eq!(admit(&groups, &converter, &second), [false, true, false]);
        // The admitted groups hold few of the rows, so the scan below skips the values no
        // admitted group takes, but keeps null keys.
        let keys = [
            (1, Some("a")),
            (2, None),
            (3, Some("c")),
            (1, Some("b")),
            (2, Some("a")),
        ];
        let batch = RecordBatch::try_new(
            Arc::clone(&groups.filter.as_ref().unwrap().schema),
            columns(&keys),
        )
        .unwrap();
        let kept = current(&filter).evaluate(&batch).unwrap();
        let kept = kept.into_array(batch.num_rows()).unwrap();
        let kept = kept.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            kept.iter()
                .map(|kept| kept == Some(true))
                .collect::<Vec<_>>(),
            [true, true, false, false, true]
        );
        // Each column has a filter of its own, over that column alone, and together they keep
        // the same rows: (1, "b") is rejected by the second column alone.
        let kept_by = |expr: &DynamicFilterPhysicalExpr| {
            let columns = collect_columns(&expr.current().unwrap());
            assert!(columns.len() == 1);
            let kept = expr.current().unwrap().evaluate(&batch).unwrap();
            let kept = kept.into_array(batch.num_rows()).unwrap();
            (
                columns.into_iter().next().unwrap().name().to_string(),
                kept.as_boolean()
                    .iter()
                    .map(|kept| kept == Some(true))
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(
            kept_by(&filter.exprs[0]),
            ("k1".to_string(), vec![true, true, false, true, true])
        );
        assert_eq!(
            kept_by(&filter.exprs[1]),
            ("k2".to_string(), vec![true, true, false, false, true])
        );
        // Groups that hold most of the rows leave the scan unfiltered.
        let (common, filter, converter) = admitted(2);
        let rows = [(1, Some("a")), (1, Some("a")), (2, None), (3, Some("c"))];
        assert_eq!(admit(&common, &converter, &rows), [true, true, true, false]);
        assert!(
            filter
                .exprs
                .iter()
                .all(|expr| expr.current().unwrap().to_string() == "true")
        );
        // Groups too few to fill the limit: past 65,536 rows, every row passes.
        let (few, filter, converter) = admitted(3);
        assert_eq!(admit(&few, &converter, &first[..2]), [true, true]);
        let many = vec![(1, Some("a")); PASS_ALL_AFTER_ROWS];
        assert!(admit(&few, &converter, &many).iter().all(|&kept| kept));
        let others = [(7, Some("x")), (8, Some("y")), (9, None), (10, None)];
        assert_eq!(admit(&few, &converter, &others), [true; 4]);
        assert!(few.passes_all());
        assert!(
            filter
                .exprs
                .iter()
                .all(|expr| expr.current().unwrap().to_string() == "true")
        );
        let (none, _, converter) = admitted(0);
        assert_eq!(admit(&none, &converter, &first), [false; 5]);
    }

    #[test]
    fn the_batch_that_fills_the_limit_keeps_every_occurrence_of_its_groups() {
        let keys = [(1, Some("a")), (2, None), (1, Some("b")), (1, None)];
        for last in [0, 1, 7, 8, 62, 63, 64, 65, 128] {
            let (groups, _, converter) = admitted(3);
            let mut known = HashSet::default();
            let mut partition = |batch: &[(i64, Option<&str>)]| {
                let columns = columns(batch);
                let rows = converter.convert_columns(&columns).unwrap();
                values(groups.admit(&rows, &columns, &mut known).unwrap())
            };
            assert_eq!(partition(&keys[..1]), [true]);
            // A different partition admits the second key.
            assert_eq!(admit(&groups, &converter, &keys[1..2]), [true]);
            let mut batch = (0..last).map(|i| keys[i % 2]).collect::<Vec<_>>();
            batch.push(keys[2]);
            batch.extend((last + 1..129).map(|i| keys[i % 4]));
            let expected = batch.iter().map(|key| *key != keys[3]).collect::<Vec<_>>();
            assert_eq!(partition(&batch), expected);
            assert_eq!(admit(&groups, &converter, &batch), expected);
            assert_eq!(partition(&keys), [true, true, true, false]);
        }
    }

    #[test]
    fn partitions_racing_to_fill_the_limit_agree_on_whole_groups() {
        let (groups, _, converter) = admitted(5);
        let start = std::sync::Barrier::new(4);
        let keys = (0..256)
            .map(|i| (i % 8, (i % 3 == 0).then_some("a")))
            .collect::<Vec<_>>();
        let masks = std::thread::scope(|scope| {
            let threads = (0..4)
                .map(|offset| {
                    let mut batch = keys.clone();
                    batch.rotate_left(offset);
                    let (start, groups, converter) = (&start, &groups, &converter);
                    scope.spawn(move || {
                        let columns = columns(&batch);
                        let rows = converter.convert_columns(&columns).unwrap();
                        start.wait();
                        let mask = groups
                            .admit(&rows, &columns, &mut HashSet::default())
                            .unwrap();
                        let mut mask = values(mask);
                        mask.rotate_right(offset);
                        mask
                    })
                })
                .collect::<Vec<_>>();
            threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>()
        });
        let accepted = keys
            .iter()
            .zip(&masks[0])
            .filter_map(|(key, keep)| keep.then_some(*key))
            .collect::<HashSet<_>>();
        assert_eq!(accepted.len(), 5);
        let expected = keys
            .iter()
            .map(|key| accepted.contains(key))
            .collect::<Vec<_>>();
        for mask in masks {
            assert_eq!(mask, expected);
        }
    }

    #[test]
    fn a_single_key_is_tested_by_its_values_once_full() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
        let groups: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("k", 0))];
        let filter = Arc::new(
            KeyFilter::try_new(&groups, Arc::clone(&schema))
                .unwrap()
                .unwrap(),
        );
        let admitted = AdmittedGroups::new(2, 1, Some(filter), None);
        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)]).unwrap();
        let batch = |keys: &[Option<&str>]| {
            let column: ArrayRef = Arc::new(StringArray::from_iter(keys.iter().copied()));
            RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap()
        };
        let first = batch(&[Some("a"), None, Some("b"), Some("c"), Some("d")]);
        let rows = converter.convert_columns(first.columns()).unwrap();
        let by_rows = admitted
            .admit(&rows, first.columns(), &mut HashSet::default())
            .unwrap();
        assert_eq!(values(by_rows), [true, true, false, false, false]);
        let second = batch(&[Some("b"), None, Some("a"), Some("aa")]);
        let by_values = admitted.members_by_values(&second).unwrap().unwrap();
        let rows = converter.convert_columns(second.columns()).unwrap();
        let by_rows = AdmittedGroups::members(admitted.full.get().unwrap(), &rows);
        assert_eq!(values(by_values), values(by_rows));
    }

    #[test]
    fn integer_keys_are_tested_by_their_packed_keys_once_full() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int64, false),
        ]));
        let groups: Vec<Arc<dyn PhysicalExpr>> =
            vec![Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1))];
        let admitted = AdmittedGroups::new(3, 2, None, packing(&groups, &schema));
        assert!(admitted.packing.is_some());
        let converter = RowConverter::new(vec![
            SortField::new(DataType::Int32),
            SortField::new(DataType::Int64),
        ])
        .unwrap();
        let columns = |keys: &[(Option<i32>, i64)]| -> Vec<ArrayRef> {
            vec![
                Arc::new(Int32Array::from_iter(keys.iter().map(|k| k.0))),
                Arc::new(Int64Array::from_iter_values(keys.iter().map(|k| k.1))),
            ]
        };
        let first = columns(&[(Some(1), 2), (None, 0), (Some(0), 0), (Some(5), 5)]);
        let rows = converter.convert_columns(&first).unwrap();
        let by_rows = admitted
            .admit(&rows, &first, &mut HashSet::default())
            .unwrap();
        assert_eq!(values(by_rows), [true, true, true, false]);
        // A null is not zero, and each key is tested whole.
        let second = columns(&[
            (Some(0), 0),
            (None, 0),
            (Some(1), 0),
            (Some(0), 2),
            (Some(1), 2),
            (None, 2),
        ]);
        let by_packed = admitted.members_by_packed_keys(&second).unwrap().unwrap();
        let rows = converter.convert_columns(&second).unwrap();
        let by_rows = values(AdmittedGroups::members(admitted.full.get().unwrap(), &rows));
        assert_eq!(values(by_packed), by_rows);
        assert_eq!(by_rows, [true, true, false, false, true, false]);
    }

    #[test]
    fn group_limits_are_fingerprinted_by_their_groups_and_keys() {
        use lakeserve_common_datafusion::fingerprint::plan_fingerprints;

        use crate::options::default_session_options;
        use crate::test_source::{Source, batch};

        let input: Arc<dyn ExecutionPlan> = Arc::new(Source::new(Some(1), &[&[&[1, 2, 3]]]));
        let groups: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("v", 0))];
        let options = default_session_options();
        let of = |plan: GroupLimitExec| plan_fingerprints(&plan, &options).fingerprint.unwrap();
        let seen = |limit| GroupLimitExec::new(Arc::clone(&input), groups.clone(), limit).unwrap();
        let admitting = |keys: &[i64]| {
            GroupLimitExec::with_keys(Arc::clone(&input), groups.clone(), batch(keys)).unwrap()
        };
        // Results kept of one run stand in for another's: any groups are a valid answer.
        assert_eq!(of(seen(2)), of(seen(2)));
        assert_ne!(of(seen(2)), of(seen(3)));
        assert_eq!(of(admitting(&[1, 2])), of(admitting(&[1, 2])));
        assert_ne!(of(admitting(&[1, 2])), of(admitting(&[1, 3])));
        assert_ne!(of(admitting(&[1, 2])), of(seen(2)));
    }
}
