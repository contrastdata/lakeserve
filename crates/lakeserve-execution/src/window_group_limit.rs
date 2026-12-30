//! Rows that cannot be among the first rows of their window partition, dropped before the sort.
//!
//! Under `WHERE rn <= K` over `rn = ROW_NUMBER() OVER (PARTITION BY k ORDER BY o)` (or `RANK`, or
//! `DENSE_RANK`), a row with K rows of its key strictly before it in the ordering (for
//! `DENSE_RANK`, K distinct values strictly before its own) has a rank above K in every valid
//! execution, and the filter removes it. [`WindowGroupLimitExec`] sits below the sort of the
//! window, and below the exchange that feeds it, and drops such rows as early as it can tell: for
//! each key, it holds the ordering values of the K best rows that its stream has seen, and drops a
//! row strictly worse than the K-th of them. Ties with it pass. The sort, the window and the
//! filter above stay as they are, so the answer is theirs; they only see fewer rows.
//!
//! The cut may stop at any time, as stopping only lets more rows through. Each stream holds at
//! most [`BUDGET`] bytes of values, reserved from the query's pool before they are allocated, and
//! forgets them all when it would hold more. It lets every row through from then on, having
//! released what it held, if the pool refuses a reservation or is half used (the memory is the
//! sort's to take), or once a probe of its first rows ([`probe_rows`]) has left it dropping less
//! than a fifth of them. Its streams share nothing, so it runs on workers as on a single node.

use std::cmp::Ordering;
use std::fmt::Formatter;
use std::hash::BuildHasher;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics, internal_err};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::FilterRenewal;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{CardinalityEffect, apply_expression_roots};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions,
};
use futures::StreamExt;
use hashbrown::{DefaultHashBuilder, HashTable};

/// The largest bound the cut is planned for; Spark's `windowGroupLimitThreshold`.
pub const MAX_LIMIT: usize = 1000;

/// The input rows of a stream after which, at each batch, it lets every row through if it has
/// dropped less than a fifth of its input, the share at which DataFusion skips a partial
/// aggregation. The cut costs less per row and pays for less, so it decides sooner.
pub const PROBE_ROWS: usize = 1 << 15;

/// The input rows after which a stream that has dropped less than a fifth of them also gives up
/// if more than seven in eight of them were the first of their key: with keys this close to
/// unique, there is little to drop and every row costs a new key. After twice as many, it gives
/// up likewise if three in four found their key holding fewer than K values, which no row can be
/// dropped behind.
pub const EARLY_PROBE_ROWS: usize = 1 << 12;

/// The most bytes of keys and values one stream holds; when it would hold more, it forgets them
/// and starts again. Trino's partial top-N ranking flushes at as many.
pub const BUDGET: usize = 16 << 20;

/// The probe of a stream expected to see `rows` rows: a sixteenth of them, between the early
/// probe and the probe, so that a cut that gives up costs little of its rows' work.
pub fn probe_rows(rows: Option<usize>) -> usize {
    rows.map_or(PROBE_ROWS, |rows| {
        (rows / 16).clamp(EARLY_PROBE_ROWS, PROBE_ROWS)
    })
}

/// The probe and budget of the cut's streams: the constants above, smaller in tests.
#[derive(Debug, Clone, Copy)]
struct Tuning {
    early_probe_rows: usize,
    probe_rows: usize,
    budget: usize,
}

/// What the bound counts before a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ranked {
    /// The rows strictly before it: `ROW_NUMBER` and `RANK`.
    Rows,
    /// The distinct ordering values strictly before its own: `DENSE_RANK`.
    Values,
}

/// Where the cut sits, for its display: below the exchange that feeds the sort, where each stream
/// sees part of a key's rows, or directly below the sort.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    BelowExchange,
    BelowSort,
}

/// Passes on the rows of each partition that may be among the first `limit` of their window
/// partition by `order_by`: drops a row only if `limit` rows of its key (or, for
/// [`Ranked::Values`], `limit` distinct values) that the stream has seen are strictly before it.
#[derive(Debug)]
pub struct WindowGroupLimitExec {
    input: Arc<dyn ExecutionPlan>,
    partition_by: Vec<Arc<dyn PhysicalExpr>>,
    order_by: LexOrdering,
    limit: usize,
    ranked: Ranked,
    placement: Placement,
    tuning: Tuning,
    metrics: ExecutionPlanMetricsSet,
}

impl WindowGroupLimitExec {
    /// A cut of `input` whose streams probe `probe_rows` rows before they may give up.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        partition_by: Vec<Arc<dyn PhysicalExpr>>,
        order_by: LexOrdering,
        limit: usize,
        ranked: Ranked,
        placement: Placement,
        probe_rows: usize,
    ) -> Result<Self> {
        if limit == 0 {
            return internal_err!("a window group limit keeps at least one row of a key");
        }
        Ok(Self {
            input,
            partition_by,
            order_by,
            limit,
            ranked,
            placement,
            tuning: Tuning {
                early_probe_rows: EARLY_PROBE_ROWS.min(probe_rows),
                probe_rows,
                budget: BUDGET,
            },
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// The cut with a probe of `probe_rows` rows and a budget of `budget` bytes per stream.
    #[cfg(test)]
    fn with_tuning(mut self, probe_rows: usize, budget: usize) -> Self {
        self.tuning = Tuning {
            early_probe_rows: probe_rows,
            probe_rows,
            budget,
        };
        self
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn partition_by(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.partition_by
    }

    pub fn order_by(&self) -> &LexOrdering {
        &self.order_by
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn ranked(&self) -> Ranked {
        self.ranked
    }

    pub fn placement(&self) -> Placement {
        self.placement
    }

    pub fn probe_rows(&self) -> usize {
        self.tuning.probe_rows
    }

    fn with_input(&self, input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            input,
            partition_by: self.partition_by.clone(),
            order_by: self.order_by.clone(),
            limit: self.limit,
            ranked: self.ranked,
            placement: self.placement,
            tuning: self.tuning,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for WindowGroupLimitExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let partition_by = self
            .partition_by
            .iter()
            .map(|expr| expr.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let ranked = match self.ranked {
            Ranked::Rows => "rows",
            Ranked::Values => "values",
        };
        let placement = match self.placement {
            Placement::BelowExchange => "partial",
            Placement::BelowSort => "final",
        };
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "{}: {placement}, limit={}, ranked={ranked}, partition_by=[{partition_by}], \
                 order_by=[{}], probe={}",
                self.name(),
                self.limit,
                self.order_by,
                self.tuning.probe_rows
            ),
            DisplayFormatType::TreeRender => {
                writeln!(f, "{placement}")?;
                writeln!(f, "limit={}", self.limit)?;
                writeln!(f, "ranked={ranked}")?;
                writeln!(f, "partition_by=[{partition_by}]")?;
                writeln!(f, "order_by=[{}]", self.order_by)
            }
        }
    }
}

impl ExecutionPlan for WindowGroupLimitExec {
    fn name(&self) -> &'static str {
        "WindowGroupLimitExec"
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
        let order_by = self.order_by.iter().map(|sort| Arc::clone(&sort.expr));
        apply_expression_roots(self.partition_by.iter().cloned().chain(order_by), f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn renewed(
        &self,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _renewal: &mut FilterRenewal,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(Some(Arc::new(self.with_input(children.swap_remove(0)))))
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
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
        // Streams hold their own state; only the metrics are of an execution.
        Ok(Arc::new(self.with_input(Arc::clone(&self.input))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.input.schema();
        let metrics = CutMetrics::new(&self.metrics, partition);
        let pool = Arc::clone(context.memory_pool());
        let reservation = MemoryConsumer::new(format!("WindowGroupLimit[{partition}]"))
            .with_can_spill(true)
            .register(&pool);
        let mut cut = Cut::new(self, pool, reservation, metrics);
        let input = self.input.execute(partition, context)?;
        let stream = input.filter_map(move |batch| {
            let batch = batch.map(|batch| cut.filter(batch));
            futures::future::ready(match batch {
                Ok(batch) if batch.num_rows() == 0 => None,
                batch => Some(batch),
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        // At most the input's rows: as many if it gives up.
        match input_stats.first() {
            Some(stats) => Ok(Arc::new(stats.as_ref().clone().to_inexact())),
            None => Ok(Arc::new(Statistics::new_unknown(&self.schema()))),
        }
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }
}

/// What a stream of the cut reports.
struct CutMetrics {
    baseline: BaselineMetrics,
    input_rows: Count,
    dropped_rows: Count,
    keys_held: Gauge,
    bytes_held: Gauge,
    gave_up: Count,
    memory_refused: Count,
    resets: Count,
}

impl CutMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let builder = || MetricBuilder::new(metrics);
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            input_rows: builder().counter("input_rows", partition),
            dropped_rows: builder().counter("dropped_rows", partition),
            keys_held: builder().gauge("keys_held", partition),
            bytes_held: builder().gauge("bytes_held", partition),
            gave_up: builder().counter("gave_up", partition),
            memory_refused: builder().counter("memory_refused", partition),
            resets: builder().counter("resets", partition),
        }
    }
}

/// A run of bytes in [`Groups::bytes`].
#[derive(Debug, Clone, Copy, Default)]
struct Span {
    start: usize,
    len: usize,
}

/// The values a key holds: one until it holds two, then at most `limit` in ascending order.
#[derive(Debug)]
enum Held {
    One(Span),
    Many(Vec<Span>),
}

#[derive(Debug)]
struct Group {
    hash: u64,
    key: Span,
    held: Held,
}

/// The keys of a stream and the values each holds, with the bytes they take.
#[derive(Debug, Default)]
struct Groups {
    table: HashTable<usize>,
    groups: Vec<Group>,
    /// The bytes of every key and value; a value replaced in place may leave some unused.
    bytes: Vec<u8>,
    /// The bytes of the values of keys that hold several, `limit` spans each.
    many: usize,
}

impl Groups {
    /// The bytes the groups take.
    fn size(&self) -> usize {
        self.table.allocation_size()
            + self.groups.capacity() * size_of::<Group>()
            + self.bytes.capacity()
            + self.many
    }

    fn bytes_of(&self, span: Span) -> &[u8] {
        &self.bytes[span.start..span.start + span.len]
    }
}

/// The decision of one stream which rows to drop, and the memory it holds for it.
struct Cut {
    partition_by: Vec<Arc<dyn PhysicalExpr>>,
    order_by: Vec<Arc<dyn PhysicalExpr>>,
    /// The row format of the keys, if there are any, and of the ordering values; `None` if the
    /// format does not cover a column, in which case every row passes.
    converters: Option<(Option<RowConverter>, RowConverter)>,
    limit: usize,
    ranked: Ranked,
    tuning: Tuning,
    hasher: DefaultHashBuilder,
    groups: Groups,
    /// Whether every row passes from now on.
    passing: bool,
    input_rows: usize,
    dropped_rows: usize,
    /// The rows that were the first of their key, counted over every key the stream forgot.
    new_keys: usize,
    /// The rows that found their key holding fewer than `limit` values, new keys included.
    fills: usize,
    /// The query's pool: the cut holds memory only while it is less than half used.
    pool: Arc<dyn MemoryPool>,
    reservation: MemoryReservation,
    metrics: CutMetrics,
}

/// Whether the groups have room for what a row adds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Room {
    Made,
    /// They forgot every key, at the budget: the row passes, and is not held.
    Forgotten,
    /// The pool refused the memory: the cut stops.
    Refused,
}

/// Returns from [`Cut::admit`] unless `ensure` made room: the row passes if the groups were
/// forgotten, and the cut stops if the pool refused.
macro_rules! room {
    ($room:expr) => {
        match $room {
            Room::Made => {}
            Room::Forgotten => return Some(true),
            Room::Refused => return None,
        }
    };
}

/// What a row may add to what the groups hold.
#[derive(Debug, Clone, Copy)]
enum Growth {
    /// A new key with its first value.
    Group { key: usize, value: usize },
    /// A value appended to the bytes, and the spans a key's vector of values grows by.
    Value { value: usize, spans: usize },
}

impl Cut {
    /// The cut of one stream of `exec`.
    fn new(
        exec: &WindowGroupLimitExec,
        pool: Arc<dyn MemoryPool>,
        reservation: MemoryReservation,
        metrics: CutMetrics,
    ) -> Self {
        let schema = exec.input.schema();
        let partition_by = exec.partition_by.clone();
        let order_by = &exec.order_by;
        let (limit, ranked, tuning) = (exec.limit, exec.ranked, exec.tuning);
        let converters = converters(&schema, &partition_by, order_by).ok().flatten();
        Self {
            partition_by,
            order_by: order_by.iter().map(|sort| Arc::clone(&sort.expr)).collect(),
            passing: converters.is_none(),
            converters,
            limit,
            ranked,
            tuning,
            hasher: DefaultHashBuilder::default(),
            groups: Groups::default(),
            input_rows: 0,
            dropped_rows: 0,
            new_keys: 0,
            fills: 0,
            pool,
            reservation,
            metrics,
        }
    }

    /// Whether the query's pool leaves room for the cut to hold `more` bytes: it holds memory
    /// only while the pool is less than half used, so that the operators that need memory to
    /// answer, such as the sort above it, find it.
    #[expect(
        clippy::disallowed_methods,
        reason = "the operator grows within the pool of the process that runs it"
    )]
    fn pool_has_room(&self, more: usize) -> bool {
        match self.pool.memory_limit() {
            MemoryLimit::Finite(limit) => self.pool.reserved() + more <= limit / 2,
            _ => true,
        }
    }

    /// The rows of `batch` that may be among the first of their key.
    fn filter(&mut self, batch: RecordBatch) -> RecordBatch {
        let rows = batch.num_rows();
        let baseline = self.metrics.baseline.clone();
        let _timer = baseline.elapsed_compute().timer();
        self.metrics.input_rows.add(rows);
        if self.passing || rows == 0 {
            baseline.record_output(rows);
            return batch;
        }
        self.input_rows += rows;
        // Others came to need the memory it holds.
        if self.reservation.size() > 0 && !self.pool_has_room(0) {
            self.metrics.memory_refused.add(1);
            self.give_up();
            baseline.record_output(rows);
            return batch;
        }
        // The cut never fails the query: on an error of its own, every row passes from then on.
        let (kept, stopped) = match self.keep(&batch) {
            Ok(Some(kept)) => kept,
            Ok(None) | Err(_) => {
                self.give_up();
                baseline.record_output(rows);
                return batch;
            }
        };
        let dropped = rows - kept.count_set_bits();
        self.dropped_rows += dropped;
        self.metrics.dropped_rows.add(dropped);
        self.metrics.keys_held.set_max(self.groups.groups.len());
        self.metrics.bytes_held.set_max(self.groups.size());
        if stopped || self.drops_too_little(self.input_rows, self.dropped_rows) {
            self.give_up();
        }
        let batch = match dropped {
            0 => batch,
            _ => filter_record_batch(&batch, &BooleanArray::new(kept, None)).unwrap_or(batch),
        };
        baseline.record_output(batch.num_rows());
        batch
    }

    /// Whether the stream drops too little of its input to go on, having seen `rows` rows and
    /// dropped `dropped`: less than a fifth after the probe, or after the early probe with nearly
    /// unique keys or keys that hold fewer values than the limit.
    fn drops_too_little(&self, rows: usize, dropped: usize) -> bool {
        let tuning = self.tuning;
        let early = tuning.early_probe_rows;
        dropped * 5 < rows
            && (rows >= tuning.probe_rows
                || (rows >= early && self.new_keys * 8 > rows * 7)
                || (rows >= 2 * early && self.fills * 4 > rows * 3))
    }

    /// Whether each row of `batch` passes, and whether the cut stopped in it (the pool refused
    /// memory, or the probe ended dropping too little): the rows it dropped before have their
    /// reasons, and the others pass. `None` if the row format does not cover the columns.
    fn keep(&mut self, batch: &RecordBatch) -> Result<Option<(BooleanBuffer, bool)>> {
        let rows = batch.num_rows();
        let evaluate = |exprs: &[Arc<dyn PhysicalExpr>]| {
            exprs
                .iter()
                .map(|expr| expr.evaluate(batch)?.into_array(rows))
                .collect::<Result<Vec<ArrayRef>>>()
        };
        let Some((key_converter, value_converter)) = &self.converters else {
            return Ok(None);
        };
        // The encoded keys and values of the batch, which last as long as it does.
        let keys: Option<Rows> = match key_converter {
            Some(converter) => Some(converter.convert_columns(&evaluate(&self.partition_by)?)?),
            None => None,
        };
        let values = value_converter.convert_columns(&evaluate(&self.order_by)?)?;
        let mut kept = Vec::with_capacity(rows);
        let mut stopped = false;
        let (seen, mut dropped) = (self.input_rows - rows, self.dropped_rows);
        for row in 0..rows {
            let key = keys.as_ref().map_or(&[][..], |keys| keys.row(row).data());
            match self.admit(key, values.row(row).data()) {
                Some(keep) => {
                    kept.push(keep);
                    dropped += usize::from(!keep);
                }
                None => {
                    stopped = true;
                    break;
                }
            }
            // The probe ends where it ends, not at the end of the batch it ends in.
            if (row + 1) % 1024 == 0 && self.drops_too_little(seen + row + 1, dropped) {
                stopped = true;
                break;
            }
        }
        // The rows not decided pass.
        kept.resize(rows, true);
        Ok(Some((BooleanBuffer::from(kept), stopped)))
    }

    /// Whether the row of `key` with ordering `value` passes, holding its value if it may be
    /// among the first; `None` if the pool refused the memory to hold it.
    fn admit(&mut self, key: &[u8], value: &[u8]) -> Option<bool> {
        let hash = self.hasher.hash_one(key);
        let Groups {
            table,
            groups,
            bytes,
            ..
        } = &self.groups;
        let found = table
            .find(hash, |&index| {
                let group = &groups[index];
                group.hash == hash
                    && bytes.get(group.key.start..group.key.start + group.key.len) == Some(key)
            })
            .copied();
        let Some(index) = found else {
            room!(self.ensure(Growth::Group {
                key: key.len(),
                value: value.len(),
            }));
            self.insert_group(hash, key, value);
            self.new_keys += 1;
            self.fills += 1;
            return Some(true);
        };
        let (limit, ranked) = (self.limit, self.ranked);
        self.fills += usize::from(match &self.groups.groups[index].held {
            Held::One(_) => limit > 1,
            Held::Many(spans) => spans.len() < limit,
        });
        match &self.groups.groups[index].held {
            Held::One(best) => {
                let best = *best;
                let order = value.cmp(self.groups.bytes_of(best));
                match order {
                    Ordering::Greater if limit == 1 => Some(false),
                    Ordering::Equal if limit == 1 || ranked == Ranked::Values => Some(true),
                    Ordering::Less if limit == 1 => {
                        if best.len < value.len() {
                            room!(self.ensure(Growth::Value {
                                value: value.len(),
                                spans: 0,
                            }));
                        }
                        let span = self.store(Some(best), value);
                        self.groups.groups[index].held = Held::One(span);
                        Some(true)
                    }
                    _ => {
                        // A second value: the key holds several from now on, in a vector that
                        // grows to `limit`.
                        let capacity = limit.min(4);
                        room!(self.ensure(Growth::Value {
                            value: value.len(),
                            spans: capacity,
                        }));
                        let span = self.store(None, value);
                        let (low, high) = match order {
                            Ordering::Less => (span, best),
                            _ => (best, span),
                        };
                        let mut spans = Vec::with_capacity(capacity);
                        // Rows: a heap with the largest first; distinct values: ascending.
                        match ranked {
                            Ranked::Rows => spans.extend([high, low]),
                            Ranked::Values => spans.extend([low, high]),
                        }
                        self.groups.many += capacity * size_of::<Span>();
                        self.groups.groups[index].held = Held::Many(spans);
                        Some(true)
                    }
                }
            }
            Held::Many(spans) => match ranked {
                Ranked::Rows => self.admit_row(index, spans.len(), spans.capacity(), value),
                Ranked::Values => self.admit_value(index, value),
            },
        }
    }

    /// The spans `limit` allows a key's vector of `len` spans with `capacity` to grow by before
    /// it takes one more.
    fn more_spans(&self, len: usize, capacity: usize) -> usize {
        if len < capacity {
            0
        } else {
            (capacity * 2).min(self.limit).saturating_sub(capacity)
        }
    }

    /// Whether a row of the key at `index`, which holds the heap of its `len` best values with the
    /// largest first, passes with ordering `value`; `None` if the pool refused the memory.
    fn admit_row(
        &mut self,
        index: usize,
        len: usize,
        capacity: usize,
        value: &[u8],
    ) -> Option<bool> {
        let full = len >= self.limit;
        let reuse = if full {
            let Held::Many(spans) = &self.groups.groups[index].held else {
                return Some(true);
            };
            let largest = spans[0];
            match value.cmp(self.groups.bytes_of(largest)) {
                Ordering::Greater => return Some(false),
                // A tie with the K-th best passes and changes nothing.
                Ordering::Equal => return Some(true),
                Ordering::Less => Some(largest),
            }
        } else {
            None
        };
        let more = if full {
            0
        } else {
            self.more_spans(len, capacity)
        };
        if more > 0 || reuse.is_none_or(|span| span.len < value.len()) {
            room!(self.ensure(Growth::Value {
                value: value.len(),
                spans: more,
            }));
        }
        let span = self.store(reuse, value);
        let Groups {
            groups,
            bytes,
            many,
            ..
        } = &mut self.groups;
        let Some(Held::Many(spans)) = groups.get_mut(index).map(|group| &mut group.held) else {
            return Some(true);
        };
        let cmp = |a: Span, b: Span| {
            bytes[a.start..a.start + a.len].cmp(&bytes[b.start..b.start + b.len])
        };
        if full {
            // The value replaces the largest, and sinks to its place.
            spans[0] = span;
            let mut i = 0;
            loop {
                let (left, right) = (2 * i + 1, 2 * i + 2);
                let mut largest = i;
                if left < spans.len() && cmp(spans[left], spans[largest]).is_gt() {
                    largest = left;
                }
                if right < spans.len() && cmp(spans[right], spans[largest]).is_gt() {
                    largest = right;
                }
                if largest == i {
                    break;
                }
                spans.swap(i, largest);
                i = largest;
            }
        } else {
            if more > 0 {
                spans.reserve_exact(more);
                *many += more * size_of::<Span>();
            }
            // The value rises to its place.
            spans.push(span);
            let mut i = spans.len() - 1;
            while i > 0 {
                let parent = (i - 1) / 2;
                if cmp(spans[i], spans[parent]).is_le() {
                    break;
                }
                spans.swap(i, parent);
                i = parent;
            }
        }
        Some(true)
    }

    /// Whether a row of the key at `index`, which holds its best distinct values in ascending
    /// order, passes with ordering `value`; `None` if the pool refused the memory.
    fn admit_value(&mut self, index: usize, value: &[u8]) -> Option<bool> {
        let Held::Many(spans) = &self.groups.groups[index].held else {
            return Some(true);
        };
        let groups = &self.groups;
        let position = match spans.binary_search_by(|&held| groups.bytes_of(held).cmp(value)) {
            // A value held already counts once.
            Ok(_) => return Some(true),
            Err(position) => position,
        };
        let full = spans.len() >= self.limit;
        if full && position == spans.len() {
            return Some(false);
        }
        // When full, the largest makes room, and its bytes take the value if they can.
        let reuse = if full { spans.last().copied() } else { None };
        let more = if full {
            0
        } else {
            self.more_spans(spans.len(), spans.capacity())
        };
        if more > 0 || reuse.is_none_or(|span| span.len < value.len()) {
            room!(self.ensure(Growth::Value {
                value: value.len(),
                spans: more,
            }));
        }
        let span = self.store(reuse, value);
        let Groups { groups, many, .. } = &mut self.groups;
        if let Some(Held::Many(spans)) = groups.get_mut(index).map(|group| &mut group.held) {
            if full {
                spans.pop();
            } else if more > 0 {
                spans.reserve_exact(more);
                *many += more * size_of::<Span>();
            }
            spans.insert(position, span);
        }
        Some(true)
    }

    fn insert_group(&mut self, hash: u64, key: &[u8], value: &[u8]) {
        let Groups {
            table,
            groups,
            bytes,
            ..
        } = &mut self.groups;
        let key = append(bytes, key);
        let value = append(bytes, value);
        let index = groups.len();
        groups.push(Group {
            hash,
            key,
            held: Held::One(value),
        });
        table.insert_unique(hash, index, |&index| groups[index].hash);
    }

    /// The span of `value` in the bytes: in place of `old` if it fits, else appended.
    fn store(&mut self, old: Option<Span>, value: &[u8]) -> Span {
        let bytes = &mut self.groups.bytes;
        match old {
            Some(old) if old.len >= value.len() => {
                bytes[old.start..old.start + value.len()].copy_from_slice(value);
                Span {
                    start: old.start,
                    len: value.len(),
                }
            }
            _ => append(bytes, value),
        }
    }

    /// Makes room for `growth`, reserving it from the pool before it is allocated, or forgets
    /// every key if the groups would pass the budget.
    fn ensure(&mut self, growth: Growth) -> Room {
        let budget = self.tuning.budget;
        if self.needed(growth) > budget {
            self.groups = Groups::default();
            self.reservation.free();
            self.metrics.resets.add(1);
            return Room::Forgotten;
        }
        let needed = self.needed(growth);
        if needed > self.reservation.size() {
            // Ahead by an eighth of the budget, so that the pool is asked rarely, or by what it
            // needs in a pool short of that.
            let ahead = (self.reservation.size() + budget / 8)
                .min(budget)
                .max(needed);
            let grow = |target: usize| {
                self.pool_has_room(target - self.reservation.size())
                    && self.reservation.try_resize(target).is_ok()
            };
            if !grow(ahead) && !grow(needed) {
                self.metrics.memory_refused.add(1);
                return Room::Refused;
            }
        }
        let Groups {
            table,
            groups,
            bytes,
            ..
        } = &mut self.groups;
        let more = match growth {
            Growth::Group { key, value } => key + value,
            Growth::Value { value, .. } => value,
        };
        if bytes.len() + more > bytes.capacity() {
            bytes.reserve_exact(grown(bytes.capacity(), bytes.len() + more) - bytes.len());
        }
        if let Growth::Group { .. } = growth {
            if groups.len() == groups.capacity() {
                groups.reserve_exact(grown(groups.capacity(), groups.len() + 1) - groups.len());
            }
            if table.len() == table.capacity() {
                table.reserve(1, |&index| groups[index].hash);
            }
        }
        // The table may have grown by more than its estimate.
        let size = self.groups.size() + self.pending(growth);
        if size > self.reservation.size()
            && (!self.pool_has_room(size - self.reservation.size())
                || self.reservation.try_resize(size).is_err())
        {
            self.metrics.memory_refused.add(1);
            return Room::Refused;
        }
        Room::Made
    }

    /// The bytes that `growth` allocates beyond the capacities `ensure` reserved.
    fn pending(&self, growth: Growth) -> usize {
        match growth {
            Growth::Value { spans, .. } => spans * size_of::<Span>(),
            Growth::Group { .. } => 0,
        }
    }

    /// The bytes the groups take once they hold `growth`.
    fn needed(&self, growth: Growth) -> usize {
        let Groups {
            table,
            groups,
            bytes,
            many,
        } = &self.groups;
        let more = match growth {
            Growth::Group { key, value } => key + value,
            Growth::Value { value, .. } => value,
        };
        let bytes = if bytes.len() + more > bytes.capacity() {
            grown(bytes.capacity(), bytes.len() + more)
        } else {
            bytes.capacity()
        };
        let (groups, table) = match growth {
            Growth::Group { .. } => (
                if groups.len() == groups.capacity() {
                    grown(groups.capacity(), groups.len() + 1)
                } else {
                    groups.capacity()
                },
                if table.len() == table.capacity() {
                    table_size(table.len() + 1)
                } else {
                    table.allocation_size()
                },
            ),
            Growth::Value { .. } => (groups.capacity(), table.allocation_size()),
        };
        bytes + many + groups * size_of::<Group>() + table + self.pending(growth)
    }

    /// Lets every row through from now on, and releases what the groups hold.
    fn give_up(&mut self) {
        if self.passing {
            return;
        }
        self.passing = true;
        self.groups = Groups::default();
        self.reservation.free();
        self.metrics.gave_up.add(1);
    }
}

/// The capacity a vector of `capacity` grows to for `needed`: doubled, as `Vec` grows, and at
/// least 64.
fn grown(capacity: usize, needed: usize) -> usize {
    needed.max(capacity * 2).max(64)
}

/// The bytes of a hash table of `len` indices, as hashbrown sizes it: buckets a power of two
/// at most 7/8 full, with a control byte each.
fn table_size(len: usize) -> usize {
    let buckets = if len < 8 {
        if len < 4 { 4 } else { 8 }
    } else {
        (len * 8 / 7).next_power_of_two()
    };
    buckets * (size_of::<usize>() + 1) + 16
}

fn append(bytes: &mut Vec<u8>, value: &[u8]) -> Span {
    let start = bytes.len();
    bytes.extend_from_slice(value);
    Span {
        start,
        len: value.len(),
    }
}

/// The row formats of the keys (none without keys) and of the ordering values, `None` if they
/// do not cover a column.
fn converters(
    schema: &SchemaRef,
    partition_by: &[Arc<dyn PhysicalExpr>],
    order_by: &LexOrdering,
) -> Result<Option<(Option<RowConverter>, RowConverter)>> {
    let keys = partition_by
        .iter()
        .map(|expr| Ok(SortField::new(expr.data_type(schema)?)))
        .collect::<Result<Vec<_>>>()?;
    let values = order_by
        .iter()
        .map(|sort| {
            Ok(SortField::new_with_options(
                sort.expr.data_type(schema)?,
                sort.options,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let types = keys.iter().chain(&values);
    if !RowConverter::supports_fields(&types.cloned().collect::<Vec<_>>()) {
        return Ok(None);
    }
    let keys = if keys.is_empty() {
        None
    } else {
        Some(RowConverter::new(keys)?)
    };
    Ok(Some((keys, RowConverter::new(values)?)))
}

/// Whether the row format covers the PARTITION BY and ORDER BY of a cut over `schema`.
pub fn supports(
    schema: &SchemaRef,
    partition_by: &[Arc<dyn PhysicalExpr>],
    order_by: &LexOrdering,
) -> bool {
    matches!(converters(schema, partition_by, order_by), Ok(Some(_)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
