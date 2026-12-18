//! Paired, execution-local changes of representation. Keys are ordinary nullable
//! UInt32 columns between the two endpoints. In particular a spill within the
//! region needs no new format. Neither endpoint is fingerprintable: cached rows
//! containing IDs must never be used with another execution's dictionary.

use std::fmt::{self, Formatter};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, UInt32Array, new_null_array,
};
use datafusion::arrow::compute::{TakeOptions, concat, max, take};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef, UInt32Type};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, internal_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::GroupSelection;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::distinct_views::distinct_views;
use datafusion::physical_plan::aggregates::group_values::{GroupValues, new_group_values};
use datafusion::physical_plan::aggregates::order::GroupClustering;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;

use super::{BYTES_PER_LABEL, Plan};
use crate::optimizer::columns::unchanged_properties;

/// All partitions of one source column share one append-only numbering. The same
/// string can have different Parquet dictionary indices even within a single file.
#[derive(Clone)]
pub(super) struct Dictionary(Arc<Mutex<Option<State>>>);

fn failed_build() -> DataFusionError {
    DataFusionError::ResourcesExhausted("dictionary build already failed".into())
}

struct State {
    groups: Box<dyn GroupValues>,
    snapshot: Option<Arc<Snapshot>>,
    reservation: Option<MemoryReservation>,
}

// The gather of one partition can outlive this snapshot in the dictionary
// if another partition adds a label. Charge it until its last reader leaves.
struct Snapshot {
    values: ArrayRef,
    _reservation: MemoryReservation,
}

impl State {
    /// A take of a view retains the snapshot's text buffers. Share those
    /// buffers across extensions so batches from earlier partitions don't
    /// each pin a separate copy of all the strings seen so far.
    fn refresh(&mut self) -> Result<Arc<Snapshot>> {
        let prefix = self
            .snapshot
            .take()
            .filter(|s| s.values.data_type() == &DataType::Utf8View);
        let reservation = self
            .reservation
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("missing dictionary for non-null IDs"))?
            .new_empty();
        // The prefix still holds its reservation while we build the new views.
        let shared = prefix.as_ref().map_or(0, |s| {
            s.values
                .as_string_view()
                .data_buffers()
                .iter()
                .map(|b| b.len())
                .sum()
        });
        let estimate = self.groups.size().saturating_sub(shared);
        reservation.try_grow_ahead(estimate)?;
        let len = self.groups.len();
        let indices;
        let selection = if let Some(prefix) = &prefix {
            indices = (prefix.values.len()..len).collect::<Vec<_>>();
            GroupSelection::try_from_indices(&indices, len)?
        } else {
            GroupSelection::all(len)
        };
        let mut values = self
            .groups
            .values_preserving(selection)?
            .pop()
            .ok_or_else(|| internal_datafusion_err!("missing dictionary values"))?;
        if let Some(prefix) = prefix {
            // Avoid retaining a fresh builder's capacity for each small extension.
            if let Some(suffix) = Arc::get_mut(&mut values) {
                suffix.shrink_to_fit();
            }
            values = concat(&[prefix.values.as_ref(), values.as_ref()])?;
        }
        reservation.backed(estimate);
        reservation.try_resize(values.get_array_memory_size())?;
        let snapshot = Arc::new(Snapshot {
            values,
            _reservation: reservation,
        });
        self.snapshot = Some(Arc::clone(&snapshot));
        Ok(snapshot)
    }
}

impl Dictionary {
    pub(super) fn new(field: &FieldRef) -> Result<Self> {
        let schema = Arc::new(Schema::new(vec![Arc::clone(field)]));
        let mut groups = new_group_values(schema, &GroupClustering::None)?;
        if !groups.supports_values_preserving() {
            return internal_err!("cannot recover dictionary values for {field}");
        }
        // Planning has no execution pool yet. Don't retain the string maps'
        // initial table and buffer allocations until the first batch arrives.
        groups.clear_shrink(0);
        let state = State {
            groups,
            snapshot: None,
            reservation: None,
        };
        Ok(Self(Arc::new(Mutex::new(Some(state)))))
    }

    /// Different substrings can overlap in one buffer. Count their logical
    /// lengths, discounting repeated views of the same dictionary page value
    /// when the sum exceeds the size of the buffers.
    fn value_bytes(array: &ArrayRef) -> Result<usize> {
        if *array.data_type() != DataType::Utf8View {
            return Ok(array.to_data().get_slice_memory_size()?);
        }
        let view = array.as_string_view();
        let bytes = view.total_buffer_bytes_used();
        if bytes > view.data_buffers().iter().map(|b| b.len()).sum()
            && let Some(distinct) = distinct_views(view)?
        {
            return Ok(distinct.values.as_string_view().total_buffer_bytes_used());
        }
        Ok(bytes)
    }

    fn encode(&self, array: &ArrayRef, context: &TaskContext) -> Result<ArrayRef> {
        let ids = {
            let mut slot = self
                .0
                .lock()
                .map_err(|_| internal_datafusion_err!("poisoned dictionary"))?;
            // On failure drop the map and its reservation together, even if the
            // plan lives on. No other partition can restart the numbering.
            let mut state = slot.take().ok_or_else(failed_build)?;
            let groups = &mut state.groups;
            let reservation = state.reservation.get_or_insert_with(|| {
                MemoryConsumer::new("DictionaryEncode").register(context.memory_pool())
            });
            // The string maps report their current size from size_to_intern.
            // Reserve per-row space before any scratch work on repeated views,
            // then reserve the text itself before copying it.
            reservation.try_resize(groups.size_to_intern(array.len()))?;
            let entries = array.len().saturating_mul(BYTES_PER_LABEL);
            reservation.try_grow_ahead(entries)?;
            let bytes = Self::value_bytes(array)?;
            // An underestimate must lead to a memory retry, never a truncated
            // key or an overflow in the 32-bit offsets of a Utf8 value buffer.
            if groups.len().saturating_add(array.len()) > u32::MAX as usize
                || (*array.data_type() == DataType::Utf8
                    && groups.size().saturating_add(bytes) > i32::MAX as usize)
            {
                return Err(DataFusionError::ResourcesExhausted(
                    "dictionary too large".into(),
                ));
            }
            if bytes != 0 {
                reservation.try_grow_ahead(bytes)?;
            }
            let mut ids = Vec::with_capacity(array.len());
            groups.intern(std::slice::from_ref(array), &mut ids)?;
            // Reconcile capacity changes, including a possible rehash.
            reservation.backed(entries.saturating_add(bytes));
            reservation.try_resize(groups.size())?;
            *slot = Some(state);
            ids
        };
        // NULL is a real null bit (including after an outer join or a grouping set).
        let keys = ids.into_iter().map(|id| id as u32).collect::<Vec<_>>();
        Ok(Arc::new(UInt32Array::new(
            keys.into(),
            array.nulls().cloned(),
        )))
    }

    fn decode(&self, array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
        if array.null_count() == array.len() {
            return Ok(new_null_array(data_type, array.len()));
        }
        // Do the gather outside the lock so all partitions can decode concurrently.
        let snapshot = {
            let mut state = self
                .0
                .lock()
                .map_err(|_| internal_datafusion_err!("poisoned dictionary"))?;
            let state = state.as_mut().ok_or_else(failed_build)?;
            // An earlier build partition may still be decoding its own labels
            // while another appends more. Only a new ID requires a new copy.
            if let Some(snapshot) = &state.snapshot
                && (snapshot.values.len() == state.groups.len()
                    || max(array.as_primitive::<UInt32Type>())
                        .is_none_or(|id| (id as usize) < snapshot.values.len()))
            {
                Arc::clone(snapshot)
            } else {
                state.refresh()?
            }
        };
        Ok(take(
            snapshot.values.as_ref(),
            array.as_ref(),
            Some(TakeOptions { check_bounds: true }),
        )?)
    }
}

pub(super) type Columns = Vec<(usize, Dictionary)>;

#[derive(Clone, Copy)]
enum Direction {
    Encode,
    Decode,
}

pub(super) struct DictionaryExec {
    input: Plan,
    columns: Columns,
    direction: Direction,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DictionaryExec {
    pub(super) fn decoder(plan: &Plan) -> Option<(&Plan, &Columns)> {
        let node = plan.downcast_ref::<Self>()?;
        matches!(node.direction, Direction::Decode).then_some((&node.input, &node.columns))
    }

    fn encoded_schema(schema: &SchemaRef, columns: &Columns) -> SchemaRef {
        let mut fields = schema.fields().to_vec();
        for (index, _) in columns {
            fields[*index] = Arc::new(
                schema
                    .field(*index)
                    .clone()
                    .with_data_type(DataType::UInt32),
            );
        }
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    pub(super) fn encode(input: Plan, columns: Columns) -> Plan {
        let schema = Self::encoded_schema(&input.schema(), &columns);
        Self::wrap(input, columns, Direction::Encode, schema)
    }

    pub(super) fn decode(input: Plan, columns: Columns, schema: SchemaRef) -> Result<Plan> {
        // A change to a projection, a grouping key or an aggregate state must not
        // silently reinterpret another column as an ID.
        if Self::encoded_schema(&schema, &columns) != input.schema() {
            return internal_err!("unexpected columns at dictionary decode");
        }
        Ok(Self::wrap(input, columns, Direction::Decode, schema))
    }

    fn wrap(input: Plan, columns: Columns, direction: Direction, schema: SchemaRef) -> Plan {
        let mut changed = vec![false; schema.fields().len()];
        for (index, _) in &columns {
            changed[*index] = true;
        }
        let (eq, partitioning) = unchanged_properties(&input, &changed, &schema);
        let properties = PlanProperties::new(
            eq,
            partitioning,
            input.properties().emission_type,
            input.properties().boundedness,
        );
        Arc::new(Self {
            input,
            columns,
            direction,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl fmt::Debug for DictionaryExec {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for DictionaryExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        let schema = self.schema();
        let names = self
            .columns
            .iter()
            .map(|(i, _)| schema.field(*i).name().as_str())
            .collect::<Vec<_>>();
        write!(f, "{}: [{}]", self.name(), names.join(", "))
    }
}

impl ExecutionPlan for DictionaryExec {
    fn name(&self) -> &'static str {
        match self.direction {
            Direction::Encode => "DictionaryEncodeExec",
            Direction::Decode => "DictionaryDecodeExec",
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Plan> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        let [input] = children.as_slice() else {
            return internal_err!("{} needs one input", self.name());
        };
        if input.schema() != self.input.schema() {
            return internal_err!("{} input changed type", self.name());
        }
        Ok(Self::wrap(
            Arc::clone(input),
            self.columns.clone(),
            self.direction,
            self.schema(),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let columns = self.columns.clone();
        let direction = self.direction;
        let schema = self.schema();
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let stream = input.map(move |batch| {
            let batch = batch?;
            let _timer = metrics.elapsed_compute().timer();
            let mut arrays = batch.columns().to_vec();
            for (i, dictionary) in &columns {
                arrays[*i] = match direction {
                    Direction::Encode => dictionary.encode(batch.column(*i), &context)?,
                    Direction::Decode => {
                        dictionary.decode(batch.column(*i), schema.field(*i).data_type())?
                    }
                };
            }
            Ok(RecordBatch::try_new(Arc::clone(&schema), arrays)?.record_output(&metrics))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{StringArray, StringViewArray, StringViewBuilder};
    use datafusion::arrow::buffer::Buffer;
    use datafusion::arrow::datatypes::Field;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    use super::*;

    fn context(bytes: usize) -> Result<TaskContext> {
        Ok(TaskContext::default().with_runtime(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(bytes)))
                .build_arc()?,
        ))
    }

    fn dictionary(t: DataType) -> Result<Dictionary> {
        Dictionary::new(&Arc::new(Field::new("label", t, true)))
    }

    #[test]
    fn extending_after_a_decode_keeps_existing_ids_and_releases_memory() -> Result<()> {
        let ctx = context(4 << 20)?;
        let d = dictionary(DataType::Utf8View)?;
        let values: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("a long string with a prefix"),
            None,
            Some(""),
        ]));
        let first = d.encode(&values, &ctx)?;
        let before = ctx.memory_pool().reserved();
        assert!(before > 0);
        assert_eq!(
            d.decode(&first, values.data_type())?.as_ref(),
            values.as_ref()
        );
        assert!(ctx.memory_pool().reserved() > before);
        let more: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("a long string with a suffix"),
            Some(""),
            None,
        ]));
        let second = d.encode(&more, &ctx)?;
        // A partition still using the first IDs needs no new snapshot.
        let held = ctx.memory_pool().reserved();
        assert_eq!(
            d.decode(&first, values.data_type())?.as_ref(),
            values.as_ref()
        );
        assert_eq!(ctx.memory_pool().reserved(), held);
        assert_eq!(first.slice(2, 1).as_ref(), second.slice(1, 1).as_ref());
        assert_eq!(d.decode(&second, more.data_type())?.as_ref(), more.as_ref());
        assert_eq!(
            d.decode(&first, values.data_type())?.as_ref(),
            values.as_ref()
        );
        drop(d);
        assert_eq!(ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[test]
    fn extending_a_view_dictionary_shares_text_with_outstanding_batches() -> Result<()> {
        let ctx = context(4 << 20)?;
        let d = dictionary(DataType::Utf8View)?;
        let initial: ArrayRef = Arc::new(StringViewArray::from(vec!["first long label"]));
        let first = d.encode(&initial, &ctx)?;
        let held = d.decode(&first, initial.data_type())?;
        let buffer = &held.as_string_view().data_buffers()[0];
        for i in 0..8 {
            let more: ArrayRef = Arc::new(StringViewArray::from(vec![
                Some(format!("a new long label {i}")),
                None,
                Some("first long label".to_owned()),
            ]));
            let ids = d.encode(&more, &ctx)?;
            let next = d.decode(&ids, more.data_type())?;
            assert_eq!(next.as_ref(), more.as_ref());
            assert!(next.as_string_view().data_buffers()[0].ptr_eq(buffer));
        }
        assert_eq!(held.as_ref(), initial.as_ref());
        Ok(())
    }

    #[test]
    fn empty_build_accepts_only_null_keys_and_pool_denial_is_recoverable() -> Result<()> {
        let d = dictionary(DataType::Utf8)?;
        let nulls = new_null_array(&DataType::UInt32, 17);
        let result = d.decode(&nulls, &DataType::Utf8)?;
        assert_eq!(result.null_count(), 17);
        assert_eq!(result.data_type(), &DataType::Utf8);
        let bad: ArrayRef = Arc::new(UInt32Array::from(vec![100]));
        assert!(d.decode(&bad, &DataType::Utf8).is_err());
        let data: ArrayRef = Arc::new(StringArray::from(vec!["one"]));
        let tiny = context(1)?;
        assert!(matches!(
            d.encode(&data, &tiny),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        drop(d);
        assert_eq!(tiny.memory_pool().reserved(), 0);
        let d = dictionary(DataType::Utf8)?;
        d.encode(&data, &context(4 << 20)?)?;
        assert!(d.decode(&bad, &DataType::Utf8).is_err());
        Ok(())
    }

    #[test]
    fn refused_growth_releases_the_failed_dictionary_and_never_recycles_ids() -> Result<()> {
        let ctx = context(256 << 10)?;
        // A whole MiB fails up front. A little over 128 KiB fits the estimate
        // but the map rounds its buffer up to 256 KiB before reconciliation.
        for len in [1 << 20, (128 << 10) + 1] {
            let d = dictionary(DataType::Utf8)?;
            let small: ArrayRef = Arc::new(StringArray::from(vec!["first"]));
            let keys = d.encode(&small, &ctx)?;
            d.decode(&keys, small.data_type())?;

            let large: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(len)]));
            assert!(matches!(
                d.encode(&large, &ctx),
                Err(DataFusionError::ResourcesExhausted(_))
            ));
            // The plan and other partitions can outlive the failing stream.
            assert_eq!(ctx.memory_pool().reserved(), 0);
            assert!(matches!(
                d.encode(&small, &ctx),
                Err(DataFusionError::ResourcesExhausted(_))
            ));
            assert!(matches!(
                d.decode(&keys, small.data_type()),
                Err(DataFusionError::ResourcesExhausted(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn a_small_slice_does_not_charge_the_whole_input_buffer() -> Result<()> {
        let ctx = context(256 << 10)?;
        let large = "x".repeat(1 << 20);
        for array in [
            Arc::new(StringArray::from(vec![large.as_str(), "tail"])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![large.as_str(), "tail"])),
        ] {
            let small = array.slice(1, 1);
            assert!(small.get_buffer_memory_size() > 256 << 10);
            let d = dictionary(small.data_type().clone())?;
            let keys = d.encode(&small, &ctx)?;
            let values = d.decode(&keys, small.data_type())?;
            assert_eq!(values.as_ref(), small.as_ref());
        }
        Ok(())
    }

    #[test]
    fn overlapping_substrings_are_charged_before_interning() -> Result<()> {
        // A different prefix of one dictionary entry per row. The backing
        // buffer is small, but interning copies each distinct prefix.
        let mut builder = StringViewBuilder::new();
        let bytes = 32 * 1024;
        let block = builder.append_block(Buffer::from(vec![b'x'; bytes as usize]));
        let lengths = bytes - 511..=bytes;
        for len in lengths.clone() {
            builder.try_append_view(block, 0, len)?;
        }
        let input: ArrayRef = Arc::new(builder.finish());
        assert_eq!(
            Dictionary::value_bytes(&input)?,
            lengths.sum::<u32>() as usize
        );
        let ctx = context(256 << 10)?;
        let d = dictionary(DataType::Utf8View)?;
        assert!(matches!(
            d.encode(&input, &ctx),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        assert_eq!(ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[test]
    fn repeated_views_fit_and_a_refused_snapshot_can_be_retried() -> Result<()> {
        let limit = 256 << 10;
        let ctx = context(limit)?;
        let d = dictionary(DataType::Utf8View)?;
        let page = StringViewArray::from(vec!["a".repeat(2048)]);
        let input = take(&page, &UInt32Array::from(vec![0; 1024]), None)?;
        let keys = d.encode(&input, &ctx)?;
        let held = ctx.memory_pool().reserved();
        let other = MemoryConsumer::new("other").register(ctx.memory_pool());
        other.try_grow(limit - held)?;
        assert!(matches!(
            d.decode(&keys, input.data_type()),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        drop(other);
        assert_eq!(ctx.memory_pool().reserved(), held);
        assert_eq!(d.decode(&keys, input.data_type())?.as_ref(), input.as_ref());
        Ok(())
    }

    #[test]
    fn ids_are_not_limited_to_a_page_or_sixteen_bits() -> Result<()> {
        let ctx = context(64 << 20)?;
        let d = dictionary(DataType::Utf8)?;
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..70000).map(|i| format!("account/{i:06}")),
        ));
        let ids = d.encode(&values, &ctx)?;
        assert_eq!(d.decode(&ids, &DataType::Utf8)?.as_ref(), values.as_ref());
        Ok(())
    }
}
