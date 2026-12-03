//! Spark's tuple sketch aggregates (Spark 4.2): `tuple_sketch_agg_*` builds a sketch of keys and
//! their summaries, `tuple_union_agg_*` and `tuple_intersection_agg_*` combine sketches. The
//! planner passes every argument, `lgNomEntries` and `mode` as constants.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/tupleSketchAgg.scala>

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};

use super::utils::get_scalar_value;
use crate::tuple_sketch::{
    Intersection, Mode, SummaryKind, TupleSketch, Union, Value, for_each_key_hash,
};

/// What a tuple sketch aggregate does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TupleAggregate {
    /// `tuple_sketch_agg_*(key, summary, lgNomEntries, mode)`
    Sketch,
    /// `tuple_union_agg_*(sketch, lgNomEntries, mode)`
    Union,
    /// `tuple_intersection_agg_*(sketch, mode)`
    Intersection,
}

impl TupleAggregate {
    /// The positions of the `lgNomEntries` and `mode` arguments.
    fn constants(self) -> (Option<usize>, usize) {
        match self {
            Self::Sketch => (Some(2), 3),
            Self::Union => (Some(1), 2),
            Self::Intersection => (None, 1),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchAggregate {
    signature: Signature,
    aggregate: TupleAggregate,
    kind: SummaryKind,
    name: String,
}

impl TupleSketchAggregate {
    pub fn new(aggregate: TupleAggregate, kind: SummaryKind) -> Self {
        let operation = match aggregate {
            TupleAggregate::Sketch => "sketch",
            TupleAggregate::Union => "union",
            TupleAggregate::Intersection => "intersection",
        };
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            aggregate,
            kind,
            name: format!("tuple_{operation}_agg_{}", kind.name()),
        }
    }

    /// The aggregate named `name`.
    pub fn try_from_name(name: &str) -> Option<Self> {
        [
            TupleAggregate::Sketch,
            TupleAggregate::Union,
            TupleAggregate::Intersection,
        ]
        .into_iter()
        .flat_map(|a| [SummaryKind::Double, SummaryKind::Integer].map(|k| Self::new(a, k)))
        .find(|f| f.name == name)
    }

    fn params(&self, args: &AccumulatorArgs) -> Result<Params> {
        let (lg_index, mode_index) = self.aggregate.constants();
        let constant = |i: usize| match args.exprs.get(i) {
            Some(expr) => get_scalar_value(expr),
            None => internal_err!("{} expects a constant argument {i}", self.name),
        };
        let lg_nom_entries = match lg_index {
            Some(i) => match constant(i)? {
                ScalarValue::Int32(Some(v)) if (4..=26).contains(&v) => v as u8,
                other => return internal_err!("{}: invalid lgNomEntries {other}", self.name),
            },
            None => 0,
        };
        let mode = match constant(mode_index)? {
            ScalarValue::Utf8(Some(v)) => Mode::try_from_name(&v),
            _ => None,
        };
        let Some(mode) = mode else {
            return internal_err!("{}: invalid mode", self.name);
        };
        Ok(Params {
            aggregate: self.aggregate,
            lg_nom_entries,
            mode,
            name: self.name.clone(),
        })
    }

    fn groups(&self, args: &AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        let params = self.params(args)?;
        Ok(match self.kind {
            SummaryKind::Double => Box::new(TupleGroups::<f64>::new(params)),
            SummaryKind::Integer => Box::new(TupleGroups::<i32>::new(params)),
        })
    }

    fn single(&self, args: &AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let params = self.params(args)?;
        Ok(match self.kind {
            SummaryKind::Double => Box::new(SingleGroup(TupleGroups::<f64>::new(params))),
            SummaryKind::Integer => Box::new(SingleGroup(TupleGroups::<i32>::new(params))),
        })
    }
}

impl AggregateUDFImpl for TupleSketchAggregate {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.single(&args)
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        self.groups(&args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "sketch"),
                DataType::Binary,
                true,
            )
            .into(),
        ])
    }
}

#[derive(Debug, Clone)]
struct Params {
    aggregate: TupleAggregate,
    lg_nom_entries: u8,
    mode: Mode,
    name: String,
}

/// A group's union (of rows or sketches) or intersection.
#[derive(Debug, Clone)]
enum GroupState<V> {
    Union(Union<V>),
    Intersection(Intersection<V>),
}

impl<V: Value> GroupState<V> {
    fn new(params: &Params) -> Self {
        match params.aggregate {
            TupleAggregate::Sketch | TupleAggregate::Union => {
                Self::Union(Union::new(params.lg_nom_entries, params.mode))
            }
            TupleAggregate::Intersection => Self::Intersection(Intersection::new(params.mode)),
        }
    }

    fn add(&mut self, sketch: &TupleSketch<V>) {
        match self {
            Self::Union(union) => union.union(sketch),
            Self::Intersection(intersection) => intersection.intersect(sketch),
        }
    }

    /// The group's sketch, or `None` for an intersection of nothing.
    fn result(&mut self) -> Option<TupleSketch<V>> {
        match self {
            Self::Union(union) => Some(union.result()),
            Self::Intersection(intersection) => {
                intersection.has_result().then(|| intersection.result())
            }
        }
    }

    fn into_result(self) -> Option<TupleSketch<V>> {
        match self {
            Self::Union(union) => Some(union.into_result()),
            Self::Intersection(intersection) => {
                intersection.has_result().then(|| intersection.result())
            }
        }
    }

    fn heap_size(&self) -> usize {
        match self {
            Self::Union(union) => union.heap_size(),
            Self::Intersection(intersection) => intersection.heap_size(),
        }
    }
}

#[derive(Debug)]
struct TupleGroups<V> {
    params: Params,
    groups: Vec<GroupState<V>>,
    /// The heap bytes of the groups, kept as they grow: summing them would visit every group.
    heap: usize,
}

fn selected(filter: Option<&BooleanArray>, row: usize) -> bool {
    filter.is_none_or(|f| f.is_valid(row) && f.value(row))
}

fn binary<'a>(array: &'a ArrayRef, name: &str) -> Result<&'a BinaryArray> {
    match array.data_type() {
        DataType::Binary => Ok(array.as_binary::<i32>()),
        other => exec_err!("{name} requires binary sketches, got {other}"),
    }
}

impl<V: Value> TupleGroups<V> {
    fn new(params: Params) -> Self {
        Self {
            params,
            groups: vec![],
            heap: 0,
        }
    }

    /// The groups `emit_to` takes, their bytes no longer counted.
    fn take(&mut self, emit_to: EmitTo) -> Vec<GroupState<V>> {
        let groups = emit_to.take_needed(&mut self.groups);
        let taken: usize = groups.iter().map(GroupState::heap_size).sum();
        self.heap = self.heap.saturating_sub(taken);
        groups
    }

    fn resize(&mut self, total_num_groups: usize) {
        if self.groups.len() < total_num_groups {
            let state = GroupState::new(&self.params);
            self.groups.resize(total_num_groups, state);
        }
    }

    /// Adds the sketches of `sketches` to their groups.
    fn add_sketches(
        &mut self,
        sketches: &ArrayRef,
        group_indices: &[usize],
        filter: Option<&BooleanArray>,
    ) -> Result<()> {
        let sketches = binary(sketches, &self.params.name)?;
        let mut sketch = TupleSketch::empty();
        for (row, group) in group_indices.iter().enumerate() {
            if sketches.is_valid(row) && selected(filter, row) {
                sketch.read_from(sketches.value(row), &self.params.name)?;
                let group = &mut self.groups[*group];
                let before = group.heap_size();
                group.add(&sketch);
                self.heap += group.heap_size().saturating_sub(before);
            }
        }
        Ok(())
    }

    fn sketches(&self, groups: Vec<GroupState<V>>, empty_as_null: bool) -> ArrayRef {
        let mut out = BinaryBuilder::with_capacity(groups.len(), groups.len() * 32);
        let mut bytes = vec![];
        for group in groups {
            let sketch = match group.into_result() {
                Some(sketch) => sketch,
                None if empty_as_null => {
                    out.append_null();
                    continue;
                }
                None => TupleSketch::empty(),
            };
            bytes.clear();
            sketch.write(&mut bytes);
            out.append_value(&bytes);
        }
        Arc::new(out.finish())
    }
}

impl<V: Value> GroupsAccumulator for TupleGroups<V> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize(total_num_groups);
        if self.params.aggregate != TupleAggregate::Sketch {
            return self.add_sketches(&values[0], group_indices, opt_filter);
        }
        let summaries = V::column(&values[1], &self.params.name)?;
        let (groups, heap) = (&mut self.groups, &mut self.heap);
        for_each_key_hash(&values[0], &self.params.name, |row, hash| {
            if summaries.is_valid(row)
                && selected(opt_filter, row)
                && let GroupState::Union(union) = &mut groups[group_indices[row]]
            {
                let before = union.heap_size();
                union.update(hash, summaries.value(row));
                *heap += union.heap_size().saturating_sub(before);
            }
        })
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.resize(total_num_groups);
        self.add_sketches(&values[0], group_indices, None)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let groups = self.take(emit_to);
        Ok(self.sketches(groups, false))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let groups = self.take(emit_to);
        Ok(vec![self.sketches(groups, true)])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let mut groups = TupleGroups::<V>::new(self.params.clone());
        let rows = values[0].len();
        let indices: Vec<usize> = (0..rows).collect();
        groups.update_batch(values, &indices, opt_filter, rows)?;
        let states = std::mem::take(&mut groups.groups);
        Ok(vec![groups.sketches(states, true)])
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.groups.capacity() * size_of::<GroupState<V>>() + self.heap
    }
}

/// An aggregate without groups: one group of [`TupleGroups`], which evaluating leaves as it was,
/// as a window over growing frames needs.
#[derive(Debug)]
struct SingleGroup<V>(TupleGroups<V>);

impl<V: Value> SingleGroup<V> {
    fn result(&mut self) -> Option<Vec<u8>> {
        self.0.resize(1);
        self.0.groups[0].result().map(|sketch| sketch.serialize())
    }
}

impl<V: Value> Accumulator for SingleGroup<V> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let rows = values.first().map(|v| v.len()).unwrap_or(0);
        self.0.update_batch(values, &vec![0; rows], None, 1)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let rows = states.first().map(|v| v.len()).unwrap_or(0);
        self.0.merge_batch(states, &vec![0; rows], 1)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let sketch = self
            .result()
            .unwrap_or_else(|| TupleSketch::<V>::empty().serialize());
        Ok(ScalarValue::Binary(Some(sketch)))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(self.result())])
    }

    fn size(&self) -> usize {
        size_of::<Self>() + GroupsAccumulator::size(&self.0)
    }
}
