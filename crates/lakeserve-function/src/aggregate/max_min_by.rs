mod grouped_top_k;
mod groups;
mod owned;

use std::cmp::Ordering;
use std::fmt::Debug;
use std::ops::Deref;

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-functions-extra/blob/5fa184df2589f09e90035c5e6a0d2c88c57c298a/src/max_min_by.rs>
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::cast::as_list_array;
use datafusion::common::{ScalarValue, exec_err};
use datafusion::error::DataFusionError;
use datafusion::functions_aggregate::first_last::last_value_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, Sort};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility, function};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion::prelude::Expr;

use self::owned::owned_scalar;

fn canonical_ordering(array: &ArrayRef) -> Result<ArrayRef, DataFusionError> {
    if matches!(array.data_type(), DataType::Struct(_)) {
        crate::scalar::normalize_float_keys::normalize(array)
    } else {
        Ok(array.clone())
    }
}

// The row converter round-trips these payload and ordering types, including
// nested nonempty structs, without needing a shared dictionary on the receiver.
fn compact_row_type(ty: &DataType) -> bool {
    match ty {
        DataType::Struct(fields) => {
            !fields.is_empty() && fields.iter().all(|f| compact_row_type(f.data_type()))
        }
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => false,
        _ => !ty.is_nested(),
    }
}

fn grouped_struct(args: &AccumulatorArgs) -> bool {
    matches!(args.expr_fields, [value, key, ..] if matches!(key.data_type(), DataType::Struct(_))
        && compact_row_type(value.data_type()) && compact_row_type(key.data_type()))
}

fn grouped_accumulator(
    args: AccumulatorArgs,
    is_max: bool,
) -> Result<Box<dyn datafusion_expr::GroupsAccumulator>, DataFusionError> {
    let value = args.expr_fields[0].data_type();
    let key = args.expr_fields[1].data_type();
    if let Some(k) = k_argument(args.exprs)? {
        return Ok(Box::new(grouped_top_k::GroupedTopK::new(
            value, key, k, is_max,
        )?));
    }
    Ok(Box::new(groups::GroupedExtrema::new(value, key, is_max)?))
}

#[derive(Debug)]
struct MaxMinByAccumulator {
    value: ScalarValue,
    ordering: ScalarValue,
    is_max: bool,
}

impl MaxMinByAccumulator {
    fn new(
        value_type: &DataType,
        ordering_type: &DataType,
        is_max: bool,
    ) -> Result<Self, DataFusionError> {
        Ok(Self {
            value: ScalarValue::try_from(value_type)?,
            ordering: ScalarValue::try_from(ordering_type)?,
            is_max,
        })
    }
}

impl Accumulator for MaxMinByAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), DataFusionError> {
        let value_array = &values[0];
        let ordering_array = canonical_ordering(&values[1])?;

        let nulls = ordering_array.logical_nulls();
        let mut indices =
            (0..ordering_array.len()).filter(|&i| nulls.as_ref().is_none_or(|n| n.is_valid(i)));
        let Some(first) = indices.next() else {
            return Ok(());
        };
        let cmp = arrow::array::make_comparator(
            ordering_array.as_ref(),
            ordering_array.as_ref(),
            Default::default(),
        )?;
        let better = |o: Ordering| if self.is_max { o.is_gt() } else { o.is_lt() };
        let best = indices.fold(first, |best, i| if better(cmp(i, best)) { i } else { best });
        let update = if self.ordering.is_null() {
            true
        } else {
            let current = self.ordering.to_array()?;
            let cmp = arrow::array::make_comparator(
                ordering_array.as_ref(),
                current.as_ref(),
                Default::default(),
            )?;
            better(cmp(best, 0))
        };
        if update {
            self.value = ScalarValue::try_from_array(value_array, best)?.compacted();
            self.ordering = ScalarValue::try_from_array(&ordering_array, best)?.compacted();
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue, DataFusionError> {
        Ok(self.value.clone())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>, DataFusionError> {
        Ok(vec![self.value.clone(), self.ordering.clone()])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), DataFusionError> {
        self.update_batch(states)
    }

    fn size(&self) -> usize {
        self.value.size() + self.ordering.size() + std::mem::size_of::<bool>()
    }
}

/// Spark's `max_by(x, y, k)` and `min_by(x, y, k)`: the `x` values of the `k` rows with the
/// largest (smallest) `y`, in that order. Rows with a NULL `y` are skipped and ties keep the
/// rows seen first.
#[derive(Debug)]
struct MaxMinByKAccumulator {
    k: usize,
    is_max: bool,
    value_type: DataType,
    ordering_type: DataType,
    /// `(ordering, value)` pairs in arrival order, pruned to the best `k` past `2k` pairs.
    entries: Vec<(ScalarValue, ScalarValue)>,
}

impl MaxMinByKAccumulator {
    fn push_row(
        &mut self,
        orderings: &ArrayRef,
        values: &ArrayRef,
        row: usize,
    ) -> Result<(), DataFusionError> {
        self.entries
            .push((owned_scalar(orderings, row)?, owned_scalar(values, row)?));
        if self.entries.len() >= 2 * self.k {
            self.prune()?;
        }
        Ok(())
    }

    /// Keeps the best `k` pairs, best first. The sort is stable, so earlier pairs win ties.
    fn prune(&mut self) -> Result<(), DataFusionError> {
        if matches!(self.ordering_type, DataType::Struct(_)) && self.entries.len() > 1 {
            // Compare all candidates with one typed Arrow comparator. Stable
            // sorting preserves arrival order for equal keys.
            let keys = ScalarValue::iter_to_array(self.entries.iter().map(|(k, _)| k.clone()))?;
            let cmp =
                arrow::array::make_comparator(keys.as_ref(), keys.as_ref(), Default::default())?;
            let mut indexed: Vec<_> = self.entries.drain(..).enumerate().collect();
            indexed.sort_by(|(a, _), (b, _)| {
                if self.is_max {
                    cmp(*b, *a)
                } else {
                    cmp(*a, *b)
                }
            });
            self.entries
                .extend(indexed.into_iter().take(self.k).map(|(_, entry)| entry));
            return Ok(());
        }
        let is_max = self.is_max;
        self.entries.sort_by(|(a, _), (b, _)| {
            let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
            if is_max { order.reverse() } else { order }
        });
        self.entries.truncate(self.k);
        Ok(())
    }

    fn list(values: Vec<ScalarValue>, data_type: &DataType) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list_nullable(&values, data_type))
    }
}

impl Accumulator for MaxMinByKAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), DataFusionError> {
        let value_array = &values[0];
        let ordering_array = canonical_ordering(&values[1])?;
        // Logical nulls, so that an ordering of the NULL type counts as NULL too.
        let nulls = ordering_array.logical_nulls();
        for i in 0..ordering_array.len() {
            if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                continue;
            }
            self.push_row(&ordering_array, value_array, i)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue, DataFusionError> {
        if self.entries.is_empty() {
            return ScalarValue::try_from(DataType::new_list(self.value_type.clone(), true));
        }
        self.prune()?;
        let values = self.entries.iter().map(|(_, v)| v.clone()).collect();
        Ok(Self::list(values, &self.value_type))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>, DataFusionError> {
        self.prune()?;
        let (orderings, values): (Vec<_>, Vec<_>) = self.entries.iter().cloned().unzip();
        Ok(vec![
            Self::list(values, &self.value_type),
            Self::list(orderings, &self.ordering_type),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), DataFusionError> {
        let values = as_list_array(&states[0])?;
        let orderings = as_list_array(&states[1])?;
        for row in 0..values.len() {
            if values.is_null(row) || orderings.is_null(row) {
                continue;
            }
            let (row_values, row_orderings) = (values.value(row), orderings.value(row));
            for i in 0..row_values.len() {
                self.push_row(&row_orderings, &row_values, i)?;
            }
        }
        Ok(())
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.entries.capacity() * size_of::<(ScalarValue, ScalarValue)>()
            + self
                .entries
                .iter()
                .map(|(o, v)| o.size() + v.size() - 2 * size_of::<ScalarValue>())
                .sum::<usize>()
    }
}

/// The `k` argument of `max_by` and `min_by`, a literal the planner has validated.
fn k_argument(
    exprs: &[std::sync::Arc<dyn PhysicalExpr>],
) -> Result<Option<usize>, DataFusionError> {
    let Some(expr) = exprs.get(2) else {
        return Ok(None);
    };
    let k = match expr.downcast_ref::<Literal>().map(|l| l.value()) {
        Some(ScalarValue::Int32(Some(k))) => usize::try_from(*k).ok(),
        Some(ScalarValue::Int64(Some(k))) => usize::try_from(*k).ok(),
        _ => None,
    };
    match k {
        Some(k) if k > 0 => Ok(Some(k)),
        _ => exec_err!("the `k` of `max_by` and `min_by` must be a positive integer literal"),
    }
}

fn max_min_by_accumulator(
    acc_args: AccumulatorArgs,
    is_max: bool,
) -> Result<Box<dyn Accumulator>, DataFusionError> {
    let value_type = acc_args.exprs[0].data_type(acc_args.schema)?;
    let ordering_type = acc_args.exprs[1].data_type(acc_args.schema)?;
    match k_argument(acc_args.exprs)? {
        Some(k) => Ok(Box::new(MaxMinByKAccumulator {
            k,
            is_max,
            value_type,
            ordering_type,
            entries: vec![],
        })),
        None => Ok(Box::new(MaxMinByAccumulator::new(
            acc_args.return_field.data_type(),
            &ordering_type,
            is_max,
        )?)),
    }
}

fn max_min_by_return_type(arg_types: &[DataType]) -> DataType {
    match arg_types {
        [value, _, _] => DataType::new_list(value.clone(), true),
        _ => arg_types[0].clone(),
    }
}

fn max_min_by_state_fields(args: StateFieldsArgs) -> Result<Vec<FieldRef>, DataFusionError> {
    let (mut value_type, mut ordering_type) = (
        args.return_field.data_type().clone(),
        args.input_fields[1].data_type().clone(),
    );
    if args.input_fields.len() == 3 {
        value_type = DataType::new_list(args.input_fields[0].data_type().clone(), true);
        ordering_type = DataType::new_list(ordering_type, true);
    }
    Ok(vec![
        Field::new(format_state_name(args.name, "value"), value_type, true).into(),
        Field::new(
            format_state_name(args.name, "ordering"),
            ordering_type,
            true,
        )
        .into(),
    ])
}

#[derive(PartialEq, Eq, Hash)]
pub struct MaxByFunction {
    signature: Signature,
}

impl Debug for MaxByFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("MaxBy")
            .field("name", &self.name())
            .field("signature", &self.signature)
            .field("accumulator", &"<FUNC>")
            .finish()
    }
}
impl Default for MaxByFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl MaxByFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn get_min_max_by_result_type(input_types: &[DataType]) -> Result<Vec<DataType>, DataFusionError> {
    let mut types = input_types.to_vec();
    if let Some(DataType::Dictionary(_, dict_value_type)) = types.first() {
        // TODO add checker, if the value type is complex data type
        types[0] = dict_value_type.deref().clone();
    }
    Ok(types)
}

fn keep_extrema(
    aggr_func: &AggregateFunction,
    ctx: &SimplifyContext,
) -> Result<bool, DataFusionError> {
    let params = &aggr_func.params;
    Ok(params.args.len() == 3
        || (params.args.len() == 2
            && params.order_by.is_empty()
            && !params.distinct
            && params.null_treatment.is_none()
            // `last_value` cannot order values of the NULL type.
            && matches!(
                ctx.get_data_type(&params.args[1])?,
                DataType::Struct(_) | DataType::Null
            )))
}

impl AggregateUDFImpl for MaxByFunction {
    fn name(&self) -> &str {
        "max_by"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(max_min_by_return_type(arg_types))
    }

    fn accumulator(
        &self,
        acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>, DataFusionError> {
        max_min_by_accumulator(acc_args, true)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        grouped_struct(&args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn datafusion_expr::GroupsAccumulator>, DataFusionError> {
        grouped_accumulator(args, true)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>, DataFusionError> {
        max_min_by_state_fields(args)
    }

    fn simplify(&self) -> Option<function::AggregateFunctionSimplification> {
        let simplify = |mut aggr_func: AggregateFunction, ctx: &SimplifyContext| {
            if keep_extrema(&aggr_func, ctx)? {
                return Ok(Expr::AggregateFunction(aggr_func));
            }
            let mut order_by = aggr_func.params.order_by;
            let (second_arg, first_arg) = (
                aggr_func.params.args.remove(1),
                aggr_func.params.args.remove(0),
            );

            let null_filter = second_arg.clone().is_not_null();
            let filter = match aggr_func.params.filter {
                Some(existing) => Some(Box::new((*existing).and(null_filter))),
                None => Some(Box::new(null_filter)),
            };

            order_by.push(Sort::new(second_arg, true, true)); // ASC,  NULLS FIRST

            Ok(Expr::AggregateFunction(AggregateFunction::new_udf(
                last_value_udaf(),
                vec![first_arg],
                aggr_func.params.distinct,
                filter,
                order_by,
                aggr_func.params.null_treatment,
            )))
        };
        Some(Box::new(simplify))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>, DataFusionError> {
        get_min_max_by_result_type(arg_types)
    }
}

#[derive(PartialEq, Eq, Hash)]
pub struct MinByFunction {
    signature: Signature,
}

impl Debug for MinByFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("MinBy")
            .field("name", &self.name())
            .field("signature", &self.signature)
            .field("accumulator", &"<FUNC>")
            .finish()
    }
}

impl Default for MinByFunction {
    fn default() -> Self {
        Self::new()
    }
}

impl MinByFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for MinByFunction {
    fn name(&self) -> &str {
        "min_by"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(max_min_by_return_type(arg_types))
    }

    fn accumulator(
        &self,
        acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>, DataFusionError> {
        max_min_by_accumulator(acc_args, false)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        grouped_struct(&args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn datafusion_expr::GroupsAccumulator>, DataFusionError> {
        grouped_accumulator(args, false)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>, DataFusionError> {
        max_min_by_state_fields(args)
    }

    fn simplify(&self) -> Option<function::AggregateFunctionSimplification> {
        let simplify = |mut aggr_func: AggregateFunction, ctx: &SimplifyContext| {
            if keep_extrema(&aggr_func, ctx)? {
                return Ok(Expr::AggregateFunction(aggr_func));
            }
            let mut order_by = aggr_func.params.order_by;
            let (second_arg, first_arg) = (
                aggr_func.params.args.remove(1),
                aggr_func.params.args.remove(0),
            );

            let null_filter = second_arg.clone().is_not_null();
            let filter = match aggr_func.params.filter {
                Some(existing) => Some(Box::new((*existing).and(null_filter))),
                None => Some(Box::new(null_filter)),
            };

            order_by.push(Sort::new(second_arg, false, false)); // DESC, NULLS LAST

            Ok(Expr::AggregateFunction(AggregateFunction::new_udf(
                last_value_udaf(),
                vec![first_arg],
                aggr_func.params.distinct,
                filter,
                order_by,
                aggr_func.params.null_treatment,
            )))
        };
        Some(Box::new(simplify))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>, DataFusionError> {
        get_min_max_by_result_type(arg_types)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, StringArray};

    use super::*;

    fn accumulator(k: usize, is_max: bool) -> MaxMinByKAccumulator {
        MaxMinByKAccumulator {
            k,
            is_max,
            value_type: DataType::Utf8,
            ordering_type: DataType::Int32,
            entries: vec![],
        }
    }

    fn batch(values: Vec<Option<&str>>, orderings: Vec<Option<i32>>) -> Vec<ArrayRef> {
        vec![
            Arc::new(StringArray::from(values)),
            Arc::new(Int32Array::from(orderings)),
        ]
    }

    fn strings(values: &[Option<&str>]) -> ScalarValue {
        let values = values
            .iter()
            .map(|v| ScalarValue::Utf8(v.map(str::to_string)))
            .collect::<Vec<_>>();
        MaxMinByKAccumulator::list(values, &DataType::Utf8)
    }

    #[test]
    fn test_max_min_by_k() -> Result<(), DataFusionError> {
        let input = batch(
            vec![Some("a"), Some("b"), None, Some("d")],
            vec![Some(10), None, Some(20), Some(10)],
        );
        let mut max = accumulator(2, true);
        max.update_batch(&input)?;
        assert_eq!(max.evaluate()?, strings(&[None, Some("a")]));
        let mut min = accumulator(3, false);
        min.update_batch(&input)?;
        assert_eq!(min.evaluate()?, strings(&[Some("a"), Some("d"), None]));
        let mut empty = accumulator(2, true);
        assert!(empty.evaluate()?.is_null());
        Ok(())
    }

    #[test]
    fn struct_extrema_agree_for_scalar_and_top_k_partial_states() -> Result<(), DataFusionError> {
        use arrow::array::StructArray;
        let keys: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("n", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![Some(0), None])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("tie", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1, 9])) as ArrayRef,
            ),
        ]));
        let payload: ArrayRef = Arc::new(StringArray::from(vec!["non-null", "null"]));
        for is_max in [false, true] {
            let mut scalar =
                MaxMinByAccumulator::new(payload.data_type(), keys.data_type(), is_max)?;
            let mut top = accumulator(2, is_max);
            top.ordering_type = keys.data_type().clone();
            for i in [0, 1] {
                let input = [payload.slice(i, 1), keys.slice(i, 1)];
                scalar.merge_batch(&input)?;
                top.update_batch(&input)?;
            }
            let ranked = if is_max {
                ["non-null", "null"]
            } else {
                ["null", "non-null"]
            };
            assert_eq!(scalar.evaluate()?, ScalarValue::from(ranked[0]));
            assert_eq!(top.evaluate()?, strings(&ranked.map(Some)));
        }
        Ok(())
    }

    #[test]
    fn test_max_by_k_merge() -> Result<(), DataFusionError> {
        let mut left = accumulator(2, true);
        left.update_batch(&batch(vec![Some("a"), Some("b")], vec![Some(1), Some(5)]))?;
        let mut right = accumulator(2, true);
        right.update_batch(&batch(vec![Some("c"), Some("d")], vec![Some(3), Some(9)]))?;
        let mut merged = accumulator(2, true);
        for state in [left.state()?, right.state()?] {
            let arrays = state
                .iter()
                .map(|s| s.to_array())
                .collect::<Result<Vec<_>, _>>()?;
            merged.merge_batch(&arrays)?;
        }
        assert_eq!(merged.evaluate()?, strings(&[Some("d"), Some("b")]));
        Ok(())
    }
}
