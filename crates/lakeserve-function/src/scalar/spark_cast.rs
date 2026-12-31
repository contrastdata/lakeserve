//! Spark's casts, where they differ from Arrow's: of strings to other types, and of numbers that may
//! not fit or that Arrow rounds otherwise, also in arrays, maps and structs.
//!
//! [`SparkCast::cast`] is the one way to plan such a cast. The conversions themselves are in
//! [`spark_string_cast`], [`spark_string_to_decimal`], [`spark_numeric_cast`], and with the functions
//! that also parse a DATE or a TIMESTAMP with a format.
//!
//! [`spark_string_cast`]: crate::scalar::spark_string_cast
//! [`spark_string_to_decimal`]: crate::scalar::spark_string_to_decimal
//! [`spark_numeric_cast`]: crate::scalar::spark_numeric_cast

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, StructArray,
};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, Field, FieldRef, TimeUnit,
};
use datafusion::physical_expr::expressions::{CastExpr, TryCastExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, cast, lit, try_cast,
};
use lakeserve_common_datafusion::type_name::spark_type_to_string;

use crate::scalar::datetime::spark_date::SparkDate;
use crate::scalar::datetime::spark_timestamp::SparkTimestamp;
use crate::scalar::datetime::utils::string_array_iter;
use crate::scalar::spark_numeric_cast::{self, overflow_error};
use crate::scalar::spark_string_cast::cast_strings;
use crate::scalar::spark_string_to_decimal::convert_strings;

/// What a cast does with a value that does not convert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SparkCastMode {
    /// ANSI mode: fail.
    Fail,
    /// `try_cast`: NULL.
    Null,
    /// Without ANSI mode: NULL for a string, and Java's cast for a number.
    Legacy,
}

impl SparkCastMode {
    /// The mode of `CAST`.
    pub fn new(ansi: bool) -> Self {
        if ansi { Self::Fail } else { Self::Legacy }
    }
}

/// `spark_*cast(value, NULL of the target type, name of the target type)`. The function's name tells
/// the mode, so that the name and the arguments are all it takes to send it to a worker. The type's
/// name is for whoever reads the plan.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCast {
    signature: Signature,
    mode: SparkCastMode,
    /// Whether it reads timestamps. One that is only a time depends on the current date.
    reads_timestamps: bool,
}

impl SparkCast {
    /// Casts `value` from the type `from` to `to`: with Arrow's cast where it is Spark's.
    pub fn cast(value: Expr, from: &DataType, to: &DataType, mode: SparkCastMode) -> Result<Expr> {
        Ok(if from == to {
            value
        } else if Self::applies(from, to) {
            let is_timestamp = |(from, to): &(&DataType, &DataType)| {
                from.is_string() && matches!(to, DataType::Timestamp(..))
            };
            let mut leaves = Leaves::default();
            leaves.add(from, to);
            let cast = Self::new(mode, leaves.types.iter().any(is_timestamp));
            let null = lit(ScalarValue::try_from(to)?);
            cast.udf()
                .call(vec![value, null, lit(spark_type_to_string(to)?)])
        } else if mode == SparkCastMode::Null {
            try_cast(value, to.clone())
        } else {
            cast(value, to.clone())
        })
    }

    /// Whether this function casts `from` to `to`: if Spark's cast differs from Arrow's, for the type
    /// or for one in it.
    pub fn applies(from: &DataType, to: &DataType) -> bool {
        let mut leaves = Leaves::default();
        leaves.add(from, to)
            && (leaves.renamed || leaves.types.iter().any(|(from, to)| differs(from, to)))
            && leaves
                .types
                .iter()
                .all(|(from, to)| differs(from, to) || can_cast_types(from, to))
    }

    pub fn from_name(name: &str) -> Option<Self> {
        use SparkCastMode::*;
        [Fail, Null, Legacy]
            .into_iter()
            .flat_map(|mode| [false, true].map(|timestamps| Self::new(mode, timestamps)))
            .find(|cast| cast.name() == name)
    }

    /// The function, registered as one that gives the same result on every node.
    pub fn udf(self) -> ScalarUDF {
        ScalarUDF::from(self).with_reuse_registration("lakeserve.spark_cast")
    }

    fn new(mode: SparkCastMode, reads_timestamps: bool) -> Self {
        let volatility = if reads_timestamps {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        Self {
            signature: Signature::any(3, volatility),
            mode,
            reads_timestamps,
        }
    }
}

/// The value that `expr` casts, if it is a cast, whether Arrow's or Spark's.
pub fn cast_input(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Cast(cast) => Some(&cast.expr),
        Expr::TryCast(cast) => Some(&cast.expr),
        Expr::ScalarFunction(call) if call.func.inner().is::<SparkCast>() => call.args.first(),
        _ => None,
    }
}

/// [`cast_input`] for a physical expression.
pub fn physical_cast_input(expr: &Arc<dyn PhysicalExpr>) -> Option<&Arc<dyn PhysicalExpr>> {
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return Some(cast.expr());
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>() {
        return Some(cast.expr());
    }
    ScalarFunctionExpr::try_downcast_func::<SparkCast>(expr.as_ref())?
        .args()
        .first()
}

/// Spark's name of a type in an error message.
pub(super) fn sql_name(data_type: &DataType) -> String {
    spark_type_to_string(data_type)
        .unwrap_or_else(|_| data_type.to_string())
        .to_uppercase()
}

/// Whether Spark's cast of a value of type `from`, which is not nested, to `to` differs from Arrow's.
fn differs(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    match (from, to) {
        (Utf8 | LargeUtf8 | Utf8View, to) => matches!(
            to,
            Boolean
                | Int8
                | Int16
                | Int32
                | Int64
                | Float32
                | Float64
                | Decimal128(..)
                | Decimal256(..)
                | Date32
                | Timestamp(TimeUnit::Microsecond, _)
        ),
        (
            Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Decimal128(..) | Decimal256(..),
            to,
        ) => spark_numeric_cast::differs(from, to),
        _ => false,
    }
}

/// The types that are not nested in two types of the same shape, by position.
#[derive(Default)]
struct Leaves<'a> {
    types: Vec<(&'a DataType, &'a DataType)>,
    /// Whether a struct has fields of other names, which Spark's cast ignores.
    renamed: bool,
}

impl<'a> Leaves<'a> {
    /// Adds those of `from` and `to`. Returns whether the types have the same shape.
    fn add(&mut self, from: &'a DataType, to: &'a DataType) -> bool {
        use DataType::*;
        match (from, to) {
            (Struct(from), Struct(to)) => {
                self.renamed |= from
                    .iter()
                    .zip(to)
                    .any(|(from, to)| from.name() != to.name());
                from.len() == to.len()
                    && from
                        .iter()
                        .zip(to)
                        .all(|(from, to)| self.add(from.data_type(), to.data_type()))
            }
            (FixedSizeList(_, from), FixedSizeList(_, to)) if from != to => false,
            (List(from), List(to))
            | (LargeList(from), LargeList(to))
            | (FixedSizeList(from, _), FixedSizeList(to, _)) => {
                self.add(from.data_type(), to.data_type())
            }
            (Map(from, _), Map(to, _)) => {
                // The names of a map's entries are not those of fields.
                let renamed = self.renamed;
                let same = self.add(from.data_type(), to.data_type());
                self.renamed = renamed;
                same
            }
            (from, to) => {
                self.types.push((from, to));
                !from.is_nested() && !to.is_nested()
            }
        }
    }
}

impl ScalarUDFImpl for SparkCast {
    fn name(&self) -> &str {
        match (self.mode, self.reads_timestamps) {
            (SparkCastMode::Legacy, false) => "spark_cast",
            (SparkCastMode::Fail, false) => "spark_ansi_cast",
            (SparkCastMode::Null, false) => "spark_try_cast",
            (SparkCastMode::Legacy, true) => "spark_cast_timestamps",
            (SparkCastMode::Fail, true) => "spark_ansi_cast_timestamps",
            (SparkCastMode::Null, true) => "spark_try_cast_timestamps",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [_, to, _] => Ok(to.clone()),
            _ => exec_err!("{} takes three arguments", self.name()),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [value, to, _] = args.arg_fields else {
            return exec_err!("{} takes three arguments", self.name());
        };
        // NaN and the infinities are a NULL DECIMAL in every mode.
        let from_float = matches!(value.data_type(), DataType::Float32 | DataType::Float64)
            && to.data_type().is_decimal();
        let nullable = value.is_nullable() || self.mode != SparkCastMode::Fail || from_float;
        Ok(Arc::new(Field::new(
            self.name(),
            to.data_type().clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(value) = args.args.first() else {
            return exec_err!("{} takes three arguments", self.name());
        };
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let input = value.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let to = args.return_field.data_type();
        let output = match self.mode {
            // Nested values may hold some that no row shows, which must not fail.
            SparkCastMode::Fail if to.is_nested() => {
                let output = cast_array(&input, to, SparkCastMode::Null);
                // It fails for a map key, which cannot be NULL.
                if output.as_ref().map_or(true, |output| output.refused) {
                    require(&input, to)?;
                }
                output?.array
            }
            mode => cast_array(&input, to, mode)?.array,
        };
        Ok(if is_scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

/// The result of a cast, and whether a value of it is NULL that was not.
struct Cast {
    array: ArrayRef,
    refused: bool,
}

fn cast_array(array: &ArrayRef, to: &DataType, mode: SparkCastMode) -> Result<Cast> {
    use DataType::*;
    if array.data_type() == to {
        return Ok(Cast {
            array: Arc::clone(array),
            refused: false,
        });
    }
    let mut refused = false;
    let mut cast = |array: &ArrayRef, to: &DataType| {
        let output = cast_array(array, to, mode)?;
        refused |= output.refused;
        Ok::<_, DataFusionError>(output.array)
    };
    let array: ArrayRef = match (array.data_type(), to) {
        (Struct(_), Struct(fields)) => {
            let array = array.as_struct();
            let columns = array.columns().iter().zip(fields);
            let columns = columns.map(|(column, field)| cast(column, field.data_type()));
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns.collect::<Result<_>>()?,
                array.nulls().cloned(),
            )?)
        }
        (List(_), List(field)) => {
            let array = array.as_list::<i32>();
            let values = cast(array.values(), field.data_type())?;
            list(array, field, values)?
        }
        (LargeList(_), LargeList(field)) => {
            let array = array.as_list::<i64>();
            let values = cast(array.values(), field.data_type())?;
            list(array, field, values)?
        }
        (FixedSizeList(..), FixedSizeList(field, size)) => {
            let array = array.as_fixed_size_list();
            let values = cast(array.values(), field.data_type())?;
            let nulls = array.nulls().cloned();
            Arc::new(FixedSizeListArray::try_new(
                Arc::clone(field),
                *size,
                values,
                nulls,
            )?)
        }
        (Map(..), Map(field, sorted)) => {
            let array = array.as_map();
            let entries: ArrayRef = Arc::new(array.entries().clone());
            Arc::new(MapArray::try_new(
                Arc::clone(field),
                array.offsets().clone(),
                cast(&entries, field.data_type())?.as_struct().clone(),
                array.nulls().cloned(),
                *sorted,
            )?)
        }
        _ => {
            let output = cast_leaf(array, to, mode)?;
            refused = output.null_count() > array.null_count();
            output
        }
    };
    Ok(Cast { array, refused })
}

fn list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    field: &FieldRef,
    values: ArrayRef,
) -> Result<ArrayRef> {
    Ok(Arc::new(GenericListArray::try_new(
        Arc::clone(field),
        array.offsets().clone(),
        values,
        array.nulls().cloned(),
    )?))
}

fn cast_leaf(array: &ArrayRef, to: &DataType, mode: SparkCastMode) -> Result<ArrayRef> {
    use DataType::*;
    let fail = mode == SparkCastMode::Fail;
    match (array.data_type(), to) {
        (Utf8 | LargeUtf8 | Utf8View, Decimal128(precision, scale)) => {
            convert_strings::<Decimal128Type>(array, *precision, *scale, fail)
        }
        (Utf8 | LargeUtf8 | Utf8View, Decimal256(precision, scale)) => {
            convert_strings::<Decimal256Type>(array, *precision, *scale, fail)
        }
        (Utf8 | LargeUtf8 | Utf8View, Date32) => {
            let dates = string_array_iter(array.as_ref())?.map(|value| match value {
                Some(value) => SparkDate::string_to_date32(value, !fail),
                None => Ok(None),
            });
            Ok(Arc::new(dates.collect::<Result<Date32Array>>()?))
        }
        (Utf8 | LargeUtf8 | Utf8View, Timestamp(TimeUnit::Microsecond, timezone)) => {
            SparkTimestamp::try_new(timezone.clone(), fail, false)?.cast_strings(array)
        }
        (Utf8 | LargeUtf8 | Utf8View, to) if differs(array.data_type(), to) => {
            cast_strings(array, to, mode)
        }
        (from, to) if differs(from, to) => {
            let (output, overflow) = spark_numeric_cast::cast(array, to, mode)?;
            match overflow {
                Some(row) if fail => Err(overflow_error(array, row, to)),
                _ => Ok(output),
            }
        }
        (_, to) => {
            let options = CastOptions {
                safe: !fail,
                ..Default::default()
            };
            Ok(cast_with_options(array, to, &options)?)
        }
    }
}

/// Fails with Spark's error for the first value of `array` that does not convert to `to`. Only the
/// values of rows count: an array may hold others, as under a NULL list.
fn require(array: &ArrayRef, to: &DataType) -> Result<()> {
    use DataType::*;
    if array.data_type() == to {
        return Ok(());
    }
    let mut rows = (0..array.len()).filter(|&row| array.is_valid(row));
    match (array.data_type(), to) {
        (Struct(_), Struct(fields)) => rows.try_for_each(|row| {
            let columns = array.as_struct().columns().iter().zip(fields);
            columns
                .into_iter()
                .try_for_each(|(column, field)| require(&column.slice(row, 1), field.data_type()))
        }),
        (List(_), List(field)) => {
            let array = array.as_list::<i32>();
            rows.try_for_each(|row| require(&array.value(row), field.data_type()))
        }
        (LargeList(_), LargeList(field)) => {
            let array = array.as_list::<i64>();
            rows.try_for_each(|row| require(&array.value(row), field.data_type()))
        }
        (FixedSizeList(..), FixedSizeList(field, _)) => {
            let array = array.as_fixed_size_list();
            rows.try_for_each(|row| require(&array.value(row), field.data_type()))
        }
        (Map(..), Map(field, _)) => {
            let array = array.as_map();
            rows.try_for_each(|row| {
                let entries: ArrayRef = Arc::new(array.value(row));
                require(&entries, field.data_type())
            })
        }
        _ => cast_leaf(array, to, SparkCastMode::Fail).map(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Int32Type, Int64Type};

    use super::*;

    fn list(value: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", value, true)))
    }

    #[test]
    fn a_sliced_list_keeps_its_nulls() -> Result<()> {
        let values = StringArray::from(vec!["9", "1.5", "x", "7"]);
        let array: ArrayRef = Arc::new(GenericListArray::<i32>::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::from_lengths([1, 2, 0, 1]),
            Arc::new(values),
            Some(NullBuffer::from(vec![true, true, false, true])),
        )?);
        let output = cast_array(
            &array.slice(1, 3),
            &list(DataType::Int64),
            SparkCastMode::Legacy,
        )?
        .array;
        let output = output.as_list::<i32>();
        assert_eq!(output.len(), 3);
        assert!(output.is_null(1));
        let row = |row| {
            let value = output.value(row);
            value.as_primitive::<Int64Type>().iter().collect::<Vec<_>>()
        };
        assert_eq!(row(0), [Some(1), None]);
        assert_eq!(row(2), [Some(7)]);
        Ok(())
    }

    #[test]
    fn a_struct_keeps_the_fields_that_do_not_change() -> Result<()> {
        let field = |name, data_type| Arc::new(Field::new(name, data_type, true));
        let array: ArrayRef = Arc::new(StructArray::try_new(
            vec![field("a", DataType::Utf8), field("b", DataType::Int32)].into(),
            vec![
                Arc::new(StringArray::from(vec!["x", "3"])),
                Arc::new(Int32Array::from(vec![300, 4])),
            ],
            None,
        )?);
        let to = vec![field("a", DataType::Int64), field("b", DataType::Int32)];
        let output = cast_array(&array, &DataType::Struct(to.into()), SparkCastMode::Legacy)?.array;
        let output = output.as_struct();
        assert!(output.column(0).is_null(0));
        assert_eq!(output.column(0).as_primitive::<Int64Type>().value(1), 3);
        assert_eq!(output.column(1), array.as_struct().column(1));
        assert!(cast_array(&array, &list(DataType::Int64), SparkCastMode::Legacy).is_err());
        Ok(())
    }

    #[test]
    fn ansi_mode_fails_only_for_the_values_of_rows() -> Result<()> {
        // The second row is NULL, but holds a string that does not convert.
        let lists = |rows: Vec<bool>| -> Result<ArrayRef> {
            Ok(Arc::new(GenericListArray::<i32>::try_new(
                Arc::new(Field::new("item", DataType::Utf8, true)),
                OffsetBuffer::from_lengths([1, 1, 1]),
                Arc::new(StringArray::from(vec!["9", "x", "7"])),
                Some(NullBuffer::from(rows)),
            )?))
        };
        let run = |array: &ArrayRef, to: DataType, mode| {
            let to = ScalarValue::try_from(&to)?;
            let field = Arc::new(Field::new("output", to.data_type(), true));
            SparkCast::new(mode, false)
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(Arc::clone(array)),
                        ColumnarValue::Scalar(to),
                    ],
                    arg_fields: vec![],
                    number_rows: array.len(),
                    return_field: field,
                    config_options: Arc::new(Default::default()),
                })?
                .to_array(array.len())
        };
        let hidden = lists(vec![true, false, true])?;
        let output = run(&hidden, list(DataType::Int32), SparkCastMode::Fail)?;
        let output = output.as_list::<i32>();
        assert_eq!(output.null_count(), 1);
        assert_eq!(output.value(2).as_primitive::<Int32Type>().value(0), 7);

        let seen = lists(vec![true, true, true])?;
        let error = run(&seen, list(DataType::Int32), SparkCastMode::Fail);
        let message = "The value 'x' of the type \"STRING\" cannot be cast to \"INT\"";
        assert!(error.is_err_and(|error| error.to_string().contains(message)));
        let output = run(&seen, list(DataType::Int32), SparkCastMode::Null)?;
        assert!(output.as_list::<i32>().value(1).is_null(0));
        Ok(())
    }

    #[test]
    fn every_function_has_a_name() {
        use SparkCastMode::*;
        for mode in [Fail, Null, Legacy] {
            for timestamps in [false, true] {
                let cast = SparkCast::new(mode, timestamps);
                assert_eq!(SparkCast::from_name(cast.name()), Some(cast));
            }
        }
        assert!(SparkCast::from_name("cast").is_none());
    }

    #[test]
    fn a_cast_is_planned_for_the_types_it_reads() -> Result<()> {
        let string = datafusion_expr::col("s");
        let name = |from: DataType, to: DataType| {
            let cast = SparkCast::cast(string.clone(), &from, &to, SparkCastMode::Fail)?;
            assert_eq!(cast_input(&cast), Some(&string));
            Ok::<_, DataFusionError>(match cast {
                Expr::ScalarFunction(call) => call.func.name().to_string(),
                _ => "arrow".to_string(),
            })
        };
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let field = |name, data_type| {
            DataType::Struct(vec![Arc::new(Field::new(name, data_type, true))].into())
        };
        assert_eq!(name(DataType::Utf8, DataType::Int32)?, "spark_ansi_cast");
        assert_eq!(name(DataType::Utf8, DataType::Binary)?, "arrow");
        assert_eq!(name(DataType::Int32, DataType::Int64)?, "arrow");
        let timestamps = "spark_ansi_cast_timestamps";
        assert_eq!(name(DataType::Utf8, timestamp.clone())?, timestamps);
        let (from, to) = (list(DataType::Utf8), list(timestamp));
        assert_eq!(name(from, to)?, timestamps);
        // Fields correspond by position.
        let (from, to) = (field("a", DataType::Int32), field("b", DataType::Int64));
        assert_eq!(name(from, to)?, "spark_ansi_cast");
        let (from, to) = (field("a", DataType::Int32), field("a", DataType::Int64));
        assert_eq!(name(from, to)?, "arrow");
        assert_eq!(cast_input(&string), None);
        Ok(())
    }

    #[test]
    fn only_ansi_mode_keeps_an_input_from_being_null() -> Result<()> {
        use SparkCastMode::*;
        let nullable = |from: DataType, nullable, to, mode| {
            let field = |data_type, nullable| Arc::new(Field::new("value", data_type, nullable));
            let output = SparkCast::new(mode, false).return_field_from_args(ReturnFieldArgs {
                arg_fields: &[
                    field(from, nullable),
                    field(to, true),
                    field(DataType::Utf8, false),
                ],
                scalar_arguments: &[None, None, None],
            })?;
            Ok::<_, DataFusionError>(output.is_nullable())
        };
        for mode in [Fail, Null, Legacy] {
            for input in [false, true] {
                let output = nullable(DataType::Utf8, input, DataType::Int32, mode)?;
                assert_eq!(output, input || mode != Fail);
            }
        }
        // NaN is a NULL DECIMAL.
        let decimal = DataType::Decimal128(5, 2);
        assert!(nullable(DataType::Float64, false, decimal.clone(), Fail)?);
        assert!(!nullable(DataType::Int64, false, decimal, Fail)?);
        Ok(())
    }
}
