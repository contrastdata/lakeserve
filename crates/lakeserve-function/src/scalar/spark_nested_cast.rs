//! Spark's casts of the values in arrays, maps and structs, where Arrow's differ: of strings, and of
//! numbers that may not fit.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Decimal256Type, FieldRef, TimeUnit};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::scalar::datetime::spark_date::SparkDate;
use crate::scalar::datetime::spark_timestamp::SparkTimestamp;
use crate::scalar::datetime::utils::string_array_iter;
use crate::scalar::spark_cast_mode::SparkCastMode;
use crate::scalar::spark_numeric_cast::{self, overflow_error};
use crate::scalar::spark_string_cast::cast_strings;
use crate::scalar::spark_string_to_decimal::convert_strings;

/// `spark_*_nested_cast(value, NULL of the target type)`. The target type is the value's but for the
/// elements, map entries and struct fields to cast.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkNestedCast {
    signature: Signature,
    mode: SparkCastMode,
}

impl SparkNestedCast {
    pub fn new(mode: SparkCastMode) -> Self {
        Self {
            // A timestamp that is only a time depends on the current date.
            signature: Signature::any(2, Volatility::Stable),
            mode,
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        [
            SparkCastMode::Legacy,
            SparkCastMode::Fail,
            SparkCastMode::Null,
        ]
        .into_iter()
        .map(Self::new)
        .find(|cast| cast.name() == name)
    }

    /// The value that `expr` casts, if it is a call of this function.
    pub fn input_of(expr: &Expr) -> Option<&Expr> {
        match expr {
            Expr::ScalarFunction(call) if call.func.inner().is::<Self>() => call.args.first(),
            _ => None,
        }
    }
}

impl ScalarUDFImpl for SparkNestedCast {
    fn name(&self) -> &str {
        match self.mode {
            SparkCastMode::Legacy => "spark_legacy_nested_cast",
            SparkCastMode::Fail => "spark_ansi_nested_cast",
            SparkCastMode::Null => "spark_try_nested_cast",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [_, to] => Ok(to.clone()),
            _ => exec_err!("{} takes two arguments", self.name()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(value) = args.args.first() else {
            return exec_err!("{} takes two arguments", self.name());
        };
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let input = value.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let to = args.return_field.data_type();
        let output = match self.mode {
            SparkCastMode::Fail => {
                let output = cast(&input, to, SparkCastMode::Null);
                // It fails for a map key, which cannot be NULL.
                if output.as_ref().map_or(true, |output| output.refused) {
                    require(&input, to)?;
                }
                output?
            }
            mode => cast(&input, to, mode)?,
        }
        .array;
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

fn cast(array: &ArrayRef, to: &DataType, mode: SparkCastMode) -> Result<Cast> {
    use DataType::*;
    if array.data_type() == to {
        return Ok(Cast {
            array: Arc::clone(array),
            refused: false,
        });
    }
    let mut refused = false;
    let mut cast = |array: &ArrayRef, to: &DataType| {
        let output = cast(array, to, mode)?;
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
        (Utf8 | LargeUtf8 | Utf8View, _) => cast_strings(array, "spark_nested_cast", to, mode),
        (from, _) if from.is_numeric() && to.is_numeric() => {
            let (output, overflow) = spark_numeric_cast::cast(array, to, mode)?;
            match overflow {
                Some(row) if fail => {
                    let (from, target) = (number_name(from), number_name(to));
                    Err(overflow_error(array, row, to, &from, &target))
                }
                _ => Ok(output),
            }
        }
        (from, to) => internal_err!("no nested cast from {from} to {to}"),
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

/// Spark's name of a type of numbers, quoted as in its messages.
fn number_name(data_type: &DataType) -> String {
    use DataType::*;
    let name = match data_type {
        Int8 => "TINYINT",
        Int16 => "SMALLINT",
        Int32 => "INT",
        Int64 => "BIGINT",
        Float32 => "FLOAT",
        Float64 => "DOUBLE",
        Decimal128(precision, scale) | Decimal256(precision, scale) => {
            return format!("\"DECIMAL({precision},{scale})\"");
        }
        other => return format!("\"{other}\""),
    };
    format!("\"{name}\"")
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Field, Int32Type, Int64Type};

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
        let output = cast(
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
        let output = cast(&array, &DataType::Struct(to.into()), SparkCastMode::Legacy)?.array;
        let output = output.as_struct();
        assert!(output.column(0).is_null(0));
        assert_eq!(output.column(0).as_primitive::<Int64Type>().value(1), 3);
        assert_eq!(output.column(1), array.as_struct().column(1));
        assert!(cast(&array, &list(DataType::Int64), SparkCastMode::Legacy).is_err());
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
            SparkNestedCast::new(mode)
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
    fn every_mode_has_a_name() {
        for mode in [
            SparkCastMode::Legacy,
            SparkCastMode::Fail,
            SparkCastMode::Null,
        ] {
            let cast = SparkNestedCast::new(mode);
            assert_eq!(SparkNestedCast::from_name(cast.name()), Some(cast));
        }
        assert!(SparkNestedCast::from_name("nested_cast").is_none());
    }
}
