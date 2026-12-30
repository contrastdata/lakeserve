//! Spark's casts of the values in arrays, maps and structs without ANSI mode, where Arrow's differ:
//! a string that does not convert is NULL, and a number that does not fit an integer type wraps.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Decimal256Type, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::scalar::datetime::spark_date::SparkDate;
use crate::scalar::datetime::spark_timestamp::SparkTimestamp;
use crate::scalar::datetime::utils::string_array_iter;
use crate::scalar::spark_numeric_cast::{self, NumericCastMode};
use crate::scalar::spark_string_cast::cast_strings;
use crate::scalar::spark_string_to_decimal::convert_strings;

/// `spark_legacy_nested_cast(value, NULL of the target type)`. The target type is the value's but
/// for the elements, map values and struct fields to cast.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkLegacyNestedCast {
    signature: Signature,
}

impl Default for SparkLegacyNestedCast {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkLegacyNestedCast {
    pub fn new() -> Self {
        Self {
            // A timestamp that is only a time depends on the current date.
            signature: Signature::any(2, Volatility::Stable),
        }
    }
}

impl ScalarUDFImpl for SparkLegacyNestedCast {
    fn name(&self) -> &str {
        "spark_legacy_nested_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [_, to] => Ok(to.clone()),
            _ => exec_err!("spark_legacy_nested_cast takes two arguments"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(value) = args.args.first() else {
            return exec_err!("spark_legacy_nested_cast takes two arguments");
        };
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let input = value.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let output = cast(&input, args.return_field.data_type())?;
        Ok(if is_scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

fn cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    use DataType::*;
    if array.data_type() == to {
        return Ok(Arc::clone(array));
    }
    Ok(match (array.data_type(), to) {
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
        (List(_), List(field)) => cast_list(array.as_list::<i32>(), field)?,
        (LargeList(_), LargeList(field)) => cast_list(array.as_list::<i64>(), field)?,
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
        (Utf8 | LargeUtf8 | Utf8View, Decimal128(precision, scale)) => {
            convert_strings::<Decimal128Type>(array, *precision, *scale, false)?
        }
        (Utf8 | LargeUtf8 | Utf8View, Decimal256(precision, scale)) => {
            convert_strings::<Decimal256Type>(array, *precision, *scale, false)?
        }
        (Utf8 | LargeUtf8 | Utf8View, Date32) => {
            let dates = string_array_iter(array.as_ref())?.map(|value| match value {
                Some(value) => SparkDate::string_to_date32(value, true),
                None => Ok(None),
            });
            Arc::new(dates.collect::<Result<Date32Array>>()?)
        }
        (Utf8 | LargeUtf8 | Utf8View, Timestamp(TimeUnit::Microsecond, timezone)) => {
            SparkTimestamp::try_new(timezone.clone(), false, false)?.cast_strings(array)?
        }
        (Utf8 | LargeUtf8 | Utf8View, _) => cast_strings(array, "spark_legacy_nested_cast", to)?,
        (from, _) if from.is_numeric() && to.is_numeric() => {
            spark_numeric_cast::cast(array, to, NumericCastMode::Legacy)?.0
        }
        (from, to) => return internal_err!("no legacy cast from {from} to {to}"),
    })
}

fn cast_list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    field: &FieldRef,
) -> Result<ArrayRef> {
    Ok(Arc::new(GenericListArray::try_new(
        Arc::clone(field),
        array.offsets().clone(),
        cast(array.values(), field.data_type())?,
        array.nulls().cloned(),
    )?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Field, Int64Type};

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
        let output = cast(&array.slice(1, 3), &list(DataType::Int64))?;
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
        let output = cast(&array, &DataType::Struct(to.into()))?;
        let output = output.as_struct();
        assert!(output.column(0).is_null(0));
        assert_eq!(output.column(0).as_primitive::<Int64Type>().value(1), 3);
        assert_eq!(output.column(1), array.as_struct().column(1));
        assert!(cast(&array, &list(DataType::Int64)).is_err());
        Ok(())
    }
}
