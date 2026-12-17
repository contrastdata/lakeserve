use datafusion::arrow::datatypes::DataType;
use datafusion_common::{Result, ScalarValue, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_functions_nested::array_compact::ArrayCompact;

/// `array_compact` removes all null values from the array.
/// This is the Spark-compatible implementation.
///
/// Returns null if the input array is null.
/// Returns an empty array if all elements are null.
///
/// The kernel is DataFusion's `array_compact`. It restricts work to the visible
/// (possibly sliced) child values, skips children hidden by null rows and keeps the
/// input list field. Spark agrees on all of these, so this type only adapts the
/// signature and the untyped `NULL` argument.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkArrayCompact {
    signature: Signature,
    inner: ArrayCompact,
}

impl Default for SparkArrayCompact {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkArrayCompact {
    pub fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
            inner: ArrayCompact::new(),
        }
    }
}

impl ScalarUDFImpl for SparkArrayCompact {
    fn name(&self) -> &str {
        "spark_array_compact"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(data_type @ (DataType::List(_) | DataType::LargeList(_))) => Ok(data_type.clone()),
            Some(DataType::Null) => Ok(DataType::Null),
            Some(other) => plan_err!(
                "spark_array_compact can only accept List or LargeList, got {:?}",
                other
            ),
            None => plan_err!("spark_array_compact needs exactly one argument"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.first().map(ColumnarValue::data_type) == Some(DataType::Null) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Null));
        }
        self.inner.invoke_with_args(args)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        Array, ArrayRef, Int32Array, LargeListArray, ListArray, StringArray,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{DataFusionError, Result};
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

    use super::SparkArrayCompact;

    fn item_field(data_type: DataType) -> FieldRef {
        Arc::new(Field::new_list_field(data_type, true).with_metadata([("k", "v")]))
    }

    fn invoke(input: ArrayRef) -> Result<ArrayRef> {
        let number_rows = input.len();
        let field: FieldRef = Arc::new(Field::new("a", input.data_type().clone(), true));
        SparkArrayCompact::new()
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(input)],
                arg_fields: vec![Arc::clone(&field)],
                number_rows,
                return_field: field,
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .into_array(number_rows)
    }

    fn as_list(array: &ArrayRef) -> Result<&ListArray> {
        array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("expected ListArray".to_string()))
    }

    fn ints(list: &ListArray, row: usize) -> Result<Vec<Option<i32>>> {
        let value = list.value(row);
        let value = value
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("expected Int32Array".to_string()))?;
        Ok(value.iter().collect())
    }

    /// Rows `[0, NULL, 1]`, `[10, NULL, 11]`, `[20, NULL, 21]`, `[30, NULL, 32]`.
    fn four_rows() -> ListArray {
        let values = Int32Array::from(vec![
            Some(0),
            None,
            Some(1),
            Some(10),
            None,
            Some(11),
            Some(20),
            None,
            Some(21),
            Some(30),
            None,
            Some(32),
        ]);
        ListArray::new(
            item_field(DataType::Int32),
            OffsetBuffer::from_lengths([3, 3, 3, 3]),
            Arc::new(values),
            None,
        )
    }

    #[test]
    fn unsliced_list() -> Result<()> {
        let result = invoke(Arc::new(four_rows()))?;
        let list = as_list(&result)?;
        assert_eq!(result.data_type(), four_rows().data_type());
        assert_eq!(ints(list, 0)?, vec![Some(0), Some(1)]);
        assert_eq!(ints(list, 3)?, vec![Some(30), Some(32)]);
        Ok(())
    }

    #[test]
    fn sliced_list_uses_visible_values() -> Result<()> {
        let result = invoke(Arc::new(four_rows().slice(1, 2)))?;
        let list = as_list(&result)?;
        assert_eq!(list.len(), 2);
        assert_eq!(ints(list, 0)?, vec![Some(10), Some(11)]);
        assert_eq!(ints(list, 1)?, vec![Some(20), Some(21)]);
        assert_eq!(result.data_type(), four_rows().data_type());
        Ok(())
    }

    #[test]
    fn sliced_large_list_uses_visible_values() -> Result<()> {
        let data_type = DataType::LargeList(item_field(DataType::Int32));
        let large = cast(&four_rows(), &data_type)?;
        let result = invoke(large.slice(3, 1))?;
        let expected = cast(
            &ListArray::new(
                item_field(DataType::Int32),
                OffsetBuffer::from_lengths([2]),
                Arc::new(Int32Array::from(vec![30, 32])),
                None,
            ),
            &data_type,
        )?;
        assert_eq!(result.as_ref(), expected.as_ref());
        assert!(result.as_any().is::<LargeListArray>());
        Ok(())
    }

    #[test]
    fn sliced_list_without_nulls_is_unchanged() -> Result<()> {
        let input: ArrayRef = Arc::new(ListArray::new(
            item_field(DataType::Int32),
            OffsetBuffer::from_lengths([1, 2, 1]),
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            None,
        ));
        let sliced = input.slice(1, 2);
        let result = invoke(Arc::clone(&sliced))?;
        let list = as_list(&result)?;
        assert_eq!(ints(list, 0)?, vec![Some(2), Some(3)]);
        assert_eq!(ints(list, 1)?, vec![Some(4)]);
        Ok(())
    }

    #[test]
    fn null_parent_hides_children_and_empty_lists() -> Result<()> {
        // Row 0 is a NULL parent with non-empty hidden children and row 2 is empty.
        let input = ListArray::new(
            item_field(DataType::Int32),
            OffsetBuffer::from_lengths([2, 3, 0, 2]),
            Arc::new(Int32Array::from(vec![
                Some(100),
                Some(101),
                Some(1),
                None,
                Some(2),
                None,
                Some(3),
            ])),
            Some(NullBuffer::from(vec![false, true, true, true])),
        );

        let result = invoke(Arc::new(input.slice(1, 3)))?;
        let list = as_list(&result)?;
        assert_eq!(ints(list, 0)?, vec![Some(1), Some(2)]);
        assert!(list.value(1).is_empty());
        assert_eq!(ints(list, 2)?, vec![Some(3)]);

        let result = invoke(Arc::new(input))?;
        let list = as_list(&result)?;
        assert!(list.is_null(0));
        assert_eq!(ints(list, 1)?, vec![Some(1), Some(2)]);
        // Hidden children of the NULL parent are not copied.
        assert_eq!(list.values().len(), 3);
        Ok(())
    }

    #[test]
    fn all_null_children_keep_field_and_parent_nulls() -> Result<()> {
        let input = ListArray::new(
            item_field(DataType::Int32),
            OffsetBuffer::from_lengths([2, 1, 0]),
            Arc::new(Int32Array::new_null(3)),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let result = invoke(Arc::new(input.clone()))?;
        assert_eq!(result.data_type(), input.data_type());
        assert_eq!(result.nulls(), input.nulls());
        let list = as_list(&result)?;
        assert!(list.values().is_empty());
        assert!(list.value(0).is_empty());
        assert!(list.value(2).is_empty());
        Ok(())
    }

    #[test]
    fn string_children_after_offset() -> Result<()> {
        let input = ListArray::new(
            item_field(DataType::Utf8),
            OffsetBuffer::from_lengths([2, 3]),
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("b"),
                None,
                Some("c"),
            ])),
            None,
        );
        let result = invoke(Arc::new(input.slice(1, 1)))?;
        let list = as_list(&result)?;
        let value = list.value(0);
        let value = value
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("expected StringArray".to_string()))?;
        assert_eq!(value.iter().collect::<Vec<_>>(), vec![Some("b"), Some("c")]);
        Ok(())
    }

    #[test]
    fn null_type_returns_null() -> Result<()> {
        let udf = SparkArrayCompact::new();
        assert_eq!(udf.return_type(&[DataType::Null])?, DataType::Null);
        assert!(udf.return_type(&[DataType::Int32]).is_err());
        Ok(())
    }
}
