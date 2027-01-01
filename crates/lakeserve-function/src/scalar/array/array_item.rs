use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, Int64Array, NullBufferBuilder, OffsetSizeTrait,
    UInt64Array,
};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

/// Which item an index stands for, and what an index without an item gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArrayIndexing {
    /// `a[i]` with ANSI mode: from 0, and fails beyond the array.
    Item,
    /// `get(a, i)`, and `a[i]` without ANSI mode: from 0, and NULL beyond the array.
    Get,
    /// `element_at(a, i)` with ANSI mode: from 1, or from the end if negative, and fails beyond the
    /// array.
    ElementAt,
    /// `try_element_at(a, i)`, and `element_at` without ANSI mode: NULL beyond the array.
    TryElementAt,
}

impl ArrayIndexing {
    const ALL: [Self; 4] = [Self::Item, Self::Get, Self::ElementAt, Self::TryElementAt];

    fn name(self) -> &'static str {
        match self {
            Self::Item => "spark_array_item",
            Self::Get => "spark_get_array_item",
            Self::ElementAt => "spark_element_at",
            Self::TryElementAt => "spark_try_element_at",
        }
    }

    /// The position of the item for `index` in an array of `length` items, if there is one.
    fn position(self, index: i64, length: usize) -> Result<Option<usize>> {
        let position = match self {
            Self::Item | Self::Get => usize::try_from(index).ok(),
            Self::ElementAt | Self::TryElementAt => {
                let Ok(distance) = usize::try_from(index.unsigned_abs()) else {
                    return exec_err!("array index {index} is out of range");
                };
                match index.signum() {
                    0 => {
                        return exec_err!(
                            "[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)."
                        );
                    }
                    1 => Some(distance - 1),
                    _ => length.checked_sub(distance),
                }
            }
        };
        match position.filter(|position| *position < length) {
            Some(position) => Ok(Some(position)),
            None => match self {
                Self::Item => exec_err!(
                    "[INVALID_ARRAY_INDEX] The index {index} is out of bounds. The array has {length} elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead."
                ),
                Self::ElementAt => exec_err!(
                    "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index {index} is out of bounds. The array has {length} elements. Use `try_element_at` to tolerate accessing element at invalid index and return NULL instead."
                ),
                Self::Get | Self::TryElementAt => Ok(None),
            },
        }
    }
}

/// The item of an array at an index, which is NULL if the array or the index is.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayItem {
    indexing: ArrayIndexing,
    signature: Signature,
}

impl ArrayItem {
    pub fn new(indexing: ArrayIndexing) -> Self {
        Self {
            indexing,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn try_from_name(name: &str) -> Option<Self> {
        let mut all = ArrayIndexing::ALL.into_iter();
        all.find(|indexing| indexing.name() == name).map(Self::new)
    }

    fn items<O: OffsetSizeTrait>(
        &self,
        array: &GenericListArray<O>,
        index: impl Fn(usize) -> Option<i64>,
    ) -> Result<ArrayRef> {
        let mut positions = Vec::with_capacity(array.len());
        let mut nulls = NullBufferBuilder::new(array.len());
        for (row, range) in array.offsets().windows(2).enumerate() {
            let (start, end) = (range[0].as_usize(), range[1].as_usize());
            let position = match index(row).filter(|_| array.is_valid(row)) {
                Some(index) => self.indexing.position(index, end - start)?,
                None => None,
            };
            positions.push(position.map_or(0, |position| (start + position) as u64));
            nulls.append(position.is_some());
        }
        let positions = UInt64Array::new(positions.into(), nulls.finish());
        Ok(take(array.values(), &positions, None)?)
    }
}

impl ScalarUDFImpl for ArrayItem {
    fn name(&self) -> &str {
        self.indexing.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("return_field_from_args should be used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(DataType::List(item) | DataType::LargeList(item)) =
            args.arg_fields.first().map(|field| field.data_type())
        else {
            return plan_err!("{} requires an array", self.name());
        };
        // An index without an item fails, unless this tolerates it.
        let tolerates = matches!(
            self.indexing,
            ArrayIndexing::Get | ArrayIndexing::TryElementAt
        );
        let nullable = tolerates
            || item.is_nullable()
            || args.arg_fields.iter().any(|field| field.is_nullable());
        // An interval keeps its units, which are metadata of the items.
        Ok(Arc::new(
            Field::new(self.name(), item.data_type().clone(), nullable)
                .with_metadata(item.metadata().clone()),
        ))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [array, index] = arg_types else {
            return plan_err!("{} requires an array and an index", self.name());
        };
        let array = match array {
            DataType::List(_) | DataType::LargeList(_) => array.clone(),
            DataType::FixedSizeList(item, _) | DataType::ListView(item) => {
                DataType::List(Arc::clone(item))
            }
            DataType::LargeListView(item) => DataType::LargeList(Arc::clone(item)),
            other => return plan_err!("{} requires an array, not {other}", self.name()),
        };
        if !index.is_integer() && !index.is_null() {
            return plan_err!("{} requires an integer, not {index}", self.name());
        }
        Ok(vec![array, DataType::Int64])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [array, index] = args.as_slice() else {
            return internal_err!("{} requires an array and an index", self.name());
        };
        let is_scalar =
            matches!(array, ColumnarValue::Scalar(_)) && matches!(index, ColumnarValue::Scalar(_));
        let array = array.to_array(if is_scalar { 1 } else { number_rows })?;
        let indexes: Option<&Int64Array>;
        let constant;
        match index {
            ColumnarValue::Array(index) => {
                indexes = Some(index.as_primitive::<Int64Type>());
                constant = None;
            }
            ColumnarValue::Scalar(ScalarValue::Int64(index)) => {
                indexes = None;
                constant = *index;
            }
            ColumnarValue::Scalar(other) => {
                return internal_err!("{} got the index {other:?}", self.name());
            }
        }
        let index = |row: usize| match indexes {
            Some(indexes) => indexes.is_valid(row).then(|| indexes.value(row)),
            None => constant,
        };
        let items = match array.data_type() {
            DataType::List(_) => self.items(array.as_list::<i32>(), index)?,
            DataType::LargeList(_) => self.items(array.as_list::<i64>(), index)?,
            other => return internal_err!("{} got the array type {other}", self.name()),
        };
        Ok(match is_scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&items, 0)?),
            false => ColumnarValue::Array(items),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        Array, ArrayRef, AsArray, Int32Array, Int64Array, ListArray, StringArray, StructArray,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{Result, ScalarValue};
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

    use super::{ArrayIndexing, ArrayItem};

    /// `[1, 2, 3]`, `[]`, NULL with items below it, `[NULL, 5]` of the items that `make` gives.
    fn lists(make: impl Fn(Int32Array) -> ArrayRef) -> ArrayRef {
        let numbers = [Some(1), Some(2), Some(3), Some(9), None, Some(5)];
        let items = make(Int32Array::from(numbers.to_vec()));
        let field = Field::new_list_field(items.data_type().clone(), true);
        let offsets = OffsetBuffer::from_lengths([3, 0, 1, 2]);
        let nulls = NullBuffer::from(vec![true, true, false, true]);
        Arc::new(ListArray::new(Arc::new(field), offsets, items, Some(nulls)))
    }

    fn invoke(
        indexing: ArrayIndexing,
        array: ColumnarValue,
        index: ColumnarValue,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let fields = [array.data_type(), index.data_type()];
        let fields = fields.map(|data_type| Arc::new(Field::new("x", data_type, true)));
        ArrayItem::new(indexing).invoke_with_args(ScalarFunctionArgs {
            args: vec![array, index],
            arg_fields: fields.to_vec(),
            number_rows,
            return_field: Arc::new(Field::new("x", DataType::Int32, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    fn at(
        indexing: ArrayIndexing,
        array: &ArrayRef,
        indexes: [Option<i64>; 4],
    ) -> Result<ArrayRef> {
        let indexes = Arc::new(Int64Array::from(indexes.to_vec()));
        let array = ColumnarValue::Array(Arc::clone(array));
        invoke(indexing, array, ColumnarValue::Array(indexes), 4)?.into_array(4)
    }

    fn numbers(array: &ArrayRef) -> Vec<Option<i32>> {
        array.as_primitive::<Int32Type>().iter().collect()
    }

    #[test]
    fn items_by_the_index_of_each_row() -> Result<()> {
        use ArrayIndexing::*;
        let array = lists(|items| Arc::new(items));
        let items = at(Item, &array, [Some(2), None, Some(0), Some(0)])?;
        assert_eq!(numbers(&items), [Some(3), None, None, None]);
        let items = at(Get, &array, [Some(-1), Some(0), Some(0), Some(1)])?;
        assert_eq!(numbers(&items), [None, None, None, Some(5)]);
        let items = at(ElementAt, &array, [Some(-3), None, Some(0), Some(2)])?;
        assert_eq!(numbers(&items), [Some(1), None, None, Some(5)]);
        let beyond = [Some(-4), Some(1), Some(1), Some(i64::MIN)];
        let items = at(TryElementAt, &array, beyond)?;
        assert_eq!(numbers(&items), [None; 4]);

        for (indexing, index, expected) in [
            (
                Item,
                3,
                "[INVALID_ARRAY_INDEX] The index 3 is out of bounds. The array has 3",
            ),
            (
                Item,
                -1,
                "[INVALID_ARRAY_INDEX] The index -1 is out of bounds",
            ),
            (
                ElementAt,
                4,
                "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index 4",
            ),
            (ElementAt, 0, "[INVALID_INDEX_OF_ZERO]"),
            (TryElementAt, 0, "[INVALID_INDEX_OF_ZERO]"),
        ] {
            let result = at(indexing, &array, [Some(index), None, None, None]);
            let error = result.err().map(|error| error.to_string());
            assert!(
                error.as_ref().is_some_and(|error| error.contains(expected)),
                "{indexing:?} {index}: {error:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn items_of_any_type() -> Result<()> {
        let texts = lists(|items| {
            let texts = items.iter().map(|x| x.map(|x| format!("item {x}")));
            Arc::new(texts.collect::<StringArray>())
        });
        let items = at(ArrayIndexing::Get, &texts, [Some(0); 4])?;
        let expected = [Some("item 1"), None, None, None];
        assert_eq!(
            items.as_string::<i32>().iter().collect::<Vec<_>>(),
            expected
        );

        let structs = lists(|items| {
            let field = Arc::new(Field::new("a", DataType::Int32, true));
            Arc::new(StructArray::from(vec![(
                field,
                Arc::new(items) as ArrayRef,
            )]))
        });
        let items = at(ArrayIndexing::Get, &structs, [Some(1); 4])?;
        assert_eq!(items.null_count(), 2);
        assert_eq!(
            numbers(items.as_struct().column(0)),
            [Some(2), None, None, Some(5)]
        );

        // No row has an item, and there is none that a NULL could point to.
        let empty: ArrayRef = Arc::new(ListArray::new_null(
            Arc::new(Field::new_list_field(DataType::Utf8, true)),
            4,
        ));
        let items = at(ArrayIndexing::Item, &empty, [Some(0); 4])?;
        assert_eq!(items.null_count(), 4);
        Ok(())
    }

    #[test]
    fn constants() -> Result<()> {
        let array = lists(|items| Arc::new(items));
        let index = |index| ColumnarValue::Scalar(ScalarValue::Int64(index));
        let last = ScalarValue::try_from_array(&array, 3)?;
        let column = ColumnarValue::Array(Arc::clone(&array));
        let items = invoke(ArrayIndexing::Get, column.clone(), index(Some(1)), 4)?;
        assert_eq!(
            numbers(&items.into_array(4)?),
            [Some(2), None, None, Some(5)]
        );
        let items = invoke(ArrayIndexing::Item, column, index(None), 4)?;
        assert_eq!(items.into_array(4)?.null_count(), 4);
        let last = ColumnarValue::Scalar(last);
        let item = invoke(ArrayIndexing::Item, last.clone(), index(Some(1)), 4)?;
        assert!(matches!(
            item,
            ColumnarValue::Scalar(ScalarValue::Int32(Some(5)))
        ));
        let indexes = ColumnarValue::Array(Arc::new(Int64Array::from(vec![1, 1, 0, 1])));
        let items = invoke(ArrayIndexing::Item, last, indexes, 4)?;
        assert_eq!(
            numbers(&items.into_array(4)?),
            [Some(5), Some(5), None, Some(5)]
        );
        Ok(())
    }
}
