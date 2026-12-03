//! Partial top-k states can contain one string-view buffer per winner. Converting
//! a sliced struct to ArrayData clones all of those references for each row.
//! Read struct fields directly so view leaves copy only the selected bytes.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, GenericByteViewArray, GenericByteViewBuilder, StructArray,
    make_array, new_null_array,
};
use arrow::datatypes::{ByteViewType, DataType};
use datafusion_common::scalar::copy_array_data;
use datafusion_common::{Result, ScalarValue};

pub(super) fn owned_scalar(array: &ArrayRef, row: usize) -> Result<ScalarValue> {
    if let DataType::Struct(_) = array.data_type() {
        return Ok(ScalarValue::Struct(Arc::new(owned_struct(
            array.as_struct(),
            row,
        )?)));
    }
    Ok(ScalarValue::try_from_array(array, row)?.compacted())
}

fn owned_struct(array: &StructArray, row: usize) -> Result<StructArray> {
    if array.is_null(row) {
        return Ok(StructArray::new_null(array.fields().clone(), 1));
    }
    let children = array
        .columns()
        .iter()
        .map(|child| owned_child(child, row))
        .collect::<Result<_>>()?;
    Ok(StructArray::try_new_with_length(
        array.fields().clone(),
        children,
        None,
        1,
    )?)
}

fn owned_child(array: &ArrayRef, row: usize) -> Result<ArrayRef> {
    Ok(match array.data_type() {
        DataType::Struct(_) => Arc::new(owned_struct(array.as_struct(), row)?),
        DataType::Utf8View => owned_view(array.as_string_view(), row)?,
        DataType::BinaryView => owned_view(array.as_binary_view(), row)?,
        _ => {
            let data = copy_array_data(&array.slice(row, 1).to_data());
            ScalarValue::compact_view_buffers(make_array(data))
        }
    })
}

fn owned_view<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
    row: usize,
) -> Result<ArrayRef> {
    if array.is_null(row) {
        return Ok(new_null_array(array.data_type(), 1));
    }
    // The builder grows to fit the value. Its default 8 KiB block would be retained
    // for every non-inline winner, even if that winner is only a few bytes longer.
    let mut builder = GenericByteViewBuilder::<T>::with_capacity(1).with_fixed_block_size(1);
    builder.try_append_value(array.value(row))?;
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryViewArray, Int32Array, StringViewArray};
    use arrow::buffer::NullBuffer;
    use arrow::compute::concat;
    use arrow::datatypes::{Field, Fields};

    use super::*;

    #[test]
    fn selected_row_owns_only_its_nested_view_bytes() -> Result<()> {
        let long = "out-of-line string";
        let parts: Vec<_> = (0..256)
            .map(|_| StringViewArray::from(vec![Some(long), None, Some("inline")]))
            .collect();
        let strings = concat(&parts.iter().map(|a| a as &dyn Array).collect::<Vec<_>>())?;
        assert!(strings.as_string_view().data_buffers().len() > 1);
        let bytes =
            BinaryViewArray::from_iter_values(std::iter::repeat_n(&[0xff; 17][..], strings.len()));
        let inner = StructArray::from(vec![
            (Arc::new(Field::new("s", DataType::Utf8View, true)), strings),
            (
                Arc::new(Field::new("b", DataType::BinaryView, false)),
                Arc::new(bytes) as ArrayRef,
            ),
        ]);
        let len = inner.len();
        let outer: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![
                Field::new("nested", inner.data_type().clone(), false),
                Field::new("number", DataType::Int32, false),
            ]),
            vec![
                Arc::new(inner),
                Arc::new(Int32Array::from_iter_values(0..len as i32)),
            ],
            Some(NullBuffer::from_iter((0..len).map(|i| i % 7 != 0))),
        ));
        let slice = outer.slice(63, 9);
        for row in 0..slice.len() {
            let result = owned_scalar(&slice, row)?;
            assert_eq!(result, ScalarValue::try_from_array(&slice, row)?);
            if !slice.is_null(row) {
                let result = result.to_array()?;
                let nested = result.as_struct().column(0).as_struct();
                let strings = nested.column(0).as_string_view();
                let buffers = strings.data_buffers();
                if !strings.is_null(0) && strings.value(0) == long {
                    assert_eq!(buffers.len(), 1);
                    assert_eq!(buffers[0].capacity(), long.len());
                } else {
                    assert!(buffers.is_empty());
                }
                assert_eq!(
                    nested.column(1).as_binary_view().data_buffers()[0].capacity(),
                    17
                );
            }
        }
        Ok(())
    }
}
