//! The keys of a partitioning by range (`repartitionByRange`), as bytes that compare as the keys do
//! in their sort orders.

use arrow::array::{ArrayRef, BinaryArray};
use arrow::compute::SortOptions;
use arrow::row::{RowConverter, SortField};
use datafusion_common::float_semantics::normalize_floats_for_equality;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{Expr, lit};

/// The sort orders of keys as an argument of the functions that take them, with two letters for
/// each: `a`scending or `d`escending, and NULLs `f`irst or `l`ast.
pub fn sort_orders(orders: impl IntoIterator<Item = SortOptions>) -> Expr {
    let text = orders.into_iter().flat_map(|order| {
        let direction = if order.descending { 'd' } else { 'a' };
        let nulls = if order.nulls_first { 'f' } else { 'l' };
        [direction, nulls]
    });
    lit(text.collect::<String>())
}

/// The keys of each row in the sort orders that [`sort_orders`] gave.
pub(crate) fn range_keys(orders: &ScalarValue, keys: &[ArrayRef]) -> Result<BinaryArray> {
    let Some(Some(orders)) = orders.try_as_str() else {
        return exec_err!("the sort orders of range keys must be a text, got {orders}");
    };
    let (orders, _) = orders.as_bytes().as_chunks::<2>();
    if orders.len() != keys.len() {
        return exec_err!("{} sort orders for {} keys", orders.len(), keys.len());
    }
    let fields = orders.iter().zip(keys).map(|([direction, nulls], key)| {
        let options = SortOptions::new(*direction == b'd', *nulls == b'f');
        SortField::new_with_options(key.data_type().clone(), options)
    });
    let converter = RowConverter::new(fields.collect())?;
    let keys: Vec<_> = keys.iter().map(normalize_floats_for_equality).collect();
    Ok(converter.convert_columns(&keys)?.try_into_binary()?)
}
