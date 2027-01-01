use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, plan_datafusion_err, plan_err};
use datafusion_expr::ColumnarValue;
use lakeserve_common::error_condition::condition_message;
use lakeserve_common::geoarrow::spatial::{SpatialKind, SpatialType};

pub mod st_asbinary;
pub mod st_from_wkb;
pub mod st_srid;
pub mod wkb_reader;

/// The type of the argument `field` of `function`, which takes a GEOMETRY or a GEOGRAPHY. A NULL
/// without a type is taken as a GEOGRAPHY, as in Spark.
fn spatial_argument(function: &str, field: &Field) -> Result<SpatialType> {
    if field.data_type().is_null() {
        return Ok(SpatialType {
            kind: SpatialKind::Geography,
            srid: 4326,
        });
    }
    SpatialType::of(field)?.ok_or_else(|| {
        plan_datafusion_err!(
            "`{function}` takes a GEOMETRY or a GEOGRAPHY, not {}",
            field.data_type()
        )
    })
}

/// The type of `kind` with the `srid` that is an argument, or `None` for a NULL.
fn with_srid(
    function: &str,
    kind: SpatialKind,
    srid: Option<&ScalarValue>,
) -> Result<Option<SpatialType>> {
    let Some(srid) = srid else {
        return plan_err!("the spatial reference identifier of `{function}` must be a constant");
    };
    let ScalarValue::Int32(srid) = srid.cast_to(&DataType::Int32)? else {
        return plan_err!("the spatial reference identifier of `{function}` must be an INT");
    };
    srid.map(|srid| {
        SpatialType::try_new(kind, srid).ok_or_else(|| {
            let srid = srid.to_string();
            exec_datafusion_err!(
                "{}",
                condition_message("ST_INVALID_SRID_VALUE", &[("srid", &srid)])
            )
        })
    })
    .transpose()
}

fn spatial_field(name: &str, spatial: SpatialType, nullable: bool) -> Result<FieldRef> {
    let field = Field::new(name, DataType::Binary, nullable);
    Ok(Arc::new(field.with_metadata(spatial.field_metadata()?)))
}

/// The WKB of each row of `value`.
fn wkb_array(value: &ColumnarValue, rows: usize) -> Result<BinaryArray> {
    let array: ArrayRef = cast(&value.to_array(rows)?, &DataType::Binary)?;
    Ok(array.as_binary::<i32>().clone())
}
