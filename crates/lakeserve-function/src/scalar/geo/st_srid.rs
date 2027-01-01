use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int32Array, new_null_array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use lakeserve_common::geoarrow::spatial::SpatialType;

use super::{spatial_argument, spatial_field, with_srid, wkb_array};

/// Spark's `st_srid(shape)`: the spatial reference identifier, which is that of the type.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StSrid {
    signature: Signature,
}

impl Default for StSrid {
    fn default() -> Self {
        Self::new()
    }
}

impl StSrid {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StSrid {
    fn name(&self) -> &str {
        "st_srid"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [shape] = take_function_args(self.name(), args.arg_fields)?;
        if spatial_argument(self.name(), shape)?.srid == SpatialType::ANY {
            return plan_err!("`st_srid` of values with different identifiers is not supported");
        }
        let nullable = shape.is_nullable();
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [field] = take_function_args(self.name(), &args.arg_fields)?;
        let SpatialType { srid, .. } = spatial_argument(self.name(), field)?;
        let [shapes] = take_function_args(self.name(), &args.args)?;
        let shapes = shapes.to_array(args.number_rows)?;
        let srids = Int32Array::new(vec![srid; shapes.len()].into(), shapes.logical_nulls());
        Ok(ColumnarValue::Array(Arc::new(srids) as ArrayRef))
    }
}

/// Spark's `st_setsrid(shape, srid)`: the same coordinates with another identifier.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StSetSrid {
    signature: Signature,
}

impl Default for StSetSrid {
    fn default() -> Self {
        Self::new()
    }
}

impl StSetSrid {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StSetSrid {
    fn name(&self) -> &str {
        "st_setsrid"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`st_setsrid` needs the fields of its arguments")
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [shape, srid] if srid.is_integer() || srid.is_null() => {
                Ok(vec![shape.clone(), DataType::Int32])
            }
            _ => plan_err!("`st_setsrid` takes a shape and an INT, not {arg_types:?}"),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [shape, srid] = take_function_args(self.name(), args.arg_fields)?;
        let [_, value] = take_function_args(self.name(), args.scalar_arguments)?;
        let SpatialType { kind, .. } = spatial_argument(self.name(), shape)?;
        let spatial = with_srid(self.name(), kind, *value)?.unwrap_or(SpatialType {
            kind,
            srid: SpatialType::ANY,
        });
        let nullable = shape.is_nullable() || srid.is_nullable();
        spatial_field(self.name(), spatial, nullable)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [shapes, srid] = take_function_args(self.name(), &args.args)?;
        if let ColumnarValue::Scalar(srid) = srid
            && srid.is_null()
        {
            let nulls = new_null_array(&DataType::Binary, args.number_rows);
            return Ok(ColumnarValue::Array(nulls));
        }
        let shapes = wkb_array(shapes, args.number_rows)?;
        Ok(ColumnarValue::Array(Arc::new(shapes)))
    }
}
