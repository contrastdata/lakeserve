use std::sync::Arc;

use datafusion::arrow::array::{Array, new_null_array};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{Result, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use lakeserve_common::geoarrow::spatial::{SpatialKind, SpatialType};

use super::wkb_reader::WkbReader;
use super::{spatial_field, with_srid, wkb_array};

/// Spark's `st_geomfromwkb(wkb[, srid])` and `st_geogfromwkb(wkb)`: the shapes that WKB describes.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StFromWkb {
    kind: SpatialKind,
    signature: Signature,
}

impl StFromWkb {
    pub fn new(kind: SpatialKind) -> Self {
        Self {
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StFromWkb {
    fn name(&self) -> &str {
        match self.kind {
            SpatialKind::Geometry => "st_geomfromwkb",
            SpatialKind::Geography => "st_geogfromwkb",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`{}` needs the fields of its arguments", self.name())
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let is_wkb = |data_type: &DataType| data_type.is_binary() || data_type.is_null();
        match (self.kind, arg_types) {
            (_, [wkb]) if is_wkb(wkb) => Ok(vec![DataType::Binary]),
            (SpatialKind::Geometry, [wkb, srid])
                if is_wkb(wkb) && (srid.is_integer() || srid.is_null()) =>
            {
                Ok(vec![DataType::Binary, DataType::Int32])
            }
            _ => plan_err!("`{}` takes a BINARY, not {arg_types:?}", self.name()),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        let spatial = match (self.kind, args.scalar_arguments) {
            (kind, [_, srid]) => with_srid(self.name(), kind, *srid)?,
            (SpatialKind::Geometry, _) => SpatialType::try_new(self.kind, 0),
            (SpatialKind::Geography, _) => SpatialType::try_new(self.kind, 4326),
        };
        // All values are NULL if the identifier is.
        let spatial = spatial.unwrap_or(SpatialType {
            kind: self.kind,
            srid: SpatialType::ANY,
        });
        spatial_field(self.name(), spatial, nullable)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (wkb, srid) = match args.args.as_slice() {
            [wkb] => (wkb, None),
            [wkb, srid] => (wkb, Some(srid)),
            other => return exec_err!("`{}` got {} arguments", self.name(), other.len()),
        };
        if let Some(ColumnarValue::Scalar(srid)) = srid
            && srid.is_null()
        {
            let nulls = new_null_array(&DataType::Binary, args.number_rows);
            return Ok(ColumnarValue::Array(nulls));
        }
        let wkb = wkb_array(wkb, args.number_rows)?;
        let mut reader = WkbReader::new(self.kind == SpatialKind::Geography);
        for value in wkb.iter().flatten() {
            if let Err(error) = reader.validate(value) {
                return exec_err!("{}", error.condition());
            }
        }
        Ok(ColumnarValue::Array(Arc::new(wkb) as Arc<dyn Array>))
    }
}
