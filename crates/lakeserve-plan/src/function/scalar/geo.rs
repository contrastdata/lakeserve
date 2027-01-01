use lakeserve_common::geoarrow::spatial::SpatialKind;
use lakeserve_function::scalar::geo::st_asbinary::StAsBinary;
use lakeserve_function::scalar::geo::st_from_wkb::StFromWkb;
use lakeserve_function::scalar::geo::st_srid::{StSetSrid, StSrid};

use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F};

pub(super) fn list_built_in_geo_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("st_asbinary", F::udf(StAsBinary::new())),
        (
            "st_geomfromwkb",
            F::udf(StFromWkb::new(SpatialKind::Geometry)),
        ),
        (
            "st_geogfromwkb",
            F::udf(StFromWkb::new(SpatialKind::Geography)),
        ),
        ("st_setsrid", F::udf(StSetSrid::new())),
        ("st_srid", F::udf(StSrid::new())),
    ]
}
