use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use arrow_schema::{ArrowError, Field};

use crate::geoarrow::extension::{GeoArrowCrs, GeoArrowEdges, GeoArrowMetadata, GeoArrowWkbType};

/// Whether the edges of shapes are straight lines on a plane or on a sphere.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SpatialKind {
    Geometry,
    Geography,
}

/// Spark's type of a GEOMETRY or a GEOGRAPHY, whose values are stored as WKB.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpatialType {
    pub kind: SpatialKind,
    /// The spatial reference identifier of all values, or [`SpatialType::ANY`].
    pub srid: i32,
}

/// The reference systems that Spark 4.1 knows, and their names in GeoArrow.
/// <https://github.com/apache/spark/blob/v4.1.1/sql/api/src/main/scala/org/apache/spark/sql/types/SpatialReferenceSystemMapper.scala>
const REFERENCE_SYSTEMS: [(i32, &str); 3] =
    [(0, "SRID:0"), (3857, "EPSG:3857"), (4326, "OGC:CRS84")];

impl SpatialType {
    /// The `srid` of a type whose values can have different ones.
    pub const ANY: i32 = -1;

    /// The type with values of one `srid`, if Spark knows that for the `kind`.
    pub fn try_new(kind: SpatialKind, srid: i32) -> Option<Self> {
        let is_known = match kind {
            SpatialKind::Geometry => REFERENCE_SYSTEMS.iter().any(|(known, _)| *known == srid),
            SpatialKind::Geography => srid == 4326,
        };
        is_known.then_some(Self { kind, srid })
    }

    /// The type of `field`, or `None` if it has another.
    pub fn of(field: &Field) -> Result<Option<Self>, ArrowError> {
        if field.extension_type_name() != Some(GeoArrowWkbType::NAME) {
            return Ok(None);
        }
        let extension = field.try_extension_type::<GeoArrowWkbType>()?;
        Self::try_from(extension.metadata).map(Some)
    }

    /// What a field of this type has in its metadata.
    pub fn field_metadata(self) -> Result<[(String, String); 2], ArrowError> {
        let crs = REFERENCE_SYSTEMS
            .iter()
            .find(|(srid, _)| *srid == self.srid)
            .map(|(_, crs)| GeoArrowCrs::AuthorityCode(crs.to_string()));
        let edges = match self.kind {
            SpatialKind::Geometry => None,
            SpatialKind::Geography => Some(GeoArrowEdges::Spherical),
        };
        let metadata = serde_json::to_value(GeoArrowMetadata { edges, crs })
            .map_err(|error| ArrowError::JsonError(error.to_string()))?;
        Ok([
            (
                EXTENSION_TYPE_NAME_KEY.to_string(),
                GeoArrowWkbType::NAME.to_string(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_string(),
                metadata.to_string(),
            ),
        ])
    }
}

/// Spark's name of the type, such as `geometry(4326)`.
impl std::fmt::Display for SpatialType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self.kind {
            SpatialKind::Geometry => "geometry",
            SpatialKind::Geography => "geography",
        };
        match self.srid {
            Self::ANY => write!(f, "{kind}(any)"),
            srid => write!(f, "{kind}({srid})"),
        }
    }
}

impl TryFrom<GeoArrowMetadata> for SpatialType {
    type Error = ArrowError;

    fn try_from(metadata: GeoArrowMetadata) -> Result<Self, ArrowError> {
        let srid = match metadata.crs.map(|crs| crs.authority_code()) {
            // No single reference system.
            None => Self::ANY,
            Some(crs) => REFERENCE_SYSTEMS
                .iter()
                .find(|(_, known)| *known == crs)
                .map(|(srid, _)| *srid)
                .ok_or_else(|| {
                    ArrowError::InvalidArgumentError(format!(
                        "unsupported CRS: {crs}. Supported values: OGC:CRS84, EPSG:3857, SRID:0"
                    ))
                })?,
        };
        // Edges are straight lines on a plane unless the metadata says otherwise.
        let kind = match metadata.edges {
            Some(_) => SpatialKind::Geography,
            None => SpatialKind::Geometry,
        };
        Ok(Self { kind, srid })
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;

    use super::*;

    #[test]
    fn a_field_keeps_the_type() -> Result<(), ArrowError> {
        for (kind, srid, name, metadata) in [
            (
                SpatialKind::Geometry,
                0,
                "geometry(0)",
                r#"{"crs":"SRID:0"}"#,
            ),
            (
                SpatialKind::Geometry,
                4326,
                "geometry(4326)",
                r#"{"crs":"OGC:CRS84"}"#,
            ),
            (
                SpatialKind::Geometry,
                SpatialType::ANY,
                "geometry(any)",
                "{}",
            ),
            (
                SpatialKind::Geography,
                4326,
                "geography(4326)",
                r#"{"crs":"OGC:CRS84","edges":"spherical"}"#,
            ),
        ] {
            let spatial = SpatialType { kind, srid };
            let field_metadata = spatial.field_metadata()?;
            assert_eq!(field_metadata[1].1, metadata);
            let field = Field::new("g", DataType::Binary, true).with_metadata(field_metadata);
            assert_eq!(SpatialType::of(&field)?, Some(spatial));
            assert_eq!(spatial.to_string(), name);
        }
        assert_eq!(
            SpatialType::of(&Field::new("b", DataType::Binary, true))?,
            None
        );
        assert_eq!(SpatialType::try_new(SpatialKind::Geography, 3857), None);
        assert_eq!(SpatialType::try_new(SpatialKind::Geometry, 1), None);
        Ok(())
    }

    fn spatial(metadata: &str) -> Result<SpatialType, ArrowError> {
        serde_json::from_str::<GeoArrowMetadata>(metadata)
            .map_err(|error| ArrowError::JsonError(error.to_string()))?
            .try_into()
    }

    #[test]
    fn the_metadata_of_geoarrow_is_read() -> Result<(), ArrowError> {
        // Test Geometry (no edges) with Spark 4.1 CRS format
        let metadata = r#"{"crs":"OGC:CRS84"}"#;
        let parsed = spatial(metadata)?;
        assert!(matches!(parsed.kind, SpatialKind::Geometry));
        assert_eq!(parsed.srid, 4326);

        // Test Geography (spherical edges) with Spark 4.1 CRS format
        let metadata = r#"{"crs":"OGC:CRS84","edges":"spherical"}"#;
        let parsed = spatial(metadata)?;
        assert!(matches!(parsed.kind, SpatialKind::Geography));
        assert_eq!(parsed.srid, 4326);

        // Test other valid GeoArrow edge types are accepted as Geography
        for edge_type in &["vincenty", "thomas", "andoyer", "karney"] {
            let metadata = format!(r#"{{"crs":"OGC:CRS84","edges":"{edge_type}"}}"#);
            let parsed = spatial(&metadata)?;
            assert!(matches!(parsed.kind, SpatialKind::Geography));
        }

        // Test Web Mercator projection (Geometry, no edges)
        let metadata = r#"{"crs":"EPSG:3857"}"#;
        let parsed = spatial(metadata)?;
        assert_eq!(parsed.srid, 3857);
        assert!(matches!(parsed.kind, SpatialKind::Geometry));

        // Test absent CRS means mixed/unknown SRID
        let metadata = r#"{"edges":"spherical"}"#;
        let parsed = spatial(metadata)?;
        assert_eq!(parsed.srid, -1);

        // Test empty metadata (no CRS, no edges) = Geometry with mixed SRID
        let metadata = r#"{}"#;
        let parsed = spatial(metadata)?;
        assert!(matches!(parsed.kind, SpatialKind::Geometry));
        assert_eq!(parsed.srid, -1);

        // Test PROJJSON CRS (used by GeoPandas, DuckDB, SedonaDB)
        let metadata = r#"{"crs":{"$schema":"https://proj.org/schemas/v0.7/projjson.schema.json","type":"GeographicCRS","name":"WGS 84 (CRS84)","id":{"authority":"OGC","code":"CRS84"}},"edges":"spherical"}"#;
        let parsed = spatial(metadata)?;
        assert!(matches!(parsed.kind, SpatialKind::Geography));
        assert_eq!(parsed.srid, 4326);

        // Test PROJJSON with numeric EPSG code (Geometry)
        let metadata = r#"{"crs":{"type":"GeographicCRS","name":"NAD83","id":{"authority":"EPSG","code":3857}}}"#;
        let parsed = spatial(metadata)?;
        assert!(matches!(parsed.kind, SpatialKind::Geometry));
        assert_eq!(parsed.srid, 3857);

        // Test SRID:0 (unspecified)
        let metadata = r#"{"crs":"SRID:0"}"#;
        let parsed = spatial(metadata)?;
        assert_eq!(parsed.srid, 0);

        // Test error on invalid JSON
        assert!(spatial("invalid").is_err());

        // Test error on unsupported CRS (Spark 4.1 only supports OGC:CRS84, EPSG:3857, SRID:0)
        assert!(spatial(r#"{"crs":"EPSG:32632"}"#).is_err());
        assert!(spatial(r#"{"crs":"EPSG:4326"}"#).is_err());
        assert!(spatial(r#"{"crs":"UNKNOWN:FOO"}"#).is_err());

        // Test error on invalid edges value
        assert!(spatial(r#"{"edges":"planar"}"#).is_err());
        assert!(spatial(r#"{"edges":"invalid"}"#).is_err());

        // Test error on PROJJSON without id member
        assert!(spatial(r#"{"crs":{"type":"GeographicCRS"}}"#).is_err());

        // Test error on PROJJSON with unsupported authority:code
        assert!(
            spatial(r#"{"crs":{"type":"GeographicCRS","id":{"authority":"EPSG","code":32632}}}"#)
                .is_err()
        );

        Ok(())
    }
}
