use datafusion::arrow::datatypes as adt;
use lakeserve_common::geoarrow::spatial::{SpatialKind, SpatialType};
use lakeserve_common::spec;
use lakeserve_common_datafusion::column_metadata::metadata_json;
use lakeserve_common_datafusion::variant::is_variant_storage_field;

use crate::error::{SparkError, SparkResult};
use crate::spark::connect::{DataType, data_type as sdt};

impl TryFrom<adt::Field> for sdt::StructField {
    type Error = SparkError;

    fn try_from(field: adt::Field) -> SparkResult<sdt::StructField> {
        let udt_metadata = field.metadata().get(spec::SPARK_UDT_METADATA_KEY);

        let data_type = if let Some(udt_metadata) = udt_metadata {
            let udt_metadata: spec::SparkUdtMetadata = serde_json::from_str(udt_metadata)?;
            DataType {
                kind: Some(sdt::Kind::Udt(Box::new(sdt::Udt {
                    r#type: "udt".to_string(),
                    jvm_class: udt_metadata.jvm_class,
                    python_class: udt_metadata.python_class,
                    serialized_python_class: udt_metadata.serialized_python_class,
                    sql_type: Some(Box::new(field.data_type().clone().try_into()?)),
                }))),
            }
        } else if let Some(SpatialType { kind, srid }) = SpatialType::of(&field)? {
            let kind = match kind {
                SpatialKind::Geography => sdt::Kind::Geography(sdt::Geography {
                    srid,
                    type_variation_reference: 0,
                }),
                SpatialKind::Geometry => sdt::Kind::Geometry(sdt::Geometry {
                    srid,
                    type_variation_reference: 0,
                }),
            };
            DataType { kind: Some(kind) }
        } else if is_variant_storage_field(&field) {
            DataType {
                kind: Some(sdt::Kind::Variant(sdt::Variant {
                    type_variation_reference: 0,
                })),
            }
        } else if let Some(metadata) = field.metadata().get(spec::SPARK_INTERVAL_METADATA_KEY) {
            let metadata = spec::SparkIntervalMetadata::from_json(metadata)?;
            spark_interval_data_type(field.data_type(), metadata)?
        } else {
            field.data_type().clone().try_into()?
        };
        Ok(sdt::StructField {
            name: field.name().clone(),
            data_type: Some(data_type),
            nullable: field.is_nullable(),
            metadata: metadata_json(&field),
        })
    }
}

fn spark_interval_data_type(
    arrow_type: &adt::DataType,
    metadata: spec::SparkIntervalMetadata,
) -> SparkResult<DataType> {
    let interval_unit = metadata.interval_unit();
    let kind = match metadata {
        spec::SparkIntervalMetadata::YearMonth {
            start_field,
            end_field,
        } if arrow_type == &adt::DataType::Interval(adt::IntervalUnit::YearMonth) => {
            sdt::Kind::YearMonthInterval(sdt::YearMonthInterval {
                start_field: Some(start_field as i32),
                end_field: Some(end_field as i32),
                type_variation_reference: 0,
            })
        }
        spec::SparkIntervalMetadata::DayTime {
            start_field,
            end_field,
        } if arrow_type == &adt::DataType::Duration(adt::TimeUnit::Microsecond) => {
            sdt::Kind::DayTimeInterval(sdt::DayTimeInterval {
                start_field: Some(start_field as i32),
                end_field: Some(end_field as i32),
                type_variation_reference: 0,
            })
        }
        _ => {
            return Err(SparkError::invalid(format!(
                "Spark interval metadata {:?} does not match Arrow type {arrow_type}",
                interval_unit
            )));
        }
    };
    Ok(DataType { kind: Some(kind) })
}

/// Reference: https://github.com/apache/spark/blob/bb17665955ad536d8c81605da9a59fb94b6e0162/sql/api/src/main/scala/org/apache/spark/sql/util/ArrowUtils.scala
impl TryFrom<adt::DataType> for DataType {
    type Error = SparkError;

    fn try_from(data_type: adt::DataType) -> SparkResult<DataType> {
        use sdt::Kind;

        let error =
            |x: &adt::DataType| SparkError::unsupported(format!("cast {x:?} to Spark data type"));
        let kind = match data_type {
            adt::DataType::Null => Kind::Null(sdt::Null::default()),
            adt::DataType::Binary
            | adt::DataType::FixedSizeBinary(_)
            | adt::DataType::LargeBinary
            | adt::DataType::BinaryView => Kind::Binary(sdt::Binary::default()),
            adt::DataType::Boolean => Kind::Boolean(sdt::Boolean::default()),
            // TODO: cast unsigned integer types to signed integer types in the query output,
            //   and return an error if unsigned integer types are found here.
            adt::DataType::UInt8 | adt::DataType::Int8 => Kind::Byte(sdt::Byte::default()),
            adt::DataType::UInt16 | adt::DataType::Int16 => Kind::Short(sdt::Short::default()),
            adt::DataType::UInt32 | adt::DataType::Int32 => Kind::Integer(sdt::Integer::default()),
            adt::DataType::UInt64 | adt::DataType::Int64 => Kind::Long(sdt::Long::default()),
            adt::DataType::Float16 => return Err(error(&data_type)),
            adt::DataType::Float32 => Kind::Float(sdt::Float::default()),
            adt::DataType::Float64 => Kind::Double(sdt::Double::default()),
            adt::DataType::Decimal128(precision, scale)
            | adt::DataType::Decimal256(precision, scale) => Kind::Decimal(sdt::Decimal {
                scale: Some(scale as i32),
                precision: Some(precision as i32),
                type_variation_reference: 0,
            }),
            // FIXME: This mapping might not always be correct due to converting to Arrow data types and back.
            //  For example, this originally may have been a `Kind::Char` or `Kind::VarChar` in Spark.
            //  We retain the original type information in the spec, but it is lost after converting to Arrow.
            adt::DataType::Utf8 | adt::DataType::LargeUtf8 | adt::DataType::Utf8View => {
                Kind::String(sdt::String::default())
            }
            adt::DataType::Date32 => Kind::Date(sdt::Date::default()),
            adt::DataType::Date64 => return Err(error(&data_type)),
            adt::DataType::Timestamp(adt::TimeUnit::Microsecond, None) => {
                Kind::TimestampNtz(sdt::TimestampNtz::default())
            }
            adt::DataType::Timestamp(adt::TimeUnit::Microsecond, Some(_)) => {
                Kind::Timestamp(sdt::Timestamp::default())
            }
            adt::DataType::Timestamp(adt::TimeUnit::Second, _)
            | adt::DataType::Timestamp(adt::TimeUnit::Millisecond, _)
            | adt::DataType::Timestamp(adt::TimeUnit::Nanosecond, _) => {
                return Err(error(&data_type));
            }
            adt::DataType::Time32(adt::TimeUnit::Second) => Kind::Time(sdt::Time {
                precision: Some(0),
                type_variation_reference: 0,
            }),
            adt::DataType::Time32(adt::TimeUnit::Millisecond) => Kind::Time(sdt::Time {
                precision: Some(3),
                type_variation_reference: 0,
            }),
            adt::DataType::Time64(adt::TimeUnit::Microsecond) => Kind::Time(sdt::Time {
                precision: Some(6),
                type_variation_reference: 0,
            }),
            adt::DataType::Time64(adt::TimeUnit::Nanosecond) => return Err(error(&data_type)),
            adt::DataType::Time32(_) | adt::DataType::Time64(_) => return Err(error(&data_type)),
            adt::DataType::Interval(adt::IntervalUnit::MonthDayNano) => {
                Kind::CalendarInterval(sdt::CalendarInterval::default())
            }
            adt::DataType::Interval(adt::IntervalUnit::YearMonth) => {
                Kind::YearMonthInterval(sdt::YearMonthInterval {
                    start_field: None,
                    end_field: None,
                    type_variation_reference: 0,
                })
            }
            adt::DataType::Interval(adt::IntervalUnit::DayTime) => {
                Kind::DayTimeInterval(sdt::DayTimeInterval {
                    start_field: None,
                    end_field: None,
                    type_variation_reference: 0,
                })
            }
            adt::DataType::Duration(adt::TimeUnit::Microsecond) => {
                Kind::DayTimeInterval(sdt::DayTimeInterval {
                    start_field: None,
                    end_field: None,
                    type_variation_reference: 0,
                })
            }
            adt::DataType::Duration(
                adt::TimeUnit::Second | adt::TimeUnit::Millisecond | adt::TimeUnit::Nanosecond,
            ) => return Err(error(&data_type)),
            adt::DataType::List(field)
            | adt::DataType::FixedSizeList(field, _)
            | adt::DataType::LargeList(field)
            | adt::DataType::ListView(field)
            | adt::DataType::LargeListView(field) => {
                let field = sdt::StructField::try_from(field.as_ref().clone())?;
                Kind::Array(Box::new(sdt::Array {
                    element_type: field.data_type.map(Box::new),
                    contains_null: field.nullable,
                    type_variation_reference: 0,
                }))
            }
            adt::DataType::Struct(fields) => Kind::Struct(sdt::Struct {
                fields: fields
                    .into_iter()
                    .map(|f| f.as_ref().clone().try_into())
                    .collect::<SparkResult<Vec<sdt::StructField>>>()?,
                type_variation_reference: 0,
            }),
            adt::DataType::Map(ref field, ref _keys_sorted) => {
                let field = sdt::StructField::try_from(field.as_ref().clone())?;
                let Some(DataType {
                    kind: Some(Kind::Struct(sdt::Struct { fields, .. })),
                }) = field.data_type
                else {
                    return Err(error(&data_type));
                };
                let [key_field, value_field] = fields.as_slice() else {
                    return Err(error(&data_type));
                };
                Kind::Map(Box::new(sdt::Map {
                    key_type: key_field.data_type.clone().map(Box::new),
                    value_type: value_field.data_type.clone().map(Box::new),
                    value_contains_null: value_field.nullable,
                    type_variation_reference: 0,
                }))
            }
            adt::DataType::Union { .. }
            | adt::DataType::Dictionary { .. }
            | adt::DataType::RunEndEncoded(_, _)
            | adt::DataType::Decimal32(_, _)
            | adt::DataType::Decimal64(_, _) => return Err(error(&data_type)),
        };
        Ok(DataType { kind: Some(kind) })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use lakeserve_common::geoarrow::extension::GeoArrowWkbType;

    use super::*;
    use crate::error::SparkResult;

    #[test]
    fn test_geoarrow_field_to_proto_geometry() -> SparkResult<()> {
        // Create an Arrow field with geoarrow.wkb metadata for Geometry
        // Geometry omits "edges" (defaults to planar in GeoArrow)
        let metadata: HashMap<String, String> = [
            (
                arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                GeoArrowWkbType::NAME.to_string(),
            ),
            (
                arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"crs":"OGC:CRS84"}"#.to_string(),
            ),
        ]
        .into_iter()
        .collect();
        let field = adt::Field::new("geom", adt::DataType::Binary, true).with_metadata(metadata);

        let proto_field: sdt::StructField = field.try_into()?;

        assert_eq!(proto_field.name, "geom");
        assert_eq!(
            proto_field.data_type,
            Some(DataType {
                kind: Some(sdt::Kind::Geometry(sdt::Geometry {
                    srid: 4326,
                    type_variation_reference: 0,
                })),
            })
        );

        Ok(())
    }

    #[test]
    fn test_geoarrow_field_to_proto_geography() -> SparkResult<()> {
        // Create an Arrow field with geoarrow.wkb metadata for Geography (spherical)
        let metadata: HashMap<String, String> = [
            (
                arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                GeoArrowWkbType::NAME.to_string(),
            ),
            (
                arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"crs":"OGC:CRS84","edges":"spherical"}"#.to_string(),
            ),
        ]
        .into_iter()
        .collect();
        let field = adt::Field::new("geog", adt::DataType::Binary, true).with_metadata(metadata);

        let proto_field: sdt::StructField = field.try_into()?;

        assert_eq!(proto_field.name, "geog");
        assert_eq!(
            proto_field.data_type,
            Some(DataType {
                kind: Some(sdt::Kind::Geography(sdt::Geography {
                    srid: 4326,
                    type_variation_reference: 0,
                })),
            })
        );

        Ok(())
    }

    #[test]
    fn test_geoarrow_field_mixed_srid() -> SparkResult<()> {
        // Test mixed SRID (-1): CRS and edges are omitted from metadata
        let metadata: HashMap<String, String> = [
            (
                arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                GeoArrowWkbType::NAME.to_string(),
            ),
            (
                arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{}"#.to_string(),
            ),
        ]
        .into_iter()
        .collect();
        let field = adt::Field::new("geom", adt::DataType::Binary, true).with_metadata(metadata);

        let proto_field: sdt::StructField = field.try_into()?;

        assert_eq!(
            proto_field.data_type,
            Some(DataType {
                kind: Some(sdt::Kind::Geometry(sdt::Geometry {
                    srid: -1,
                    type_variation_reference: 0,
                })),
            })
        );

        Ok(())
    }

    #[test]
    fn test_time_arrow_to_proto() -> SparkResult<()> {
        use crate::spark::connect::data_type::{Kind, Time};

        // Time32 Second -> TIME(0)
        let arrow_type = adt::DataType::Time32(adt::TimeUnit::Second);
        assert_eq!(
            DataType::try_from(arrow_type)?,
            DataType {
                kind: Some(Kind::Time(Time {
                    precision: Some(0),
                    type_variation_reference: 0,
                })),
            }
        );

        // Time32 Millisecond -> TIME(3)
        let arrow_type = adt::DataType::Time32(adt::TimeUnit::Millisecond);
        assert_eq!(
            DataType::try_from(arrow_type)?,
            DataType {
                kind: Some(Kind::Time(Time {
                    precision: Some(3),
                    type_variation_reference: 0,
                })),
            }
        );

        // Time64 Microsecond -> TIME(6)
        let arrow_type = adt::DataType::Time64(adt::TimeUnit::Microsecond);
        assert_eq!(
            DataType::try_from(arrow_type)?,
            DataType {
                kind: Some(Kind::Time(Time {
                    precision: Some(6),
                    type_variation_reference: 0,
                })),
            }
        );
        Ok(())
    }

    #[test]
    fn test_time_arrow_to_proto_unsupported() {
        // Invalid Arrow Time32 combinations (only Second and Millisecond are valid)
        let arrow_type = adt::DataType::Time32(adt::TimeUnit::Microsecond);
        assert!(DataType::try_from(arrow_type).is_err());

        let arrow_type = adt::DataType::Time32(adt::TimeUnit::Nanosecond);
        assert!(DataType::try_from(arrow_type).is_err());

        // Invalid Arrow Time64 combinations (only Microsecond and Nanosecond are valid)
        let arrow_type = adt::DataType::Time64(adt::TimeUnit::Second);
        assert!(DataType::try_from(arrow_type).is_err());

        let arrow_type = adt::DataType::Time64(adt::TimeUnit::Millisecond);
        assert!(DataType::try_from(arrow_type).is_err());

        // Time64 Nanosecond - valid Arrow but rejected by Spark (only precision 0, 3, 6 supported)
        let arrow_type = adt::DataType::Time64(adt::TimeUnit::Nanosecond);
        assert!(DataType::try_from(arrow_type).is_err());
    }

    #[test]
    fn test_qualified_interval_field_to_proto() -> SparkResult<()> {
        let interval = spec::SparkIntervalMetadata::DayTime {
            start_field: spec::DayTimeIntervalField::Hour,
            end_field: spec::DayTimeIntervalField::Second,
        };
        let field = adt::Field::new(
            "duration",
            adt::DataType::Duration(adt::TimeUnit::Microsecond),
            false,
        )
        .with_metadata(HashMap::from([(
            spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
            interval.to_json()?,
        )]));

        let proto: sdt::StructField = field.try_into()?;
        assert_eq!(
            proto.data_type,
            Some(DataType {
                kind: Some(sdt::Kind::DayTimeInterval(sdt::DayTimeInterval {
                    start_field: Some(1),
                    end_field: Some(3),
                    type_variation_reference: 0,
                })),
            })
        );
        Ok(())
    }
}
