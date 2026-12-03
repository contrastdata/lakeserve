//! Schema and option handling shared by the JSON, XML and CSV functions.

use std::sync::Arc;

use datafusion::arrow::array::{Array, MapArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{DataFusionError, Result, ScalarValue, plan_err};
use lakeserve_common::spec::{
    self, ARROW_LIST_FIELD_NAME, ARROW_MAP_FIELD_NAME, ARROW_MAP_KEY_FIELD_NAME,
    ARROW_MAP_VALUE_FIELD_NAME,
};
use lakeserve_sql_analyzer::data_type::from_ast_data_type;
use lakeserve_sql_analyzer::parser as lakeserve_parser;

use crate::scalar::datetime::format::DateTimeFormat;

/// The function whose schema argument is converted to an Arrow type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaReader {
    Json,
    Xml,
    Csv,
}

impl SchemaReader {
    fn name(self) -> &'static str {
        match self {
            Self::Json => "from_json",
            Self::Xml => "from_xml",
            Self::Csv => "from_csv",
        }
    }
}

/// The schema argument of `from_json` or `from_csv`, which must be a string literal.
pub(crate) fn schema_literal<'a>(
    scalar_arguments: &[Option<&'a ScalarValue>],
    reader: SchemaReader,
) -> Result<&'a str> {
    let name = reader.name();
    let Some(schema) = scalar_arguments.get(1).copied() else {
        return plan_err!(
            "`{name}` function requires 2 or 3 arguments, got {}",
            scalar_arguments.len()
        );
    };
    match schema {
        Some(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
        ) => Ok(s.as_str()),
        _ => plan_err!("`{name}` function requires the schema argument to be a string literal"),
    }
}

/// Parses a DDL schema that is either a full type (`STRUCT<...>`, `ARRAY<INT>`, `MAP<...>`) or a
/// bare field list such as `a INT, b DOUBLE`, which becomes a struct.
pub(crate) fn parse_ddl_schema(
    schema: &str,
    session_timezone: &str,
    reader: SchemaReader,
) -> Result<DataType> {
    let schema = schema.trim();
    let ast = lakeserve_parser::parse_data_type(schema)
        .or_else(|_| lakeserve_parser::parse_data_type(&format!("STRUCT<{schema}>")))
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse schema '{schema}': {e}")))?;
    let spec_dt = from_ast_data_type(ast)
        .map_err(|e| DataFusionError::Plan(format!("Failed to analyze schema '{schema}': {e}")))?;
    spec_to_arrow_data_type(&spec_dt, session_timezone, reader)
}

/// Converts a type of a schema argument to the Arrow type the reader builds.
///
/// `from_json` and `from_xml` read a day-time interval as a microsecond duration and accept
/// geospatial, variant and user-defined types; `from_csv` keeps `Interval(DayTime)` and rejects
/// those types.
pub(crate) fn spec_to_arrow_data_type(
    dt: &spec::DataType,
    session_timezone: &str,
    reader: SchemaReader,
) -> Result<DataType> {
    use spec::DataType as SDT;

    fn to_time_unit(unit: &spec::TimeUnit) -> TimeUnit {
        match unit {
            spec::TimeUnit::Second => TimeUnit::Second,
            spec::TimeUnit::Millisecond => TimeUnit::Millisecond,
            spec::TimeUnit::Microsecond => TimeUnit::Microsecond,
            spec::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
        }
    }

    let csv = reader == SchemaReader::Csv;
    match dt {
        SDT::Null => Ok(DataType::Null),
        SDT::Boolean => Ok(DataType::Boolean),
        SDT::Int8 => Ok(DataType::Int8),
        SDT::Int16 => Ok(DataType::Int16),
        SDT::Int32 => Ok(DataType::Int32),
        SDT::Int64 => Ok(DataType::Int64),
        SDT::UInt8 => Ok(DataType::UInt8),
        SDT::UInt16 => Ok(DataType::UInt16),
        SDT::UInt32 => Ok(DataType::UInt32),
        SDT::UInt64 => Ok(DataType::UInt64),
        SDT::Float16 => Ok(DataType::Float16),
        SDT::Float32 => Ok(DataType::Float32),
        SDT::Float64 => Ok(DataType::Float64),
        SDT::Binary | SDT::ConfiguredBinary => Ok(DataType::Binary),
        SDT::FixedSizeBinary { size } => Ok(DataType::FixedSizeBinary(*size)),
        SDT::LargeBinary => Ok(DataType::LargeBinary),
        SDT::BinaryView => Ok(DataType::BinaryView),
        SDT::Utf8 | SDT::ConfiguredUtf8 { .. } => Ok(DataType::Utf8),
        SDT::LargeUtf8 => Ok(DataType::LargeUtf8),
        SDT::Utf8View => Ok(DataType::Utf8View),
        SDT::Date32 => Ok(DataType::Date32),
        SDT::Date64 => Ok(DataType::Date64),
        SDT::Timestamp {
            time_unit,
            timestamp_type,
        } => Ok(DataType::Timestamp(
            to_time_unit(time_unit),
            match timestamp_type {
                spec::TimestampType::Configured | spec::TimestampType::WithLocalTimeZone => {
                    Some(Arc::from(session_timezone))
                }
                spec::TimestampType::WithoutTimeZone => None,
            },
        )),
        SDT::Time32 { time_unit: u } => Ok(DataType::Time32(to_time_unit(u))),
        SDT::Time64 { time_unit: u } => Ok(DataType::Time64(to_time_unit(u))),
        SDT::Duration { time_unit: u } => Ok(DataType::Duration(to_time_unit(u))),
        SDT::Interval { interval_unit, .. } => match interval_unit {
            spec::IntervalUnit::YearMonth => Ok(DataType::Interval(IntervalUnit::YearMonth)),
            spec::IntervalUnit::DayTime if csv => Ok(DataType::Interval(IntervalUnit::DayTime)),
            spec::IntervalUnit::DayTime => Ok(DataType::Duration(TimeUnit::Microsecond)),
            spec::IntervalUnit::MonthDayNano => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
        },
        SDT::Decimal128 { precision, scale } => Ok(DataType::Decimal128(*precision, *scale)),
        SDT::Decimal256 { precision, scale } => Ok(DataType::Decimal256(*precision, *scale)),
        SDT::List {
            data_type,
            nullable,
        } => Ok(DataType::List(Arc::new(Field::new(
            ARROW_LIST_FIELD_NAME,
            spec_to_arrow_data_type(data_type.as_ref(), session_timezone, reader)?,
            *nullable,
        )))),
        SDT::FixedSizeList {
            data_type,
            nullable,
            length,
        } => Ok(DataType::FixedSizeList(
            Arc::new(Field::new(
                ARROW_LIST_FIELD_NAME,
                spec_to_arrow_data_type(data_type.as_ref(), session_timezone, reader)?,
                *nullable,
            )),
            *length,
        )),
        SDT::LargeList {
            data_type,
            nullable,
        } => Ok(DataType::LargeList(Arc::new(Field::new(
            ARROW_LIST_FIELD_NAME,
            spec_to_arrow_data_type(data_type.as_ref(), session_timezone, reader)?,
            *nullable,
        )))),
        SDT::Struct { fields } => {
            let mut out: Vec<Arc<Field>> = Vec::with_capacity(fields.len());
            for f in fields.iter() {
                out.push(Arc::new(Field::new(
                    f.name.clone(),
                    spec_to_arrow_data_type(&f.data_type, session_timezone, reader)?,
                    f.nullable,
                )));
            }
            Ok(DataType::Struct(Fields::from(out)))
        }
        SDT::Map {
            key_type,
            value_type,
            value_type_nullable,
            keys_sorted,
        } => {
            let fields = Fields::from(vec![
                Arc::new(Field::new(
                    ARROW_MAP_KEY_FIELD_NAME,
                    spec_to_arrow_data_type(key_type.as_ref(), session_timezone, reader)?,
                    false,
                )),
                Arc::new(Field::new(
                    ARROW_MAP_VALUE_FIELD_NAME,
                    spec_to_arrow_data_type(value_type.as_ref(), session_timezone, reader)?,
                    *value_type_nullable,
                )),
            ]);
            Ok(DataType::Map(
                Arc::new(Field::new(
                    ARROW_MAP_FIELD_NAME,
                    DataType::Struct(fields),
                    false,
                )),
                *keys_sorted,
            ))
        }
        SDT::Geometry { .. } | SDT::Geography { .. } if !csv => Ok(DataType::Binary),
        SDT::Variant if !csv => Ok(DataType::Struct(Fields::from(vec![
            Arc::new(Field::new("metadata", DataType::Binary, false)),
            Arc::new(Field::new("value", DataType::Binary, false)),
        ]))),
        SDT::UserDefined { sql_type, .. } if !csv => {
            spec_to_arrow_data_type(sql_type.as_ref(), session_timezone, reader)
        }
        other => Err(DataFusionError::Plan(format!(
            "Unsupported data type in {} schema: {other:?}",
            reader.name()
        ))),
    }
}

/// Parses a built-in default pattern, which is a valid constant.
#[expect(clippy::expect_used)]
pub(crate) fn default_parsing_format(pattern: &'static str) -> DateTimeFormat {
    DateTimeFormat::for_parsing(pattern).expect("default format should be valid")
}

/// The parsing format given by an option, or `default` when the option is absent.
pub(crate) fn parsing_format_option(
    pattern: Option<&str>,
    default: &'static str,
) -> Result<DateTimeFormat> {
    match pattern {
        Some(pattern) => DateTimeFormat::for_parsing(pattern),
        None => Ok(default_parsing_format(default)),
    }
}

/// Looks up `key` among all entries of an options map, matched exactly; the first match wins.
/// `Some(None)` means the key is present with a NULL value.
pub(crate) fn find_exact_option<'a>(options: &'a MapArray, key: &str) -> Option<Option<&'a str>> {
    let entries = options.entries();
    let keys = entries
        .column_by_name(ARROW_MAP_KEY_FIELD_NAME)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    let index = keys.iter().position(|entry| entry == Some(key))?;
    let values = entries
        .column_by_name(ARROW_MAP_VALUE_FIELD_NAME)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    Some(values.is_valid(index).then(|| values.value(index)))
}

/// Looks up `key` in the first row of an options map, ignoring ASCII case; the first match wins
/// and a NULL value counts as absent.
pub(crate) fn find_option_ignore_case(map: &MapArray, key: &str) -> Option<String> {
    if map.is_empty() {
        return None;
    }
    let entries = map.value(0);
    let keys = entries
        .column_by_name(ARROW_MAP_KEY_FIELD_NAME)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    let values = entries
        .column_by_name(ARROW_MAP_VALUE_FIELD_NAME)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    for i in 0..keys.len() {
        if !keys.is_null(i) && keys.value(i).eq_ignore_ascii_case(key) {
            return if values.is_null(i) {
                None
            } else {
                Some(values.value(i).to_string())
            };
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, StructArray};
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};

    use super::*;

    fn options_map(
        keys: Vec<&str>,
        values: Vec<Option<&str>>,
        offsets: Vec<i32>,
    ) -> Result<MapArray> {
        let fields = Fields::from(vec![
            Field::new(ARROW_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
            Field::new(ARROW_MAP_VALUE_FIELD_NAME, DataType::Utf8, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(StringArray::from(values)),
        ];
        let entries = StructArray::try_new(fields.clone(), columns, None)?;
        Ok(MapArray::try_new(
            Arc::new(Field::new(
                ARROW_MAP_FIELD_NAME,
                DataType::Struct(fields),
                false,
            )),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            None,
            false,
        )?)
    }

    #[test]
    fn exact_option_lookup_reports_null_values() -> Result<()> {
        let map = options_map(
            vec!["mode", "dateFormat", "MODE"],
            vec![Some("a"), None, Some("b")],
            vec![0, 3],
        )?;
        assert_eq!(find_exact_option(&map, "mode"), Some(Some("a")));
        assert_eq!(find_exact_option(&map, "MODE"), Some(Some("b")));
        assert_eq!(find_exact_option(&map, "dateFormat"), Some(None));
        assert_eq!(find_exact_option(&map, "dateformat"), None);
        Ok(())
    }

    #[test]
    fn case_insensitive_option_lookup_reads_the_first_row() -> Result<()> {
        let map = options_map(
            vec!["Mode", "mode", "nullValue", "rowTag"],
            vec![Some("a"), Some("b"), None, Some("r")],
            vec![0, 3, 4],
        )?;
        assert_eq!(find_option_ignore_case(&map, "MODE"), Some("a".to_string()));
        assert_eq!(find_option_ignore_case(&map, "nullvalue"), None);
        assert_eq!(find_option_ignore_case(&map, "rowTag"), None);
        Ok(())
    }

    #[test]
    fn readers_differ_in_day_time_intervals_and_extension_types() -> Result<()> {
        let day_time = spec::DataType::Interval {
            interval_unit: spec::IntervalUnit::DayTime,
            start_field: None,
            end_field: None,
        };
        for reader in [SchemaReader::Json, SchemaReader::Xml] {
            assert_eq!(
                spec_to_arrow_data_type(&day_time, "UTC", reader)?,
                DataType::Duration(TimeUnit::Microsecond)
            );
            assert!(spec_to_arrow_data_type(&spec::DataType::Variant, "UTC", reader).is_ok());
        }
        assert_eq!(
            spec_to_arrow_data_type(&day_time, "UTC", SchemaReader::Csv)?,
            DataType::Interval(IntervalUnit::DayTime)
        );
        let Err(error) =
            spec_to_arrow_data_type(&spec::DataType::Variant, "UTC", SchemaReader::Csv)
        else {
            return plan_err!("from_csv accepted a variant column");
        };
        assert!(
            error
                .to_string()
                .contains("Unsupported data type in from_csv schema: Variant"),
            "{error}"
        );
        Ok(())
    }
}
