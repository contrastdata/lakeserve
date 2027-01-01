//! Types and schemas that are given as a text: in SQL, or as the JSON that Spark writes.
//! Reference: org.apache.spark.sql.types.DataType#parseDataType

use lakeserve_common::error_condition::condition_message;
use lakeserve_common::spec;
use lakeserve_common::stack::deeper;
use serde_json::{Map, Value};

use crate::data_type::from_ast_data_type;
use crate::error::{SqlError, SqlResult};
use crate::parser::parse_data_type;

/// The type that `text` names: a type of SQL such as `ARRAY<INT>`, the columns of a struct such as
/// `a INT, b STRING`, or Spark's JSON of a type.
pub fn parse_schema(text: &str) -> SqlResult<spec::DataType> {
    let text = text.trim();
    if text.is_empty() {
        let message = condition_message("PARSE_EMPTY_STATEMENT", &[]);
        return Err(SqlError::SqlParserError(message));
    }
    if text.starts_with(['{', '"']) {
        return parse_json_data_type(text);
    }
    // Only a text that does not parse as a type is tried as columns: one that parses but names a
    // type that is not supported, such as `time(8)`, fails with its own error.
    match parse_data_type(text) {
        Ok(data_type) => from_ast_data_type(data_type),
        Err(_) => parse_data_type(&format!("struct<{text}>")).and_then(from_ast_data_type),
    }
}

/// The type that the JSON of Spark's `DataType.json` is of.
pub fn parse_json_data_type(text: &str) -> SqlResult<spec::DataType> {
    let value = serde_json::from_str(text).map_err(|_| invalid(text))?;
    from_json(&value)
}

fn invalid(json: impl ToString) -> SqlError {
    let parameters = [("invalidType", json.to_string())];
    let parameters = parameters.each_ref().map(|(name, json)| (*name, &**json));
    SqlError::analysis(condition_message("INVALID_JSON_DATA_TYPE", &parameters))
}

fn from_json(value: &Value) -> SqlResult<spec::DataType> {
    deeper(|| match value {
        Value::String(name) => named(name).ok_or_else(|| invalid(value))?,
        Value::Object(object) => match object.get("type").and_then(Value::as_str) {
            Some(kind) => nested(kind, object).ok_or_else(|| invalid(value))?,
            None => Err(invalid(value)),
        },
        _ => Err(invalid(value)),
    })
}

/// The type with a name that is not that of a type with parts.
fn named(name: &str) -> Option<SqlResult<spec::DataType>> {
    Some(Ok(match name {
        "null" | "void" => spec::DataType::Null,
        // The names in JSON do not depend on the configuration.
        "timestamp" => spec::DataType::Timestamp {
            time_unit: spec::TimeUnit::Microsecond,
            timestamp_type: spec::TimestampType::WithLocalTimeZone,
        },
        _ => {
            // SQL does not name the algorithm of a geography, of which there is one.
            let name = name
                .replace(", spherical)", ")")
                .replace(",spherical)", ")");
            return Some(from_ast_data_type(parse_data_type(&name).ok()?));
        }
    }))
}

/// The type with parts, which are in `object`, or `None` if it lacks one.
fn nested(kind: &str, object: &Map<String, Value>) -> Option<SqlResult<spec::DataType>> {
    let part = |name| object.get(name).map(|part| from_json(part).map(Box::new));
    let flag = |name| object.get(name).and_then(Value::as_bool).unwrap_or(true);
    let text = |name| object.get(name).and_then(Value::as_str).map(str::to_string);
    Some(match kind {
        "struct" => {
            let fields = object.get("fields")?.as_array()?.iter().map(field);
            let fields = fields.collect::<SqlResult<Vec<_>>>();
            fields.map(|fields| spec::DataType::Struct {
                fields: fields.into(),
            })
        }
        "array" => part("elementType")?.map(|data_type| spec::DataType::List {
            data_type,
            nullable: flag("containsNull"),
        }),
        "map" => {
            let (key, value) = (part("keyType")?, part("valueType")?);
            key.and_then(|key_type| {
                Ok(spec::DataType::Map {
                    key_type,
                    value_type: value?,
                    value_type_nullable: flag("valueContainsNull"),
                    keys_sorted: false,
                })
            })
        }
        "udt" => part("sqlType")?.map(|sql_type| spec::DataType::UserDefined {
            jvm_class: text("class"),
            python_class: text("pyClass"),
            serialized_python_class: text("serializedClass"),
            sql_type,
        }),
        name => named(name)?,
    })
}

fn field(value: &Value) -> SqlResult<spec::Field> {
    let (Some(name), Some(data_type)) = (value["name"].as_str(), value.get("type")) else {
        return Err(invalid(value));
    };
    let metadata = value.get("metadata").and_then(Value::as_object);
    if let Some(collations) = metadata.and_then(|metadata| metadata.get("__COLLATIONS")) {
        return Err(SqlError::unsupported(format!(
            "collations {collations} of the column {name}: only UTF8_BINARY is supported"
        )));
    }
    let metadata = metadata.filter(|metadata| !metadata.is_empty());
    let metadata = metadata.map(|metadata| {
        let metadata = Value::Object(metadata.clone()).to_string();
        (spec::SPARK_METADATA_JSON_KEY.to_string(), metadata)
    });
    Ok(spec::Field {
        name: name.to_string(),
        data_type: from_json(data_type)?,
        nullable: value["nullable"].as_bool().unwrap_or(true),
        metadata: metadata.into_iter().collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected texts are those of Spark's `toDDL`.
    #[test]
    fn schemas_in_json_are_written_in_sql() -> SqlResult<()> {
        for (json, expected) in [
            (r#""null""#, "VOID"),
            (r#""void""#, "VOID"),
            (r#""string""#, "STRING"),
            (r#""char(10)""#, "CHAR(10)"),
            (r#""varchar(20)""#, "VARCHAR(20)"),
            (r#""binary""#, "BINARY"),
            (r#""boolean""#, "BOOLEAN"),
            (r#""decimal""#, "DECIMAL(10,0)"),
            (r#""decimal(10, 2)""#, "DECIMAL(10,2)"),
            (r#""float""#, "FLOAT"),
            (r#""double""#, "DOUBLE"),
            (r#""byte""#, "TINYINT"),
            (r#""short""#, "SMALLINT"),
            (r#""integer""#, "INT"),
            (r#""long""#, "BIGINT"),
            (r#""date""#, "DATE"),
            (r#""timestamp""#, "TIMESTAMP"),
            (r#""timestamp_ltz""#, "TIMESTAMP"),
            (r#""timestamp_ntz""#, "TIMESTAMP_NTZ"),
            (r#""interval""#, "INTERVAL"),
            (r#""interval day""#, "INTERVAL DAY"),
            (r#""interval day to second""#, "INTERVAL DAY TO SECOND"),
            (r#""interval hour to minute""#, "INTERVAL HOUR TO MINUTE"),
            (r#""interval year""#, "INTERVAL YEAR"),
            (r#""interval year to month""#, "INTERVAL YEAR TO MONTH"),
            (r#""time""#, "TIME(6)"),
            (r#""time(3)""#, "TIME(3)"),
            (r#""variant""#, "VARIANT"),
            (r#""geometry(3857)""#, "GEOMETRY(3857)"),
            (r#""geometry(ANY)""#, "GEOMETRY(ANY)"),
            (r#""geography(4326, spherical)""#, "GEOGRAPHY(4326)"),
            (r#""geography(ANY, spherical)""#, "GEOGRAPHY(ANY)"),
            (
                r#"{"type":"array","elementType":"short","containsNull":false}"#,
                "ARRAY<SMALLINT>",
            ),
            (
                r#"{"type":"map","keyType":"string","valueType":{"type":"struct","fields":[
                    {"name":"x","type":"integer","nullable":false,"metadata":{}},
                    {"name":"y z","type":"date","nullable":true}]},"valueContainsNull":true}"#,
                "MAP<STRING, STRUCT<x: INT NOT NULL, `y z`: DATE>>",
            ),
            (
                r#"{"type":"struct","fields":[
                    {"name":"select","type":"integer","nullable":true,
                     "metadata":{"comment":"it's","n":{"a":1}}},
                    {"name":"a`b","type":"long","nullable":false,"metadata":{}},
                    {"name":"1a","type":"void","nullable":true,"metadata":{}},
                    {"name":"é","type":{"type":"udt","class":"c","pyClass":null,
                     "sqlType":"double"},"nullable":true,"metadata":{}}]}"#,
                "select INT COMMENT 'it\\'s',`a``b` BIGINT NOT NULL,`1a` VOID,`é` USERDEFINED",
            ),
            (r#"{"type":"struct","fields":[]}"#, ""),
        ] {
            assert_eq!(parse_schema(json)?.to_ddl(), expected, "{json}");
        }
        for json in [
            "{",
            "{}",
            r#""foo""#,
            r#"{"type":"foo"}"#,
            r#"{"type":"struct"}"#,
            r#"{"type":"struct","fields":[{"name":"a"}]}"#,
            r#"{"type":"array","containsNull":true}"#,
            r#"{"type":"array","elementType":1}"#,
        ] {
            let error = parse_schema(json).err().map(|error| error.to_string());
            let error = error.unwrap_or_default();
            assert!(
                error.contains("[INVALID_JSON_DATA_TYPE]"),
                "{json}: {error}"
            );
        }
        let collated = r#"{"type":"struct","fields":[{"name":"a","type":"string",
            "metadata":{"__COLLATIONS":{"a":"icu.UNICODE_CI"}}}]}"#;
        let error = parse_schema(collated).err().map(|error| error.to_string());
        assert!(error.is_some_and(|error| error.contains("UNICODE_CI")));
        Ok(())
    }

    #[test]
    fn schemas_are_types_or_columns() -> SqlResult<()> {
        for (text, expected) in [
            ("int", "INT"),
            (" array<int > ", "ARRAY<INT>"),
            ("struct<a:int, c:double >", "a INT,c DOUBLE"),
            (
                "a: int, `b c` char( 3 ) not null",
                "a INT,`b c` CHAR(3) NOT NULL",
            ),
            (
                "a INT COMMENT 'x', b VARIANT",
                "a INT COMMENT 'x',b VARIANT",
            ),
            ("from string, order int", "from STRING,order INT"),
            ("struct<>", ""),
        ] {
            assert_eq!(parse_schema(text)?.to_ddl(), expected, "{text}");
        }
        assert!(
            parse_schema(" ").is_err_and(|e| e.to_string().contains("[PARSE_EMPTY_STATEMENT]"))
        );
        Ok(())
    }
}
