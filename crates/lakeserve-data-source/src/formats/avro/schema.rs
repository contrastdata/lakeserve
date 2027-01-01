//! Avro schemas, and the types that Spark has for them.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_avro::schema::AVRO_ENUM_SYMBOLS_METADATA_KEY;
use datafusion::arrow::datatypes::{DataType, Field, Fields, IntervalUnit, Schema, TimeUnit};
use datafusion_common::{DataFusionError, Result, plan_datafusion_err, plan_err};
use lakeserve_common::spec::SPARK_INTERVAL_METADATA_KEY;
use lakeserve_common_datafusion::type_name::{
    spark_field_type_to_string, spark_interval_type, spark_sql_type,
};
use serde_json::{Map, Value, json};

/// The property with which Spark marks the intervals it writes, which Avro has no type for.
const SPARK_TYPE: &str = "spark.sql.catalyst.type";

/// The logical types whose values are not those of the type that stores them.
const LOGICAL_TYPES: [&str; 6] = [
    "date",
    "decimal",
    "timestamp-millis",
    "timestamp-micros",
    "local-timestamp-millis",
    "local-timestamp-micros",
];

const PRIMITIVES: [&str; 8] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];
const COMPLEX: [&str; 5] = ["record", "enum", "fixed", "array", "map"];

/// The names of the fields of a union of several types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnionNames {
    /// `member0`, `member1` and so on.
    Position,
    /// The name of the type after this prefix.
    Type(String),
}

/// What the types of an Avro schema are for.
#[derive(Debug, Clone, Copy)]
enum Purpose<'a> {
    /// The columns that Spark reads.
    Read(&'a UnionNames),
    /// What the encoder takes.
    Write,
}

/// The schema of a file's records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvroSchema(Value);

fn unsupported(what: &str) -> DataFusionError {
    plan_datafusion_err!("Avro schemas with {what} are not supported")
}

/// The field of a schema's object that has to be there.
fn required<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a Value> {
    object
        .get(key)
        .ok_or_else(|| plan_datafusion_err!("an Avro schema lacks `{key}`: {object:?}"))
}

fn required_str<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    required(object, key)?
        .as_str()
        .ok_or_else(|| plan_datafusion_err!("`{key}` of an Avro schema is not a string"))
}

fn is_null(schema: &Value) -> bool {
    match schema {
        Value::String(name) => name == "null",
        Value::Object(object) => object.get("type").is_some_and(is_null),
        _ => false,
    }
}

fn timestamp(unit: TimeUnit, zoned: bool) -> DataType {
    DataType::Timestamp(unit, zoned.then(|| Arc::from("UTC")))
}

/// The named types that are defined so far, by their full names.
struct Types<'a> {
    purpose: Purpose<'a>,
    /// None while the fields of a record are resolved, which refer to it only in a recursion.
    named: HashMap<String, Option<Field>>,
}

impl AvroSchema {
    /// Reads the JSON of a schema, which must be a record.
    pub fn parse(json: &str) -> Result<Self> {
        let schema = serde_json::from_str::<Value>(json)
            .map_err(|error| plan_datafusion_err!("malformed Avro schema: {error}"))?;
        let object = schema.as_object();
        match object.and_then(|object| object.get("type")?.as_str()) {
            Some("record") => Ok(Self(schema)),
            _ => plan_err!("Avro schema cannot be converted to a Spark SQL StructType: {schema}"),
        }
    }

    pub fn json(&self) -> String {
        self.0.to_string()
    }

    /// The names of the record's fields.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        let fields = self.0.get("fields").and_then(Value::as_array);
        let fields = fields.into_iter().flatten();
        fields.map(|field| {
            field
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
        })
    }

    /// The columns that Spark has for the fields of the record. As in every file it reads, all may
    /// be NULL.
    pub fn columns(&self, unions: &UnionNames) -> Result<Schema> {
        self.fields(Purpose::Read(unions))
    }

    /// The columns that the encoder takes.
    pub fn encoder_columns(&self) -> Result<Schema> {
        self.fields(Purpose::Write)
    }

    fn fields(&self, purpose: Purpose) -> Result<Schema> {
        let mut types = Types {
            purpose,
            named: HashMap::new(),
        };
        match types.field("", &self.0, "")?.data_type() {
            DataType::Struct(fields) => Ok(Schema::new(fields.clone())),
            _ => plan_err!("an Avro file must have records"),
        }
    }

    /// Whether a type may be defined in one field and used in another, so that a reader needs both.
    pub fn shares_types(&self) -> bool {
        fn refers(schema: &Value) -> bool {
            match schema {
                Value::String(name) => !PRIMITIVES.contains(&name.as_str()),
                Value::Array(members) => members.iter().any(refers),
                Value::Object(object) => {
                    let fields = object.get("fields").and_then(Value::as_array);
                    let of = object.get("type");
                    let inner = ["items", "values"].map(|key| object.get(key));
                    let of = of.filter(|of| !of.as_str().is_some_and(|of| COMPLEX.contains(&of)));
                    let fields = fields
                        .into_iter()
                        .flatten()
                        .filter_map(|field| field.get("type"));
                    fields
                        .chain(of)
                        .chain(inner.into_iter().flatten())
                        .any(refers)
                }
                _ => false,
            }
        }
        refers(&self.0)
    }

    /// A schema of the same bytes without the logical types that Spark reads as the types that
    /// store them, or in a way of its own.
    pub fn stored(&self) -> Self {
        let mut schema = self.0.clone();
        keep_logical_types(&mut schema);
        Self(schema)
    }
}

fn keep_logical_types(schema: &mut Value) {
    match schema {
        Value::Array(items) => items.iter_mut().for_each(keep_logical_types),
        Value::Object(object) => {
            let logical = object.get("logicalType").and_then(Value::as_str);
            if logical.is_some_and(|logical| !LOGICAL_TYPES.contains(&logical)) {
                object.remove("logicalType");
            }
            object.remove("arrowTimeUnit");
            for key in ["type", "items", "values"] {
                if let Some(inner) = object.get_mut(key) {
                    keep_logical_types(inner);
                }
            }
            if let Some(Value::Array(fields)) = object.get_mut("fields") {
                fields.iter_mut().for_each(keep_logical_types);
            }
        }
        _ => {}
    }
}

impl Types<'_> {
    fn nullable(&self, nullable: bool) -> bool {
        nullable || matches!(self.purpose, Purpose::Read(_))
    }

    /// The field `name` of the type `schema`, in the namespace of the type around it.
    fn field(&mut self, name: &str, schema: &Value, namespace: &str) -> Result<Field> {
        match schema {
            Value::String(of) => self.named_type(name, of, namespace),
            Value::Array(members) => self.union(name, members, namespace),
            Value::Object(object) => self.complex(name, object, namespace),
            _ => plan_err!("malformed Avro schema: {schema}"),
        }
    }

    fn named_type(&self, name: &str, of: &str, namespace: &str) -> Result<Field> {
        let data_type = match of {
            "null" => DataType::Null,
            "boolean" => DataType::Boolean,
            "int" => DataType::Int32,
            "long" => DataType::Int64,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "bytes" => DataType::Binary,
            "string" => DataType::Utf8,
            of => {
                let qualified = format!("{namespace}.{of}");
                let found = self.named.get(&qualified).or_else(|| self.named.get(of));
                return match found {
                    Some(Some(field)) => Ok(field.clone().with_name(name)),
                    Some(None) => plan_err!(
                        "Found recursive reference in Avro schema, which can not be processed: \
                         `{of}`"
                    ),
                    None => plan_err!("unknown type in an Avro schema: `{of}`"),
                };
            }
        };
        let nullable = self.nullable(data_type == DataType::Null);
        Ok(Field::new(name, data_type, nullable))
    }

    fn union(&mut self, name: &str, members: &[Value], namespace: &str) -> Result<Field> {
        let others = members.iter().filter(|member| !is_null(member));
        let others = others.collect::<Vec<_>>();
        let has_null = others.len() < members.len();
        let nullable = self.nullable(has_null);
        if let [other] = others.as_slice() {
            // The encoder has an index for every union, but knows only those with NULL.
            if matches!(self.purpose, Purpose::Write) && members.len() == 1 {
                return Err(unsupported("unions of one type"));
            }
            return Ok(self.field(name, other, namespace)?.with_nullable(nullable));
        }
        let Purpose::Read(unions) = self.purpose else {
            return Err(unsupported("unions of several types"));
        };
        let fields = others.iter().enumerate().map(|(index, member)| {
            let name = match unions {
                UnionNames::Position => format!("member{index}"),
                UnionNames::Type(prefix) => format!("{prefix}{}", type_name(member)),
            };
            Ok(self.field(&name, member, namespace)?.with_nullable(true))
        });
        let fields = fields.collect::<Result<Vec<_>>>()?;
        let types = fields.iter().map(Field::data_type).collect::<Vec<_>>();
        let data_type = match types.as_slice() {
            [] => DataType::Null,
            [DataType::Int32, DataType::Int64] | [DataType::Int64, DataType::Int32] => {
                DataType::Int64
            }
            [DataType::Float32, DataType::Float64] | [DataType::Float64, DataType::Float32] => {
                DataType::Float64
            }
            _ => DataType::Struct(fields.into()),
        };
        Ok(Field::new(name, data_type, nullable))
    }

    fn complex(
        &mut self,
        name: &str,
        object: &Map<String, Value>,
        namespace: &str,
    ) -> Result<Field> {
        let Value::String(of) = required(object, "type")? else {
            return self.field(name, required(object, "type")?, namespace);
        };
        let logical = object.get("logicalType").and_then(Value::as_str);
        let data_type = match of.as_str() {
            "array" => {
                let item = self.field("item", required(object, "items")?, namespace)?;
                DataType::List(Arc::new(item))
            }
            "map" => {
                let key = Field::new("key", DataType::Utf8, false);
                let value = self.field("value", required(object, "values")?, namespace)?;
                let entries = DataType::Struct(Fields::from(vec![key, value]));
                DataType::Map(Arc::new(Field::new("entries", entries, false)), false)
            }
            "record" | "enum" | "fixed" => {
                return self.definition(name, of, object, namespace);
            }
            stored => match (stored, logical) {
                ("int", Some("date")) => DataType::Date32,
                ("long", Some("timestamp-millis")) => timestamp(TimeUnit::Microsecond, true),
                ("long", Some("timestamp-micros")) => timestamp(TimeUnit::Microsecond, true),
                ("long", Some("local-timestamp-millis")) => timestamp(TimeUnit::Microsecond, false),
                ("long", Some("local-timestamp-micros")) => timestamp(TimeUnit::Microsecond, false),
                ("bytes", Some("decimal")) => decimal(object)?,
                ("int" | "long", _) if let Some(interval) = self.interval(name, object) => {
                    return interval;
                }
                _ => return self.named_type(name, stored, namespace),
            },
        };
        Ok(Field::new(name, data_type, self.nullable(false)))
    }

    /// The interval that Spark stored as a number.
    fn interval(&self, name: &str, object: &Map<String, Value>) -> Option<Result<Field>> {
        let units = spark_interval_type(object.get(SPARK_TYPE)?.as_str()?)?;
        if matches!(self.purpose, Purpose::Write) {
            return None;
        }
        let data_type = match object.get("type")?.as_str()? {
            "int" => DataType::Interval(IntervalUnit::YearMonth),
            _ => DataType::Duration(TimeUnit::Microsecond),
        };
        let units = serde_json::to_string(&units)
            .map_err(|error| plan_datafusion_err!("invalid interval units: {error}"));
        Some(units.map(|units| {
            let metadata = HashMap::from([(SPARK_INTERVAL_METADATA_KEY.to_string(), units)]);
            Field::new(name, data_type, true).with_metadata(metadata)
        }))
    }

    /// A type with a name, which the types after it may refer to.
    fn definition(
        &mut self,
        name: &str,
        of: &str,
        object: &Map<String, Value>,
        namespace: &str,
    ) -> Result<Field> {
        let own = required_str(object, "name")?;
        let (namespace, full) = match own.rsplit_once('.') {
            Some((namespace, _)) => (namespace, own.to_string()),
            None => {
                let given = object.get("namespace").and_then(Value::as_str);
                let namespace = given.unwrap_or(namespace);
                (namespace, format!("{namespace}.{own}"))
            }
        };
        let writes = matches!(self.purpose, Purpose::Write);
        let data_type = match of {
            "record" => {
                self.named.insert(full.clone(), None);
                let fields = required(object, "fields")?.as_array();
                let fields = fields.into_iter().flatten().map(|field| {
                    let field = field.as_object();
                    let field =
                        field.ok_or_else(|| plan_datafusion_err!("malformed Avro field"))?;
                    self.field(
                        required_str(field, "name")?,
                        required(field, "type")?,
                        namespace,
                    )
                });
                DataType::Struct(fields.collect::<Result<Vec<_>>>()?.into())
            }
            "enum" if writes => {
                let symbols = required(object, "symbols")?.to_string();
                let symbols = (AVRO_ENUM_SYMBOLS_METADATA_KEY.to_string(), symbols);
                let keys = Box::new(DataType::Int32);
                let data_type = DataType::Dictionary(keys, Box::new(DataType::Utf8));
                let field = Field::new(name, data_type, false);
                let field = field.with_metadata(HashMap::from([symbols]));
                self.named.insert(full, Some(field.clone()));
                return Ok(field);
            }
            "enum" => DataType::Utf8,
            _ => match object.get("logicalType").and_then(Value::as_str) {
                Some("decimal") => decimal(object)?,
                Some(logical) if writes => {
                    return Err(unsupported(&format!("fixed values of the type {logical}")));
                }
                _ if writes => {
                    let size = required(object, "size")?.as_i64();
                    let size = size.and_then(|size| i32::try_from(size).ok());
                    let size = size.ok_or_else(|| plan_datafusion_err!("invalid Avro size"))?;
                    DataType::FixedSizeBinary(size)
                }
                _ => DataType::Binary,
            },
        };
        let field = Field::new(name, data_type, self.nullable(false));
        self.named.insert(full, Some(field.clone()));
        Ok(field)
    }
}

/// The name of a type as it goes into that of a union's field.
fn type_name(schema: &Value) -> String {
    let name = match schema {
        Value::String(name) => name.as_str(),
        Value::Object(object) => {
            let named = object.get("name").and_then(Value::as_str);
            let of = object.get("type");
            match named.or_else(|| of.and_then(Value::as_str)) {
                Some(name) => name,
                None => return of.map(type_name).unwrap_or_default(),
            }
        }
        _ => "union",
    };
    name.rsplit('.').next().unwrap_or(name).to_lowercase()
}

fn decimal(object: &Map<String, Value>) -> Result<DataType> {
    let number = |key: &str| object.get(key).and_then(Value::as_u64);
    let precision = number("precision").unwrap_or_default();
    let scale = number("scale").unwrap_or_default();
    match (u8::try_from(precision), i8::try_from(scale)) {
        (Ok(precision @ 1..=38), Ok(scale))
            if u64::from(precision) >= scale.unsigned_abs().into() =>
        {
            Ok(DataType::Decimal128(precision, scale))
        }
        _ => plan_err!("DECIMAL({precision},{scale}) of an Avro schema is out of range"),
    }
}

/// The bytes that the unscaled value of a DECIMAL takes at most.
fn decimal_size(precision: u8) -> usize {
    let fits = |size: &usize| {
        let largest = 2f64.powi(8 * i32::try_from(*size).unwrap_or(16) - 1) - 1.0;
        (largest.log10().floor() as u32) >= u32::from(precision)
    };
    (1..=16).find(fits).unwrap_or(16)
}

/// The schema that Spark writes for `columns`, as a record of a name in a namespace.
pub fn schema_of(columns: &Schema, name: &str, namespace: &str) -> Result<AvroSchema> {
    record(columns.fields(), name, namespace).map(AvroSchema)
}

/// Whether Avro allows `name` for a field.
fn is_valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn record(fields: &Fields, name: &str, namespace: &str) -> Result<Value> {
    let inner = match namespace {
        "" => name.to_string(),
        namespace => format!("{namespace}.{name}"),
    };
    let fields = fields.iter().map(|field| {
        let name = field.name();
        if !is_valid_name(name) {
            return plan_err!(
                "[INVALID_COLUMN_NAME_AS_PATH] The datasource AvroFileFormat cannot save the \
                 column `{name}` because its name contains some characters that are not allowed in \
                 file paths. Please, use an alias to rename it."
            );
        }
        Ok(json!({"name": name, "type": avro_type(field, name, &inner)?}))
    });
    let fields = fields.collect::<Result<Vec<_>>>()?;
    let mut record = json!({"type": "record", "name": name});
    if !namespace.is_empty() {
        record["namespace"] = namespace.into();
    }
    record["fields"] = fields.into();
    Ok(record)
}

/// The type of a column, whose name the types in it take.
fn avro_type(field: &Field, name: &str, namespace: &str) -> Result<Value> {
    use DataType::*;
    let interval = |stored: &str| -> Result<Value> {
        Ok(json!({"type": stored, SPARK_TYPE: spark_field_type_to_string(field)?}))
    };
    let avro = match field.data_type() {
        Null => return Ok("null".into()),
        Boolean => "boolean".into(),
        Int8 | Int16 | Int32 => "int".into(),
        Int64 => "long".into(),
        Float32 => "float".into(),
        Float64 => "double".into(),
        Utf8 | LargeUtf8 | Utf8View => "string".into(),
        Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => "bytes".into(),
        Date32 => json!({"type": "int", "logicalType": "date"}),
        Timestamp(_, Some(_)) => json!({"type": "long", "logicalType": "timestamp-micros"}),
        Timestamp(_, None) => json!({"type": "long", "logicalType": "local-timestamp-micros"}),
        Interval(IntervalUnit::YearMonth) => interval("int")?,
        Duration(_) => interval("long")?,
        Decimal128(precision, scale) => json!({
            "type": "fixed",
            "name": "fixed",
            "namespace": format!("{namespace}.{name}"),
            "size": decimal_size(*precision),
            "logicalType": "decimal",
            "precision": precision,
            "scale": scale,
        }),
        List(item) | LargeList(item) | FixedSizeList(item, _) => {
            json!({"type": "array", "items": avro_type(item, name, namespace)?})
        }
        Map(entries, _)
            if let Struct(fields) = entries.data_type()
                && let [key, value] = fields.as_ref()
                && matches!(key.data_type(), Utf8 | LargeUtf8 | Utf8View) =>
        {
            json!({"type": "map", "values": avro_type(value, name, namespace)?})
        }
        Struct(fields) if spark_sql_type(field) != "VARIANT" => record(fields, name, namespace)?,
        _ => {
            return plan_err!(
                "[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The Avro datasource doesn't support the \
                 column `{name}` of the type \"{}\".",
                spark_sql_type(field)
            );
        }
    };
    Ok(match field.is_nullable() {
        true => json!([avro, "null"]),
        false => avro,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_take_the_bytes_that_spark_gives_them() {
        let sizes = [
            (1, 1),
            (2, 1),
            (3, 2),
            (4, 2),
            (5, 3),
            (9, 4),
            (18, 8),
            (38, 16),
        ];
        for (precision, size) in sizes {
            assert_eq!(decimal_size(precision), size, "{precision}");
        }
    }
}
