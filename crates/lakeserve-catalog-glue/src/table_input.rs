//! The Glue definition of an Iceberg table, as Iceberg's `GlueCatalog` writes it: the
//! metadata pointer in the table parameters and the schema as Hive columns, so that engines
//! that only read Glue (Athena, Glue jobs) see the columns.

use std::collections::{HashMap, HashSet};

use lakeserve_iceberg::spec::{NestedField, PrimitiveType, TableMetadata, Type};

use crate::client::{Column, StorageDescriptor, Table, TableInput};

pub const TABLE_TYPE_KEY: &str = "table_type";
pub const ICEBERG_TABLE_TYPE: &str = "ICEBERG";
pub const METADATA_LOCATION_KEY: &str = "metadata_location";
pub const PREVIOUS_METADATA_LOCATION_KEY: &str = "previous_metadata_location";
const EXTERNAL_TABLE: &str = "EXTERNAL_TABLE";
const COMMENT_PROPERTY: &str = "comment";
const FIELD_ID: &str = "iceberg.field.id";
const FIELD_OPTIONAL: &str = "iceberg.field.optional";
const FIELD_CURRENT: &str = "iceberg.field.current";

/// Whether a Glue table is an Iceberg table.
pub fn is_iceberg(table: &Table) -> bool {
    table
        .parameters
        .get(TABLE_TYPE_KEY)
        .is_some_and(|t| t.eq_ignore_ascii_case(ICEBERG_TABLE_TYPE))
}

pub fn metadata_location(table: &Table) -> Option<&str> {
    table
        .parameters
        .get(METADATA_LOCATION_KEY)
        .map(String::as_str)
}

/// The Glue definition of `name` whose current metadata file is `metadata_location`.
/// `existing` keeps the parameters other tools set on the table.
pub fn table_input(
    name: &str,
    metadata: &TableMetadata,
    metadata_location: &str,
    previous_metadata_location: Option<&str>,
    existing: Option<&Table>,
) -> TableInput {
    let mut parameters = existing
        .map(|table| table.parameters.clone())
        .unwrap_or_default();
    parameters.insert(TABLE_TYPE_KEY.to_string(), ICEBERG_TABLE_TYPE.to_string());
    parameters.insert(
        METADATA_LOCATION_KEY.to_string(),
        metadata_location.to_string(),
    );
    match previous_metadata_location {
        Some(previous) => {
            parameters.insert(
                PREVIOUS_METADATA_LOCATION_KEY.to_string(),
                previous.to_string(),
            );
        }
        None => {
            parameters.remove(PREVIOUS_METADATA_LOCATION_KEY);
        }
    }
    TableInput {
        name: name.to_string(),
        description: metadata.properties.get(COMMENT_PROPERTY).cloned(),
        table_type: Some(EXTERNAL_TABLE.to_string()),
        parameters,
        storage_descriptor: Some(StorageDescriptor {
            location: Some(metadata.location.clone()),
            columns: columns(metadata),
        }),
    }
}

/// The input that recreates `table` as it is, under another name.
pub fn renamed_input(table: &Table, name: &str) -> TableInput {
    TableInput {
        name: name.to_string(),
        description: table.description.clone(),
        table_type: table.table_type.clone(),
        parameters: table.parameters.clone(),
        storage_descriptor: table.storage_descriptor.clone(),
    }
}

/// The current schema's columns, then the columns of earlier schemas that it dropped,
/// marked as not current.
fn columns(metadata: &TableMetadata) -> Vec<Column> {
    let current_id = metadata.current_schema_id;
    let mut seen = HashSet::new();
    let mut columns = Vec::new();
    let current = metadata
        .schemas
        .iter()
        .find(|schema| schema.schema_id() == current_id);
    if let Some(schema) = current {
        for field in schema.as_struct().fields() {
            seen.insert(field.name.to_lowercase());
            columns.push(column(field, true));
        }
    }
    for schema in metadata.schemas.iter().rev() {
        if schema.schema_id() == current_id {
            continue;
        }
        for field in schema.as_struct().fields() {
            if seen.insert(field.name.to_lowercase()) {
                columns.push(column(field, false));
            }
        }
    }
    columns
}

fn column(field: &NestedField, current: bool) -> Column {
    Column {
        name: field.name.clone(),
        data_type: hive_type(&field.field_type),
        comment: field.doc.clone(),
        parameters: HashMap::from([
            (FIELD_ID.to_string(), field.id.to_string()),
            (FIELD_OPTIONAL.to_string(), (!field.required).to_string()),
            (FIELD_CURRENT.to_string(), current.to_string()),
        ]),
    }
}

/// The Hive type string Iceberg's Glue catalog records for a type.
pub fn hive_type(data_type: &Type) -> String {
    match data_type {
        Type::Primitive(primitive) => match primitive {
            PrimitiveType::Unknown => "void".to_string(),
            PrimitiveType::Boolean => "boolean".to_string(),
            PrimitiveType::Int => "int".to_string(),
            PrimitiveType::Long => "bigint".to_string(),
            PrimitiveType::Float => "float".to_string(),
            PrimitiveType::Double => "double".to_string(),
            PrimitiveType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            PrimitiveType::Date => "date".to_string(),
            PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs => "timestamp".to_string(),
            PrimitiveType::Time | PrimitiveType::String | PrimitiveType::Uuid => {
                "string".to_string()
            }
            PrimitiveType::Fixed(_)
            | PrimitiveType::Binary
            | PrimitiveType::Geometry { .. }
            | PrimitiveType::Geography { .. } => "binary".to_string(),
            PrimitiveType::Variant => "variant".to_string(),
        },
        Type::Struct(fields) => format!(
            "struct<{}>",
            fields
                .fields()
                .iter()
                .map(|f| format!("{}:{}", f.name, hive_type(&f.field_type)))
                .collect::<Vec<_>>()
                .join(",")
        ),
        Type::List(list) => format!("array<{}>", hive_type(&list.element_field.field_type)),
        Type::Map(map) => format!(
            "map<{},{}>",
            hive_type(&map.key_field.field_type),
            hive_type(&map.value_field.field_type)
        ),
    }
}
