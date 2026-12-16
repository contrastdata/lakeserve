use std::collections::HashMap;

use datafusion::common::{DataFusionError, Result, plan_err};
use lakeserve_common_datafusion::catalog::managed::{
    PREVIOUS_METADATA_LOCATION_KEY, is_metadata_location_key,
};
use lakeserve_source::lakesource::IndexOperation;

use crate::equality_index::{
    Analyzer, INDEX_PREFIX, IndexConfig, configured_columns, index_property,
};
use crate::spec::catalog::TableUpdate;
use crate::spec::{FormatVersion, Schema, TableMetadata};

/// Rejects writes to a table that sets `write.wap.enabled=true`. Iceberg stages such a write
/// when the session sets `spark.wap.id` and publishes it otherwise; Lakeserve neither stages
/// writes nor reads that setting, so it rejects both rather than publish a write Iceberg would
/// stage.
pub(crate) fn validate_write_properties(properties: &HashMap<String, String>) -> Result<()> {
    if properties
        .get("write.wap.enabled")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    {
        return datafusion_common::not_impl_err!(
            "Iceberg write-audit-publish: the table sets `write.wap.enabled=true`; unset the property with ALTER TABLE ... UNSET TBLPROPERTIES ('write.wap.enabled') to write to the table"
        );
    }
    Ok(())
}

pub(crate) fn metadata_properties_from_table_properties(
    table_properties: &[(String, String)],
    schema: &Schema,
) -> Result<(FormatVersion, HashMap<String, String>)> {
    let mut properties = HashMap::new();
    let mut format_version = FormatVersion::default();

    for (key, value) in table_properties {
        if key == "format-version" {
            format_version = parse_format_version(value)?;
        } else if !is_reserved_iceberg_table_property(key) {
            properties.insert(key.clone(), value.clone());
        }
    }

    IndexConfig::resolve(&properties, schema)?;
    Ok((format_version, properties))
}

pub(crate) fn apply_table_property_changes(
    table_meta: &mut TableMetadata,
    changes: &[(String, Option<String>)],
    if_exists: bool,
) -> Result<()> {
    let mut properties = table_meta.properties.clone();
    let mut format_version = table_meta.format_version;

    for (key, value) in changes {
        match value {
            Some(value) => {
                if key == "format-version" {
                    format_version = upgrade_format_version(format_version, value)?;
                } else if !is_reserved_iceberg_table_property(key) {
                    properties.insert(key.clone(), value.clone());
                }
            }
            None => {
                if !if_exists && !properties.contains_key(key) {
                    return plan_err!(
                        "cannot remove property '{key}' because it is not set on the table"
                    );
                }
                if !is_reserved_iceberg_table_property(key) {
                    properties.remove(key);
                }
            }
        }
    }

    if changes
        .iter()
        .any(|(key, value)| index_property(key) && value.is_some())
    {
        let schema = table_meta
            .current_schema()
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
        IndexConfig::resolve(&properties, schema)?;
    }
    table_meta.properties = properties;
    table_meta.format_version = format_version;
    Ok(())
}

/// Resolve names inside the commit retry loop. Keep separate properties so a
/// REST catalog can add or remove a single index without replacing its peers.
pub(crate) fn alter_index(metadata: &mut TableMetadata, operation: &IndexOperation) -> Result<()> {
    let (name, case_sensitive) = match operation {
        IndexOperation::Create {
            name,
            case_sensitive,
            ..
        }
        | IndexOperation::Drop {
            name,
            case_sensitive,
            ..
        } => (name, *case_sensitive),
    };
    if name.trim().is_empty() {
        return plan_err!("Index name cannot be empty");
    }
    let matches = |a: &str, b: &str| a == b || (!case_sensitive && a.eq_ignore_ascii_case(b));
    let key = {
        let mut existing = configured_columns(&metadata.properties).filter(|(key, _)| {
            key.strip_prefix(INDEX_PREFIX)
                .is_some_and(|s| matches(s, name))
        });
        let key = existing.next().map(|(key, _)| key.to_owned());
        if existing.next().is_some() {
            return plan_err!("Ambiguous index name '{name}'");
        }
        key
    };
    match operation {
        IndexOperation::Create {
            column,
            if_not_exists,
            ..
        } => {
            if key.is_some() {
                if *if_not_exists {
                    return Ok(());
                }
                return plan_err!("Index '{name}' already exists");
            }
            let schema = metadata
                .current_schema()
                .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
            let mut columns = schema.fields().iter().filter(|f| matches(&f.name, column));
            let Some(field) = columns.next() else {
                return plan_err!("Cannot index unknown column '{column}'");
            };
            if columns.next().is_some() {
                return plan_err!("Ambiguous column '{column}'");
            }
            let change = (format!("{INDEX_PREFIX}{name}"), Some(field.name.clone()));
            apply_table_property_changes(metadata, &[change], false)
        }
        IndexOperation::Drop { if_exists, .. } => {
            if let Some(key) = key {
                metadata.properties.remove(&key);
            } else if !if_exists {
                return plan_err!("Index '{name}' does not exist");
            }
            Ok(())
        }
    }
}

/// Carry inherited definitions across schema changes by Iceberg field ID.
/// A new column with the same spelling must not inherit a dropped column's
/// index. REST commits need the matching property updates in their request.
pub(crate) fn evolve_column_index(metadata: &mut TableMetadata, next: &Schema) -> Vec<TableUpdate> {
    let mut changes = HashMap::new();
    let mut removals = Vec::new();
    let current = metadata.current_schema();
    for (key, name) in configured_columns(&metadata.properties) {
        let field = current
            .and_then(|schema| schema.fields().iter().find(|f| f.name == name))
            .and_then(|old| {
                let kind = Analyzer::for_type(key, &old.field_type)?;
                next.fields().iter().find(|f| {
                    f.id == old.id && Analyzer::for_type(key, &f.field_type) == Some(kind)
                })
            });
        match field {
            Some(field) if field.name == name => {}
            Some(field) => {
                changes.insert(key.to_string(), field.name.clone());
            }
            None => removals.push(key.to_string()),
        }
    }
    let mut updates = Vec::new();
    if !changes.is_empty() {
        metadata.properties.extend(changes.clone());
        updates.push(TableUpdate::SetProperties { updates: changes });
    }
    if !removals.is_empty() {
        for key in &removals {
            metadata.properties.remove(key);
        }
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    updates
}

pub(crate) fn is_reserved_iceberg_table_property(key: &str) -> bool {
    if key.starts_with("__lakeserve.")
        || key.starts_with("metadata.")
        || is_metadata_location_key(key)
        || key.eq_ignore_ascii_case(PREVIOUS_METADATA_LOCATION_KEY)
    {
        return true;
    }

    matches!(
        key,
        "format-version"
            | "uuid"
            | "snapshot-count"
            | "current-snapshot-summary"
            | "current-snapshot-id"
            | "current-snapshot-timestamp-ms"
            | "current-schema"
            | "default-partition-spec"
            | "default-sort-order"
    )
}

fn upgrade_format_version(current: FormatVersion, requested: &str) -> Result<FormatVersion> {
    let requested = parse_format_version(requested)?;
    let current_i32 = current as i32;
    let requested_i32 = requested as i32;
    if requested_i32 < current_i32 {
        return plan_err!(
            "cannot downgrade Iceberg table format version from v{current_i32} to v{requested_i32}"
        );
    }
    Ok(requested)
}

fn parse_format_version(requested: &str) -> Result<FormatVersion> {
    let version = requested.parse::<i32>().map_err(|_| {
        DataFusionError::Plan(format!("invalid Iceberg format-version value: {requested}"))
    })?;
    match version {
        1 => Ok(FormatVersion::V1),
        2 => Ok(FormatVersion::V2),
        3 => Ok(FormatVersion::V3),
        _ => plan_err!("cannot use unsupported Iceberg table format version v{version}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_audit_publish_error_names_the_property() {
        let properties = HashMap::from([("write.wap.enabled".to_string(), "true".to_string())]);
        let error = validate_write_properties(&properties)
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(error.contains("`write.wap.enabled=true`"), "{error}");
        let properties = HashMap::from([("write.wap.enabled".to_string(), "false".to_string())]);
        assert!(validate_write_properties(&properties).is_ok());
    }
}
