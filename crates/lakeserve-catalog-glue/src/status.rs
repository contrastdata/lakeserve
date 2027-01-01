//! The status of a Glue Iceberg table, read from its current metadata file.

use std::collections::{BTreeMap, HashSet};

use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_catalog::provider::Namespace;
use lakeserve_common_datafusion::catalog::{
    CatalogTableConstraint, CatalogTableSort, TableColumnStatus, TableKind, TableStatus,
};
use lakeserve_iceberg::spec::{NullOrder, SortDirection, TableMetadata};
use lakeserve_iceberg::utils::partition_transform::catalog_partition_field_from_iceberg;
use lakeserve_iceberg::{Transform, iceberg_type_to_arrow};

use crate::client::Table;
use crate::table_input::{METADATA_LOCATION_KEY, TABLE_TYPE_KEY};

/// The status of `table`, whose current metadata is `metadata` at `metadata_location`.
/// Its properties are the Iceberg table properties and the Glue parameters, which carry the
/// metadata pointer that commits compare and swap.
pub fn table_status(
    catalog: &str,
    database: &Namespace,
    glue: &Table,
    metadata: &TableMetadata,
    metadata_location: &str,
) -> CatalogResult<TableStatus> {
    let schema = metadata.current_schema().ok_or_else(|| {
        CatalogError::External(format!(
            "Iceberg metadata {metadata_location} has no current schema"
        ))
    })?;
    let spec = metadata.default_partition_spec();
    let mut partition_by = Vec::new();
    let mut partition_ids = HashSet::new();
    let mut bucket_ids = HashSet::new();
    for field in spec.map(|spec| spec.fields()).unwrap_or_default() {
        if field.transform == Transform::Void {
            continue;
        }
        let source = schema.name_by_field_id(field.source_id).ok_or_else(|| {
            CatalogError::External(format!(
                "partition source field {} is not in the schema",
                field.source_id
            ))
        })?;
        partition_ids.insert(field.source_id);
        if matches!(field.transform, Transform::Bucket(_)) {
            bucket_ids.insert(field.source_id);
        }
        partition_by.push(
            catalog_partition_field_from_iceberg(source.to_string(), field.transform)
                .map_err(CatalogError::External)?,
        );
    }
    let columns = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| {
            let data_type = iceberg_type_to_arrow(&field.field_type)
                .map_err(|e| CatalogError::External(format!("column {}: {e}", field.name)))?;
            Ok(TableColumnStatus {
                name: field.name.clone(),
                data_type,
                type_metadata: Default::default(),
                nullable: !field.required,
                comment: field.doc.clone(),
                default: None,
                generated_always_as: None,
                identity: None,
                is_partition: partition_ids.contains(&field.id),
                is_bucket: bucket_ids.contains(&field.id),
                is_cluster: false,
            })
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    let sort_by = metadata
        .sort_orders
        .iter()
        .find(|order| Some(order.order_id as i32) == metadata.default_sort_order_id)
        .map(|order| {
            order
                .fields
                .iter()
                .filter(|field| field.transform == Transform::Identity)
                .filter_map(|field| {
                    schema
                        .name_by_field_id(field.source_id)
                        .map(|name| CatalogTableSort {
                            column: name.to_string(),
                            ascending: field.direction == SortDirection::Ascending,
                            nulls_first: field.null_order == NullOrder::First,
                        })
                })
                .collect()
        })
        .unwrap_or_default();
    let identifier_columns = schema
        .identifier_field_ids()
        .filter_map(|id| schema.name_by_field_id(id).map(ToString::to_string))
        .collect::<Vec<_>>();
    let constraints = if identifier_columns.is_empty() {
        Vec::new()
    } else {
        vec![CatalogTableConstraint::PrimaryKey {
            name: None,
            columns: identifier_columns,
        }]
    };
    let mut properties: BTreeMap<String, String> = metadata
        .properties
        .iter()
        .chain(&glue.parameters)
        .filter(|(k, _)| !lakeserve_iceberg::producer::is_checkpoint_property(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    properties.insert(
        METADATA_LOCATION_KEY.to_string(),
        metadata_location.to_string(),
    );
    properties
        .entry(TABLE_TYPE_KEY.to_string())
        .or_insert_with(|| "ICEBERG".to_string());
    properties.insert(
        "metadata.format-version".to_string(),
        (metadata.format_version as u8).to_string(),
    );
    if let Some(uuid) = metadata.table_uuid {
        properties.insert("metadata.table-uuid".to_string(), uuid.to_string());
    }
    let comment = metadata
        .properties
        .get("comment")
        .cloned()
        .or_else(|| glue.description.clone());
    Ok(TableStatus {
        catalog: Some(catalog.to_string()),
        database: database.clone().into(),
        name: glue.name.clone(),
        kind: TableKind::Table {
            columns,
            comment,
            constraints,
            location: Some(metadata.location.clone()),
            format: "iceberg".to_string(),
            partition_by,
            sort_by,
            bucket_by: None,
            properties: properties.into_iter().collect(),
            is_external: true,
        },
    })
}
