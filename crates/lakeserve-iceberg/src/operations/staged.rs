// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Create and replace transactions, which a catalog commits in one request together with the
//! table's first snapshot, as Iceberg's catalogs build them for `CREATE TABLE AS SELECT` and
//! `REPLACE TABLE`.

use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result, plan_err};
use lakeserve_common_datafusion::catalog::CatalogPartitionField;
use serde::{Deserialize, Serialize};

use crate::operations::helpers::{SchemaFor, check_schema_format_version};
use crate::schema_evolution::SchemaEvolver;
use crate::spec::catalog::TableUpdate;
use crate::spec::partition::{PartitionSpec, UnboundPartitionSpec};
use crate::spec::schema::Schema;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::sort::{SortField, SortOrder};
use crate::spec::{TableMetadata, TableRequirement};
use crate::utils::partition_transform::{
    iceberg_transform_from_partition_field, partition_field_name,
};

/// Iceberg sets this codec on the tables it creates unless the statement chooses another.
const PARQUET_COMPRESSION_KEY: &str = "write.parquet.compression-codec";
const PARQUET_COMPRESSION_DEFAULT: &str = "zstd";
/// The id a REST commit uses for the schema, spec or sort order its earlier update added.
const LAST_ADDED: i32 = -1;

/// What a create or replace statement asks a table to be.
#[derive(Debug, Clone)]
pub struct TableDefinition {
    pub location: String,
    /// The schema, whose field ids the transaction assigns.
    pub schema: Schema,
    /// Partition fields by source column name.
    pub partition_by: Vec<CatalogPartitionField>,
    /// The write order, whose source ids refer to `schema`.
    pub sort_order: SortOrder,
    /// Table properties, including a requested `format-version`.
    pub properties: Vec<(String, String)>,
}

/// A create or replace transaction before its first snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagedTable {
    /// The table as the transaction leaves it, without a current snapshot.
    pub metadata: TableMetadata,
    pub requirements: Vec<TableRequirement>,
    pub updates: Vec<TableUpdate>,
    /// The metadata file a replace starts from, as the catalog that holds the table's
    /// metadata pointer records it; its commit swaps the pointer from this location.
    #[serde(default)]
    pub base_metadata_location: Option<String>,
}

impl StagedTable {
    /// Stages a table that the commit creates; the commit fails if the table exists by then.
    pub fn create(definition: TableDefinition) -> Result<Self> {
        let TableDefinition {
            location,
            schema,
            partition_by,
            sort_order,
            properties,
        } = definition;
        // The definition can have placeholder field IDs. Validate distinct
        // indexed columns against the IDs this transaction will commit.
        let fresh_schema = SchemaEvolver::assign_schema_field_ids(&schema)?;
        let (requested_format_version, mut properties) =
            crate::properties::metadata_properties_from_table_properties(
                &properties,
                &fresh_schema,
            )?;
        properties
            .entry(PARQUET_COMPRESSION_KEY.to_string())
            .or_insert_with(|| PARQUET_COMPRESSION_DEFAULT.to_string());
        let format_version = requested_format_version;
        check_schema_format_version(&fresh_schema, format_version, SchemaFor::NewTable)?;
        let spec = partition_spec(&fresh_schema, &partition_by)?;
        let sort_order = SortOrder {
            order_id: if sort_order.fields.is_empty() { 0 } else { 1 },
            fields: rebind_sort_fields(&sort_order, &schema, &fresh_schema)?,
        };
        let mut metadata = TableMetadata {
            format_version,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: location.clone(),
            last_sequence_number: 0,
            last_updated_ms: crate::utils::timestamp::monotonic_timestamp_ms(),
            last_column_id: fresh_schema.highest_field_id(),
            current_schema_id: fresh_schema.schema_id(),
            schemas: vec![fresh_schema.clone()],
            default_spec_id: spec.spec_id(),
            last_partition_id: spec.last_assigned_field_id(),
            partition_specs: vec![spec.clone()],
            properties: properties.clone(),
            current_snapshot_id: Some(-1),
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            default_sort_order_id: Some(sort_order.order_id as i32),
            sort_orders: vec![sort_order.clone()],
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
        };
        metadata.ensure_required_format_fields();
        let uuid = metadata
            .table_uuid
            .ok_or_else(|| DataFusionError::Internal("staged table has no uuid".to_string()))?;
        let updates = vec![
            TableUpdate::AssignUuid { uuid },
            TableUpdate::UpgradeFormatVersion { format_version },
            TableUpdate::AddSchema {
                schema: Box::new(fresh_schema),
            },
            TableUpdate::SetCurrentSchema {
                schema_id: LAST_ADDED,
            },
            TableUpdate::AddSpec {
                spec: UnboundPartitionSpec::from(&spec),
            },
            TableUpdate::SetDefaultSpec {
                spec_id: LAST_ADDED,
            },
            TableUpdate::AddSortOrder { sort_order },
            TableUpdate::SetDefaultSortOrder {
                sort_order_id: LAST_ADDED.into(),
            },
            TableUpdate::SetLocation { location },
            TableUpdate::SetProperties {
                updates: properties,
            },
        ];
        Ok(Self {
            metadata,
            requirements: vec![TableRequirement::NotExist],
            updates,
            base_metadata_location: None,
        })
    }

    /// Stages the replacement of `base`, which keeps its uuid, history and properties.
    ///
    /// Field ids of columns that keep their names are reused, as are equivalent schemas,
    /// partition specs and sort orders; the main branch is removed until a snapshot is added.
    pub fn replace(base: &TableMetadata, definition: TableDefinition) -> Result<Self> {
        let TableDefinition {
            location,
            schema,
            partition_by,
            sort_order,
            properties,
        } = definition;
        let states_format_version = properties.iter().any(|(key, _)| key == "format-version");
        let fresh_schema = SchemaEvolver::assign_replacement_schema_ids(&schema, base)?;
        let (requested_format_version, properties) =
            crate::properties::metadata_properties_from_table_properties(
                &properties,
                &fresh_schema,
            )?;
        // A replacement keeps the table's format version unless the statement sets one.
        let format_version = if states_format_version {
            base.format_version.max(requested_format_version)
        } else {
            base.format_version
        };
        check_schema_format_version(&fresh_schema, format_version, SchemaFor::NewTable)?;
        let spec = partition_spec(&fresh_schema, &partition_by)?
            .assign_ids(base)
            .map_err(DataFusionError::Plan)?;
        let sort_fields = rebind_sort_fields(&sort_order, &schema, &fresh_schema)?;

        let mut metadata = base.clone();
        let mut updates = Vec::new();
        updates.extend(crate::properties::evolve_column_index(
            &mut metadata,
            &fresh_schema,
        ));
        if !properties.is_empty() {
            metadata.properties.extend(properties.clone());
            // Validate explicit definitions together with inherited ones.
            crate::equality_index::IndexConfig::resolve(&metadata.properties, &fresh_schema)?;
        }
        let mut requirements = base
            .table_uuid
            .map(|uuid| vec![TableRequirement::UuidMatch { uuid }])
            .unwrap_or_default();
        if format_version > base.format_version {
            metadata.format_version = format_version;
            updates.push(TableUpdate::UpgradeFormatVersion { format_version });
        }
        if metadata.refs.remove(MAIN_BRANCH).is_some() {
            updates.push(TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
            });
        }
        metadata.current_snapshot_id = Some(-1);

        let schema_id = fresh_schema.schema_id();
        if base.schemas.iter().any(|s| s.schema_id() == schema_id) {
            updates.push(TableUpdate::SetCurrentSchema { schema_id });
        } else {
            requirements.push(TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: base.last_column_id,
            });
            metadata.last_column_id = base.last_column_id.max(fresh_schema.highest_field_id());
            metadata.schemas.push(fresh_schema.clone());
            updates.push(TableUpdate::AddSchema {
                schema: Box::new(fresh_schema),
            });
            updates.push(TableUpdate::SetCurrentSchema {
                schema_id: LAST_ADDED,
            });
        }
        metadata.current_schema_id = schema_id;

        let spec_id = spec.spec_id();
        if base.partition_specs.iter().any(|s| s.spec_id() == spec_id) {
            updates.push(TableUpdate::SetDefaultSpec { spec_id });
        } else {
            requirements.push(TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: base.last_partition_id,
            });
            metadata.last_partition_id = base.last_partition_id.max(spec.last_assigned_field_id());
            metadata.partition_specs.push(spec.clone());
            updates.push(TableUpdate::AddSpec {
                spec: UnboundPartitionSpec::from(&spec),
            });
            updates.push(TableUpdate::SetDefaultSpec {
                spec_id: LAST_ADDED,
            });
        }
        metadata.default_spec_id = spec_id;

        let existing_order = if sort_fields.is_empty() {
            Some(0)
        } else {
            base.sort_orders
                .iter()
                .find(|order| order.fields == sort_fields)
                .map(|order| order.order_id)
        };
        let order_id = match existing_order {
            Some(order_id) => {
                if !metadata.sort_orders.iter().any(|o| o.order_id == order_id) {
                    metadata.sort_orders.push(SortOrder::unsorted_order());
                }
                updates.push(TableUpdate::SetDefaultSortOrder {
                    sort_order_id: order_id,
                });
                order_id
            }
            None => {
                let order = SortOrder {
                    order_id: base
                        .sort_orders
                        .iter()
                        .map(|o| o.order_id)
                        .max()
                        .unwrap_or(0)
                        + 1,
                    fields: sort_fields,
                };
                let order_id = order.order_id;
                metadata.sort_orders.push(order.clone());
                updates.push(TableUpdate::AddSortOrder { sort_order: order });
                updates.push(TableUpdate::SetDefaultSortOrder {
                    sort_order_id: LAST_ADDED.into(),
                });
                order_id
            }
        };
        metadata.default_sort_order_id = Some(i32::try_from(order_id).map_err(|_| {
            DataFusionError::Plan(format!("sort order id out of range: {order_id}"))
        })?);

        if location != base.location {
            metadata.location = location.clone();
            updates.push(TableUpdate::SetLocation { location });
        }
        if !properties.is_empty() {
            updates.push(TableUpdate::SetProperties {
                updates: properties,
            });
        }
        metadata.last_updated_ms = crate::utils::timestamp::monotonic_timestamp_ms();
        metadata.ensure_required_format_fields();
        Ok(Self {
            metadata,
            requirements,
            updates,
            base_metadata_location: None,
        })
    }

    pub fn with_base_metadata_location(mut self, location: Option<String>) -> Self {
        self.base_metadata_location = location;
        self
    }

    /// Whether the transaction creates the table rather than replacing it.
    pub fn creates_table(&self) -> bool {
        self.requirements.contains(&TableRequirement::NotExist)
    }
}

/// Builds an unbound-id partition spec over `schema` with field ids from 1000.
fn partition_spec(
    schema: &Schema,
    partition_by: &[CatalogPartitionField],
) -> Result<PartitionSpec> {
    let mut builder = PartitionSpec::builder();
    for field in partition_by {
        let Some(source_id) = schema.field_id_by_name(&field.column) else {
            return plan_err!("partition column not found in schema: {}", field.column);
        };
        let transform = iceberg_transform_from_partition_field(field);
        let source_type = schema
            .field_by_id(source_id)
            .map(|source| source.field_type.as_ref().clone())
            .ok_or_else(|| DataFusionError::Plan(format!("no field with id {source_id}")))?;
        transform
            .result_type(&source_type)
            .map_err(DataFusionError::Plan)?;
        builder = builder.add_field(source_id, partition_field_name(field), transform);
    }
    Ok(builder.build())
}

/// Moves sort fields from the ids of `from` to the ids of `to`, matching columns by name.
fn rebind_sort_fields(order: &SortOrder, from: &Schema, to: &Schema) -> Result<Vec<SortField>> {
    order
        .fields
        .iter()
        .map(|field| {
            let source_id = from
                .name_by_field_id(field.source_id)
                .and_then(|name| to.field_id_by_name(name))
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "sort field source id {} not found in schema",
                        field.source_id
                    ))
                })?;
            Ok(SortField {
                source_id,
                source_ids: vec![],
                ..field.clone()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::sync::Arc;

    use lakeserve_common_datafusion::catalog::PartitionTransform;

    use super::*;
    use crate::spec::sort::{NullOrder, SortDirection};
    use crate::spec::types::{NestedField, PrimitiveType, Type};
    use crate::spec::{FormatVersion, Transform};

    fn field(id: i32, name: &str, ty: PrimitiveType) -> Arc<NestedField> {
        Arc::new(NestedField::new(id, name, Type::Primitive(ty), false))
    }

    fn schema(fields: Vec<Arc<NestedField>>) -> Schema {
        Schema::builder().with_fields(fields).build().unwrap()
    }

    fn definition(
        fields: Vec<Arc<NestedField>>,
        partition_by: Vec<CatalogPartitionField>,
    ) -> TableDefinition {
        TableDefinition {
            location: "s3://bucket/db/t".to_string(),
            schema: schema(fields),
            partition_by,
            sort_order: SortOrder::unsorted_order(),
            properties: vec![("p1".to_string(), "a".to_string())],
        }
    }

    fn by(column: &str, transform: Option<PartitionTransform>) -> CatalogPartitionField {
        CatalogPartitionField {
            column: column.to_string(),
            transform,
        }
    }

    #[test]
    fn create_assigns_fresh_ids_and_creates_on_commit() {
        let staged = StagedTable::create(definition(
            vec![
                field(7, "id", PrimitiveType::Int),
                field(9, "s", PrimitiveType::String),
            ],
            vec![by("id", Some(PartitionTransform::Bucket(4)))],
        ))
        .unwrap();
        assert_eq!(staged.requirements, vec![TableRequirement::NotExist]);
        assert!(staged.creates_table());
        let metadata = &staged.metadata;
        let ids = metadata.schemas[0]
            .fields()
            .iter()
            .map(|f| f.id)
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(metadata.format_version, FormatVersion::V2);
        assert_eq!(metadata.last_partition_id, 1000);
        let spec_field = &metadata.partition_specs[0].fields()[0];
        assert_eq!(
            (
                spec_field.source_id,
                spec_field.field_id,
                spec_field.name.as_str()
            ),
            (1, 1000, "id_bucket")
        );
        assert_eq!(
            metadata
                .properties
                .get("write.parquet.compression-codec")
                .unwrap(),
            "zstd"
        );
        assert!(
            matches!(staged.updates[0], TableUpdate::AssignUuid { uuid } if Some(uuid) == metadata.table_uuid)
        );
        assert!(metadata.refs.is_empty());
    }

    #[test]
    fn replace_reuses_ids_and_keeps_history() {
        let created = StagedTable::create(definition(
            vec![
                field(0, "id", PrimitiveType::Int),
                field(0, "s", PrimitiveType::String),
                field(0, "gone", PrimitiveType::String),
            ],
            vec![],
        ))
        .unwrap();
        let mut base = created.metadata;
        base.refs.insert(
            MAIN_BRANCH.to_string(),
            crate::spec::snapshots::SnapshotReference {
                snapshot_id: 5,
                retention: crate::spec::snapshots::SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            },
        );
        base.current_snapshot_id = Some(5);

        let mut replacement = definition(
            vec![
                field(0, "id", PrimitiveType::Long),
                field(0, "s", PrimitiveType::String),
                field(0, "d", PrimitiveType::Double),
            ],
            vec![by("id", Some(PartitionTransform::Bucket(4))), by("s", None)],
        );
        replacement.properties = vec![
            ("p1".to_string(), "z".to_string()),
            ("p3".to_string(), "c".to_string()),
        ];
        let staged = StagedTable::replace(&base, replacement).unwrap();
        let metadata = &staged.metadata;

        assert_eq!(metadata.table_uuid, base.table_uuid);
        assert_eq!(metadata.current_schema_id, 1);
        let current = metadata.current_schema().unwrap();
        let ids = current
            .fields()
            .iter()
            .map(|f| (f.name.as_str(), f.id))
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![("id", 1), ("s", 2), ("d", 4)]);
        assert_eq!(metadata.last_column_id, 4);
        let spec = metadata.default_partition_spec().unwrap();
        assert_eq!(spec.spec_id(), 1);
        let fields = spec
            .fields()
            .iter()
            .map(|f| (f.source_id, f.field_id))
            .collect::<Vec<_>>();
        assert_eq!(fields, vec![(1, 1000), (2, 1001)]);
        assert_eq!(metadata.properties.get("p1").unwrap(), "z");
        assert_eq!(metadata.properties.get("p3").unwrap(), "c");
        assert_eq!(
            metadata
                .properties
                .get("write.parquet.compression-codec")
                .unwrap(),
            "zstd"
        );
        assert!(metadata.refs.is_empty());
        assert_eq!(metadata.current_snapshot_id, Some(-1));
        assert_eq!(
            staged.requirements,
            vec![
                TableRequirement::UuidMatch {
                    uuid: base.table_uuid.unwrap()
                },
                TableRequirement::LastAssignedFieldIdMatch {
                    last_assigned_field_id: 3
                },
                TableRequirement::LastAssignedPartitionIdMatch {
                    last_assigned_partition_id: 999
                },
            ]
        );
        assert!(
            matches!(&staged.updates[0], TableUpdate::RemoveSnapshotRef { ref_name } if ref_name == MAIN_BRANCH)
        );
        assert!(!staged.creates_table());

        // Replacing again with the same columns and partitioning reuses the schema and spec.
        let again = StagedTable::replace(
            metadata,
            definition(
                vec![
                    field(0, "id", PrimitiveType::Long),
                    field(0, "s", PrimitiveType::String),
                    field(0, "d", PrimitiveType::Double),
                ],
                vec![by("id", Some(PartitionTransform::Bucket(4))), by("s", None)],
            ),
        )
        .unwrap();
        assert_eq!(again.metadata.current_schema_id, 1);
        assert_eq!(again.metadata.default_spec_id, 1);
        assert_eq!(
            again.requirements,
            vec![TableRequirement::UuidMatch {
                uuid: base.table_uuid.unwrap()
            }]
        );
        assert_eq!(
            again.updates,
            vec![
                TableUpdate::SetCurrentSchema { schema_id: 1 },
                TableUpdate::SetDefaultSpec { spec_id: 1 },
                TableUpdate::SetDefaultSortOrder { sort_order_id: 0 },
                TableUpdate::SetProperties {
                    updates: HashMap::from([("p1".to_string(), "a".to_string())])
                },
            ]
        );
    }

    #[test]
    fn replace_removes_an_inherited_index_but_validates_explicit_settings() {
        use crate::equality_index::COLUMN;

        let mut original = definition(vec![field(0, "s", PrimitiveType::String)], vec![]);
        original.properties.push((COLUMN.into(), "s".into()));
        let base = StagedTable::create(original).unwrap().metadata;
        let mut replacement = definition(vec![field(0, "s", PrimitiveType::Int)], vec![]);
        let staged = StagedTable::replace(&base, replacement.clone()).unwrap();
        assert!(!staged.metadata.properties.contains_key(COLUMN));
        assert!(staged.updates.iter().any(|update| matches!(update,
            TableUpdate::RemoveProperties { removals } if removals.iter().any(|k| k == COLUMN))));
        replacement.properties.push((COLUMN.into(), "s".into()));
        assert!(StagedTable::replace(&base, replacement.clone()).is_err());
        assert!(StagedTable::create(replacement).is_err());
    }

    #[test]
    fn replace_validates_explicit_indexes_against_inherited_properties() {
        use crate::equality_index::{INVERTED_COLUMN, TEXT_COLUMN};

        let mut definition = definition(
            vec![
                field(0, "id", PrimitiveType::Long),
                field(0, "s", PrimitiveType::String),
            ],
            vec![],
        );
        definition
            .properties
            .push((INVERTED_COLUMN.into(), "id".into()));
        let base = StagedTable::create(definition.clone()).unwrap().metadata;
        definition.properties.push((TEXT_COLUMN.into(), "s".into()));
        let created = StagedTable::create(definition.clone()).unwrap().metadata;
        let config = crate::equality_index::IndexConfig::resolve(
            &created.properties,
            created.current_schema().unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            config.fields.iter().map(|f| f.field_id).collect::<Vec<_>>(),
            [1, 2]
        );

        // A replacement inherits the old index until explicitly disabled.
        definition
            .properties
            .retain(|(key, _)| key != INVERTED_COLUMN);
        let both = StagedTable::replace(&base, definition.clone()).unwrap();
        assert_eq!(both.metadata.properties[INVERTED_COLUMN], "id");
        assert_eq!(both.metadata.properties[TEXT_COLUMN], "s");
        let mut duplicate = definition.clone();
        duplicate
            .properties
            .push(("lakeserve.indexes.duplicate".into(), "id".into()));
        assert!(StagedTable::replace(&base, duplicate).is_err());
        definition
            .properties
            .push((INVERTED_COLUMN.into(), String::new()));
        let replacement = StagedTable::replace(&base, definition).unwrap();
        assert!(replacement.metadata.properties[INVERTED_COLUMN].is_empty());
        assert_eq!(replacement.metadata.properties[TEXT_COLUMN], "s");
    }

    #[test]
    fn sort_orders_follow_renumbered_columns() {
        let mut definition = definition(
            vec![
                field(10, "a", PrimitiveType::Int),
                field(11, "b", PrimitiveType::String),
            ],
            vec![],
        );
        definition.sort_order = SortOrder {
            order_id: 0,
            fields: vec![SortField {
                source_id: 11,
                source_ids: vec![],
                transform: Transform::Identity,
                direction: SortDirection::Descending,
                null_order: NullOrder::Last,
            }],
        };
        let staged = StagedTable::create(definition).unwrap();
        let order = &staged.metadata.sort_orders[0];
        assert_eq!(order.order_id, 1);
        assert_eq!(order.fields[0].source_id, 2);
        assert_eq!(staged.metadata.default_sort_order_id, Some(1));
    }

    #[test]
    fn partition_columns_must_exist() {
        let error = StagedTable::create(definition(
            vec![field(0, "a", PrimitiveType::Int)],
            vec![by("missing", None)],
        ))
        .unwrap_err();
        assert!(error.to_string().contains("partition column not found"));
    }

    #[test]
    fn create_needs_a_stated_version_for_version_3_types() {
        let error = StagedTable::create(definition(
            vec![
                field(0, "id", PrimitiveType::Int),
                field(0, "v", PrimitiveType::Variant),
            ],
            vec![],
        ))
        .err()
        .unwrap();
        assert!(
            error.to_string().contains(
                "Invalid schema for v2:\n- Invalid type for v: variant is not supported until v3\n"
            ),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("TBLPROPERTIES ('format-version' = '3')")
        );

        let mut v3 = definition(
            vec![
                field(0, "id", PrimitiveType::Int),
                field(0, "v", PrimitiveType::Variant),
            ],
            vec![],
        );
        v3.properties
            .push(("format-version".to_string(), "3".to_string()));
        let staged = StagedTable::create(v3).unwrap();
        assert_eq!(staged.metadata.format_version, FormatVersion::V3);
    }

    #[test]
    fn replace_keeps_the_version_unless_one_is_stated() {
        let base =
            StagedTable::create(definition(vec![field(0, "id", PrimitiveType::Int)], vec![]))
                .unwrap()
                .metadata;
        let fields = || {
            vec![
                field(0, "id", PrimitiveType::Int),
                field(0, "t", PrimitiveType::TimestampNs),
            ]
        };
        let error = StagedTable::replace(&base, definition(fields(), vec![]))
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("Invalid type for t: timestamp_ns is not supported until v3"),
            "{error}"
        );

        let mut v3 = definition(fields(), vec![]);
        v3.properties
            .push(("format-version".to_string(), "3".to_string()));
        let staged = StagedTable::replace(&base, v3).unwrap();
        assert_eq!(staged.metadata.format_version, FormatVersion::V3);
        assert!(staged.updates.contains(&TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V3
        }));

        let mut v1 = definition(vec![field(0, "id", PrimitiveType::Int)], vec![]);
        v1.properties
            .push(("format-version".to_string(), "1".to_string()));
        let base = StagedTable::create(v1).unwrap().metadata;
        let staged = StagedTable::replace(
            &base,
            definition(vec![field(0, "id", PrimitiveType::Int)], vec![]),
        )
        .unwrap();
        assert_eq!(staged.metadata.format_version, FormatVersion::V1);
        assert!(
            !staged
                .updates
                .iter()
                .any(|update| matches!(update, TableUpdate::UpgradeFormatVersion { .. }))
        );
    }
}
