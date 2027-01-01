use datafusion::arrow::datatypes::DataType;
pub use lakeserve_common::spec::{ColumnChange, CreateTableMode};
pub use lakeserve_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform};
use lakeserve_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
    PublishDeadline, TemporaryViewSource, ViewOrigin, ViewPlan,
};
use serde::{Deserialize, Serialize};

/// Options for creating a database in a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateDatabaseOptions {
    pub comment: Option<String>,
    pub location: Option<String>,
    pub if_not_exists: bool,
    pub properties: Vec<(String, String)>,
}

/// What `ALTER DATABASE` and `COMMENT ON DATABASE` change.
#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Hash, Serialize, Deserialize)]
pub enum AlterDatabaseOptions {
    SetComment { comment: Option<String> },
    SetLocation { location: String },
    SetProperties { properties: Vec<(String, String)> },
    UnsetProperties { keys: Vec<String> },
}

/// What a catalog chooses for a table when the statement that creates it does not say.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct TableCreationDefaults {
    /// The table format, such as `iceberg`.
    pub format: Option<String>,
    /// Whether the catalog chooses the location of a table created without one.
    pub assigns_location: bool,
    /// The properties of a new table that the statement creating it does not set, as Iceberg's
    /// `table-default.*` catalog properties give them.
    pub properties: Vec<(String, String)>,
}

impl TableCreationDefaults {
    /// The properties of a new table of `format` whose statement sets `properties`: those and
    /// the catalog's defaults that they do not set. A new Iceberg table that Lakeserve maintains
    /// also deletes its old metadata files after each commit unless it says otherwise, as the
    /// commits of its maintenance would otherwise pile them up.
    pub fn table_properties(
        &self,
        format: &str,
        mut properties: Vec<(String, String)>,
    ) -> Vec<(String, String)> {
        for (key, value) in &self.properties {
            if !properties.iter().any(|(set, _)| set == key) {
                properties.push((key.clone(), value.clone()));
            }
        }
        let maintained = properties.iter().any(|(key, value)| {
            key == lakeserve_maintenance::MAINTAINED_PROPERTY
                && value.trim().eq_ignore_ascii_case("true")
        });
        if format.eq_ignore_ascii_case("iceberg")
            && maintained
            && !properties
                .iter()
                .any(|(key, _)| key == METADATA_DELETE_AFTER_COMMIT)
        {
            properties.push((METADATA_DELETE_AFTER_COMMIT.to_string(), "true".to_string()));
        }
        properties
    }
}

/// Iceberg's table property that deletes old metadata files after each commit.
const METADATA_DELETE_AFTER_COMMIT: &str = "write.metadata.delete-after-commit.enabled";

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropDatabaseOptions {
    pub if_exists: bool,
    pub cascade: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTableOptions {
    pub columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub constraints: Vec<CatalogTableConstraint>,
    pub location: Option<String>,
    pub format: String,
    pub partition_by: Vec<CatalogPartitionField>,
    pub sort_by: Vec<CatalogTableSort>,
    pub bucket_by: Option<CatalogTableBucketBy>,
    #[serde(default)]
    pub mode: CreateTableMode,
    pub properties: Vec<(String, String)>,
    pub is_external: bool,
    #[serde(default)]
    pub phase: CreateTablePhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish_deadline: Option<PublishDeadline>,
}

/// Which part of a statement a request to create a table is.
///
/// A statement that also writes the table's rows, such as `CREATE TABLE ... AS SELECT`, must
/// change nothing if the write fails.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CreateTablePhase {
    /// The whole statement: the table has no rows yet.
    #[default]
    Statement,
    /// Before a write whose commit creates the table in the catalog.
    BeforeCommit,
    /// Before a write whose commit does not reach the catalog: the catalog checks that it can
    /// create the table and changes nothing.
    BeforeWrite,
    /// After such a write: the catalog creates the table, whose files are in place.
    AfterWrite,
}

impl CreateTablePhase {
    /// Whether the statement has yet to write the table's rows.
    pub fn precedes_write(self) -> bool {
        matches!(self, Self::BeforeCommit | Self::BeforeWrite)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CreateTableMetadataRequirement {
    None,
    LakeSource { mode: LakeSourceCreateMetadataMode },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LakeSourceCreateMetadataMode {
    PathManaged,
    CatalogCoordinated,
}

pub fn plain_lakehouse_create_table_metadata_requirement(
    options: &CreateTableOptions,
) -> CreateTableMetadataRequirement {
    // A write makes the first metadata itself.
    if options.phase == CreateTablePhase::Statement
        && options.format.eq_ignore_ascii_case("iceberg")
    {
        CreateTableMetadataRequirement::LakeSource {
            mode: LakeSourceCreateMetadataMode::PathManaged,
        }
    } else {
        CreateTableMetadataRequirement::None
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTableColumnOptions {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
    pub default: Option<String>,
    pub generated_always_as: Option<String>,
    pub identity: Option<CatalogTableColumnIdentity>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropTableOptions {
    pub if_exists: bool,
    pub purge: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateViewOptions {
    pub columns: Vec<CreateViewColumnOptions>,
    pub definition: String,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
    pub origin: ViewOrigin,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateViewColumnOptions {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CreateTemporaryViewOptions<I = ViewPlan> {
    pub input: I,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
    /// The data source backing the view, if it was created with `USING`.
    pub source: Option<TemporaryViewSource>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropViewOptions {
    pub if_exists: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DropTemporaryViewOptions {
    pub if_exists: bool,
}

/// Options for altering a table in a catalog.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum AlterTableOptions {
    AlterSnapshotReference {
        operation: lakeserve_common::spec::SnapshotReferenceOperation,
    },
    AlterIdentifierFields {
        names: Vec<Vec<String>>,
        drop: bool,
    },
    AlterPartitionSpec {
        add: Option<(CatalogPartitionField, Option<String>)>,
        drop: Option<CatalogPartitionField>,
    },
    SetPartitioning {
        partition_by: Vec<CatalogPartitionField>,
    },
    SetWriteOrder {
        order: Vec<lakeserve_common_datafusion::catalog::CatalogSortField>,
        distribution: Option<String>,
        #[serde(default)]
        case_sensitive: bool,
    },
    SetLocation {
        location: String,
    },
    ReplaceColumns {
        fields: datafusion::arrow::datatypes::Fields,
        #[serde(default)]
        case_sensitive: bool,
    },
    AlterColumns {
        changes: Vec<lakeserve_common::spec::ColumnChange<DataType>>,
        #[serde(default)]
        case_sensitive: bool,
    },
    SetTableProperties {
        properties: Vec<(String, String)>,
    },
    PublishMetadataLocation {
        properties: Vec<(String, String)>,
        publish_deadline: PublishDeadline,
    },
    UnsetTableProperties {
        keys: Vec<String>,
        if_exists: bool,
    },
    AlterColumnType {
        name: Vec<String>,
        data_type: DataType,
        #[serde(default)]
        case_sensitive: bool,
    },
    AlterColumnDefault {
        name: Vec<String>,
        default: Option<String>,
    },
    Index(lakeserve_source::lakesource::IndexOperation),
}

impl AlterTableOptions {
    pub fn publish_deadline(&self) -> Option<PublishDeadline> {
        match self {
            Self::PublishMetadataLocation {
                publish_deadline, ..
            } => Some(*publish_deadline),
            _ => None,
        }
    }
}

impl From<&AlterTableOptions> for lakeserve_source::lakesource::LakeSourceAlterTableOperation {
    fn from(options: &AlterTableOptions) -> Self {
        use lakeserve_source::lakesource::LakeSourceAlterTableOperation;
        match options {
            AlterTableOptions::Index(operation) => {
                LakeSourceAlterTableOperation::Index(operation.clone())
            }
            AlterTableOptions::AlterSnapshotReference { operation } => {
                LakeSourceAlterTableOperation::AlterSnapshotReference {
                    operation: operation.clone(),
                }
            }
            AlterTableOptions::AlterIdentifierFields { names, drop } => {
                LakeSourceAlterTableOperation::AlterIdentifierFields {
                    names: names.clone(),
                    drop: *drop,
                }
            }
            AlterTableOptions::AlterPartitionSpec { add, drop } => {
                LakeSourceAlterTableOperation::AlterPartitionSpec {
                    add: add.clone(),
                    drop: drop.clone(),
                }
            }
            AlterTableOptions::SetPartitioning { partition_by } => {
                LakeSourceAlterTableOperation::SetPartitioning {
                    partition_by: partition_by.clone(),
                }
            }
            AlterTableOptions::SetWriteOrder {
                order,
                distribution,
                case_sensitive,
            } => LakeSourceAlterTableOperation::SetWriteOrder {
                order: order.clone(),
                distribution: distribution.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::SetLocation { location } => {
                LakeSourceAlterTableOperation::SetLocation {
                    location: location.clone(),
                }
            }
            AlterTableOptions::ReplaceColumns {
                fields,
                case_sensitive,
            } => LakeSourceAlterTableOperation::ReplaceColumns {
                schema: std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(
                    fields.clone(),
                )),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::AlterColumns {
                changes,
                case_sensitive,
            } => LakeSourceAlterTableOperation::AlterColumns {
                changes: changes.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::SetTableProperties { properties }
            | AlterTableOptions::PublishMetadataLocation { properties, .. } => {
                LakeSourceAlterTableOperation::SetTableProperties {
                    changes: properties
                        .iter()
                        .map(|(key, value)| (key.clone(), Some(value.clone())))
                        .collect(),
                    if_exists: false,
                }
            }
            AlterTableOptions::UnsetTableProperties { keys, if_exists } => {
                LakeSourceAlterTableOperation::SetTableProperties {
                    changes: keys.iter().map(|key| (key.clone(), None)).collect(),
                    if_exists: *if_exists,
                }
            }
            AlterTableOptions::AlterColumnType {
                name,
                data_type,
                case_sensitive,
            } => LakeSourceAlterTableOperation::AlterColumnType {
                column_path: name.clone(),
                data_type: data_type.clone(),
                case_sensitive: *case_sensitive,
            },
            AlterTableOptions::AlterColumnDefault { name, default } => {
                LakeSourceAlterTableOperation::AlterColumnDefault {
                    column_path: name.clone(),
                    default: default.clone(),
                }
            }
        }
    }
}
