use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionConfig;
use datafusion_common::{Result, not_impl_err};
use lakeserve_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, TableSchemaVersion,
};
use lakeserve_common_datafusion::utils::object_path::url_to_object_path;
use uuid::Uuid;

use crate::append::ProducerCheckpoint;
use crate::datasource::{
    DataSource, DeleteInfo, MergeInfo, RowLevelTarget, SourceInfo, UpdateInfo,
};
use crate::lakeprocedure::LakeProcedureProvider;
use crate::lakerelation::LakeRelationProvider;
use crate::otlp;
use crate::otlp::proto::collector::trace::v1::ExportTraceServiceRequest;

/// Metadata about an existing lake source needed during logical planning.
#[derive(Debug, Clone)]
pub struct LakeSourceMetadata {
    pub schema: SchemaRef,
    /// Set this for the server to buffer small inserts into the table, along with a writer that
    /// takes appends (see [`crate::append`]).
    pub schema_version: Option<TableSchemaVersion>,
    pub properties: Vec<(String, String)>,
    /// Authoritative partitioning when available, including `Some(vec![])` for unpartitioned tables.
    pub partition_by: Option<Vec<CatalogPartitionField>>,
}

/// A column definition used when catalog DDL asks a lake source to create
/// storage metadata before registering the catalog object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeSourceCreateTableColumn {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
    pub default: Option<String>,
    pub generated_always_as: Option<String>,
    pub identity: Option<lakeserve_common_datafusion::catalog::CatalogTableColumnIdentity>,
}

/// The table that `DROP TABLE ... PURGE` drops, as its catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeSourcePurgeTableInfo {
    pub path: String,
    pub properties: Vec<(String, String)>,
}

/// What deleting the files of a purged table did with them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PurgedFiles {
    /// Files that were deleted.
    pub deleted: usize,
    /// Files that the table's metadata names but that were already gone.
    pub not_found: usize,
    /// Files that could not be deleted and are left in place.
    pub failed: usize,
}

impl std::fmt::Display for PurgedFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} deleted, {} not found, {} left",
            self.deleted, self.not_found, self.failed
        )
    }
}

/// Deletes the files of a purged table by absolute location, each in whichever of
/// `object_stores` holds it, leaving and logging those that cannot be deleted.
///
/// A location names its object as reads and writes name it (see [`url_to_object_path`]), so a
/// purge deletes the objects the writer created, partition escapes included.
pub async fn delete_files(
    object_stores: &dyn ObjectStoreRegistry,
    files: Vec<String>,
) -> PurgedFiles {
    use futures::StreamExt;
    use object_store::ObjectStoreExt as _;

    enum Deleted {
        Yes,
        NotFound,
        Failed,
    }

    let mut purged = PurgedFiles::default();
    let mut by_store: std::collections::HashMap<
        String,
        (Arc<dyn object_store::ObjectStore>, Vec<_>),
    > = std::collections::HashMap::new();
    for file in files {
        let url = match url::Url::parse(&file) {
            Ok(url) => url,
            Err(e) => {
                log::warn!("cannot delete {file}: {e}");
                purged.failed += 1;
                continue;
            }
        };
        let store_key = url[..url::Position::BeforePath].to_string();
        let path = match url_to_object_path(&url) {
            Ok(path) => path,
            Err(e) => {
                log::warn!("cannot delete {file}: {e}");
                purged.failed += 1;
                continue;
            }
        };
        match by_store.entry(store_key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => entry.get_mut().1.push(path),
            std::collections::hash_map::Entry::Vacant(entry) => match object_stores.get_store(&url)
            {
                Ok(store) => {
                    entry.insert((store, vec![path]));
                }
                Err(e) => {
                    log::warn!("cannot delete {file}: {e}");
                    purged.failed += 1;
                }
            },
        }
    }
    // Single deletes, many at once: for the hundreds of files a table usually has they finish
    // sooner than S3's multi-object delete, and S3 does not charge for deletes.
    let mut deletes: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = Deleted> + Send>>> =
        Vec::new();
    for (store, paths) in by_store.into_values() {
        for path in paths {
            let store = Arc::clone(&store);
            deletes.push(Box::pin(async move {
                match store.delete(&path).await {
                    Ok(()) => Deleted::Yes,
                    Err(object_store::Error::NotFound { .. }) => {
                        log::debug!("{path} of a purged table was already gone");
                        Deleted::NotFound
                    }
                    Err(e) => {
                        log::warn!("failed to delete {path} of a purged table: {e}");
                        Deleted::Failed
                    }
                }
            }));
        }
    }
    let outcomes = futures::stream::iter(deletes)
        .buffer_unordered(DELETE_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    for outcome in outcomes {
        match outcome {
            Deleted::Yes => purged.deleted += 1,
            Deleted::NotFound => purged.not_found += 1,
            Deleted::Failed => purged.failed += 1,
        }
    }
    purged
}

/// Deletes in flight at once while a purge deletes a table's files.
const DELETE_CONCURRENCY: usize = 64;

/// Information needed by a lake source to initialize storage metadata for a
/// plain catalog `CREATE TABLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeSourceCreateTableInfo {
    pub path: String,
    pub columns: Vec<LakeSourceCreateTableColumn>,
    pub comment: Option<String>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub properties: Vec<(String, String)>,
    pub replace: bool,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
}

impl LakeSourceCreateTableInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Storage metadata created by a lake source before catalog registration.
#[derive(Default)]
pub struct LakeSourceCreateTableResult {
    /// Ownership of a new metadata file, never one read from an existing table.
    pub staged_metadata: Option<(
        Box<dyn StagedTableMetadata>,
        lakeserve_common_datafusion::catalog::PublishDeadline,
    )>,
    pub properties: Vec<(String, String)>,
    /// Authoritative schema and partitioning when registering an existing table.
    pub schema: Option<SchemaRef>,
    pub partition_by: Option<Vec<CatalogPartitionField>>,
}

/// Deletes the staged metadata on drop unless a catalog request may have published it.
pub trait StagedTableMetadata: Send + Sync {
    fn submitted(&mut self) -> &mut bool;
}

#[derive(Debug, Default)]
pub struct LakeSourceAlterTableResult {
    /// Current logical partition transforms after format metadata has committed.
    pub partition_by: Option<Vec<CatalogPartitionField>>,
    /// The lake source committed catalog metadata together with the format metadata.
    pub catalog_updated: bool,
    /// Committed schema for catalogs that keep a copy of the table's columns.
    pub schema: Option<SchemaRef>,
    /// Property changes implied by the alteration, such as renamed statistics columns.
    pub properties: Vec<(String, String)>,
    /// Properties removed from the previous format metadata by the alteration.
    pub removed_properties: Vec<String>,
}

/// A row-level operation that requires lake-source-specific planning.
#[derive(Debug, Clone)]
pub enum RowLevelOperation {
    Truncate {
        target_plan: Arc<LogicalPlan>,
        target: Box<RowLevelTarget>,
    },
    Delete(Box<DeleteInfo>),
    Update(Box<UpdateInfo>),
    Merge(Box<MergeInfo>),
}

/// Physical files of the current snapshot, before applying row-level deletes.
/// The companion bytes can be shared by several indexes.
#[derive(Default, Debug)]
pub struct IndexCoverage {
    pub name: String,
    pub column: String,
    pub snapshot_id: Option<i64>,
    pub enabled: bool,
    pub files: u64,
    pub indexed_files: u64,
    pub unknown_files: u64,
    pub unreadable_files: u64,
    pub rows: u64,
    pub indexed_rows: u64,
    pub data_bytes: u64,
    pub indexed_data_bytes: u64,
    pub index_bytes: u64,
}

/// Named text index declarations map their name to one source column.
/// Keep this namespace specific to text when adding other index types.
pub const TEXT_INDEX_PREFIX: &str = "lakeserve.indexes.";

// The property names used by tables written before named indexes.
pub const EQUALITY_INDEX_COLUMN: &str = "lakeserve.index.equality.column";
pub const INVERTED_INDEX_COLUMN: &str = "lakeserve.index.inverted.column";
pub const TEXT_INDEX_COLUMN: &str = "lakeserve.index.text.column";

pub fn is_text_index_property(key: &str) -> bool {
    matches!(
        key,
        EQUALITY_INDEX_COLUMN | INVERTED_INDEX_COLUMN | TEXT_INDEX_COLUMN
    ) || key.starts_with(TEXT_INDEX_PREFIX)
}

/// Table-local index names are resolved against the committed table metadata.
/// Retry the operation after a conflict so IF [NOT] EXISTS stays meaningful.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, serde::Serialize, serde::Deserialize)]
pub enum IndexOperation {
    Create {
        name: String,
        column: String,
        if_not_exists: bool,
        case_sensitive: bool,
    },
    Drop {
        name: String,
        if_exists: bool,
        case_sensitive: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum LakeSourceAlterTableOperation {
    Index(IndexOperation),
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
        case_sensitive: bool,
    },
    SetLocation {
        location: String,
    },
    ReplaceColumns {
        schema: datafusion::arrow::datatypes::SchemaRef,
        case_sensitive: bool,
    },
    AlterColumns {
        changes: Vec<lakeserve_common::spec::ColumnChange<DataType>>,
        case_sensitive: bool,
    },
    /// Alters table properties (SET/UNSET TBLPROPERTIES).
    ///
    /// `changes` is a list of `(key, value)` pairs where `value` is `Some(v)` to set a property,
    /// or `None` to unset/remove it. When `if_exists` is `false`, implementations MUST error if
    /// an UNSET key is not present on the table; when `if_exists` is `true`, UNSET for a missing
    /// key is a no-op. The implementation is responsible for committing these changes to the
    /// underlying table storage (e.g., writing new Iceberg table metadata).
    SetTableProperties {
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    },
    /// Alters the type of a table column.
    AlterColumnType {
        column_path: Vec<String>,
        data_type: DataType,
        case_sensitive: bool,
    },
    /// Alters the default expression of a table column.
    AlterColumnDefault {
        column_path: Vec<String>,
        default: Option<String>,
    },
}

/// A lakehouse data source with table metadata, DML, and DDL semantics.
#[async_trait]
pub trait LakeSource: DataSource {
    /// Check the server setting before either a catalog or the source commits a declaration.
    fn validate_text_index(&self, _config: &SessionConfig) -> Result<()> {
        not_impl_err!("Text indexes require an Iceberg table")
    }

    fn relation_provider(self: Arc<Self>) -> Option<Arc<dyn LakeRelationProvider>> {
        None
    }

    fn procedure_provider(self: Arc<Self>) -> Option<Arc<dyn LakeProcedureProvider>> {
        None
    }

    /// Whether a table's own metadata defines its schema, rather than its catalog entry. Writes
    /// then call [`Self::infer_metadata`] even for tables whose catalog lists columns.
    fn owns_schema(&self) -> bool {
        false
    }

    /// The last batch that `producer` committed to the table (see
    /// [`ProducerBatch`](crate::append::ProducerBatch)), or `None` for a new producer. The table
    /// must still have the ID in the `schema_version` of `info`.
    async fn producer_checkpoint(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
        _producer: Uuid,
    ) -> Result<Option<ProducerCheckpoint>> {
        not_impl_err!("{} tables do not support producers", self.name())
    }

    /// Passes the rows that a request to `POST /v1/traces` adds to a table with the columns of
    /// `table` to `emit`, which fails when they need too much memory. Keep the batches small, a
    /// few megabytes. Rows are matched to the table's columns by name.
    ///
    /// All spans have a valid trace and span ID. By default they become rows of
    /// [`otlp::SPAN_COLUMNS`]. Override this for a format with columns of its own.
    fn otlp_spans(
        &self,
        request: &ExportTraceServiceRequest,
        table: &Schema,
        emit: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        otlp::spans(request, table, emit)
    }

    /// Infers table metadata for planning without requiring callers to construct a read source.
    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        Ok(LakeSourceMetadata {
            schema: self.infer_schema(ctx, info).await?,
            schema_version: None,
            properties: vec![],
            partition_by: None,
        })
    }

    /// Named indexes and their coverage, optionally checking the companions themselves.
    async fn index_coverage(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
        _verify: bool,
    ) -> Result<Vec<IndexCoverage>> {
        Ok(vec![])
    }

    /// Returns public table properties from the current storage metadata.
    async fn table_properties(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Vec<(String, String)>> {
        Ok(self.infer_metadata(ctx, info).await?.properties)
    }

    /// Creates storage metadata for a plain catalog `CREATE TABLE` before the
    /// catalog object is registered. Lake sources that do not need storage metadata
    /// at DDL time can keep the default no-op.
    async fn create_table_metadata(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        config: &SessionConfig,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let _ = (runtime_env, config, info);
        Ok(LakeSourceCreateTableResult::default())
    }

    /// Lists the files that dropping the table with `PURGE` deletes once the catalog has
    /// dropped it, and fails if the table does not allow them to be deleted.
    async fn purge_table_files(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        info: LakeSourcePurgeTableInfo,
    ) -> Result<Vec<String>> {
        let _ = (runtime_env, info);
        not_impl_err!(
            "DROP TABLE ... PURGE is not yet implemented for lake source '{}'",
            self.name()
        )
    }

    /// Creates a logical plan for a row-level operation.
    async fn plan_row_level_operation(
        &self,
        ctx: &dyn Session,
        operation: RowLevelOperation,
    ) -> Result<LogicalPlan> {
        let _ = ctx;
        match operation {
            RowLevelOperation::Truncate { .. } => not_impl_err!(
                "TRUNCATE TABLE is not yet implemented for lake source '{}'",
                self.name()
            ),
            RowLevelOperation::Delete(_) => not_impl_err!(
                "DELETE is not yet implemented for lake source '{}'",
                self.name()
            ),
            RowLevelOperation::Update(_) => not_impl_err!(
                "UPDATE is not yet implemented for lake source '{}'",
                self.name()
            ),
            RowLevelOperation::Merge(_) => not_impl_err!(
                "MERGE is not yet implemented for lake source '{}'",
                self.name()
            ),
        }
    }

    /// Alters storage metadata for an existing lake source.
    async fn alter_table(
        &self,
        ctx: &TaskContext,
        path: &str,
        operation: LakeSourceAlterTableOperation,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<LakeSourceAlterTableResult> {
        let _ = lakehouse_table;
        let runtime_env = ctx.runtime_env();
        match operation {
            LakeSourceAlterTableOperation::AlterSnapshotReference { .. }
            | LakeSourceAlterTableOperation::Index(_)
            | LakeSourceAlterTableOperation::AlterIdentifierFields { .. }
            | LakeSourceAlterTableOperation::AlterPartitionSpec { .. }
            | LakeSourceAlterTableOperation::SetPartitioning { .. }
            | LakeSourceAlterTableOperation::SetWriteOrder { .. }
            | LakeSourceAlterTableOperation::SetLocation { .. }
            | LakeSourceAlterTableOperation::ReplaceColumns { .. }
            | LakeSourceAlterTableOperation::AlterColumns { .. } => not_impl_err!(
                "Column alteration not supported for lake source '{}'",
                self.name()
            ),
            LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
                self.alter_table_properties(runtime_env, path, changes, if_exists)
                    .await
            }
            LakeSourceAlterTableOperation::AlterColumnType {
                column_path,
                data_type,
                ..
            } => {
                self.alter_table_column_type(runtime_env, path, column_path, data_type)
                    .await
            }
            LakeSourceAlterTableOperation::AlterColumnDefault {
                column_path,
                default,
            } => {
                self.alter_table_column_default(runtime_env, path, column_path, default)
                    .await
            }
        }?;
        Ok(LakeSourceAlterTableResult::default())
    }

    /// Alters table properties (SET/UNSET TBLPROPERTIES).
    ///
    /// `changes` is a list of `(key, value)` pairs where `value` is `Some(v)` to set a property,
    /// or `None` to unset/remove it. When `if_exists` is `false`, implementations MUST error if
    /// an UNSET key is not present on the table; when `if_exists` is `true`, UNSET for a missing
    /// key is a no-op. The implementation is responsible for committing these changes to the
    /// underlying table storage (e.g., writing new Iceberg table metadata).
    async fn alter_table_properties(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        path: &str,
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    ) -> Result<()> {
        let _ = (runtime_env, path, changes, if_exists);
        not_impl_err!(
            "Table properties alteration not supported for lake source '{}'",
            self.name()
        )
    }

    /// Alters the type of a table column.
    async fn alter_table_column_type(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        path: &str,
        column_path: Vec<String>,
        data_type: DataType,
    ) -> Result<()> {
        let _ = (runtime_env, path, column_path, data_type);
        not_impl_err!(
            "Column type alteration not supported for lake source '{}'",
            self.name()
        )
    }

    /// Alters the default expression of a table column.
    async fn alter_table_column_default(
        &self,
        runtime_env: Arc<RuntimeEnv>,
        path: &str,
        column_path: Vec<String>,
        default: Option<String>,
    ) -> Result<()> {
        let _ = (runtime_env, path, column_path, default);
        not_impl_err!(
            "Column default alteration not supported for lake source '{}'",
            self.name()
        )
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};
    use url::Url;

    use super::delete_files;

    #[tokio::test]
    async fn a_purge_deletes_the_objects_the_writer_created_in_escaped_partition_directories() {
        let store = Arc::new(InMemory::new());
        let object_stores = DefaultObjectStoreRegistry::new();
        object_stores.register_store(&Url::parse("s3://bucket").unwrap(), store.clone());
        // The keys the writer creates for the partition values `a:b` and `x y`.
        let written = ["t/data/col=a%3Ab/f.parquet", "t/data/col=x+y/f.parquet"];
        for key in written {
            store
                .put(&Path::parse(key).unwrap(), PutPayload::from_static(b"x"))
                .await
                .unwrap();
        }
        let files = written
            .iter()
            .map(|key| format!("s3://bucket/{key}"))
            .chain(std::iter::once(
                "s3://bucket/t/data/gone.parquet".to_string(),
            ))
            .collect();
        let purged = delete_files(&object_stores, files).await;
        // A store may answer that an object that is not there was deleted, as S3 does.
        assert_eq!(purged.deleted + purged.not_found, 3, "{purged:?}");
        assert_eq!(purged.failed, 0, "{purged:?}");
        for key in written {
            assert!(
                store.head(&Path::parse(key).unwrap()).await.is_err(),
                "{key}"
            );
        }
    }
}
