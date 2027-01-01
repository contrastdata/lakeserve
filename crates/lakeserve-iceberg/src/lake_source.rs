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

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, internal_err, not_impl_err, plan_err};
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::execution::SessionState;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::{LogicalPlan, TableScan, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_expr::expr::Sort;
use datafusion_expr::{Expr, Extension, UserDefinedLogicalNodeCore};
use educe::Educe;
use lakeserve_catalog::error::{CatalogError, CatalogObject};
use lakeserve_common::storage_credentials::StorageCredentials;
use lakeserve_common_datafusion::catalog::iceberg::is_iceberg_table_marker;
use lakeserve_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, PREVIOUS_METADATA_LOCATION_KEY, metadata_location_value,
};
use lakeserve_common_datafusion::catalog::{
    BucketBy, CatalogPartitionField, CommitAuthority, LakehouseExecutionContext,
    MetadataPointerAuthority, ScanAuthority,
};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_common_datafusion::variant::with_variant_extension_if_marked_storage;
use lakeserve_data_source::options::ResolveOptions;
use lakeserve_source::append::ProducerCheckpoint;
use lakeserve_source::datasource::{
    DataSource, FileSample, OptionLayer, PhysicalSinkMode, SinkInfo, SinkMode, SourceInfo,
    find_path_in_options,
};
use lakeserve_source::lakeprocedure::LakeProcedureProvider;
use lakeserve_source::lakerelation::{
    LakeRelation, LakeRelationProvider, LakeRelationResolution, LakeTableSelection,
};
use lakeserve_source::lakesource::{
    LakeSource, LakeSourceAlterTableOperation, LakeSourceCreateTableColumn,
    LakeSourceCreateTableInfo, LakeSourceCreateTableResult, LakeSourceMetadata,
    LakeSourcePurgeTableInfo, RowLevelOperation,
};
use log::warn;
use object_store::ObjectStoreExt;
use url::Url;

use crate::cache::IcebergMetadataCache;
use crate::catalog_support::commit::IcebergCatalogCommitCoordinator;
use crate::datasource::position_deletes::read_deletes_by;
use crate::datasource::scan::IcebergScan;
use crate::datasource::type_converter::{
    ICEBERG_ARROW_FIELD_DOC_KEY, arrow_schema_to_iceberg, iceberg_schema_to_arrow,
};
use crate::io::StoreContext;
use crate::logical::IcebergTableSource;
use crate::metadata_relation::{IcebergMetadataRelationType, metadata_relation_provider};
use crate::operations::CommitBranch;
use crate::operations::bootstrap::{
    NewTableMetadataStyle, prepare_empty_table_metadata, prepare_empty_table_replacement,
};
use crate::operations::metadata_commit::{
    PreviousMetadataFile, delete_removed_metadata_files, previous_metadata_log_entry,
    push_metadata_log,
};
use crate::operations::staged::{StagedTable, TableDefinition};
use crate::operations::statistics_file::{
    FREQUENT_ITEMS_STRIDE, THETA_SKETCH_BLOB, WRITE_FREQUENT_ITEMS_SAMPLE, frequent_items_stride,
    listed_column_groups, snapshot_statistics_file,
};
use crate::options::r#gen::{IcebergReadOptions, IcebergWriteOptions};
use crate::options::{check_changes, check_snapshot_selection};
use crate::physical_plan::action_schema::iceberg_action_schema;
use crate::physical_plan::commit::commit_exec::replaced_table_error;
use crate::physical_plan::commit::validation::{CommitValidation, ConflictFilter, IsolationLevel};
use crate::physical_plan::plan_builder::{IcebergPlanBuilder, IcebergTableConfig};
use crate::physical_plan::write_context::{
    input_schema_with_logical_metadata, prepare_iceberg_write_context,
};
use crate::physical_plan::{IcebergWriterExecOptions, WriteStatisticsOptions};
use crate::schema_evolution::SchemaEvolver;
use crate::spec::types::{ListType, MapType, NestedField, StructType, Type};
use crate::spec::{
    NullOrder, PartitionSpec, Schema, Snapshot, SortDirection, SortOrder, TableMetadata, Transform,
};
use crate::table::metadata_loader::{
    encode_metadata_file, load_metadata_file_bytes, metadata_file_extension_from_properties,
    metadata_file_version_from_path, metadata_location_to_object_path_string,
    table_metadata_location, write_version_hint,
};
use crate::table::{Table, find_latest_metadata_file};
use crate::utils::external_error;
use crate::utils::metadata::metadata_files_for_version;
use crate::utils::partition_transform::{
    catalog_partition_field_from_iceberg, format_partition_expr, format_partition_exprs,
    iceberg_transform_from_partition_field, partition_field_name,
};

const MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES: usize = 5;

/// Iceberg implementation of [`LakeSource`].
#[derive(Debug, Default)]
pub struct IcebergLakeSource;

#[async_trait]
impl DataSource for IcebergLakeSource {
    fn name(&self) -> &str {
        "iceberg"
    }

    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        Some(self)
    }

    fn sample_files(
        &self,
        source: &Arc<dyn TableSource>,
        sample: FileSample,
    ) -> Option<Arc<dyn TableSource>> {
        let source = source.downcast_ref::<IcebergTableSource>()?;
        Some(Arc::new(source.with_file_sample(sample)))
    }

    fn with_metadata_columns(
        &self,
        source: &Arc<dyn TableSource>,
        names: &HashSet<String>,
    ) -> Result<Arc<dyn TableSource>> {
        Ok(match source.downcast_ref::<IcebergTableSource>() {
            Some(source) => Arc::new(source.with_metadata_columns(names)?),
            None => Arc::clone(source),
        })
    }

    fn plans_alike(&self, a: &Arc<dyn TableSource>, b: &Arc<dyn TableSource>) -> bool {
        match (
            a.downcast_ref::<IcebergTableSource>(),
            b.downcast_ref::<IcebergTableSource>(),
        ) {
            (Some(a), Some(b)) => a.plans_as(b),
            _ => false,
        }
    }

    async fn planned_files(
        &self,
        scan: &TableScan,
        ctx: &dyn Session,
    ) -> Result<Option<Arc<dyn Any + Send + Sync>>> {
        let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() else {
            return Ok(None);
        };
        let kept = source
            .scan()
            .kept_files(
                ctx,
                scan.projection.as_ref(),
                &unnormalize_cols(scan.filters.clone()),
                scan.fetch,
            )
            .await?;
        Ok(kept.map(|kept| kept as Arc<dyn Any + Send + Sync>))
    }

    fn read_files_by(
        &self,
        runtime: &RuntimeEnv,
        config: &SessionConfig,
        groups: &mut [FileGroup],
    ) -> Result<()> {
        read_deletes_by(runtime, config, groups)
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let scan = build_iceberg_scan(ctx, info).await?;
        Ok(Arc::new(IcebergTableSource::new(scan)))
    }

    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<datafusion::arrow::datatypes::SchemaRef> {
        Ok(self.create_source(ctx, info).await?.schema())
    }

    async fn create_writer(&self, _ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        crate::scoped::reject_storage_option_layers(&info.options, "Iceberg writes")?;
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("missing path in Iceberg table options");
        };
        let SinkInfo {
            input,
            sql_insert,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            options,
            lakehouse_table,
        } = info;
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Iceberg format");
        }

        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(IcebergWriteNode::new(
                Arc::new(input),
                IcebergWriteNodeOptions {
                    output: if sql_insert {
                        CommandOutput::Empty
                    } else {
                        CommandOutput::Count
                    },
                    path,
                    mode,
                    partition_by,
                    bucket_by,
                    sort_order,
                    options,
                    lakehouse_table,
                    planned_metadata_location: None,
                    defer_commit: false,
                    target_file_size: None,
                    preserve_input_partitions: false,
                    expected_table_uuid: None,
                    initial_frequency_stride: None,
                },
            )?),
        }))
    }
}

/// The snapshot that a name after a table's selects, as Iceberg's Spark catalog reads it.
fn table_selection(name: &str) -> Option<LakeTableSelection> {
    let option = |key: &str, value: &str| vec![(key.to_string(), value.to_string())];
    if let Some(branch) = name.strip_prefix("branch_") {
        return Some(LakeTableSelection {
            read_options: option("branch", branch),
            write_options: Some(option("branch", branch)),
        });
    }
    let number = |prefix| {
        name.strip_prefix(prefix)
            .filter(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
    };
    let read_options = if let Some(tag) = name.strip_prefix("tag_") {
        option("tag", tag)
    } else if let Some(id) = number("snapshot_id_") {
        option("snapshot-id", id)
    } else {
        option("as-of-timestamp", number("at_timestamp_")?)
    };
    Some(LakeTableSelection {
        read_options,
        write_options: None,
    })
}

#[async_trait]
impl LakeRelationProvider for IcebergLakeSource {
    fn resolve_relation(&self, name: &str) -> LakeRelationResolution {
        let Some(relation_type) = IcebergMetadataRelationType::parse(name) else {
            return match table_selection(name) {
                Some(selection) => LakeRelationResolution::Selected(selection),
                None => LakeRelationResolution::Unrecognized,
            };
        };
        LakeRelationResolution::Supported(LakeRelation::new(
            relation_type.name(),
            relation_type.access(),
            relation_type.time_travel(),
        ))
    }

    async fn create_relation(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
        relation: LakeRelation,
    ) -> Result<Arc<dyn TableSource>> {
        let relation_type =
            IcebergMetadataRelationType::parse(relation.name()).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Unknown Iceberg metadata table: {}",
                    relation.name()
                ))
            })?;
        crate::scoped::reject_storage_option_layers(&info.options, "Iceberg metadata tables")?;
        if relation_type == IcebergMetadataRelationType::Changes {
            let (table, options) =
                load_iceberg_read_table(ctx, info, IcebergReadPurpose::Changes).await?;
            let scan = table.changes(&options, reads_string_views(ctx))?;
            return Ok(Arc::new(IcebergTableSource::new(Arc::new(scan))));
        }
        let read = resolve_iceberg_read(
            ctx,
            info,
            IcebergReadPurpose::MetadataRelation,
            VendedCredentialUse::NotApplied,
        )
        .await?;
        Ok(datafusion::datasource::provider_as_source(
            metadata_relation_provider(
                ctx,
                read.table_url,
                read.metadata_location,
                relation_type,
                &read.options,
            )
            .await?,
        ))
    }
}

#[async_trait]
impl LakeSource for IcebergLakeSource {
    fn validate_text_index(&self, config: &datafusion::prelude::SessionConfig) -> Result<()> {
        require_text_indexes(config)
    }

    fn relation_provider(self: Arc<Self>) -> Option<Arc<dyn LakeRelationProvider>> {
        Some(self)
    }

    fn procedure_provider(self: Arc<Self>) -> Option<Arc<dyn LakeProcedureProvider>> {
        Some(self)
    }

    async fn index_coverage(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
        verify: bool,
    ) -> Result<Vec<lakeserve_source::lakesource::IndexCoverage>> {
        if verify {
            require_text_indexes(ctx.config())?;
        }
        let (table, _) =
            load_iceberg_read_table(ctx, info, IcebergReadPurpose::MetadataRelation).await?;
        crate::equality_index::coverage::coverage(ctx, &table, verify).await
    }

    async fn table_properties(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Vec<(String, String)>> {
        validate_iceberg_lakehouse_storage_access(info.lakehouse_table.as_ref())?;
        crate::scoped::reject_storage_option_layers(&info.options, "Iceberg table properties")?;
        let table_url = Self::parse_table_url(info.paths).await?;
        let metadata_location = resolve_iceberg_metadata_location(
            info.lakehouse_table.as_ref(),
            metadata_location_from_options(&info.options),
            catalog_managed_iceberg_from_options(&info.options),
        )?;
        let table = Table::load_with_metadata_location(
            ctx.runtime_env().as_ref(),
            IcebergMetadataCache::of(ctx.config())?.as_ref(),
            table_url,
            metadata_location,
        )
        .await?;
        let metadata = table.metadata();
        let mut properties = metadata.properties.clone();
        let file_format = properties
            .get("write.format.default")
            .map(String::as_str)
            .unwrap_or("parquet");
        properties.insert("format".to_string(), format!("iceberg/{file_format}"));
        properties.insert(
            "format-version".to_string(),
            (metadata.format_version as u8).to_string(),
        );
        properties.insert(
            "current-snapshot-id".to_string(),
            metadata
                .current_snapshot()
                .map(|snapshot| snapshot.snapshot_id().to_string())
                .unwrap_or_else(|| "none".to_string()),
        );
        // These properties describe the schema and sort order, not user properties.
        properties.remove("sort-order");
        properties.remove("identifier-fields");
        let schema = metadata.current_schema().ok_or_else(|| {
            DataFusionError::Plan("Iceberg table has no current schema".to_string())
        })?;
        if let Some(order) = metadata
            .sort_orders
            .iter()
            .find(|order| order.order_id == i64::from(metadata.default_sort_order_id.unwrap_or(0)))
            && !order.is_unsorted()
        {
            properties.insert(
                "sort-order".to_string(),
                describe_sort_order(order, schema)?,
            );
        }
        let mut identifiers = schema
            .identifier_field_ids()
            .map(|id| {
                schema.name_by_field_id(id).ok_or_else(|| {
                    DataFusionError::Plan(format!("Iceberg identifier field {id} does not exist"))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if !identifiers.is_empty() {
            identifiers.sort_unstable();
            properties.insert(
                "identifier-fields".to_string(),
                format!("[{}]", identifiers.join(",")),
            );
        }
        Ok(properties.into_iter().collect())
    }

    fn owns_schema(&self) -> bool {
        true
    }

    async fn producer_checkpoint(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
        producer: uuid::Uuid,
    ) -> Result<Option<ProducerCheckpoint>> {
        let Some(state) = ctx.as_any().downcast_ref::<SessionState>() else {
            return internal_err!("producer checkpoints need a session state");
        };
        let Some((table, (uuid, _))) = info
            .lakehouse_table
            .as_ref()
            .and_then(|table| Some((table.catalog_table(), table.schema_version?)))
        else {
            return internal_err!("producer checkpoints need a table of a catalog");
        };
        let properties = info
            .options
            .iter()
            .find_map(|layer| match layer {
                OptionLayer::TablePropertyList { items } => Some(items.as_slice()),
                _ => None,
            })
            .unwrap_or_default();
        let ctx = SessionContext::new_with_state(state.clone());
        crate::producer::checkpoint(&ctx, table, uuid, properties, producer).await
    }

    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        // A procedure binds its WHERE clause here before selecting the files.
        // Do not prefetch unfiltered manifests or statistics for that schema.
        let maintenance = info.lakehouse_table.as_ref().is_some_and(|table| {
            table.operation == lakeserve_common_datafusion::catalog::LakehouseOperation::Maintenance
        });
        let scan = if maintenance {
            Arc::new(resolve_iceberg_scan(ctx, info).await?)
        } else {
            build_iceberg_scan(ctx, info).await?
        };
        Ok(LakeSourceMetadata {
            schema: scan.schema(),
            schema_version: scan.schema_version(),
            properties: vec![],
            partition_by: None,
        })
    }

    async fn plan_row_level_operation(
        &self,
        _ctx: &dyn Session,
        operation: RowLevelOperation,
    ) -> Result<LogicalPlan> {
        match operation {
            RowLevelOperation::Truncate {
                target_plan,
                target,
            } => {
                let (mode, snapshot_id) = crate::logical::row_level::target_write_state(
                    &target_plan,
                    lakeserve_source::datasource::RowLevelCommand::Truncate,
                )?;
                let node = lakeserve_logical_plan::row_level::RowLevelWriteNode::new_truncate(
                    target_plan,
                    mode,
                    *target,
                )?
                .with_expected_snapshot_id(Some(snapshot_id));
                Ok(LogicalPlan::Extension(datafusion_expr::Extension {
                    node: Arc::new(node),
                }))
            }
            RowLevelOperation::Delete(info) => crate::logical::delete::expand_delete_node(*info),
            RowLevelOperation::Update(info) => crate::logical::update::expand_update_node(*info),
            RowLevelOperation::Merge(info) => crate::logical::merge::expand_merge_node(*info),
        }
    }

    async fn purge_table_files(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        info: LakeSourcePurgeTableInfo,
    ) -> Result<Vec<String>> {
        let LakeSourcePurgeTableInfo { path, properties } = info;
        let Some(metadata_location) = metadata_location_from_properties(&properties) else {
            return plan_err!("Iceberg table has no metadata location: {path}");
        };
        let table_url = Self::parse_table_url(vec![path]).await?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&table_url)
            .map_err(external_error)?;
        crate::operations::purge::reachable_files(&table_url, &object_store, &metadata_location)
            .await
    }

    async fn create_table_metadata(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        config: &datafusion::prelude::SessionConfig,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let LakeSourceCreateTableInfo {
            path,
            columns,
            comment,
            partition_by,
            mut properties,
            replace,
            lakehouse_table,
        } = info;
        // Iceberg keeps a table's comment as its `comment` property.
        if let Some(comment) = comment
            && !properties
                .iter()
                .any(|(key, _)| key.eq_ignore_ascii_case("comment"))
        {
            properties.push(("comment".to_string(), comment));
        }
        let table_url = Self::parse_table_url(vec![path]).await?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&table_url)
            .map_err(external_error)?;
        // A catalog that holds the table's metadata pointer decides whether the table exists:
        // a replace starts from the metadata it points at, and files a dropped table left at
        // the location do not stop a create.
        let pointer_catalog = lakehouse_table.as_ref().filter(|context| {
            context.commit == CommitAuthority::IcebergMetadataLocationCas && !columns.is_empty()
        });
        let previous_pointer = match pointer_catalog.filter(|_| replace) {
            Some(context) => catalog_pointer_location(config, context.catalog_table()).await?,
            None => None,
        };
        let metadata_file = if pointer_catalog.is_some() {
            previous_pointer
                .as_deref()
                .map(metadata_location_to_object_path_string)
                .transpose()?
        } else {
            match find_latest_metadata_file(&object_store, &table_url).await {
                Ok(file) => Some(file),
                Err(DataFusionError::External(error))
                    if matches!(
                        error.downcast_ref(),
                        Some(CatalogError::NotFound(CatalogObject::TableMetadata, _))
                    ) =>
                {
                    None
                }
                Err(err) => return Err(err),
            }
        };
        let existing_metadata = if let Some(file) = metadata_file {
            let bytes = load_metadata_file_bytes(&object_store, &file).await?;
            let metadata = TableMetadata::from_json(&bytes).map_err(external_error)?;
            if columns.is_empty() && !replace {
                let location = table_metadata_location(&table_url, &file)?;
                let schema = metadata
                    .current_schema()
                    .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".to_string()))?;
                return Ok(LakeSourceCreateTableResult {
                    schema: Some(Arc::new(
                        crate::datasource::type_converter::iceberg_schema_to_spark_arrow(schema)?,
                    )),
                    partition_by: Some(partition_columns_from_table_metadata(&metadata)?),
                    properties: vec![(METADATA_LOCATION_UNDERSCORE_KEY.to_string(), location)],
                    ..Default::default()
                });
            }
            if !replace {
                return plan_err!("Iceberg table metadata already exists at path: {table_url}");
            }
            Some((file, metadata))
        } else if columns.is_empty() && !replace {
            return plan_err!("Iceberg CREATE TABLE requires at least one column");
        } else {
            None
        };
        let arrow_schema = create_table_arrow_schema(columns)?;
        let mut iceberg_schema = arrow_schema_to_iceberg(&arrow_schema)?;
        iceberg_schema = if let Some((_, metadata)) = existing_metadata.as_ref() {
            SchemaEvolver::assign_replacement_schema_ids(&iceberg_schema, metadata)?
        } else {
            SchemaEvolver::assign_schema_field_ids(&iceberg_schema)?
        };
        if iceberg_schema.fields().iter().any(|field| field.id == 0) {
            return plan_err!("Invalid Iceberg schema: field id 0 detected after assignment");
        }

        let mut partition_spec = create_table_partition_spec(&iceberg_schema, &partition_by)?;
        if let Some((_, metadata)) = existing_metadata.as_ref() {
            partition_spec = partition_spec
                .assign_ids(metadata)
                .map_err(DataFusionError::Plan)?;
        }
        let table_properties = iceberg_table_properties_from_catalog_create(properties)?;
        let store_ctx = StoreContext::new(object_store, &table_url)?;
        let style = if lakehouse_table.is_some() {
            NewTableMetadataStyle::Uuid
        } else {
            NewTableMetadataStyle::Hadoop
        };
        let prepared = if let Some((metadata_file, previous_metadata)) = existing_metadata.as_ref()
        {
            prepare_empty_table_replacement(
                &table_url,
                iceberg_schema,
                partition_spec,
                &table_properties,
                previous_metadata,
                metadata_file,
                style,
            )?
        } else {
            prepare_empty_table_metadata(
                &table_url,
                iceberg_schema,
                partition_spec,
                &table_properties,
                style,
            )?
        };
        let mut result = LakeSourceCreateTableResult::default();
        let (file, json) = if style == NewTableMetadataStyle::Uuid {
            let deadline = lakeserve_common_datafusion::catalog::PublishDeadline::start();
            let mut uploads = crate::operations::write::uncommitted::UncommittedFiles::default();
            let written = prepared.stage(&store_ctx, &mut uploads).await?;
            result.staged_metadata = Some((Box::new(uploads), deadline));
            written
        } else {
            let written = prepared.publish(&store_ctx).await?;
            (written.metadata_file, written.metadata_json)
        };
        let metadata_location = table_url.join(&file).map_err(external_error)?.to_string();
        if let Some(cache) = config.get_extension::<crate::cache::IcebergMetadataCache>() {
            cache.insert_written_metadata(&metadata_location, &json);
        }
        result.properties.push((
            METADATA_LOCATION_UNDERSCORE_KEY.to_string(),
            metadata_location,
        ));
        if let Some(location) = previous_pointer {
            result
                .properties
                .push((PREVIOUS_METADATA_LOCATION_KEY.to_string(), location));
        }
        Ok(result)
    }

    async fn alter_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        operation: LakeSourceAlterTableOperation,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<lakeserve_source::lakesource::LakeSourceAlterTableResult> {
        if let LakeSourceAlterTableOperation::AlterSnapshotReference { operation } = operation {
            let properties = if let Some(context) = lakehouse_table.as_ref() {
                let manager = ctx.extension::<lakeserve_catalog::manager::CatalogManager>()?;
                let status = manager
                    .get_table(context.catalog_table())
                    .await
                    .map_err(external_error)?;
                match status.kind {
                    lakeserve_common_datafusion::catalog::TableKind::Table {
                        properties, ..
                    } => properties,
                    _ => return plan_err!("Snapshot references require an Iceberg table"),
                }
            } else {
                vec![]
            };
            let table_url = Self::parse_table_url(vec![path.to_string()]).await?;
            crate::procedure::snapshot::commit_snapshot_operation(
                ctx,
                &table_url,
                &properties,
                lakehouse_table.as_ref(),
                crate::procedure::snapshot::SnapshotOperation::AlterReference(operation),
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .await?;
            return Ok(lakeserve_source::lakesource::LakeSourceAlterTableResult {
                catalog_updated: true,
                ..Default::default()
            });
        }
        if let Some(context) = lakehouse_table.as_ref()
            && context.commit != CommitAuthority::Filesystem
        {
            crate::ddl::alter_catalog_table(ctx, path, &operation, context).await?;
            return Ok(lakeserve_source::lakesource::LakeSourceAlterTableResult {
                catalog_updated: true,
                ..Default::default()
            });
        }
        if matches!(operation, LakeSourceAlterTableOperation::SetLocation { .. }) {
            return not_impl_err!("SET LOCATION is not supported for path-based Iceberg tables");
        }
        self.alter_path_table(ctx.runtime_env(), path, &operation)
            .await
    }
}

pub(crate) fn require_text_indexes(config: &datafusion::prelude::SessionConfig) -> Result<()> {
    if !IcebergMetadataCache::text_indexes_enabled(config) {
        return not_impl_err!(
            "Experimental Iceberg text indexes are disabled. Set iceberg.text_indexes = true \
             or LAKESERVE_ICEBERG__TEXT_INDEXES=true and restart the server to use CREATE INDEX ... USING text"
        );
    }
    Ok(())
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash, PartialOrd)]
pub struct IcebergWriteNodeOptions {
    pub output: CommandOutput,
    pub path: String,
    pub mode: SinkMode,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    /// Base metadata already used to plan an operation's input files and schema.
    pub planned_metadata_location: Option<String>,
    /// Leaves the writer action stream uncommitted for a coordinator-owned operation.
    pub defer_commit: bool,
    /// Operation-specific Parquet target size. Ordinary writes use the writer default.
    pub target_file_size: Option<u64>,
    /// Keep independently planned file groups together through their writers.
    pub preserve_input_partitions: bool,
    /// The UUID the table must have when the write commits: a buffered append, planned once its
    /// table is known by its UUID, fails as if the table were not found if it was replaced.
    pub expected_table_uuid: Option<uuid::Uuid>,
    /// If the table still has no rows, sample frequencies as an earlier writer
    /// of this buffered snapshot did. A populated table supplies its own stride.
    pub initial_frequency_stride: Option<u64>,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash, PartialOrd)]
pub struct IcebergWriteNode {
    input: Arc<LogicalPlan>,
    options: IcebergWriteNodeOptions,
    #[educe(PartialOrd(ignore))]
    schema: datafusion_common::DFSchemaRef,
}

impl IcebergWriteNode {
    pub fn new(input: Arc<LogicalPlan>, options: IcebergWriteNodeOptions) -> Result<Self> {
        let schema = if options.defer_commit {
            // Deferred writers feed action batches to a coordinator, not command results.
            Arc::new(datafusion_common::DFSchema::try_from(
                iceberg_action_schema()?.as_ref().clone(),
            )?)
        } else {
            options.output.df_schema()
        };
        Ok(Self {
            input,
            schema,
            options,
        })
    }

    pub fn options(&self) -> &IcebergWriteNodeOptions {
        &self.options
    }
}

impl UserDefinedLogicalNodeCore for IcebergWriteNode {
    fn name(&self) -> &str {
        "IcebergWrite"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &datafusion_common::DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "IcebergWrite: options={:?}", self.options)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Ok(Self {
            input: Arc::new(inputs.one()?),
            options: self.options.clone(),
            schema: self.schema.clone(),
        })
    }
}

fn describe_sort_order(order: &SortOrder, schema: &Schema) -> Result<String> {
    order
        .fields
        .iter()
        .map(|field| {
            let name = schema.name_by_field_id(field.source_id).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Iceberg sort field {} does not exist",
                    field.source_id
                ))
            })?;
            let expression = match field.transform {
                Transform::Identity => name.to_string(),
                Transform::Bucket(n) => format!("bucket({n}, {name})"),
                Transform::Truncate(width) => format!("truncate({name}, {width})"),
                Transform::Year => format!("years({name})"),
                Transform::Month => format!("months({name})"),
                Transform::Day => format!("days({name})"),
                Transform::Hour => format!("hours({name})"),
                transform => format!("{transform}({name})"),
            };
            let direction = match field.direction {
                SortDirection::Ascending => "ASC",
                SortDirection::Descending => "DESC",
            };
            let null_order = match field.null_order {
                NullOrder::First => "NULLS FIRST",
                NullOrder::Last => "NULLS LAST",
            };
            Ok(format!("{expression} {direction} {null_order}"))
        })
        .collect::<Result<Vec<_>>>()
        .map(|fields| fields.join(", "))
}

/// Iceberg accepts only UTC timestamp labels, while Lakeserve labels TIMESTAMP values with the
/// session time zone. Relabeling keeps the stored instants. The fields of an existing TIMESTAMP_NTZ
/// column of `table` keep a non-UTC zone, so that the write fails instead of storing the UTC
/// wall-clock time.
fn relabel_timestamps_as_utc(
    input: Arc<dyn ExecutionPlan>,
    table: Option<&ArrowSchema>,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{CastExpr, Column};
    use datafusion::physical_plan::projection::ProjectionExec;

    let schema = input.schema();
    let relabeled = schema
        .fields()
        .iter()
        .map(|field| {
            let target = table.and_then(|table| table.field_with_name(field.name()).ok());
            relabel_timestamp_field(field.as_ref(), target.map(|target| target.data_type()))
        })
        .collect::<Vec<_>>();
    if schema
        .fields()
        .iter()
        .zip(&relabeled)
        .all(|(field, relabeled)| field.data_type() == relabeled.data_type())
    {
        return Ok(input);
    }
    let expressions = schema
        .fields()
        .iter()
        .zip(relabeled)
        .enumerate()
        .map(|(index, (field, relabeled))| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            let expression: Arc<dyn PhysicalExpr> = if field.data_type() == relabeled.data_type() {
                column
            } else {
                Arc::new(CastExpr::new(column, relabeled.data_type().clone(), None))
            };
            (expression, field.name().clone())
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

/// Relabels TIMESTAMP values with UTC, including in nested fields, except where `target`, the
/// type of the existing column, is TIMESTAMP_NTZ.
fn relabel_timestamp_field(field: &ArrowField, target: Option<&DataType>) -> ArrowField {
    let data_type = match (field.data_type(), target) {
        (DataType::Timestamp(_, Some(_)), Some(DataType::Timestamp(_, None))) => {
            field.data_type().clone()
        }
        (DataType::Timestamp(unit, Some(tz)), _) if !matches!(tz.as_ref(), "UTC" | "+00:00") => {
            DataType::Timestamp(*unit, Some("UTC".into()))
        }
        (data_type, target) => relabel_nested_timestamp_fields(data_type, target),
    };
    field.clone().with_data_type(data_type)
}

/// Applies [`relabel_timestamp_field`] to the child fields of a struct, list or map type,
/// matching each child with the corresponding child of `target` when it has the same shape.
fn relabel_nested_timestamp_fields(data_type: &DataType, target: Option<&DataType>) -> DataType {
    let element = match target {
        Some(
            DataType::List(field)
            | DataType::ListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::LargeList(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _),
        ) => Some(field.data_type()),
        _ => None,
    };
    let transform_element = |field: &ArrowField| Arc::new(relabel_timestamp_field(field, element));
    match data_type {
        DataType::Struct(fields) => {
            let targets = match target {
                Some(DataType::Struct(targets)) => Some(targets),
                _ => None,
            };
            let transformed_fields = fields
                .iter()
                .map(|field| {
                    let target = targets
                        .and_then(|targets| targets.find(field.name()))
                        .map(|(_, target)| target.data_type());
                    Arc::new(relabel_timestamp_field(field.as_ref(), target))
                })
                .collect::<Fields>();
            DataType::Struct(transformed_fields)
        }
        DataType::List(field) => DataType::List(transform_element(field)),
        DataType::ListView(field) => DataType::ListView(transform_element(field)),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(transform_element(field), *size)
        }
        DataType::LargeList(field) => DataType::LargeList(transform_element(field)),
        DataType::LargeListView(field) => DataType::LargeListView(transform_element(field)),
        DataType::Map(field, sorted) => DataType::Map(transform_element(field), *sorted),
        _ => data_type.clone(),
    }
}

fn validate_scoped_overwrite_table(mode: &PhysicalSinkMode, table_exists: bool) -> Result<()> {
    if matches!(mode, PhysicalSinkMode::OverwritePartitions) && !table_exists {
        return plan_err!("Iceberg dynamic partition overwrite requires an existing table");
    }
    Ok(())
}

/// The metadata location the catalog records, or `None` if it does not know the table.
async fn catalog_pointer_location(
    config: &datafusion::prelude::SessionConfig,
    catalog_table: &[String],
) -> Result<Option<String>> {
    let manager = config
        .get_extension::<lakeserve_catalog::manager::CatalogManager>()
        .ok_or_else(|| DataFusionError::Internal("catalog manager not found".to_string()))?;
    let status = match manager.get_table_for_commit(catalog_table).await {
        Ok(status) => status,
        Err(CatalogError::NotFound(..)) => return Ok(None),
        Err(error) => return Err(external_error(error)),
    };
    let lakeserve_common_datafusion::catalog::TableKind::Table { properties, .. } = &status.kind
    else {
        return plan_err!("{} is not a table", catalog_table.join("."));
    };
    let Some(location) =
        metadata_location_value(properties.iter().map(|(k, v)| (k.as_str(), v.as_str())))
    else {
        return plan_err!(
            "catalog table {} has no Iceberg metadata location",
            catalog_table.join(".")
        );
    };
    Ok(Some(location.to_string()))
}

/// Whether the server keeps the statistics of the snapshots its writes commit
/// (`iceberg.statistics_on_write`).
fn statistics_on_write_enabled(ctx: &dyn Session) -> bool {
    crate::cache::IcebergMetadataCache::of(ctx.config())
        .is_ok_and(|cache| cache.statistics_on_write())
}

/// How the writers of a write whose snapshot holds only the rows written sketch them: counting
/// the frequencies of a sample of about [`WRITE_FREQUENT_ITEMS_SAMPLE`] of the estimated rows,
/// or none if there is no estimate.
fn replacing_statistics(input: &Arc<dyn ExecutionPlan>) -> WriteStatisticsOptions {
    let rows = datafusion::physical_plan::statistics::StatisticsContext::new()
        .compute(
            input.as_ref(),
            &datafusion::physical_plan::statistics::StatisticsArgs::new(),
        )
        .ok()
        .and_then(|statistics| statistics.num_rows.get_value().copied());
    WriteStatisticsOptions {
        replace: true,
        stride: rows.map(|rows| frequent_items_stride(rows as u64, WRITE_FREQUENT_ITEMS_SAMPLE)),
        groups: vec![],
    }
}

/// How the writers of a write sketch the rows they write, for the statistics of the snapshot it
/// commits, as Trino's Iceberg connector collects statistics on write: an overwrite sketches all
/// of the snapshot's rows; an append sketches the rows that its commit merges into the statistics
/// of the parent it commits onto, or that stand for the snapshot's rows if that parent holds
/// none. An append counts frequencies with the stride of the latest statistics, which the table's
/// metadata tells, so that the counts merge. Both sketch the groups of columns that the latest
/// statistics count, which the table's metadata lists too, so that the table keeps them; a new
/// table has none. Row-level writes and partition overwrites keep their parent's statistics, as
/// sketches can't remove the rows they delete.
fn statistics_on_write(
    mode: &PhysicalSinkMode,
    table: Option<&TableMetadata>,
    input: &Arc<dyn ExecutionPlan>,
    initial_frequency_stride: Option<u64>,
) -> Option<WriteStatisticsOptions> {
    let current = table.and_then(|table| Some((table, table.current_snapshot()?)));
    let groups = current
        .and_then(|(table, snapshot)| snapshot_statistics_file(table, snapshot.snapshot_id()))
        .map(|file| {
            listed_column_groups(file)
                .into_iter()
                .map(|(fields, _)| fields)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    match mode {
        PhysicalSinkMode::Overwrite
        | PhysicalSinkMode::ErrorIfExists
        | PhysicalSinkMode::IgnoreIfExists => Some(WriteStatisticsOptions {
            groups,
            ..replacing_statistics(input)
        }),
        PhysicalSinkMode::Append => {
            let stride = match current {
                Some((table, snapshot)) if !snapshot_is_empty(snapshot) => {
                    // A table with rows but no statistics keeps none.
                    let file = snapshot_statistics_file(table, snapshot.snapshot_id())?;
                    file.blob_metadata
                        .iter()
                        .find(|blob| blob.r#type == THETA_SKETCH_BLOB)
                        .and_then(|blob| blob.properties.get(FREQUENT_ITEMS_STRIDE)?.parse().ok())
                }
                _ => initial_frequency_stride.or_else(|| replacing_statistics(input).stride),
            };
            Some(WriteStatisticsOptions {
                replace: false,
                stride,
                groups,
            })
        }
        PhysicalSinkMode::OverwriteIf { .. } | PhysicalSinkMode::OverwritePartitions => None,
    }
}

fn snapshot_is_empty(snapshot: &crate::spec::Snapshot) -> bool {
    snapshot
        .summary()
        .additional_properties
        .get("total-records")
        .map(String::as_str)
        == Some("0")
}

pub(crate) async fn plan_iceberg_write(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &IcebergWriteNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::empty::EmptyExec;

    let IcebergWriteNodeOptions {
        output,
        path,
        mode,
        partition_by,
        bucket_by: _,
        // The writer orders rows by the table's own sort order.
        sort_order: _,
        options,
        lakehouse_table,
        planned_metadata_location,
        defer_commit,
        target_file_size,
        preserve_input_partitions,
        expected_table_uuid,
        initial_frequency_stride,
    } = node.options().clone();

    let replace = matches!(mode, SinkMode::Replace);
    let mut mode = match mode {
        SinkMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
        SinkMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        SinkMode::Append => PhysicalSinkMode::Append,
        SinkMode::Overwrite | SinkMode::Replace => PhysicalSinkMode::Overwrite,
        SinkMode::OverwriteIf { condition } => PhysicalSinkMode::OverwriteIf {
            source: condition.source.clone(),
            condition: Some(condition),
        },
        SinkMode::OverwritePartitions => PhysicalSinkMode::OverwritePartitions,
        SinkMode::AppendUnless { .. } => {
            return not_impl_err!("INSERT ... IF NOT EXISTS for Iceberg tables");
        }
    };
    validate_iceberg_lakehouse_storage_access(lakehouse_table.as_ref())?;
    let metadata_location = metadata_location_from_options(&options);
    let catalog_managed_table = catalog_managed_iceberg_from_options(&options);
    let (clean_options, table_properties) =
        split_iceberg_write_options_and_table_properties(options)?;
    let variant_shredding_option_presence =
        IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
    let iceberg_options = IcebergWriteOptions::resolve(ctx, clean_options)?;
    if let Some(overwrite_mode) = iceberg_options.overwrite_mode.as_deref() {
        match overwrite_mode.to_ascii_lowercase().as_str() {
            "dynamic"
                if matches!(mode, PhysicalSinkMode::Overwrite)
                    || matches!(&mode, PhysicalSinkMode::OverwriteIf { condition: Some(condition), .. }
                    if matches!(condition.expr, Expr::Literal(datafusion_common::ScalarValue::Boolean(Some(true)), _))) =>
            {
                mode = PhysicalSinkMode::OverwritePartitions;
            }
            "dynamic" | "static" => {}
            _ => return plan_err!("Invalid Iceberg overwrite-mode: {overwrite_mode}"),
        }
    }

    let WriteTarget {
        table_url,
        pointer_catalog_table,
        catalog_pointer,
        metadata_path: exists_res,
    } = WriteTarget::find(
        ctx,
        path,
        planned_metadata_location.as_deref(),
        metadata_location.as_deref(),
        catalog_managed_table,
        lakehouse_table.as_ref(),
    )
    .await?;
    let table_exists = exists_res.is_ok();

    match mode {
        PhysicalSinkMode::ErrorIfExists if table_exists => {
            return plan_err!("Iceberg table already exists at path: {table_url}");
        }
        PhysicalSinkMode::IgnoreIfExists if table_exists => {
            return Ok(Arc::new(EmptyExec::new(Arc::new(
                node.schema().as_arrow().clone(),
            ))));
        }
        _ => {}
    }

    let mut table = if let Ok(metadata_path) = &exists_res {
        Some(
            Table::load_with_metadata_location(
                ctx.runtime_env().as_ref(),
                IcebergMetadataCache::of(ctx.config())?.as_ref(),
                table_url.clone(),
                Some(metadata_path.clone()),
            )
            .await?,
        )
    } else {
        None
    };
    let branch = match table.as_ref().filter(|_| !replace) {
        Some(table) => CommitBranch::of_write(&iceberg_options, table.metadata())?,
        None => CommitBranch::of_new_table(&iceberg_options, &table_properties)?,
    };
    if let Some(table) = &mut table {
        table.read_through(&branch)?;
    }
    if let Some(expected) = expected_table_uuid
        && table.as_ref().and_then(|table| table.metadata().table_uuid) != Some(expected)
    {
        return Err(replaced_table_error(&table_url));
    }
    if expected_table_uuid.is_some()
        && let Some((_, schema_id)) = lakehouse_table.as_ref().and_then(|t| t.schema_version)
        && let Some(metadata) = table.as_ref().map(|t| t.metadata())
        && metadata.current_schema_id != schema_id
    {
        let prior = metadata.schemas.iter().find(|s| s.schema_id() == schema_id);
        let same_fields = prior
            .zip(metadata.current_schema())
            .is_some_and(|(before, now)| {
                before.fields().len() == now.fields().len()
                    && before
                        .fields()
                        .iter()
                        .all(|f| now.as_struct().field_by_id(f.id) == Some(f))
                    && before.identifier_field_ids().eq(now.identifier_field_ids())
            });
        if !same_fields {
            return plan_err!("table schema changed before the buffered insert committed");
        }
    }
    // Existing tables also pass their catalog properties on inserts. Only
    // check explicit definitions here when creating or replacing a table.
    if (!table_exists || replace)
        && table_properties
            .iter()
            .any(|(key, _)| crate::equality_index::index_property(key))
    {
        require_text_indexes(ctx.config())?;
    }
    let staged_table = if defer_commit || pointer_catalog_table.is_none() {
        None
    } else {
        let definition = || {
            staged_table_definition(
                &table_url,
                logical_input.schema().as_arrow(),
                &partition_by,
                &table_properties,
            )
        };
        match (&table, &mode) {
            (
                None,
                PhysicalSinkMode::ErrorIfExists
                | PhysicalSinkMode::IgnoreIfExists
                | PhysicalSinkMode::Append,
            ) => Some(StagedTable::create(definition()?)?),
            (None, PhysicalSinkMode::Overwrite) if replace => {
                Some(StagedTable::create(definition()?)?)
            }
            (Some(base), PhysicalSinkMode::Overwrite) if replace => Some(
                StagedTable::replace(base.metadata(), definition()?)?
                    .with_base_metadata_location(catalog_pointer.clone()),
            ),
            _ => None,
        }
    };
    if let Some(staged) = staged_table {
        // As in Spark, the first snapshot of `CREATE TABLE AS SELECT` is an append and that of
        // `[CREATE OR] REPLACE TABLE AS SELECT` an overwrite, even of a table it creates;
        // neither has files to remove.
        if !replace {
            mode = PhysicalSinkMode::Append;
        }
        let partition_by = partition_columns_from_table_metadata(&staged.metadata)?;
        let mut options = IcebergWriterExecOptions::for_session(
            ctx,
            iceberg_options,
            variant_shredding_option_presence,
        );
        options.branch = branch;
        options.table_properties = table_properties;
        options.lakehouse_table = lakehouse_table;
        if let Some(target_file_size) = target_file_size {
            options.target_file_size_bytes = Some(target_file_size);
        }
        // The staged table's first snapshot holds only the written rows.
        if statistics_on_write_enabled(ctx) {
            options.statistics = Some(replacing_statistics(&physical_input));
        }
        return plan_staged_iceberg_write(
            ctx,
            logical_input,
            physical_input,
            StagedWrite {
                staged,
                table_url,
                mode,
                partition_by,
                output,
                options,
                preserve_input_partitions,
            },
        )
        .await;
    }
    let existing_partition_columns = table
        .as_ref()
        .map(IcebergLakeSource::partition_columns_from_metadata)
        .transpose()?;
    let expected_snapshot_id = table.as_ref().map(|table| {
        table
            .metadata()
            .current_snapshot()
            .map(Snapshot::snapshot_id)
    });
    validate_scoped_overwrite_table(&mode, table.is_some())?;
    let removed_data_file_paths = if let PhysicalSinkMode::OverwriteIf {
        condition: Some(condition),
        ..
    } = &mode
    {
        let table = table.as_ref().ok_or_else(|| {
            DataFusionError::Plan(
                "Iceberg predicate overwrite requires an existing table".to_string(),
            )
        })?;
        let read_options = IcebergReadOptions::resolve(ctx, vec![])?;
        table
            .new_scan(&read_options)?
            .predicate_overwrite_paths(ctx, &condition.expr)
            .await?
    } else {
        Vec::new()
    };

    if let Some(existing_partitions) = &existing_partition_columns
        && !partition_by.is_empty()
        && partition_by != *existing_partitions
    {
        match mode {
            PhysicalSinkMode::Append => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Cannot change partitioning on append.",
                    format_partition_exprs(existing_partitions),
                    format_partition_exprs(&partition_by)
                );
            }
            PhysicalSinkMode::Overwrite if !iceberg_options.overwrite_schema => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Set overwriteSchema=true to change partitioning.",
                    format_partition_exprs(existing_partitions),
                    format_partition_exprs(&partition_by)
                );
            }
            _ => {}
        }
    }

    let resolved_partition_columns = if !partition_by.is_empty() {
        partition_by
    } else {
        existing_partition_columns.unwrap_or_default()
    };

    // An overwrite that replaces the schema has no existing columns to keep, like the schema mode
    // that `get_schema_mode` gives it.
    let replaces_schema =
        matches!(mode, PhysicalSinkMode::Overwrite) && iceberg_options.overwrite_schema;
    // Spark validates overwrites only when the write asks for an isolation level, from the
    // snapshot the write names (or the whole history).
    let isolation_level = iceberg_options
        .isolation_level
        .as_deref()
        .map(IsolationLevel::parse)
        .transpose()?;
    let overwrite_validation = |filter, removes_matching_files| CommitValidation {
        starting_snapshot_id: isolation_level.and(iceberg_options.validate_from_snapshot_id),
        isolation_level,
        filter,
        removes_matching_files,
    };
    let overwrite_validation = match &mode {
        // A full overwrite removes every file of the table it commits to.
        PhysicalSinkMode::Overwrite => {
            Some(overwrite_validation(ConflictFilter::always_true(), false))
        }
        PhysicalSinkMode::OverwriteIf {
            condition: Some(condition),
            ..
        } => {
            let filter = match table
                .as_ref()
                .and_then(|table| table.metadata().current_schema())
            {
                Some(schema) => ConflictFilter::new(schema, &condition.expr),
                None => ConflictFilter::always_true(),
            };
            Some(overwrite_validation(filter, true))
        }
        PhysicalSinkMode::OverwritePartitions => {
            Some(overwrite_validation(ConflictFilter::always_true(), false))
        }
        _ => None,
    };
    let mut options = IcebergWriterExecOptions::for_session(
        ctx,
        iceberg_options,
        variant_shredding_option_presence,
    );
    options.branch = branch;
    options.table_properties = table_properties;
    // A deferred coordinator commit must use the execution-time access session rather than the
    // planning session serialized into worker commit metadata.
    options.lakehouse_table = if defer_commit { None } else { lakehouse_table };
    if let Some(target_file_size) = target_file_size {
        options.target_file_size_bytes = Some(target_file_size);
    }
    if !defer_commit && statistics_on_write_enabled(ctx) {
        options.statistics = statistics_on_write(
            &mode,
            table.as_ref().map(Table::metadata),
            &physical_input,
            initial_frequency_stride,
        );
    }
    let table_schema = table
        .as_ref()
        .filter(|_| !replaces_schema)
        .and_then(|table| table.metadata().current_schema())
        .map(iceberg_schema_to_arrow)
        .transpose()?;
    let physical_input = relabel_timestamps_as_utc(physical_input, table_schema.as_ref())?;
    let physical_input = match table_schema.as_ref() {
        Some(schema) => {
            crate::physical_plan::write_distribution::normalize_uuid_input(physical_input, schema)?
        }
        None => physical_input,
    };
    let logical_input_schema = Arc::new(logical_input.schema().as_arrow().clone());
    let writer_input_schema =
        input_schema_with_logical_metadata(physical_input.schema(), Some(&logical_input_schema));
    let mut write_context = prepare_iceberg_write_context(
        &table_url,
        table.as_ref().map(Table::metadata),
        &options,
        &resolved_partition_columns,
        &mode,
        writer_input_schema.as_ref(),
    )?;
    if !defer_commit && matches!(mode, PhysicalSinkMode::Append) {
        write_context.operation = Some(crate::operation_metrics::IcebergOperation::Insert);
    }
    let table_config = IcebergTableConfig {
        table_url,
        partition_columns: resolved_partition_columns,
        table_exists,
        options,
        write_context,
    };

    let mut builder = IcebergPlanBuilder::new(physical_input, table_config, mode.clone())
        .with_output(output)
        .with_expected_table_uuid(expected_table_uuid);
    if preserve_input_partitions {
        builder = builder.preserve_input_partitions();
    }
    if matches!(mode, PhysicalSinkMode::Overwrite) {
        builder = builder.with_expected_snapshot_id(expected_snapshot_id);
    } else if matches!(mode, PhysicalSinkMode::OverwriteIf { .. }) {
        builder = builder
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_removed_data_file_paths(removed_data_file_paths);
    } else if matches!(mode, PhysicalSinkMode::OverwritePartitions) {
        builder = builder
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_dynamic_partition_overwrite(true);
    }
    if table.is_some() {
        builder = builder.with_validation(overwrite_validation);
    }
    if defer_commit {
        builder.build_writer(ctx).await
    } else {
        builder.build(ctx).await
    }
}

/// Where a write finds its table: the table's URL, the name of the table in the catalog
/// that holds its metadata pointer if one does, and the path of its current metadata file, with
/// that file's location as the catalog names it.
pub(crate) struct WriteTarget {
    pub(crate) table_url: Url,
    pub(crate) pointer_catalog_table: Option<Vec<String>>,
    pub(crate) catalog_pointer: Option<String>,
    /// The path of the current metadata file, or the error that the table has none.
    pub(crate) metadata_path: Result<String>,
}

impl WriteTarget {
    pub(crate) async fn find(
        ctx: &dyn Session,
        path: String,
        planned_metadata_location: Option<&str>,
        metadata_location: Option<&str>,
        catalog_managed_table: bool,
        lakehouse_table: Option<&LakehouseExecutionContext>,
    ) -> Result<Self> {
        let table_url = IcebergLakeSource::parse_table_url(vec![path]).await?;

        let store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(external_error)?;
        // A catalog that holds the table's metadata pointer (an Iceberg REST catalog, or one that
        // swaps the pointer itself) decides whether the table exists, whatever files its location
        // holds; it creates and replaces tables together with their first snapshot.
        let pointer_catalog_table = lakehouse_table
            .filter(|context| {
                matches!(
                    context.commit,
                    CommitAuthority::IcebergRestCommit
                        | CommitAuthority::IcebergMetadataLocationCas
                )
            })
            .map(|context| context.catalog_table().to_vec());
        let mut catalog_pointer = None;
        let metadata_path = match planned_metadata_location.or(metadata_location) {
            Some(location) if planned_metadata_location.is_some() || catalog_managed_table => {
                catalog_pointer = Some(location.to_string());
                metadata_location_to_object_path_string(location)
            }
            _ => match &pointer_catalog_table {
                Some(catalog_table) => {
                    match IcebergCatalogCommitCoordinator::load_metadata_location(
                        &ctx,
                        catalog_table,
                    )
                    .await?
                    {
                        Some(location) => {
                            let path = metadata_location_to_object_path_string(&location);
                            catalog_pointer = Some(location);
                            path
                        }
                        None => plan_err!("Iceberg table does not exist: {table_url}"),
                    }
                }
                None => find_latest_metadata_file(&store, &table_url).await,
            },
        };
        Ok(Self {
            table_url,
            pointer_catalog_table,
            catalog_pointer,
            metadata_path,
        })
    }
}

/// A write that commits a staged create or replace (see [`plan_staged_iceberg_write`]).
struct StagedWrite {
    staged: StagedTable,
    table_url: Url,
    mode: PhysicalSinkMode,
    partition_by: Vec<CatalogPartitionField>,
    output: CommandOutput,
    options: IcebergWriterExecOptions,
    preserve_input_partitions: bool,
}

/// Plans the files of `CREATE TABLE AS SELECT` or `REPLACE TABLE AS SELECT` against the staged
/// table, whose metadata the commit sends to the catalog with the first snapshot.
async fn plan_staged_iceberg_write(
    ctx: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    write: StagedWrite,
) -> Result<Arc<dyn ExecutionPlan>> {
    let StagedWrite {
        staged,
        table_url,
        mode,
        partition_by,
        output,
        options,
        preserve_input_partitions,
    } = write;
    let logical_input_schema = Arc::new(logical_input.schema().as_arrow().clone());
    let writer_input_schema =
        input_schema_with_logical_metadata(physical_input.schema(), Some(&logical_input_schema));
    let write_context = prepare_iceberg_write_context(
        &table_url,
        Some(&staged.metadata),
        &options,
        &partition_by,
        &PhysicalSinkMode::Append,
        writer_input_schema.as_ref(),
    )?;
    let table_config = IcebergTableConfig {
        table_url,
        partition_columns: partition_by,
        table_exists: true,
        options,
        write_context,
    };
    let mut builder = IcebergPlanBuilder::new(physical_input, table_config, mode)
        .with_output(output)
        .with_staged_table(staged);
    if preserve_input_partitions {
        builder = builder.preserve_input_partitions();
    }
    builder.build(ctx).await
}

/// The table that `CREATE TABLE AS SELECT` or `REPLACE TABLE AS SELECT` defines: the query's
/// columns, all nullable as in Spark, and the statement's partitioning and properties.
fn staged_table_definition(
    table_url: &Url,
    input_schema: &ArrowSchema,
    partition_by: &[CatalogPartitionField],
    table_properties: &[(String, String)],
) -> Result<TableDefinition> {
    let schema = arrow_schema_to_iceberg(input_schema)?;
    let fields = schema
        .fields()
        .iter()
        .map(|field| Arc::new(optional_field(field)))
        .collect::<Vec<_>>();
    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| DataFusionError::Plan(format!("invalid Iceberg schema: {e}")))?;
    Ok(TableDefinition {
        location: table_url.as_str().trim_end_matches('/').to_string(),
        schema,
        partition_by: partition_by.to_vec(),
        sort_order: SortOrder::unsorted_order(),
        properties: table_properties.to_vec(),
    })
}

/// Makes a field and its nested fields optional, except map keys, which Iceberg requires.
fn optional_field(field: &NestedField) -> NestedField {
    let field_type = match field.field_type.as_ref() {
        Type::Struct(struct_type) => Type::Struct(StructType::new(
            struct_type
                .fields()
                .iter()
                .map(|field| Arc::new(optional_field(field)))
                .collect(),
        )),
        Type::List(list) => {
            Type::List(ListType::new(Arc::new(optional_field(&list.element_field))))
        }
        Type::Map(map) => Type::Map(MapType::new(
            Arc::clone(&map.key_field),
            Arc::new(optional_field(&map.value_field)),
        )),
        Type::Primitive(_) => field.field_type.as_ref().clone(),
    };
    NestedField {
        required: false,
        field_type: Box::new(field_type),
        ..field.clone()
    }
}

impl IcebergLakeSource {
    async fn alter_path_table(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        path: &str,
        operation: &LakeSourceAlterTableOperation,
    ) -> Result<lakeserve_source::lakesource::LakeSourceAlterTableResult> {
        let table_url = Self::parse_table_url(vec![path.to_string()]).await?;
        let object_store = runtime_env
            .object_store_registry
            .get_store(&table_url)
            .map_err(external_error)?;
        let store_ctx = StoreContext::new(object_store.clone(), &table_url)?;

        let initial_latest_meta = find_latest_metadata_file(&object_store, &table_url).await?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let latest_metadata_file = if attempt == 1 {
                initial_latest_meta.clone()
            } else {
                find_latest_metadata_file(&object_store, &table_url).await?
            };

            let metadata_bytes =
                load_metadata_file_bytes(&object_store, &latest_metadata_file).await?;
            let mut table_meta =
                TableMetadata::from_json(&metadata_bytes).map_err(external_error)?;

            let previous_entry = previous_metadata_log_entry(
                &table_url,
                PreviousMetadataFile::ObjectPath(&latest_metadata_file),
                table_meta.last_updated_ms,
            )?;

            let before = crate::ddl::index_properties(&table_meta);
            match operation {
                LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
                    crate::properties::apply_table_property_changes(
                        &mut table_meta,
                        changes,
                        *if_exists,
                    )?;
                }
                _ => crate::ddl::apply_operation(&mut table_meta, operation)?,
            }

            let schema = table_meta.current_schema().ok_or_else(|| {
                DataFusionError::Plan(
                    "Iceberg table metadata is missing current schema".to_string(),
                )
            })?;
            let schema =
                Arc::new(crate::datasource::type_converter::iceberg_schema_to_spark_arrow(schema)?);

            let (properties, removed_properties) = if matches!(
                operation,
                LakeSourceAlterTableOperation::SetTableProperties { .. }
            ) {
                (vec![], vec![])
            } else {
                crate::ddl::index_property_changes(&before, &table_meta)
            };
            let unchanged = properties.is_empty() && removed_properties.is_empty();
            let result = lakeserve_source::lakesource::LakeSourceAlterTableResult {
                schema: Some(schema),
                partition_by: Some(partition_columns_from_table_metadata(&table_meta)?),
                properties,
                removed_properties,
                ..Default::default()
            };
            if unchanged && matches!(operation, LakeSourceAlterTableOperation::Index(_)) {
                return Ok(result);
            }
            let current_version =
                metadata_file_version_from_path(&latest_metadata_file).unwrap_or(0);
            let next_version = current_version + 1;
            let next_version_files = metadata_files_for_version(&store_ctx, next_version).await?;
            if !next_version_files.is_empty() {
                log::warn!(
                    "Detected existing Iceberg metadata files for version {}: {:?}. Retrying attempt {}",
                    next_version,
                    next_version_files,
                    attempt
                );
                if attempt >= MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES {
                    return Err(alter_table_properties_conflict_error());
                }
                continue;
            }

            let timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
            table_meta.last_updated_ms = timestamp_ms;
            let removed_metadata_log = push_metadata_log(&mut table_meta, previous_entry);

            let metadata_json = table_meta.to_json().map_err(external_error)?;
            let file_extension = metadata_file_extension_from_properties(&table_meta.properties)?;
            let metadata_file = format!("metadata/v{next_version}{file_extension}");
            let encoded_metadata =
                encode_metadata_file(&metadata_file, &metadata_json).map_err(external_error)?;
            let metadata_path = object_store::path::Path::from(metadata_file.as_str());
            let put_opts = object_store::PutOptions {
                mode: object_store::PutMode::Create,
                ..Default::default()
            };
            let payload = object_store::PutPayload::from(Bytes::from(encoded_metadata));
            match store_ctx
                .prefixed
                .put_opts(&metadata_path, payload, put_opts)
                .await
            {
                Ok(_) => {}
                Err(object_store::Error::AlreadyExists { .. }) => {
                    log::warn!(
                        "Iceberg metadata file {} already exists for version {}. Retrying attempt {}",
                        metadata_file,
                        next_version,
                        attempt
                    );
                    if attempt >= MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES {
                        return Err(alter_table_properties_conflict_error());
                    }
                    continue;
                }
                Err(error) => return Err(external_error(error)),
            }

            let version_files = metadata_files_for_version(&store_ctx, next_version).await?;
            let conflict_after_write = version_files.iter().any(|path| path != &metadata_file);
            if conflict_after_write {
                log::warn!(
                    "Concurrent Iceberg metadata writes detected for version {}: {:?}. Retrying attempt {}",
                    next_version,
                    version_files,
                    attempt
                );
                if let Err(error) = store_ctx.prefixed.delete(&metadata_path).await {
                    log::warn!(
                        "Failed to delete conflicted Iceberg metadata file {}: {:?}",
                        metadata_file,
                        error
                    );
                }
                if attempt >= MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES {
                    return Err(alter_table_properties_conflict_error());
                }
                continue;
            }

            write_version_hint(&store_ctx.prefixed, &next_version.to_string()).await;
            delete_removed_metadata_files(&object_store, &table_meta, &removed_metadata_log).await;

            return Ok(result);
        }
    }
}

pub(crate) async fn build_iceberg_scan(
    ctx: &dyn Session,
    info: SourceInfo,
) -> Result<Arc<IcebergScan>> {
    let mut scan = resolve_iceberg_scan(ctx, info).await?;
    scan.load_snapshot_early(ctx);
    scan.load_frequent_values(ctx).await;
    Ok(Arc::new(scan))
}

async fn resolve_iceberg_scan(ctx: &dyn Session, mut info: SourceInfo) -> Result<IcebergScan> {
    // A read may give storage credentials of its own, which it alone reads the table with.
    // Otherwise it reads with those its catalog vended for the access, if any.
    let credentials = crate::scoped::extract_storage_credentials(&mut info.options)?;
    let vended = match &credentials {
        Some(_) => None,
        None => vended_storage_credentials(info.lakehouse_table.as_ref()).cloned(),
    };
    let catalog_table = info
        .lakehouse_table
        .as_ref()
        .map(|context| context.catalog_table().join("."));
    let read = resolve_iceberg_read(
        ctx,
        info,
        IcebergReadPurpose::DataScan,
        VendedCredentialUse::from_applied(credentials.is_some() || vended.is_some()),
    )
    .await?;
    let (table_url, scoped) = match (&credentials, &vended) {
        (Some(credentials), _) => {
            let (url, scoped) = crate::scoped::scope_read(
                ctx,
                &read.table_url,
                read.metadata_location.as_deref(),
                credentials,
            )
            .await?;
            (url, Some(scoped))
        }
        (None, Some(vended)) => match crate::scoped::scope_read(
            ctx,
            &read.table_url,
            read.metadata_location.as_deref(),
            vended,
        )
        .await
        {
            Ok((url, scoped)) => (url, Some(scoped)),
            Err(error) => {
                // As before vended credentials were applied: the server's own may still read it.
                warn!(
                    "Iceberg REST catalog table {} is read with the server's storage credentials, as those the catalog vended cannot be used: {error}",
                    catalog_table.as_deref().unwrap_or_default()
                );
                (read.table_url, None)
            }
        },
        (None, None) => (read.table_url, None),
    };
    let cache = match &scoped {
        Some(scoped) => Arc::clone(scoped.cache()),
        None => IcebergMetadataCache::of(ctx.config())?,
    };
    let table = Table::load_with_metadata_location(
        ctx.runtime_env().as_ref(),
        cache.as_ref(),
        table_url,
        read.metadata_location,
    )
    .await?;
    Ok(table
        .cached_scan(
            &cache,
            &table.audited(read.options),
            reads_string_views(ctx),
        )?
        .with_scoped_read(scoped))
}

fn reads_string_views(ctx: &dyn Session) -> bool {
    (ctx.config().options().execution.parquet).schema_force_view_types
}

#[derive(Clone, Copy)]
pub(crate) enum IcebergReadPurpose {
    DataScan,
    MetadataRelation,
    /// What the snapshots of a table changed.
    Changes,
}

pub(crate) async fn load_iceberg_read_table(
    ctx: &dyn Session,
    info: SourceInfo,
    read_purpose: IcebergReadPurpose,
) -> Result<(Table, IcebergReadOptions)> {
    crate::scoped::reject_storage_option_layers(&info.options, "Iceberg table procedures")?;
    let read =
        resolve_iceberg_read(ctx, info, read_purpose, VendedCredentialUse::NotApplied).await?;
    let table = Table::load_with_metadata_location(
        ctx.runtime_env().as_ref(),
        IcebergMetadataCache::of(ctx.config())?.as_ref(),
        read.table_url,
        read.metadata_location,
    )
    .await?;
    Ok((table, read.options))
}

struct IcebergResolvedRead {
    table_url: Url,
    metadata_location: Option<String>,
    options: IcebergReadOptions,
}

/// Whether an access to a catalog table reads with storage credentials other than the server's:
/// those its catalog vended, or the read's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VendedCredentialUse {
    Applied,
    NotApplied,
}

impl VendedCredentialUse {
    fn from_applied(applied: bool) -> Self {
        if applied {
            Self::Applied
        } else {
            Self::NotApplied
        }
    }
}

/// The storage credentials that the catalog of a table vended for the access in `context`.
fn vended_storage_credentials(
    context: Option<&LakehouseExecutionContext>,
) -> Option<&StorageCredentials> {
    context?.rest_session.as_ref()?.vended_credentials.get()
}

async fn resolve_iceberg_read(
    ctx: &dyn Session,
    info: SourceInfo,
    read_purpose: IcebergReadPurpose,
    vended: VendedCredentialUse,
) -> Result<IcebergResolvedRead> {
    let SourceInfo {
        paths,
        lakehouse_table,
        schema: _,
        constraints: _,
        partition_by: _,
        bucket_by: _,
        sort_order: _,
        options,
        settings: _,
    } = info;

    match read_purpose {
        IcebergReadPurpose::DataScan | IcebergReadPurpose::Changes => {
            validate_iceberg_read_lakehouse_context(lakehouse_table.as_ref(), vended)?
        }
        IcebergReadPurpose::MetadataRelation => {
            check_iceberg_lakehouse_storage_access(lakehouse_table.as_ref(), vended)?
        }
    }
    let table_url = IcebergLakeSource::parse_table_url(paths).await?;
    let metadata_location = metadata_location_from_options(&options);
    let catalog_managed_table = catalog_managed_iceberg_from_options(&options);
    let iceberg_options = IcebergReadOptions::resolve(ctx, options)?;
    match read_purpose {
        IcebergReadPurpose::Changes => check_changes(&iceberg_options)?,
        _ => check_snapshot_selection(&iceberg_options)?,
    }
    let metadata_location = resolve_iceberg_metadata_location(
        lakehouse_table.as_ref(),
        metadata_location,
        catalog_managed_table,
    )?;
    Ok(IcebergResolvedRead {
        table_url,
        metadata_location,
        options: iceberg_options,
    })
}

fn validate_iceberg_read_lakehouse_context(
    lakehouse_table: Option<&LakehouseExecutionContext>,
    vended: VendedCredentialUse,
) -> Result<()> {
    let Some(context) = lakehouse_table else {
        return Ok(());
    };
    check_iceberg_lakehouse_storage_access(Some(context), vended)?;
    if context.scan == ScanAuthority::IcebergRestServerSide {
        // TODO: Implement Iceberg REST server-side scan planning sessions before
        // allowing server-mode tables to fall through to client-side storage access.
        return not_impl_err!(
            "Iceberg REST catalog table {} requires server-side scan planning, which is not implemented yet",
            context.catalog_table().join(".")
        );
    }
    Ok(())
}

/// Checks how an access to a catalog table that does not read with the storage credentials its
/// catalog vended may reach storage.
pub(crate) fn validate_iceberg_lakehouse_storage_access(
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<()> {
    check_iceberg_lakehouse_storage_access(lakehouse_table, VendedCredentialUse::NotApplied)
}

fn check_iceberg_lakehouse_storage_access(
    lakehouse_table: Option<&LakehouseExecutionContext>,
    vended: VendedCredentialUse,
) -> Result<()> {
    let Some(context) = lakehouse_table else {
        return Ok(());
    };
    if context
        .rest_session
        .as_ref()
        .is_some_and(|session| session.remote_signing_enabled)
    {
        // TODO: Wire REST remote signing into Iceberg FileIO/object-store access.
        warn!(
            "Iceberg REST catalog table {} advertises remote signing, which is not implemented yet",
            context.catalog_table().join(".")
        );
    }
    if vended == VendedCredentialUse::NotApplied
        && vended_storage_credentials(Some(context)).is_some()
    {
        // TODO: Apply vended credentials to writes, metadata tables and procedures, which
        // register no scoped store yet.
        warn!(
            "Iceberg REST catalog table {} vends storage credentials, which only reads of its data use; this access uses the server's own",
            context.catalog_table().join(".")
        );
    }
    Ok(())
}

impl IcebergLakeSource {
    pub async fn parse_table_url(paths: Vec<String>) -> Result<Url> {
        if paths.len() != 1 {
            return plan_err!(
                "Iceberg table requires exactly one path, got {}",
                paths.len()
            );
        }

        let path = &paths[0];
        let mut table_url = match crate::utils::parse_absolute_url(path) {
            Some(url) => url,
            _ => crate::utils::file_url_from_absolute_path(path).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Iceberg table location must be an absolute path or URL: {path}"
                ))
            })?,
        };

        if !table_url.path().ends_with('/') {
            table_url.set_path(&format!("{}/", table_url.path()));
        }
        Ok(table_url)
    }

    pub(crate) fn partition_columns_from_metadata(
        table: &Table,
    ) -> Result<Vec<CatalogPartitionField>> {
        partition_columns_from_table_metadata(table.metadata())
    }
}

fn partition_columns_from_table_metadata(
    metadata: &TableMetadata,
) -> Result<Vec<CatalogPartitionField>> {
    let spec = match metadata.default_partition_spec() {
        Some(spec) => spec,
        None => return Ok(vec![]),
    };
    if spec.is_unpartitioned() {
        return Ok(vec![]);
    }

    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing current schema".to_string())
    })?;

    let mut columns = Vec::with_capacity(spec.fields().len());
    for field in spec.fields() {
        if field.transform == crate::spec::Transform::Void {
            continue;
        }
        let col_name = schema
            .name_by_field_id(field.source_id)
            .map(str::to_string)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Partition field references unknown source column id {}",
                    field.source_id
                ))
            })?;
        columns.push(
            catalog_partition_field_from_iceberg(col_name, field.transform)
                .map_err(DataFusionError::Plan)?,
        );
    }

    Ok(columns)
}

fn create_table_arrow_schema(columns: Vec<LakeSourceCreateTableColumn>) -> Result<ArrowSchema> {
    let fields = columns
        .into_iter()
        .map(
            |LakeSourceCreateTableColumn {
                 name,
                 data_type,
                 nullable,
                 comment,
                 default,
                 generated_always_as,
                 identity,
             }| {
                if default.is_some() {
                    return not_impl_err!("column DEFAULT in Iceberg CREATE TABLE");
                }
                if generated_always_as.is_some() {
                    return not_impl_err!("generated columns in Iceberg CREATE TABLE");
                }
                if identity.is_some() {
                    return not_impl_err!("identity columns in Iceberg CREATE TABLE");
                }
                let mut field = ArrowField::new(name, data_type, nullable);
                if let Some(comment) = comment {
                    field = field.with_metadata(std::collections::HashMap::from([(
                        ICEBERG_ARROW_FIELD_DOC_KEY.to_string(),
                        comment,
                    )]));
                }
                field = with_variant_extension_if_marked_storage(field);
                Ok(field)
            },
        )
        .collect::<Result<Vec<_>>>()?;
    Ok(ArrowSchema::new(fields))
}

pub(crate) fn create_table_partition_spec(
    iceberg_schema: &Schema,
    partition_by: &[CatalogPartitionField],
) -> Result<PartitionSpec> {
    let mut partition_spec_builder = PartitionSpec::builder();
    for field in partition_by {
        let source_id = iceberg_schema
            .field_id_by_name(&field.column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Partition column mismatch: column '{}' not found in schema",
                    format_partition_expr(field)
                ))
            })?;
        partition_spec_builder = partition_spec_builder.add_field(
            source_id,
            partition_field_name(field),
            iceberg_transform_from_partition_field(field),
        );
    }
    Ok(partition_spec_builder.build())
}

fn iceberg_table_properties_from_catalog_create(
    properties: Vec<(String, String)>,
) -> Result<Vec<(String, String)>> {
    let catalog_table_option = lakeserve_source::datasource::CATALOG_TABLE_OPTION;
    if properties
        .iter()
        .any(|(key, _)| key.eq_ignore_ascii_case(catalog_table_option))
    {
        return plan_err!(
            "Iceberg table property `{catalog_table_option}` is reserved for internal use"
        );
    }
    Ok(properties
        .into_iter()
        .filter(|(key, _)| !key.starts_with("option."))
        .collect())
}

pub(crate) fn metadata_location_from_properties(properties: &[(String, String)]) -> Option<String> {
    metadata_location_value(
        properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map(ToString::to_string)
}

pub fn metadata_location_from_options(options: &[OptionLayer]) -> Option<String> {
    options.iter().rev().find_map(|layer| match layer {
        OptionLayer::TablePropertyList { items } | OptionLayer::OptionList { items } => {
            metadata_location_from_properties(items)
        }
        _ => None,
    })
}

/// Resolves the authoritative Iceberg metadata pointer without downgrading a
/// catalog-owned pointer to storage discovery.
pub(crate) fn resolve_iceberg_metadata_location(
    context: Option<&LakehouseExecutionContext>,
    catalog_metadata_location: Option<String>,
    catalog_managed_table: bool,
) -> Result<Option<String>> {
    let requires_catalog_pointer = match context.map(|context| context.pointer) {
        Some(MetadataPointerAuthority::StorageDiscovery) => catalog_managed_table,
        Some(
            MetadataPointerAuthority::CatalogPropertyCas
            | MetadataPointerAuthority::IcebergRest
            | MetadataPointerAuthority::VersionedCatalog
            | MetadataPointerAuthority::ReadOnlyVirtual,
        ) => true,
        None => catalog_managed_table,
    };
    if !requires_catalog_pointer {
        return Ok(None);
    }

    catalog_metadata_location.map(Some).ok_or_else(|| {
        DataFusionError::Plan(
            "catalog-authoritative Iceberg table has no metadata location".to_string(),
        )
    })
}

pub(crate) fn catalog_managed_iceberg_from_properties(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(key, value)| {
        let key = key.trim();
        is_iceberg_table_marker(key, value.trim()) || key.starts_with("metadata.")
    })
}

pub fn catalog_managed_iceberg_from_options(options: &[OptionLayer]) -> bool {
    options.iter().any(|layer| match layer {
        OptionLayer::TablePropertyList { items } | OptionLayer::OptionList { items } => {
            catalog_managed_iceberg_from_properties(items)
        }
        _ => false,
    })
}

#[expect(clippy::type_complexity)]
pub fn split_iceberg_write_options_and_table_properties(
    options: Vec<OptionLayer>,
) -> Result<(Vec<OptionLayer>, Vec<(String, String)>)> {
    let catalog_table_option = lakeserve_source::datasource::CATALOG_TABLE_OPTION;
    let mut table_properties = Vec::new();
    let clean_options = options
        .into_iter()
        .map(|layer| match layer {
            OptionLayer::OptionList { items } => {
                if items
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(catalog_table_option))
                {
                    return plan_err!(
                        "Iceberg write option `{catalog_table_option}` is reserved for internal use"
                    );
                }
                Ok(Some(OptionLayer::OptionList { items }))
            }
            OptionLayer::TablePropertyList { items } => {
                if items
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(catalog_table_option))
                {
                    return plan_err!(
                        "Iceberg table property `{catalog_table_option}` is reserved for internal use"
                    );
                }
                // Catalog-encoded OPTIONS are stored as `option.*` table properties.
                // Keep them for option resolution, but do not commit them to Iceberg metadata.
                table_properties.extend(
                    items
                        .iter()
                        .filter(|(key, _)| !key.starts_with("option."))
                        .cloned(),
                );
                Ok(Some(OptionLayer::TablePropertyList { items }))
            }
            other => Ok(Some(other)),
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    Ok((clean_options, table_properties))
}

fn alter_table_properties_conflict_error() -> DataFusionError {
    DataFusionError::Execution(format!(
        "Iceberg ALTER TABLE SET/UNSET TBLPROPERTIES failed after {MAX_ALTER_TABLE_PROPERTIES_COMMIT_RETRIES} retries due to concurrent metadata updates"
    ))
}

#[cfg(test)]
mod tests {
    use lakeserve_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, IcebergRestTableSessionRef,
        LakehouseAuthority, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
        TableLifecycle, VendedStorageCredentials,
    };
    use lakeserve_source::lakerelation::{LakeRelationAccess, LakeRelationTimeTravel};

    use super::*;

    #[test]
    fn deferred_writes_advertise_action_schema() -> Result<()> {
        let input = datafusion_expr::LogicalPlanBuilder::empty(false).build()?;
        for output in [CommandOutput::Empty, CommandOutput::Count] {
            for defer_commit in [false, true] {
                let node = IcebergWriteNode::new(
                    Arc::new(input.clone()),
                    IcebergWriteNodeOptions {
                        output,
                        path: "file:///unused".to_string(),
                        mode: SinkMode::Append,
                        partition_by: vec![],
                        bucket_by: None,
                        sort_order: vec![],
                        options: vec![],
                        lakehouse_table: None,
                        planned_metadata_location: None,
                        defer_commit,
                        target_file_size: None,
                        preserve_input_partitions: false,
                        expected_table_uuid: None,
                        initial_frequency_stride: None,
                    },
                )?;
                let expected = if defer_commit {
                    iceberg_action_schema()?
                } else {
                    output.schema()
                };
                assert_eq!(node.schema().as_arrow(), expected.as_ref());
                let rebuilt = node.with_exprs_and_inputs(vec![], vec![input.clone()])?;
                assert_eq!(rebuilt.schema(), node.schema());
                assert_eq!(rebuilt.options().defer_commit, defer_commit);
                assert_eq!(rebuilt.options().output, output);
            }
        }
        Ok(())
    }

    #[test]
    fn metadata_relation_capability_distinguishes_resolution_outcomes() -> Result<()> {
        let relation_provider = IcebergLakeSource;

        assert_eq!(
            relation_provider.resolve_relation("all_files"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "all_files",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Unsupported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("SNAPSHOTS"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "snapshots",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Supported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("manifests"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "manifests",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Supported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("files"),
            LakeRelationResolution::Supported(LakeRelation::new(
                "files",
                LakeRelationAccess::MetadataRead,
                LakeRelationTimeTravel::Supported,
            ))
        );
        assert_eq!(
            relation_provider.resolve_relation("unknown_relation"),
            LakeRelationResolution::Unrecognized
        );
        Ok(())
    }

    #[test]
    fn dynamic_partition_overwrite_missing_table_is_a_plan_error() -> Result<()> {
        let Err(error) =
            validate_scoped_overwrite_table(&PhysicalSinkMode::OverwritePartitions, false)
        else {
            return plan_err!("missing target must fail");
        };
        assert!(matches!(error, DataFusionError::Plan(_)));
        Ok(())
    }

    #[test]
    fn split_iceberg_write_options_keeps_catalog_options_out_of_table_properties() -> Result<()> {
        let options = vec![
            OptionLayer::TablePropertyList {
                items: vec![
                    ("option.metadataAsDataRead".to_string(), "true".to_string()),
                    ("write.data.path".to_string(), "custom_data".to_string()),
                    (
                        "write.folder-storage.path".to_string(),
                        "legacy_data".to_string(),
                    ),
                    ("custom.key".to_string(), "custom-value".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("mergeSchema".to_string(), "true".to_string()),
                    ("path".to_string(), "/tmp/table".to_string()),
                ],
            },
        ];

        let (clean_options, table_properties) =
            split_iceberg_write_options_and_table_properties(options)?;

        assert_eq!(
            table_properties,
            vec![
                ("write.data.path".to_string(), "custom_data".to_string()),
                (
                    "write.folder-storage.path".to_string(),
                    "legacy_data".to_string(),
                ),
                ("custom.key".to_string(), "custom-value".to_string()),
            ]
        );
        let ctx = datafusion::execution::context::SessionContext::default();
        let state = ctx.state();
        #[expect(clippy::unwrap_used)]
        let iceberg_options = IcebergWriteOptions::resolve(&state, clean_options).unwrap();
        assert!(iceberg_options.merge_schema);
        assert_eq!(
            iceberg_options.write_data_path.as_deref(),
            Some("custom_data")
        );
        assert_eq!(
            iceberg_options.write_folder_storage_path.as_deref(),
            Some("legacy_data")
        );
        Ok(())
    }

    #[test]
    fn catalog_table_option_is_reserved_for_iceberg_options() {
        let options = vec![OptionLayer::OptionList {
            items: vec![(
                lakeserve_source::datasource::CATALOG_TABLE_OPTION.to_string(),
                r#"["catalog","schema","table"]"#.to_string(),
            )],
        }];

        let result = split_iceberg_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn catalog_table_option_is_reserved_for_iceberg_table_properties() {
        let options = vec![OptionLayer::TablePropertyList {
            items: vec![(
                lakeserve_source::datasource::CATALOG_TABLE_OPTION.to_string(),
                r#"["catalog","schema","table"]"#.to_string(),
            )],
        }];

        let result = split_iceberg_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn catalog_managed_iceberg_detection_requires_marker_or_metadata_summary() {
        assert!(!catalog_managed_iceberg_from_properties(&[(
            "metadata-location".to_string(),
            "file:///tmp/table/metadata/v1.metadata.json".to_string(),
        )]));
        assert!(catalog_managed_iceberg_from_properties(&[(
            "table_type".to_string(),
            "ICEBERG".to_string(),
        )]));
        assert!(catalog_managed_iceberg_from_properties(&[(
            "metadata.table-uuid".to_string(),
            "9f7c2fc5-2e7d-4a6a-b3f9-0f6a47a3522c".to_string(),
        )]));
    }

    #[test]
    fn catalog_metadata_pointer_never_downgrades_to_storage_discovery() -> Result<()> {
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );

        assert!(resolve_iceberg_metadata_location(Some(&context), None, false).is_err());
        assert_eq!(
            resolve_iceberg_metadata_location(
                Some(&context),
                Some("s3://bucket/table/metadata/v1.metadata.json".to_string()),
                false,
            )?,
            Some("s3://bucket/table/metadata/v1.metadata.json".to_string())
        );
        Ok(())
    }

    #[test]
    fn parse_table_url_accepts_windows_drive_paths() -> Result<()> {
        let url = futures::executor::block_on(IcebergLakeSource::parse_table_url(vec![
            r"C:\Users\runneradmin\AppData\Local\Temp\iceberg_table".to_string(),
        ]))?;
        assert_eq!(
            url.as_str(),
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/"
        );
        Ok(())
    }

    #[test]
    fn parse_table_url_preserves_windows_file_uri_drive() -> Result<()> {
        let url = futures::executor::block_on(IcebergLakeSource::parse_table_url(vec![
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table".to_string(),
        ]))?;
        assert_eq!(
            url.as_str(),
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/"
        );
        Ok(())
    }

    #[test]
    fn read_rejects_required_rest_server_side_scan_planning() {
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::IcebergRestServerSide,
        );

        let result = validate_iceberg_read_lakehouse_context(
            Some(&context),
            VendedCredentialUse::NotApplied,
        );
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("requires server-side scan planning")
        ));
    }

    #[test]
    fn storage_access_allows_required_rest_remote_signing() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest-session".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 0,
            remote_signing_enabled: true,
            vended_credentials: Default::default(),
        });

        let result = validate_iceberg_lakehouse_storage_access(Some(&context));
        assert!(result.is_ok());
    }

    #[test]
    fn storage_access_allows_required_rest_vended_credentials() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: Some("12345678-1234-1234-1234-123456789012".to_string()),
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest-session".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 1,
            remote_signing_enabled: false,
            vended_credentials: Default::default(),
        });

        let result = validate_iceberg_lakehouse_storage_access(Some(&context));
        assert!(result.is_ok());
    }

    #[test]
    fn data_reads_take_the_credentials_the_catalog_vended() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".to_string()),
            vec!["rest".to_string(), "db".to_string(), "tbl".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        assert!(vended_storage_credentials(None).is_none());
        assert!(vended_storage_credentials(Some(&context)).is_none());
        let credentials = StorageCredentials::from_vended(
            "s3",
            [("s3.access-key-id", "AKIA"), ("s3.secret-access-key", "S")],
        )
        .ok()
        .flatten();
        assert!(credentials.is_some());
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest-session".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 1,
            remote_signing_enabled: false,
            vended_credentials: VendedStorageCredentials::new(credentials),
        });
        assert!(matches!(
            vended_storage_credentials(Some(&context)),
            Some(StorageCredentials::S3(_))
        ));
        for vended in [
            VendedCredentialUse::Applied,
            VendedCredentialUse::NotApplied,
        ] {
            assert!(validate_iceberg_read_lakehouse_context(Some(&context), vended).is_ok());
        }
    }
}
