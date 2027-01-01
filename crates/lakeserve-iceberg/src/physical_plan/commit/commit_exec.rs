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

mod staged;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use async_trait::async_trait;
use datafusion::arrow::array::{Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::{DataFusionError, Result, internal_err, plan_err};
use futures::StreamExt;
use futures::stream::once;
use lakeserve_catalog::error::CatalogError;
use lakeserve_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, PublishDeadline,
};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::session::job::{JobService, WrittenFile};
pub use staged::StagedAppend;
use staged::WriterOutput;
use url::Url;

use crate::cache::IcebergMetadataCache;
use crate::catalog_support::commit::{
    CatalogCommitOutcome, CatalogTableInfo, IcebergCatalogCommitCoordinator,
    IcebergCatalogCommitMode, catalog_requirements, is_catalog_conflict,
};
use crate::io::StoreContext;
use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location,
};
use crate::operations::bootstrap::{
    NewTableMetadataStyle, PersistStrategy, bootstrap_first_snapshot,
    bootstrap_new_table_with_style, prepare_bootstrap_snapshot, publish_staged_snapshot,
};
use crate::operations::commit_retry::{CommitAttempts, CommitRetryPolicy, commit_turn};
use crate::operations::dangling_deletes::dangling_delete_files;
use crate::operations::helpers::{SchemaFor, check_schema_format_version};
use crate::operations::metadata_commit::{
    MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome, PreviousMetadataFile,
    apply_snapshot_updates, check_requirements, delete_removed_metadata_files,
};
use crate::operations::purge::is_not_found;
use crate::operations::staged::StagedTable;
use crate::operations::statistics_file::{WrittenStatistics, snapshot_statistics};
use crate::operations::{
    CommitBranch, CommitStatement, SnapshotProducer, SnapshotUpdateKind, Transaction,
};
use crate::physical_plan::action_schema::{CommitMeta, decode_actions_and_meta_from_batch};
use crate::physical_plan::commit::IcebergCommitInfo;
use crate::physical_plan::commit::validation::{CommitValidation, PendingCommit};
use crate::spec::catalog::TableUpdate;
use crate::spec::partition::UnboundPartitionSpec;
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, Literal, PartitionKey, PartitionSpec,
    Schema as IcebergSchema, Snapshot, StructType, TableMetadata, TableRequirement, Type,
};
use crate::table::metadata_file_gone;
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_file_version_from_path,
    metadata_location_to_object_path_string, table_metadata_location,
};
use crate::utils::metadata::metadata_files_for_version;
use crate::utils::{external_error, get_object_store_from_context};

/// How many times an attempt reads the table's current metadata again when the file it found is
/// gone before it reads it, because later commits replaced it and their clean-up deleted it.
const MAX_GONE_METADATA_READS: usize = 3;

fn commit_count_batch(schema: SchemaRef, row_count: u64) -> Result<RecordBatch> {
    let row_count = i64::try_from(row_count).map_err(|e| {
        DataFusionError::Execution(format!("Iceberg commit row count overflow: {e}"))
    })?;
    let array = Arc::new(Int64Array::from(vec![row_count]));
    RecordBatch::try_new(schema, vec![array])
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

pub(crate) fn rewrite_commit_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("added_data_files_count", DataType::Int32, false),
        Field::new("removed_delete_files_count", DataType::Int32, false),
    ]))
}

fn commit_schema(kind: SnapshotUpdateKind, output: CommandOutput) -> SchemaRef {
    if kind == SnapshotUpdateKind::RewriteDataFiles {
        rewrite_commit_schema()
    } else {
        output.schema()
    }
}

/// The commit's result: the rows it wrote, and for a buffered append the snapshot it added, if
/// it added one.
fn commit_output_batch(
    schema: SchemaRef,
    output: &CommandOutput,
    row_count: u64,
    snapshot_id: Option<i64>,
) -> Result<RecordBatch> {
    match output {
        CommandOutput::Empty => Ok(RecordBatch::new_empty(schema)),
        CommandOutput::Count => commit_count_batch(schema, row_count),
        CommandOutput::Appended => {
            let rows = i64::try_from(row_count).map_err(|e| {
                DataFusionError::Execution(format!("Iceberg commit row count overflow: {e}"))
            })?;
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![rows])),
                    Arc::new(Int64Array::from(vec![snapshot_id])),
                ],
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
        }
        _ => internal_err!("unsupported Iceberg command result"),
    }
}

fn initializes_catalog_metadata_pointer(
    expected_snapshot_id: Option<Option<i64>>,
    commit_mode: IcebergCatalogCommitMode,
    catalog_metadata_location: Option<&str>,
) -> bool {
    expected_snapshot_id.is_none()
        && catalog_metadata_location.is_none()
        && commit_mode.uses_metadata_location_update()
}

fn empty_rewrite_is_noop(
    snapshot_update_kind: SnapshotUpdateKind,
    dynamic_partition_overwrite: bool,
) -> bool {
    (snapshot_update_kind.is_targeted_rewrite() && dynamic_partition_overwrite)
        || snapshot_update_kind == SnapshotUpdateKind::RewriteDataFiles
}

/// The data sequence number of the files a rewrite of data files adds: that of the snapshot it
/// read, which the table must still have.
fn rewrite_sequence_number(
    metadata: &TableMetadata,
    validation: Option<&CommitValidation>,
) -> Result<i64> {
    let starting = validation
        .and_then(|validation| validation.starting_snapshot_id)
        .ok_or_else(|| {
            DataFusionError::Internal(
                "a rewrite of Iceberg data files requires the snapshot it read".to_string(),
            )
        })?;
    metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id() == starting)
        .map(|snapshot| snapshot.sequence_number())
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Cannot commit the rewrite: snapshot {starting}, which it read, is no longer in \
                 the table"
            ))
        })
}

/// Exactly one of the first attempt's commit and its runner's retry can claim this permit.
/// The runner may cancel a stream while its last batch is being processed on another task.
#[derive(Debug, Default)]
pub struct CommitPermit(AtomicU8);

impl CommitPermit {
    const BEFORE_INPUT: u8 = 0;
    const WRITING: u8 = 1;
    const CLAIMED: u8 = 2;

    fn start(&self) -> bool {
        self.0
            .compare_exchange(
                Self::BEFORE_INPUT,
                Self::WRITING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub fn claim(&self) -> bool {
        self.0
            .compare_exchange(
                Self::WRITING,
                Self::CLAIMED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }
}

#[derive(Clone, Debug)]
pub struct IcebergCommitExec {
    input: Arc<dyn ExecutionPlan>,
    permit: Option<Arc<CommitPermit>>,
    /// Coordinator-only state shared by plan rewrites and pre-commit retries.
    buffered: Option<Arc<staged::BufferedCommit>>,
    table_url: Url,
    lakehouse_table: Option<LakehouseExecutionContext>,
    snapshot_update_kind: SnapshotUpdateKind,
    branch: CommitBranch,
    expected_snapshot_id: Option<Option<i64>>,
    validation: Option<CommitValidation>,
    /// The id of the snapshot the commit adds, the same in every attempt and every run.
    snapshot_id: i64,
    removed_data_file_paths: Vec<String>,
    dynamic_partition_overwrite: bool,
    /// Whether a rewrite of data files also removes the delete files that apply to no data
    /// file once it commits.
    remove_dangling_deletes: bool,
    staged_table: Option<Box<StagedTable>>,
    /// The table the write was planned for, by its UUID: a commit that finds another table, one
    /// that replaced it, fails as if the table were not found.
    expected_table_uuid: Option<uuid::Uuid>,
    output: CommandOutput,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
}

impl IcebergCommitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        lakehouse_table: Option<LakehouseExecutionContext>,
        snapshot_update_kind: SnapshotUpdateKind,
    ) -> Self {
        let schema = commit_schema(snapshot_update_kind, CommandOutput::Count);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            permit: None,
            buffered: None,
            table_url,
            lakehouse_table,
            snapshot_update_kind,
            branch: CommitBranch::default(),
            expected_snapshot_id: None,
            validation: None,
            snapshot_id: crate::utils::snapshot_id::generate_snapshot_id(),
            removed_data_file_paths: Vec::new(),
            dynamic_partition_overwrite: false,
            remove_dangling_deletes: false,
            staged_table: None,
            expected_table_uuid: None,
            output: CommandOutput::Count,
            metrics: ExecutionPlanMetricsSet::new(),
            cache,
        }
    }

    pub fn with_commit_permit(mut self, permit: Option<Arc<CommitPermit>>) -> Self {
        self.permit = permit;
        self
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self.cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(commit_schema(self.snapshot_update_kind, output)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        self
    }

    pub fn output(&self) -> CommandOutput {
        self.output
    }

    /// Commits to `branch`, whose head the expected snapshot and the validation are about.
    pub fn with_branch(mut self, branch: CommitBranch) -> Self {
        self.branch = branch;
        self
    }

    pub fn branch(&self) -> &CommitBranch {
        &self.branch
    }

    pub fn with_expected_snapshot_id(mut self, expected_snapshot_id: Option<Option<i64>>) -> Self {
        self.expected_snapshot_id = expected_snapshot_id;
        self
    }

    /// Validates the commits made after the write's starting snapshot; without it, the commit
    /// rebases onto them unchecked.
    pub fn with_validation(mut self, validation: Option<CommitValidation>) -> Self {
        self.validation = validation;
        self
    }

    pub fn with_removed_data_file_paths(mut self, paths: Vec<String>) -> Self {
        self.removed_data_file_paths = paths;
        self
    }

    pub fn with_dynamic_partition_overwrite(mut self, enabled: bool) -> Self {
        self.dynamic_partition_overwrite = enabled;
        self
    }

    /// Commits the written files as the first snapshot of a create or replace transaction.
    pub fn with_staged_table(mut self, staged_table: Option<StagedTable>) -> Self {
        self.staged_table = staged_table.map(Box::new);
        self
    }

    pub fn staged_table(&self) -> Option<&StagedTable> {
        self.staged_table.as_deref()
    }

    pub fn removed_data_file_paths(&self) -> &[String] {
        &self.removed_data_file_paths
    }

    pub fn dynamic_partition_overwrite(&self) -> bool {
        self.dynamic_partition_overwrite
    }

    /// Has a rewrite of data files remove the delete files that apply to no data file once it
    /// commits, as the `remove-dangling-deletes` option of `rewrite_data_files` asks.
    pub fn with_remove_dangling_deletes(mut self, enabled: bool) -> Self {
        self.remove_dangling_deletes = enabled;
        self
    }

    pub fn remove_dangling_deletes(&self) -> bool {
        self.remove_dangling_deletes
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.lakehouse_table.as_ref()
    }

    pub fn snapshot_update_kind(&self) -> SnapshotUpdateKind {
        self.snapshot_update_kind
    }

    pub fn expected_snapshot_id(&self) -> Option<Option<i64>> {
        self.expected_snapshot_id
    }

    pub fn validation(&self) -> Option<&CommitValidation> {
        self.validation.as_ref()
    }

    pub fn with_snapshot_id(mut self, snapshot_id: i64) -> Self {
        self.snapshot_id = snapshot_id;
        self
    }

    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    /// Has the commit fail as if the table were not found unless the table has `uuid`, as when
    /// it was dropped or replaced since the write was planned.
    pub fn with_expected_table_uuid(mut self, uuid: Option<uuid::Uuid>) -> Self {
        self.expected_table_uuid = uuid;
        self
    }

    pub fn expected_table_uuid(&self) -> Option<uuid::Uuid> {
        self.expected_table_uuid
    }

    fn apply_schema_update(
        table_meta: &mut TableMetadata,
        new_schema: IcebergSchema,
    ) -> Result<()> {
        check_schema_format_version(
            &new_schema,
            table_meta.format_version,
            SchemaFor::ExistingTable,
        )?;
        let schema_id = new_schema.schema_id();
        let highest_field_id = new_schema.highest_field_id();

        let mut replaced = false;
        for schema in table_meta.schemas.iter_mut() {
            if schema.schema_id() == schema_id {
                *schema = new_schema.clone();
                replaced = true;
                break;
            }
        }
        if !replaced {
            table_meta.schemas.push(new_schema.clone());
        }

        table_meta.current_schema_id = schema_id;
        table_meta.last_column_id = table_meta.last_column_id.max(highest_field_id);
        Ok(())
    }

    fn apply_partition_spec_update(
        table_meta: &mut TableMetadata,
        new_spec: PartitionSpec,
    ) -> Result<()> {
        let spec_id = new_spec.spec_id();
        if let Some(previous) = table_meta
            .partition_specs
            .iter()
            .find(|spec| spec.spec_id() == spec_id)
        {
            if previous != &new_spec {
                return Err(DataFusionError::Plan(format!(
                    "Cannot replace Iceberg partition spec {spec_id} with a different definition"
                )));
            }
        } else {
            table_meta.partition_specs.push(new_spec.clone());
        }
        table_meta.default_spec_id = spec_id;
        table_meta.last_partition_id = table_meta
            .last_partition_id
            .max(new_spec.last_assigned_field_id());
        Ok(())
    }

    fn unbound_partition_spec(spec: &PartitionSpec) -> UnboundPartitionSpec {
        spec.into()
    }

    async fn load_catalog_table_info(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
    ) -> Result<CatalogTableInfo> {
        IcebergCatalogCommitCoordinator::load_table_info(context.as_ref(), catalog_table).await
    }

    /// Whether the table, loaded from the catalog, has the snapshot: how a commit whose outcome
    /// is unknown is resolved. A table that cannot be loaded counts as not having it, so a
    /// `false` does not make the commit's files deletable; [`Self::commit_outcome`] tells that.
    async fn committed(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        object_store: &Arc<dyn object_store::ObjectStore>,
        snapshot_id: i64,
    ) -> bool {
        Self::commit_outcome(context, catalog_table, object_store, snapshot_id)
            .await
            .unwrap_or(false)
    }

    /// Whether the table, loaded from the catalog, has the snapshot, or `None` if the table cannot
    /// be loaded to tell. Only a catalog that has no such table tells that it lacks the snapshot:
    /// an answer without the table's metadata location does not.
    async fn commit_outcome(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        object_store: &Arc<dyn object_store::ObjectStore>,
        snapshot_id: i64,
    ) -> Option<bool> {
        let metadata = async {
            let Some(location) = IcebergCatalogCommitCoordinator::load_current_metadata_location(
                context.as_ref(),
                catalog_table,
            )
            .await?
            else {
                return Ok(None);
            };
            let bytes = load_metadata_file_bytes(
                object_store,
                &metadata_location_to_object_path_string(&location)?,
            )
            .await?;
            TableMetadata::from_json(&bytes)
                .map(Some)
                .map_err(external_error)
        }
        .await;
        match metadata {
            Ok(Some(metadata)) => Some(has_snapshot(&metadata, snapshot_id)),
            Ok(None) => Some(false),
            Err(error) => {
                log::warn!("cannot resolve an unknown Iceberg commit outcome: {error}");
                None
            }
        }
    }

    async fn load_catalog_metadata_location(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
    ) -> Result<Option<String>> {
        IcebergCatalogCommitCoordinator::load_current_metadata_location(
            context.as_ref(),
            catalog_table,
        )
        .await
    }

    async fn try_commit_to_catalog(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        lakehouse_table: &LakehouseExecutionContext,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
        statement: &mut CommitStatement,
    ) -> Result<CatalogCommitOutcome> {
        let result = IcebergCatalogCommitCoordinator::new(context.as_ref(), catalog_table)
            .with_location_only()
            .commit(
                lakehouse_table,
                requirements,
                updates,
                None,
                statement.publish_deadline(),
                &mut statement.publishing,
            )
            .await;
        classify_submission(result, statement)
    }

    async fn update_catalog_metadata_location(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        existing_properties: &[(String, String)],
        previous_metadata_location: Option<&str>,
        new_metadata_location: &str,
        statement: &mut CommitStatement,
    ) -> Result<()> {
        let result = IcebergCatalogCommitCoordinator::new(context.as_ref(), catalog_table)
            .update_metadata_location(
                existing_properties,
                previous_metadata_location,
                new_metadata_location,
                statement.publish_deadline(),
                &mut statement.publishing,
            )
            .await;
        classify_submission(result, statement)
    }

    /// Records the metadata location of a path table, which its metadata directory and not the
    /// catalog makes current, in the catalog that registers it. The table has committed by then,
    /// so a failure here, such as another writer having recorded its own commit first, must not
    /// report the statement as failed: a client would retry a write that took effect.
    async fn record_registered_metadata_location(
        context: &Arc<TaskContext>,
        catalog_table: &[String],
        existing_properties: &[(String, String)],
        previous_metadata_location: Option<&str>,
        new_metadata_location: &str,
        publish_deadline: PublishDeadline,
    ) {
        if let Err(error) = IcebergCatalogCommitCoordinator::new(context.as_ref(), catalog_table)
            .update_metadata_location(
                existing_properties,
                previous_metadata_location,
                new_metadata_location,
                publish_deadline,
                &mut true,
            )
            .await
        {
            log::warn!(
                "committed {new_metadata_location} but cannot record it in the catalog entry of \
                 {}: {error}",
                catalog_table.join(".")
            );
        }
    }

    /// Commits a staged create or replace in one catalog request, with the written files as
    /// the table's first snapshot. A conflict fails the statement: the table was created,
    /// replaced or changed since the transaction was planned.
    async fn commit_staged_table(
        context: &Arc<TaskContext>,
        table_url: &Url,
        store_ctx: &StoreContext,
        commit_info: &IcebergCommitInfo,
        staged: StagedTable,
        statement: &mut CommitStatement,
    ) -> Result<()> {
        let Some(lakehouse_table) = commit_info.lakehouse_table.as_ref() else {
            return internal_err!("a staged Iceberg table commit requires a catalog table");
        };
        if lakehouse_table.commit == CommitAuthority::IcebergMetadataLocationCas {
            return Self::commit_staged_table_by_pointer(
                context,
                table_url,
                store_ctx,
                commit_info,
                staged,
                statement,
            )
            .await;
        }
        let catalog_table = lakehouse_table.catalog_table();
        let object_store = get_object_store_from_context(context, table_url)?;
        let snapshot_id = statement.snapshot_id();
        if Self::committed(context, catalog_table, &object_store, snapshot_id).await {
            statement.keep_all();
            return Ok(());
        }
        let prepared = prepare_bootstrap_snapshot(
            table_url,
            store_ctx,
            commit_info,
            &staged.metadata,
            statement,
        )
        .await?;
        let StagedTable {
            requirements,
            mut updates,
            ..
        } = staged;
        let creates_table = requirements.contains(&TableRequirement::NotExist);
        updates.extend(prepared.action_commit().updates().iter().cloned());
        let outcome = Self::try_commit_to_catalog(
            context,
            lakehouse_table.catalog_table(),
            lakehouse_table,
            requirements,
            updates,
            statement,
        )
        .await;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) if is_commit_state_unknown(&error) => {
                if Self::committed(context, catalog_table, &object_store, snapshot_id).await {
                    statement.keep_all();
                    return Ok(());
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        match outcome {
            CatalogCommitOutcome::Committed(_) => {
                prepared.commit_succeeded(statement).await;
                Ok(())
            }
            CatalogCommitOutcome::NotSupported => {
                statement.publication_did_not_happen();
                prepared.cleanup(statement).await;
                plan_err!("the catalog does not support committing a staged Iceberg table")
            }
            CatalogCommitOutcome::Conflict => {
                // A catalog that sent the request again after a lost answer can refuse the
                // resend because the first request took effect: the files are deleted only
                // once the table is known not to have this commit's snapshot.
                match Self::commit_outcome(context, catalog_table, &object_store, snapshot_id).await
                {
                    Some(true) => {
                        statement.keep_all();
                        return Ok(());
                    }
                    Some(false) => {
                        statement.publication_did_not_happen();
                        prepared.cleanup(statement).await;
                    }
                    None => {
                        return Err(commit_state_unknown_error(
                            "the catalog refused the commit",
                            None,
                        ));
                    }
                }
                if creates_table {
                    plan_err!("Iceberg table was created concurrently: {table_url}")
                } else {
                    plan_err!("Iceberg table changed while it was being replaced: {table_url}")
                }
            }
        }
    }

    /// Commits a staged create or replace to a catalog that holds the table's metadata
    /// pointer: the metadata file with the written files as the first snapshot, then one
    /// swap of the pointer from the base the statement planned against (none for a create).
    /// The table appears or changes only with its data; a moved pointer fails the statement.
    async fn commit_staged_table_by_pointer(
        context: &Arc<TaskContext>,
        table_url: &Url,
        store_ctx: &StoreContext,
        commit_info: &IcebergCommitInfo,
        staged: StagedTable,
        statement: &mut CommitStatement,
    ) -> Result<()> {
        let Some(lakehouse_table) = commit_info.lakehouse_table.as_ref() else {
            return internal_err!("a staged Iceberg table commit requires a catalog table");
        };
        let catalog_table = lakehouse_table.catalog_table();
        let object_store = get_object_store_from_context(context, table_url)?;
        let snapshot_id = statement.snapshot_id();
        // A replay of a statement that already committed finds the pointer moved and ends on
        // the conflict path, which looks for its snapshot: no read is needed first.
        let creates_table = staged.creates_table();
        let base = if creates_table {
            None
        } else {
            match staged.base_metadata_location.clone() {
                Some(base) => Some(base),
                None => {
                    return internal_err!(
                        "a staged Iceberg replace has no base metadata location: {table_url}"
                    );
                }
            }
        };
        let prepared = prepare_bootstrap_snapshot(
            table_url,
            store_ctx,
            commit_info,
            &staged.metadata,
            statement,
        )
        .await?;
        let published = publish_staged_snapshot(
            table_url,
            store_ctx,
            staged.metadata,
            &prepared,
            base.as_deref(),
            statement,
        )
        .await?;
        let new_location = Self::table_metadata_location(table_url, &published.metadata_file)?;
        Self::remember_metadata(context, &new_location, &published.metadata_json);
        let outcome = Self::update_catalog_metadata_location(
            context,
            catalog_table,
            &commit_info.table_properties,
            base.as_deref(),
            &new_location,
            statement,
        )
        .await;
        match outcome {
            Ok(()) => {
                statement.published(&published.metadata_file);
                prepared.commit_succeeded(statement).await;
                Ok(())
            }
            Err(error) if is_commit_state_unknown(&error) => {
                if Self::committed(context, catalog_table, &object_store, snapshot_id).await {
                    statement.keep_all();
                    return Ok(());
                }
                Err(error)
            }
            Err(error) if !is_catalog_conflict(&error) => Err(error),
            Err(error) => {
                // The files are deleted only once the table is known not to have this
                // commit's snapshot; a table that cannot be read keeps them.
                match Self::commit_outcome(context, catalog_table, &object_store, snapshot_id).await
                {
                    Some(true) => {
                        statement.keep_all();
                        return Ok(());
                    }
                    Some(false) => {}
                    None => {
                        return Err(commit_state_unknown_error(
                            "the metadata location update failed",
                            Some(&error),
                        ));
                    }
                }
                statement.publication_did_not_happen();
                if creates_table {
                    plan_err!("Iceberg table was created concurrently: {table_url}")
                } else {
                    plan_err!("Iceberg table changed while it was being replaced: {table_url}")
                }
            }
        }
    }

    /// Holds the metadata this commit wrote at `location` in the server's cache, before the
    /// catalog learns of it: publication and the reads that follow find it there.
    fn remember_metadata(context: &TaskContext, location: &str, json: &[u8]) {
        if let Ok(cache) = IcebergMetadataCache::of(context.session_config()) {
            cache.insert_written_metadata(location, json);
        }
    }

    fn table_metadata_location(table_url: &Url, metadata_file: &str) -> Result<String> {
        table_metadata_location(table_url, metadata_file)
    }

    async fn current_live_files(
        store_ctx: &StoreContext,
        table_metadata: &TableMetadata,
    ) -> Result<Vec<DataFile>> {
        crate::table::files::collect_live_files(store_ctx, table_metadata, 1, |file| Ok(Some(file)))
            .await
    }

    /// The live data and delete files of the partitions a dynamic overwrite replaces, which
    /// Iceberg's `ReplacePartitions` drops together.
    fn replaced_partition_files<'a>(
        added_data_files: &[DataFile],
        live_files: &'a [DataFile],
        default_spec: &PartitionSpec,
        schema: &IcebergSchema,
    ) -> Result<Vec<&'a DataFile>> {
        if added_data_files.is_empty() {
            return Ok(Vec::new());
        }
        let default_spec_id = default_spec.spec_id();
        let partition_field_count = default_spec.fields().len();
        if added_data_files.iter().any(|file| {
            file.partition_spec_id != default_spec_id
                || file.partition.len() != partition_field_count
        }) {
            return Err(DataFusionError::Plan(format!(
                "dynamic partition overwrite produced files that do not match the default Iceberg partition spec {default_spec_id}"
            )));
        }
        if live_files.iter().any(|file| {
            file.partition_spec_id != default_spec_id
                || file.partition.len() != partition_field_count
        }) {
            return Err(DataFusionError::NotImplemented(
                "dynamic partition overwrite is not supported for Iceberg tables with incomparable live partition specs"
                    .to_string(),
                ));
        }
        let partition_type = default_spec
            .partition_type(schema)
            .map_err(DataFusionError::Plan)?;
        let touched_partitions = added_data_files
            .iter()
            .map(|file| Self::canonical_partition_key(file, &partition_type))
            .collect::<Result<HashSet<_>>>()?;
        live_files
            .iter()
            .filter_map(
                |file| match Self::canonical_partition_key(file, &partition_type) {
                    Ok(key) if touched_partitions.contains(&key) => Some(Ok(file)),
                    Ok(_) => None,
                    Err(error) => Some(Err(error)),
                },
            )
            .collect()
    }

    fn canonical_partition_key(
        file: &DataFile,
        partition_type: &StructType,
    ) -> Result<PartitionKey> {
        let values = file
            .partition
            .iter()
            .zip(partition_type.fields())
            .map(|(value, field)| {
                let Some(Literal::Primitive(value)) = value else {
                    return match value {
                        None => Ok(None),
                        Some(_) => Err(DataFusionError::Plan(
                            "Iceberg partition values must be primitive literals".to_string(),
                        )),
                    };
                };
                let Type::Primitive(expected_type) = field.field_type.as_ref() else {
                    return Err(DataFusionError::Plan(
                        "Iceberg partition fields must have primitive result types".to_string(),
                    ));
                };
                let value = expected_type
                    .promote_literal(value)
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Iceberg partition value {value:?} is incompatible with {expected_type}"
                        ))
                    })?
                    .into_owned();
                Ok(Some(Literal::Primitive(value)))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(PartitionKey::new(file.partition_spec_id, &values))
    }

    fn merge_writer_commit_meta(
        accumulated: &mut Option<CommitMeta>,
        mut incoming: CommitMeta,
    ) -> Result<()> {
        let Some(existing) = accumulated.as_mut() else {
            *accumulated = Some(incoming);
            return Ok(());
        };

        let action_summary = match (&existing.action_summary, &incoming.action_summary) {
            (Some(existing), Some(incoming)) => Some(existing.checked_add(incoming)?),
            (None, None) => None,
            _ => return internal_err!("Inconsistent Iceberg action summary availability"),
        };
        incoming.action_summary.clone_from(&existing.action_summary);
        let incoming_statistics = incoming.statistics.take();
        let existing_statistics = existing.statistics.take();
        let existing_row_count = existing.row_count;
        let incoming_row_count = incoming.row_count;
        let incoming_removals = std::mem::take(&mut incoming.removed_data_file_paths);
        incoming
            .removed_data_file_paths
            .clone_from(&existing.removed_data_file_paths);
        let incoming_replaced = std::mem::take(&mut incoming.replaced_delete_file_paths);
        incoming
            .replaced_delete_file_paths
            .clone_from(&existing.replaced_delete_file_paths);
        incoming.row_count = existing.row_count;
        incoming.writer_id.clone_from(&existing.writer_id);
        incoming.writer_partition = existing.writer_partition;
        incoming.writer_partitions = existing.writer_partitions;
        existing.publish_deadline = existing
            .publish_deadline
            .into_iter()
            .chain(incoming.publish_deadline)
            .min();
        incoming.publish_deadline = existing.publish_deadline;
        if existing != &incoming {
            return Err(DataFusionError::Internal(
                "inconsistent commit_meta actions from Iceberg writer partitions".to_string(),
            ));
        }
        existing.action_summary = action_summary;
        existing.statistics = match (existing_statistics, incoming_statistics) {
            // A writer that wrote no rows sketched none.
            (Some(existing), Some(_)) if incoming_row_count == 0 => Some(existing),
            (Some(_), Some(incoming)) if existing_row_count == 0 => Some(incoming),
            (Some(mut existing), Some(incoming)) => {
                if let Err(error) = existing.merge(&incoming) {
                    log::warn!("the write keeps no statistics: {error}");
                    existing.sketches = None;
                }
                Some(existing)
            }
            (None, None) => None,
            // Writers that did not all sketch their rows leave the write without statistics.
            (Some(written), None) | (None, Some(written)) => Some(WrittenStatistics {
                replace: written.replace,
                sketches: None,
            }),
        };
        existing.removed_data_file_paths.extend(incoming_removals);
        existing
            .replaced_delete_file_paths
            .extend(incoming_replaced);
        existing.row_count = existing
            .row_count
            .checked_add(incoming_row_count)
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "Iceberg writer row count overflow across partitions".to_string(),
                )
            })?;
        Ok(())
    }
}

#[async_trait]
impl ExecutionPlan for IcebergCommitExec {
    fn name(&self) -> &'static str {
        "IcebergCommitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("IcebergCommitExec requires exactly one child");
        }
        if self.has_prepared_files()
            && !children[0].is::<datafusion::physical_plan::empty::EmptyExec>()
        {
            return internal_err!("a prepared Iceberg commit cannot accept another writer");
        }
        let mut commit = Self::new(
            Arc::clone(&children[0]),
            self.table_url.clone(),
            self.lakehouse_table.clone(),
            self.snapshot_update_kind,
        )
        .with_commit_permit(self.permit.clone())
        .with_branch(self.branch.clone())
        .with_expected_snapshot_id(self.expected_snapshot_id)
        .with_validation(self.validation.clone())
        .with_snapshot_id(self.snapshot_id)
        .with_removed_data_file_paths(self.removed_data_file_paths.clone())
        .with_dynamic_partition_overwrite(self.dynamic_partition_overwrite)
        .with_remove_dangling_deletes(self.remove_dangling_deletes)
        .with_staged_table(self.staged_table.as_deref().cloned())
        .with_expected_table_uuid(self.expected_table_uuid)
        .with_output(self.output);
        commit.buffered.clone_from(&self.buffered);
        Ok(Arc::new(commit))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("IcebergCommitExec can only be executed in a single partition");
        }

        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions != 1 {
            return internal_err!(
                "IcebergCommitExec requires exactly one input partition, got {input_partitions}"
            );
        }

        let mut completions =
            crate::physical_plan::writer_completion::WriterCompletions::for_plan(&self.input)?;
        // A barrier executes its dependent plan only after its catalog preconditions finish.
        // From this point a retry can run the write alone, without repeating those commands.
        if self.permit.as_ref().is_some_and(|permit| !permit.start()) {
            return Err(DataFusionError::Execution(
                "write superseded before commit".into(),
            ));
        }
        let input_stream = self.input.execute(0, Arc::clone(&context))?;
        let prepared = self.take_prepared()?;
        let buffered = self.buffered.clone();

        let table_url = self.table_url.clone();
        let lakehouse_table = self.lakehouse_table.clone();
        let snapshot_update_kind = self.snapshot_update_kind;
        let branch = self.branch.clone();
        let expected_snapshot_id = self.expected_snapshot_id;
        let validation = self.validation.clone();
        let planned_removed_data_file_paths = self.removed_data_file_paths.clone();
        let dynamic_partition_overwrite = self.dynamic_partition_overwrite;
        let remove_dangling_deletes = self.remove_dangling_deletes;
        let staged_table = self.staged_table.clone();
        let output = self.output;
        let schema = self.schema();
        let metrics = CommitMetrics::new(&self.metrics);
        let snapshot_id = self.snapshot_id;
        let expected_table_uuid = self.expected_table_uuid;
        let permit = self.permit.clone();
        let future = async move {
            let output_batch = |rows, added: bool, snapshot: Option<&Snapshot>| {
                if snapshot_update_kind != SnapshotUpdateKind::RewriteDataFiles {
                    return commit_output_batch(
                        Arc::clone(&schema),
                        &output,
                        rows,
                        added.then_some(snapshot_id),
                    );
                }
                let count = |key: &str| -> Result<_> {
                    let value = snapshot
                        .and_then(|s| s.summary().additional_properties.get(key))
                        .map_or("0", String::as_str);
                    let n = value.parse::<i32>().map_err(|error| {
                        DataFusionError::Execution(format!(
                            "Invalid rewrite count {key}={value}: {error}"
                        ))
                    })?;
                    Ok(Arc::new(Int32Array::from(vec![n])) as datafusion::arrow::array::ArrayRef)
                };
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![count("added-data-files")?, count("removed-delete-files")?],
                )?)
            };
            let (mut statement, mut writers) = match prepared {
                Some(files) => (files.statement, files.writers),
                None => (
                    CommitStatement::new(snapshot_id).with_metadata_cache(
                        IcebergMetadataCache::of(context.session_config()).ok(),
                    ),
                    WriterOutput::default(),
                ),
            };
            let mut written = Vec::new();
            let result = async {
            let object_store = get_object_store_from_context(&context, &table_url)?;
            let store_ctx = StoreContext::new(object_store.clone(), &table_url)?
                .with_metadata_cache(statement.metadata_cache().cloned());

            writers.collect::<false>(input_stream, &mut completions, &mut statement, &store_ctx).await?;
            if permit.as_ref().is_some_and(|permit| !permit.claim()) {
                return Err(DataFusionError::Execution("write superseded before commit".into()));
            }
            if let Some(commit) = &buffered {
                commit.finish_writer(&mut writers)?;
            }
            let WriterOutput { data: added_data_files, deletes: added_delete_files, meta: commit_meta, producers, .. } = writers;
            written = written_files(&store_ctx, &table_url, &added_data_files);
            metrics.record(&added_data_files, &added_delete_files);
            let _commit_time = metrics.commit_time.timer();
            // No-op path (e.g. IgnoreIfExists on existing table): no rows, no meta.
            if commit_meta.is_none() && added_data_files.is_empty() && added_delete_files.is_empty()
            {
                return output_batch(0, false, None);
            }

            let commit_meta = commit_meta.ok_or_else(|| {
                DataFusionError::Internal(
                    "missing commit_meta action from writer output".to_string(),
                )
            })?;

            statement.inherit_publish_deadline(commit_meta.publish_deadline
                .into_iter()
                .chain(commit_meta.lakehouse_table.as_ref().and_then(|table| table.publish_deadline))
                .chain(lakehouse_table.as_ref().and_then(|table| table.publish_deadline))
                .min());
            let skip_empty_commit = commit_meta.skip_empty_commit;
            let mut removed_data_file_paths = planned_removed_data_file_paths;
            let mut removed_delete_files = Vec::new();
            let replaced_delete_file_paths = commit_meta.replaced_delete_file_paths;
            removed_data_file_paths.extend(commit_meta.removed_data_file_paths);
            removed_data_file_paths.sort();
            removed_data_file_paths.dedup();

            let commit_info = IcebergCommitInfo {
                table_uri: commit_meta.table_uri,
                row_count: commit_meta.row_count,
                action_summary: commit_meta.action_summary,
                data_files: added_data_files,
                delete_files: added_delete_files,
                manifest_path: String::new(),
                manifest_list_path: String::new(),
                updates: vec![],
                requirements: commit_meta.requirements,
                table_properties: commit_meta.table_properties,
                lakehouse_table: commit_meta.lakehouse_table.or(lakehouse_table),
                snapshot_update_kind,
                schema: commit_meta.schema,
                partition_spec: commit_meta.partition_spec,
                statistics: commit_meta.statistics,
            };
            if let Some(staged) = staged_table {
                Self::commit_staged_table(&context, &table_url, &store_ctx, &commit_info, *staged, &mut statement)
                    .await?;
                return output_batch(commit_info.row_count, true, None);
            }
            if !snapshot_update_kind.is_targeted_rewrite()
                && (dynamic_partition_overwrite || !removed_data_file_paths.is_empty())
            {
                return Err(DataFusionError::Internal(
                    "scoped overwrite requires a copy-on-write snapshot update".to_string(),
                ));
            }
            if dynamic_partition_overwrite && !removed_data_file_paths.is_empty() {
                return Err(DataFusionError::Internal(
                    "dynamic partition overwrite cannot carry planned removal paths".to_string(),
                ));
            }
            let catalog_table = commit_info
                .lakehouse_table
                .as_ref()
                .map(|context| context.catalog_table().to_vec());
            // Ordinary plans may have run before. Keep their files until
            // we know this snapshot wasn't committed on a previous run.
            // Buffered files or checkpoints can only be taken once. A failed
            // first read still owns all the uploads from that submission.
            if buffered.is_none() {
                statement.publication_started();
            }
            let catalog_table_info = match catalog_table.as_ref() {
                Some(table) => Self::load_catalog_table_info(&context, table).await?,
                None => CatalogTableInfo::default(),
            };
            let catalog_commit_mode = IcebergCatalogCommitMode::resolve(
                commit_info.lakehouse_table.as_ref(),
                &catalog_table_info,
                &commit_info.table_properties,
            )?;
            // A buffered append binds the table UUID and the writer's
            // requirements, but its last upload can precede publication by
            // a whole collection window. Start it from the pointer we just
            // checked. Other writes may need their planned base for validation.
            let buffered_append = expected_table_uuid.is_some()
                && snapshot_update_kind == SnapshotUpdateKind::FastAppend;
            let planned_location = metadata_location_from_properties(&commit_info.table_properties);
            let catalog_recorded_metadata_location = if buffered_append {
                catalog_table_info.metadata_location.clone().or(planned_location)
            } else {
                planned_location.or_else(|| catalog_table_info.metadata_location.clone())
            };
            // A catalog entry can precede the first metadata commit for a write planned without
            // a base table. Only that plan may initialize the catalog pointer with a CAS update.
            let initializes_catalog_metadata_pointer = initializes_catalog_metadata_pointer(
                expected_snapshot_id,
                catalog_commit_mode,
                catalog_recorded_metadata_location.as_deref(),
            );
            let catalog_metadata_location = if initializes_catalog_metadata_pointer {
                None
            } else {
                resolve_iceberg_metadata_location(
                    commit_info.lakehouse_table.as_ref(),
                    catalog_recorded_metadata_location.clone(),
                    catalog_table_info.is_catalog_managed_iceberg_table
                        || catalog_managed_iceberg_from_properties(&commit_info.table_properties),
                )?
            };

            // Managed external catalogs use the authoritative metadata-location.
            // Path tables may record metadata-location in the session catalog for display, but
            // their current state is discovered from the authoritative metadata directory listing.
            let latest = if initializes_catalog_metadata_pointer {
                None
            } else if let Some(location) = &catalog_metadata_location {
                Some(metadata_location_to_object_path_string(location)?)
            } else {
                match crate::table::find_latest_metadata_file(&object_store, &table_url).await {
                    Ok(path) => Some(path),
                    Err(DataFusionError::External(e)) if matches!(e.downcast_ref::<CatalogError>(), Some(CatalogError::NotFound(..))) => None,
                    Err(error) => return Err(error),
                }
            };
            let catalog_metadata_table = catalog_table
                .as_ref()
                .filter(|_| catalog_commit_mode.uses_catalog_metadata());
            let catalog_commit_table = catalog_table
                .as_ref()
                .filter(|_| catalog_commit_mode.uses_catalog_commit());
            let catalog_metadata_update_table = catalog_table
                .as_ref()
                .filter(|_| catalog_commit_mode.uses_metadata_location_update());
            let catalog_registered_metadata_table = catalog_table
                .as_ref()
                .filter(|_| matches!(catalog_commit_mode, IcebergCatalogCommitMode::Filesystem));
            log::debug!(
                "Iceberg catalog commit context: table={:?}, metadata_location={:?}, mode={:?}",
                catalog_table,
                catalog_metadata_location,
                catalog_commit_mode
            );

            let initial_latest_meta = if let Some(path) = latest {
                path
            } else {
                if expected_table_uuid.is_some() {
                    return Err(replaced_table_error(&table_url));
                }
                statement.publication_did_not_happen();
                check_requirements(None, &commit_info.requirements)?;
                if let Some(catalog_table) = catalog_metadata_update_table {
                    let bootstrap_result = bootstrap_new_table_with_style(
                        &table_url,
                        &store_ctx,
                        &commit_info,
                        NewTableMetadataStyle::Uuid,
                        &mut statement,
                    )
                    .await?;
                    let new_metadata_location =
                        Self::table_metadata_location(&table_url, &bootstrap_result.metadata_file)?;
                    Self::remember_metadata(
                        &context,
                        &new_metadata_location,
                        &bootstrap_result.metadata_json,
                    );
                    match Self::update_catalog_metadata_location(
                        &context,
                        catalog_table,
                        &commit_info.table_properties,
                        None,
                        &new_metadata_location,
                        &mut statement,
                    )
                    .await
                    {
                        Ok(()) => statement.committed(&bootstrap_result.kept).await,
                        Err(error)
                            if is_catalog_conflict(&error) || is_commit_state_unknown(&error) =>
                        {
                            return match Self::commit_outcome(
                                &context,
                                catalog_table,
                                &object_store,
                                snapshot_id,
                            )
                            .await
                            {
                                Some(true) => {
                                    statement.keep_all();
                                    output_batch(commit_info.row_count, true, None)
                                }
                                Some(false) => Err(error),
                                None => Err(commit_state_unknown_error(
                                    "the catalog refused the metadata location initialization",
                                    Some(&error),
                                )),
                            };
                        }
                        Err(error) => return Err(error),
                    }
                } else if catalog_commit_mode.uses_catalog_commit() {
                    return Err(DataFusionError::Plan(
                        "missing Iceberg metadata for catalog-authoritative table".to_string(),
                    ));
                } else {
                    // Bootstrap a new table using the Hadoop/path-table convention.
                    let bootstrap_result = bootstrap_new_table_with_style(
                        &table_url,
                        &store_ctx,
                        &commit_info,
                        NewTableMetadataStyle::Hadoop,
                        &mut statement,
                    )
                    .await?;
                    if let Some(catalog_table) = catalog_registered_metadata_table {
                        let new_metadata_location = Self::table_metadata_location(
                            &table_url,
                            &bootstrap_result.metadata_file,
                        )?;
                        Self::remember_metadata(
                            &context,
                            &new_metadata_location,
                            &bootstrap_result.metadata_json,
                        );
                        Self::record_registered_metadata_location(
                            &context,
                            catalog_table,
                            &commit_info.table_properties,
                            catalog_recorded_metadata_location.as_deref(),
                            &new_metadata_location,
                            statement.publish_deadline(),
                        )
                        .await;
                    }
                }

                return output_batch(commit_info.row_count, true, None);
            };

            let mut attempts: Option<CommitAttempts> = None;
            // Whether the catalog refused the last attempt and the table could not be read to
            // tell whether an earlier request of it took effect.
            let mut last_outcome_unknown = false;
            loop {
                let turn = commit_turn(context.session_config(), table_url.as_str()).await;
                let first_attempt = attempts.is_none();
                let previous_outcome_unknown = std::mem::take(&mut last_outcome_unknown);
                let read = async {
                    // The first attempt starts from the state the statement was planned on, as
                    // the cache holds it. Its file may be gone, when later commits replaced it
                    // and their clean-up deleted it: the attempt then reads the table as it is
                    // now, as a retry does, and validates against what was committed since.
                    let mut planned = first_attempt && context.session_config().get_extension::<crate::catalog_tables::MaintenanceTarget>().is_none();
                    let mut gone = 0;
                    loop {
                        let catalog_metadata_location = if planned {
                            catalog_metadata_location.clone()
                        } else if let Some(catalog_table) = catalog_metadata_table {
                            let location =
                                Self::load_catalog_metadata_location(&context, catalog_table)
                                    .await?;
                            if location.is_none() {
                                // Only NotFound means the table is gone, rather than unreadable.
                                return Ok(None);
                            }
                            location
                        } else {
                            catalog_metadata_location.clone()
                        };
                        let latest_meta = if planned {
                            initial_latest_meta.clone()
                        } else if let Some(location) = catalog_metadata_location.as_deref() {
                            metadata_location_to_object_path_string(location)?
                        } else {
                            crate::table::find_latest_metadata_file(&object_store, &table_url)
                                .await?
                        };
                        let cached = match (planned, catalog_metadata_location.as_deref()) {
                            (true, Some(location)) => IcebergMetadataCache::of(
                                context.session_config(),
                            )
                            .ok()
                            .and_then(|cache| cache.table_metadata(location)),
                            _ => None,
                        };
                        if let Some(table_meta) = cached {
                            return Ok::<_, DataFusionError>(Some((
                                catalog_metadata_location,
                                latest_meta,
                                table_meta,
                            )));
                        }
                        match load_metadata_file_bytes(&object_store, &latest_meta).await {
                            Ok(bytes) => {
                                let table_meta = Arc::new(
                                    TableMetadata::from_json(&bytes).map_err(external_error)?
                                );
                                return Ok(Some((
                                    catalog_metadata_location,
                                    latest_meta,
                                    table_meta,
                                )));
                            }
                            Err(error) if is_not_found(&error) && gone < MAX_GONE_METADATA_READS => {
                                planned = false;
                                gone += 1;
                            }
                            Err(error) if is_not_found(&error) => {
                                return Err(metadata_file_gone(
                                    catalog_metadata_location.as_deref().unwrap_or(&latest_meta),
                                ));
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                .await;
                let (catalog_metadata_location, latest_meta, mut table_meta) = match read {
                    Ok(Some(read)) => read,
                    // Our swap may have landed before the table was dropped: keep the files.
                    Ok(None) if previous_outcome_unknown => {
                        return Err(commit_state_unknown_error(
                            "the catalog refused the commit and the table no longer exists",
                            None,
                        ));
                    }
                    Ok(None) => {
                        statement.publication_did_not_happen();
                        return plan_err!("catalog-authoritative Iceberg table no longer exists");
                    }
                    // The write may have been committed: the error must say so.
                    Err(error) if previous_outcome_unknown => {
                        return Err(commit_state_unknown_error(
                            "the catalog refused the commit",
                            Some(&error),
                        ));
                    }
                    Err(error) => return Err(error),
                };
                if let Some(expected) = expected_table_uuid
                    && table_meta.table_uuid != Some(expected)
                {
                    return Err(replaced_table_error(&table_url));
                }
                if let Some(snapshot) = table_meta.snapshots.iter().find(|s| s.snapshot_id() == snapshot_id) {
                    // An attempt whose outcome was lost, or an earlier run of this plan, committed.
                    statement.keep_all();
                    return output_batch(commit_info.row_count, true, Some(snapshot));
                }
                if first_attempt {
                    statement.publication_did_not_happen();
                }
                let attempts = match &mut attempts {
                    Some(attempts) => attempts,
                    None => attempts.insert(
                        CommitRetryPolicy::from_properties(&table_meta.properties)
                            .map_err(DataFusionError::Plan)?
                            .start(),
                    ),
                };
                check_requirements(Some(&table_meta), &commit_info.requirements)?;
                if buffered_append {
                    // Recheck restrictions such as write-audit-publish on
                    // each new base, after resolving a possibly lost reply.
                    crate::properties::validate_write_properties(&table_meta.properties)?;
                }
                crate::catalog_tables::check_base(&context, &table_meta, None)?;
                let base = branch.view(&table_meta)?;
                if dynamic_partition_overwrite {
                    let default_spec = table_meta.default_partition_spec().ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata has no default partition spec".to_string(),
                        )
                    })?;
                    let live_files = Self::current_live_files(&store_ctx, &base).await?;
                    let current_schema = table_meta.current_schema().ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata has no current schema".to_string(),
                        )
                    })?;
                    let (data, deletes): (Vec<_>, Vec<_>) = Self::replaced_partition_files(
                        &commit_info.data_files,
                        &live_files,
                        default_spec,
                        current_schema,
                    )?
                    .into_iter()
                    .partition(|file| file.content == DataContentType::Data);
                    removed_data_file_paths = sorted_paths(data);
                    removed_delete_files = deletes.into_iter().cloned().collect();
                }
                if let Some(validation) = &validation {
                    if validation.removes_matching_files
                        && base
                            .current_snapshot()
                            .map(|snapshot| snapshot.snapshot_id())
                            != expected_snapshot_id.flatten()
                    {
                        removed_data_file_paths = validation
                            .filter
                            .matching_live_files(&store_ctx, &base)
                            .await?;
                    }
                    let pending = PendingCommit {
                        kind: snapshot_update_kind,
                        dynamic_partition_overwrite,
                        added_data_files: &commit_info.data_files,
                        added_delete_files: &commit_info.delete_files,
                        removed_data_file_paths: &removed_data_file_paths,
                    };
                    validation
                        .validate(&store_ctx, &base, &pending)
                        .await?;
                }
                // The files a rewrite adds keep the data sequence number of the snapshot it
                // read, whatever was committed since.
                let added_data_sequence_number =
                    if snapshot_update_kind == SnapshotUpdateKind::RewriteDataFiles {
                        Some(rewrite_sequence_number(&table_meta, validation.as_ref())?)
                    } else {
                        None
                    };
                if let Some(sequence_number) = added_data_sequence_number
                    && remove_dangling_deletes
                {
                    removed_delete_files = dangling_delete_files(
                        &store_ctx,
                        &base,
                        &removed_data_file_paths,
                        &commit_info.data_files,
                        sequence_number,
                    )
                    .await?;
                }
                if (skip_empty_commit
                    || empty_rewrite_is_noop(snapshot_update_kind, dynamic_partition_overwrite))
                    && commit_info.data_files.is_empty()
                    && commit_info.delete_files.is_empty()
                    && removed_data_file_paths.is_empty()
                    && removed_delete_files.is_empty()
                {
                    return output_batch(commit_info.row_count, false, None);
                }
                let mut metadata_updates = Vec::new();
                // Recheck after every rebase, including the first snapshot. The
                // parent-ref requirement serializes producer advances. Never
                // publish the files alone or silently drop a losing statement.
                if !producers.is_empty() {
                    let Some(updates) = crate::producer::updates(&table_meta.properties, &producers, snapshot_id)? else {
                        if previous_outcome_unknown {
                            return Err(commit_state_unknown_error("producer checkpoint changed during publication", None));
                        }
                        return Err(external_error(crate::buffered_append::CommitConflict(attempts.failed() + 1)));
                    };
                    // Only a catalog that can fall back to a metadata pointer
                    // needs both representations of the producer updates.
                    if catalog_commit_mode.uses_catalog_commit() {
                        if catalog_commit_mode == IcebergCatalogCommitMode::CompatibilityCatalogCommit {
                            Arc::make_mut(&mut table_meta).properties.extend(updates.clone());
                        }
                        metadata_updates.push(TableUpdate::SetProperties { updates });
                    } else {
                        Arc::make_mut(&mut table_meta).properties.extend(updates);
                    }
                }
                if let Some(new_schema) = commit_info.schema.clone() {
                    let schema_id = new_schema.schema_id();
                    let should_add_schema = !table_meta
                        .schemas
                        .iter()
                        .any(|schema| schema.schema_id() == schema_id);
                    let should_set_current_schema = table_meta.current_schema_id != schema_id;
                    let table_meta = Arc::make_mut(&mut table_meta);
                    metadata_updates.extend(crate::properties::evolve_column_index(
                        table_meta,
                        &new_schema,
                    ));
                    Self::apply_schema_update(table_meta, new_schema.clone())?;
                    if should_add_schema {
                        metadata_updates.push(TableUpdate::AddSchema {
                            schema: Box::new(new_schema),
                        });
                    }
                    if should_set_current_schema {
                        metadata_updates.push(TableUpdate::SetCurrentSchema { schema_id });
                    }
                }
                let mut partition_spec_for_commit = table_meta
                    .default_partition_spec()
                    .cloned()
                    .unwrap_or_else(PartitionSpec::unpartitioned_spec);
                if let Some(new_spec) = commit_info.partition_spec.clone() {
                    let spec = new_spec;
                    let spec_id = spec.spec_id();
                    let should_add_spec = !table_meta
                        .partition_specs
                        .iter()
                        .any(|partition_spec| partition_spec.spec_id() == spec_id);
                    let should_set_default_spec = table_meta.default_spec_id != spec_id;
                    Self::apply_partition_spec_update(Arc::make_mut(&mut table_meta), spec.clone())?;
                    partition_spec_for_commit = spec;
                    if should_add_spec {
                        metadata_updates.push(TableUpdate::AddSpec {
                            spec: Self::unbound_partition_spec(&partition_spec_for_commit),
                        });
                    }
                    if should_set_default_spec {
                        metadata_updates.push(TableUpdate::SetDefaultSpec { spec_id });
                    }
                }
                let maybe_snapshot = branch.view(&table_meta)?.current_snapshot().cloned();
                let schema_iceberg = table_meta.current_schema().cloned().ok_or_else(|| {
                    DataFusionError::Plan("No current schema in table metadata".to_string())
                })?;
                // A catalog may have created the table with a schema its version cannot hold.
                check_schema_format_version(
                    &schema_iceberg,
                    table_meta.format_version,
                    SchemaFor::ExistingTable,
                )?;
                // A catalog append sends updates against the base. Share that base with
                // readers until an update actually needs to change its metadata.
                if !table_meta.has_required_format_fields() {
                    Arc::make_mut(&mut table_meta).ensure_required_format_fields();
                }
                let row_lineage_start_row_id = (table_meta.format_version >= FormatVersion::V3)
                    .then(|| table_meta.next_row_id.unwrap_or(0));

                // If metadata exists but there is no current snapshot (e.g. from a CREATE TABLE),
                // bootstrap the first snapshot as a normal metadata version.
                if maybe_snapshot.is_none() {
                    let mut catalog_fallback_table = catalog_metadata_update_table;
                    if let Some(catalog_table) = catalog_commit_table {
                        let prepared_snapshot = prepare_bootstrap_snapshot(
                            &table_url,
                            &store_ctx,
                            &commit_info,
                            &table_meta,
                            &mut statement,
                        )
                        .await?;
                        let action_requirements =
                            prepared_snapshot.action_commit().requirements().to_vec();
                        if let Err(error) =
                            check_requirements(Some(&table_meta), &action_requirements)
                        {
                            prepared_snapshot.cleanup(&mut statement).await;
                            return Err(error);
                        }
                        let requirements = catalog_requirements(
                            &table_meta,
                            &commit_info.requirements,
                            &action_requirements,
                        );
                        let mut updates = metadata_updates;
                        updates.extend(prepared_snapshot.action_commit().updates().to_vec());
                        let lakehouse_table = match commit_info.lakehouse_table.as_ref() {
                            Some(table) => table,
                            None => {
                                prepared_snapshot.cleanup(&mut statement).await;
                                return Err(DataFusionError::Internal(
                                    "missing lakehouse context for Iceberg catalog commit"
                                        .to_string(),
                                ));
                            }
                        };
                        let catalog_outcome = match Self::try_commit_to_catalog(
                            &context,
                            catalog_table,
                            lakehouse_table,
                            requirements,
                            updates,
                            &mut statement,
                        )
                        .await
                        {
                            Ok(outcome) => outcome,
                            Err(error) if is_commit_state_unknown(&error) => {
                                if Self::committed(&context, catalog_table, &object_store, snapshot_id)
                                    .await
                                {
                                    statement.keep_all();
                                    return output_batch(commit_info.row_count, true, None);
                                }
                                return Err(error);
                            }
                            Err(error) => return Err(error),
                        };
                        match catalog_outcome {
                            CatalogCommitOutcome::Committed(committed) => {
                                if let Some(metadata_location) = committed.metadata_location() {
                                    log::debug!(
                                        "Iceberg catalog commit returned metadata-location={metadata_location}"
                                    );
                                }
                                if committed.payload().is_some() {
                                    log::trace!("Iceberg catalog commit returned a payload");
                                }
                                prepared_snapshot.commit_succeeded(&mut statement).await;
                                return output_batch(commit_info.row_count, true, None);
                            }
                            CatalogCommitOutcome::NotSupported => {
                                statement.publication_did_not_happen();
                                prepared_snapshot.cleanup(&mut statement).await;
                                if matches!(
                                    catalog_commit_mode,
                                    IcebergCatalogCommitMode::CompatibilityCatalogCommit
                                ) {
                                    catalog_fallback_table = Some(catalog_table);
                                } else {
                                    return Err(DataFusionError::Plan(
                                        "Iceberg catalog commit is not supported by the resolved catalog authority"
                                            .to_string(),
                                    ));
                                }
                            }
                            CatalogCommitOutcome::Conflict => {
                                // A catalog can refuse a resend whose first request took
                                // effect: the attempt's files are deleted only once the table
                                // is known not to have its snapshot. Otherwise they stay, and
                                // the next attempt's read of the table tells.
                                let outcome_unknown = match Self::commit_outcome(
                                    &context,
                                    catalog_table,
                                    &object_store,
                                    snapshot_id,
                                )
                                .await
                                {
                                    Some(true) => {
                                        statement.keep_all();
                                        return output_batch(commit_info.row_count, true, None);
                                    }
                                    Some(false) => {
                                        statement.publication_did_not_happen();
                                        prepared_snapshot.cleanup(&mut statement).await;
                                        false
                                    }
                                    None => true,
                                };
                                drop(turn);
                                if !attempts.retry().await {
                                    return Err(if outcome_unknown {
                                        commit_state_unknown_error(
                                            "the catalog refused the commit",
                                            None,
                                        )
                                    } else {
                                        commit_conflict_error(attempts, output)
                                    });
                                }
                                last_outcome_unknown = outcome_unknown;
                                continue;
                            }
                        }
                    }

                    let persist_strategy = if catalog_fallback_table.is_some() {
                        PersistStrategy::NewUuidVersion
                    } else {
                        PersistStrategy::NewVersion
                    };
                    let previous_metadata_file = catalog_fallback_table
                        .is_some()
                        .then_some(catalog_metadata_location.as_deref())
                        .flatten();
                    let bootstrap_result = bootstrap_first_snapshot(
                        &table_url,
                        &store_ctx,
                        &commit_info,
                        Arc::unwrap_or_clone(table_meta),
                        &latest_meta,
                        previous_metadata_file,
                        persist_strategy,
                        &mut statement,
                    )
                    .await?;
                    if let (Some(catalog_table), Some(previous_metadata_location)) =
                        (catalog_fallback_table, catalog_metadata_location.as_deref())
                    {
                        let new_metadata_location = Self::table_metadata_location(
                            &table_url,
                            &bootstrap_result.metadata_file,
                        )?;
                        Self::remember_metadata(
                            &context,
                            &new_metadata_location,
                            &bootstrap_result.metadata_json,
                        );
                        match Self::update_catalog_metadata_location(
                            &context,
                            catalog_table,
                            &commit_info.table_properties,
                            Some(previous_metadata_location),
                            &new_metadata_location,
                            &mut statement,
                        )
                        .await
                        {
                            Ok(()) => statement.committed(&bootstrap_result.kept).await,
                            Err(error)
                                if is_catalog_conflict(&error) || is_commit_state_unknown(&error) =>
                            {
                                let conflict = is_catalog_conflict(&error);
                                if conflict {
                                    log::warn!(
                                        "Iceberg metadata location update conflict: {error}"
                                    );
                                }
                                drop(turn);
                                if conflict && attempts.retry().await {
                                    // The swap may have taken effect. Resolve it on the next
                                    // authoritative read, without an extra outcome lookup.
                                    last_outcome_unknown = true;
                                    continue;
                                }
                                return match Self::commit_outcome(
                                    &context,
                                    catalog_table,
                                    &object_store,
                                    snapshot_id,
                                )
                                .await
                                {
                                    Some(true) => {
                                        statement.keep_all();
                                        output_batch(commit_info.row_count, true, None)
                                    }
                                    Some(false) if is_catalog_conflict(&error) => {
                                        Err(commit_conflict_error(attempts, output))
                                    }
                                    Some(false) => Err(error),
                                    None => Err(commit_state_unknown_error(
                                        "the catalog refused the metadata location update",
                                        Some(&error),
                                    )),
                                };
                            }
                            Err(error) => return Err(error),
                        }
                    } else if let Some(catalog_table) = catalog_registered_metadata_table {
                        let new_metadata_location = Self::table_metadata_location(
                            &table_url,
                            &bootstrap_result.metadata_file,
                        )?;
                        Self::remember_metadata(
                            &context,
                            &new_metadata_location,
                            &bootstrap_result.metadata_json,
                        );
                        Self::record_registered_metadata_location(
                            &context,
                            catalog_table,
                            &commit_info.table_properties,
                            catalog_recorded_metadata_location.as_deref(),
                            &new_metadata_location,
                            statement.publish_deadline(),
                        )
                        .await;
                    }

                    return output_batch(commit_info.row_count, true, None);
                }

                let snapshot = maybe_snapshot.ok_or_else(|| {
                    DataFusionError::Plan("No current snapshot in table metadata".to_string())
                })?;

                let current_version = metadata_file_version_from_path(&latest_meta).unwrap_or(0);
                let next_version = current_version + 1;

                // Catalog commits are ordered by their expected metadata pointer, not
                // by unreferenced metadata objects left in the table directory.
                let existing_for_next = if catalog_commit_mode.uses_catalog_metadata() {
                    vec![]
                } else {
                    metadata_files_for_version(&store_ctx, next_version).await?
                };
                if !existing_for_next.is_empty() {
                    log::warn!(
                        "Detected existing metadata files for version {}: {:?}. Retrying attempt {}",
                        next_version,
                        existing_for_next,
                        attempts.failed() + 2
                    );
                    drop(turn);
                    if !attempts.retry().await {
                        return Err(commit_conflict_error(attempts, output));
                    }
                    continue;
                }

                // Build transaction and action based on the snapshot update algorithm.
                let tx = Transaction::new(
                    table_url.to_string(),
                    snapshot,
                    table_meta.last_sequence_number,
                );
                let manifest_meta = tx.default_manifest_metadata(
                    &schema_iceberg,
                    &partition_spec_for_commit,
                    table_meta.format_version,
                );
                // This attempt's parent decides what the written rows' sketches merge with.
                let statistics = match &commit_info.statistics {
                    Some(written) => {
                        match snapshot_statistics(
                            written,
                            commit_info.row_count,
                            branch.view(&table_meta)?.as_ref(),
                            &store_ctx,
                            statement.metadata_cache().map(|cache| cache.as_ref()),
                        )
                        .await
                        {
                            Ok(statistics) => statistics,
                            Err(error) => {
                                log::warn!(
                                    "the commit to {table_url} keeps no statistics: {error}"
                                );
                                None
                            }
                        }
                    }
                    None => None,
                };
                let prepared_snapshot = SnapshotProducer::new(
                    &tx,
                    commit_info.data_files.clone(),
                    Some(store_ctx.clone()),
                    Some(manifest_meta),
                )
                .with_statistics(statistics)
                .with_action_summary_properties(
                    commit_info
                        .action_summary
                        .as_ref()
                        .map(|summary| summary.properties())
                        .unwrap_or_default(),
                )
                .with_added_delete_files(commit_info.delete_files.clone())
                .with_removed_data_file_paths(removed_data_file_paths.clone())
                .with_removed_delete_files(removed_delete_files.clone())
                .with_replaced_delete_file_paths(replaced_delete_file_paths.clone())
                .with_partition_specs(table_meta.partition_specs.clone())
                .with_row_lineage_start_row_id(row_lineage_start_row_id)
                .with_added_data_sequence_number(added_data_sequence_number)
                .mark_dynamic_partition_overwrite(dynamic_partition_overwrite)
                .with_branch(branch.clone(), branch.reference(&table_meta)?)
                .with_table_properties(&table_meta.properties)
                .map_err(DataFusionError::Plan)?
                .prepare(commit_info.snapshot_update_kind, &mut statement)
                .await
                .map_err(DataFusionError::Execution)?;

                // Apply updates (only handle the ones we emit: AddSnapshot, SetSnapshotRef)
                let action_requirements = prepared_snapshot.action_commit().requirements().to_vec();
                if let Err(error) =
                    check_requirements(Some(&table_meta), &action_requirements)
                {
                    prepared_snapshot.cleanup(&mut statement).await;
                    return Err(error);
                }
                let action_updates = prepared_snapshot.action_commit().updates().to_vec();
                let result_batch = output_batch(commit_info.row_count, true, action_updates.iter().find_map(|update| {
                    match update {
                        TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                        _ => None,
                    }
                }))?;
                if let Some(catalog_table) = catalog_commit_table {
                    let requirements = catalog_requirements(
                        &table_meta,
                        &commit_info.requirements,
                        &action_requirements,
                    );
                    let mut updates = metadata_updates;
                    updates.extend(action_updates.clone());
                    let lakehouse_table = match commit_info.lakehouse_table.as_ref() {
                        Some(table) => table,
                        None => {
                            prepared_snapshot.cleanup(&mut statement).await;
                            return Err(DataFusionError::Internal(
                                "missing lakehouse context for Iceberg catalog commit".to_string(),
                            ));
                        }
                    };
                    let catalog_outcome = match Self::try_commit_to_catalog(
                        &context,
                        catalog_table,
                        lakehouse_table,
                        requirements,
                        updates,
                        &mut statement,
                    )
                    .await
                    {
                        Ok(outcome) => outcome,
                        Err(error) if is_commit_state_unknown(&error) => {
                            if Self::committed(&context, catalog_table, &object_store, snapshot_id)
                                .await
                            {
                                statement.keep_all();
                                return Ok(result_batch);
                            }
                            return Err(error);
                        }
                        Err(error) => return Err(error),
                    };
                    match catalog_outcome {
                        CatalogCommitOutcome::Committed(committed) => {
                            if let Some(metadata_location) = committed.metadata_location() {
                                log::debug!(
                                    "Iceberg catalog commit returned metadata-location={metadata_location}"
                                );
                            }
                            if committed.payload().is_some() {
                                log::trace!("Iceberg catalog commit returned a payload");
                            }
                            prepared_snapshot.commit_succeeded(&mut statement).await;
                            return Ok(result_batch);
                        }
                        CatalogCommitOutcome::NotSupported
                            if matches!(
                                catalog_commit_mode,
                                IcebergCatalogCommitMode::CompatibilityCatalogCommit
                            ) =>
                        {
                            statement.publication_did_not_happen();
                        }
                        CatalogCommitOutcome::NotSupported => {
                            statement.publication_did_not_happen();
                            prepared_snapshot.cleanup(&mut statement).await;
                            return Err(DataFusionError::Plan(
                                "Iceberg catalog commit is not supported by the resolved catalog authority"
                                    .to_string(),
                            ));
                        }
                        CatalogCommitOutcome::Conflict => {
                            // As for the first snapshot: the attempt's files are deleted only
                            // once the table is known not to have its snapshot.
                            let outcome_unknown = match Self::commit_outcome(
                                &context,
                                catalog_table,
                                &object_store,
                                snapshot_id,
                            )
                            .await
                            {
                                Some(true) => {
                                    statement.keep_all();
                                    return Ok(result_batch);
                                }
                                Some(false) => {
                                    statement.publication_did_not_happen();
                                    prepared_snapshot.cleanup(&mut statement).await;
                                    false
                                }
                                None => true,
                            };
                            drop(turn);
                            if !attempts.retry().await {
                                return Err(if outcome_unknown {
                                    commit_state_unknown_error(
                                        "the catalog refused the commit",
                                        None,
                                    )
                                } else {
                                    commit_conflict_error(attempts, output)
                                });
                            }
                            last_outcome_unknown = outcome_unknown;
                            continue;
                        }
                    }
                }

                let style = if catalog_metadata_update_table.is_some() {
                    MetadataFileStyle::Unique
                } else {
                    MetadataFileStyle::Versioned
                };
                let prepared_metadata = apply_snapshot_updates(
                    &table_url,
                    Arc::make_mut(&mut table_meta),
                    &action_updates,
                    catalog_metadata_location.as_deref().map_or(
                        PreviousMetadataFile::ObjectPath(&latest_meta),
                        PreviousMetadataFile::CatalogLocation,
                    ),
                )
                .and_then(|removed_metadata_log| {
                    MetadataFileCommit::prepare(&table_url, &table_meta, next_version, style)
                        .map(|prepared| (prepared, removed_metadata_log))
                });
                let (prepared_metadata, removed_metadata_log) = match prepared_metadata {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        prepared_snapshot.cleanup(&mut statement).await;
                        return Err(error);
                    }
                };
                if catalog_metadata_update_table.is_none() {
                    statement.begin_publication()?;
                }
                match prepared_metadata.write(&store_ctx).await? {
                    MetadataWriteOutcome::Written => {}
                    MetadataWriteOutcome::Conflict => {
                        statement.publication_did_not_happen();
                        prepared_snapshot.cleanup(&mut statement).await;
                        drop(turn);
                        if !attempts.retry().await {
                            return Err(commit_conflict_error(attempts, output));
                        }
                        continue;
                    }
                }
                let metadata_location = prepared_metadata.location();
                if let Ok(cache) = IcebergMetadataCache::of(context.session_config()) {
                    prepared_metadata.remember(&cache);
                }
                if let Some(catalog_table) = catalog_metadata_update_table {
                    statement.created(metadata_location.to_owned());
                    match Self::update_catalog_metadata_location(
                        &context,
                        catalog_table,
                        &commit_info.table_properties,
                        catalog_metadata_location.as_deref(),
                        metadata_location,
                        &mut statement,
                    )
                    .await
                    {
                        Ok(()) => {}
                        // A catalog that sent the update again after a lost answer can refuse
                        // the retry because the first request took effect: before its files
                        // are deleted, the table must be known not to have this commit's
                        // snapshot. If that cannot be told, the files stay.
                        Err(error)
                            if is_catalog_conflict(&error) || is_commit_state_unknown(&error) =>
                        {
                            match Self::commit_outcome(
                                &context,
                                catalog_table,
                                &object_store,
                                snapshot_id,
                            )
                            .await
                            {
                                Some(true) => log::warn!(
                                    "Iceberg metadata location update reported {error}, but the \
                                     table has this commit's snapshot"
                                ),
                                Some(false) if is_catalog_conflict(&error) => {
                                    log::warn!(
                                        "Iceberg metadata location update conflict: {error}"
                                    );
                                    prepared_metadata.discard(&store_ctx).await;
                                    statement.publication_did_not_happen();
                                    prepared_snapshot.cleanup(&mut statement).await;
                                    drop(turn);
                                    if !attempts.retry().await {
                                        return Err(commit_conflict_error(attempts, output));
                                    }
                                    continue;
                                }
                                Some(false) => return Err(error),
                                None => {
                                    return Err(DataFusionError::External(Box::new(
                                        CatalogError::CommitStateUnknown(
                                            format!(
                                                "the metadata location update failed ({error}), \
                                                 and the table cannot be read to tell whether \
                                                 it took effect"
                                            )
                                            .into(),
                                        ),
                                    )));
                                }
                            }
                        }
                        Err(error) => return Err(error),
                    }
                    statement.published(metadata_location);
                }
                prepared_snapshot.commit_succeeded(&mut statement).await;
                prepared_metadata.write_hint(&store_ctx).await;

                if let Some(catalog_table) = catalog_registered_metadata_table {
                    Self::record_registered_metadata_location(
                        &context,
                        catalog_table,
                        &commit_info.table_properties,
                        catalog_recorded_metadata_location.as_deref(),
                        metadata_location,
                        statement.publish_deadline(),
                    )
                    .await;
                }
                delete_removed_metadata_files(&store_ctx.base, &table_meta, &removed_metadata_log)
                    .await;

                return Ok(result_batch);
            }
            }
            .await;
            match &result {
                Ok(_) => {
                    statement.keep_written();
                    if !written.is_empty()
                        && let Some(jobs) = context.session_config().get_extension::<JobService>()
                    {
                        jobs.runner().written(written);
                    }
                }
                Err(_) => statement.abandon().await,
            }
            result
        };

        let stream = once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// The Parquet data files of `files`, as the scans of the table at `table_url` name them.
fn written_files(store: &StoreContext, table_url: &Url, files: &[DataFile]) -> Vec<WrittenFile> {
    files
        .iter()
        .filter(|file| {
            file.content_type() == DataContentType::Data
                && file.file_format() == DataFileFormat::Parquet
        })
        .filter_map(|file| {
            let raw = file.file_path();
            let url = crate::utils::parse_absolute_url(raw).unwrap_or_else(|| table_url.clone());
            let location = store.resolve_to_absolute_path(raw).ok()?;
            Some(WrittenFile {
                store: format!("{}://{}", url.scheme(), url.authority()),
                location: location.to_string(),
                size: file.file_size_in_bytes(),
                row_groups: file
                    .split_offsets
                    .iter()
                    .map(|&offset| u64::try_from(offset).ok())
                    .collect::<Option<Vec<_>>>()
                    .unwrap_or_default(),
            })
        })
        .collect()
}

/// What a commit added, and the time it took once the writers finished.
struct CommitMetrics {
    data_files_added: Count,
    delete_files_added: Count,
    rows_added: Count,
    bytes_added: Count,
    commit_time: Time,
}

impl CommitMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        let counter = |name| MetricBuilder::new(metrics).counter(name, 0);
        Self {
            data_files_added: counter("data_files_added"),
            delete_files_added: counter("delete_files_added"),
            rows_added: counter("rows_added"),
            bytes_added: counter("bytes_added"),
            commit_time: MetricBuilder::new(metrics).subset_time("commit_time", 0),
        }
    }

    fn record(&self, data_files: &[DataFile], delete_files: &[DataFile]) {
        self.data_files_added.add(data_files.len());
        self.delete_files_added.add(delete_files.len());
        for file in data_files {
            self.rows_added.add(file.record_count() as usize);
        }
        for file in data_files.iter().chain(delete_files) {
            self.bytes_added.add(file.file_size_in_bytes() as usize);
        }
    }
}

impl DisplayAs for IcebergCommitExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "IcebergCommitExec(table_path={})", self.table_url)
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: iceberg")?;
                write!(f, "table_path={}", self.table_url)
            }
        }
    }
}

fn sorted_paths(files: Vec<&DataFile>) -> Vec<String> {
    let mut paths = files
        .into_iter()
        .map(|file| file.file_path.clone())
        .collect::<Vec<_>>();
    paths.sort();
    paths.dedup();
    paths
}

fn has_snapshot(metadata: &TableMetadata, snapshot_id: i64) -> bool {
    metadata
        .snapshots
        .iter()
        .any(|snapshot| snapshot.snapshot_id() == snapshot_id)
}

/// Whether a catalog commit failed without telling whether it was applied.
fn is_commit_state_unknown(error: &DataFusionError) -> bool {
    matches!(
        error,
        DataFusionError::External(error)
            if matches!(error.downcast_ref::<CatalogError>(), Some(CatalogError::CommitStateUnknown(_)))
    )
}

fn classify_submission<T>(result: Result<T>, statement: &mut CommitStatement) -> Result<T> {
    result.map_err(|error| {
        if crate::catalog_support::commit::definitely_rejected(&error) {
            statement.publication_did_not_happen();
        } else if statement.publishing
            && !is_catalog_conflict(&error)
            && !is_commit_state_unknown(&error)
        {
            return DataFusionError::External(Box::new(CatalogError::CommitStateUnknown(
                error.to_string().into(),
            )));
        }
        error
    })
}

/// The error of a commit whose request failed with `failure` and whose table cannot be read to
/// tell whether the request took effect, with `cause`, the error that hides the outcome.
fn commit_state_unknown_error(failure: &str, cause: Option<&DataFusionError>) -> DataFusionError {
    let mut message =
        format!("{failure}, and the table cannot be read to tell whether the commit took effect");
    if let Some(cause) = cause {
        message.push_str(&format!(": {cause}"));
    }
    DataFusionError::External(Box::new(CatalogError::CommitStateUnknown(message.into())))
}

/// The error of a commit to a table that was dropped, or dropped and created again, since the
/// write was planned.
pub(crate) fn replaced_table_error(table_url: &Url) -> DataFusionError {
    DataFusionError::External(Box::new(CatalogError::NotFound(
        lakeserve_catalog::error::CatalogObject::Table,
        format!(
            "[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: the table at {table_url} was \
             dropped or replaced before the write committed"
        ),
    )))
}

fn commit_conflict_error(attempts: &CommitAttempts, output: CommandOutput) -> DataFusionError {
    let conflict = crate::buffered_append::CommitConflict(attempts.failed());
    if output == CommandOutput::Appended {
        DataFusionError::External(Box::new(conflict))
    } else {
        DataFusionError::Execution(conflict.to_string())
    }
}

#[cfg(test)]
mod catalog_outcome_tests;

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests;
