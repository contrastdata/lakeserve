//! Buffered appends use the ordinary Iceberg commit and retry loop. A single
//! job can carry checkpoints directly. When several jobs share a snapshot,
//! the coordinator retains the actions and cleanup guard between jobs.

use std::fmt;
use std::sync::{Mutex, PoisonError};

use datafusion::common::tree_node::TreeNode;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::catalog::LakehouseTableBinding;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;

use super::*;
use crate::buffered_append::has_session_credentials;
use crate::operations::write::table_writer::file_close_threshold;
use crate::physical_plan::IcebergWriterExec;
use crate::physical_plan::action_schema::iceberg_action_schema;
use crate::physical_plan::writer_completion::WriterCompletions;
use crate::producer::ProducerBatch;
use crate::properties::is_reserved_iceberg_table_property;

#[cfg(test)]
mod tests;

/// The coordinator takes either the completed files or just the checkpoints.
/// A retry before the writer finishes must still be able to take the latter.
#[derive(Debug)]
pub(super) enum BufferedCommit {
    Writer {
        rows: u64,
        layout: (i32, i64),
        producers: Mutex<Option<Vec<ProducerBatch>>>,
    },
    Files(Box<Mutex<Option<StagedAppend>>>),
}

impl BufferedCommit {
    /// Only the writer attempt with permission to publish may consume the checkpoints.
    pub(super) fn finish_writer(&self, writers: &mut WriterOutput) -> Result<()> {
        if let Self::Writer {
            rows,
            layout,
            producers,
        } = self
        {
            writers.validate_append(*rows)?;
            writers.require_layout(*layout);
            writers.producers = producers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(|| {
                    DataFusionError::Execution("producer checkpoints already submitted".into())
                })?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct WriterOutput {
    pub(super) producers: Vec<ProducerBatch>,
    pub(super) data: Vec<DataFile>,
    pub(super) deletes: Vec<DataFile>,
    pub(super) meta: Option<CommitMeta>,
    // Charge the full Arrow action batches (including repeated per-writer sketches)
    // to the buffer even though we only retain the merged output.
    bytes: usize,
}

impl WriterOutput {
    pub(super) async fn collect<const STAGING: bool>(
        &mut self,
        mut stream: SendableRecordBatchStream,
        completions: &mut WriterCompletions,
        statement: &mut CommitStatement,
        store: &StoreContext,
    ) -> Result<()> {
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let (adds, deletes, meta) = decode_actions_and_meta_from_batch(&batch)?;
            statement.wrote(store, &adds);
            statement.wrote(store, &deletes);
            if STAGING {
                self.bytes = self.bytes.saturating_add(batch.get_array_memory_size());
            }
            self.data.extend(adds);
            self.deletes.extend(deletes);
            for entry in meta {
                completions.observe(&entry)?;
                IcebergCommitExec::merge_writer_commit_meta(&mut self.meta, entry)?;
            }
        }
        completions.finish()
    }

    /// Match the entire group's fitted rows, including ordinary statements.
    fn validate_append(&self, expected_rows: u64) -> Result<u64> {
        let Some(meta) = &self.meta else {
            return internal_err!("buffered append returned no writer metadata");
        };
        let mut written = 0_u64;
        let mut bytes = 0_u64;
        for file in &self.data {
            let Some(total) = written.checked_add(file.record_count()) else {
                return internal_err!("buffered writer row count overflow");
            };
            written = total;
            bytes = bytes.saturating_add(file.file_size_in_bytes());
        }
        if written != expected_rows
            || meta.row_count != expected_rows
            || self.data.is_empty()
            || !self.deletes.is_empty()
            || !meta.removed_data_file_paths.is_empty()
            || !meta.replaced_delete_file_paths.is_empty()
            || meta.schema.is_some()
            || meta.partition_spec.is_some()
        {
            return internal_err!("incomplete or non-append output from buffered writer");
        }
        Ok(bytes)
    }

    fn require_layout(&mut self, layout: (i32, i64)) {
        if let Some(meta) = self.meta.as_mut() {
            meta.requirements.extend([
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: layout.0,
                },
                TableRequirement::DefaultSortOrderIdMatch {
                    default_sort_order_id: layout.1,
                },
            ]);
        }
    }

    /// Partitions of a single job must agree exactly. Separate jobs can be
    /// planned on opposite sides of another writer's commit. Use the latest
    /// job's catalog pointer and access session, keeping all the requirements
    /// on the files, including the earliest publication deadline.
    fn append_job(&mut self, meta: CommitMeta) -> Result<()> {
        if let Some(previous) = &mut self.meta {
            match (&previous.lakehouse_table, &meta.lakehouse_table) {
                (Some(a), Some(b)) if same_target(a, b) => {}
                (None, None) => {}
                _ => return plan_err!("Iceberg catalog changed while buffering files"),
            }
            if previous.table_properties != meta.table_properties
                && write_properties(previous) != write_properties(&meta)
            {
                return plan_err!("Iceberg write properties changed while buffering files");
            }
            previous.table_properties.clone_from(&meta.table_properties);
            previous.lakehouse_table.clone_from(&meta.lakehouse_table);
        }
        IcebergCommitExec::merge_writer_commit_meta(&mut self.meta, meta)
    }
}

fn write_properties(meta: &CommitMeta) -> Vec<&(String, String)> {
    // The catalog's display properties include the current snapshot and
    // metadata location. Their order is unspecified.
    let mut properties: Vec<_> = meta
        .table_properties
        .iter()
        .filter(|(key, _)| !is_reserved_iceberg_table_property(key))
        .collect();
    properties.sort_unstable();
    properties
}

fn same_target(before: &LakehouseExecutionContext, after: &LakehouseExecutionContext) -> bool {
    if has_session_credentials(before) || has_session_credentials(after) {
        return false;
    }
    if before == after {
        return true;
    }
    // A REST access fingerprint includes the metadata location. Each plan
    // independently acquired access without session storage credentials.
    let (Some(a), Some(b)) = (&before.rest_session, &after.rest_session) else {
        return false;
    };
    a.remote_signing_enabled == b.remote_signing_enabled
        && a.scan_planning_mode == b.scan_planning_mode
        && before.scan == after.scan
        && before.iceberg_schema_version == after.iceberg_schema_version
        && LakehouseTableBinding::from_execution(before).matches_access_context(after)
}

/// Once a partition already spans files, more input can create another
/// short tail. Only recommend growth for one small file per partition.
pub(super) fn growth_target(files: &[DataFile], target: u64) -> Option<u64> {
    // Bound scratch space even when one statement fans out beyond a
    // publication's file limit. The set borrows the existing partition values.
    if files.is_empty() || files.len() >= 1024 {
        return None;
    }
    let mut partitions = HashSet::new();
    let full = file_close_threshold(target);
    for file in files {
        if file.file_size_in_bytes() >= full
            || (files.len() > 1 && !partitions.insert(file.partition()))
        {
            return None;
        }
    }
    Some(target)
}

struct BufferedWriter<'a> {
    uuid: uuid::Uuid,
    table: &'a LakehouseExecutionContext,
    layout: (i32, i64),
    target_file_bytes: u64,
}

fn buffered_writer(commit: &IcebergCommitExec) -> Result<BufferedWriter<'_>> {
    let (Some(uuid), Some(table)) = (commit.expected_table_uuid, &commit.lakehouse_table) else {
        return internal_err!("buffered append has no catalog table identity");
    };
    if commit.output != CommandOutput::Appended
        || has_session_credentials(table)
        || commit.snapshot_update_kind != SnapshotUpdateKind::FastAppend
        || commit.staged_table.is_some()
        || commit.expected_snapshot_id.is_some()
        || commit.buffered.is_some()
        || commit.validation.is_some()
        || commit.dynamic_partition_overwrite
        || !commit.removed_data_file_paths.is_empty()
    {
        return internal_err!("expected a buffered Iceberg append");
    }
    let mut physical = None;
    commit.input.apply(|node| {
        if let Some(writer) = node.downcast_ref::<IcebergWriterExec>() {
            let write = writer.write_context();
            let layout = (write.writer_partition_spec_id(), write.sort_order.order_id);
            if physical
                .replace((layout, writer.target_file_size()))
                .is_some()
            {
                return internal_err!("more than one writer in a buffered append");
            }
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let Some((layout, target_file_bytes)) = physical else {
        return internal_err!("buffered append has no Iceberg writer");
    };
    Ok(BufferedWriter {
        uuid,
        table,
        layout,
        target_file_bytes,
    })
}

/// One unpublished snapshot. No input plan, client session, or Arrow input rows
/// survive a call to `write`. Dropping this before submission aborts its uploads.
pub struct StagedAppend {
    table_url: Url,
    uuid: uuid::Uuid,
    table: LakehouseExecutionContext,
    layout: (i32, i64),
    data_bytes: u64,
    unfilled_file_target: Option<u64>,
    pub(super) writers: WriterOutput,
    pub(super) statement: CommitStatement,
}

impl fmt::Debug for StagedAppend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedAppend")
            .field("uuid", &self.uuid)
            .field("files", &self.file_count())
            .finish_non_exhaustive()
    }
}

impl StagedAppend {
    pub fn file_count(&self) -> usize {
        self.writers.data.len()
    }

    /// Total encoded size of the staged data files, including footers.
    pub fn data_bytes(&self) -> u64 {
        self.data_bytes
    }

    /// File size target if the latest job made one small file per partition.
    pub fn unfilled_file_target(&self) -> Option<u64> {
        self.unfilled_file_target
    }

    /// Memory charged for writer output while awaiting publication.
    pub fn bytes(&self) -> usize {
        self.writers.bytes
    }

    /// On an empty table each job would independently sample its own input.
    /// Keep the first writer's stride so frequency counts remain mergeable.
    pub(crate) fn frequency_stride(&self) -> Option<u64> {
        let statistics = self.writers.meta.as_ref()?.statistics.as_ref()?;
        statistics.sketches.as_ref()?.stride
    }

    /// Only a resolved buffered fast append can enter this path. Validate
    /// partition coverage independently for each writer job, before merging
    /// any further input or declaring the group ready to publish.
    pub async fn write(
        previous: Option<Self>,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        expected_rows: u64,
    ) -> Result<Self> {
        let Some(commit) = plan.downcast_ref::<IcebergCommitExec>() else {
            return internal_err!("buffered append requires an Iceberg commit");
        };
        let BufferedWriter {
            uuid,
            table,
            layout,
            target_file_bytes,
        } = buffered_writer(commit)?;
        let task = ctx.task_ctx();
        let cache = IcebergMetadataCache::of(task.session_config()).ok();
        let mut files = match previous {
            Some(mut files)
                if files.uuid == uuid
                    && files.table_url == commit.table_url
                    && files.layout == layout
                    && same_target(&files.table, table) =>
            {
                files.table.clone_from(table);
                files
            }
            Some(_) => return plan_err!("Iceberg table changed while buffering files"),
            None => Self {
                uuid,
                table_url: commit.table_url.clone(),
                table: table.clone(),
                layout,
                data_bytes: 0,
                unfilled_file_target: None,
                writers: WriterOutput::default(),
                statement: CommitStatement::new(commit.snapshot_id)
                    .with_metadata_cache(cache.clone()),
            },
        };
        let store = StoreContext::new(
            get_object_store_from_context(&task, &files.table_url)?,
            &files.table_url,
        )?
        .with_metadata_cache(cache);
        let mut completions = WriterCompletions::for_plan(&commit.input)?;
        let stream = ctx
            .extension::<JobService>()?
            .runner()
            .execute(ctx, Arc::clone(&commit.input))
            .await?;
        let mut job = WriterOutput::default();
        job.collect::<true>(stream, &mut completions, &mut files.statement, &store)
            .await?;
        files.data_bytes = files
            .data_bytes
            .saturating_add(job.validate_append(expected_rows)?);
        let Some(meta) = job.meta else {
            return internal_err!("buffered append returned no writer metadata");
        };
        // A subsequent job can refresh the REST session and catalog pointer.
        // Preserve the earliest deadline even when replacing that context.
        files
            .statement
            .inherit_publish_deadline(table.publish_deadline);
        if let Some(context) = &meta.lakehouse_table {
            files
                .statement
                .inherit_publish_deadline(context.publish_deadline);
        }
        files.unfilled_file_target = growth_target(&job.data, target_file_bytes);
        files.writers.append_job(meta)?;
        files.writers.data.extend(job.data);
        files.writers.bytes = files.writers.bytes.saturating_add(job.bytes);
        Ok(files)
    }

    /// No writer plan is reachable from the submission. A second execution
    /// cannot take the same files or generate a second snapshot.
    pub fn into_commit(mut self, producers: Vec<ProducerBatch>) -> Result<Arc<dyn ExecutionPlan>> {
        self.writers.producers = producers;
        self.writers.require_layout(self.layout);
        let mut commit = IcebergCommitExec::new(
            Arc::new(EmptyExec::new(iceberg_action_schema()?)),
            self.table_url.clone(),
            Some(self.table.clone()),
            SnapshotUpdateKind::FastAppend,
        )
        .with_output(CommandOutput::Appended)
        .with_expected_table_uuid(Some(self.uuid))
        .with_snapshot_id(self.statement.snapshot_id());
        let slot = Box::new(Mutex::new(Some(self)));
        commit.buffered = Some(Arc::new(BufferedCommit::Files(slot)));
        Ok(Arc::new(commit))
    }
}

impl IcebergCommitExec {
    /// Retain checkpoints on the coordinator's existing append plan. The
    /// runner can retry the writer before it claims the right to commit.
    pub fn with_checkpoints(
        plan: Arc<dyn ExecutionPlan>,
        rows: u64,
        producers: Vec<ProducerBatch>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if producers.is_empty() {
            return Ok(plan);
        }
        let Ok(mut commit) = Arc::downcast::<IcebergCommitExec>(plan) else {
            return internal_err!("producer checkpoints require an Iceberg commit");
        };
        let layout = buffered_writer(&commit)?.layout;
        Arc::make_mut(&mut commit).buffered = Some(Arc::new(BufferedCommit::Writer {
            rows,
            layout,
            producers: Mutex::new(Some(producers)),
        }));
        Ok(commit)
    }

    pub fn has_buffered_state(&self) -> bool {
        self.buffered.is_some()
    }

    pub fn has_prepared_files(&self) -> bool {
        matches!(self.buffered.as_deref(), Some(BufferedCommit::Files(_)))
    }

    pub(super) fn take_prepared(&self) -> Result<Option<StagedAppend>> {
        let Some(BufferedCommit::Files(slot)) = self.buffered.as_deref() else {
            return Ok(None);
        };
        slot.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| DataFusionError::Execution("buffered files already submitted".into()))
            .map(Some)
    }
}
