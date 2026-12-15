//! Run the writer half of a buffered append through the ordinary job runner. The
//! coordinator owns only the actions and the cleanup guard between jobs. The
//! publishing job takes both and uses the ordinary Iceberg commit and retry loop.

use std::fmt;
use std::sync::{Mutex, PoisonError};

use datafusion::common::tree_node::TreeNode;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;

use super::*;
use crate::physical_plan::IcebergWriterExec;
use crate::physical_plan::action_schema::iceberg_action_schema;
use crate::physical_plan::writer_completion::WriterCompletions;

#[derive(Default)]
pub(super) struct WriterOutput {
    pub(super) data: Vec<DataFile>,
    pub(super) deletes: Vec<DataFile>,
    pub(super) meta: Option<CommitMeta>,
    // Charge the full Arrow action batches (including repeated per-writer sketches)
    // to the buffer even though we only retain the merged output.
    bytes: usize,
}

impl WriterOutput {
    pub(super) async fn collect(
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
            self.bytes = self.bytes.saturating_add(batch.get_array_memory_size());
            self.data.extend(adds);
            self.deletes.extend(deletes);
            for entry in meta {
                completions.observe(&entry)?;
                IcebergCommitExec::merge_writer_commit_meta(&mut self.meta, entry)?;
            }
        }
        completions.finish()
    }
}

/// One unpublished snapshot. No input plan, client session, or Arrow input rows
/// survive a call to `write`. Dropping this before submission aborts its uploads.
pub struct StagedAppend {
    table_url: Url,
    uuid: uuid::Uuid,
    table: LakehouseExecutionContext,
    layout: (i32, i64),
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

    pub fn bytes(&self) -> usize {
        self.writers.bytes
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
        let (Some(uuid), Some(table)) = (commit.expected_table_uuid, &commit.lakehouse_table)
        else {
            return internal_err!("buffered append has no catalog table identity");
        };
        if commit.output != CommandOutput::Appended
            || commit.snapshot_update_kind != SnapshotUpdateKind::FastAppend
            || commit.staged_table.is_some()
            || commit.expected_snapshot_id.is_some()
            || commit.prepared.is_some()
            || commit.validation.is_some()
            || commit.dynamic_partition_overwrite
            || !commit.removed_data_file_paths.is_empty()
        {
            return internal_err!("only buffered appends may stage files");
        }
        let mut layout = None;
        commit.input.apply(|node| {
            if let Some(writer) = node.downcast_ref::<IcebergWriterExec>() {
                let write = writer.write_context();
                if layout
                    .replace((write.writer_partition_spec_id(), write.sort_order.order_id))
                    .is_some()
                {
                    return internal_err!("more than one writer in a buffered append");
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let Some(layout) = layout else {
            return internal_err!("buffered append has no Iceberg writer");
        };
        let task = ctx.task_ctx();
        let cache = IcebergMetadataCache::of(task.session_config()).ok();
        let mut files = match previous {
            Some(files)
                if files.uuid == uuid
                    && files.table_url == commit.table_url
                    && files.layout == layout
                    && &files.table == table =>
            {
                files
            }
            Some(_) => return plan_err!("Iceberg table changed while buffering files"),
            None => Self {
                uuid,
                table_url: commit.table_url.clone(),
                table: table.clone(),
                layout,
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
        let rows = files.writers.meta.as_ref().map_or(0, |m| m.row_count);
        let count = files.file_count();
        let stream = ctx
            .extension::<JobService>()?
            .runner()
            .execute(ctx, Arc::clone(&commit.input))
            .await?;
        files
            .writers
            .collect(stream, &mut completions, &mut files.statement, &store)
            .await?;
        let Some(meta) = &files.writers.meta else {
            return internal_err!("buffered append returned no writer metadata");
        };
        let written = files.writers.data[count..]
            .iter()
            .try_fold(0_u64, |n, file| n.checked_add(file.record_count()));
        if written != Some(expected_rows)
            || meta.row_count.checked_sub(rows) != Some(expected_rows)
            || files.file_count() == count
            || !files.writers.deletes.is_empty()
            || !meta.removed_data_file_paths.is_empty()
            || !meta.replaced_delete_file_paths.is_empty()
            || meta.schema.is_some()
            || meta.partition_spec.is_some()
        {
            return internal_err!("incomplete or non-append output from buffered writer");
        }
        Ok(files)
    }

    /// No writer plan is reachable from the submission. A second execution
    /// cannot take the same files or generate a second snapshot.
    pub fn into_commit(mut self) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(meta) = self.writers.meta.as_mut() {
            meta.requirements.extend([
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: self.layout.0,
                },
                TableRequirement::DefaultSortOrderIdMatch {
                    default_sort_order_id: self.layout.1,
                },
            ]);
        }
        let mut commit = IcebergCommitExec::new(
            Arc::new(EmptyExec::new(iceberg_action_schema()?)),
            self.table_url.clone(),
            Some(self.table.clone()),
            SnapshotUpdateKind::FastAppend,
        )
        .with_output(CommandOutput::Appended)
        .with_expected_table_uuid(Some(self.uuid))
        .with_snapshot_id(self.statement.snapshot_id());
        commit.prepared = Some(Arc::new(Mutex::new(Some(self))));
        Ok(Arc::new(commit))
    }
}

impl IcebergCommitExec {
    pub fn has_prepared_files(&self) -> bool {
        self.prepared.is_some()
    }

    pub(super) fn take_prepared(&self) -> Result<Option<StagedAppend>> {
        self.prepared
            .as_ref()
            .map(|slot| {
                slot.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .ok_or_else(|| {
                        DataFusionError::Execution("buffered files already submitted".into())
                    })
            })
            .transpose()
    }
}
