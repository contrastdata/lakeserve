use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Result, exec_datafusion_err, exec_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::spill_file::SpillFile;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SpillManager};
use futures::StreamExt;
use lakeserve_iceberg::operations::write::uncommitted::UncommittedFiles;
use lakeserve_iceberg::physical_plan::action_schema::decode_actions_and_meta_from_batch;
use lakeserve_iceberg::physical_plan::writer_completion::WriterCompletions;

/// A batch of a task's output: in a spill file, or in memory on a server that does not spill
/// (`lakeserve::spill` turns spilling off where spill files would take memory anyway). The
/// output lists the files the writers wrote and their statistics, a few rows a writer.
enum Held {
    Spilled(Arc<dyn SpillFile>),
    InMemory(RecordBatch),
}

/// The output of a task's Iceberg writers, held until the task completes and passed on whole.
pub(crate) struct WriteOutput {
    manager: SpillManager,
    runtime: Arc<RuntimeEnv>,
    files: VecDeque<Held>,
    completions: WriterCompletions,
    expected_rows: Option<u64>,
    rows: u64,
    /// The data and delete files the output holds names: deleted unless it is passed on, as
    /// nothing else will commit them.
    written: UncommittedFiles,
}

impl WriteOutput {
    pub(crate) fn new(manager: SpillManager, runtime: Arc<RuntimeEnv>) -> Self {
        Self {
            manager,
            runtime,
            files: VecDeque::new(),
            completions: WriterCompletions::default(),
            expected_rows: None,
            rows: 0,
            written: UncommittedFiles::default(),
        }
    }

    /// A buffered append has already fitted its rows to the table. Every input
    /// row must be accounted for, including after a replay on another worker.
    pub(crate) fn expect_buffered(
        &mut self,
        stage: &Arc<dyn ExecutionPlan>,
        rows: u64,
    ) -> Result<()> {
        self.completions = WriterCompletions::for_plan(stage)?;
        self.expected_rows = Some(rows);
        Ok(())
    }

    pub(crate) fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let (data_files, delete_files, metadata) = decode_actions_and_meta_from_batch(batch)?;
        self.written.add_located(&self.runtime, &data_files);
        self.written.add_located(&self.runtime, &delete_files);
        for meta in metadata {
            self.completions.observe(&meta)?;
            if self.expected_rows.is_some() {
                self.rows = self
                    .rows
                    .checked_add(meta.row_count)
                    .ok_or_else(|| exec_datafusion_err!("buffered writer row count overflow"))?;
            }
        }
        if !self.runtime.disk_manager.tmp_files_enabled() {
            if batch.num_rows() > 0 {
                self.files.push_back(Held::InMemory(batch.clone()));
            }
        } else if let Some(file) = self
            .manager
            .spill_record_batch_and_finish(std::slice::from_ref(batch), "Iceberg task output")?
        {
            self.files.push_back(Held::Spilled(file));
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<SendableRecordBatchStream> {
        self.completions.finish()?;
        if let Some(expected) = self.expected_rows
            && self.rows != expected
        {
            return exec_err!(
                "buffered writer returned {} rows for {expected} input rows",
                self.rows
            );
        }
        self.written.hand_on();
        let schema = Arc::clone(self.manager.schema());
        let stream = futures::stream::try_unfold(
            (self.manager, self.files, None::<SendableRecordBatchStream>),
            |(manager, mut files, mut current)| async move {
                loop {
                    if let Some(stream) = &mut current
                        && let Some(batch) = stream.next().await
                    {
                        return Ok(Some((batch?, (manager, files, current))));
                    }
                    current = match files.pop_front() {
                        None => return Ok(None),
                        Some(Held::InMemory(batch)) => {
                            return Ok(Some((batch, (manager, files, None))));
                        }
                        Some(Held::Spilled(file)) => {
                            Some(manager.read_spill_as_stream_unbuffered(file, None)?)
                        }
                    };
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    /// Forgets the output of an attempt that is run again, and deletes its files.
    pub(crate) fn reset(&mut self) {
        self.files.clear();
        self.completions.reset();
        self.rows = 0;
        self.written = UncommittedFiles::default();
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::context::SessionContext;
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
    use futures::StreamExt;
    use lakeserve_iceberg::physical_plan::action_schema::{
        CommitMeta, encode_add_data_files, encode_commit_meta, iceberg_action_schema,
    };
    use lakeserve_iceberg::spec::{DataContentType, DataFile, DataFileFormat};

    use super::*;

    #[tokio::test]
    async fn only_complete_attempts_are_replayed() -> Result<()> {
        let session = SessionContext::new();
        let metrics = ExecutionPlanMetricsSet::new();
        let manager = SpillManager::new(
            session.runtime_env(),
            SpillMetrics::new(&metrics, 0),
            iceberg_action_schema()?,
        );
        let batch = |partition| {
            encode_commit_meta(CommitMeta {
                writer_id: "writer".into(),
                row_count: 3,
                writer_partition: partition,
                writer_partitions: 2,
                ..Default::default()
            })
        };
        let mut output = WriteOutput::new(manager.clone(), session.runtime_env());
        assert!(output.finish().is_err());
        output = WriteOutput::new(manager.clone(), session.runtime_env());
        output.push(&batch(0)?)?;
        assert!(output.finish().is_err());
        // All partition markers alone cannot prove a complete buffered append.
        for expected in [5, 7] {
            output = WriteOutput::new(manager.clone(), session.runtime_env());
            output.expected_rows = Some(expected);
            output.push(&batch(0)?)?;
            output.push(&batch(1)?)?;
            assert!(output.finish().is_err());
        }
        output = WriteOutput::new(manager, session.runtime_env());
        output.expected_rows = Some(6);
        output.push(&batch(0)?)?;
        output.reset();
        output.push(&batch(1)?)?;
        output.push(&batch(0)?)?;
        let mut published = output.finish()?;
        let mut partitions = Vec::new();
        while let Some(batch) = published.next().await {
            for meta in decode_actions_and_meta_from_batch(&batch?)?.2 {
                partitions.push(meta.writer_partition);
            }
        }
        assert_eq!(partitions, vec![1, 0]);
        assert!(metrics.clone_inner().spilled_bytes().unwrap_or(0) > 0);
        Ok(())
    }

    #[tokio::test]
    async fn output_is_held_in_memory_on_a_server_that_does_not_spill() -> Result<()> {
        use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()?;
        let metrics = ExecutionPlanMetricsSet::new();
        let manager = SpillManager::new(
            Arc::clone(&runtime),
            SpillMetrics::new(&metrics, 0),
            iceberg_action_schema()?,
        );
        let batch = |partition| {
            encode_commit_meta(CommitMeta {
                writer_id: "writer".into(),
                writer_partition: partition,
                writer_partitions: 2,
                ..Default::default()
            })
        };
        let mut output = WriteOutput::new(manager, runtime);
        output.push(&batch(1)?)?;
        output.push(&batch(0)?)?;
        let mut published = output.finish()?;
        let mut partitions = Vec::new();
        while let Some(batch) = published.next().await {
            for meta in decode_actions_and_meta_from_batch(&batch?)?.2 {
                partitions.push(meta.writer_partition);
            }
        }
        assert_eq!(partitions, vec![1, 0]);
        assert_eq!(metrics.clone_inner().spilled_bytes().unwrap_or(0), 0);
        Ok(())
    }

    #[tokio::test]
    async fn output_that_is_not_passed_on_deletes_its_files() -> Result<()> {
        let session = SessionContext::new();
        let metrics = ExecutionPlanMetricsSet::new();
        let manager = SpillManager::new(
            session.runtime_env(),
            SpillMetrics::new(&metrics, 0),
            iceberg_action_schema()?,
        );
        let directory = tempfile::tempdir()?;
        let output = |file: &std::path::Path| -> Result<RecordBatch> {
            let batches = [
                encode_add_data_files(vec![data_file(&format!("file://{}", file.display()))])?,
                encode_commit_meta(CommitMeta {
                    writer_id: "writer".into(),
                    writer_partition: 0,
                    writer_partitions: 1,
                    ..Default::default()
                })?,
            ];
            Ok(datafusion::arrow::compute::concat_batches(
                &iceberg_action_schema()?,
                &batches,
            )?)
        };
        for passed_on in [false, true] {
            let first = directory.path().join(format!("first-{passed_on}.parquet"));
            let second = directory.path().join(format!("second-{passed_on}.parquet"));
            for file in [&first, &second] {
                std::fs::write(file, b"parquet")?;
            }
            let mut held = WriteOutput::new(manager.clone(), session.runtime_env());
            held.push(&output(&first)?)?;
            // The task runs again on another worker: its first attempt's output is forgotten.
            held.reset();
            held.push(&output(&second)?)?;
            if passed_on {
                drop(held.finish()?);
            } else {
                drop(held);
            }
            for _ in 0..100 {
                if !first.exists() && (passed_on || !second.exists()) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert!(!first.exists());
            assert_eq!(second.exists(), passed_on);
        }
        Ok(())
    }

    fn data_file(path: &str) -> DataFile {
        DataFile {
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 1,
            file_size_in_bytes: 7,
            column_sizes: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            nan_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        }
    }
}
