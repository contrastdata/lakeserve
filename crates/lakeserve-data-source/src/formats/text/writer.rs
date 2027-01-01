use std::fmt;
use std::fmt::Debug;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Fields, SchemaRef};
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datafusion_common::Result;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_datasource::display::FileGroupDisplay;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::sink::DataSink;
use datafusion_datasource::write::BatchSerializer;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::orchestration::spawn_writer_tasks_and_join;
use lakeserve_function::scalar::text_files::TextFileWriter;
use object_store::ObjectStore;

struct TextSerializer {
    writer: Arc<TextFileWriter>,
    fields: Fields,
}

impl BatchSerializer for TextSerializer {
    fn serialize(&self, batch: RecordBatch, initial: bool) -> Result<Bytes> {
        let text = self.writer.write(&batch, &self.fields, initial)?;
        Ok(Bytes::from(text))
    }
}

/// Writes rows to files as texts.
pub struct TextSink {
    config: FileSinkConfig,
    writer: Arc<TextFileWriter>,
    compression: CompressionTypeVariant,
}

impl Debug for TextSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TextSink").finish()
    }
}

impl DisplayAs for TextSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "TextSink(file_groups=",)?;
                FileGroupDisplay(&self.config.file_group).fmt_as(t, f)?;
                write!(f, ")")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: {}", self.writer.format())?;
                write!(f, "file={}", self.config.original_url)
            }
        }
    }
}

impl TextSink {
    pub fn new(
        config: FileSinkConfig,
        writer: Arc<TextFileWriter>,
        compression: CompressionTypeVariant,
    ) -> Self {
        Self {
            config,
            writer,
            compression,
        }
    }

    pub fn writer(&self) -> &TextFileWriter {
        &self.writer
    }

    pub fn compression(&self) -> CompressionTypeVariant {
        self.compression
    }

    /// The columns of the files, which the directories of a partitioned write leave.
    pub(crate) fn written_fields(&self) -> Fields {
        let partitions = &self.config.table_partition_cols;
        let fields = self.config.output_schema().fields().iter();
        fields
            .filter(|field| {
                self.config.keep_partition_by_columns
                    || !partitions.iter().any(|(name, _)| name == field.name())
            })
            .cloned()
            .collect()
    }
}

#[async_trait::async_trait]
impl FileSink for TextSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        context: &Arc<TaskContext>,
        demux_task: SpawnedTask<Result<()>>,
        file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<u64> {
        let serializer = Arc::new(TextSerializer {
            writer: Arc::clone(&self.writer),
            fields: self.written_fields(),
        });
        spawn_writer_tasks_and_join(
            context,
            serializer,
            self.compression.into(),
            None,
            object_store,
            demux_task,
            file_stream_rx,
        )
        .await
    }
}

#[async_trait::async_trait]
impl DataSink for TextSink {
    fn schema(&self) -> &SchemaRef {
        self.config.output_schema()
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        FileSink::write_all(self, data, context).await
    }
}
