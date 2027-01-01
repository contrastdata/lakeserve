use std::collections::HashMap;
use std::fmt;
use std::fmt::Debug;
use std::sync::Arc;

use arrow_avro::compression::CompressionCodec;
use arrow_avro::schema::SCHEMA_METADATA_KEY;
use arrow_avro::writer::format::AvroOcfFormat;
use arrow_avro::writer::{Writer, WriterBuilder};
use datafusion::arrow::array::{RecordBatch, new_null_array};
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::{Fields, Schema, SchemaRef};
use datafusion::common::runtime::{JoinSet, SpawnedTask};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, plan_err};
use datafusion_datasource::display::FileGroupDisplay;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::sink::DataSink;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::{ObjectWriterBuilder, SharedBuffer};
use object_store::ObjectStore;
use tokio::io::AsyncWriteExt;

use crate::formats::avro::container::avro_error;
use crate::formats::avro::convert::{Converter, Matching};
use crate::formats::avro::schema::AvroSchema;
use crate::listing::utils::written_fields;

/// The encoded bytes that a file keeps before it sends them.
const FLUSH: usize = 1 << 20;

/// The name of a codec, which is also part of the names of the files.
pub fn codec_name(codec: Option<CompressionCodec>) -> &'static str {
    match codec {
        None => "uncompressed",
        Some(CompressionCodec::Snappy) => "snappy",
        Some(CompressionCodec::Deflate) => "deflate",
        Some(CompressionCodec::Bzip2) => "bzip2",
        Some(CompressionCodec::Xz) => "xz",
        Some(CompressionCodec::ZStandard) => "zstandard",
    }
}

/// How rows become the records of a schema.
struct Encoding {
    columns: Fields,
    /// What the encoder takes.
    encoded: SchemaRef,
    /// The column of each field of the records, or None for one that is null.
    found: Vec<Option<usize>>,
    codec: Option<CompressionCodec>,
}

const CONVERTER: Converter = Converter {
    matching: Matching::Name,
};

impl Encoding {
    fn try_new(
        columns: Fields,
        schema: &AvroSchema,
        codec: Option<CompressionCodec>,
    ) -> Result<Self> {
        let encoded = schema.encoder_columns()?;
        let found = Matching::Name.find(&columns, encoded.fields())?;
        for (found, field) in found.iter().zip(encoded.fields()) {
            match found {
                Some(index) => CONVERTER.check(&columns[*index], field, field.name())?,
                None if field.is_nullable() => {}
                None => {
                    return plan_err!(
                        "Found field '{}' in Avro schema but there is no match in the SQL schema",
                        field.name()
                    );
                }
            }
        }
        if let Some(index) = (0..columns.len()).find(|index| !found.contains(&Some(*index))) {
            return plan_err!(
                "Found field '{}' in SQL schema but there is no match in the Avro schema",
                columns[index].name()
            );
        }
        let json = HashMap::from([(SCHEMA_METADATA_KEY.to_string(), schema.json())]);
        Ok(Self {
            columns,
            encoded: Arc::new(encoded.with_metadata(json)),
            found,
            codec,
        })
    }

    fn writer(&self, buffer: SharedBuffer) -> Result<Writer<SharedBuffer, AvroOcfFormat>> {
        let builder = WriterBuilder::new(self.encoded.as_ref().clone());
        builder
            .with_compression(self.codec)
            .build(buffer)
            .map_err(avro_error)
    }

    fn encode(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let arrays = self.found.iter().zip(self.encoded.fields());
        let arrays = arrays.map(|(found, field)| match found {
            Some(index) => CONVERTER.convert(batch.column(*index), &self.columns[*index], field),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        });
        let arrays = arrays.collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new(Arc::clone(&self.encoded), arrays)?)
    }
}

/// Writes rows to Avro files.
pub struct AvroSink {
    config: FileSinkConfig,
    schema: AvroSchema,
    encoding: Arc<Encoding>,
}

impl AvroSink {
    pub fn try_new(
        config: FileSinkConfig,
        schema: AvroSchema,
        codec: Option<CompressionCodec>,
    ) -> Result<Self> {
        let encoding = Encoding::try_new(written_fields(&config), &schema, codec)?;
        Ok(Self {
            config,
            schema,
            encoding: Arc::new(encoding),
        })
    }

    pub fn schema(&self) -> &AvroSchema {
        &self.schema
    }

    pub fn codec(&self) -> Option<CompressionCodec> {
        self.encoding.codec
    }
}

impl Debug for AvroSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AvroSink").finish()
    }
}

impl DisplayAs for AvroSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "AvroSink(file_groups=",)?;
                FileGroupDisplay(&self.config.file_group).fmt_as(t, f)?;
                write!(f, ")")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: avro")?;
                write!(f, "file={}", self.config.original_url)
            }
        }
    }
}

#[async_trait::async_trait]
impl FileSink for AvroSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        context: &Arc<TaskContext>,
        demux_task: SpawnedTask<Result<()>>,
        mut file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<u64> {
        let options = &context.session_config().options().execution;
        let batch_size = context.session_config().batch_size();
        let mut files = JoinSet::new();
        while let Some((file, mut batches)) = file_stream_rx.recv().await {
            let mut object = ObjectWriterBuilder::new(
                FileCompressionType::UNCOMPRESSED,
                &file.path,
                Arc::clone(&object_store),
            )
            .with_buffer_size(Some(options.objectstore_writer_buffer_size))
            .with_bytes_written_counter(file.size)
            .build()?;
            let encoding = Arc::clone(&self.encoding);
            files.spawn(async move {
                let buffer = SharedBuffer::new(0);
                let mut writer = encoding.writer(buffer.clone())?;
                // Each batch becomes a block, so the small ones of partitions are put together.
                let schema = Arc::new(Schema::new(encoding.columns.clone()));
                let mut blocks = BatchCoalescer::new(schema, batch_size);
                let mut rows = 0;
                loop {
                    let batch = batches.recv().await;
                    let last = batch.is_none();
                    match batch {
                        Some(batch) => {
                            rows += batch.num_rows() as u64;
                            blocks.push_batch(batch)?;
                        }
                        None => blocks.finish_buffered_batch()?,
                    }
                    while let Some(block) = blocks.next_completed_batch() {
                        writer
                            .write(&encoding.encode(&block)?)
                            .map_err(avro_error)?;
                    }
                    let mut bytes = buffer.buffer.lock().await;
                    if last || bytes.len() >= FLUSH {
                        object.write_all(&bytes).await?;
                        bytes.clear();
                    }
                    if last {
                        break;
                    }
                }
                object.shutdown().await?;
                Ok::<_, DataFusionError>(rows)
            });
        }
        let mut rows = 0;
        while let Some(file) = files.join_next().await {
            rows += file.map_err(|error| exec_datafusion_err!("a write failed: {error}"))??;
        }
        demux_task
            .join_unwind()
            .await
            .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))??;
        Ok(rows)
    }
}

#[async_trait::async_trait]
impl DataSink for AvroSink {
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
