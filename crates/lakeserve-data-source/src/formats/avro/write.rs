use std::sync::Arc;

use arrow_avro::compression::CompressionCodec;
use async_trait::async_trait;
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::Session;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{Result, not_impl_err, plan_err};
use datafusion_datasource::sink::DataSinkExec;

use crate::formats::avro::schema::{AvroSchema, schema_of};
use crate::formats::avro::writer::{AvroSink, codec_name};
use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::listing::utils::written_fields;
use crate::options::r#gen::AvroWriteOptions;

#[derive(Debug, Clone)]
pub struct AvroWriteFormat {
    options: AvroWriteOptions,
    schema: Option<AvroSchema>,
    codec: Option<CompressionCodec>,
}

impl AvroWriteFormat {
    pub(super) fn try_new(options: AvroWriteOptions) -> Result<Self> {
        let schema = options.avro_schema.as_deref().map(AvroSchema::parse);
        Ok(Self {
            schema: schema.transpose()?,
            codec: codec(&options.compression)?,
            options,
        })
    }
}

/// The codec that a write names.
pub fn codec(name: &str) -> Result<Option<CompressionCodec>> {
    let codecs = [
        None,
        Some(CompressionCodec::Snappy),
        Some(CompressionCodec::Deflate),
        Some(CompressionCodec::Bzip2),
        Some(CompressionCodec::Xz),
        Some(CompressionCodec::ZStandard),
    ];
    let mut codecs = codecs.into_iter();
    match codecs.find(|codec| codec_name(*codec).eq_ignore_ascii_case(name)) {
        Some(codec) => Ok(codec),
        None => {
            plan_err!("[CODEC_SHORT_NAME_NOT_FOUND] Cannot find a short name for the codec {name}.")
        }
    }
}

#[async_trait]
impl WriteFormat for AvroWriteFormat {
    async fn sink(
        &self,
        _ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if input.sink.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for avro files");
        }
        input.sink.file_extension = match self.codec {
            None => "avro".to_string(),
            codec => format!("{}.avro", codec_name(codec)),
        };
        let schema = match &self.schema {
            Some(schema) => schema.clone(),
            None => {
                let AvroWriteOptions {
                    record_name,
                    record_namespace,
                    ..
                } = &self.options;
                let columns = Schema::new(written_fields(&input.sink));
                schema_of(&columns, record_name, record_namespace)?
            }
        };
        let sink = AvroSink::try_new(input.sink, schema, self.codec)?;
        Ok(Arc::new(DataSinkExec::new(
            input.input,
            Arc::new(sink),
            input.sort_order,
        )))
    }
}
