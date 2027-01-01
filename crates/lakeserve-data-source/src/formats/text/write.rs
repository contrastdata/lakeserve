use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{GetExt, Result, not_impl_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::sink::DataSinkExec;
use lakeserve_function::scalar::text_files::TextFileWriter;

use crate::error::{DataSourceError, DataSourceResult};
use crate::formats::text::writer::TextSink;
use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::listing::utils::written_fields;

/// Writes files whose rows are texts, in one of the formats of [`TextFileWriter`].
#[derive(Debug, Clone)]
pub struct TextFileWriteFormat {
    pub(crate) writer: Arc<TextFileWriter>,
    /// The extension of the files, before that of their compression.
    pub(crate) extension: String,
    pub(crate) compression: CompressionTypeVariant,
}

impl TextFileWriteFormat {
    pub(crate) fn try_new(
        ctx: &dyn Session,
        format: &str,
        options: Vec<(String, String)>,
        extension: String,
        compression: CompressionTypeVariant,
    ) -> Result<Self> {
        let execution = &ctx.config_options().execution;
        let time_zone = execution.time_zone.as_ref().map_or("UTC", |tz| tz.as_str());
        Ok(Self {
            writer: Arc::new(TextFileWriter::try_new(
                format,
                options,
                Arc::from(time_zone),
            )?),
            extension,
            compression,
        })
    }
}

/// The compression that a write names.
pub(crate) fn write_compression(name: &str) -> DataSourceResult<CompressionTypeVariant> {
    if name.eq_ignore_ascii_case("none") {
        return Ok(CompressionTypeVariant::UNCOMPRESSED);
    }
    name.parse()
        .map_err(|e: <CompressionTypeVariant as std::str::FromStr>::Err| {
            DataSourceError::InvalidOption {
                key: "compression".to_string(),
                value: name.to_string(),
                cause: Some(e.to_string()),
            }
        })
}

#[async_trait]
impl WriteFormat for TextFileWriteFormat {
    async fn sink(
        &self,
        _ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if input.sink.insert_op != InsertOp::Append {
            return not_impl_err!(
                "Overwrites are not implemented yet for {} files",
                self.writer.format()
            );
        }
        let compression = FileCompressionType::from(self.compression);
        input.sink.file_extension = format!("{}{}", self.extension, compression.get_ext());
        self.writer.check_columns(&written_fields(&input.sink))?;
        let sink = TextSink::new(input.sink, Arc::clone(&self.writer), self.compression);
        Ok(Arc::new(DataSinkExec::new(
            input.input,
            Arc::new(sink),
            input.sort_order,
        )))
    }
}
