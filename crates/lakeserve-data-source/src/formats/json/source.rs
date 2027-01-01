//! Scans JSON files as text, whose rows a [`JsonFileReader`] reads with the options of Spark.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, apply_expression_roots};
use datafusion_common::Result;
use datafusion_common::cast::as_string_array;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use lakeserve_function::scalar::json::JsonFileReader;
use object_store::ObjectStore;

use crate::formats::text::reader::{Format, ReaderBuilder};
use crate::formats::text::source::{TextOpener, TextSource};

const DEFAULT_BATCH_SIZE: usize = 8192;

#[derive(Debug, Clone)]
pub struct JsonTextSource {
    table_schema: TableSchema,
    reader: Arc<JsonFileReader>,
    /// Whether a file is one text.
    multi_line: bool,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
}

fn text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
}

impl JsonTextSource {
    pub fn try_new(
        table_schema: impl Into<TableSchema>,
        reader: Arc<JsonFileReader>,
    ) -> Result<Self> {
        let table_schema = table_schema.into();
        Ok(Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            multi_line: reader.multi_line()?,
            reader,
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn reader(&self) -> &JsonFileReader {
        &self.reader
    }

    /// Reads the texts of a file, as a scan does.
    pub(super) fn texts(reader: &JsonFileReader) -> Result<ReaderBuilder> {
        let mut format = Format::default().with_whole_text(reader.multi_line()?);
        if let Some(separator) = reader.line_separator() {
            format = format.with_line_sep(separator);
        }
        Ok(ReaderBuilder::new(text_schema()).with_format(format))
    }
}

impl FileSource for JsonTextSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let texts = TextSource::new(text_schema(), self.multi_line, self.reader.line_separator());
        let file_schema = self.table_schema.file_schema();
        let batch_size = self.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
        let opener = JsonTextOpener {
            texts: texts.into_opener(
                Some(batch_size),
                base_config.file_compression_type,
                object_store,
            ),
            reader: Arc::clone(&self.reader),
            schema: Arc::new(file_schema.project(&self.projection.file_indices)?),
            batch_size,
        };
        ProjectionOpener::try_new(self.projection.clone(), Arc::new(opener), file_schema)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(Self {
            batch_size: Some(batch_size),
            ..self.clone()
        })
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let projection = self.projection.source.try_merge(projection)?;
        let projection = SplitProjection::new(self.table_schema.file_schema(), &projection);
        Ok(Some(Arc::new(Self {
            projection,
            ..self.clone()
        })))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn file_type(&self) -> &str {
        "json"
    }

    fn supports_repartitioning(&self) -> bool {
        !self.multi_line
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        if let DisplayFormatType::Default | DisplayFormatType::Verbose = t {
            for (name, value) in self.reader.options() {
                write!(f, ", {name}={value:?}")?;
            }
        }
        Ok(())
    }
}

struct JsonTextOpener {
    texts: TextOpener,
    reader: Arc<JsonFileReader>,
    /// The columns that are read.
    schema: SchemaRef,
    batch_size: usize,
}

impl FileOpener for JsonTextOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let texts = self.texts.open(file)?;
        let (reader, schema) = (Arc::clone(&self.reader), Arc::clone(&self.schema));
        let batch_size = self.batch_size;
        Ok(Box::pin(async move {
            let batches = texts
                .await?
                .flat_map(move |texts| -> BoxStream<'static, _> {
                    let rows = texts.and_then(|texts| {
                        reader.read(as_string_array(texts.column(0))?, Arc::clone(&schema))
                    });
                    match rows {
                        // A text can have any number of rows.
                        Ok(rows) => stream::iter((0..rows.num_rows()).step_by(batch_size).map(
                            move |start| {
                                Ok(rows.slice(start, batch_size.min(rows.num_rows() - start)))
                            },
                        ))
                        .boxed(),
                        Err(error) => stream::iter([Err(error)]).boxed(),
                    }
                });
            Ok(batches.boxed())
        }))
    }
}
