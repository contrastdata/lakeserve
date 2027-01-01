//! Scans files as text, whose rows a [`TextFileReader`] reads with the options of Spark.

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
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, future};
use lakeserve_function::scalar::text_files::TextFileReader;
use object_store::ObjectStore;

use crate::formats::text::source::{TextOpener, TextSource};

const DEFAULT_BATCH_SIZE: usize = 8192;

#[derive(Debug, Clone)]
pub struct TextRowsSource {
    table_schema: TableSchema,
    reader: Arc<TextFileReader>,
    can_split: bool,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
}

fn text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
}

impl TextRowsSource {
    pub fn try_new(
        table_schema: impl Into<TableSchema>,
        reader: Arc<TextFileReader>,
    ) -> Result<Self> {
        let table_schema = table_schema.into();
        Ok(Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            can_split: reader.can_split()?,
            reader,
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn reader(&self) -> &TextFileReader {
        &self.reader
    }

    /// Opens files of which only the texts are read, as a scan does.
    pub(crate) fn open_texts(
        reader: &TextFileReader,
        batch_size: usize,
        compression: FileCompressionType,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<TextOpener> {
        let (whole_text, separator) = (reader.whole_text()?, reader.line_separator());
        let separator = separator.map(|separator| separator.as_bytes().into());
        let texts = TextSource::new(text_schema(), whole_text, separator)
            .with_strict(matches!(reader, TextFileReader::Json(_)))
            .without_marks();
        Ok(texts.into_opener(Some(batch_size), compression, object_store))
    }
}

impl FileSource for TextRowsSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let file_schema = self.table_schema.file_schema();
        let batch_size = self.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
        let opener = TextRowsOpener {
            texts: Self::open_texts(
                &self.reader,
                batch_size,
                base_config.file_compression_type,
                object_store,
            )?,
            reader: Arc::clone(&self.reader),
            file_schema: Arc::clone(file_schema),
            columns: self.projection.file_indices.clone(),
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
        self.reader.format()
    }

    fn supports_repartitioning(&self) -> bool {
        self.can_split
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

struct TextRowsOpener {
    texts: TextOpener,
    reader: Arc<TextFileReader>,
    file_schema: SchemaRef,
    /// The columns that are read.
    columns: Vec<usize>,
    batch_size: usize,
}

impl FileOpener for TextRowsOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let from_start = file.range.as_ref().is_none_or(|range| range.start == 0);
        let mut rows = self
            .reader
            .rows(&self.file_schema, &self.columns, from_start)?;
        let texts = self.texts.open(file)?;
        let batch_size = self.batch_size;
        Ok(Box::pin(async move {
            let texts = texts.await?.map(Some);
            let texts = texts.chain(stream::once(future::ready(None)));
            let batches = texts.flat_map(move |texts| -> BoxStream<'static, _> {
                let batch = match texts {
                    Some(Ok(texts)) => as_string_array(texts.column(0))
                        .and_then(|texts| rows.read(texts))
                        .map(Some),
                    Some(Err(error)) => Err(error),
                    None => rows.finish(),
                };
                match batch {
                    // A text can have any number of rows.
                    Ok(Some(rows)) => {
                        stream::iter((0..rows.num_rows()).step_by(batch_size).map(move |start| {
                            Ok(rows.slice(start, batch_size.min(rows.num_rows() - start)))
                        }))
                        .boxed()
                    }
                    Ok(None) => stream::empty().boxed(),
                    Err(error) => stream::iter([Err(error)]).boxed(),
                }
            });
            Ok(batches.boxed())
        }))
    }
}
