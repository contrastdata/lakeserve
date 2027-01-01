use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_avro::reader::ReaderBuilder;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions, new_null_array};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, apply_expression_roots};
use datafusion_common::{
    DataFusionError, Result, exec_datafusion_err, internal_datafusion_err, internal_err,
};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStore;

use crate::formats::avro::container::{BlockReader, Blocks, Header};
use crate::formats::avro::convert::{Converter, Matching};
use crate::formats::avro::schema::{AvroSchema, UnionNames};

/// How the records of files become rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvroReading {
    /// The schema to read the records as, by Avro's rules, rather than that of each file.
    pub schema: Option<AvroSchema>,
    pub unions: UnionNames,
    pub matching: Matching,
}

#[derive(Debug, Clone)]
pub struct AvroSource {
    table_schema: TableSchema,
    reading: AvroReading,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
}

impl AvroSource {
    pub fn new(table_schema: impl Into<TableSchema>, reading: AvroReading) -> Self {
        let table_schema = table_schema.into();
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            reading,
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn reading(&self) -> &AvroReading {
        &self.reading
    }
}

impl FileSource for AvroSource {
    fn create_file_opener(
        &self,
        store: Arc<dyn ObjectStore>,
        _base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let file_schema = self.table_schema.file_schema();
        let batch_size = self.batch_size;
        let opener = Arc::new(AvroOpener {
            store,
            reading: self.reading.clone(),
            file_schema: Arc::clone(file_schema),
            projection: self.projection.file_indices.clone(),
            batch_size: batch_size.ok_or_else(|| internal_datafusion_err!("no batch size"))?,
        });
        ProjectionOpener::try_new(self.projection.clone(), opener, file_schema)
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
        Ok(Some(Arc::new(Self {
            projection: SplitProjection::new(self.table_schema.file_schema(), &projection),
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
        "avro"
    }

    fn fmt_extra(&self, _t: DisplayFormatType, _f: &mut fmt::Formatter) -> fmt::Result {
        Ok(())
    }
}

struct AvroOpener {
    store: Arc<dyn ObjectStore>,
    reading: AvroReading,
    file_schema: SchemaRef,
    projection: Vec<usize>,
    batch_size: usize,
}

impl FileOpener for AvroOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let store = Arc::clone(&self.store);
        let reading = self.reading.clone();
        let file_schema = Arc::clone(&self.file_schema);
        let projection = self.projection.clone();
        let batch_size = self.batch_size;
        Ok(Box::pin(async move {
            let object = file.object_meta;
            let range = file.range.map(|range| part(range.start, range.end));
            let range = range.transpose()?;
            let (header, start) = Header::fetch(store.as_ref(), &object).await?;
            let decoder = Decoder::try_new(header, &reading, &file_schema, &projection, batch_size)
                .map_err(|error| error.context(format!("Cannot read {}", object.location)))?;
            let reader = BlockReader::new(store, object, &decoder.header, start, range);
            let blocks = stream::try_unfold(reader, |mut reader| async move {
                let blocks = reader.next().await?;
                Ok::<_, DataFusionError>(blocks.map(|blocks| (blocks, reader)))
            });
            let batches = blocks.map(move |blocks| {
                let batches = decoder.decode(blocks?)?;
                Ok::<_, DataFusionError>(stream::iter(batches))
            });
            Ok(batches.try_flatten().boxed())
        }))
    }
}

fn part(start: i64, end: i64) -> Result<Range<u64>> {
    match (u64::try_from(start), u64::try_from(end)) {
        (Ok(start), Ok(end)) => Ok(start..end),
        _ => internal_err!("invalid part of a file: {start}..{end}"),
    }
}

type Batches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// Turns the blocks of a file into batches of the columns of a scan.
struct Decoder {
    header: Header,
    /// The schema by which the decoder knows the records of the file.
    stored: AvroSchema,
    /// The one that it reads them as, if that is another.
    read: Option<AvroSchema>,
    /// The fields that it reads, or None for all.
    fields: Option<Vec<usize>>,
    plan: Arc<ColumnPlan>,
    batch_size: usize,
}

/// How the arrays of the decoder become columns.
struct ColumnPlan {
    /// The fields that the decoder returns, with the types that Spark has for them.
    source: Schema,
    columns: SchemaRef,
    /// The index of each column in the source, or None for one that is NULL.
    found: Vec<Option<usize>>,
    converter: Converter,
}

impl Decoder {
    fn try_new(
        header: Header,
        reading: &AvroReading,
        file_schema: &Schema,
        projection: &[usize],
        batch_size: usize,
    ) -> Result<Self> {
        let columns = Arc::new(file_schema.project(projection)?);
        let schema = reading.schema.as_ref().unwrap_or(&header.schema);
        let source = schema.columns(&reading.unions)?;
        let converter = Converter {
            matching: reading.matching,
        };
        let found = reading
            .matching
            .find(source.fields(), file_schema.fields())?;
        let mut found = projection
            .iter()
            .map(|index| found[*index])
            .collect::<Vec<_>>();
        for (found, column) in found.iter().zip(columns.fields()) {
            if let Some(index) = found {
                converter.check(source.field(*index), column, column.name())?;
            }
        }
        let fields = (!schema.shares_types()).then(|| {
            let mut fields = found.iter().copied().flatten().collect::<Vec<_>>();
            fields.sort_unstable();
            fields.dedup();
            fields
        });
        let source = match &fields {
            Some(fields) => {
                for found in found.iter_mut().flatten() {
                    *found = fields.binary_search(found).unwrap_or_default();
                }
                source.project(fields)?
            }
            None => source,
        };
        Ok(Self {
            stored: header.schema.stored(),
            read: reading.schema.as_ref().map(AvroSchema::stored),
            header,
            fields,
            plan: Arc::new(ColumnPlan {
                source,
                columns,
                found,
                converter,
            }),
            batch_size,
        })
    }

    fn decode(&self, blocks: Blocks) -> Result<Batches> {
        let plan = Arc::clone(&self.plan);
        if plan.found.iter().all(Option::is_none) {
            // The blocks say how many records they have.
            let (rows, size) = (blocks.rows, self.batch_size);
            let starts = (0..rows).step_by(size);
            let batches = starts.map(move |start| plan.batch(None, size.min(rows - start)));
            return Ok(Box::new(batches));
        }
        let mut builder = ReaderBuilder::new().with_batch_size(self.batch_size);
        if let Some(schema) = &self.read {
            let schema = arrow_avro::schema::AvroSchema::new(schema.json());
            builder = builder.with_reader_schema(schema);
        }
        if let Some(fields) = &self.fields {
            builder = builder.with_projection(fields.clone());
        }
        let reader = builder.build(blocks.container(&self.header, &self.stored))?;
        Ok(Box::new(reader.map(move |batch| {
            let batch = batch?;
            plan.batch(Some(&batch), batch.num_rows())
        })))
    }
}

impl ColumnPlan {
    fn batch(&self, decoded: Option<&RecordBatch>, rows: usize) -> Result<RecordBatch> {
        let columns = self.found.iter().zip(self.columns.fields());
        let columns = columns.map(|(found, column)| {
            let array = found.and_then(|index| Some((index, decoded?.columns().get(index)?)));
            match array {
                Some((index, array)) => {
                    let converted = self
                        .converter
                        .convert(array, self.source.field(index), column);
                    converted.map_err(|error| {
                        exec_datafusion_err!("Cannot read `{}`: {error}", column.name())
                    })
                }
                None => Ok(new_null_array(column.data_type(), rows)),
            }
        });
        let columns = columns.collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let schema = Arc::clone(&self.columns);
        Ok(RecordBatch::try_new_with_options(
            schema, columns, &options,
        )?)
    }
}
