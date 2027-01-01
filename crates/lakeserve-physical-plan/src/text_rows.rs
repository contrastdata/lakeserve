use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::cast::as_string_array;
use datafusion_common::{Result, internal_err};
use futures::StreamExt;
use lakeserve_function::scalar::text_files::{TextFileReader, TextFileRows};

/// The rows that a reader of files finds in the texts of the input's one column.
#[derive(Debug, Clone)]
pub struct TextRowsExec {
    input: Arc<dyn ExecutionPlan>,
    reader: Arc<TextFileReader>,
    /// The columns as the texts name them.
    text_schema: SchemaRef,
    /// The same columns as the plan names them.
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl TextRowsExec {
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        reader: Arc<TextFileReader>,
        text_schema: SchemaRef,
        schema: SchemaRef,
    ) -> Result<Self> {
        if input.schema().fields().len() != 1 {
            return internal_err!("TextRowsExec reads one column of texts");
        }
        let partitions = input.output_partitioning().partition_count();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            input.pipeline_behavior(),
            input.boundedness(),
        ));
        Ok(Self {
            input,
            reader,
            text_schema,
            schema,
            properties,
        })
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn reader(&self) -> &TextFileReader {
        &self.reader
    }

    pub fn text_schema(&self) -> &SchemaRef {
        &self.text_schema
    }
}

/// The rows of a batch of texts, with the names of `schema`.
fn read(rows: &mut TextFileRows, texts: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let texts = cast(texts.column(0), &DataType::Utf8)?;
    let batch = rows.read(as_string_array(&texts)?)?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        batch.columns().to_vec(),
        &options,
    )?)
}

impl DisplayAs for TextRowsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "TextRowsExec: format={}", self.reader.format())
    }
}

impl ExecutionPlan for TextRowsExec {
    fn name(&self) -> &'static str {
        "TextRowsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("TextRowsExec requires exactly one child");
        };
        Ok(Arc::new(Self::try_new(
            Arc::clone(input),
            Arc::clone(&self.reader),
            Arc::clone(&self.text_schema),
            Arc::clone(&self.schema),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let columns = (0..self.text_schema.fields().len()).collect::<Vec<_>>();
        // Each text stands by itself, so none is the start of a file.
        let mut rows = self.reader.rows(&self.text_schema, &columns, false)?;
        let schema = Arc::clone(&self.schema);
        let batches = input.map(move |texts| read(&mut rows, &texts?, &schema));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}
