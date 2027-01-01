use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Metadata, SchemaRef};
use datafusion_common::{DFSchema, DFSchemaRef, Result, plan_err};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use educe::Educe;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::text_files::TextFileReader;

/// The rows that a reader of files finds in the texts of the input's one column.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct TextRowsNode {
    input: Arc<LogicalPlan>,
    #[educe(PartialOrd(ignore))]
    reader: Arc<TextFileReader>,
    /// The columns as the texts name them.
    #[educe(PartialOrd(ignore))]
    text_schema: SchemaRef,
    /// The same columns as the plan names them.
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl TextRowsNode {
    /// Names the columns of `text_schema` `names`.
    pub fn try_new(
        input: Arc<LogicalPlan>,
        reader: Arc<TextFileReader>,
        text_schema: SchemaRef,
        names: &[String],
    ) -> Result<Self> {
        if text_schema.fields().len() != names.len() {
            return plan_err!("TextRows needs a name for each column");
        }
        let fields = text_schema.fields().iter().zip(names);
        let fields =
            fields.map(|(field, name)| (None, Arc::new(field.as_ref().clone().with_name(name))));
        let schema = DFSchema::new_with_metadata(fields.collect(), Metadata::default())?;
        Self::with_schema(input, reader, text_schema, Arc::new(schema))
    }

    fn with_schema(
        input: Arc<LogicalPlan>,
        reader: Arc<TextFileReader>,
        text_schema: SchemaRef,
        schema: DFSchemaRef,
    ) -> Result<Self> {
        if input.schema().fields().len() != 1 {
            return plan_err!("TextRows reads one column of texts");
        }
        Ok(Self {
            input,
            reader,
            text_schema,
            schema,
        })
    }

    pub fn reader(&self) -> &Arc<TextFileReader> {
        &self.reader
    }

    pub fn text_schema(&self) -> &SchemaRef {
        &self.text_schema
    }
}

impl UserDefinedLogicalNodeCore for TextRowsNode {
    fn name(&self) -> &str {
        "TextRows"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "TextRows: format={}", self.reader.format())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Self::with_schema(
            Arc::new(inputs.one()?),
            Arc::clone(&self.reader),
            Arc::clone(&self.text_schema),
            Arc::clone(&self.schema),
        )
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![vec![0]])
    }
}
