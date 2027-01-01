//! The rows in a column of texts: `spark.read.json`, `csv` and `xml` of a DataFrame.

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::functions::core::expr_fn::coalesce;
use datafusion_common::Column;
use datafusion_common::cast::as_string_array;
use datafusion_expr::{Expr, Extension, LogicalPlan, LogicalPlanBuilder, cast as cast_expr, lit};
use futures::TryStreamExt;
use lakeserve_common::spec;
use lakeserve_function::scalar::csv::CsvFileReader;
use lakeserve_function::scalar::json::JsonFileReader;
use lakeserve_function::scalar::text_files::{TextFileReader, TextTypes};
use lakeserve_function::scalar::xml::XmlFileReader;
use lakeserve_logical_plan::text_rows::TextRowsNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::stream_logical_plan;

/// The texts of a batch of the one column of `texts`.
fn strings(batch: &RecordBatch) -> PlanResult<StringArray> {
    let texts = cast(batch.column(0), &DataType::Utf8)?;
    Ok(as_string_array(&texts)?.clone())
}

/// The schema whose columns a text may lack, as it may lack any.
fn nullable(schema: Schema) -> Schema {
    let fields = schema.fields().iter();
    let fields = fields.map(|field| field.as_ref().clone().with_nullable(true));
    Schema::new(fields.collect::<Vec<_>>())
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_parse(
        &self,
        parse: spec::Parse,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Parse {
            input,
            format,
            schema,
            mut options,
        } = parse;
        let format = match format {
            spec::ParseFormat::Json => "json",
            spec::ParseFormat::Csv => "csv",
            spec::ParseFormat::Xml => "xml",
            spec::ParseFormat::Unspecified => {
                return Err(PlanError::invalid("the format to parse is unspecified"));
            }
        };
        let input = self.resolve_query_plan(*input, state).await?;
        let text = self.one_column_of_texts(&input)?;
        let schema = schema.map(|schema| self.resolve_schema(schema, state));
        let schema = schema.transpose()?.map(nullable).map(Arc::new);

        // Each text stands by itself, even where a quoted value of it is open at its end.
        options.retain(|(name, _)| !name.eq_ignore_ascii_case("multiLine"));
        if format == "xml" {
            options.push(("multiLine".to_string(), "false".to_string()));
            // A text is one row, whatever the name of its element.
            let is_row_tag = |(name, _): &(String, String)| name.eq_ignore_ascii_case("rowTag");
            if !options.iter().any(is_row_tag) {
                options.push(("rowTag".to_string(), "ROW".to_string()));
            }
        }
        let timezone = Arc::clone(&self.config.session_timezone);
        let reader = Arc::new(TextFileReader::try_new(format, options, timezone)?);
        // JSON that is NULL is an object without fields, XML an element without any, and a NULL line
        // of CSV has no record.
        let (absent, schema, header) = match reader.as_ref() {
            TextFileReader::Json(reader) => {
                let schema = match schema {
                    Some(schema) => schema,
                    None => self.infer_json(reader, input.clone()).await?,
                };
                ("{}", schema, None)
            }
            TextFileReader::Csv(reader) => {
                let first = match schema.is_none() || reader.has_header()? {
                    true => self.first_record(reader, input.clone()).await?,
                    false => None,
                };
                let schema = match schema {
                    Some(schema) => schema,
                    None => self.infer_csv(reader, input.clone(), &first).await?,
                };
                let header = first.filter(|_| reader.has_header().is_ok_and(|has| has));
                if let Some(header) = &header {
                    reader.check_header(header, &schema)?;
                }
                ("", schema, header)
            }
            TextFileReader::Xml(reader) => {
                let schema = match schema {
                    Some(schema) => schema,
                    None => self.infer_xml(reader, input.clone()).await?,
                };
                ("<ROW/>", schema, None)
            }
        };
        let text = coalesce(vec![cast_expr(text, DataType::Utf8), lit(absent)]);
        let mut texts = LogicalPlanBuilder::from(input)
            .project([text.alias(state.register_field_name("value"))])?;
        if let Some(header) = header {
            // As in Spark, every line that is the same as the header is one.
            let text = Expr::Column(Column::from(texts.schema().qualified_field(0)));
            texts = texts.filter(text.not_eq(lit(header)))?;
        }
        let names = state.register_fields(schema.fields());
        let rows = TextRowsNode::try_new(Arc::new(texts.build()?), reader, schema, &names)?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(rows),
        }))
    }

    /// The column of an input to parse.
    fn one_column_of_texts(&self, input: &LogicalPlan) -> PlanResult<Expr> {
        let fields = input.schema().fields();
        let [field] = fields.as_ref() else {
            return Err(PlanError::analysis(format!(
                "[DATAFRAME_INPUT_NOT_SINGLE_COLUMN] Input DataFrame must have exactly one column, but got {}.",
                fields.len()
            )));
        };
        if !field.data_type().is_string() {
            return Err(PlanError::analysis(format!(
                "[DATAFRAME_INPUT_NOT_STRING_TYPE] Input DataFrame column must be StringType, but got {}.",
                self.sql_type(field.data_type())?
            )));
        }
        Ok(Expr::Column(Column::from(
            input.schema().qualified_field(0),
        )))
    }

    /// The schema that all of `texts` have together, as Spark infers it.
    async fn infer_json(
        &self,
        reader: &JsonFileReader,
        texts: LogicalPlan,
    ) -> PlanResult<SchemaRef> {
        let schema = Arc::new(reader.infer()?);
        let types = self.read_types(schema.types_of(usize::MAX), texts).await?;
        Ok(Arc::new(Schema::new(schema.finish(vec![types])?)))
    }

    async fn infer_xml(&self, reader: &XmlFileReader, texts: LogicalPlan) -> PlanResult<SchemaRef> {
        let schema = Arc::new(reader.infer()?);
        let types = self.read_types(schema.types_of(usize::MAX), texts).await?;
        Ok(Arc::new(Schema::new(schema.finish(vec![types])?)))
    }

    async fn read_types<T: TextTypes>(&self, mut types: T, texts: LogicalPlan) -> PlanResult<T> {
        let mut batches = stream_logical_plan(self.ctx, texts).await?;
        while let Some(batch) = batches.try_next().await? {
            types.read(&strings(&batch)?)?;
        }
        types.finish()?;
        Ok(types)
    }

    /// The first record in `lines`.
    async fn first_record(
        &self,
        reader: &CsvFileReader,
        lines: LogicalPlan,
    ) -> PlanResult<Option<String>> {
        let mut batches = stream_logical_plan(self.ctx, lines).await?;
        while let Some(batch) = batches.try_next().await? {
            if let Some(line) = reader.first_record(&strings(&batch)?)? {
                return Ok(Some(line.to_string()));
            }
        }
        Ok(None)
    }

    /// The names in the `first` record, or those of Spark without a header, and the types of all
    /// `lines` if the reader infers them.
    async fn infer_csv(
        &self,
        reader: &CsvFileReader,
        lines: LogicalPlan,
        first: &Option<String>,
    ) -> PlanResult<SchemaRef> {
        let mut schema = reader.infer()?;
        if let Some(first) = first {
            schema.read_names(&StringArray::from_iter_values([first]))?;
        }
        let schema = Arc::new(schema);
        let mut types = vec![];
        if reader.infers_types()? {
            types.push(
                self.read_types(schema.types_of(false, usize::MAX), lines)
                    .await?,
            );
        }
        Ok(Arc::new(Schema::new(schema.finish(&types)?)))
    }
}
