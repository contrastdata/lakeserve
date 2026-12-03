use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::Session;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_datasource::file_format::FileFormat;

use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::options::r#gen::CsvWriteOptions;

#[derive(Debug, Clone)]
pub struct CsvWriteFormat {
    pub(super) options: CsvWriteOptions,
}

#[async_trait]
impl WriteFormat for CsvWriteFormat {
    async fn sink(
        &self,
        ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        if let (Some(escape), Some(false)) = (options.escape, options.double_quote) {
            let partition_columns = input
                .sink
                .table_partition_cols
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>();
            input.input = double_escapes(ctx, input.input, escape, &partition_columns)?;
        }
        let format = CsvFormat::default().with_options(options);
        input.sink.file_extension = if let Some(file_compression_type) = format.compression_type() {
            format.get_ext_with_compression(&file_compression_type)?
        } else {
            format.get_ext()
        };
        format
            .create_writer_physical_plan(input.input, ctx, input.sink, input.sort_order)
            .await
    }
}

/// The type that `replace` takes for values of this type, if they are strings.
fn string_type(data_type: &DataType) -> Option<&DataType> {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(data_type),
        DataType::Dictionary(_, values) => string_type(values),
        _ => None,
    }
}

/// Writes the escape character twice in the string values of `input`, as Spark does in a
/// quoted value, so that the escape character in a value reads back as data.
///
/// Without doubled quotes, `csv_core` quotes every value that has the escape character, and
/// escapes only the quote. A value without the escape character is not changed, so the escape
/// character is doubled exactly in the quoted values that have it. Partition columns name
/// directories and are not written. The plan has the schema of `input`.
fn double_escapes(
    ctx: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    escape: u8,
    partition_columns: &[&str],
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let replace = datafusion::functions::string::replace();
    let config = Arc::new(ctx.config_options().clone());
    let escape = char::from(escape).to_string();
    let doubled = escape.repeat(2);
    let mut changed = false;
    let expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            let expr: Arc<dyn PhysicalExpr> = match string_type(field.data_type()) {
                Some(value_type) if !partition_columns.contains(&field.name().as_str()) => {
                    changed = true;
                    let value: Arc<dyn PhysicalExpr> = if value_type == field.data_type() {
                        column
                    } else {
                        Arc::new(CastExpr::new(column, value_type.clone(), None))
                    };
                    let args: Vec<Arc<dyn PhysicalExpr>> = vec![
                        value,
                        Arc::new(Literal::new(ScalarValue::try_from_string(
                            escape.clone(),
                            value_type,
                        )?)),
                        Arc::new(Literal::new(ScalarValue::try_from_string(
                            doubled.clone(),
                            value_type,
                        )?)),
                    ];
                    let replaced = ScalarFunctionExpr::try_new(
                        Arc::clone(&replace),
                        args,
                        &schema,
                        Arc::clone(&config),
                    )?
                    .with_nullable(field.is_nullable());
                    // `replace` returns `Utf8` for `Utf8View`.
                    if replaced.return_type() == field.data_type() {
                        Arc::new(replaced) as Arc<dyn PhysicalExpr>
                    } else {
                        Arc::new(CastExpr::new(
                            Arc::new(replaced),
                            field.data_type().clone(),
                            None,
                        )) as Arc<dyn PhysicalExpr>
                    }
                }
                _ => column,
            };
            Ok::<_, DataFusionError>(ProjectionExpr {
                expr,
                alias: field.name().clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        expressions,
        input,
        &schema,
    )?))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        ArrayRef, Int32Array, RecordBatch, StringArray, StringViewArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::{FileOutputMode, FileSinkConfig};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::dml::InsertOp;
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::prelude::SessionContext;
    use datafusion_common::Result;
    use datafusion_datasource::ListingTableUrl;
    use datafusion_datasource::memory::MemorySourceConfig;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::super::read::tests::{read, strings};
    use crate::formats::csv::CsvFormatFactory;
    use crate::listing::source::{FormatFactory, ListingSinkInput, WriteFormat};
    use crate::options::option_list;

    /// Writes the batch as CSV with the options, and returns the bytes of the one file written.
    async fn write(options: &[(&str, &str)], batch: RecordBatch) -> Result<Vec<u8>> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let object_store_url = ObjectStoreUrl::parse("memory://")?;
        let store_url: &url::Url = object_store_url.as_ref();
        ctx.register_object_store(store_url, Arc::clone(&store));
        let table_path = ListingTableUrl::parse("memory:///out/")?;

        let input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
        let sink = FileSinkConfig {
            original_url: "memory:///out/".to_string(),
            object_store_url,
            file_group: Default::default(),
            table_paths: vec![table_path],
            output_schema: batch.schema(),
            table_partition_cols: vec![],
            insert_op: InsertOp::Append,
            keep_partition_by_columns: false,
            file_extension: String::new(),
            file_output_mode: FileOutputMode::Automatic,
        };
        let format = CsvFormatFactory::write(&state, vec![option_list(options)])?;
        let plan = format
            .sink(
                &state,
                ListingSinkInput {
                    input,
                    sink,
                    sort_order: None,
                },
            )
            .await?;
        collect(plan, ctx.task_ctx()).await?;

        let files = store.list(None).try_collect::<Vec<_>>().await?;
        assert_eq!(files.len(), 1, "{files:?}");
        let bytes = store.get(&files[0].location).await?.bytes().await?;
        Ok(bytes.to_vec())
    }

    const VALUES: [Option<&str>; 8] = [
        Some(r"C:\dir"),
        Some(r"a\"),
        Some(r"x,a\"),
        Some(r#"a\"b"#),
        Some(r#"a"b"#),
        Some(r"a\,b"),
        Some(""),
        None,
    ];

    fn batch(utf8_view: bool) -> Result<RecordBatch> {
        let id: ArrayRef = Arc::new(Int32Array::from_iter_values(1..=VALUES.len() as i32));
        let (v, data_type): (ArrayRef, DataType) = if utf8_view {
            (
                Arc::new(StringViewArray::from(VALUES.to_vec())),
                DataType::Utf8View,
            )
        } else {
            (Arc::new(StringArray::from(VALUES.to_vec())), DataType::Utf8)
        };
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", data_type, true),
        ]);
        Ok(RecordBatch::try_new(Arc::new(schema), vec![id, v])?)
    }

    /// What Spark 4.1 writes for `VALUES` with default options.
    const SPARK: &[u8] = br#"1,C:\dir
2,a\
3,"x,a\\"
4,"a\\\"b"
5,"a\"b"
6,"a\\,b"
7,""
8,
"#;

    /// Spark reads `SPARK` and `LAKESERVE` as the same values: `VALUES`, with the empty string
    /// read as null, as it is by default.
    const LAKESERVE: &[u8] = br#"1,"C:\\dir"
2,"a\\"
3,"x,a\\"
4,"a\\\"b"
5,"a\"b"
6,"a\\,b"
7,
8,
"#;

    #[tokio::test]
    async fn test_csv_write_escapes_like_spark_and_reads_back() -> Result<()> {
        // `csv_core` quotes every value with the escape character, which Spark does only when
        // the value needs quotes for another reason. The empty string is written as empty.
        assert_ne!(SPARK, LAKESERVE);
        let mut read_back = VALUES.to_vec();
        read_back[6] = None;
        for utf8_view in [false, true] {
            for options in [&[][..], &[("escapeQuotes", "false")][..]] {
                let written = write(options, batch(utf8_view)?).await?;
                assert_eq!(
                    String::from_utf8_lossy(&written),
                    String::from_utf8_lossy(LAKESERVE),
                    "{options:?}"
                );
            }
            // Column names and other columns are written as they are.
            let written = write(&[("header", "true")], batch(utf8_view)?).await?;
            assert!(written.starts_with(b"id,v\n1,\"C:\\\\dir\"\n"));
        }
        for written in [LAKESERVE, SPARK] {
            for infer_schema in ["false", "true"] {
                let batch = read(&[("inferSchema", infer_schema)], written).await?;
                assert_eq!(strings(&batch, 1), read_back, "{infer_schema}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_csv_write_doubles_quotes_when_escape_is_the_quote_or_empty() -> Result<()> {
        for escape in ["\"", ""] {
            let written = write(&[("escape", escape)], batch(false)?).await?;
            assert_eq!(
                String::from_utf8_lossy(&written),
                "1,C:\\dir\n2,a\\\n3,\"x,a\\\"\n4,\"a\\\"\"b\"\n5,\"a\"\"b\"\n6,\"a\\,b\"\n7,\n8,\n",
                "{escape:?}"
            );
        }
        let written = write(&[("escape", "\"")], batch(false)?).await?;
        let batch = read(&[("escape", "\"")], &written).await?;
        let mut read_back = VALUES.to_vec();
        read_back[6] = None;
        assert_eq!(strings(&batch, 1), read_back);
        Ok(())
    }
}
