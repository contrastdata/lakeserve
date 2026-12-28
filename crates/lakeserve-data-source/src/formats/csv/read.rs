use std::any::Any;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::delimited::newline_delimited_stream;
use object_store::{Error as ObjectStoreError, ObjectStoreExt};

use super::decoder::{CsvInputDecoder, decode_csv_input_stream};
use super::source::CsvSource;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::{
    NanosecondTimestamps, infer_listing_compression, try_merge_normalized,
};
use crate::options::r#gen::CsvReadOptions;

#[derive(Debug, Clone)]
pub struct CsvReadFormat {
    pub(super) options: CsvReadOptions,
}

#[async_trait::async_trait]
impl ReadFormat for CsvReadFormat {
    fn reads_as(&self, other: &dyn ReadFormat) -> bool {
        let Self { options } = self;
        (other as &dyn Any)
            .downcast_ref::<Self>()
            .is_some_and(|other| *options == other.options)
    }

    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        // As in Spark, the extension of a file gives its compression, whatever the options say.
        Ok(infer_listing_compression(files)?.unwrap_or(CompressionTypeVariant::UNCOMPRESSED))
    }

    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut options = self.options.clone().into_table_options()?;
        options.compression = compression;

        let csv_format = CsvFormat::default().with_options(options.clone());

        let mut schemas: Vec<Schema> = vec![];
        let Some(mut records_to_read) = options.schema_infer_max_rec else {
            // `into_table_options` always sets `schema_infer_max_records` to `Some`
            unreachable!();
        };

        'outer: for group in files {
            for object in &group.objects {
                let stream = group.store.get(&object.location).await?;
                let stream: BoxStream<'static, Result<Bytes>> = stream
                    .into_stream()
                    .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))
                    .boxed();

                let stream =
                    FileCompressionType::from(options.compression).convert_stream(stream)?;
                let stream = decode_csv_input_stream(stream, CsvInputDecoder::new(&options));
                let stream = if options.newlines_in_values.unwrap_or(false) {
                    newline_delimited_stream(stream.map_err(|error| match error {
                        DataFusionError::ObjectStore(error) => *error,
                        error => ObjectStoreError::Generic {
                            store: "CSV schema inference",
                            source: Box::new(error),
                        },
                    }))
                    .map_err(DataFusionError::from)
                    .boxed()
                } else {
                    // Without `multiLine`, the decoder ends a quoted value at the end of its line,
                    // so that every line ends a record, whatever quotes and escapes it has.
                    line_delimited_stream(stream, options.terminator.unwrap_or(b'\n'))
                };
                let (schema, records_read) = csv_format
                    .infer_schema_from_stream(ctx, records_to_read, stream)
                    .await
                    .map_err(|err| {
                        DataFusionError::Context(
                            format!("Error when processing CSV file {}", object.location),
                            Box::new(err),
                        )
                    })?;

                records_to_read = records_to_read.saturating_sub(records_read);
                schemas.push(schema);
                if records_to_read == 0 {
                    break 'outer;
                }
            }
        }

        let mut schema = try_merge_normalized(schemas, NanosecondTimestamps::WidenToMicrosecond)?;
        if !self.options.infer_schema {
            schema = super::convert_string_columns(schema);
        }
        schema = super::rename_default_csv_columns(schema);

        Ok(Arc::new(schema))
    }

    async fn scan(&self, ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        options.compression = input.compression;

        // Consult configuration options for default values
        let has_header = options
            .has_header
            .unwrap_or_else(|| ctx.config_options().catalog.has_header);
        let newlines_in_values = options
            .newlines_in_values
            .unwrap_or_else(|| ctx.config_options().catalog.newlines_in_values);

        options.has_header = Some(has_header);
        options.newlines_in_values = Some(newlines_in_values);

        let source = CsvSource::new(input.schema).with_csv_options(options.clone());

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_file_compression_type(FileCompressionType::from(options.compression))
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}

/// Splits the stream after its last line end in each piece, so that every piece but the last
/// ends with a line end.
fn line_delimited_stream(
    input: BoxStream<'static, Result<Bytes>>,
    line_end: u8,
) -> BoxStream<'static, Result<Bytes>> {
    stream::unfold(
        (input, Vec::new(), false),
        move |(mut input, mut rest, finished)| async move {
            if finished {
                return None;
            }
            loop {
                match input.try_next().await {
                    Ok(Some(bytes)) => {
                        let Some(end) = memchr::memrchr(line_end, &bytes) else {
                            rest.extend_from_slice(&bytes);
                            continue;
                        };
                        let mut piece = std::mem::take(&mut rest);
                        piece.extend_from_slice(&bytes[..=end]);
                        rest.extend_from_slice(&bytes[end + 1..]);
                        return Some((Ok(Bytes::from(piece)), (input, rest, false)));
                    }
                    Ok(None) if rest.is_empty() => return None,
                    Ok(None) => {
                        let piece = Bytes::from(std::mem::take(&mut rest));
                        return Some((Ok(piece), (input, rest, true)));
                    }
                    Err(error) => return Some((Err(error), (input, rest, true))),
                }
            }
        },
    )
    .boxed()
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, RecordBatch};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_common::parsers::CompressionTypeVariant;
    use datafusion_common::{Constraints, Result, Statistics};
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::source::DataSourceExec;
    use datafusion_datasource::{ListingTableUrl, PartitionedFile, TableSchema};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use crate::formats::csv::CsvFormatFactory;
    use crate::listing::source::{FormatFactory, ListingFileSample, ListingScanInput, ReadFormat};
    use crate::options::option_list;

    /// Infers the schema of one CSV file and scans it, as the listing planner does.
    pub(in crate::formats::csv) async fn read(
        options: &[(&str, &str)],
        data: &[u8],
    ) -> Result<RecordBatch> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let object_store_url = ObjectStoreUrl::parse("memory://")?;
        let store_url: &url::Url = object_store_url.as_ref();
        ctx.register_object_store(store_url, Arc::clone(&store));
        let path = Path::from("data.csv");
        store.put(&path, PutPayload::from(data.to_vec())).await?;
        let object = store.head(&path).await?;
        let url = ListingTableUrl::parse("memory:///data.csv")?;

        let format = CsvFormatFactory::read(&state, vec![option_list(options)])?;
        let files = [ListingFileSample {
            url: &url,
            store,
            objects: vec![object.clone()],
        }];
        let compression = CompressionTypeVariant::UNCOMPRESSED;
        let schema = format.infer_schema(&state, &files, compression).await?;
        let config = format
            .scan(
                &state,
                ListingScanInput {
                    object_store_url,
                    file_groups: vec![FileGroup::new(vec![PartitionedFile::from(object)])],
                    constraints: Constraints::default(),
                    projection: None,
                    limit: None,
                    preserve_order: false,
                    output_ordering: vec![],
                    statistics: Statistics::new_unknown(&schema),
                    output_partitioning: None,
                    schema: TableSchema::from(Arc::clone(&schema)),
                    compression,
                },
            )
            .await?;
        let batches = collect(DataSourceExec::from_data_source(config), ctx.task_ctx()).await?;
        Ok(concat_batches(&schema, &batches)?)
    }

    pub(in crate::formats::csv) fn strings(
        batch: &RecordBatch,
        column: usize,
    ) -> Vec<Option<&str>> {
        batch.column(column).as_string::<i32>().iter().collect()
    }

    const DATA: &[u8] = b"name,n\na,1\nNA,NA\n,3\n";

    #[tokio::test]
    async fn test_csv_null_value_reads_as_null() -> Result<()> {
        for options in [
            &[("header", "true"), ("nullValue", "NA")][..],
            &[("header", "true"), ("nullRegex", "^N")][..],
        ] {
            let batch = read(options, DATA).await?;
            assert_eq!(batch.column(1).data_type(), &DataType::Utf8, "{options:?}");
            assert_eq!(strings(&batch, 0), [Some("a"), None, None], "{options:?}");
            assert_eq!(
                strings(&batch, 1),
                [Some("1"), None, Some("3")],
                "{options:?}"
            );

            let options = [options, &[("inferSchema", "true")][..]].concat();
            let batch = read(&options, DATA).await?;
            assert_eq!(batch.column(1).data_type(), &DataType::Int64, "{options:?}");
            assert_eq!(strings(&batch, 0), [Some("a"), None, None], "{options:?}");
            let numbers: Vec<_> = batch.column(1).as_primitive::<Int64Type>().iter().collect();
            assert_eq!(numbers, [Some(1), None, Some(3)], "{options:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_csv_default_null_value_reads_empty_values_as_null() -> Result<()> {
        for options in [
            &[("header", "true")][..],
            &[("header", "true"), ("inferSchema", "true")][..],
        ] {
            let batch = read(options, DATA).await?;
            assert_eq!(batch.column(1).data_type(), &DataType::Utf8, "{options:?}");
            assert_eq!(
                strings(&batch, 0),
                [Some("a"), Some("NA"), None],
                "{options:?}"
            );
            assert_eq!(
                strings(&batch, 1),
                [Some("1"), Some("NA"), Some("3")],
                "{options:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_csv_invalid_read_options_fail_planning() {
        for options in [
            &[("nullRegex", "(")][..],
            &[("nullRegex", "("), ("inferSchema", "true")][..],
            &[
                ("nullRegex", "(?x)NA # the marker"),
                ("inferSchema", "true"),
            ][..],
            &[("mode", "DROPMALFORMED")][..],
        ] {
            assert!(read(options, DATA).await.is_err(), "{options:?}");
        }
    }

    /// What Spark 4.1 reads from these files, with the options given.
    #[tokio::test]
    async fn test_csv_escape_reads_like_spark() -> Result<()> {
        let default: (&[u8], &[&str]) = (
            br#""C:\dir",1
"a\"b",2
"a\\b",3
a\b,4
"a\\",5
"a\,b",6
"a\x\"y",7
"\\\\",8
"#,
            &[
                r"C:\dir", r#"a"b"#, r"a\b", r"a\b", r"a\", r"a\,b", r#"a\x"y"#, r"\\",
            ],
        );
        // With `escape` set to the quote, or empty, a backslash is data.
        let plain: (&[u8], &[&str]) = (
            br#""C:\dir",1
"a\\b",2
a\b,3
"a\\",4
"a\,b",5
"#,
            &[r"C:\dir", r"a\\b", r"a\b", r"a\\", r"a\,b"],
        );
        let cases: [(&[(&str, &str)], _); 5] = [
            (&[], default),
            (&[("multiLine", "true")], default),
            (&[("escape", "\\")], default),
            (&[("escape", "\"")], plain),
            (&[("escape", "")], plain),
        ];
        for (options, (data, expected)) in cases {
            for infer_schema in ["false", "true"] {
                let options = [options, &[("inferSchema", infer_schema)][..]].concat();
                let batch = read(&options, data).await?;
                let expected = expected.iter().map(|v| Some(*v)).collect::<Vec<_>>();
                assert_eq!(strings(&batch, 0), expected, "{options:?}");
                assert_eq!(batch.num_columns(), 2, "{options:?}");
            }
        }

        // A doubled quote is a quote when it is the escape character.
        let batch = read(&[("escape", "\"")], b"\"a\"\"b\",1\n").await?;
        assert_eq!(strings(&batch, 0), [Some(r#"a"b"#)]);
        Ok(())
    }

    /// Without `multiLine`, a quoted value ends at the end of its line, so that the rows after a
    /// quoted value that ends with the escape character, or with no closing quote, are read as
    /// rows: the values that Spark 4.1 reads.
    #[tokio::test]
    async fn test_csv_quoted_value_ends_at_the_end_of_its_line() -> Result<()> {
        let data = b"a,1\n\"C:\\temp\\\",2\nb,3\n\"x\nc,4\n\"y\\\\\",5\n";
        let default = ["a", r#"C:\temp",2"#, "b", "x", "c", r"y\"];
        let plain = ["a", r"C:\temp\", "b", "x", "c", r"y\\"];
        for (options, first, second) in [
            (
                &[][..],
                default,
                [Some("1"), None, Some("3"), None, Some("4"), Some("5")],
            ),
            (
                &[("escape", "\"")][..],
                plain,
                [Some("1"), Some("2"), Some("3"), None, Some("4"), Some("5")],
            ),
            (
                &[("escape", "")][..],
                plain,
                [Some("1"), Some("2"), Some("3"), None, Some("4"), Some("5")],
            ),
        ] {
            for infer_schema in ["false", "true"] {
                let options = [options, &[("inferSchema", infer_schema)][..]].concat();
                let batch = read(&options, data).await?;
                assert_eq!(strings(&batch, 0), first.map(Some), "{options:?}");
                assert_eq!(batch.num_rows(), 6, "{options:?}");
                if infer_schema == "false" {
                    assert_eq!(strings(&batch, 1), second, "{options:?}");
                }
            }
        }
        Ok(())
    }

    /// As in Spark 4.1, the extension of a file gives its compression, whatever `compression`
    /// says.
    #[tokio::test]
    async fn test_csv_compression_is_that_of_the_extension() -> Result<()> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (name, expected) in [
            ("data.csv", CompressionTypeVariant::UNCOMPRESSED),
            ("data.csv.gz", CompressionTypeVariant::GZIP),
        ] {
            let path = Path::from(name);
            store.put(&path, PutPayload::from_static(b"a\n")).await?;
            let object = store.head(&path).await?;
            let url = ListingTableUrl::parse(format!("memory:///{name}"))?;
            for options in [
                &[][..],
                &[("compression", "none")][..],
                &[("compression", "uncompressed")][..],
                &[("compression", "gzip")][..],
                &[("codec", "bzip2")][..],
            ] {
                let format = CsvFormatFactory::read(&state, vec![option_list(options)])?;
                let files = [ListingFileSample {
                    url: &url,
                    store: Arc::clone(&store),
                    objects: vec![object.clone()],
                }];
                let compression = format.infer_compression(&state, &files).await?;
                assert_eq!(compression, expected, "{name} {options:?}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_csv_empty_quote_turns_quoting_off() -> Result<()> {
        let data = b"\"x,y\",1\n";
        let batch = read(&[], data).await?;
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(strings(&batch, 0), [Some("x,y")]);

        for options in [
            &[("quote", "")][..],
            &[("quote", ""), ("inferSchema", "true")][..],
        ] {
            let batch = read(options, data).await?;
            assert_eq!(batch.num_columns(), 3, "{options:?}");
            assert_eq!(strings(&batch, 0), [Some("\"x")], "{options:?}");
            assert_eq!(strings(&batch, 1), [Some("y\"")], "{options:?}");
        }
        Ok(())
    }
}
