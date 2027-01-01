use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion_common::cast::as_string_array;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::file_stream::FileOpener;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_function::scalar::csv::{CsvFileReader, CsvFileTypes};
use lakeserve_function::scalar::text_files::TextFileReader;
use object_store::ObjectMeta;

use super::source::CsvSource;
use crate::formats::text::rows::TextRowsSource;
use crate::formats::text::source::TextOpener;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::infer_listing_compression;
use crate::options::r#gen::CsvReadOptions;

/// How many bytes of a file are read by one task for its types.
const INFERRED_PIECE_SIZE: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct CsvReadFormat {
    pub(super) options: CsvReadOptions,
    pub(super) reader: Arc<TextFileReader>,
}

impl CsvReadFormat {
    fn csv_reader(&self) -> Result<&CsvFileReader> {
        match self.reader.as_ref() {
            TextFileReader::Csv(reader) => Ok(reader),
            TextFileReader::Json(_) => internal_err!("CSV files are not read as JSON"),
        }
    }

    /// The parts of a file that are read on their own.
    fn pieces(
        &self,
        object: &ObjectMeta,
        compression: CompressionTypeVariant,
    ) -> Result<Vec<PartitionedFile>> {
        let file = PartitionedFile::from(object.clone());
        if !self.reader.can_split()? || compression != CompressionTypeVariant::UNCOMPRESSED {
            return Ok(vec![file]);
        }
        let starts = (0..object.size).step_by(INFERRED_PIECE_SIZE as usize);
        let piece = |start: u64| {
            let end = object.size.min(start + INFERRED_PIECE_SIZE);
            file.clone().with_range(start as i64, end as i64)
        };
        Ok(starts.map(piece).collect())
    }
}

/// Reads the types of a part of a file.
async fn read_types(
    texts: Arc<TextOpener>,
    file: PartitionedFile,
    mut types: CsvFileTypes,
) -> Result<CsvFileTypes> {
    let mut batches = texts.open(file)?.await?;
    while !types.is_done()
        && let Some(batch) = batches.try_next().await?
    {
        types.read(as_string_array(batch.column(0))?)?;
    }
    types.finish()?;
    Ok(types)
}

#[async_trait::async_trait]
impl ReadFormat for CsvReadFormat {
    fn reads_as(&self, other: &dyn ReadFormat) -> bool {
        let Self { options, reader } = self;
        (other as &dyn Any)
            .downcast_ref::<Self>()
            .is_some_and(|other| *options == other.options && *reader == other.reader)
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
        let mut schema = self.csv_reader()?.infer()?;
        let mut objects = vec![];
        let mut has_names = false;
        for group in files {
            let texts = TextRowsSource::open_texts(
                &self.reader,
                ctx.config().batch_size(),
                compression.into(),
                Arc::clone(&group.store),
            )?;
            let texts = Arc::new(texts);
            for object in &group.objects {
                if !has_names {
                    let file = PartitionedFile::from(object.clone());
                    let mut batches = texts.open(file)?.await?;
                    while !has_names && let Some(batch) = batches.try_next().await? {
                        has_names = schema.read_names(as_string_array(batch.column(0))?)?;
                    }
                }
                objects.push((Arc::clone(&texts), object));
            }
        }
        let schema = Arc::new(schema);
        if !self.options.infer_schema {
            return Ok(Arc::new(Schema::new(schema.finish(&[])?)));
        }
        let mut types = vec![];
        if let Some(mut limit) = self.options.schema_infer_max_records {
            for (texts, object) in objects {
                let file = PartitionedFile::from(object.clone());
                let read = read_types(texts, file, schema.types_of(true, limit)).await?;
                limit = read.limit();
                types.push(read);
            }
        } else {
            let mut pieces = vec![];
            for (texts, object) in objects {
                for piece in self.pieces(object, compression)? {
                    pieces.push((Arc::clone(&texts), piece));
                }
            }
            let schema = &schema;
            let tasks = pieces.into_iter().map(|(texts, piece)| {
                let from_start = piece.range.as_ref().is_none_or(|range| range.start == 0);
                let types = schema.types_of(from_start, usize::MAX);
                let task = SpawnedTask::spawn(read_types(texts, piece, types));
                async move {
                    let types = task.join_unwind().await;
                    types.map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))?
                }
            });
            types = stream::iter(tasks)
                .buffered(ctx.config().target_partitions().max(1))
                .try_collect()
                .await?;
        }
        Ok(Arc::new(Schema::new(schema.finish(&types)?)))
    }

    async fn infer_names(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut names = self.clone();
        names.options.infer_schema = false;
        names.infer_schema(ctx, files, compression).await
    }

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let fields = input.schema.file_schema().fields();
        let all_strings = fields.iter().all(|f| f.data_type() == &DataType::Utf8);
        let corrupt_record = self.options.column_name_of_corrupt_record.as_deref();
        let corrupt_record = corrupt_record.unwrap_or("_corrupt_record");
        // The fast reader knows strings alone, and keeps `\r\n` in quoted values.
        let needs_rows = !all_strings
            || self.options.multi_line
            || fields.iter().any(|f| f.name() == corrupt_record);
        let options = match needs_rows {
            true => None,
            false => self.options.clone().into_table_options()?,
        };
        let source: Arc<dyn FileSource> = match options {
            Some(mut options) => {
                options.compression = input.compression;
                Arc::new(CsvSource::new(input.schema).with_csv_options(options))
            }
            None => Arc::new(TextRowsSource::try_new(
                input.schema,
                Arc::clone(&self.reader),
            )?),
        };

        let config = FileScanConfigBuilder::new(input.object_store_url, source)
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_file_compression_type(FileCompressionType::from(input.compression))
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, RecordBatch};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Int32Type};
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
            assert_eq!(batch.column(1).data_type(), &DataType::Int32, "{options:?}");
            assert_eq!(strings(&batch, 0), [Some("a"), None, None], "{options:?}");
            let numbers: Vec<_> = batch.column(1).as_primitive::<Int32Type>().iter().collect();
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

    #[tokio::test]
    async fn test_csv_names_need_no_types() -> Result<()> {
        let state = SessionContext::new().state();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("data.csv");
        store
            .put(&path, PutPayload::from_static(b"a,b\n1,2\n"))
            .await?;
        let object = store.head(&path).await?;
        let url = ListingTableUrl::parse("memory:///data.csv")?;
        let files = [ListingFileSample {
            url: &url,
            store,
            objects: vec![object],
        }];
        let options = [("header", "true"), ("inferSchema", "true")];
        let format = CsvFormatFactory::read(&state, vec![option_list(&options)])?;
        let compression = CompressionTypeVariant::UNCOMPRESSED;
        for (schema, data_type) in [
            (
                format.infer_names(&state, &files, compression).await?,
                DataType::Utf8,
            ),
            (
                format.infer_schema(&state, &files, compression).await?,
                DataType::Int32,
            ),
        ] {
            let fields = schema.fields().iter();
            let actual = fields.map(|field| (field.name().as_str(), field.data_type()));
            assert!(actual.eq([("a", &data_type), ("b", &data_type)]));
        }
        Ok(())
    }
}
