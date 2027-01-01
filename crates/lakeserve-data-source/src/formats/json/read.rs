use std::any::Any;
use std::io::{BufReader, Read};
use std::sync::Arc;

use bytes::Buf;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::json::reader::{ValueIter, infer_json_schema_from_iterator};
use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::JsonSource;
use datafusion_common::cast::as_string_array;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::file_stream::FileOpener;
use datafusion_datasource_json::utils::JsonArrayToNdjsonReader;
use futures::TryStreamExt;
use lakeserve_function::scalar::json::JsonFileReader;
use lakeserve_function::scalar::text_files::TextFileReader;
use object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt};

use crate::formats::text::rows::TextRowsSource;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::{
    NanosecondTimestamps, infer_listing_compression, try_merge_normalized,
};
use crate::options::r#gen::JsonReadOptions;

#[derive(Debug, Clone)]
pub struct JsonReadFormat {
    pub(super) options: JsonReadOptions,
    /// Reads the files when they need more than lines of strict JSON.
    pub(super) reader: Arc<TextFileReader>,
}

/// The decompressed bytes of a file.
async fn open(
    store: &dyn ObjectStore,
    object: &ObjectMeta,
    compression: FileCompressionType,
) -> Result<Box<dyn Read + Send>> {
    let result = store.get(&object.location).await?;
    Ok(match result.payload {
        #[cfg(not(target_arch = "wasm32"))]
        GetResultPayload::File(file, _) => compression.convert_read(file)?,
        GetResultPayload::Stream(_) => {
            // Fetching entire file is potentially wasteful but required for stream payloads.
            let data = result.bytes().await?;
            compression.convert_read(data.reader())?
        }
    })
}

impl JsonReadFormat {
    fn json_reader(&self) -> Result<&JsonFileReader> {
        match self.reader.as_ref() {
            TextFileReader::Json(reader) => Ok(reader),
            TextFileReader::Csv(_) => internal_err!("JSON files are not read as CSV"),
        }
    }

    /// The schema of the first texts of the files, as Spark infers it.
    async fn infer_text_schema(
        &self,
        files: &[ListingFileSample<'_>],
        compression: FileCompressionType,
    ) -> Result<SchemaRef> {
        let mut schema = self.json_reader()?.infer()?;
        let mut texts_to_read = self.options.schema_infer_max_records;
        for group in files {
            let batch_size = texts_to_read.clamp(1, 1024);
            let store = Arc::clone(&group.store);
            let opener = TextRowsSource::open_texts(&self.reader, batch_size, compression, store)?;
            for object in &group.objects {
                if texts_to_read == 0 {
                    break;
                }
                let mut batches = opener.open(PartitionedFile::from(object.clone()))?.await?;
                while texts_to_read > 0
                    && let Some(batch) = batches.try_next().await?
                {
                    let texts = as_string_array(batch.column(0))?;
                    for text in texts.iter().flatten().take(texts_to_read) {
                        schema.add(text)?;
                    }
                    texts_to_read = texts_to_read.saturating_sub(batch.num_rows());
                }
            }
        }
        Ok(Arc::new(Schema::new(schema.finish()?)))
    }
}

#[async_trait::async_trait]
impl ReadFormat for JsonReadFormat {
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
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let file_compression_type = FileCompressionType::from(compression);
        if self.json_reader()?.is_needed(&Schema::empty()) {
            return self.infer_text_schema(files, file_compression_type).await;
        }
        let mut schemas: Vec<Schema> = vec![];
        let mut records_to_read = self.options.schema_infer_max_records;
        let newline_delimited = true;

        'outer: for group in files {
            for object in &group.objects {
                if records_to_read == 0 {
                    break 'outer;
                }

                let file = open(group.store.as_ref(), object, file_compression_type).await?;
                let reader = BufReader::new(file);
                let (schema, records_consumed) = if newline_delimited {
                    let iter = ValueIter::new(reader, None);
                    let mut count = 0;
                    let schema = infer_json_schema_from_iterator(iter.take_while(|_| {
                        let should_take = count < records_to_read;
                        if should_take {
                            count += 1;
                        }
                        should_take
                    }))?;
                    (schema, count)
                } else {
                    infer_schema_from_json_array(reader, records_to_read)?
                };

                schemas.push(schema);
                records_to_read = records_to_read.saturating_sub(records_consumed);
            }
        }

        // Spark's JSON reader behaves like its CSV reader: with `inferTimestamp`
        // it infers a timestamp from a string and truncates to microseconds.
        // Nothing observable depends on this today, because `arrow-json` never
        // infers a timestamp from a string, so this path cannot produce one; the
        // policy is stated so that the day it can, it matches Spark rather than
        // inheriting Parquet's.
        let schema = try_merge_normalized(schemas, NanosecondTimestamps::WidenToMicrosecond)?;
        let schema = if self.options.drop_field_if_all_null {
            drop_all_null_fields(schema)
        } else {
            schema
        };
        Ok(Arc::new(schema))
    }

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        options.compression = input.compression;

        let source: Arc<dyn FileSource> =
            match self.json_reader()?.is_needed(input.schema.file_schema()) {
                true => Arc::new(TextRowsSource::try_new(
                    input.schema,
                    Arc::clone(&self.reader),
                )?),
                false => Arc::new(
                    JsonSource::new(input.schema).with_newline_delimited(options.newline_delimited),
                ),
            };

        let config = FileScanConfigBuilder::new(input.object_store_url, source)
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

/// Removes fields whose inferred JSON type contains no concrete value.
fn drop_all_null_fields(schema: Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .filter_map(|field| canonicalize_inferred_field(field))
        .collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Canonicalizes one field using Spark's `dropFieldIfAllNull` behavior.
fn canonicalize_inferred_field(field: &Field) -> Option<Field> {
    let data_type = match field.data_type() {
        DataType::Null => return None,
        DataType::List(element) => {
            let element = canonicalize_inferred_field(element)?;
            DataType::List(Arc::new(element))
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .filter_map(|field| canonicalize_inferred_field(field))
                .collect::<Vec<_>>();
            if fields.is_empty() {
                return None;
            }
            DataType::Struct(fields.into())
        }
        data_type => data_type.clone(),
    };
    Some(
        Field::new(field.name(), data_type, field.is_nullable())
            .with_metadata(field.metadata().clone()),
    )
}

/// A tuple of (Schema, records_consumed) where records_consumed is the number of records that were
/// processed for schema inference.
fn infer_schema_from_json_array<R: std::io::Read>(
    reader: R,
    max_records: usize,
) -> Result<(Schema, usize)> {
    let ndjson_reader = JsonArrayToNdjsonReader::new(reader);
    let iter = ValueIter::new(ndjson_reader, None);
    let mut count = 0;
    let schema = infer_json_schema_from_iterator(iter.take_while(|_| {
        let should_take = count < max_records;
        if should_take {
            count += 1;
        }
        should_take
    }))?;
    Ok((schema, count))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::prelude::SessionContext;
    use datafusion_common::Result;
    use datafusion_common::parsers::CompressionTypeVariant;
    use datafusion_datasource::ListingTableUrl;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use crate::formats::json::JsonFormatFactory;
    use crate::listing::source::{FormatFactory, ListingFileSample, ReadFormat};
    use crate::options::option_list;

    /// As in Spark 4.1, the extension of a file gives its compression, whatever `compression`
    /// says.
    #[tokio::test]
    async fn test_json_compression_is_that_of_the_extension() -> Result<()> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (name, expected) in [
            ("data.json", CompressionTypeVariant::UNCOMPRESSED),
            ("data.json.gz", CompressionTypeVariant::GZIP),
        ] {
            let path = Path::from(name);
            store.put(&path, PutPayload::from_static(b"{}\n")).await?;
            let object = store.head(&path).await?;
            let url = ListingTableUrl::parse(format!("memory:///{name}"))?;
            for options in [
                &[][..],
                &[("compression", "none")][..],
                &[("compression", "gzip")][..],
            ] {
                let format = JsonFormatFactory::read(&state, vec![option_list(options)])?;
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
}
