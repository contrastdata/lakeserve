use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, internal_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use lakeserve_function::scalar::json::JsonFileReader;
use lakeserve_function::scalar::text_files::TextFileReader;

use crate::formats::text::rows::TextRowsSource;
use crate::formats::text::schema::SampledTexts;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::infer_listing_compression;
use crate::options::r#gen::JsonReadOptions;

/// How many rows are read for the names of their columns, whose types are known.
const ROWS_READ_FOR_NAMES: usize = 1000;

#[derive(Debug, Clone)]
pub struct JsonReadFormat {
    pub(super) options: JsonReadOptions,
    pub(super) reader: Arc<TextFileReader>,
}

impl JsonReadFormat {
    fn json_reader(&self) -> Result<&JsonFileReader> {
        match self.reader.as_ref() {
            TextFileReader::Json(reader) => Ok(reader),
            TextFileReader::Csv(_) => internal_err!("JSON files are not read as CSV"),
        }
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

    fn infers_from_all_files(&self) -> bool {
        true
    }

    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let schema = Arc::new(self.json_reader()?.infer()?);
        let limit = self.options.schema_infer_max_records;
        let types = SampledTexts::try_new(ctx, &self.reader, files, compression)?
            .read_types(ctx, limit, |_, limit| schema.types_of(limit))
            .await?;
        Ok(Arc::new(Schema::new(schema.finish(types)?)))
    }

    async fn infer_names(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut names = self.clone();
        (names.options.schema_infer_max_records).get_or_insert(ROWS_READ_FOR_NAMES);
        names.infer_schema(ctx, files, compression).await
    }

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let source = Arc::new(TextRowsSource::try_new(
            input.schema,
            Arc::clone(&self.reader),
        )?);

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
