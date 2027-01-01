use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, not_impl_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use lakeserve_function::scalar::text_files::TextFileReader;

use crate::formats::text::rows::TextRowsSource;
use crate::formats::text::schema::SampledTexts;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::infer_listing_compression;

/// How many rows are read for the names of their columns, whose types are known.
const ROWS_READ_FOR_NAMES: usize = 1000;

/// Reads files whose texts have the names of the columns, such as JSON and XML.
#[derive(Debug, Clone, PartialEq)]
pub struct TextRowsReadFormat {
    pub(crate) reader: Arc<TextFileReader>,
    pub(crate) path_glob_filter: Option<String>,
    /// How many texts are read for the schema, or all of them.
    pub(crate) schema_infer_max_records: Option<usize>,
}

#[async_trait::async_trait]
impl ReadFormat for TextRowsReadFormat {
    fn reads_as(&self, other: &dyn ReadFormat) -> bool {
        (other as &dyn Any).downcast_ref::<Self>() == Some(self)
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
        let limit = self.schema_infer_max_records;
        let texts = SampledTexts::try_new(ctx, &self.reader, files, compression)?;
        let fields = match self.reader.as_ref() {
            TextFileReader::Json(reader) => {
                let schema = Arc::new(reader.infer()?);
                let types = |_, limit| schema.types_of(limit);
                schema.finish(texts.read_types(ctx, limit, types).await?)?
            }
            TextFileReader::Xml(reader) => {
                let schema = Arc::new(reader.infer()?);
                let types = |_, limit| schema.types_of(limit);
                schema.finish(texts.read_types(ctx, limit, types).await?)?
            }
            TextFileReader::Csv(_) => {
                return not_impl_err!("the names of the columns of CSV files in each row");
            }
        };
        Ok(Arc::new(Schema::new(fields)))
    }

    async fn infer_names(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut names = self.clone();
        (names.schema_infer_max_records).get_or_insert(ROWS_READ_FOR_NAMES);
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
        self.path_glob_filter.as_deref()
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
