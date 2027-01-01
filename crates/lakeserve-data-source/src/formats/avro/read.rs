use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, plan_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};

use crate::formats::avro::container::Header;
use crate::formats::avro::convert::Matching;
use crate::formats::avro::schema::{AvroSchema, UnionNames};
use crate::formats::avro::source::{AvroReading, AvroSource};
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::options::r#gen::AvroReadOptions;

#[derive(Debug, Clone)]
pub struct AvroReadFormat {
    options: AvroReadOptions,
    reading: AvroReading,
}

impl AvroReadFormat {
    pub(super) fn try_new(options: AvroReadOptions) -> Result<Self> {
        let unions = match options.enable_stable_identifiers_for_union_type {
            true => UnionNames::Type(options.stable_identifier_prefix_for_union_type.clone()),
            false => UnionNames::Position,
        };
        let matching = match options.positional_field_matching {
            true => Matching::Position,
            false => Matching::Name,
        };
        let schema = options.avro_schema.as_deref().map(AvroSchema::parse);
        let reading = AvroReading {
            schema: schema.transpose()?,
            unions,
            matching,
        };
        Ok(Self { options, reading })
    }
}

#[async_trait::async_trait]
impl ReadFormat for AvroReadFormat {
    fn reads_as(&self, other: &dyn ReadFormat) -> bool {
        let Self {
            options,
            reading: _,
        } = self;
        (other as &dyn Any)
            .downcast_ref::<Self>()
            .is_some_and(|other| *options == other.options)
    }

    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        _files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        // The blocks of a file are compressed, not the file.
        Ok(CompressionTypeVariant::UNCOMPRESSED)
    }

    /// The columns of the first file, as Spark takes them.
    async fn infer_schema(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        _compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        if let Some(schema) = &self.reading.schema {
            return Ok(Arc::new(schema.columns(&self.reading.unions)?));
        }
        let objects = files.iter().flat_map(|files| {
            let store = &files.store;
            files.objects.iter().map(move |object| (store, object))
        });
        let Some((store, object)) = objects.into_iter().find(|(_, object)| object.size > 0) else {
            return plan_err!("No Avro files found. They are needed to infer the schema.");
        };
        let (header, _) = Header::fetch(store.as_ref(), object).await?;
        Ok(Arc::new(header.schema.columns(&self.reading.unions)?))
    }

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let source = Arc::new(AvroSource::new(input.schema, self.reading.clone()));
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
