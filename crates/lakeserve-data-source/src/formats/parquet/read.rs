use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, Field, Fields, Metadata, Schema, SchemaRef, TimeUnit,
};
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::physical_plan::parquet::Int96Coercer;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::Type as PhysicalType;
use datafusion::parquet::schema::types::SchemaDescriptor;
use datafusion_common::config::TableParquetOptions;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result, plan_err};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use futures::{StreamExt, TryStreamExt};
use lakeserve_common_datafusion::scan::{
    MetadataReads, ParquetPlanning, file_metadata_cache_for, parquet_reader_factory,
    plan_parquet_files, proven_file_ordering,
};
use lakeserve_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;
use object_store::{ObjectMeta, ObjectStore};

use crate::listing::source::{ListingFileMeta, ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::{NanosecondTimestamps, try_merge_normalized};
use crate::options::r#gen::ParquetReadOptions;

#[derive(Debug, Clone)]
pub struct ParquetReadFormat {
    pub(super) options: ParquetReadOptions,
}

fn fail_for_encryption_factory(options: &TableParquetOptions) -> Result<()> {
    if let Some(x) = &options.crypto.factory_id {
        Err(DataFusionError::Configuration(format!(
            "Parquet encryption factory ID is set to '{x}' but parquet encryption is unsupported"
        )))
    } else {
        Ok(())
    }
}

/// Reinterprets top-level `Timestamp(Second, _)` fields that are physically stored as `INT64`
/// back to `Int64`. Parquet has no seconds timestamp logical type: an Arrow writer encodes an
/// Arrow `timestamp[s]` as an unannotated physical `INT64` and preserves the Arrow type only in
/// the `ARROW:schema` hint. Spark ignores that hint and exposes the column as a long, so we match
/// it here rather than widening the hinted seconds to a microsecond timestamp (which would change
/// both the reported type and the values). Genuine INT96 timestamps are unaffected because they
/// are handled by the `coerce_int96` option and are not physically `INT64`.
fn reinterpret_second_timestamps_as_int64(schema: Schema, physical: &Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let physical_type = physical
                .field_with_name(field.name())
                .ok()
                .map(|physical_field| physical_field.data_type());
            match (field.data_type(), physical_type) {
                (DataType::Timestamp(TimeUnit::Second, _), Some(DataType::Int64)) => {
                    field.as_ref().clone().with_data_type(DataType::Int64)
                }
                _ => field.as_ref().clone(),
            }
        })
        .collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Spark reads INT96 as TIMESTAMP whatever the `ARROW:schema` hint says, while `Int96Coercer`
/// coerces an INT96 column to `data_type` only when the hint gives nanoseconds. pyarrow hints the
/// unit of the written values, such as `timestamp[us]`, which would otherwise read as
/// TIMESTAMP_NTZ.
// TODO: Coerce nested INT96 values with such a hint.
fn coerce_hinted_int96_timestamps(
    schema: Schema,
    parquet_schema: &SchemaDescriptor,
    data_type: &DataType,
) -> Schema {
    let int96 = parquet_schema
        .columns()
        .iter()
        .filter(|column| {
            column.physical_type() == PhysicalType::INT96 && column.path().parts().len() == 1
        })
        .map(|column| column.name())
        .collect::<Vec<_>>();
    let fields = schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            DataType::Timestamp(_, None) if int96.contains(&field.name().as_str()) => {
                field.as_ref().clone().with_data_type(data_type.clone())
            }
            _ => field.as_ref().clone(),
        })
        .collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// What a schema inferred from Parquet footers follows from: the read options, the session's
/// time zone and each file, as its store lists it. A file rewritten in place lists another size,
/// modification time or entity tag, as the footer cache that inference reads checks.
#[derive(PartialEq, Eq)]
struct InferredKey {
    hash: u64,
    options: String,
    time_zone: String,
    files: Vec<(String, Vec<ObjectMeta>)>,
}

impl InferredKey {
    fn new(options: &ParquetReadOptions, time_zone: &str, files: &[ListingFileSample<'_>]) -> Self {
        use std::hash::{Hash, Hasher};
        let options = format!("{options:?}");
        let files = files
            .iter()
            .map(|group| (group.url.as_str().to_string(), group.objects.clone()))
            .collect::<Vec<_>>();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        options.hash(&mut hasher);
        time_zone.hash(&mut hasher);
        for (url, objects) in &files {
            url.hash(&mut hasher);
            for object in objects {
                object.location.hash(&mut hasher);
                object.size.hash(&mut hasher);
                object.last_modified.hash(&mut hasher);
                object.e_tag.hash(&mut hasher);
                object.version.hash(&mut hasher);
            }
        }
        Self {
            hash: hasher.finish(),
            options,
            time_zone: time_zone.to_string(),
            files,
        }
    }
}

/// The schemas inferred last, newest last, at most [`INFERRED_SCHEMAS_KEPT`] of them.
#[derive(Default)]
struct InferredSchemas(std::sync::Mutex<std::collections::VecDeque<(InferredKey, SchemaRef)>>);

/// How many inferred schemas the server keeps: enough for the tables that queries read again,
/// each about a footer's schema in size.
const INFERRED_SCHEMAS_KEPT: usize = 64;

impl InferredSchemas {
    fn get(&self, key: &InferredKey) -> Option<SchemaRef> {
        let kept = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        kept.iter()
            .rev()
            .find(|(kept, _)| kept.hash == key.hash && kept == key)
            .map(|(_, schema)| Arc::clone(schema))
    }

    fn put(&self, key: InferredKey, schema: SchemaRef) {
        let mut kept = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        kept.retain(|(kept, _)| kept != &key);
        if kept.len() >= INFERRED_SCHEMAS_KEPT {
            kept.pop_front();
        }
        kept.push_back((key, schema));
    }
}

fn inferred_schemas() -> &'static InferredSchemas {
    static SCHEMAS: std::sync::LazyLock<InferredSchemas> =
        std::sync::LazyLock::new(InferredSchemas::default);
    &SCHEMAS
}

impl ParquetReadFormat {
    async fn infer_schema_uncached(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        options: TableParquetOptions,
    ) -> Result<SchemaRef> {
        let coerce_int96 = options.global.coerce_int96.map(TimeUnit::from);
        let coerce_int96_tz = options
            .global
            .coerce_int96_tz
            .as_ref()
            .map(|tz| Arc::from(tz.as_str()));

        let cache_manager = &ctx.runtime_env().cache_manager;
        let metadata_size_hint = options.global.metadata_size_hint;
        let metadata_fetch_concurrency: usize =
            ctx.config_options().execution.meta_fetch_concurrency.into();

        let objects = files.iter().flat_map(|group| {
            let metadata_cache = file_metadata_cache_for(cache_manager, &group.url.object_store());
            group
                .objects
                .iter()
                .map(move |object| (&group.store, object, Arc::clone(&metadata_cache)))
        });

        let mut schemas: Vec<(object_store::path::Path, Schema)> = futures::stream::iter(objects)
            .map(|(store, object, metadata_cache)| {
                let coerce_int96_tz = coerce_int96_tz.clone();
                let store = MetadataReads::new(Arc::clone(store));
                async move {
                    let reader = DFParquetMetadata::new(&store, object)
                        .with_metadata_size_hint(metadata_size_hint)
                        .with_file_metadata_cache(Some(metadata_cache))
                        .with_coerce_int96(coerce_int96);
                    // Fetch the Parquet footer once and derive both schemas from it.
                    // `fetch_schema()` would read the footer a second time, and with the
                    // file-metadata cache disabled (`file_metadata_cache.type=none`) that read
                    // is not cached.
                    let metadata = reader.fetch_metadata().await?;
                    let file_metadata = metadata.file_metadata();
                    // Arrow-hinted schema: the same as `DFParquetMetadata::fetch_schema`, which
                    // reads the `ARROW:schema` key-value hint and then applies `coerce_int96` to
                    // the INT96-derived columns, so hinted and INT96 columns infer the same
                    // types. INT96 columns coerce to a UTC timestamp, matching the reader's
                    // `coerce_int96_tz`.
                    let schema = parquet_to_arrow_schema(
                        file_metadata.schema_descr(),
                        file_metadata.key_value_metadata(),
                    )?;
                    let schema = coerce_int96
                        .as_ref()
                        .and_then(|time_unit| {
                            Int96Coercer::new(file_metadata.schema_descr(), &schema, time_unit)
                                .with_timezone(coerce_int96_tz.clone())
                                .coerce()
                        })
                        .unwrap_or(schema);
                    // Metadata-free physical schema: no `ARROW:schema` hint, so an Arrow-only
                    // `timestamp[s]` hint over a physical INT64 appears here as INT64. Comparing the
                    // two lets `reinterpret_second_timestamps_as_int64` read such a column as long,
                    // matching Spark.
                    let physical = parquet_to_arrow_schema(file_metadata.schema_descr(), None)?;
                    let schema = match &coerce_int96 {
                        Some(time_unit) => coerce_hinted_int96_timestamps(
                            schema,
                            file_metadata.schema_descr(),
                            &DataType::Timestamp(*time_unit, coerce_int96_tz.clone()),
                        ),
                        None => schema,
                    };
                    let schema = reinterpret_second_timestamps_as_int64(schema, &physical);
                    Ok::<_, DataFusionError>((object.location.clone(), schema))
                }
            })
            .boxed() // Workaround for https://github.com/rust-lang/rust/issues/64552
            // fetch schemas concurrently
            .buffer_unordered(metadata_fetch_concurrency)
            .try_collect()
            .await?;

        // Ensure deterministic ordering for stable schema inference.
        schemas.sort_unstable_by(|(location1, _), (location2, _)| location1.cmp(location2));

        // A directory can carry the same timestamp column with different producer timezone labels
        // (e.g. `timestamp[ms, UTC]` and `timestamp[us, America/New_York]`). Spark maps every
        // adjusted-to-UTC timestamp to a single session-zoned `TimestampType`, so retag the
        // timezone-aware fields that participate in the millisecond widening to the session
        // timezone; otherwise they reach `Schema::try_merge` as unequal Arrow types and fail.
        let session_timezone = ctx
            .config_options()
            .execution
            .time_zone
            .as_ref()
            .map_or("UTC", |tz| tz.as_str());
        normalize_widened_timestamp_timezones(&mut schemas, session_timezone);

        // TODO: Retag inferred microsecond-only adjusted-to-UTC timestamps with Spark's session
        // timezone instead of retaining the producer's `ARROW:schema` timezone identifier. Spark
        // renders such a column in the session zone; Lakeserve currently keeps the producer's
        // label.
        let schemas = schemas.into_iter().map(|(_, schema)| schema);

        let merged = if options.global.skip_metadata {
            try_merge_normalized(schemas.map(clear_metadata), NanosecondTimestamps::Report)
        } else {
            try_merge_normalized(schemas, NanosecondTimestamps::Report)
        }?;

        let merged = if options.global.binary_as_string {
            datafusion::datasource::file_format::parquet::transform_binary_to_string(&merged)
        } else {
            merged
        };

        let merged = if options.global.schema_force_view_types {
            datafusion::datasource::file_format::parquet::transform_schema_to_view(&merged)
        } else {
            merged
        };

        Ok(Arc::new(merged))
    }
}

#[async_trait::async_trait]
impl ReadFormat for ParquetReadFormat {
    fn reads_as(&self, other: &dyn ReadFormat) -> bool {
        let Self { options } = self;
        (other as &dyn Any)
            .downcast_ref::<Self>()
            .is_some_and(|other| *options == other.options)
    }

    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        _files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        Ok(CompressionTypeVariant::UNCOMPRESSED)
    }

    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        _compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let options = self.options.clone().into_table_options()?;
        fail_for_encryption_factory(&options)?;

        // The schema follows from the options, the session's time zone and the files: reuse the
        // one inferred last for the same files, unchanged, rather than convert and merge the
        // schema of every footer again.
        let session_timezone = ctx
            .config_options()
            .execution
            .time_zone
            .as_ref()
            .map_or("UTC", |tz| tz.as_str());
        let inferred_key = InferredKey::new(&self.options, session_timezone, files);
        if let Some(schema) = inferred_schemas().get(&inferred_key) {
            return Ok(schema);
        }
        let schema = self.infer_schema_uncached(ctx, files, options).await?;
        inferred_schemas().put(inferred_key, Arc::clone(&schema));
        Ok(schema)
    }

    async fn infer_file_meta(
        &self,
        ctx: &dyn Session,
        url: &ObjectStoreUrl,
        store: &Arc<dyn ObjectStore>,
        object: &ObjectMeta,
        file_schema: SchemaRef,
        parallel: bool,
    ) -> Result<ListingFileMeta> {
        let metadata_cache = file_metadata_cache_for(&ctx.runtime_env().cache_manager, url);
        let metadata_size_hint = self.options.metadata_size_hint;
        let store = MetadataReads::new(Arc::clone(store));
        let fetch = async move |object: &ObjectMeta| {
            let metadata = DFParquetMetadata::new(&store, object)
                .with_metadata_size_hint(metadata_size_hint)
                .with_file_metadata_cache(Some(metadata_cache))
                .fetch_metadata()
                .await?;
            let statistics =
                DFParquetMetadata::statistics_from_parquet_metadata(&metadata, &file_schema)?;
            let ordering = proven_file_ordering(&metadata, &file_schema)?;
            Ok(ListingFileMeta {
                statistics,
                ordering,
            })
        };
        if !parallel {
            return fetch(object).await;
        }
        // Follow DataFusion ParquetFormat::infer_stats_and_ordering. Dropping
        // the listing stream (e.g. for LIMIT) aborts its outstanding tasks.
        let object = object.clone();
        SpawnedTask::spawn(async move { fetch(&object).await })
            .join_unwind()
            .await
            .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?
    }

    async fn plan_files(
        &self,
        ctx: &dyn Session,
        url: &ObjectStoreUrl,
        file_groups: Vec<FileGroup>,
    ) -> Result<Vec<FileGroup>> {
        let options = self.options.clone().into_table_options()?;
        fail_for_encryption_factory(&options)?;
        plan_parquet_files(
            file_groups,
            &ctx.runtime_env().object_store(url)?,
            &file_metadata_cache_for(&ctx.runtime_env().cache_manager, url),
            options.global.metadata_size_hint,
            ctx.config_options().execution.meta_fetch_concurrency,
            ParquetPlanning::default(),
        )
        .await
    }

    async fn scan(&self, ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let options = self.options.clone().into_table_options()?;
        fail_for_encryption_factory(&options)?;

        let mut source =
            ParquetSource::new(input.schema).with_table_parquet_options(options.clone());

        let store = ctx.runtime_env().object_store(&input.object_store_url)?;
        let reader_factory = parquet_reader_factory(
            ctx.config(),
            &input.object_store_url,
            store,
            &ctx.runtime_env().cache_manager,
        );
        source = source.with_parquet_file_reader_factory(reader_factory);

        if let Some(metadata_size_hint) = options.global.metadata_size_hint {
            source = source.with_metadata_size_hint(metadata_size_hint)
        }

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_expr_adapter(Some(Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {})))
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }

    fn requires_explicit_schema_validation(&self) -> bool {
        true
    }

    fn validate_explicit_schema(&self, schema: &Schema, physical: &Schema) -> Result<()> {
        validate_parquet_schema(schema, physical)
    }

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}

fn validate_parquet_schema(schema: &Schema, physical: &Schema) -> Result<()> {
    for field in schema.fields() {
        if let Ok(physical_field) = physical.field_with_name(field.name()) {
            validate_parquet_field(field.name(), field, physical_field)?;
        }
    }
    Ok(())
}

fn validate_parquet_field(path: &str, requested: &Field, physical: &Field) -> Result<()> {
    match (physical.data_type(), requested.data_type()) {
        (DataType::Struct(physical_fields), DataType::Struct(requested_fields)) => {
            for requested_field in requested_fields {
                if let Some(physical_field) = physical_fields
                    .iter()
                    .find(|field| field.name() == requested_field.name())
                {
                    validate_parquet_field(
                        &format!("{path}.{}", requested_field.name()),
                        requested_field,
                        physical_field,
                    )?;
                }
            }
            Ok(())
        }
        (DataType::List(physical_element), DataType::List(requested_element))
        | (DataType::LargeList(physical_element), DataType::LargeList(requested_element)) => {
            validate_parquet_field(&format!("{path}[]"), requested_element, physical_element)
        }
        (
            DataType::FixedSizeList(physical_element, physical_length),
            DataType::FixedSizeList(requested_element, requested_length),
        ) if physical_length == requested_length => {
            validate_parquet_field(&format!("{path}[]"), requested_element, physical_element)
        }
        (DataType::Map(physical_entries, _), DataType::Map(requested_entries, _)) => {
            validate_parquet_field(path, requested_entries, physical_entries)
        }
        (physical_type, requested_type)
            if parquet_primitive_type_compatible(physical_type, requested_type) =>
        {
            Ok(())
        }
        (physical_type, requested_type) => plan_err!(
            "[FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH] Data type mismatches when reading \
             Parquet column `{path}`. Expected {requested_type}, actual Parquet type {physical_type}."
        ),
    }
}

pub(super) fn parquet_primitive_type_compatible(physical: &DataType, requested: &DataType) -> bool {
    if physical == requested {
        return true;
    }

    match (physical, requested) {
        // Spark's Parquet readers support these lossless numeric widenings.
        (DataType::Int32, DataType::Int64 | DataType::Float64)
        | (DataType::Float32, DataType::Float64)
        | (DataType::UInt8, DataType::Int16)
        | (DataType::UInt16, DataType::Int32)
        | (DataType::UInt32, DataType::Int64) => true,
        (DataType::UInt64, DataType::Decimal128(20, 0)) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32,
            DataType::Decimal128(precision, scale),
        ) => decimal_integer_digits(*precision, *scale) >= 10,
        (DataType::Int64, DataType::Decimal128(precision, scale)) => {
            decimal_integer_digits(*precision, *scale) >= 20
        }
        (
            DataType::Decimal128(physical_precision, physical_scale),
            DataType::Decimal128(requested_precision, requested_scale),
        )
        | (
            DataType::Decimal256(physical_precision, physical_scale),
            DataType::Decimal256(requested_precision, requested_scale),
        ) => decimal_type_compatible(
            *physical_precision,
            *physical_scale,
            *requested_precision,
            *requested_scale,
        ),
        (
            DataType::Decimal128(physical_precision, physical_scale),
            DataType::Decimal256(requested_precision, requested_scale),
        ) => decimal_type_compatible(
            *physical_precision,
            *physical_scale,
            *requested_precision,
            *requested_scale,
        ),
        // INT96 carries no timezone marker, so the explicit schema determines the
        // timestamp family. Spark permits the same reinterpretation for Parquet.
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => true,
        (DataType::Date32, DataType::Timestamp(_, None)) => true,
        (physical, requested) if is_string_type(physical) && is_string_type(requested) => true,
        (physical, requested) if is_binary_type(physical) && is_binary_type(requested) => true,
        _ => false,
    }
}

fn decimal_integer_digits(precision: u8, scale: i8) -> i16 {
    i16::from(precision) - i16::from(scale)
}

fn decimal_type_compatible(
    physical_precision: u8,
    physical_scale: i8,
    requested_precision: u8,
    requested_scale: i8,
) -> bool {
    let scale_increase = i16::from(requested_scale) - i16::from(physical_scale);
    let precision_increase = i16::from(requested_precision) - i16::from(physical_precision);
    scale_increase >= 0 && precision_increase >= scale_increase
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_binary_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

/// Retags producer-specific Arrow timezone labels to the Spark session timezone on timestamp
/// fields that participate in the millisecond widening, so a directory mixing e.g.
/// `timestamp[ms, UTC]` and `timestamp[us, America/New_York]` merges instead of failing at
/// [`Schema::try_merge`].
///
/// Spark maps every timezone-aware (adjusted-to-UTC) timestamp to a single session-zoned
/// `TimestampType`, and Arrow defines relabeling one nonempty timezone to another as
/// metadata-only (the stored instants are identical), so the retag is lossless. A `None` timezone
/// (`TIMESTAMP_NTZ`) is kept so it stays distinct from the aware type. Only fields that appear as
/// timezone-aware milliseconds in at least one file are retagged; a microsecond-only field keeps
/// its producer label (see the TODO at the call site).
fn normalize_widened_timestamp_timezones(
    schemas: &mut [(object_store::path::Path, Schema)],
    session_timezone: &str,
) {
    let widened_timestamp_fields = schemas
        .iter()
        .flat_map(|(_, schema)| schema.fields().iter())
        .filter_map(|field| match field.data_type() {
            DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => Some(field.name().clone()),
            _ => None,
        })
        .collect::<Vec<_>>();

    for (_, schema) in schemas {
        let metadata = schema.metadata().clone();
        let fields = schema
            .fields()
            .iter()
            .map(|field| match field.data_type() {
                DataType::Timestamp(
                    unit @ (TimeUnit::Millisecond | TimeUnit::Microsecond),
                    Some(_),
                ) if widened_timestamp_fields.contains(field.name()) => field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Timestamp(*unit, Some(session_timezone.into()))),
                _ => field.as_ref().clone(),
            })
            .collect::<Vec<_>>();
        *schema = Schema::new_with_metadata(fields, metadata);
    }
}

/// Clears all metadata (Schema level and field level) for a schema.
fn clear_metadata(schema: Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            Arc::new(field.as_ref().clone().with_metadata(Metadata::default())) // clear meta
        })
        .collect::<Fields>();
    Schema::new(fields)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::SessionContext;
    use datafusion_datasource::ListingTableUrl;
    use futures::stream::BoxStream;
    use lakeserve_common_datafusion::scan::ProbeRead;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectStoreExt,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::options::ResolveOptions;

    /// A store that notes of each read whether it is one of metadata.
    #[derive(Debug, Default)]
    struct Recording {
        inner: InMemory,
        probes: Mutex<Vec<bool>>,
    }

    impl std::fmt::Display for Recording {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Recording")
        }
    }

    #[expect(clippy::unwrap_used)]
    #[async_trait::async_trait]
    impl ObjectStore for Recording {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let probe = options.extensions.get::<ProbeRead>().is_some();
            self.probes.lock().unwrap().push(probe);
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// The block cache keeps what these reads fetch where scans, and the workers that ask the
    /// coordinator, look for footers.
    #[expect(clippy::unwrap_used)]
    #[tokio::test]
    async fn planning_reads_footers_as_metadata() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let column = Arc::new(Int64Array::from_iter_values(0..10));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])?;
        let mut writer = ArrowWriter::try_new(vec![], Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        let file = writer.into_inner()?;
        let recording = Arc::new(Recording::default());
        let store: Arc<dyn ObjectStore> = recording.clone();
        // Two files, as the footer that one of the reads takes is not read again.
        let (sampled, planned) = (Path::from("t/a.parquet"), Path::from("t/b.parquet"));
        store.put(&sampled, file.clone().into()).await?;
        store.put(&planned, file.into()).await?;
        let state = SessionContext::new().state();
        let format = ParquetReadFormat {
            options: ParquetReadOptions::resolve(&state, vec![]).map_err(DataFusionError::from)?,
        };
        let url = ListingTableUrl::parse("memory://bucket/t/")?;
        let files = [ListingFileSample {
            url: &url,
            store: Arc::clone(&store),
            objects: vec![store.head(&sampled).await?],
        }];
        let planned = store.head(&planned).await?;
        recording.probes.lock().unwrap().clear();

        let inferred =
            (format.infer_schema(&state, &files, CompressionTypeVariant::UNCOMPRESSED)).await?;
        let after_schema = recording.probes.lock().unwrap().len();
        let meta = (format)
            .infer_file_meta(
                &state,
                &url.object_store(),
                &store,
                &planned,
                inferred,
                false,
            )
            .await?;
        assert_eq!(meta.statistics.num_rows.get_value(), Some(&10));
        let probes = recording.probes.lock().unwrap().clone();
        assert!(
            0 < after_schema && after_schema < probes.len(),
            "{probes:?}"
        );
        assert!(probes.iter().all(|probe| *probe), "{probes:?}");
        Ok(())
    }

    fn timestamp_field(name: &str, unit: TimeUnit, tz: Option<&str>) -> Field {
        Field::new(name, DataType::Timestamp(unit, tz.map(Into::into)), true)
    }

    fn located(name: &str, field: Field) -> (object_store::path::Path, Schema) {
        (
            object_store::path::Path::from(name),
            Schema::new(vec![field]),
        )
    }

    #[test]
    fn retags_aware_fields_participating_in_millisecond_widening() {
        // `ts` is aware microseconds (New York) in one file and aware milliseconds (UTC) in
        // another; both are retagged to the session timezone so the later widening + merge agree.
        let mut schemas = vec![
            located(
                "a",
                timestamp_field("ts", TimeUnit::Microsecond, Some("America/New_York")),
            ),
            located(
                "b",
                timestamp_field("ts", TimeUnit::Millisecond, Some("UTC")),
            ),
        ];
        normalize_widened_timestamp_timezones(&mut schemas, "America/Los_Angeles");
        let tz = Some("America/Los_Angeles".into());
        assert_eq!(
            schemas[0].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
        );
        assert_eq!(
            schemas[1].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, tz)
        );
    }

    #[test]
    fn preserves_timestamp_ntz_even_for_a_widened_field() {
        // `ts` participates in the widening (aware ms in file a) but is TIMESTAMP_NTZ in file b;
        // the `None` timezone must survive so it stays distinct from the aware type.
        let mut schemas = vec![
            located(
                "a",
                timestamp_field("ts", TimeUnit::Millisecond, Some("UTC")),
            ),
            located("b", timestamp_field("ts", TimeUnit::Microsecond, None)),
        ];
        normalize_widened_timestamp_timezones(&mut schemas, "America/Los_Angeles");
        assert_eq!(
            schemas[0].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("America/Los_Angeles".into()))
        );
        assert_eq!(
            schemas[1].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn leaves_microsecond_only_fields_untouched() {
        // No file has this field as aware milliseconds, so each producer label is retained
        // (the pre-existing microsecond-only case, deferred).
        let mut schemas = vec![
            located(
                "a",
                timestamp_field("ts", TimeUnit::Microsecond, Some("UTC")),
            ),
            located(
                "b",
                timestamp_field("ts", TimeUnit::Microsecond, Some("America/New_York")),
            ),
        ];
        normalize_widened_timestamp_timezones(&mut schemas, "America/Los_Angeles");
        assert_eq!(
            schemas[0].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            schemas[1].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("America/New_York".into()))
        );
    }
}
