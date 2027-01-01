// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::borrow::Cow;
use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result};
use lakeserve_common_datafusion::catalog::LakehouseExecutionContext;
use lakeserve_common_datafusion::variant::DEFAULT_VARIANT_INFERENCE_NODE_BUDGET;
use lakeserve_source::datasource::OptionLayer;
use parquet::basic::{Compression, Encoding, GzipLevel, ZstdLevel};
use parquet::file::properties::{
    BloomFilterPosition, EnabledStatistics, WriterProperties, WriterPropertiesBuilder,
};
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};

use crate::operations::CommitBranch;
use crate::operations::write::config::VariantShreddingConfig;
use crate::operations::write::encoding::MAX_PAGE_ROWS;
use crate::options::r#gen::IcebergWriteOptions;
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::write_requirements::WriteRequirements;

/// The zstd level of data files whose table sets no `write.parquet.compression-level`:
/// Iceberg Java's, whose Parquet writer compresses at zstd's default level.
const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// The dictionary page size of data files whose table sets no `write.parquet.dict-size-bytes`:
/// Iceberg Java's. A column chunk whose values repeat across its rows, as clustered text does,
/// keeps its dictionary rather than falling back to plain values partway through.
const DEFAULT_DICTIONARY_PAGE_BYTES: usize = 2 * 1024 * 1024;

const PARQUET_SHRED_VARIANTS: &str = "write.parquet.shred-variants";
const PARQUET_VARIANT_INFERENCE_BUFFER_SIZE: &str = "write.parquet.variant-inference-buffer-size";
const SHRED_VARIANTS_OPTION_KEYS: &[&str] = &["shred-variants", "shred_variants", "shredVariants"];
const VARIANT_INFERENCE_BUFFER_SIZE_OPTION_KEYS: &[&str] = &[
    "variant-inference-buffer-size",
    "variant_inference_buffer_size",
    "variantInferenceBufferSize",
];

#[derive(Debug, Clone, Copy, Default)]
pub struct VariantShreddingOptionPresence {
    shred_variants: bool,
    variant_inference_buffer_size: bool,
}

/// Per-write overrides for the table's Parquet defaults. The plan carries
/// column choices or a request to sample on the writer, never sample rows.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SampledEncoding {
    pub(crate) uncompressed: Vec<String>,
    pub(crate) plain: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) fast_zstd: Vec<String>,
    /// A small single-writer append can run the trial where it writes the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deferred_rows: Option<usize>,
}

/// Options for the Iceberg writer execution plan.
/// This is a subset of `IcebergWriteOptions` containing only the fields used
/// during physical writing. It derives serde for use in the physical plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergWriterExecOptions {
    /// Buffered jobs validate the original writer's complete output even when
    /// the job is staged independently and its plan is decoded on a worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buffered_writer_id: Option<uuid::Uuid>,
    /// The distribution and ordering the writer requires, as the planner chose them.
    #[serde(default)]
    pub requirements: WriteRequirements,
    pub distribution_mode: Option<String>,
    pub fanout_enabled: Option<bool>,
    /// Maximum number of partition files kept open by one writer, defaulting to 32.
    #[serde(default = "default_fanout_max_open_files")]
    pub fanout_max_open_files: usize,
    pub target_file_size_bytes: Option<u64>,
    pub compression_codec: Option<String>,
    pub compression_level: Option<String>,
    /// None leaves compression decisions to individual files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampled_encoding: Option<SampledEncoding>,
    pub merge_schema: bool,
    pub overwrite_schema: bool,
    /// Whether the input's new columns and type changes evolve the table schema, as
    /// MERGE WITH SCHEMA EVOLUTION asks.
    #[serde(default)]
    pub evolve_schema: bool,
    /// The branch the write's snapshot is committed to.
    #[serde(default, skip_serializing_if = "CommitBranch::is_default")]
    pub branch: CommitBranch,
    pub write_data_path: Option<String>,
    pub write_folder_storage_path: Option<String>,
    pub table_properties: Vec<(String, String)>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub shred_variants: bool,
    pub shred_variants_explicit: bool,
    pub variant_inference_buffer_size: usize,
    pub variant_inference_buffer_size_explicit: bool,
    pub target_file_size: u64,
    /// Whether the writer sketches the rows it writes for the statistics of the snapshot its
    /// write commits, and how.
    #[serde(default)]
    pub statistics: Option<WriteStatisticsOptions>,
    /// The coordinator's text index setting, carried to writers with the physical plan.
    #[serde(default)]
    pub text_indexes: bool,
    /// Whether the input carries the row lineage columns of the rows it rewrites, which a
    /// format version 3 table keeps: `rewrite_data_files` moves rows without changing them.
    #[serde(default)]
    pub rewrite_lineage: bool,
    /// The most rows the write writes, when its planner knows: `rewrite_data_files` writes no
    /// more than the files it rewrites hold.
    #[serde(default)]
    pub max_rows: Option<u64>,
    /// The rows of the batches the write's input makes, when its rows are too wide for batches
    /// of the session's batch size: `rewrite_data_files` of rows of long strings.
    #[serde(default)]
    pub batch_rows: Option<usize>,
    /// Target rows for the range exchange alone. Leave the sort's output
    /// batches large enough for per-file Parquet encoding decisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_batch_rows: Option<usize>,
    /// Whether the write's input runs in half of the query's memory, leaving the writer the
    /// rest: `rewrite_data_files`, whose sort would otherwise hold all of it as it merges.
    #[serde(default)]
    pub share_memory_with_input: bool,
}

/// How a writer sketches the rows it writes for the statistics of the snapshot its write
/// commits: as all the snapshot's rows if `replace`, or as rows added to those of its parent,
/// counting the frequencies of every `stride`-th value if given, and the combinations of the
/// values of `groups` of columns, by their field IDs ascending, which the table's statistics
/// count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteStatisticsOptions {
    pub replace: bool,
    pub stride: Option<u64>,
    #[serde(default)]
    pub groups: Vec<Vec<i32>>,
}

fn default_fanout_max_open_files() -> usize {
    32
}

impl Default for IcebergWriterExecOptions {
    fn default() -> Self {
        Self {
            buffered_writer_id: None,
            requirements: WriteRequirements::default(),
            distribution_mode: None,
            fanout_enabled: None,
            fanout_max_open_files: default_fanout_max_open_files(),
            target_file_size_bytes: None,
            compression_codec: None,
            compression_level: None,
            sampled_encoding: None,
            merge_schema: false,
            overwrite_schema: false,
            evolve_schema: false,
            branch: CommitBranch::default(),
            write_data_path: None,
            write_folder_storage_path: None,
            table_properties: vec![],
            lakehouse_table: None,
            shred_variants: false,
            shred_variants_explicit: false,
            variant_inference_buffer_size: 100,
            variant_inference_buffer_size_explicit: false,
            target_file_size: 134_217_728,
            statistics: None,
            text_indexes: false,
            rewrite_lineage: false,
            max_rows: None,
            batch_rows: None,
            range_batch_rows: None,
            share_memory_with_input: false,
        }
    }
}

impl From<IcebergWriteOptions> for IcebergWriterExecOptions {
    fn from(options: IcebergWriteOptions) -> Self {
        Self {
            buffered_writer_id: None,
            requirements: WriteRequirements::default(),
            distribution_mode: options.distribution_mode,
            fanout_enabled: options.fanout_enabled,
            fanout_max_open_files: default_fanout_max_open_files(),
            target_file_size_bytes: options.target_file_size_bytes,
            compression_codec: options.compression_codec,
            compression_level: options.compression_level,
            sampled_encoding: None,
            merge_schema: options.merge_schema,
            overwrite_schema: options.overwrite_schema,
            evolve_schema: false,
            branch: CommitBranch::default(),
            write_data_path: options.write_data_path,
            write_folder_storage_path: options.write_folder_storage_path,
            table_properties: vec![],
            lakehouse_table: None,
            shred_variants: options.shred_variants,
            shred_variants_explicit: false,
            variant_inference_buffer_size: options.variant_inference_buffer_size,
            variant_inference_buffer_size_explicit: false,
            target_file_size: 134_217_728,
            statistics: None,
            text_indexes: false,
            rewrite_lineage: false,
            max_rows: None,
            batch_rows: None,
            range_batch_rows: None,
            share_memory_with_input: false,
        }
    }
}

impl IcebergWriterExecOptions {
    pub(crate) fn for_session(
        session: &dyn datafusion::catalog::Session,
        options: IcebergWriteOptions,
        presence: VariantShreddingOptionPresence,
    ) -> Self {
        let mut writer = Self::from(options);
        writer.apply_variant_shredding_option_presence(presence);
        writer.text_indexes =
            crate::cache::IcebergMetadataCache::text_indexes_enabled(session.config());
        writer
    }

    /// Use the pinned table properties throughout planning and execution. Only
    /// a new table takes its properties from the write itself.
    pub(super) fn properties<'a>(
        &self,
        context: &'a IcebergWriteContext,
    ) -> Cow<'a, HashMap<String, String>> {
        let mut properties = match &context.base_table {
            Some(base) => Cow::Borrowed(&base.properties),
            None => Cow::Owned(self.table_properties.iter().cloned().collect()),
        };
        // Ignore disabled indexes when estimating and writing Parquet pages.
        // Keep the definitions in the table metadata for enabled servers.
        if !self.text_indexes
            && properties
                .keys()
                .any(|key| crate::equality_index::index_property(key))
        {
            properties
                .to_mut()
                .retain(|key, _| !crate::equality_index::index_property(key));
        }
        properties
    }

    pub fn target_file_size(&self, properties: &HashMap<String, String>) -> Result<u64> {
        let size = if let Some(size) = self.target_file_size_bytes {
            size
        } else if let Some(value) = properties.get(lakeserve_maintenance::TARGET_FILE_SIZE) {
            value.parse::<u64>().map_err(|_| {
                DataFusionError::Plan(format!(
                    "Invalid Iceberg write.target-file-size-bytes: {value}"
                ))
            })?
        } else if self.text_indexes
            && crate::equality_index::configured_columns(properties)
                .next()
                .is_some()
        {
            // The writer has already removed stale declarations from its layout.
            crate::equality_index::INDEXED_TARGET_FILE_SIZE
        } else {
            512 << 20
        };
        if size == 0 {
            return datafusion_common::plan_err!("Iceberg target file size must be positive");
        }
        Ok(size)
    }

    /// The size at which a position delete file is closed (`write.delete.target-file-size-bytes`).
    pub fn delete_target_file_size(&self, properties: &HashMap<String, String>) -> Result<u64> {
        const PROPERTY: &str = "write.delete.target-file-size-bytes";
        let size = match properties.get(PROPERTY) {
            Some(value) => value.parse::<u64>().map_err(|_| {
                DataFusionError::Plan(format!("Invalid Iceberg {PROPERTY}: {value}"))
            })?,
            None => 64 * 1024 * 1024,
        };
        if size == 0 {
            return datafusion_common::plan_err!("Iceberg {PROPERTY} must be positive");
        }
        Ok(size)
    }

    /// The Parquet compression codec of the data files.
    pub fn compression_codec<'a>(&'a self, properties: &'a HashMap<String, String>) -> &'a str {
        self.compression_codec
            .as_deref()
            .or_else(|| {
                properties
                    .get("write.parquet.compression-codec")
                    .map(String::as_str)
            })
            .unwrap_or("zstd")
    }

    /// The explicit write or table level. Only an implicit default may be tuned.
    pub(super) fn compression_level<'a>(
        &'a self,
        properties: &'a HashMap<String, String>,
    ) -> Option<&'a str> {
        self.compression_level.as_deref().or_else(|| {
            properties
                .get("write.parquet.compression-level")
                .map(String::as_str)
        })
    }

    /// The Parquet writer properties of the table's data files, with Bloom filters for the
    /// columns the table names and for `default_columns` ([`default_bloom_filter_columns`]).
    pub fn parquet_properties(
        &self,
        properties: &HashMap<String, String>,
        default_bloom_filter_columns: &[String],
    ) -> Result<WriterProperties> {
        let codec = self.compression_codec(properties);
        let level = self.compression_level(properties);
        let invalid = |error: String| {
            DataFusionError::Plan(format!(
                "Invalid Iceberg Parquet compression {codec}: {error}"
            ))
        };
        let compression = match codec.to_ascii_lowercase().as_str() {
            "uncompressed" | "none" => Compression::UNCOMPRESSED,
            "snappy" => Compression::SNAPPY,
            "lz4" | "lz4_raw" => Compression::LZ4_RAW,
            "zstd" => Compression::ZSTD(match level {
                Some(level) => ZstdLevel::try_new(
                    level
                        .parse()
                        .map_err(|error: std::num::ParseIntError| invalid(error.to_string()))?,
                )
                .map_err(|error| invalid(error.to_string()))?,
                None => ZstdLevel::try_new(DEFAULT_ZSTD_LEVEL)
                    .map_err(|error| invalid(error.to_string()))?,
            }),
            "gzip" => Compression::GZIP(match level {
                Some(level) => GzipLevel::try_new(
                    level
                        .parse()
                        .map_err(|error: std::num::ParseIntError| invalid(error.to_string()))?,
                )
                .map_err(|error| invalid(error.to_string()))?,
                None => GzipLevel::default(),
            }),
            _ => {
                return datafusion_common::plan_err!(
                    "Unsupported Iceberg Parquet compression codec: {codec}"
                );
            }
        };
        let positive = |key: &str, default: usize| -> Result<usize> {
            let value = properties
                .get(key)
                .map(|value| parse_usize_property(key, value))
                .transpose()?
                .unwrap_or(default);
            if value == 0 {
                return datafusion_common::plan_err!("Iceberg {key} must be positive");
            }
            Ok(value)
        };
        // Sparse hits still read whole data pages in projected columns. The
        // writer lengthens the pages of narrow ones (`narrow_column_pages`).
        // Keep dictionary sizing independent: repeated dimensions can share
        // one dictionary across many such pages.
        let (page_bytes, page_rows) = if crate::equality_index::configured_columns(properties)
            .next()
            .is_some()
        {
            (64 * 1024, 1024)
        } else {
            (1024 * 1024, MAX_PAGE_ROWS)
        };
        // Lists and maps take the Parquet spec's level names (`element`, `key_value`), as
        // Iceberg Java writes them.
        // Bloom filters follow the last row group, before the footer, as Iceberg Java's writer
        // places them: a row group's column chunks stay contiguous, so a scan's block reads do
        // not take filters with them, and a file reaches its target size with as much data as a
        // file without filters.
        let builder = WriterProperties::builder()
            .set_bloom_filter_position(BloomFilterPosition::End)
            .set_compression(compression)
            .set_coerce_types(true)
            .set_statistics_truncate_length(None)
            .set_max_row_group_bytes(Some(positive(
                "write.parquet.row-group-size-bytes",
                128 * 1024 * 1024,
            )?))
            .set_data_page_size_limit(positive("write.parquet.page-size-bytes", page_bytes)?)
            .set_data_page_row_count_limit(positive("write.parquet.page-row-limit", page_rows)?)
            .set_dictionary_page_size_limit(positive(
                "write.parquet.dict-size-bytes",
                DEFAULT_DICTIONARY_PAGE_BYTES,
            )?);
        // Plain values are what columns fall back to from the dictionary without the delta
        // encodings, which readers before Iceberg 1.10 cannot vectorize.
        let builder = match delta_encoding(properties)? {
            true => builder,
            false => builder.set_encoding(Encoding::PLAIN),
        };
        let builder = column_statistics(builder, properties);
        Ok(bloom_filters(builder, properties, default_bloom_filter_columns)?.build())
    }

    /// The Parquet writer properties of the table's position delete files: those of its data
    /// files, except for what `write.delete.parquet.*` sets, without what the properties say of
    /// single columns.
    pub(crate) fn delete_parquet_properties(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<WriterProperties> {
        const OF_DATA: &str = "write.parquet.";
        const OF_DELETES: &str = "write.delete.parquet.";
        let own = |name: &str| properties.get(&format!("{OF_DELETES}{name}"));
        // A level is one of its codec.
        let other_codec = own("compression-codec").is_some() && own("compression-level").is_none();
        let of_data = properties.iter().filter(|(key, _)| {
            key.strip_prefix(OF_DATA).is_some_and(|name| {
                !name.contains(".column.") && !(other_codec && name == "compression-level")
            })
        });
        let of_deletes = properties.iter().filter_map(|(key, value)| {
            let name = key.strip_prefix(OF_DELETES)?;
            Some((format!("{OF_DATA}{name}"), value.clone()))
        });
        let properties = (of_data.map(|(key, value)| (key.clone(), value.clone())))
            .chain(of_deletes)
            .collect();
        // The options of a write hold what the table sets for its data files too.
        let mut options = self.clone();
        if own("compression-codec").is_some() {
            options.compression_codec = None;
            options.compression_level = None;
        } else if own("compression-level").is_some() {
            options.compression_level = None;
        }
        options.parquet_properties(&properties, &[])
    }

    pub fn variant_shredding_option_presence(
        layers: &[OptionLayer],
    ) -> VariantShreddingOptionPresence {
        let mut presence = VariantShreddingOptionPresence::default();
        for layer in layers {
            match layer {
                OptionLayer::OptionList { items } => {
                    for (key, _) in items {
                        if SHRED_VARIANTS_OPTION_KEYS
                            .iter()
                            .any(|candidate| key.eq_ignore_ascii_case(candidate))
                        {
                            presence.shred_variants = true;
                        }
                        if VARIANT_INFERENCE_BUFFER_SIZE_OPTION_KEYS
                            .iter()
                            .any(|candidate| key.eq_ignore_ascii_case(candidate))
                        {
                            presence.variant_inference_buffer_size = true;
                        }
                    }
                }
                OptionLayer::TablePropertyList { items } => {
                    for (key, _) in items {
                        if key == PARQUET_SHRED_VARIANTS {
                            presence.shred_variants = true;
                        }
                        if key == PARQUET_VARIANT_INFERENCE_BUFFER_SIZE {
                            presence.variant_inference_buffer_size = true;
                        }
                    }
                }
                OptionLayer::TableLocation { .. }
                | OptionLayer::AsOfTimestamp { .. }
                | OptionLayer::AsOfIntegerVersion { .. }
                | OptionLayer::AsOfStringVersion { .. } => {}
            }
        }
        presence
    }

    pub fn apply_variant_shredding_option_presence(
        &mut self,
        presence: VariantShreddingOptionPresence,
    ) {
        self.shred_variants_explicit = presence.shred_variants;
        self.variant_inference_buffer_size_explicit = presence.variant_inference_buffer_size;
    }

    pub fn variant_shredding_config(
        &self,
        table_properties: &HashMap<String, String>,
    ) -> Result<VariantShreddingConfig> {
        let enabled = if self.shred_variants_explicit {
            self.shred_variants
        } else {
            table_properties
                .get(PARQUET_SHRED_VARIANTS)
                .map(|value| parse_bool_property(PARQUET_SHRED_VARIANTS, value))
                .transpose()?
                .unwrap_or(self.shred_variants)
        };

        let inference_buffer_size = if self.variant_inference_buffer_size_explicit {
            self.variant_inference_buffer_size
        } else {
            table_properties
                .get(PARQUET_VARIANT_INFERENCE_BUFFER_SIZE)
                .map(|value| parse_usize_property(PARQUET_VARIANT_INFERENCE_BUFFER_SIZE, value))
                .transpose()?
                .unwrap_or(self.variant_inference_buffer_size)
        };

        Ok(VariantShreddingConfig {
            enabled,
            inference_buffer_size,
            inference_node_budget: DEFAULT_VARIANT_INFERENCE_NODE_BUDGET,
        })
    }
}

/// An optional second trigger for starting another encoder on unordered data.
pub(crate) fn bytes_per_encoder(properties: &HashMap<String, String>) -> Result<Option<usize>> {
    const KEY: &str = "write.parquet.bytes-per-encoder";
    let Some(value) = properties.get(KEY) else {
        return Ok(None);
    };
    let bytes = parse_usize_property(KEY, value)?;
    if bytes == 0 {
        return datafusion_common::plan_err!("Iceberg {KEY} must be positive");
    }
    Ok(Some(bytes))
}

/// Whether narrow columns get longer data pages than `write.parquet.page-row-limit` defaults to
/// for a table with a text index. An explicit limit holds for every column.
pub(crate) fn narrow_column_pages(properties: &HashMap<String, String>) -> bool {
    !properties.contains_key("write.parquet.page-row-limit")
        && crate::equality_index::configured_columns(properties)
            .next()
            .is_some()
}

/// Whether a table's data files leave uncompressed the columns their codec barely shrinks,
/// `write.parquet.adaptive-compression.enabled`.
pub(crate) fn adaptive_compression(properties: &HashMap<String, String>) -> Result<bool> {
    const PROPERTY: &str = "write.parquet.adaptive-compression.enabled";
    properties
        .get(PROPERTY)
        .map_or(Ok(true), |value| parse_bool_property(PROPERTY, value))
}

/// Whether a table's data files may use the delta encodings
/// (`write.parquet.delta-encoding.enabled`).
fn delta_encoding(properties: &HashMap<String, String>) -> Result<bool> {
    const PROPERTY: &str = "write.parquet.delta-encoding.enabled";
    properties
        .get(PROPERTY)
        .map_or(Ok(true), |value| parse_bool_property(PROPERTY, value))
}

fn parse_bool_property(key: &str, value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(DataFusionError::Plan(format!(
            "invalid Iceberg table property {key} value: {value}"
        ))),
    }
}

fn parse_usize_property(key: &str, value: &str) -> Result<usize> {
    value.parse::<usize>().map_err(|_| {
        DataFusionError::Plan(format!(
            "invalid Iceberg table property {key} value: {value}"
        ))
    })
}

/// `builder` without statistics of the columns that the table's properties turn them off for
/// (`write.parquet.stats-enabled.column.<name>`, a dotted path for a field of a struct). A table's
/// manifests have no counts of NULLs and no bounds of such a column either.
fn column_statistics(
    builder: WriterPropertiesBuilder,
    properties: &HashMap<String, String>,
) -> WriterPropertiesBuilder {
    const PREFIX: &str = "write.parquet.stats-enabled.column.";
    (properties.iter())
        .filter_map(|(key, value)| Some((key.strip_prefix(PREFIX)?, value)))
        // As in Iceberg, whatever is not true is false.
        .filter(|(_, value)| !value.trim().eq_ignore_ascii_case("true"))
        .fold(builder, |builder, (column, _)| {
            builder.set_column_statistics_enabled(column_path(column), EnabledStatistics::None)
        })
}

/// The path of the column that a property names, dotted for a field of a struct.
fn column_path(column: &str) -> ColumnPath {
    ColumnPath::new(column.split('.').map(str::to_string).collect())
}

const BLOOM_FILTER_ENABLED_PREFIX: &str = "write.parquet.bloom-filter-enabled.column.";
const BLOOM_FILTER_DEFAULT: &str = "write.parquet.bloom-filter-enabled.default";
const BLOOM_FILTER_FPP_PREFIX: &str = "write.parquet.bloom-filter-fpp.column.";
const BLOOM_FILTER_NDV_PREFIX: &str = "write.parquet.bloom-filter-ndv.column.";
const BLOOM_FILTER_MAX_BYTES: &str = "write.parquet.bloom-filter-max-bytes";
const DEFAULT_BLOOM_FILTER_FPP: f64 = 0.01;
const DEFAULT_BLOOM_FILTER_MAX_BYTES: usize = 1 << 20;
/// The most columns that get Bloom filters by default. A writer holds a filter of up to
/// `write.parquet.bloom-filter-max-bytes` per column for each file it has open, so a wide table
/// would otherwise take that much memory per column; the first columns are kept, as Iceberg keeps
/// the metrics of a wide table's first columns.
const MAX_DEFAULT_BLOOM_FILTER_COLUMNS: usize = 32;

/// The columns whose data files get Bloom filters without the table naming them:
/// unless `write.parquet.bloom-filter-enabled.default` is false, the first
/// [`MAX_DEFAULT_BLOOM_FILTER_COLUMNS`] top-level columns of the types that point lookups filter
/// on by equality (integers, strings, UUIDs and binaries), other than those the table already
/// prunes on without one. Skip the leading sort column, identity partition sources
/// and columns covered by a file-local text index. A column that
/// `write.parquet.bloom-filter-enabled.column.<name>` names keeps the table's setting.
///
/// With enough history, an opted-in table filters only its recurring eligible lookup columns.
/// A new workload, or a history containing only dropped or ineligible fields, uses schema order.
///
/// Floating point, boolean, decimal and temporal columns are left out: equality cannot use a
/// filter of a float column, booleans have two values, and decimals and times are mostly filtered
/// by range. A filter shrinks to its row group's distinct values when it is written, so a column of
/// few values costs little; one of many costs up to the maximum, about 1.2 bytes per value.
pub(crate) fn default_bloom_filter_columns(
    properties: &HashMap<String, String>,
    schema: &crate::spec::Schema,
    order: &crate::spec::SortOrder,
    partition: Option<&crate::spec::PartitionSpec>,
    preferred: &[i32],
) -> Result<Vec<String>> {
    use crate::spec::{PrimitiveType, Transform, Type};
    let enabled = properties
        .get(BLOOM_FILTER_DEFAULT)
        .map_or(Ok(true), |value| {
            parse_bool_property(BLOOM_FILTER_DEFAULT, value)
        })?;
    if !enabled {
        return Ok(vec![]);
    }
    let leading = order
        .fields
        .first()
        .filter(|field| field.transform.preserves_order())
        .map(|field| field.source_id);
    let constant = partition
        .map(|spec| {
            spec.fields()
                .iter()
                .filter(|field| field.transform == Transform::Identity)
                .map(|field| field.source_id)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let indexed = crate::equality_index::configured_columns(properties)
        .map(|(_, name)| name)
        .collect::<Vec<_>>();
    let eligible = schema
        .fields()
        .iter()
        .filter(|field| Some(field.id) != leading && !constant.contains(&field.id))
        .filter(|field| !indexed.contains(&field.name.as_str()))
        .filter(|field| {
            matches!(
                field.field_type.as_ref(),
                Type::Primitive(
                    PrimitiveType::Int
                        | PrimitiveType::Long
                        | PrimitiveType::String
                        | PrimitiveType::Uuid
                        | PrimitiveType::Fixed(_)
                        | PrimitiveType::Binary
                )
            )
        })
        .filter(|field| {
            !properties.contains_key(&format!("{BLOOM_FILTER_ENABLED_PREFIX}{}", field.name))
        });
    if !preferred.is_empty() {
        let fields: HashMap<_, _> = eligible.clone().map(|field| (field.id, field)).collect();
        let learned: Vec<_> = preferred
            .iter()
            .filter_map(|id| fields.get(id))
            .take(MAX_DEFAULT_BLOOM_FILTER_COLUMNS)
            .map(|field| field.name.clone())
            .collect();
        if !learned.is_empty() {
            return Ok(learned);
        }
    }
    Ok(eligible
        .take(MAX_DEFAULT_BLOOM_FILTER_COLUMNS)
        .map(|field| field.name.clone())
        .collect())
}

/// `builder` writing the Bloom filters that the table's properties enable, column by column
/// (`write.parquet.bloom-filter-enabled.column.<name>`, a dotted path for a field of a struct),
/// and those of `default_columns`, with their false positive probabilities. A filter takes at
/// most `write.parquet.bloom-filter-max-bytes`, the size Iceberg Java's writer gives every filter:
/// arrow-rs starts a filter at the size for a distinct count, here the count that the bound holds
/// at the probability or that of `write.parquet.bloom-filter-ndv.column.<name>` if it is less, and folds it down to the values its row group wrote.
fn bloom_filters(
    mut builder: WriterPropertiesBuilder,
    properties: &HashMap<String, String>,
    default_columns: &[String],
) -> Result<WriterPropertiesBuilder> {
    let max_bytes = properties
        .get(BLOOM_FILTER_MAX_BYTES)
        .map(|value| parse_usize_property(BLOOM_FILTER_MAX_BYTES, value))
        .transpose()?
        .unwrap_or(DEFAULT_BLOOM_FILTER_MAX_BYTES);
    let mut columns = properties
        .iter()
        .filter_map(|(key, value)| Some((key.strip_prefix(BLOOM_FILTER_ENABLED_PREFIX)?, value)))
        .filter(|(_, value)| value.trim().eq_ignore_ascii_case("true"))
        .map(|(column, _)| column)
        .chain(default_columns.iter().map(String::as_str))
        .collect::<Vec<_>>();
    columns.sort_unstable();
    columns.dedup();
    for column in columns {
        let fpp_key = format!("{BLOOM_FILTER_FPP_PREFIX}{column}");
        let fpp = match properties.get(&fpp_key) {
            Some(value) => value.trim().parse::<f64>().map_err(|error| {
                DataFusionError::Plan(format!("Invalid Iceberg {fpp_key} {value}: {error}"))
            })?,
            None => DEFAULT_BLOOM_FILTER_FPP,
        };
        if !(fpp > 0.0 && fpp < 1.0) {
            return datafusion_common::plan_err!("Iceberg {fpp_key} must be above 0 and below 1");
        }
        let most = bloom_filter_ndv(max_bytes, fpp);
        let ndv_key = format!("{BLOOM_FILTER_NDV_PREFIX}{column}");
        let ndv = match properties.get(&ndv_key) {
            Some(value) => match value.trim().parse::<u64>() {
                Ok(ndv) if ndv > 0 => ndv.min(most),
                _ => {
                    return datafusion_common::plan_err!(
                        "Iceberg {ndv_key} must be a positive number: {value}"
                    );
                }
            },
            None => most,
        };
        let path = column_path(column);
        builder = builder
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_fpp(path.clone(), fpp)
            .set_column_bloom_filter_max_ndv(path, ndv);
    }
    Ok(builder)
}

/// The distinct values for which arrow-rs sizes a split block Bloom filter of `bytes` bytes at
/// the false positive probability `fpp`: it takes `-8 ndv / ln(1 - fpp^(1/8))` bits.
fn bloom_filter_ndv(bytes: usize, fpp: f64) -> u64 {
    let per_value_bits = -8.0 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    ((bytes as f64 * 8.0 / per_value_bits) as u64).max(1)
}

#[cfg(test)]
mod tests {
    use parquet::schema::types::ColumnPath;

    use super::*;

    #[test]
    fn text_index_file_target_is_only_a_default_for_active_writers() -> Result<()> {
        let mut writer = IcebergWriterExecOptions {
            text_indexes: true,
            ..Default::default()
        };
        let mut properties = HashMap::new();
        assert_eq!(writer.target_file_size(&properties)?, 512 << 20);
        properties.insert("lakeserve.indexes.words".into(), "message".into());
        assert_eq!(writer.target_file_size(&properties)?, 128 << 20);
        writer.text_indexes = false;
        assert_eq!(writer.target_file_size(&properties)?, 512 << 20);
        writer.text_indexes = true;
        let key = lakeserve_maintenance::TARGET_FILE_SIZE;
        properties.insert(key.into(), (256 << 20).to_string());
        assert_eq!(writer.target_file_size(&properties)?, 256 << 20);
        for bad in ["0", "bad"] {
            properties.insert(key.into(), bad.into());
            assert!(writer.target_file_size(&properties).is_err());
        }
        writer.target_file_size_bytes = Some(32 << 20);
        assert_eq!(writer.target_file_size(&properties)?, 32 << 20);
        Ok(())
    }

    #[test]
    fn encoder_byte_threshold_is_opt_in_and_must_be_positive() -> Result<()> {
        let mut props = HashMap::new();
        assert_eq!(bytes_per_encoder(&props)?, None);
        let key = "write.parquet.bytes-per-encoder";
        for value in ["0", "-1", "2MiB", "18446744073709551616"] {
            props.insert(key.to_string(), value.to_string());
            assert!(bytes_per_encoder(&props).is_err());
        }
        props.insert(key.to_string(), "2097152".to_string());
        assert_eq!(bytes_per_encoder(&props)?, Some(2 << 20));
        Ok(())
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn bloom_filters_are_written_for_the_columns_the_table_names() -> Result<()> {
        let properties = HashMap::from([
            (
                format!("{BLOOM_FILTER_ENABLED_PREFIX}id"),
                "true".to_string(),
            ),
            (
                format!("{BLOOM_FILTER_ENABLED_PREFIX}info.a"),
                "true".to_string(),
            ),
            (
                format!("{BLOOM_FILTER_FPP_PREFIX}info.a"),
                "0.05".to_string(),
            ),
            (
                format!("{BLOOM_FILTER_ENABLED_PREFIX}off"),
                "false".to_string(),
            ),
        ]);
        let props = IcebergWriterExecOptions::default().parquet_properties(&properties, &[])?;
        let id = props
            .bloom_filter_properties(&ColumnPath::from("id"))
            .unwrap();
        assert_eq!(id.fpp(), DEFAULT_BLOOM_FILTER_FPP);
        let nested = props
            .bloom_filter_properties(&ColumnPath::new(vec!["info".into(), "a".into()]))
            .unwrap();
        assert_eq!(nested.fpp(), 0.05);
        assert!(
            props
                .bloom_filter_properties(&ColumnPath::from("off"))
                .is_none()
        );
        assert!(
            props
                .bloom_filter_properties(&ColumnPath::from("other"))
                .is_none()
        );
        let invalid = HashMap::from([
            (
                format!("{BLOOM_FILTER_ENABLED_PREFIX}id"),
                "true".to_string(),
            ),
            (format!("{BLOOM_FILTER_FPP_PREFIX}id"), "1.5".to_string()),
        ]);
        assert!(
            IcebergWriterExecOptions::default()
                .parquet_properties(&invalid, &[])
                .is_err()
        );
        Ok(())
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn a_bloom_filter_takes_at_most_the_bytes_iceberg_java_gives_it() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let properties = HashMap::from([(
            format!("{BLOOM_FILTER_ENABLED_PREFIX}id"),
            "true".to_string(),
        )]);
        let props = IcebergWriterExecOptions::default()
            .parquet_properties(&properties, &[])
            .unwrap();
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids = Int64Array::from_iter_values((0..100_000).map(|i| i * 7));
        let batch = RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(ids)]).unwrap();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let reader = SerializedFileReader::new_with_options(
            bytes::Bytes::from(bytes),
            parquet::file::serialized_reader::ReadOptionsBuilder::new()
                .with_reader_properties(
                    parquet::file::properties::ReaderProperties::builder()
                        .set_read_bloom_filter(true)
                        .build(),
                )
                .build(),
        )
        .unwrap();
        let chunk = reader.metadata().row_group(0).column(0);
        // The filter's bitset, folded to 100,000 values at 1%, about 120 KB; its header takes a
        // few bytes more.
        let length = chunk.bloom_filter_length().unwrap() as usize;
        assert!(
            (64 << 10..DEFAULT_BLOOM_FILTER_MAX_BYTES).contains(&length),
            "{length} bytes"
        );
        let filter = reader.get_row_group(0).unwrap();
        let filter = filter.get_column_bloom_filter(0).unwrap();
        assert!((0..1000).all(|i| filter.check(&(i * 7_i64))));
        let false_positives = (0..10_000)
            .filter(|i| filter.check(&(i * 7_i64 + 1)))
            .count();
        assert!(
            false_positives < 200,
            "{false_positives} false positives of 10000"
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn bloom_filters_follow_the_last_row_group() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let props = IcebergWriterExecOptions::default()
            .parquet_properties(&HashMap::new(), &["id".to_string()])
            .unwrap();
        let props = WriterProperties::into_builder(props)
            .set_max_row_group_row_count(Some(1000))
            .build();
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids = Int64Array::from_iter_values(0..3000);
        let batch = RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(ids)]).unwrap();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let groups = reader.metadata().row_groups();
        assert_eq!(groups.len(), 3);
        let data_end = groups
            .iter()
            .map(|group| {
                let (start, length) = group.column(0).byte_range();
                start + length
            })
            .max()
            .unwrap();
        for group in groups {
            let offset = group.column(0).bloom_filter_offset().unwrap() as u64;
            assert!(
                offset >= data_end,
                "filter at {offset}, data until {data_end}"
            );
        }
    }

    #[test]
    fn data_files_default_to_iceberg_java_s_codec_and_dictionary_size() -> Result<()> {
        let options = IcebergWriterExecOptions::default();
        let column = ColumnPath::from("c");
        let defaults = options.parquet_properties(&HashMap::new(), &[])?;
        assert_eq!(
            defaults.compression(&column),
            Compression::ZSTD(ZstdLevel::try_new(3)?)
        );
        assert_eq!(defaults.dictionary_page_size_limit(), 2 * 1024 * 1024);
        assert!(defaults.coerce_types());
        let configured = options.parquet_properties(
            &HashMap::from([
                (
                    "write.parquet.compression-level".to_string(),
                    "9".to_string(),
                ),
                (
                    "write.parquet.dict-size-bytes".to_string(),
                    "262144".to_string(),
                ),
            ]),
            &[],
        )?;
        assert_eq!(
            configured.compression(&column),
            Compression::ZSTD(ZstdLevel::try_new(9)?)
        );
        assert_eq!(configured.dictionary_page_size_limit(), 256 * 1024);
        Ok(())
    }

    #[test]
    fn a_table_turns_statistics_off_and_sizes_bloom_filters_by_column() -> Result<()> {
        let of = |properties: &[(&str, &str)]| {
            let properties = (properties.iter())
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            IcebergWriterExecOptions::default()
                .parquet_properties(&properties, &["id".to_string(), "k".to_string()])
        };
        let properties = of(&[
            ("write.parquet.stats-enabled.column.s", "false"),
            ("write.parquet.stats-enabled.column.info.a", "maybe"),
            ("write.parquet.stats-enabled.column.k", "true"),
            ("write.parquet.bloom-filter-ndv.column.id", "100"),
            ("write.parquet.bloom-filter-ndv.column.k", "100000000000"),
        ])?;
        for (column, statistics) in [
            ("s", EnabledStatistics::None),
            ("info.a", EnabledStatistics::None),
            ("k", EnabledStatistics::Page),
            ("id", EnabledStatistics::Page),
        ] {
            assert_eq!(
                properties.statistics_enabled(&column_path(column)),
                statistics,
                "{column}"
            );
        }
        let most = bloom_filter_ndv(DEFAULT_BLOOM_FILTER_MAX_BYTES, DEFAULT_BLOOM_FILTER_FPP);
        for (column, ndv) in [("id", 100), ("k", most)] {
            let filter = properties.bloom_filter_properties(&column_path(column));
            assert_eq!(filter.map(|filter| filter.ndv()), Some(ndv), "{column}");
        }
        for wrong in ["0", "-1", "many"] {
            assert!(of(&[("write.parquet.bloom-filter-ndv.column.id", wrong)]).is_err());
        }
        Ok(())
    }

    #[test]
    fn delete_files_follow_their_own_settings_before_those_of_data_files() -> Result<()> {
        let column = ColumnPath::from("pos");
        let of = |properties: &[(&str, &str)], options: &IcebergWriterExecOptions| {
            let properties = (properties.iter())
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            options.delete_parquet_properties(&properties)
        };
        let mut options = IcebergWriterExecOptions::default();
        let data = [
            ("write.parquet.compression-codec", "zstd"),
            ("write.parquet.compression-level", "19"),
            ("write.parquet.page-row-limit", "300"),
            ("write.parquet.bloom-filter-enabled.column.pos", "true"),
            ("write.parquet.stats-enabled.column.pos", "false"),
            ("lakeserve.indexes.words", "pos"),
        ];
        let inherited = of(&data, &options)?;
        let zstd = Compression::ZSTD(ZstdLevel::try_new(19)?);
        assert_eq!(inherited.compression(&column), zstd);
        assert_eq!(inherited.data_page_row_count_limit(), 300);
        assert_eq!(inherited.data_page_size_limit(), 1024 * 1024);
        assert!(inherited.bloom_filter_properties(&column).is_none());
        assert_eq!(
            inherited.statistics_enabled(&column),
            EnabledStatistics::Page
        );

        let mut own = data.to_vec();
        own.extend([
            ("write.delete.parquet.compression-codec", "gzip"),
            ("write.delete.parquet.row-group-size-bytes", "100000"),
            ("write.delete.parquet.page-size-bytes", "1000"),
            ("write.delete.parquet.page-row-limit", "100"),
            ("write.delete.parquet.dict-size-bytes", "10"),
        ]);
        let deletes = of(&own, &options)?;
        assert_eq!(
            deletes.compression(&column),
            Compression::GZIP(GzipLevel::default())
        );
        assert_eq!(deletes.max_row_group_bytes(), Some(100_000));
        assert_eq!(deletes.data_page_size_limit(), 1000);
        assert_eq!(deletes.data_page_row_count_limit(), 100);
        assert_eq!(deletes.dictionary_page_size_limit(), 10);
        own.push(("write.delete.parquet.compression-level", "4"));
        assert_eq!(
            of(&own, &options)?.compression(&column),
            Compression::GZIP(GzipLevel::try_new(4)?)
        );
        own.push(("write.delete.parquet.page-row-limit", "0"));
        assert!(of(&own, &options).is_err());

        // The options of a write hold the codec of the table's data files.
        options.compression_codec = Some("snappy".to_string());
        options.compression_level = Some("1".to_string());
        let written = of(&data, &options)?;
        assert_eq!(written.compression(&column), Compression::SNAPPY);
        own.pop();
        assert_eq!(
            of(&own, &options)?.compression(&column),
            Compression::GZIP(GzipLevel::try_new(4)?)
        );
        Ok(())
    }

    #[test]
    fn point_lookup_pages_respect_explicit_iceberg_settings() -> Result<()> {
        let options = IcebergWriterExecOptions::default();
        let mut table = HashMap::from([(
            crate::equality_index::COLUMN.to_string(),
            "trace_id".to_string(),
        )]);
        let indexed = options.parquet_properties(&table, &[])?;
        assert_eq!(indexed.data_page_size_limit(), 64 * 1024);
        assert_eq!(indexed.data_page_row_count_limit(), 1024);
        assert!(narrow_column_pages(&table));
        assert_eq!(
            indexed.dictionary_page_size_limit(),
            DEFAULT_DICTIONARY_PAGE_BYTES
        );
        assert_eq!(indexed.max_row_group_bytes(), Some(128 * 1024 * 1024));
        table.insert("write.parquet.page-size-bytes".into(), "262144".into());
        table.insert("write.parquet.page-row-limit".into(), "4096".into());
        table.insert("write.parquet.dict-size-bytes".into(), "131072".into());
        let custom = options.parquet_properties(&table, &[])?;
        assert_eq!(custom.data_page_size_limit(), 262144);
        assert_eq!(custom.data_page_row_count_limit(), 4096);
        assert!(!narrow_column_pages(&table));
        assert_eq!(custom.dictionary_page_size_limit(), 131072);
        let disabled = HashMap::from([(crate::equality_index::COLUMN.to_string(), String::new())]);
        let standard = options.parquet_properties(&disabled, &[])?;
        assert_eq!(standard.data_page_size_limit(), 1024 * 1024);
        assert_eq!(standard.data_page_row_count_limit(), 20_000);
        assert!(!narrow_column_pages(&disabled));
        assert_eq!(
            standard.dictionary_page_size_limit(),
            DEFAULT_DICTIONARY_PAGE_BYTES
        );
        Ok(())
    }

    #[test]
    fn inverted_indexes_keep_dictionaries_across_small_pages() -> Result<()> {
        use crate::equality_index::{INVERTED_COLUMN, TEXT_COLUMN};

        let options = IcebergWriterExecOptions::default();
        for key in [INVERTED_COLUMN, TEXT_COLUMN] {
            let table = HashMap::from([(key.to_string(), "value".to_string())]);
            let settings = options.parquet_properties(&table, &[])?;
            assert_eq!(settings.data_page_size_limit(), 64 * 1024);
            assert_eq!(settings.data_page_row_count_limit(), 1024);
            assert_eq!(
                settings.dictionary_page_size_limit(),
                DEFAULT_DICTIONARY_PAGE_BYTES
            );
        }
        Ok(())
    }

    #[test]
    fn tables_can_turn_the_delta_encodings_off() -> Result<()> {
        let options = IcebergWriterExecOptions::default();
        let column = ColumnPath::from("c");
        let table = |value: &str| {
            HashMap::from([(
                "write.parquet.delta-encoding.enabled".to_string(),
                value.to_string(),
            )])
        };
        assert_eq!(
            options
                .parquet_properties(&HashMap::new(), &[])?
                .encoding(&column),
            None
        );
        assert_eq!(
            options
                .parquet_properties(&table("false"), &[])?
                .encoding(&column),
            Some(Encoding::PLAIN)
        );
        assert!(options.parquet_properties(&table("maybe"), &[]).is_err());
        Ok(())
    }

    #[test]
    fn lookup_columns_get_bloom_filters_by_default() -> Result<()> {
        use std::sync::Arc;

        use crate::spec::{
            NestedField, NullOrder, PartitionSpec, PrimitiveType, Schema, SortDirection, SortField,
            SortOrder, Transform, Type,
        };
        let field = |id, name, ty| Arc::new(NestedField::optional(id, name, Type::Primitive(ty)));
        let schema = Schema::builder()
            .with_fields(vec![
                field(1, "event_time", PrimitiveType::Timestamp),
                field(2, "user_id", PrimitiveType::Long),
                field(3, "session", PrimitiveType::String),
                field(4, "region", PrimitiveType::Int),
                field(5, "amount", PrimitiveType::Double),
                field(
                    6,
                    "price",
                    PrimitiveType::Decimal {
                        precision: 12,
                        scale: 2,
                    },
                ),
                field(7, "flag", PrimitiveType::Boolean),
                field(8, "token", PrimitiveType::Uuid),
                field(9, "named_off", PrimitiveType::String),
                field(10, "named_on", PrimitiveType::Date),
                Arc::new(NestedField::optional(
                    11,
                    "nested",
                    Type::Struct(crate::spec::StructType::new(vec![field(
                        12,
                        "inner",
                        PrimitiveType::Long,
                    )])),
                )),
            ])
            .build()
            .map_err(DataFusionError::Plan)?;
        let sorted_by = |source_id| SortOrder {
            order_id: 1,
            fields: vec![SortField {
                source_id,
                source_ids: vec![],
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }],
        };
        let by_region = PartitionSpec::builder()
            .add_field(4, "region", Transform::Identity)
            .build();
        let mut properties = HashMap::from([
            (
                format!("{BLOOM_FILTER_ENABLED_PREFIX}named_off"),
                "false".to_string(),
            ),
            (
                format!("{BLOOM_FILTER_ENABLED_PREFIX}named_on"),
                "true".to_string(),
            ),
        ]);
        // Not the leading sort column, nor an identity partition's source, nor columns the table
        // names either way, nor floats, booleans, decimals, times or nested fields.
        let columns = default_bloom_filter_columns(
            &properties,
            &schema,
            &sorted_by(2),
            Some(&by_region),
            &[],
        )?;
        assert_eq!(columns, ["session", "token"]);
        let columns = default_bloom_filter_columns(
            &properties,
            &schema,
            &SortOrder::unsorted_order(),
            None,
            &[],
        )?;
        assert_eq!(columns, ["user_id", "session", "region", "token"]);
        let props =
            IcebergWriterExecOptions::default().parquet_properties(&properties, &columns)?;
        for column in ["user_id", "session", "region", "token", "named_on"] {
            let filter = props.bloom_filter_properties(&ColumnPath::from(column));
            assert_eq!(
                filter.map(|f| f.fpp()),
                Some(DEFAULT_BLOOM_FILTER_FPP),
                "{column}"
            );
        }
        for column in ["event_time", "amount", "flag", "named_off"] {
            assert!(
                props
                    .bloom_filter_properties(&ColumnPath::from(column))
                    .is_none(),
                "{column}"
            );
        }
        // An inverted index displaces the automatic filter, even for a
        // preferred lookup field. Explicit Parquet requests still apply.
        let mut indexed = properties.clone();
        indexed.insert("lakeserve.indexes.lookup".into(), "session".into());
        indexed.insert("lakeserve.indexes.by_user".into(), "user_id".into());
        let defaults = |properties: &HashMap<String, String>| {
            default_bloom_filter_columns(
                properties,
                &schema,
                &SortOrder::unsorted_order(),
                None,
                &[2, 3, 4],
            )
        };
        assert_eq!(defaults(&indexed)?, ["region"]);
        indexed.insert(
            format!("{BLOOM_FILTER_ENABLED_PREFIX}session"),
            "true".into(),
        );
        let props = IcebergWriterExecOptions::default()
            .parquet_properties(&indexed, &defaults(&indexed)?)?;
        assert!(
            props
                .bloom_filter_properties(&ColumnPath::from("session"))
                .is_some()
        );
        assert!(
            props
                .bloom_filter_properties(&ColumnPath::from("user_id"))
                .is_none()
        );

        // A table turns the default off, keeping the columns it names.
        properties.insert(BLOOM_FILTER_DEFAULT.to_string(), "false".to_string());
        let columns = default_bloom_filter_columns(
            &properties,
            &schema,
            &SortOrder::unsorted_order(),
            None,
            &[],
        )?;
        assert!(columns.is_empty());
        let props =
            IcebergWriterExecOptions::default().parquet_properties(&properties, &columns)?;
        assert!(
            props
                .bloom_filter_properties(&ColumnPath::from("user_id"))
                .is_none()
        );
        assert!(
            props
                .bloom_filter_properties(&ColumnPath::from("named_on"))
                .is_some()
        );
        properties.insert(BLOOM_FILTER_DEFAULT.to_string(), "maybe".to_string());
        assert!(
            default_bloom_filter_columns(
                &properties,
                &schema,
                &SortOrder::unsorted_order(),
                None,
                &[]
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn bloom_filters_by_default_cover_the_first_columns_of_a_wide_table() -> Result<()> {
        use std::sync::Arc;

        use crate::spec::{NestedField, PrimitiveType, Schema, SortOrder, Type};
        let schema = Schema::builder()
            .with_fields(
                (1..=40)
                    .map(|id| {
                        Arc::new(NestedField::optional(
                            id,
                            format!("c{id}"),
                            Type::Primitive(PrimitiveType::Long),
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .build()
            .map_err(DataFusionError::Plan)?;
        let columns = default_bloom_filter_columns(
            &HashMap::new(),
            &schema,
            &SortOrder::unsorted_order(),
            None,
            &[],
        )?;
        let learned = default_bloom_filter_columns(
            &HashMap::from([(format!("{BLOOM_FILTER_ENABLED_PREFIX}c40"), "false".into())]),
            &schema,
            &SortOrder::unsorted_order(),
            None,
            &[40, 999, 39, 35],
        )?;
        assert_eq!(learned, ["c39", "c35"]);
        let expected = (1..=MAX_DEFAULT_BLOOM_FILTER_COLUMNS)
            .map(|id| format!("c{id}"))
            .collect::<Vec<_>>();
        assert_eq!(columns, expected);
        Ok(())
    }
}
