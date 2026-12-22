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

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
pub use lakeserve_common_datafusion::variant::VariantShreddingConfig;
use parquet::file::properties::WriterProperties;

use super::metrics::MetricsConfig;
use crate::spec::Schema as IcebergSchema;
use crate::spec::partition::UnboundPartitionSpec;

#[derive(Debug, Clone)]
pub struct WriterConfig {
    pub table_schema: ArrowSchemaRef,
    pub writer_properties: WriterProperties,
    pub target_file_size_bytes: u64,
    pub sort_order_id: Option<i32>,
    /// The leading top-level columns, by name, that the rows of each data file are sorted by,
    /// with whether each sorts descending and places NULLs first: each file's footer declares
    /// them as its `sorting_columns`, by which readers know its rows' order.
    pub sorted_by: Arc<[(String, bool, bool)]>,
    pub iceberg_schema: Arc<IcebergSchema>,
    pub partition_spec: UnboundPartitionSpec,
    pub variant_shredding: VariantShreddingConfig,
    pub metrics: MetricsConfig,
    /// Whether a file stays open for every partition seen, rather than input clustered by
    /// partition closing each partition's file when the next starts.
    pub fanout: bool,
    /// Maximum number of partition files kept open by one writer.
    pub fanout_max_open_files: usize,
    /// Row groups each data file encodes at the same time; with one, a file keeps its rows in
    /// the order they arrive.
    pub encoders: usize,
    /// Optional string and binary bytes per busy encoder, in addition to its row threshold.
    pub bytes_per_encoder: Option<usize>,
    /// Whether each data file writes uncompressed the columns its codec barely shrinks, as its
    /// first batch tells: see `write.parquet.adaptive-compression.enabled`.
    pub adaptive_compression: bool,
    /// The columns that get Bloom filters by default, without the table naming them: a row group
    /// in which one holds so few distinct values that its filter would rule little out is written
    /// without it (see `ArrowParquetWriter::with_default_bloom_filter_columns`).
    pub default_bloom_filter_columns: Arc<[String]>,
    /// The most rows the writer writes, when its input tells: no row group holds more distinct
    /// values, which bounds the Bloom filters a row group starts with.
    pub max_rows: Option<u64>,
}
