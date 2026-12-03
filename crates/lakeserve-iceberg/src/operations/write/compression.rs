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

//! Compression of a data file's columns, chosen from the file's first batch.
//!
//! A column keeps its codec where the codec shrinks the column's first batch by at least
//! [`MIN_SAVING`], and is written uncompressed where it does not: delta-encoded integers,
//! dictionary indices and dates shrink by a few percent, which does not repay decompressing
//! them on every read. A file whose first batch has fewer than [`MIN_SAMPLE_ROWS`] rows keeps
//! the codec for every column: the fixed overhead of a page and a file hides what the codec
//! saves on so few values, and a file that small costs little to read either way.
//!
//! A byte array column with a dictionary is measured on its plain values if new values arrive in
//! the first batch fast enough to fill the dictionary within a row group: its row groups then fall
//! back to plain values, which a first batch held in the dictionary does not show. A copy written
//! in key order, whose first batch covers a narrow range of keys and so few distinct values,
//! would otherwise store a text column uncompressed, though its plain values compress; values
//! that are all distinct and random still go uncompressed.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

/// Rows of the first batch the choice compresses, bounding its cost per file.
const SAMPLE_ROWS: usize = 1 << 16;
/// The share of a column's bytes its codec must save to be kept.
const MIN_SAVING: f64 = 0.05;
/// The rows of a first batch below which every column keeps its codec.
const MIN_SAMPLE_ROWS: usize = 4096;

/// `props` with the top-level columns of `sample` that their codec shrinks by less than
/// [`MIN_SAVING`] written uncompressed.
pub(crate) fn column_compressions(
    props: WriterProperties,
    sample: &RecordBatch,
) -> WriterProperties {
    if sample.num_rows() < MIN_SAMPLE_ROWS {
        return props;
    }
    let group_rows = row_group_rows(&props, sample);
    let sample = sample.slice(0, sample.num_rows().min(SAMPLE_ROWS));
    let uncompressed = sample
        .schema()
        .fields()
        .iter()
        .zip(sample.columns())
        .filter(|(field, _)| !field.data_type().is_nested())
        .filter_map(|(field, array)| {
            let path = ColumnPath::new(vec![field.name().clone()]);
            let codec = props.compression(&path);
            if codec == Compression::UNCOMPRESSED {
                return None;
            }
            // The dictionary would fill within a row group: most of its pages hold plain values.
            let plain_values = props.dictionary_enabled(&path)
                && DictionaryGrowth::of(array).is_some_and(|growth| {
                    growth.projected(group_rows)
                        > props.column_dictionary_page_size_limit(&path) as f64
                });
            let column = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Arc::clone(field)])),
                vec![Arc::clone(array)],
            )
            .ok()?;
            let with_codec = |codec| {
                let mut builder = props
                    .clone()
                    .into_builder()
                    .set_column_compression(path.clone(), codec);
                if plain_values {
                    builder = builder.set_column_dictionary_enabled(path.clone(), false);
                }
                written_size(builder.build(), &column)
            };
            let plain = with_codec(Compression::UNCOMPRESSED)?;
            let compressed = with_codec(codec)?;
            (compressed as f64 > plain as f64 * (1.0 - MIN_SAVING)).then_some(path)
        })
        .collect::<Vec<_>>();
    if uncompressed.is_empty() {
        return props;
    }
    uncompressed
        .into_iter()
        .fold(props.into_builder(), |builder, path| {
            builder.set_column_compression(path, Compression::UNCOMPRESSED)
        })
        .build()
}

/// The rows a row group of `props` holds, estimated from the bytes per row of `batch` where a byte
/// limit bounds it; `usize::MAX` if nothing does.
fn row_group_rows(props: &WriterProperties, batch: &RecordBatch) -> usize {
    let by_bytes = props.max_row_group_bytes().map(|bytes| {
        let row_bytes = batch.get_array_memory_size() as f64 / batch.num_rows().max(1) as f64;
        (bytes as f64 / row_bytes.max(1.0)) as usize
    });
    match (props.max_row_group_row_count(), by_bytes) {
        (Some(rows), Some(by_bytes)) => rows.min(by_bytes),
        (rows, by_bytes) => rows.or(by_bytes).unwrap_or(usize::MAX),
    }
}

/// How a byte array column's dictionary grows over a batch: the bytes of its distinct values, and
/// of those that first appear in the batch's second half.
#[derive(Debug, PartialEq)]
struct DictionaryGrowth {
    rows: usize,
    bytes: usize,
    late_rows: usize,
    late_bytes: usize,
}

impl DictionaryGrowth {
    /// The growth of `array`'s dictionary, if `array` is stored as a Parquet byte array.
    fn of(array: &ArrayRef) -> Option<Self> {
        let values: Vec<Option<&[u8]>> = match array.data_type() {
            DataType::Utf8 => array
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(str::as_bytes))
                .collect(),
            DataType::LargeUtf8 => array
                .as_string::<i64>()
                .iter()
                .map(|v| v.map(str::as_bytes))
                .collect(),
            DataType::Utf8View => array
                .as_string_view()
                .iter()
                .map(|v| v.map(str::as_bytes))
                .collect(),
            DataType::Binary => array.as_binary::<i32>().iter().collect(),
            DataType::LargeBinary => array.as_binary::<i64>().iter().collect(),
            DataType::BinaryView => array.as_binary_view().iter().collect(),
            DataType::Dictionary(_, value) => return Self::of(&cast(array, value).ok()?),
            _ => return None,
        };
        let half = values.len() / 2;
        let mut seen = HashSet::new();
        let (mut bytes, mut late_bytes) = (0, 0);
        for (row, value) in values.iter().enumerate() {
            if let Some(value) = value
                && seen.insert(*value)
            {
                // A dictionary page stores each value after its 4-byte length.
                let size = value.len() + 4;
                bytes += size;
                if row >= half {
                    late_bytes += size;
                }
            }
        }
        Some(Self {
            rows: values.len(),
            bytes,
            late_rows: values.len() - half,
            late_bytes,
        })
    }

    /// The dictionary bytes of a row group of `rows` rows, if new values keep arriving at the rate
    /// of the batch's second half.
    fn projected(&self, rows: usize) -> f64 {
        let rate = self.late_bytes as f64 / self.late_rows.max(1) as f64;
        self.bytes as f64 + rate * rows.saturating_sub(self.rows) as f64
    }
}

/// The bytes of a Parquet file of `column` written with `props`.
pub(crate) fn written_size(props: WriterProperties, column: &RecordBatch) -> Option<usize> {
    let mut writer = ArrowWriter::try_new(Vec::new(), column.schema(), Some(props)).ok()?;
    writer.write(column).ok()?;
    Some(writer.into_inner().ok()?.len())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{BinaryArray, DictionaryArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Int32Type};
    use parquet::basic::ZstdLevel;

    use super::*;

    fn hashed_keys(n: u64) -> Int64Array {
        Int64Array::from_iter_values((0..n).map(|i| {
            let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            ((x ^ (x >> 31)) >> 32) as i64
        }))
    }

    fn delta_props(zstd: Compression) -> WriterProperties {
        WriterProperties::builder()
            .set_compression(zstd)
            .set_column_encoding(
                ColumnPath::from("key"),
                parquet::basic::Encoding::DELTA_BINARY_PACKED,
            )
            .set_column_dictionary_enabled(ColumnPath::from("key"), false)
            .set_column_dictionary_enabled(ColumnPath::from("comment"), false)
            .build()
    }

    #[test]
    fn small_samples_keep_their_codec() {
        // A few hundred hashed keys do not compress either, but are too few rows to tell.
        let schema = Schema::new(vec![Field::new("key", DataType::Int64, false)]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(hashed_keys(500))]).unwrap();
        let zstd = Compression::ZSTD(ZstdLevel::try_new(3).unwrap());
        let props = column_compressions(delta_props(zstd), &batch);
        assert_eq!(props.compression(&ColumnPath::from("key")), zstd);
    }

    #[test]
    fn columns_their_codec_barely_shrinks_are_written_uncompressed() {
        // Hashed keys, delta-encoded, do not compress; repetitive text does.
        let keys = hashed_keys(20_000);
        let text = StringArray::from_iter_values(
            (0..20_000).map(|i| format!("carefully final requests {} sleep quickly", i % 97)),
        );
        let schema = Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("comment", DataType::Utf8, false),
        ]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(keys), Arc::new(text)]).unwrap();
        let zstd = Compression::ZSTD(ZstdLevel::try_new(3).unwrap());
        let props = column_compressions(delta_props(zstd), &batch);
        assert_eq!(
            props.compression(&ColumnPath::from("key")),
            Compression::UNCOMPRESSED
        );
        assert_eq!(props.compression(&ColumnPath::from("comment")), zstd);
    }

    fn mix(i: u64) -> u64 {
        let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^ (x >> 31)
    }

    /// `len` incompressible bytes for value `id`.
    fn random_value(id: u64, len: usize) -> Vec<u8> {
        (0..len.div_ceil(8) as u64)
            .flat_map(|word| mix(id * 1000 + word).to_le_bytes())
            .take(len)
            .collect()
    }

    /// `rows` incompressible values of `len` bytes, each block of `block` rows drawing `per_block`
    /// values in a random order; `fresh` blocks draw values no earlier block had.
    fn binary_column(
        rows: u64,
        block: u64,
        per_block: u64,
        fresh: bool,
        len: usize,
    ) -> RecordBatch {
        let values = (0..rows).map(|row| {
            let base = if fresh { row / block * per_block } else { 0 };
            random_value(base + mix(row) % per_block, len)
        });
        let array = BinaryArray::from_iter_values(values);
        let schema = Schema::new(vec![Field::new("v", DataType::Binary, false)]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)]).unwrap()
    }

    fn zstd() -> Compression {
        Compression::ZSTD(ZstdLevel::try_new(3).unwrap())
    }

    /// The share of `batch`'s bytes that `codec` saves, with its dictionary.
    fn saving(batch: &RecordBatch, codec: Compression) -> f64 {
        let size = |codec| {
            written_size(
                WriterProperties::builder().set_compression(codec).build(),
                batch,
            )
            .unwrap() as f64
        };
        1.0 - size(codec) / size(Compression::UNCOMPRESSED)
    }

    #[test]
    fn a_dictionary_that_fills_within_a_row_group_keeps_its_codec() {
        // As in a copy in key order: every 2,000 rows bring 128 new values. The codec saves next
        // to nothing on the first batch, but at that rate the dictionary would fill within a row
        // group, and the plain values after it, which repeat, would be written uncompressed.
        let batch = binary_column(20_000, 2_000, 128, true, 100);
        assert!(saving(&batch, zstd()) < MIN_SAVING);
        let props = WriterProperties::builder().set_compression(zstd()).build();
        let props = column_compressions(props, &batch);
        assert_eq!(props.compression(&ColumnPath::from("v")), zstd());
    }

    #[test]
    fn distinct_incompressible_values_still_go_uncompressed() {
        // Every row a new random value: the dictionary fills within the first batch, and the plain
        // values after it do not compress either.
        let batch = binary_column(20_000, 1, 1, true, 64);
        assert!(saving(&batch, zstd()) < MIN_SAVING);
        let props = WriterProperties::builder().set_compression(zstd()).build();
        let props = column_compressions(props, &batch);
        assert_eq!(
            props.compression(&ColumnPath::from("v")),
            Compression::UNCOMPRESSED
        );
    }

    #[test]
    fn few_distinct_values_still_go_uncompressed() {
        // 32 values in any order: all of them are in the first half, so the dictionary stays small.
        let batch = binary_column(20_000, 20_000, 32, false, 16);
        assert!(saving(&batch, zstd()) < MIN_SAVING);
        let props = WriterProperties::builder().set_compression(zstd()).build();
        let props = column_compressions(props, &batch);
        assert_eq!(
            props.compression(&ColumnPath::from("v")),
            Compression::UNCOMPRESSED
        );
    }

    #[test]
    fn dictionary_growth_counts_distinct_values_and_those_new_in_the_second_half() {
        let text: ArrayRef = Arc::new(StringArray::from(vec![
            Some("ab"),
            Some("c"),
            None,
            Some("ab"),
            Some("dddd"),
            Some("ab"),
        ]));
        let growth = DictionaryGrowth::of(&text).unwrap();
        // "ab" and "c" in the first three rows, "dddd" in the last three; 4 bytes of length each.
        assert_eq!(
            growth,
            DictionaryGrowth {
                rows: 6,
                bytes: 6 + 5 + 8,
                late_rows: 3,
                late_bytes: 8,
            }
        );
        // 8 new bytes every 3 rows.
        assert!((growth.projected(36) - (19.0 + 8.0 * 10.0)).abs() < 1e-9);
        let keys = vec![0, 0, 1, 0, 2, 2]
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            keys.into(),
            Arc::new(StringArray::from(vec!["ab", "c", "dddd"])),
        ));
        assert_eq!(DictionaryGrowth::of(&dictionary).unwrap().bytes, 19);
        assert_eq!(
            DictionaryGrowth::of(&(Arc::new(hashed_keys(4)) as ArrayRef)),
            None
        );
    }
}
