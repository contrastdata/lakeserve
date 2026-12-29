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

//! Compression of a data file's columns, chosen from a sample of its rows.
//!
//! A column keeps its codec where the codec shrinks the sample by at least
//! [`MIN_SAVING`], and is written uncompressed where it does not: delta-encoded integers,
//! dictionary indices and dates shrink by a few percent, which does not repay decompressing
//! them on every read. A sample with fewer than [`MIN_SAMPLE_ROWS`] rows keeps
//! the codec for every column: the fixed overhead of a page and a file hides what the codec
//! saves on so few values, and a file that small costs little to read either way.
//!
//! A byte array column with a dictionary is measured on its plain values. Its first batch shows
//! only the dictionary and its indices, which a codec barely shrinks when the batch holds few
//! distinct values, but the batch does not show whether later rows bring more: a copy written in
//! key order starts each file in a narrow range of keys, and the text of later keys fills the
//! dictionary, after which the row group holds plain values. Plain values that repeat compress
//! and keep the codec; a column of distinct random values goes uncompressed. The indices of a
//! column with few distinct values take a few bits a row, so keeping its codec costs little.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

/// Maximum relative increase in sample size to trade for a faster Zstd level.
const MAX_LEVEL_OVERHEAD: f64 = 0.02;
/// Less than two full Zstd blocks gives a poor estimate of the relative
/// compression of longer runs. Skip the extra trial on such small columns.
const MIN_LEVEL_TRIAL_BYTES: usize = 2 * 128 * 1024;
/// Rows of the first batch the choice compresses, bounding its cost per file.
const SAMPLE_ROWS: usize = 1 << 16;
/// The share of a column's bytes its codec must save to be kept.
const MIN_SAVING: f64 = 0.05;
/// The rows of a first batch below which every column keeps its codec.
pub(crate) const MIN_SAMPLE_ROWS: usize = 4096;

/// `props` with the top-level columns of `sample` that their codec shrinks by less than
/// [`MIN_SAVING`] written uncompressed.
pub(crate) fn column_compressions(
    props: WriterProperties,
    sample: &RecordBatch,
) -> WriterProperties {
    if sample.num_rows() < MIN_SAMPLE_ROWS {
        return props;
    }
    let sample = sample.slice(0, sample.num_rows().min(SAMPLE_ROWS));
    let sample = measure(&props, &sample, false);
    apply_compression(props, &sample.uncompressed, &sample.fast_zstd)
}

/// Arrow's default Zstd level (1).
fn fast_zstd() -> Compression {
    Compression::ZSTD(Default::default())
}

pub(crate) fn apply_compression(
    props: WriterProperties,
    uncompressed: &[String],
    fast: &[String],
) -> WriterProperties {
    if uncompressed.is_empty() && fast.is_empty() {
        return props;
    }
    let mut builder = props.into_builder();
    for (names, codec) in [
        (uncompressed, Compression::UNCOMPRESSED),
        (fast, fast_zstd()),
    ] {
        for name in names {
            builder = builder.set_column_compression(ColumnPath::new(vec![name.clone()]), codec);
        }
    }
    builder.build()
}

#[derive(Default)]
pub(crate) struct Measurement {
    pub uncompressed: Vec<String>,
    pub fast_zstd: Vec<String>,
    /// Available only when the trial covered every column.
    pub bytes: Option<usize>,
}

/// Use the same trials for compression choices and the size estimate.
pub(crate) fn measure(
    props: &WriterProperties,
    sample: &RecordBatch,
    default_level: bool,
) -> Measurement {
    let mut result = Measurement::default();
    let mut bytes = 0;
    let mut measured = 0;
    for (name, choice, size) in trials(props, sample, default_level) {
        measured += 1;
        bytes += size;
        match choice {
            Choice::Uncompressed => result.uncompressed.push(name),
            Choice::FastZstd => result.fast_zstd.push(name),
            Choice::Keep => {}
        }
    }
    result.bytes = (measured == sample.num_columns()).then_some(bytes);
    result
}

enum Choice {
    Keep,
    Uncompressed,
    FastZstd,
}

fn trials<'a>(
    props: &'a WriterProperties,
    sample: &'a RecordBatch,
    default_level: bool,
) -> impl Iterator<Item = (String, Choice, usize)> + 'a {
    let schema = sample.schema();
    sample
        .columns()
        .iter()
        .enumerate()
        .filter_map(move |(index, array)| {
            let field = &schema.fields()[index];
            if field.data_type().is_nested() {
                return None;
            }
            let path = ColumnPath::new(vec![field.name().clone()]);
            let codec = props.compression(&path);
            if codec == Compression::UNCOMPRESSED {
                return None;
            }
            let plain_values = props.dictionary_enabled(&path) && is_byte_array(field.data_type());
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
                builder.build()
            };
            let (compressed, plain) = trial_sizes(with_codec(codec), &column)?;
            let limit = plain as f64 * (1.0 - MIN_SAVING);
            // PLAIN interleaves four-byte lengths with the values. Zstd 3
            // can spend most of its time matching these words. Compare sizes:
            // width and cardinality miss repeated substrings inside values.
            // Keep the level on highly compressible columns where page and
            // dictionary boundaries have more influence than a short trial.
            let (choice, size) = if compressed as f64 > limit {
                (Choice::Uncompressed, plain)
            } else if default_level
                && matches!(codec, Compression::ZSTD(_))
                && is_byte_array(field.data_type())
                && plain >= MIN_LEVEL_TRIAL_BYTES
                && compressed >= plain.div_ceil(2)
                && let Some(fast) = written_size(with_codec(fast_zstd()), &column)
                && fast as f64 <= limit.min(compressed as f64 * (1.0 + MAX_LEVEL_OVERHEAD))
            {
                (Choice::FastZstd, fast)
            } else {
                (Choice::Keep, compressed)
            };
            Some((field.name().clone(), choice, size))
        })
}

/// Whether Parquet stores `data_type` as a variable-length byte array.
fn is_byte_array(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => true,
        DataType::Dictionary(_, value) => is_byte_array(value),
        _ => false,
    }
}

/// The bytes of a Parquet file of `column` written with `props`.
pub(crate) fn written_size(props: WriterProperties, column: &RecordBatch) -> Option<usize> {
    trial_sizes(props, column).map(|(size, _)| size)
}

/// Count the complete file including indexes, filters and metadata. The
/// row groups also report the sizes of the same pages before compression.
/// Reuse file overhead for the uncompressed estimate. Only page sizes change.
fn trial_sizes(props: WriterProperties, column: &RecordBatch) -> Option<(usize, usize)> {
    let mut writer = ArrowWriter::try_new(std::io::sink(), column.schema(), Some(props)).ok()?;
    writer.write(column).ok()?;
    let metadata = writer.finish().ok()?;
    let compressed = writer.bytes_written();
    let mut plain = compressed;
    for group in metadata.row_groups() {
        plain = plain
            .checked_sub(usize::try_from(group.compressed_size()).ok()?)?
            .checked_add(usize::try_from(group.total_byte_size()).ok()?)?;
    }
    Some((compressed, plain))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{BinaryArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::Field;
    use parquet::basic::ZstdLevel;

    use super::*;

    #[test]
    fn trial_counts_file_overhead_once_across_row_groups() {
        let batch = binary_column(8192, 8192, 64, false, 64);
        let props = |codec| {
            WriterProperties::builder()
                .set_compression(codec)
                .set_max_row_group_row_count(Some(2048))
                .build()
        };
        let actual = |codec| {
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props(codec))).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap().len()
        };
        let (compressed, plain) = trial_sizes(props(zstd()), &batch).unwrap();
        assert_eq!(compressed, actual(zstd()));
        // Encoded offsets in the footer can change by a few bytes.
        assert!(plain.abs_diff(actual(Compression::UNCOMPRESSED)) < 128);
        assert!(compressed < plain);
    }

    #[test]
    fn fast_zstd_requires_a_small_size_difference_and_the_default_level() {
        assert_eq!(
            fast_zstd(),
            Compression::ZSTD(ZstdLevel::try_new(1).unwrap())
        );
        let configured = zstd();
        let props = WriterProperties::builder()
            .set_compression(configured)
            .build();
        let trial = |rows: u64, bytes: usize, default_level: bool| {
            let values = BinaryArray::from_iter_values((0..rows).map(|id| {
                random_value(id, bytes)
                    .into_iter()
                    .map(|x| x & 63)
                    .collect::<Vec<_>>()
            }));
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Binary, false)]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
            let measured = measure(&props, &batch, default_level);
            assert!(measured.bytes.is_some());
            apply_compression(props.clone(), &measured.uncompressed, &measured.fast_zstd)
                .compression(&ColumnPath::from("v"))
        };
        assert_eq!(trial(4096, 256, true), fast_zstd());
        assert_eq!(trial(4096, 256, false), configured);
        assert_eq!(trial(4096, 48, true), configured);
        assert_eq!(trial(8192, 32, true), configured);

        // A high cardinality column with shared terms still benefits
        // substantially from the larger match window.
        let terms = (0..16384).map(|i| random_value(i, 16)).collect::<Vec<_>>();
        let phrases = BinaryArray::from_iter_values((0..8192).map(|id| {
            (0..16)
                .flat_map(|i| terms[(mix(id * 16 + i) % 16384) as usize].iter().copied())
                .collect::<Vec<_>>()
        }));
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Binary, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(phrases)]).unwrap();
        let measured = measure(&props, &batch, true);
        assert!(measured.fast_zstd.is_empty() && measured.uncompressed.is_empty());
        let events = binary_column(8192, 8192, 32, false, 256);
        let sample = measure(&props, &events, true);
        assert!(sample.uncompressed.is_empty() && sample.fast_zstd.is_empty());
        let binary = binary_column(8192, 8192, 100_000_000, false, 256);
        let sample = measure(&props, &binary, true);
        assert_eq!(sample.uncompressed, ["v"]);
        assert!(sample.fast_zstd.is_empty());
    }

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

    fn chosen(batch: &RecordBatch) -> Compression {
        let props = WriterProperties::builder().set_compression(zstd()).build();
        column_compressions(props, batch).compression(&ColumnPath::from("v"))
    }

    #[test]
    fn text_whose_first_batch_has_few_values_keeps_its_codec() {
        // As in a copy in key order: every 2,000 rows bring 128 new values. The codec saves next
        // to nothing on the first batch's dictionary and indices, but later rows fill the
        // dictionary, and the plain values after it, which repeat, would be written uncompressed.
        let batch = binary_column(20_000, 2_000, 128, true, 100);
        assert!(saving(&batch, zstd()) < MIN_SAVING);
        assert_eq!(chosen(&batch), zstd());
    }

    #[test]
    fn few_distinct_values_keep_their_codec() {
        // 32 values in any order: the indices barely compress, but whether later rows hold only
        // these values the first batch cannot tell.
        let batch = binary_column(20_000, 20_000, 32, false, 16);
        assert!(saving(&batch, zstd()) < MIN_SAVING);
        assert_eq!(chosen(&batch), zstd());
    }

    #[test]
    fn distinct_random_values_go_uncompressed() {
        // Every row a new random value: the plain values do not compress.
        let batch = binary_column(20_000, 1, 1, true, 64);
        assert_eq!(chosen(&batch), Compression::UNCOMPRESSED);
    }

    #[test]
    fn dictionary_arrays_of_text_are_byte_arrays() {
        let text = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert!(is_byte_array(&text));
        assert!(!is_byte_array(&DataType::Int64));
    }
}
