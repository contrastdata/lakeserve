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

//! Encodings of a data file's integer and byte array columns, chosen from the file's first batch.
//!
//! Each Parquet INT32 and INT64 column without a configured encoding takes whichever of
//! dictionary, delta and plain encoding is smallest for the first batch, so a column of unique
//! ordered values never starts its row groups with a dictionary it then abandons. Columns the
//! batch cannot tell about, and all of them without one, fall back from the dictionary to
//! DELTA_BINARY_PACKED, which readers decode inside v1 data pages.
//!
//! A byte array column keeps its dictionary unless its first batch is no larger plain before
//! compression: a column of mostly distinct strings would otherwise fill the dictionary to its
//! size limit in every row group before falling back, where parquet-java gives up after the first
//! page.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, Int64Type, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use parquet::basic::{Compression, Encoding, Type as PhysicalType};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::{ColumnPath, SchemaDescriptor};

use crate::operations::write::compression::written_size;

/// Rows of the first batch the choice reads, bounding its cost per file.
const SAMPLE_ROWS: usize = 1 << 16;
/// The bytes of the hash table that arrow-rs gives the dictionary of each column of a row group
/// other than a byte array column before it holds a value: 4,096 keys.
const DICTIONARY_TABLE_BYTES: usize = 72 << 10;
/// Rows of the first batch a byte array column is written out of, with and without a dictionary,
/// bounding the choice's cost per file.
const TRIAL_ROWS: usize = 1 << 14;
/// The rows of a first batch below which byte array columns keep their dictionary: too few values
/// to tell how many distinct ones a row group holds.
const MIN_TRIAL_ROWS: usize = 4096;
/// About what a data page of a narrow column of an indexed file holds before compression.
const NARROW_PAGE_BYTES: usize = 8 << 10;
/// The most rows in a data page of a file without a text index, unless its table sets another
/// limit.
pub(crate) const MAX_PAGE_ROWS: usize = 20_000;

/// `props` with an encoding for every integer column of `schema` that has none, chosen from
/// `sample` if given.
pub(crate) fn integer_encodings(
    props: WriterProperties,
    schema: &SchemaDescriptor,
    sample: Option<&RecordBatch>,
) -> WriterProperties {
    let sample = sample.map(|batch| batch.slice(0, batch.num_rows().min(SAMPLE_ROWS)));
    let columns = schema
        .columns()
        .iter()
        .filter(|column| props.encoding(column.path()).is_none())
        .filter_map(|column| match column.physical_type() {
            PhysicalType::INT32 => Some((column, 4)),
            PhysicalType::INT64 => Some((column, 8)),
            _ => None,
        })
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return props;
    }
    let mut builder = props.into_builder();
    for (column, width) in columns {
        let path = column.path().clone();
        let values = match path.parts() {
            [name] if column.max_rep_level() == 0 => sample
                .as_ref()
                .and_then(|batch| batch.column_by_name(name))
                .and_then(|array| integer_values(array.as_ref()))
                .filter(|values| !values.is_empty()),
            _ => None,
        };
        builder = match values {
            Some(values) => {
                let sizes = EncodedSizes::of(&values, width);
                builder
                    .set_column_dictionary_enabled(path.clone(), sizes.prefers_dictionary())
                    .set_column_encoding(path, sizes.fallback())
            }
            None => builder.set_column_encoding(path, Encoding::DELTA_BINARY_PACKED),
        };
    }
    builder.build()
}

/// `props` for a file of at most `max_rows` rows. A row group's Bloom filter starts at the size
/// for the distinct values it may hold, and is folded to those it holds once it ends: it never
/// needs more than the file's rows. So what a file of a small write holds follows its rows, not
/// its columns.
pub(crate) fn bounded_by_rows(
    props: WriterProperties,
    schema: &SchemaDescriptor,
    max_rows: Option<u64>,
) -> WriterProperties {
    let Some(rows) = max_rows.map(|rows| rows.max(1)) else {
        return props;
    };
    let mut bounded = vec![];
    for column in schema.columns().iter().filter(|c| c.max_rep_level() == 0) {
        let path = column.path();
        if let Some(filter) = props.bloom_filter_properties(path)
            && filter.ndv() > rows
        {
            bounded.push((path.clone(), filter.fpp()));
        }
    }
    if bounded.is_empty() {
        return props;
    }
    let mut builder = props.into_builder();
    for (path, fpp) in bounded {
        builder = builder
            .set_column_bloom_filter_fpp(path.clone(), fpp)
            .set_column_bloom_filter_max_ndv(path, rows);
    }
    builder.build()
}

/// What arrow-rs allocates for each row group of a file with `props` before the row group holds
/// a value: the Bloom filter of each column with one, at the size for its distinct count, and the
/// hash table of each dictionary of values other than byte arrays.
pub(crate) fn row_group_fixed_bytes(props: &WriterProperties, schema: &SchemaDescriptor) -> usize {
    schema
        .columns()
        .iter()
        .map(|column| {
            let path = column.path();
            let filter = props
                .bloom_filter_properties(path)
                .map_or(0, |filter| bloom_filter_bytes(filter.ndv(), filter.fpp()));
            let dictionary = match props.dictionary_enabled(path)
                && column.physical_type() != PhysicalType::BYTE_ARRAY
            {
                true => DICTIONARY_TABLE_BYTES,
                false => 0,
            };
            filter + dictionary
        })
        .sum()
}

/// The bytes of the split block Bloom filter that arrow-rs starts for `ndv` distinct values at
/// the false positive probability `fpp`.
fn bloom_filter_bytes(ndv: u64, fpp: f64) -> usize {
    let bits = -8.0 * ndv as f64 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    ((bits / 8.0) as usize)
        .clamp(32, 128 << 20)
        .next_power_of_two()
}

/// A point lookup pays for a column's dictionary even when it reads one
/// page. Limit the key's dictionary when the sample keeps introducing new
/// keys. Reuse across halves distinguishes a shuffled dimension from many
/// consecutive runs of unrelated keys. Hashes only affect encoding cost.
pub(crate) fn lookup_dictionary(
    props: WriterProperties,
    name: &str,
    sample: Option<&RecordBatch>,
) -> WriterProperties {
    // Estimate the uncompressed dictionary from the fraction of distinct
    // keys in the second half seen in the first. Count each key only once,
    // so one popular key cannot hide millions of one-off values. Adjacent
    // duplicates that never recur across pages give no evidence for reuse.
    fn fits<'a>(mut values: impl ExactSizeIterator<Item = Option<&'a str>>, limit: usize) -> bool {
        let half = values.len().min(TRIAL_ROWS) / 2;
        if half < 256 {
            return false;
        }
        let hash = |s: &str| twox_hash::XxHash64::oneshot(0, s.as_bytes());
        let mut first = HashSet::with_capacity(half);
        let mut bytes = 0usize;
        for s in values.by_ref().take(half).flatten() {
            if first.insert(hash(s)) {
                bytes = bytes.saturating_add(4 + s.len());
                if bytes > limit {
                    return false;
                }
            }
        }
        let mut second = HashSet::with_capacity(half);
        let mut shared = 0;
        for key in values.take(half).flatten().map(hash) {
            if second.insert(key) && first.contains(&key) {
                shared += 1;
            }
        }
        shared >= 8 && bytes.saturating_mul(second.len()) <= limit.saturating_mul(shared)
    }
    let limit = props.dictionary_page_size_limit();
    let repeats = sample
        .and_then(|s| s.column_by_name(name))
        .is_some_and(|a| match a.data_type() {
            DataType::Utf8 => fits(a.as_string::<i32>().iter(), limit),
            DataType::LargeUtf8 => fits(a.as_string::<i64>().iter(), limit),
            DataType::Utf8View => fits(a.as_string_view().iter(), limit),
            _ => false,
        });
    if repeats {
        return props;
    }
    let limit = limit.min(32 << 10);
    props
        .into_builder()
        .set_column_dictionary_page_size_limit(ColumnPath::new(vec![name.to_owned()]), limit)
        .build()
}

/// `props` with more rows in the data pages of the narrow top-level columns of `sample`, for a
/// file whose row limit suits its wide ones.
///
/// The small pages of an indexed file keep a sparse match from reading much of a column of text.
/// A column of a few bits a row gains nothing from them: a page of a thousand rows is a few
/// hundred bytes, and a scan of all matches pays for a read, a decompression and a decoder for
/// each. So the pages of such a column hold about [`NARROW_PAGE_BYTES`], and no more rows than
/// those of a file without an index.
pub(crate) fn narrow_column_pages(
    props: WriterProperties,
    sample: Option<&RecordBatch>,
) -> WriterProperties {
    let Some(sample) = sample.filter(|batch| batch.num_rows() >= MIN_TRIAL_ROWS) else {
        return props;
    };
    let sample = sample.slice(0, sample.num_rows().min(TRIAL_ROWS));
    let limit = props.data_page_row_count_limit();
    let schema = sample.schema();
    let limits = schema
        .fields()
        .iter()
        .zip(sample.columns())
        .filter_map(|(field, values)| {
            let bytes = page_bytes(values)?.max(1);
            let rows = (NARROW_PAGE_BYTES * sample.num_rows() / bytes).min(MAX_PAGE_ROWS);
            (rows > limit).then(|| (ColumnPath::new(vec![field.name().clone()]), rows))
        })
        .collect::<Vec<_>>();
    if limits.is_empty() {
        return props;
    }
    limits
        .into_iter()
        .fold(props.into_builder(), |builder, (path, rows)| {
            builder.set_column_data_page_row_count_limit(path, rows)
        })
        .build()
}

/// The bytes of `values` in data pages before compression, without those of a dictionary. `None`
/// if they are of a type with wide values, or strings that repeat too little for a dictionary of
/// at most [`NARROW_PAGE_BYTES`].
fn page_bytes(values: &ArrayRef) -> Option<usize> {
    let width = match values.data_type() {
        DataType::Boolean => return Some(values.len().div_ceil(8)),
        DataType::Utf8 => return key_bytes(values.as_string::<i32>().iter()),
        DataType::LargeUtf8 => return key_bytes(values.as_string::<i64>().iter()),
        DataType::Utf8View => return key_bytes(values.as_string_view().iter()),
        DataType::Decimal128(precision, _) if *precision > 18 => return None,
        DataType::Decimal128(..) | DataType::Timestamp(..) | DataType::Time64(_) => 8,
        DataType::Date32 | DataType::Time32(_) => 4,
        data_type if data_type.is_integer() => data_type.primitive_width()?.max(4),
        _ => return None,
    };
    let sizes = EncodedSizes::of(&integer_values(values.as_ref())?, width);
    Some(sizes.dictionary.min(sizes.delta).min(sizes.plain))
}

/// The bytes of the dictionary keys of `values`, each packed at the width of the largest.
fn key_bytes<'a>(values: impl ExactSizeIterator<Item = Option<&'a str>>) -> Option<usize> {
    let rows = values.len();
    let mut distinct = HashSet::new();
    let mut dictionary = 0;
    for value in values.flatten() {
        if distinct.insert(value) {
            dictionary += 4 + value.len();
            if dictionary > NARROW_PAGE_BYTES {
                return None;
            }
        }
    }
    Some((rows * bit_width(distinct.len().saturating_sub(1) as u64)).div_ceil(8))
}

/// `props` without a dictionary for each top-level byte array column of `schema` whose first
/// [`TRIAL_ROWS`] values in `sample` are no larger plain than dictionary-encoded, before
/// compression.
pub(crate) fn byte_array_dictionaries(
    props: WriterProperties,
    schema: &SchemaDescriptor,
    sample: Option<&RecordBatch>,
) -> WriterProperties {
    let plain = plain_columns(&props, schema, sample);
    leave_plain(props, &plain)
}

/// The same trial can run before partitioning splits a batch into short runs.
/// Only negative dictionary decisions travel to the writer. A file can still
/// drop a dictionary when its local distribution differs from the sample.
pub(crate) fn plain_columns(
    props: &WriterProperties,
    schema: &SchemaDescriptor,
    sample: Option<&RecordBatch>,
) -> Vec<String> {
    let Some(sample) = sample.filter(|batch| batch.num_rows() >= MIN_TRIAL_ROWS) else {
        return vec![];
    };
    schema
        .columns()
        .iter()
        .filter(|column| {
            column.physical_type() == PhysicalType::BYTE_ARRAY
                && column.max_rep_level() == 0
                && props.dictionary_enabled(column.path())
        })
        .filter_map(|column| {
            let path = column.path();
            let [name] = path.parts() else {
                return None;
            };
            let field = sample.schema().field_with_name(name).ok()?.clone();
            let trial = trial_batch(field, sample.column_by_name(name)?)?;
            let size = |dictionary: bool| {
                let props = props
                    .clone()
                    .into_builder()
                    .set_column_dictionary_enabled(path.clone(), dictionary)
                    .set_column_compression(path.clone(), Compression::UNCOMPRESSED)
                    .build();
                written_size(props, &trial)
            };
            (size(true)? >= size(false)?).then(|| name.clone())
        })
        .collect()
}

pub(crate) fn leave_plain(props: WriterProperties, plain: &[String]) -> WriterProperties {
    if plain.is_empty() {
        return props;
    }
    plain
        .iter()
        .fold(props.into_builder(), |builder, name| {
            builder.set_column_dictionary_enabled(ColumnPath::new(vec![name.clone()]), false)
        })
        .build()
}

/// A batch of the first [`TRIAL_ROWS`] values of `array`, the column `field`.
fn trial_batch(field: Field, array: &ArrayRef) -> Option<RecordBatch> {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![field])),
        vec![array.slice(0, array.len().min(TRIAL_ROWS))],
    )
    .ok()
}

/// The non-null values of an array stored as a Parquet integer, as `i64`.
fn integer_values(array: &dyn Array) -> Option<Vec<i64>> {
    let values: Int64Array = match array.data_type() {
        DataType::Decimal128(..) => array
            .as_primitive::<Decimal128Type>()
            .unary(|value| value as i64),
        _ => cast(array, &DataType::Int64)
            .ok()?
            .as_primitive::<Int64Type>()
            .clone(),
    };
    Some(values.iter().flatten().collect())
}

/// Bytes of a run of integer values under each encoding, before compression.
#[derive(Debug, PartialEq, Eq)]
struct EncodedSizes {
    dictionary: usize,
    delta: usize,
    plain: usize,
}

impl EncodedSizes {
    fn of(values: &[i64], width: usize) -> Self {
        let distinct = values.iter().collect::<HashSet<_>>().len();
        let index_bits = bit_width(distinct.saturating_sub(1) as u64);
        Self {
            dictionary: distinct * width + (values.len() * index_bits).div_ceil(8),
            delta: delta_size(values),
            plain: values.len() * width,
        }
    }

    /// Whether the dictionary is no larger than either alternative.
    fn prefers_dictionary(&self) -> bool {
        self.dictionary <= self.delta.min(self.plain)
    }

    /// The encoding of values the dictionary does not take.
    fn fallback(&self) -> Encoding {
        if self.delta <= self.plain {
            Encoding::DELTA_BINARY_PACKED
        } else {
            Encoding::PLAIN
        }
    }
}

/// Bytes of DELTA_BINARY_PACKED for `values`: blocks of 128 deltas in miniblocks of 32, each
/// miniblock packed at the bit width of its largest delta above the block's minimum.
fn delta_size(values: &[i64]) -> usize {
    let deltas = values
        .windows(2)
        .map(|pair| pair[1].wrapping_sub(pair[0]))
        .collect::<Vec<_>>();
    let blocks = deltas
        .chunks(128)
        .map(|block| {
            let min = block.iter().copied().min().unwrap_or_default();
            let miniblocks = block
                .chunks(32)
                .map(|miniblock| {
                    let max = miniblock
                        .iter()
                        .map(|delta| delta.wrapping_sub(min) as u64)
                        .max()
                        .unwrap_or_default();
                    32 * bit_width(max) / 8
                })
                .sum::<usize>();
            // The block's minimum delta as a varint and one bit width per miniblock.
            miniblocks + 10 + 4
        })
        .sum::<usize>();
    blocks + 20
}

fn bit_width(value: u64) -> usize {
    (u64::BITS - value.leading_zeros()) as usize
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        ArrayRef, Date32Array, Decimal128Array, Int32Array, StringArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::Result;
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::schema::types::ColumnPath;

    use super::*;

    fn choose(column: ArrayRef) -> Result<(bool, Option<Encoding>)> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            column.data_type().clone(),
            true,
        )]));
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let batch = RecordBatch::try_new(schema, vec![column])?;
        let props = integer_encodings(WriterProperties::default(), &descriptor, Some(&batch));
        let path = ColumnPath::from("c");
        Ok((props.dictionary_enabled(&path), props.encoding(&path)))
    }

    #[test]
    fn ordered_unique_values_skip_the_dictionary() -> Result<()> {
        let ids = Int64Array::from_iter_values((0..10_000).map(|i| 1_000 + i * 1_827));
        assert_eq!(
            choose(Arc::new(ids))?,
            (false, Some(Encoding::DELTA_BINARY_PACKED))
        );
        Ok(())
    }

    #[test]
    fn few_distinct_values_keep_the_dictionary() -> Result<()> {
        let values = Int32Array::from_iter_values((0..10_000).map(|i| (i * 7_919) % 100));
        assert_eq!(
            choose(Arc::new(values))?,
            (true, Some(Encoding::DELTA_BINARY_PACKED))
        );
        Ok(())
    }

    #[test]
    fn only_narrow_columns_of_an_indexed_file_get_long_pages() -> Result<()> {
        let rows = 8192_i64;
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "level",
                Arc::new(StringArray::from_iter((0..rows).map(|i| {
                    (i % 9 > 0).then_some(["info", "warn", "error"][i as usize % 3])
                }))),
            ),
            (
                "host",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("h{}", i % 500)),
                )),
            ),
            (
                "text",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("request {i} took {} ms", i % 7)),
                )),
            ),
            (
                "at",
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| i * 1000 + i % 300),
                )),
            ),
            (
                "random",
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| mix(i as u64)),
                )),
            ),
            (
                "none",
                Arc::new(StringArray::from_iter((0..rows).map(|_| None::<&str>))),
            ),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(
            columns.into_iter().map(|(name, array)| (name, array, true)),
        )?;
        let props = || {
            WriterProperties::builder()
                .set_data_page_row_count_limit(1024)
                .build()
        };
        let limits = |sample: Option<&RecordBatch>| {
            let props = narrow_column_pages(props(), sample);
            ["level", "host", "text", "at", "random", "none"]
                .map(|name| props.column_data_page_row_count_limit(&ColumnPath::from(name)))
        };
        let [level, host, text, at, random, none] = limits(Some(&batch));
        assert_eq!((level, none), (MAX_PAGE_ROWS, MAX_PAGE_ROWS));
        // Nine bits a row.
        assert_eq!(host, 8192 * 8 / 9);
        assert!((4096..MAX_PAGE_ROWS).contains(&at), "{at}");
        assert_eq!((text, random), (1024, 1024));
        // Too few rows to tell.
        assert_eq!(limits(Some(&batch.slice(0, 1000))), [1024; 6]);
        assert_eq!(limits(None), [1024; 6]);
        Ok(())
    }

    /// SplitMix64, for values without order or repetition.
    fn mix(i: u64) -> i64 {
        let z = i.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) as i64
    }

    #[test]
    fn random_values_stay_plain() -> Result<()> {
        let values = Int64Array::from_iter_values((0..10_000).map(mix));
        assert_eq!(choose(Arc::new(values))?, (false, Some(Encoding::PLAIN)));
        Ok(())
    }

    #[test]
    fn dates_and_decimals_are_integers() -> Result<()> {
        let dates = Date32Array::from_iter_values(0..10_000);
        assert_eq!(
            choose(Arc::new(dates))?,
            (false, Some(Encoding::DELTA_BINARY_PACKED))
        );
        let amounts = Decimal128Array::from_iter_values((0..10_000).map(|i| i * 100))
            .with_precision_and_scale(18, 2)?;
        assert_eq!(
            choose(Arc::new(amounts))?,
            (false, Some(Encoding::DELTA_BINARY_PACKED))
        );
        Ok(())
    }

    #[test]
    fn integers_without_values_fall_back_to_delta() -> Result<()> {
        let nulls = Int64Array::from(vec![None; 100]);
        assert_eq!(
            choose(Arc::new(nulls))?,
            (true, Some(Encoding::DELTA_BINARY_PACKED))
        );
        Ok(())
    }

    #[test]
    fn without_a_sample_integers_fall_back_to_delta() -> Result<()> {
        let schema = Schema::new(vec![Field::new("c", DataType::Int64, false)]);
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let props = integer_encodings(WriterProperties::default(), &descriptor, None);
        let path = ColumnPath::from("c");
        assert!(props.dictionary_enabled(&path));
        assert_eq!(props.encoding(&path), Some(Encoding::DELTA_BINARY_PACKED));
        Ok(())
    }

    #[test]
    fn configured_encodings_are_kept() -> Result<()> {
        let schema = Schema::new(vec![Field::new("c", DataType::Int64, false)]);
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let props = WriterProperties::builder()
            .set_encoding(Encoding::PLAIN)
            .build();
        let props = integer_encodings(props, &descriptor, None);
        assert_eq!(
            props.encoding(&ColumnPath::from("c")),
            Some(Encoding::PLAIN)
        );
        Ok(())
    }

    #[test]
    fn lookup_dictionary_only_shrinks_a_changing_key() -> Result<()> {
        let key = ColumnPath::new(vec!["external.id".to_string()]);
        let other = ColumnPath::from("status");
        let props = WriterProperties::builder()
            .set_dictionary_page_size_limit(2 << 20)
            .build();
        for (labels, limit) in [(1024, 2 << 20), (8192, 32 << 10)] {
            let values =
                StringArray::from_iter_values((0..8192).map(|i| format!("k{}", i % labels)));
            let sample =
                RecordBatch::try_from_iter([("external.id", Arc::new(values) as ArrayRef)])?;
            let actual = lookup_dictionary(props.clone(), "external.id", Some(&sample));
            assert_eq!(actual.column_dictionary_page_size_limit(&key), limit);
            assert_eq!(actual.column_dictionary_page_size_limit(&other), 2 << 20);
        }
        let small = WriterProperties::builder()
            .set_dictionary_page_size_limit(8192)
            .build();
        assert_eq!(
            lookup_dictionary(small, "external.id", None).column_dictionary_page_size_limit(&key),
            8192
        );
        Ok(())
    }

    #[test]
    fn distinct_strings_skip_the_dictionary_and_repeated_ones_keep_it() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("comment", DataType::Utf8, false),
            Field::new("clerk", DataType::Utf8, false),
        ]));
        let comments = StringArray::from_iter_values(
            (0..20_000u64)
                .map(|i| format!("{:x} carefully final deposits {:x}", mix(i), mix(i + 1))),
        );
        let clerks = StringArray::from_iter_values(
            (0..20_000u64).map(|i| format!("Clerk#{:09}", mix(i) as u64 % 1_000)),
        );
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let batch = RecordBatch::try_new(schema, vec![Arc::new(comments), Arc::new(clerks)])?;
        let props = byte_array_dictionaries(WriterProperties::default(), &descriptor, Some(&batch));
        assert!(!props.dictionary_enabled(&ColumnPath::from("comment")));
        assert!(props.dictionary_enabled(&ColumnPath::from("clerk")));
        Ok(())
    }

    #[test]
    fn few_distinct_strings_keep_the_dictionary_however_well_they_compress() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "status",
            DataType::Utf8,
            false,
        )]));
        let statuses = StringArray::from_iter_values(
            (0..20_000u64).map(|i| ["F", "O"][(i / 7_000) as usize % 2]),
        );
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let batch = RecordBatch::try_new(schema, vec![Arc::new(statuses)])?;
        let zstd = WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(
                parquet::basic::ZstdLevel::try_new(3)?,
            ))
            .build();
        let props = byte_array_dictionaries(zstd, &descriptor, Some(&batch));
        assert!(props.dictionary_enabled(&ColumnPath::from("status")));
        Ok(())
    }

    #[test]
    fn nulls_are_not_values() {
        let values = Int64Array::from(vec![Some(1), None, Some(2), None, Some(3)]);
        assert_eq!(integer_values(&values), Some(vec![1, 2, 3]));
    }

    #[test]
    fn review_nested_bloom_filters_are_not_bounded_by_parent_rows() -> Result<()> {
        let schema = Schema::new(vec![Field::new(
            "items",
            DataType::new_list(DataType::Int64, true),
            true,
        )]);
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_max_ndv(1024)
            .build();
        let bounded = bounded_by_rows(props, &descriptor, Some(1));
        assert_eq!(
            bounded
                .bloom_filter_properties(descriptor.column(0).path())
                .map(|filter| filter.ndv()),
            Some(1024)
        );
        Ok(())
    }

    #[test]
    fn review_bounding_bloom_filters_preserves_the_inherited_fpp() -> Result<()> {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let props = WriterProperties::builder()
            .set_bloom_filter_fpp(0.001)
            .build();
        let bounded = bounded_by_rows(props, &descriptor, Some(1));
        assert_eq!(
            bounded
                .bloom_filter_properties(descriptor.column(0).path())
                .map(|filter| filter.fpp()),
            Some(0.001)
        );
        Ok(())
    }

    #[test]
    fn a_small_write_starts_its_row_groups_at_the_size_of_its_rows() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let descriptor = ArrowSchemaConverter::new().convert(&schema)?;
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_max_ndv(1 << 20)
            .build();
        let props = integer_encodings(props, &descriptor, None);
        assert!(row_group_fixed_bytes(&props, &descriptor) > 2 << 20);

        let bounded = bounded_by_rows(props.clone(), &descriptor, Some(750));
        assert!(row_group_fixed_bytes(&bounded, &descriptor) < 128 << 10);
        let (id, name) = (ColumnPath::from("id"), ColumnPath::from("name"));
        assert_eq!(bounded.encoding(&id), Some(Encoding::DELTA_BINARY_PACKED));
        assert_eq!(
            bounded.bloom_filter_properties(&name).map(|f| f.ndv()),
            Some(750)
        );

        let large = bounded_by_rows(props, &descriptor, Some(10_000_000));
        assert_eq!(large.encoding(&id), Some(Encoding::DELTA_BINARY_PACKED));
        assert_eq!(
            large.bloom_filter_properties(&name).map(|f| f.ndv()),
            Some(1 << 20)
        );
        Ok(())
    }
}
