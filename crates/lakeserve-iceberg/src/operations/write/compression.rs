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

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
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
            let column = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Arc::clone(field)])),
                vec![Arc::clone(array)],
            )
            .ok()?;
            let with_codec = |codec| {
                let props = props
                    .clone()
                    .into_builder()
                    .set_column_compression(path.clone(), codec)
                    .build();
                written_size(props, &column)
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

/// The bytes of a Parquet file of `column` written with `props`.
pub(crate) fn written_size(props: WriterProperties, column: &RecordBatch) -> Option<usize> {
    let mut writer = ArrowWriter::try_new(Vec::new(), column.schema(), Some(props)).ok()?;
    writer.write(column).ok()?;
    Some(writer.into_inner().ok()?.len())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};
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
}
