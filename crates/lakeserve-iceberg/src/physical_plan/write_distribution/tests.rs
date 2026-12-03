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

use datafusion::arrow::array::{ArrayRef, Int32Array};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Schema};

use super::*;

fn rows(values: &[i32]) -> (RowConverter, Vec<(OwnedRow, u64)>) {
    let converter = RowConverter::new(vec![SortField::new_with_options(
        DataType::Int32,
        SortOptions::default(),
    )])
    .unwrap();
    let array: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    let rows = converter.convert_columns(&[array]).unwrap();
    let rows = rows.iter().map(|row| (row.owned(), 1)).collect();
    (converter, rows)
}

fn values(converter: &RowConverter, bounds: &[OwnedRow]) -> Vec<i32> {
    let arrays = converter
        .convert_rows(bounds.iter().map(OwnedRow::row))
        .unwrap();
    arrays[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn bounds_split_the_sample_evenly() {
    let (converter, sample) = rows(&(0..100).rev().collect::<Vec<_>>());
    assert_eq!(values(&converter, &range_bounds(sample, 4)), [24, 49, 74]);
}

#[test]
fn bounds_skip_repeated_keys() {
    let (converter, sample) = rows(&[1, 1, 1, 1, 1, 1, 2, 3]);
    assert_eq!(values(&converter, &range_bounds(sample, 4)), [1, 2, 3]);
    let (converter, sample) = rows(&[1, 1, 1, 1, 1, 1, 1, 2]);
    assert_eq!(values(&converter, &range_bounds(sample, 4)), [1, 2]);
}

#[test]
fn bounds_follow_weights() {
    let (converter, mut sample) = rows(&[1, 2, 3, 4]);
    sample[3].1 = 6;
    assert_eq!(values(&converter, &range_bounds(sample, 3)), [3, 4]);
}

#[test]
fn writer_count_follows_bytes_on_disk() {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::empty::EmptyExec;

    let schema = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new(
        "a",
        DataType::Int32,
        false,
    )]));
    let zstd = Compression::ZSTD(Default::default());
    let empty = write_bytes(&EmptyExec::new(Arc::clone(&schema)), zstd);
    assert_eq!(writer_count(empty, 100, 8, false), 1);
    let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![0; 1000]))],
    )
    .unwrap();
    let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap();
    let decoded = *StatisticsContext::new()
        .compute(memory.as_ref(), &StatisticsArgs::new())
        .unwrap()
        .total_byte_size
        .get_value()
        .unwrap() as u64;
    // Decoded bytes are compressed by the codec's expected ratio.
    let compressed = write_bytes(memory.as_ref(), zstd);
    assert_eq!(writer_count(compressed, decoded / 8, 16, false), 2);
    let uncompressed = write_bytes(memory.as_ref(), Compression::UNCOMPRESSED);
    assert_eq!(writer_count(uncompressed, decoded / 8, 16, false), 4);
    assert_eq!(writer_count(compressed, 1, 3, false), 3);
    assert_eq!(writer_count(compressed, decoded, 3, true), 1);
    // A write of unknown size uses every core.
    assert_eq!(writer_count(None, 1, 5, false), 5);
}

#[test]
fn partitions_spread_over_writers_only_as_far_as_files_keep_the_target_size() {
    use PartitionSpread::{All, One, Writers};
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    let spread = partition_spread;
    // A table by year, 10 GiB of 512 MiB files on 16 writers: two writers a year, each writing
    // files of the target size, where seven writers would write a year each.
    assert_eq!(spread(Some(10 * GIB), 7, 512 * MIB, 16), Writers(2));
    // 140 MiB in 16 buckets of 8 MiB files on 6 writers: a bucket each, hashed.
    assert_eq!(spread(Some(140 * MIB), 16, 8 * MIB, 6), One);
    // Two buckets of 70 MiB fill 8 MiB files on all 6 writers.
    assert_eq!(spread(Some(140 * MIB), 2, 8 * MIB, 6), All);
    // Partitions that keep every writer busy are hashed, however large.
    assert_eq!(spread(Some(100 * GIB), 64, 512 * MIB, 16), One);
    // Without a size there is no telling how far a partition may spread.
    assert_eq!(spread(None, 2, 512 * MIB, 16), One);
    assert_eq!(spread(Some(GIB), 0, 512 * MIB, 16), One);
}

#[test]
fn time_spans_count_transform_units() {
    let date = |days| ScalarValue::Date32(Some(days));
    // 2013-07-02 to 2013-07-31
    assert_eq!(
        time_span(&date(15888), &date(15917), &Transform::Day),
        Some(30)
    );
    assert_eq!(
        time_span(&date(15888), &date(15917), &Transform::Month),
        Some(1)
    );
    // 1992-01-02 to 1998-12-01
    assert_eq!(
        time_span(&date(8036), &date(10561), &Transform::Year),
        Some(7)
    );
    let micros = |value| ScalarValue::TimestampMicrosecond(Some(value), None);
    assert_eq!(
        time_span(&micros(0), &micros(3 * 3_600_000_000), &Transform::Hour),
        Some(4)
    );
    assert_eq!(time_span(&date(1), &date(0), &Transform::Day), None);
}

#[test]
fn sampled_files_rotate_through_slices() {
    let file = PartitionedFile::new("f.parquet", 1000);
    let ranges = (0..5)
        .map(|slice| {
            let range = sampled_file(&file, slice).range.unwrap();
            (range.start, range.end)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ranges,
        [(0, 250), (250, 500), (500, 750), (750, 1000), (0, 250)]
    );
}
