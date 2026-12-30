use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
use datafusion::execution::cache::condition_cache::ConditionCache;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use datafusion::parquet::file::properties::WriterProperties;

use super::*;

/// The footer of a file of one row group of `rows` rows.
fn footer(rows: i32) -> Arc<ParquetMetaData> {
    let column: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows));
    let batch = RecordBatch::try_from_iter([("a", column)]).unwrap();
    let mut bytes = vec![];
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(None)
        .build();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Required);
    reader.try_parse(&bytes::Bytes::from(bytes)).unwrap();
    Arc::new(reader.finish().unwrap())
}

fn layout(located: bool) -> PageLayout {
    PageLayout {
        kept: vec![None],
        condition: None,
        adapted: true,
        starts: vec![located.then(|| vec![0])],
        learns: !located,
    }
}

#[test]
fn ranges_are_cut_by_what_their_rows_take() {
    let footers = [footer(200_000), footer(20_000)];
    let file = |bytes| PartitionedFile::new("a", 1 << 20).with_extension(ScanCost(bytes));
    let (large, small) = (file(100_000), file(10_000));
    let files = [&large, &small];
    let counts = |located, cores, row_work| {
        let layouts = [layout(located), layout(true)];
        finer(
            &files,
            &[0, 1],
            &footers,
            &layouts,
            &Recorded::default(),
            cores,
            row_work,
        )
    };
    // 11 ms in all: 4 parts a core, but none of less than a millisecond.
    assert_eq!(counts(true, 1, KEEP), Some(vec![4, 1]));
    assert_eq!(counts(true, 64, KEEP), Some(vec![11, 2]));
    // Passing the rows on takes too little to cut the ranges for.
    assert_eq!(counts(true, 64, PASS), None);
    // Nor are they cut where a part would read the pages of the others.
    assert_eq!(counts(false, 64, KEEP), None);
}

#[test]
fn rows_known_not_to_match_take_no_time() {
    let footers = [footer(200_000)];
    let file = PartitionedFile::new("a", 1 << 20).with_extension(ScanCost(100_000));
    let cache = ConditionCache::new(1 << 20);
    let key = ConditionKey::new(&file.object_meta, 0);
    let entry = cache.get_or_insert(&key, &[200_000]);
    let counts = || {
        let recorded = Recorded {
            entries: vec![cache.get(&key)],
            missing: None,
        };
        finer(
            &[&file],
            &[0],
            &footers,
            &[layout(true)],
            &recorded,
            64,
            KEEP,
        )
    };
    assert_eq!(counts(), Some(vec![11]));
    // The first half of the row group's 782 parts of 256 rows.
    let half: Vec<u64> = (0..13).map(|word| if word < 6 { !0 } else { 0 }).collect();
    entry.record(0, &half);
    assert_eq!(counts(), Some(vec![6]));
    let mut all = [!0; 13];
    all[12] = (1 << (782 - 12 * 64)) - 1;
    entry.record(0, &all);
    assert_eq!(counts(), None);
    // Of the parts that the range's size gives, as many as rows are left, and at least one.
    let share = |entry: Option<Arc<ConditionEntry>>| {
        let recorded = Recorded {
            entries: vec![entry],
            missing: None,
        };
        recorded.share(8, &file, 0, &footers[0])
    };
    assert_eq!(share(None), 8);
    assert_eq!(share(Some(entry)), 1);
    let entry = cache.get_or_insert(&ConditionKey::new(&file.object_meta, 1), &[200_000]);
    entry.record(0, &half);
    assert_eq!(share(Some(entry)), 5);
}
