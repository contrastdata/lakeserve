//! The reads from a local disk of the parts of one range of a file.
//!
//! A scan on many cores reads a range of row groups in many parts at once (see [`ScanPart`]), each
//! of which reads its own pages of a column chunk: a few tens of kilobytes that end where another
//! part's begin. A volume serves only so many requests a second, each of up to 256 KiB or more, and
//! would be busy with the small ones long before its bandwidth is. A part that waits for the disk
//! therefore asks the kernel for the whole [`BLOCK`]s around its pages, of which the others are the
//! next parts' own: they find their pages in the page cache, or on their way there.

use std::fs::File;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::Result;
use datafusion::parquet::file::metadata::ParquetMetaData;
use futures::FutureExt;
use futures::future::BoxFuture;
use lakeserve_common_datafusion::scan::ScanPart;
use lakeserve_object_store::{read_ahead, waits_for_disk};
use object_store::local::LocalFileSystem;

/// What a part asks for around its pages: the bytes of a file from one multiple of this to the next.
const BLOCK: u64 = 1 << 20;

/// A reader of one of several parts of a range of a local file.
pub(crate) struct PartReader {
    inner: Box<dyn AsyncFileReader + Send>,
    path: PathBuf,
    /// The rows that the part reads.
    rows: Arc<ParquetAccessPlan>,
    metadata: Option<Arc<ParquetMetaData>>,
}

impl PartReader {
    /// `reader` of `file`, which asks for what the other parts of the file's range read beside it,
    /// if there are any and all of them are read.
    pub(crate) fn over(
        reader: Box<dyn AsyncFileReader + Send>,
        file: &PartitionedFile,
    ) -> Box<dyn AsyncFileReader + Send> {
        let part = file
            .extensions
            .get::<ScanPart>()
            .filter(|part| part.of > 1 && part.together);
        let rows = part.and_then(|_| file.extensions.get_arc::<ParquetAccessPlan>());
        let path = LocalFileSystem::new().path_to_filesystem(&file.object_meta.location);
        match (rows, path) {
            (Some(rows), Ok(path)) => Box::new(Self {
                inner: reader,
                path,
                rows,
                metadata: None,
            }),
            _ => reader,
        }
    }
}

impl AsyncFileReader for PartReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        async move {
            if let Some(metadata) = &self.metadata
                && let Ok(file) = File::open(&self.path)
                && runs(&ranges).any(|start| waits_for_disk(&file, start))
            {
                let around = around(metadata, &self.rows, &ranges);
                // The volume's queue may be full: the kernel then waits for it to take a request.
                let asked = tokio::task::spawn_blocking(move || read_ahead(&file, &around));
                // Without it, the read below still reads the part's own pages.
                drop(asked.await);
            }
            self.inner.get_byte_ranges(ranges).await
        }
        .boxed()
    }

    fn get_metadata_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        self.inner.get_metadata_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move {
            let metadata = self.inner.get_metadata(options).await?;
            self.metadata = Some(Arc::clone(&metadata));
            Ok(metadata)
        }
        .boxed()
    }
}

/// The blocks around `ranges` of the file with `metadata`, of the column chunks that the ranges
/// hold all pages of which have any of the part's `rows`. The other parts read theirs alike, while
/// a part that skips pages, as its filter matches none of their rows, tells nothing of the others.
fn around(
    metadata: &ParquetMetaData,
    rows: &ParquetAccessPlan,
    ranges: &[Range<u64>],
) -> Vec<Range<u64>> {
    let mut blocks: Vec<Range<u64>> = vec![];
    for (group, access) in rows.inner().iter().enumerate() {
        let Some(rows) = one_run(access) else {
            continue;
        };
        let Some(row_group) = metadata.row_groups().get(group) else {
            continue;
        };
        for (index, column) in row_group.columns().iter().enumerate() {
            let (start, len) = column.byte_range();
            let chunk = start..start + len;
            let read = |within: &Range<u64>| {
                let overlap = |range: &Range<u64>| {
                    let end = range.end.min(within.end);
                    end.saturating_sub(range.start.max(within.start))
                };
                ranges.iter().map(overlap).sum::<u64>()
            };
            if read(&chunk) == 0 {
                continue;
            }
            let Some(offsets) = metadata.offset_index(group, index) else {
                continue;
            };
            // The pages that hold any of the rows, one after another in the chunk.
            let pages = offsets.page_locations();
            let first = pages.partition_point(|page| page.first_row_index <= rows.start);
            let end = pages.partition_point(|page| page.first_row_index < rows.end);
            let (Some(first), Some(last)) = (
                pages.get(first.saturating_sub(1)),
                end.checked_sub(1).and_then(|last| pages.get(last)),
            ) else {
                continue;
            };
            let own = first.offset as u64
                ..last.offset as u64 + u64::try_from(last.compressed_page_size).unwrap_or(0);
            if own.is_empty() || read(&own) < own.end - own.start {
                continue;
            }
            let around = (own.start / BLOCK * BLOCK).max(chunk.start)
                ..own.end.next_multiple_of(BLOCK).min(chunk.end);
            match blocks.last_mut() {
                Some(last) if last.end == around.start => last.end = around.end,
                _ => blocks.push(around),
            }
        }
    }
    blocks
}

/// Where each run of `ranges` that follow one another in the file starts.
fn runs(ranges: &[Range<u64>]) -> impl Iterator<Item = u64> + '_ {
    let mut end = None;
    ranges
        .iter()
        .filter(move |range| end.replace(range.end) != Some(range.start))
        .map(|range| range.start)
}

/// The rows that `access` selects of a row group if they follow one another and are not all.
fn one_run(access: &RowGroupAccess) -> Option<Range<i64>> {
    let RowGroupAccess::Selection(rows) = access else {
        return None;
    };
    if rows.as_mask().is_some() {
        return None;
    }
    let (mut at, mut run) = (0, None::<Range<i64>>);
    for selector in rows.iter() {
        let end = at + i64::try_from(selector.row_count).ok()?;
        if !selector.skip && end > at {
            run = match run {
                None => Some(at..end),
                Some(run) if run.end == at => Some(run.start..end),
                Some(_) => return None,
            };
        }
        at = end;
    }
    run
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::single_range_in_vec_init)]
mod tests {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::arrow_reader::{
        ArrowReaderMetadata, RowSelection, RowSelector,
    };
    use datafusion::parquet::file::metadata::PageIndexPolicy;
    use datafusion::parquet::file::properties::WriterProperties;
    use object_store::ObjectMeta;
    use object_store::path::Path;

    use super::*;

    const ROWS: usize = 400_000;

    /// A file of two row groups, of [`ROWS`] rows each in pages of 2,000, of a column of numbers
    /// and one of strings, neither of which compresses to much less than a block.
    fn file() -> (tempfile::NamedTempFile, Arc<ParquetMetaData>) {
        let written = tempfile::NamedTempFile::new().unwrap();
        let mixed = |row: usize| (row as i64).wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as i64);
        let numbers = Int64Array::from_iter_values((0..2 * ROWS).map(mixed));
        let texts =
            StringArray::from_iter_values((0..2 * ROWS).map(|row| format!("{:x}", mixed(row))));
        let batch = RecordBatch::try_from_iter([
            ("number", Arc::new(numbers) as _),
            ("text", Arc::new(texts) as _),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS))
            .set_data_page_row_count_limit(2_000)
            .set_write_batch_size(500)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            ArrowWriter::try_new(written.reopen().unwrap(), batch.schema(), Some(properties))
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let metadata = ArrowReaderMetadata::load(&written.reopen().unwrap(), options).unwrap();
        (written, Arc::clone(metadata.metadata()))
    }

    /// The bytes of the pages of `column` in row group `group` that hold any of `rows`.
    fn pages(
        metadata: &ParquetMetaData,
        group: usize,
        column: usize,
        rows: Range<i64>,
    ) -> Vec<Range<u64>> {
        let pages = metadata
            .offset_index(group, column)
            .unwrap()
            .page_locations();
        let ends = pages.iter().skip(1).map(|page| page.first_row_index);
        (pages.iter().zip(ends.chain([ROWS as i64])))
            .filter(|(page, end)| page.first_row_index < rows.end && rows.start < *end)
            .map(|(page, _)| {
                page.offset as u64..page.offset as u64 + page.compressed_page_size as u64
            })
            .collect()
    }

    /// A plan of the runs of `rows` of the second row group.
    fn plan(rows: &[Range<usize>]) -> ParquetAccessPlan {
        let mut selectors = vec![];
        let mut at = 0;
        for run in rows {
            selectors.push(RowSelector::skip(run.start - at));
            selectors.push(RowSelector::select(run.end - run.start));
            at = run.end;
        }
        selectors.push(RowSelector::skip(ROWS - at));
        ParquetAccessPlan::new(vec![
            RowGroupAccess::Skip,
            RowGroupAccess::Selection(RowSelection::from(selectors)),
        ])
    }

    #[test]
    fn a_part_asks_for_the_blocks_around_all_of_its_pages_of_a_column() {
        let (_file, metadata) = file();
        let part = plan(&[201_000..207_000]);
        let numbers = pages(&metadata, 1, 0, 201_000..207_000);
        assert_eq!(numbers.len(), 4);
        let chunk = |column: usize| {
            let (start, len) = metadata.row_group(1).column(column).byte_range();
            start..start + len
        };
        let blocks = around(&metadata, &part, &numbers);
        assert_eq!(blocks.len(), 1, "{blocks:?}");
        let block = &blocks[0];
        assert!(block.start <= numbers[0].start && numbers[3].end <= block.end);
        assert!(chunk(0).start <= block.start && block.end <= chunk(0).end);
        assert!(block.start.is_multiple_of(BLOCK) || block.start == chunk(0).start);
        assert!(block.end.is_multiple_of(BLOCK) || block.end == chunk(0).end);
        assert!(block.end - block.start > 4 * (numbers[3].end - numbers[0].start));

        // One look at the page cache tells whether the pages of a column wait for the disk.
        assert!(runs(&numbers).eq([numbers[0].start]));
        assert!(runs(&[0..5, 7..9, 9..12, 3..4]).eq([0, 7, 3]));

        // Those of each column that it reads.
        let mut both = numbers.clone();
        both.extend(pages(&metadata, 1, 1, 201_000..207_000));
        let blocks = around(&metadata, &part, &both);
        assert_eq!(blocks.len(), 2, "{blocks:?}");
        assert!(chunk(1).start <= blocks[1].start && blocks[1].end <= chunk(1).end);
    }

    #[test]
    fn a_part_that_skips_pages_or_reads_whole_row_groups_asks_for_no_more() {
        let (_file, metadata) = file();
        let numbers = pages(&metadata, 1, 0, 201_000..207_000);
        // Only some of its pages of the column, as a filter on another one matched rows of those.
        let part = plan(&[201_000..207_000]);
        assert!(around(&metadata, &part, &numbers[..2]).is_empty());
        // Rows apart.
        let apart = plan(&[201_000..203_000, 205_000..207_000]);
        assert!(around(&metadata, &apart, &numbers).is_empty());
        let whole = ParquetAccessPlan::new(vec![RowGroupAccess::Skip, RowGroupAccess::Scan]);
        let (start, len) = metadata.row_group(1).column(0).byte_range();
        assert!(around(&metadata, &whole, &[start..start + len]).is_empty());
    }

    #[tokio::test]
    async fn a_part_reads_its_pages_whether_or_not_the_page_cache_holds_them() {
        let (written, metadata) = file();
        let content = std::fs::read(written.path()).unwrap();
        let file = PartitionedFile::new_from_meta(ObjectMeta {
            location: Path::from_filesystem_path(written.path()).unwrap(),
            last_modified: Default::default(),
            size: content.len() as u64,
            e_tag: None,
            version: None,
        })
        .with_extension(plan(&[201_000..207_000]))
        .with_extension(ScanPart {
            index: 1,
            of: 4,
            together: true,
        });
        struct Whole(Vec<u8>, Arc<ParquetMetaData>);
        impl AsyncFileReader for Whole {
            fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
                let bytes = &self.0[range.start as usize..range.end as usize];
                futures::future::ok(Bytes::copy_from_slice(bytes)).boxed()
            }
            fn get_metadata<'a>(
                &'a mut self,
                _: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
                futures::future::ok(Arc::clone(&self.1)).boxed()
            }
        }
        let mut reader = PartReader::over(
            Box::new(Whole(content.clone(), Arc::clone(&metadata))),
            &file,
        );
        reader.get_metadata(None).await.unwrap();
        let ranges = pages(&metadata, 1, 0, 201_000..207_000);
        #[cfg(target_os = "linux")]
        {
            // A file system in memory keeps the pages all the same.
            written.as_file().sync_all().unwrap();
            let dropped = rustix::fs::Advice::DontNeed;
            rustix::fs::fadvise(written.as_file(), 0, None, dropped).unwrap();
        }
        for _ in 0..2 {
            let read = reader.get_byte_ranges(ranges.clone()).await.unwrap();
            for (bytes, range) in read.iter().zip(&ranges) {
                assert_eq!(bytes, &content[range.start as usize..range.end as usize]);
            }
        }
    }
}
