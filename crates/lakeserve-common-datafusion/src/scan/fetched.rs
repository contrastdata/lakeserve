//! What a scan of a Parquet file reads, by its footer, and how much of it the cache that its
//! readers read through holds: the rest it fetches from its store.

use std::ops::Range;
use std::sync::Arc;

use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::parquet::file::metadata::ParquetMetaData;

/// The footer of `file` that `footers` holds, if it is the footer of the file as it is now.
pub fn cached_footer(
    footers: &FileMetadataCache,
    file: &PartitionedFile,
) -> Option<Arc<ParquetMetaData>> {
    let entry = footers
        .get(&file.object_meta.location)
        .filter(|entry| entry.is_valid_for(&file.object_meta))?;
    let footer = entry
        .file_metadata
        .as_any()
        .downcast_ref::<CachedParquetMetaData>()?;
    Some(Arc::clone(footer.parquet_metadata()))
}

/// The byte ranges of the chunks of the top-level `columns` (all, if `None`) of the row groups of
/// `footer` that start in `range`, as a scan of the range reads them.
pub fn chunk_ranges(
    footer: &ParquetMetaData,
    range: Option<&FileRange>,
    columns: Option<&[String]>,
) -> Vec<Range<u64>> {
    let schema = footer.file_metadata().schema_descr();
    let leaves: Vec<usize> = (0..schema.num_columns())
        .filter(|&leaf| {
            let column = schema.column(leaf);
            let root = column.path().parts()[0].as_str();
            columns.is_none_or(|columns| columns.iter().any(|column| column == root))
        })
        .collect();
    footer
        .row_groups()
        .iter()
        .filter(|group| {
            let start = group
                .columns()
                .iter()
                .map(|chunk| chunk.byte_range().0)
                .min();
            range.is_none_or(|range| {
                start.is_some_and(|start| {
                    i64::try_from(start)
                        .is_ok_and(|start| (range.start..range.end).contains(&start))
                })
            })
        })
        .flat_map(|group| {
            leaves.iter().map(|&leaf| {
                let (start, length) = group.column(leaf).byte_range();
                start..start + length
            })
        })
        .collect()
}

/// The bytes that a scan of `file` reading the top-level `columns` (all, if `None`) reads, and of
/// them those that it fetches from its store, which `cached` does not hold of the ranges it is
/// given; by the file's footer in `footers`, `None` if they do not hold it.
pub fn read_and_fetched(
    footers: &FileMetadataCache,
    file: &PartitionedFile,
    columns: Option<&[String]>,
    cached: impl FnOnce(&[Range<u64>]) -> u64,
) -> Option<(u64, u64)> {
    let footer = cached_footer(footers, file)?;
    let ranges = chunk_ranges(&footer, file.range.as_ref(), columns);
    let read = ranges
        .iter()
        .map(|range| range.end - range.start)
        .sum::<u64>();
    Some((read, read.saturating_sub(cached(&ranges))))
}
