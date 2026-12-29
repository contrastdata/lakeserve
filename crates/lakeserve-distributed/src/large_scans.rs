//! Scans larger than the block cache, which read through it without filling it: what they would
//! cache would only evict what it holds, and StarRocks fills its data cache from no full-table
//! scan for the same reason.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::physical_plan::{FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::scan::{
    ColumnBytes, ParquetReaderFactoryProvider, ParquetScanMetadata, large_scan_reader_factory,
    parquet_scan, planning_files_ahead, read_columns,
};
use lakeserve_execution::options::LakeserveOptions;

/// `plan` with each Parquet scan that reads more than the session's reader factory provider sets
/// apart reading through the reader factory of such scans.
pub(crate) fn large_scans_apart(
    config: &SessionConfig,
    runtime: &RuntimeEnv,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some((scan, source)) = parquet_scan(&node) else {
            return Ok(Transformed::no(node));
        };
        let store = runtime.object_store(&scan.object_store_url)?;
        let bytes = read_bytes(scan);
        // A scan of a store that a read registered with storage credentials of its own keeps
        // its uncached reader: none of the shared caches.
        let Some(factory) = large_scan_reader_factory(
            config,
            &scan.object_store_url,
            store,
            &runtime.cache_manager,
            bytes,
        ) else {
            return Ok(Transformed::no(node));
        };
        let source = source.clone().with_parquet_file_reader_factory(factory);
        let scan = FileScanConfigBuilder::from(scan.clone())
            .with_source(Arc::new(source))
            .build();
        Ok(Transformed::yes(
            DataSourceExec::from_data_source(scan) as Arc<dyn ExecutionPlan>
        ))
    })
    .map(|t| t.data)
}

/// The most files a scan's streams plan ahead by their size, as DataFusion's default
/// `file_stream_max_lookahead`, which bounds them in any case.
const MAX_FILES_AHEAD: usize = 16;

/// `plan` with each Parquet scan whose reader factory plans files ahead, as the block cache's does,
/// whose fetches hold no memory of their own, planning as many ahead as keep the scan's share of
/// the bytes in flight: the session's `scan_bytes_in_flight`, or else what the block cache
/// measures of its store (`BlockCache::bytes_in_flight`), divided between the scan's streams.
/// More for small files, which each cost a request however few bytes they hold, as ClickHouse
/// bounds its prefetches by bytes (`filesystem_prefetch_max_memory_usage`) rather than files; as
/// many as the factory plans for large files.
pub(crate) fn files_ahead_by_size(
    config: &SessionConfig,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let configured = LakeserveOptions::of(config.options())?
        .distributed
        .scan_bytes_in_flight;
    let in_flight = match configured {
        0 => match config
            .get_extension::<ParquetReaderFactoryProvider>()
            .and_then(|provider| provider.bytes_in_flight.clone())
        {
            Some(measured) => measured(),
            None => return Ok(plan),
        },
        bytes => bytes,
    };
    let most = config
        .options()
        .execution
        .file_stream_max_lookahead
        .min(MAX_FILES_AHEAD);
    plan.transform_up(|node| {
        let Some((scan, source)) = parquet_scan(&node) else {
            return Ok(Transformed::no(node));
        };
        let Some(factory) = source.parquet_file_reader_factory() else {
            return Ok(Transformed::no(node));
        };
        let Some(files) = files_ahead(scan, factory.files_ahead(), in_flight, most) else {
            return Ok(Transformed::no(node));
        };
        let factory = planning_files_ahead(Arc::clone(factory), files);
        let source = source.clone().with_parquet_file_reader_factory(factory);
        let scan = FileScanConfigBuilder::from(scan.clone())
            .with_source(Arc::new(source))
            .build();
        Ok(Transformed::yes(
            DataSourceExec::from_data_source(scan) as Arc<dyn ExecutionPlan>
        ))
    })
    .map(|t| t.data)
}

/// The files, or file ranges, that each stream of `scan` plans ahead to keep its share of
/// `in_flight` bytes, of what the scan reads of one, if more than the `planned` of its reader
/// factory, which plans more than one ahead; at most `most`. `None` to leave the factory as it is.
fn files_ahead(
    scan: &FileScanConfig,
    planned: usize,
    in_flight: u64,
    most: usize,
) -> Option<usize> {
    if planned <= 1 {
        return None;
    }
    // A stream plans ahead the entries of its group, which may be ranges of a file each.
    let entries = scan
        .file_groups
        .iter()
        .map(|group| group.len())
        .sum::<usize>() as u64;
    let streams = scan
        .file_groups
        .iter()
        .filter(|group| !group.is_empty())
        .count() as u64;
    let per_entry = read_bytes(scan).div_ceil(entries.max(1)).max(1);
    let per_stream = in_flight / streams.max(1);
    // No more than a stream's share of the entries: further ahead, it would plan its
    // siblings' entries, which the scan's shared queue then holds back from them.
    let share = usize::try_from(entries / streams.max(1)).unwrap_or(usize::MAX);
    let ahead = usize::try_from(per_stream / per_entry)
        .unwrap_or(usize::MAX)
        .min(most)
        .min(share);
    (ahead > planned).then_some(ahead)
}

/// The bytes that `scan` reads: of the columns it reads in the row groups of its file ranges, by
/// the row groups that planning attached to a file, else of its ranges.
fn read_bytes(scan: &FileScanConfig) -> u64 {
    let columns = read_columns(scan);
    let columns = columns
        .as_ref()
        .map(|columns| columns.iter().map(String::as_str).collect::<Vec<_>>());
    let mut bytes = ColumnBytes::new(columns.as_deref());
    scan.file_groups
        .iter()
        .flat_map(|group| group.iter())
        .map(|file| {
            let range = match &file.range {
                Some(range) => range.start.max(0) as u64..range.end.max(0) as u64,
                None => 0..file.object_meta.size,
            };
            let Some(metadata) = file.extensions.get::<ParquetScanMetadata>() else {
                return range.end - range.start;
            };
            // A row group belongs to the range its first page is in.
            (metadata.row_groups.iter().enumerate())
                .filter(|(_, group)| u64::try_from(group.offset).is_ok_and(|o| range.contains(&o)))
                .map(|(index, _)| bytes.read(metadata, index))
                .sum()
        })
        .sum()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::FileGroup;
    use datafusion::datasource::physical_plan::parquet::{
        CachedParquetFileReaderFactory, ParquetFileReaderFactory,
    };
    use datafusion::object_store::local::LocalFileSystem;
    use datafusion::prelude::SessionContext;
    use lakeserve_common_datafusion::scan::{ParquetReaderFactoryProvider, ParquetRowGroup};

    use super::*;
    use crate::test::parquet_scan_of;

    /// A file of row groups of `sizes` bytes, each after the last, and its metadata.
    fn planned_file(name: &str, sizes: &[u64]) -> PartitionedFile {
        let mut offset = 4;
        let row_groups = sizes
            .iter()
            .map(|&size| {
                let group = ParquetRowGroup {
                    offset,
                    compressed_size: size,
                    num_rows: 10,
                    column_sizes: vec![size],
                };
                offset += size as i64;
                group
            })
            .collect();
        let file = PartitionedFile::new(name.to_string(), offset as u64 + 100);
        file.with_extension(ParquetScanMetadata {
            dictionaries: None,
            row_groups,
            columns: vec!["a".to_string()].into(),
        })
    }

    /// Each stream plans ahead as many entries as hold its share of the bytes in flight, of what
    /// the scan reads of an entry: many of small files, as many as the factory plans of large
    /// ones, none more for a factory that plans one ahead.
    #[test]
    fn streams_plan_ahead_their_share_of_the_bytes_in_flight() {
        // `count` files of `size` bytes in one stream.
        let files = |count: usize, size: u64| {
            let scan = parquet_scan_of(
                (0..count)
                    .map(|i| PartitionedFile::new(format!("f{i}"), size))
                    .collect(),
                None,
            );
            parquet_scan(&scan).map(|(config, _)| config.clone())
        };
        let in_flight = 32 << 20;
        let small = files(200, 20_000).unwrap();
        assert_eq!(files_ahead(&small, 2, in_flight, 16), Some(16));
        let medium = files(200, 4 << 20).unwrap();
        assert_eq!(files_ahead(&medium, 2, in_flight, 16), Some(8));
        let large = files(4, 64 << 20).unwrap();
        assert_eq!(files_ahead(&large, 2, in_flight, 16), None);
        // A factory that plans no file ahead holds what it fetches: it is left as it is.
        assert_eq!(files_ahead(&small, 1, in_flight, 16), None);
        assert_eq!(files_ahead(&small, 2, 0, 16), None);
        // No more than a stream's share of the entries: 4 files in 2 streams plan 2 ahead,
        // as the factory does.
        let few = files(4, 20_000)
            .map(|mut scan| {
                let all = scan.file_groups[0].files().to_vec();
                scan.file_groups = vec![
                    FileGroup::new(all[..2].to_vec()),
                    FileGroup::new(all[2..].to_vec()),
                ];
                scan
            })
            .unwrap();
        assert_eq!(files_ahead(&few, 2, in_flight, 16), None);
        // The streams of a scan share what is in flight; a file's ranges count one each.
        let mut split = medium.clone();
        split.file_groups = vec![
            FileGroup::new(medium.file_groups[0].files()[..100].to_vec()),
            FileGroup::new(medium.file_groups[0].files()[100..].to_vec()),
        ];
        assert_eq!(files_ahead(&split, 2, in_flight, 16), Some(4));
        let ranges = files(1, 64 << 20)
            .map(|mut scan| {
                let file = scan.file_groups[0].files()[0].clone();
                scan.file_groups = vec![FileGroup::new(
                    (0..16)
                        .map(|i| file.clone().with_range(i * (4 << 20), (i + 1) * (4 << 20)))
                        .collect(),
                )];
                scan
            })
            .unwrap();
        assert_eq!(files_ahead(&ranges, 2, in_flight, 16), Some(8));
    }

    #[test]
    fn a_scan_reads_the_row_groups_of_its_ranges_or_else_the_ranges() {
        // The ranges hold the first two row groups and the third of the first file.
        let first = planned_file("a", &[10, 20, 40]);
        let second = planned_file("a", &[10, 20, 40]).with_range(34, 200);
        let plain = PartitionedFile::new("b".to_string(), 1000).with_range(0, 500);
        let scan = parquet_scan_of(vec![first.with_range(0, 34), second, plain], None);
        let (config, _) = parquet_scan(&scan).unwrap();
        assert_eq!(read_bytes(config), 30 + 40 + 500);
    }

    #[test]
    fn scans_larger_than_the_bound_read_through_the_factory_of_large_scans() {
        let store: Arc<dyn datafusion::object_store::ObjectStore> =
            Arc::new(LocalFileSystem::new());
        let factory = |store| -> Arc<dyn ParquetFileReaderFactory> {
            Arc::new(CachedParquetFileReaderFactory::new(
                store,
                SessionContext::new()
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
            ))
        };
        let large = factory(Arc::clone(&store));
        let provider = ParquetReaderFactoryProvider {
            create: Arc::new(move |store, _, _| factory(store)),
            manages_io: true,
            large_scans: Some((
                100,
                Arc::new({
                    let large = Arc::clone(&large);
                    move |_, _, _| Arc::clone(&large)
                }),
            )),
            bytes_in_flight: None,
            read_room: None,
            cached_bytes: None,
            probe_cache: None,
        };
        let config = SessionConfig::new().with_extension(Arc::new(provider));
        let runtime = SessionContext::new().runtime_env();
        let factory_of = |files: Vec<PartitionedFile>| {
            let plan = large_scans_apart(&config, &runtime, parquet_scan_of(files, None)).unwrap();
            let (_, source) = parquet_scan(&plan).unwrap();
            source.parquet_file_reader_factory().cloned()
        };
        let small = factory_of(vec![PartitionedFile::new("a".to_string(), 100)]);
        assert!(small.is_none());
        let scan = factory_of(vec![PartitionedFile::new("a".to_string(), 101)]);
        assert!(Arc::ptr_eq(&scan.unwrap(), &large));
    }
}
