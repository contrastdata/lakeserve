//! The planned files of recent scans, kept for later scans of the same files: their groups, their
//! statistics and their row groups. None of it depends on what a query reads of the files, so a
//! dashboard's or a benchmark's queries over one table share it.
//!
//! The files are listed for every scan, and what is kept is taken only if the listing is the same,
//! file by file (see [`listed_alike`]).

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError, Weak};

use datafusion::execution::cache::cache_manager::FileStatisticsCache;
use datafusion_datasource::PartitionedFile;
use lakeserve_common_datafusion::scan::ParquetScanMetadata;
use lakeserve_memory::detached;
use object_store::ObjectStore;

use crate::listing::planner::ListFilesResult;
use crate::listing::table::ListingTableSource;

/// The scans whose files are kept: those of a few tables.
const MAX_SCANS: usize = 16;
/// The most of them over one table: a table whose files change with every scan, or whose queries
/// each read another partition, leaves the place of the others.
const MAX_SCANS_OF_TABLE: usize = 4;
/// The most files of a scan that is kept.
const MAX_FILES: usize = 4096;
/// The most sizes of columns in row groups that the files of a scan that is kept may hold: 4 MiB.
const MAX_COLUMN_SIZES: usize = 512 * 1024;

static KEPT: LazyLock<Mutex<VecDeque<Arc<KeptFiles>>>> = LazyLock::new(Mutex::default);

/// What the planned files of a scan depend on besides the listing.
pub(super) struct FilesKey<'a> {
    pub source: &'a ListingTableSource,
    /// The store that lists and reads the files. Sessions share the store of local files; one that
    /// reads with credentials of its own has its own store, and takes nothing of others.
    pub store: &'a Arc<dyn ObjectStore>,
    /// The cache that the files' statistics come from: the server's, or one of the session if
    /// `parquet.file_statistics_cache.type` says so, and then so is what is kept.
    pub statistics: &'a Arc<FileStatisticsCache>,
    /// `datafusion.optimizer.preserve_file_partitions`, which decides how the files are grouped.
    pub preserve_file_partitions: usize,
}

/// The planned files of one scan.
pub(super) struct KeptFiles {
    source: ListingTableSource,
    /// Held weakly: a store lives no longer for it, and no other store can have its address.
    store: Weak<dyn ObjectStore>,
    statistics: Weak<FileStatisticsCache>,
    preserve_file_partitions: usize,
    /// The files as they were listed, by path.
    listed: Vec<PartitionedFile>,
    planned: ListFilesResult,
}

impl KeptFiles {
    pub(super) fn planned(&self) -> &ListFilesResult {
        &self.planned
    }

    fn is_for(&self, key: &FilesKey<'_>) -> bool {
        std::ptr::addr_eq(self.store.as_ptr(), Arc::as_ptr(key.store))
            && std::ptr::addr_eq(self.statistics.as_ptr(), Arc::as_ptr(key.statistics))
            && self.preserve_file_partitions == key.preserve_file_partitions
            && self.source.plans_as(key.source)
    }
}

fn kept() -> MutexGuard<'static, VecDeque<Arc<KeptFiles>>> {
    KEPT.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The kept scans that `key` may take, latest first: several if they pruned other partitions.
pub(super) fn candidates(key: &FilesKey<'_>) -> Vec<Arc<KeptFiles>> {
    let kept: Vec<_> = kept().iter().cloned().collect();
    kept.into_iter().filter(|kept| kept.is_for(key)).collect()
}

/// The scan of `candidates` that listed what `listed` holds, sorted by path.
pub(super) fn find(
    candidates: &[Arc<KeptFiles>],
    listed: &[PartitionedFile],
) -> Option<Arc<KeptFiles>> {
    let found = candidates
        .iter()
        .find(|kept| listed_alike(&kept.listed, listed))?;
    let mut scans = kept();
    // The scan is the last to be let go of now.
    if let Some(at) = scans.iter().position(|kept| Arc::ptr_eq(kept, found))
        && at > 0
        && let Some(kept) = scans.remove(at)
    {
        scans.push_front(kept);
    }
    Some(Arc::clone(found))
}

/// Keeps the `planned` files of a scan that listed `listed`, sorted by path, unless they are too
/// many.
pub(super) fn keep(
    key: &FilesKey<'_>,
    listed: Vec<PartitionedFile>,
    planned: &ListFilesResult,
) -> Option<Arc<KeptFiles>> {
    if listed.len() > MAX_FILES || column_sizes(planned) > MAX_COLUMN_SIZES {
        return None;
    }
    // Allocated for no query, as later ones use it, and what goes was allocated so too.
    detached(|| {
        let new = Arc::new(KeptFiles {
            source: key.source.clone(),
            store: Arc::downgrade(key.store),
            statistics: Arc::downgrade(key.statistics),
            preserve_file_partitions: key.preserve_file_partitions,
            listed,
            planned: planned.clone(),
        });
        let mut gone = vec![];
        {
            let mut scans = kept();
            // Files of a store or cache that went with its session serve no scan any more.
            let (live, dead): (VecDeque<_>, VecDeque<_>) = scans.drain(..).partition(|kept| {
                kept.store.strong_count() > 0 && kept.statistics.strong_count() > 0
            });
            *scans = live;
            gone.extend(dead);
            let mut of_table = 0;
            let (stay, go): (VecDeque<_>, VecDeque<_>) = scans.drain(..).partition(|kept| {
                if !kept.is_for(key) {
                    return true;
                }
                // Scans that ran at once may each keep the same files.
                let again = listed_alike(&kept.listed, &new.listed);
                of_table += usize::from(!again);
                !again && of_table < MAX_SCANS_OF_TABLE
            });
            *scans = stay;
            gone.extend(go);
            if scans.len() == MAX_SCANS {
                gone.extend(scans.pop_back());
            }
            scans.push_front(Arc::clone(&new));
        }
        // Freed without the lock.
        drop(gone);
        Some(new)
    })
}

/// Whether two listings, each sorted by path, found the same files: with the same sizes, times,
/// tags and versions, in the same partitions.
fn listed_alike(a: &[PartitionedFile], b: &[PartitionedFile]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            a.object_meta == b.object_meta && a.partition_values == b.partition_values
        })
}

/// How many sizes of columns the row groups of the files hold, which is most of what is kept
/// besides the statistics that the cache of statistics holds as well.
fn column_sizes(planned: &ListFilesResult) -> usize {
    planned
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .filter_map(|file| file.extensions.get::<ParquetScanMetadata>())
        .map(|metadata| {
            // Two sizes of the pages of each column, if its file has an offset index.
            let lists = 1 + 2 * usize::from(metadata.pages.is_some());
            metadata.row_groups.len() * metadata.columns.len() * lists
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::Session;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::cache::cache_manager::CacheManagerConfig;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::SessionContext;
    use datafusion_common::parsers::CompressionTypeVariant;
    use datafusion_common::{Constraints, Result, internal_err};
    use datafusion_datasource::{ListingTableUrl, TableSchema};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};

    use super::*;
    use crate::formats::parquet::ParquetFormatFactory;
    use crate::listing::planner::list_files_for_scan;
    use crate::listing::source::FormatFactory;
    use crate::listing::table::ListingTableSourceConfig;

    /// A session over `store` that lists files anew for each scan, as tests change them.
    fn session(store: Arc<InMemory>) -> Result<SessionContext> {
        let caches = CacheManagerConfig::default().with_list_files_cache_limit(0);
        let runtime = RuntimeEnvBuilder::new()
            .with_cache_manager(caches)
            .build_arc()?;
        let ctx = SessionContext::new_with_state(
            SessionStateBuilder::new_with_default_features()
                .with_runtime_env(runtime)
                .build(),
        );
        let url = ListingTableUrl::parse("memory:///")?.object_store();
        let url: &url::Url = url.as_ref();
        ctx.register_object_store(url, store);
        Ok(ctx)
    }

    async fn write(store: &InMemory, path: &str, rows: i64) -> Result<()> {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_from_iter([("a", values)])?;
        let mut writer = ArrowWriter::try_new(vec![], batch.schema(), None)?;
        writer.write(&batch)?;
        let data = writer.into_inner()?;
        store.put(&Path::from(path), PutPayload::from(data)).await?;
        Ok(())
    }

    /// The files of `t`, in directories `p=..`, read in `target_partitions` groups.
    fn table(ctx: &SessionContext, target_partitions: usize) -> Result<ListingTableSource> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let partition = Arc::new(Field::new("p", DataType::Utf8, true));
        ListingTableSource::try_new(ListingTableSourceConfig {
            table_paths: vec![ListingTableUrl::parse("memory:///t/")?],
            schema: TableSchema::builder(schema)
                .with_table_partition_cols(vec![partition])
                .build(),
            constraints: Constraints::default(),
            file_sort_order: vec![],
            collect_stat: true,
            target_partitions,
            read_format: Arc::new(ParquetFormatFactory::read(&ctx.state(), vec![])?),
            path_glob_filter: None,
            compression: CompressionTypeVariant::UNCOMPRESSED,
        })
    }

    async fn plan(
        ctx: &SessionContext,
        source: &ListingTableSource,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<ListFilesResult> {
        let state = ctx.state();
        list_files_for_scan(source, &state as &dyn Session, filters, limit).await
    }

    /// Whether the second scan took the planned files of the first, rather than equal ones.
    fn taken(first: &ListFilesResult, second: &ListFilesResult) -> bool {
        let file = |planned: &ListFilesResult| {
            planned.file_groups[0]
                .iter()
                .next()
                .map(|file| file as *const PartitionedFile)
        };
        file(first) == file(second)
    }

    fn paths(planned: &ListFilesResult) -> Vec<String> {
        let files = planned.file_groups.iter().flat_map(|group| group.iter());
        files.map(|file| file.path().to_string()).collect()
    }

    fn rows(planned: &ListFilesResult) -> Vec<Option<usize>> {
        let files = planned.file_groups.iter().flat_map(|group| group.iter());
        files
            .map(|file| file.statistics.as_ref()?.num_rows.get_value().copied())
            .collect()
    }

    #[tokio::test]
    async fn a_scan_takes_the_planned_files_until_a_file_changes() -> Result<()> {
        let store = Arc::new(InMemory::new());
        write(&store, "t/p=1/a.parquet", 3).await?;
        write(&store, "t/p=1/b.parquet", 4).await?;
        let ctx = session(Arc::clone(&store))?;
        let source = table(&ctx, 1)?;

        let first = plan(&ctx, &source, &[], None).await?;
        assert_eq!(rows(&first), [Some(3), Some(4)]);
        let planned = first.file_groups[0].iter().next();
        assert!(planned.is_some_and(|f| f.extensions.get::<ParquetScanMetadata>().is_some()));
        // Another source over the same files, as each query has its own.
        let second = plan(&ctx, &table(&ctx, 1)?, &[], None).await?;
        assert!(taken(&first, &second));
        assert_eq!(format!("{first:?}"), format!("{second:?}"));

        // A file is written again, one is added and one removed.
        write(&store, "t/p=1/a.parquet", 5).await?;
        let written = plan(&ctx, &source, &[], None).await?;
        assert!(!taken(&first, &written));
        assert_eq!(rows(&written), [Some(5), Some(4)]);
        write(&store, "t/p=1/c.parquet", 6).await?;
        let added = plan(&ctx, &source, &[], None).await?;
        assert_eq!(rows(&added), [Some(5), Some(4), Some(6)]);
        store.delete(&Path::from("t/p=1/a.parquet")).await?;
        let removed = plan(&ctx, &source, &[], None).await?;
        assert_eq!(rows(&removed), [Some(4), Some(6)]);
        assert!(taken(&removed, &plan(&ctx, &source, &[], None).await?));
        Ok(())
    }

    #[tokio::test]
    async fn scans_of_other_partitions_groups_and_limits_are_told_apart() -> Result<()> {
        let store = Arc::new(InMemory::new());
        write(&store, "t/p=1/a.parquet", 3).await?;
        write(&store, "t/p=2/b.parquet", 4).await?;
        let ctx = session(store)?;
        let source = table(&ctx, 1)?;

        let all = plan(&ctx, &source, &[], None).await?;
        let one = plan(&ctx, &source, &[col("p").eq(lit("1"))], None).await?;
        let two = plan(&ctx, &source, &[col("p").eq(lit("2"))], None).await?;
        assert_eq!(paths(&one), ["t/p=1/a.parquet"]);
        assert_eq!(paths(&two), ["t/p=2/b.parquet"]);
        // Each finds its own files again, among those kept of the table.
        assert!(taken(&all, &plan(&ctx, &source, &[], None).await?));
        let again = plan(&ctx, &source, &[lit("1").eq(col("p"))], None).await?;
        assert!(taken(&one, &again));

        assert_eq!(all.file_groups.len(), 1);
        let split = plan(&ctx, &table(&ctx, 2)?, &[], None).await?;
        assert_eq!(split.file_groups.len(), 2);

        // A scan that stops at its limit takes no whole listing, and leaves none.
        let limited = plan(&ctx, &source, &[], Some(1)).await?;
        assert!(!taken(&all, &limited));
        assert_eq!(paths(&limited).len(), 1);
        assert!(taken(&all, &plan(&ctx, &source, &[], None).await?));
        Ok(())
    }

    #[tokio::test]
    async fn a_store_takes_nothing_of_another() -> Result<()> {
        let store = Arc::new(InMemory::new());
        write(&store, "t/p=1/a.parquet", 3).await?;
        // The same objects, with the same times and tags.
        let other = Arc::new(store.fork());
        let (ctx, other) = (session(store)?, session(other)?);
        let first = plan(&ctx, &table(&ctx, 1)?, &[], None).await?;
        let second = plan(&other, &table(&other, 1)?, &[], None).await?;
        assert_eq!(paths(&first), paths(&second));
        assert!(!taken(&first, &second));
        Ok(())
    }

    #[tokio::test]
    async fn a_table_whose_files_change_leaves_the_place_of_others() -> Result<()> {
        let store = Arc::new(InMemory::new());
        write(&store, "t/p=1/a.parquet", 3).await?;
        let ctx = session(Arc::clone(&store))?;
        let source = table(&ctx, 1)?;
        for rows in 1..=6 {
            write(&store, "t/p=1/b.parquet", rows).await?;
            plan(&ctx, &source, &[], None).await?;
        }
        let store: Arc<dyn ObjectStore> = ctx
            .runtime_env()
            .object_store(ListingTableUrl::parse("memory:///")?.object_store())?;
        let threshold = ctx
            .state()
            .config_options()
            .optimizer
            .preserve_file_partitions;
        let statistics = ctx.runtime_env().cache_manager.get_file_statistic_cache();
        let Some(statistics) = statistics else {
            return internal_err!("the cache of statistics is on by default");
        };
        let key = FilesKey {
            source: &source,
            store: &store,
            statistics: &statistics,
            preserve_file_partitions: threshold,
        };
        assert_eq!(candidates(&key).len(), MAX_SCANS_OF_TABLE);

        // Two scans that ran at once keep the same files once.
        let planned = plan(&ctx, &source, &[], None).await?;
        let listed = candidates(&key)[0].listed.clone();
        keep(&key, listed, &planned);
        let kept = candidates(&key);
        assert_eq!(kept.len(), MAX_SCANS_OF_TABLE);
        assert!(!listed_alike(&kept[0].listed, &kept[1].listed));
        Ok(())
    }
}
