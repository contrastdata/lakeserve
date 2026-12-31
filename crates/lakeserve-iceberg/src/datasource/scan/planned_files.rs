//! The files a scan reads, planned: the output of the scan's query over its snapshot's files
//! relation, before the query reads any of them. It depends on the snapshot, the scan's filters,
//! limit, top-N and projection, and the session's options alone, so a server keeps it as an
//! artifact of the plans of its queries (see [`PlanArtifacts`]), and a later query whose scan
//! asks the same of the same snapshot takes it instead of planning the files again: the cached
//! subresult of a files query, as a planner that plans scans as queries over files keeps it.
//!
//! Where planning them again would find the same, the files are kept as one scan reads them (see
//! [`PlannedFiles::layout`]): files are immutable, so a later scan reads them as they are, grouped
//! again only for a session of other partitions. Otherwise, as where Bloom filters are probed, what
//! planning finds is planned for each use.
//!
//! What a query attaches of its own is attached to each use: the reader of the files' position
//! deletes, and the frequent values and column groups that its estimates read. The rows that the
//! scan's filters keep of a small table, which planning runs them on once, are kept with the
//! files. Each use of a
//! kept layout begins a scan of the column groups its files share, so that the groups its
//! estimates want are noted again for it.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::mem::size_of;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use datafusion::arrow::array::Array;
use datafusion::catalog::Session;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Result, ScalarValue, Statistics, plan_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::logical_expr::Expr;
use datafusion::object_store::path::Path;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::fingerprint::{Fingerprint, Fingerprinter};
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use lakeserve_common_datafusion::fingerprint::salt_in;
use lakeserve_common_datafusion::options::lakeserve_option_or;
use lakeserve_common_datafusion::scan::{
    ColumnSamples, FileBucket, FileBuckets, FilterSample, ParquetScanMetadata, PlannedReads,
};
use lakeserve_common_datafusion::statistics::estimates_unread;

use super::IcebergScan;
use crate::datasource::equality_deletes::FileEqualityDeletes;
use crate::datasource::partition_defaults::IdentityPartitionDefaults;
use crate::datasource::position_deletes::PositionDeletes;
use crate::spec::delete_index::PositionDeleteFile;

/// The version of what planned files hold: a change to what planning attaches to them, or to
/// how it plans them, changes it, so that no query takes files planned another way.
const VERSION: u64 = 5;

/// A count of the bytes of the map of a planned file's extensions and of their entries.
const EXTENSIONS_BYTES: usize = 512;

/// A count of the bytes of a filter.
const FILTER_BYTES: usize = 256;

/// The planning of a scan's files, or the scan it is answered by.
pub(super) enum ScannedFiles {
    /// Every projected column of every file holds one value: the scan of those values.
    Constant(Arc<dyn ExecutionPlan>),
    Planned(Arc<PlannedFiles>),
}

/// What a scan returns that metadata answers, so that it reads no file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    /// Nothing: its filters rule every file out.
    Nothing,
    /// The rows of files that hold one value in each column that the scan returns.
    Constants,
}

/// The files of a scan without equality deletes, planned from their manifest entries.
#[derive(Debug)]
pub struct PlannedFiles {
    /// What the scan returns if it reads none of the files, which are then none: planning it
    /// again, from the same metadata, gives the same.
    pub(super) answer: Option<Answer>,
    /// The scan's filters, which the files were planned for.
    pub(super) filters: Vec<Expr>,
    /// The filters that some file does not show every row to pass, which the scan applies.
    pub(super) residual_filters: Vec<Expr>,
    /// Those of them that the scan's source tests as it reads, under a filter of its own.
    pub(super) pushdown_filters: Vec<Expr>,
    /// The files, each with its statistics, bounds, partition defaults, buckets and table.
    pub(super) files: Vec<PartitionedFile>,
    /// The position deletes of the files that have some.
    pub(super) deletes: Vec<FileDeletes>,
    /// The scan's statistics.
    pub(super) statistics: Statistics,
    /// Whether no file counts a NaN in a floating-point column.
    pub(super) nan_free: bool,
    /// The files as one scan reads them, in groups for the partitions of the session that planned
    /// them first, if planning them again would plan them alike (see [`Self::layout`]).
    pub(super) layout: OnceLock<Layout>,
    /// Where the layout's files are, by the hash of their file names, once a scan that selects
    /// some of them takes them (see [`Self::file_named`]).
    pub(super) by_path: OnceLock<HashMap<u64, Vec<(u32, u32)>>>,
    /// The rows of the table that the filters the scan applies keep, once planning ran them
    /// (see `IcebergScan::filter_sample`): none if it ran none.
    pub(super) filter_sample: OnceLock<Option<Arc<FilterSample>>>,
}

/// The planned files of a scan as one Parquet scan reads them.
#[derive(Debug)]
pub(super) struct Layout {
    /// The partitions of the session the groups were made for.
    pub partitions: usize,
    pub groups: Vec<FileGroup>,
    /// The bytes of the groups' files.
    bytes: usize,
}

/// A count of the bytes of a planned file: its statistics, shared with its bounds, its
/// extensions, boxed in a map, and their contents.
fn file_bytes(file: &PartitionedFile) -> usize {
    let scalar = |value: &Precision<ScalarValue>| value.get_value().map_or(0, ScalarValue::size);
    let statistics = |statistics: &Statistics| {
        size_of::<Statistics>()
            + statistics
                .column_statistics
                .iter()
                .map(|column| {
                    size_of::<ColumnStatistics>()
                        + scalar(&column.min_value)
                        + scalar(&column.max_value)
                        + scalar(&column.sum_value)
                })
                .sum::<usize>()
    };

    let buckets = file.extensions.get::<FileBuckets>().map_or(0, |buckets| {
        buckets
            .0
            .iter()
            .map(|bucket| size_of::<FileBucket>() + bucket.column.len() + bucket.function.len())
            .sum()
    });
    let defaults = file
        .extensions
        .get::<IdentityPartitionDefaults>()
        .map_or(0, IdentityPartitionDefaults::heap_size);
    // The row groups that planning a file's footer finds.
    let layout = file
        .extensions
        .get::<ParquetScanMetadata>()
        .map_or(0, |metadata| {
            metadata
                .columns
                .iter()
                .map(|column| 24 + column.len())
                .sum::<usize>()
                + metadata
                    .row_groups
                    .iter()
                    .map(|group| 48 + 8 * group.column_sizes.len())
                    .sum::<usize>()
        });
    // What a lookup read of the file, for its scans to start from, and the samples of its columns.
    let reads = file.extensions.get::<PlannedReads>().map_or(0, |planned| {
        let blocks = planned.reads.iter().map(|(_, block)| block.len());
        planned.metadata.memory_size() + blocks.sum::<usize>()
    });
    let samples = file.extensions.get::<ColumnSamples>().map_or(0, |samples| {
        let values = samples.0.iter();
        values
            .map(|(column, values)| column.len() + values.get_array_memory_size())
            .sum()
    });
    // The statistics are shared with the bounds; the extensions are boxed in a map.
    size_of::<PartitionedFile>()
        + file.object_meta.location.as_ref().len()
        + file
            .partition_values
            .iter()
            .map(ScalarValue::size)
            .sum::<usize>()
        + file.statistics.as_deref().map_or(0, statistics)
        + buckets
        + defaults
        + layout
        + reads
        + samples
        + EXTENSIONS_BYTES
}

/// The deletes of one of the planned files.
#[derive(Debug)]
pub(super) struct FileDeletes {
    /// The file's place among the planned files.
    pub index: usize,
    pub data_file_path: String,
    pub delete_files: Vec<PositionDeleteFile>,
    pub equality: Option<FileEqualityDeletes>,
}

impl PlannedFiles {
    /// The planned files of a scan with `filters` that metadata answers.
    pub(super) fn answered(filters: &[Expr], answer: Answer) -> Self {
        Self {
            answer: Some(answer),
            filters: filters.to_vec(),
            residual_filters: vec![],
            pushdown_filters: vec![],
            files: vec![],
            deletes: vec![],
            statistics: Statistics::default(),
            nan_free: false,
            layout: OnceLock::new(),
            by_path: OnceLock::new(),
            filter_sample: OnceLock::new(),
        }
    }

    /// The files as one Parquet scan reads them, as planning left them that plans them alike every
    /// time (see [`PlannedGroups::repeatable`]), or none before such planning. Files with position
    /// deletes hold them with the reader of the session that planned them, which others replace.
    ///
    /// [`PlannedGroups::repeatable`]: lakeserve_common_datafusion::scan::PlannedGroups::repeatable
    pub(super) fn layout(&self) -> Option<&Layout> {
        self.layout.get()
    }

    /// Keeps `groups`, the files as one scan reads them in a session of `partitions` partitions,
    /// which planning them again would give too, unless groups are kept already.
    pub(super) fn keep_layout(&self, partitions: usize, groups: Vec<FileGroup>) {
        let bytes = groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(file_bytes)
            .sum();
        let _ = self.layout.set(Layout {
            partitions,
            groups,
            bytes,
        });
    }

    /// The file of the layout that an Iceberg data file at `raw`, an absolute URL or a path,
    /// names, if it holds one: a file whose location `raw` ends with, else, if none does, the one
    /// at `resolve(raw)`. Data files are named by unique identifiers, so the file name finds a
    /// file without resolving its path.
    pub(super) fn file_named(
        &self,
        raw: &str,
        resolve: impl FnOnce(&str) -> Option<Path>,
    ) -> Option<&PartitionedFile> {
        let name = raw.rsplit('/').next().unwrap_or(raw);
        let candidates = self.files_named(name)?;
        let ends = |file: &&PartitionedFile| {
            let location = file.object_meta.location.as_ref();
            raw.strip_suffix(location)
                .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('/'))
        };
        let mut found = candidates.iter().copied().filter(ends);
        if let Some(file) = found.next() {
            return found.next().is_none().then_some(file);
        }
        let path = resolve(raw)?;
        let mut found = candidates
            .iter()
            .copied()
            .filter(|file| file.object_meta.location == path);
        let file = found.next()?;
        found.next().is_none().then_some(file)
    }

    /// The files of the layout whose locations end with the file name `name`.
    fn files_named(&self, name: &str) -> Option<Vec<&PartitionedFile>> {
        let layout = self.layout()?;
        let by_path = self.by_path.get_or_init(|| {
            let mut by_path: HashMap<u64, Vec<(u32, u32)>> = HashMap::new();
            for (group, files) in layout.groups.iter().enumerate() {
                for (index, file) in files.iter().enumerate() {
                    let (Ok(group), Ok(index)) = (u32::try_from(group), u32::try_from(index))
                    else {
                        continue;
                    };
                    let location = file.object_meta.location.as_ref();
                    by_path
                        .entry(name_hash(location.rsplit('/').next().unwrap_or(location)))
                        .or_default()
                        .push((group, index));
                }
            }
            by_path
        });
        Some(
            by_path
                .get(&name_hash(name))?
                .iter()
                .map(|&(group, index)| &layout.groups[group as usize][index as usize])
                .collect(),
        )
    }

    /// Drops the files that the layout, if planned, holds as one scan reads them: a cache keeps
    /// one copy of a scan's files.
    pub(super) fn keep_layout_only(&mut self) {
        if self.layout.get().is_some() {
            self.files = Vec::new();
        }
    }

    /// The planned files, as one scan reads them if planned so, else as planned from their
    /// manifest entries, in the order of their paths and ranges: sessions of other partitions
    /// group them otherwise.
    fn compared_files(&self) -> Vec<&PartitionedFile> {
        let mut files: Vec<_> = match self.layout.get() {
            Some(layout) => layout.groups.iter().flat_map(FileGroup::iter).collect(),
            None => self.files.iter().collect(),
        };
        files.sort_by(|a, b| {
            let range = |file: &PartitionedFile| file.range.as_ref().map(|r| (r.start, r.end));
            (a.object_meta.location.as_ref(), range(a))
                .cmp(&(b.object_meta.location.as_ref(), range(b)))
        });
        files
    }

    /// A count of the bytes the planned files take, for the cache that keeps them.
    fn bytes(&self) -> usize {
        let scalar =
            |value: &Precision<ScalarValue>| value.get_value().map_or(0, ScalarValue::size);
        let statistics = |statistics: &Statistics| {
            size_of::<Statistics>()
                + statistics
                    .column_statistics
                    .iter()
                    .map(|column| {
                        size_of::<ColumnStatistics>()
                            + scalar(&column.min_value)
                            + scalar(&column.max_value)
                            + scalar(&column.sum_value)
                    })
                    .sum::<usize>()
        };
        let files = self.files.iter().map(file_bytes).sum::<usize>()
            + self.layout.get().map_or(0, |layout| layout.bytes)
            + self
                .filter_sample
                .get()
                .and_then(Option::as_ref)
                .map_or(0, |sample| sample.memory_size());
        let deletes = self
            .deletes
            .iter()
            .map(|deletes| {
                // A file and its deletes both name it.
                size_of::<FileDeletes>()
                    + size_of::<PositionDeletes>()
                    + 2 * (deletes.data_file_path.len()
                        + deletes.delete_files.len() * (size_of::<PositionDeleteFile>() + 128))
                    + 2 * deletes
                        .equality
                        .as_ref()
                        .map_or(0, FileEqualityDeletes::size)
            })
            .sum::<usize>();
        let filters =
            (self.filters.len() + self.residual_filters.len() + self.pushdown_filters.len())
                * FILTER_BYTES;
        size_of::<Self>() + files + deletes + filters + statistics(&self.statistics)
    }

    /// Whether `self`, kept, plans what planning again planned as `other`: the same files, read
    /// in the same ranges, with the same partition values and rows, as one scan reads them if
    /// planned so, under the same filters. The order of the files is not compared: a session
    /// of other partitions groups them otherwise.
    pub(super) fn plans_as(&self, other: &Self) -> bool {
        self.filters == other.filters
            && self.answer == other.answer
            && self.residual_filters == other.residual_filters
            && self.pushdown_filters == other.pushdown_filters
            && self.nan_free == other.nan_free
            && self.statistics.num_rows == other.statistics.num_rows
            && self.deletes.len() == other.deletes.len()
            && self.deletes.iter().zip(&other.deletes).all(|(a, b)| {
                a.index == b.index
                    && a.data_file_path == b.data_file_path
                    && a.delete_files == b.delete_files
                    && a.equality.as_ref().map(FileEqualityDeletes::fingerprint)
                        == b.equality.as_ref().map(FileEqualityDeletes::fingerprint)
            })
            && self.files_alike(other)
    }

    /// Whether `self` and `other` read the same files. One of them alone may hold them as one scan
    /// reads them, as when a Bloom filter was not at hand to probe the first time: they are then
    /// not compared, as probing may rule files out.
    fn files_alike(&self, other: &Self) -> bool {
        if self.layout.get().is_some() != other.layout.get().is_some() {
            return true;
        }
        let rows = |file: &PartitionedFile| file.statistics.as_ref().map(|s| s.num_rows);
        let (files, others) = (self.compared_files(), other.compared_files());
        files.len() == others.len()
            && files.iter().zip(others).all(|(a, b)| {
                a.object_meta.location == b.object_meta.location
                    && a.range == b.range
                    && a.partition_values == b.partition_values
                    && rows(a) == rows(b)
            })
    }
}

/// The hash that [`PlannedFiles::file_named`] finds a file's place by: of its file name.
fn name_hash(name: &str) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    name.hash(&mut hasher);
    hasher.finish()
}

/// The planned files that the scans of a session keep and take, by the key of the files query
/// they answer.
pub(super) struct FilesReuse {
    artifacts: Arc<dyn PlanArtifacts>,
    key: Fingerprint,
    /// The key of the files query of the scan of all of the snapshot's files with the same
    /// projection, for a scan with filters but no limit (see [`Self::all`]).
    all: Option<Fingerprint>,
    verify: bool,
}

impl FilesReuse {
    /// The reuse of the planned files of `scan` with `projection`, `filters` and `limit`, if its
    /// session reuses what its plans compute and the scan reads a snapshot as any other scan of
    /// it would: not one with credentials of its own, a sample, or a rewrite's candidates.
    pub fn of(
        scan: &IcebergScan,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Option<Self> {
        let snapshot = scan.snapshot.as_ref()?;
        if scan.is_scoped() || scan.file_sample.is_some() || scan.copy_on_write_predicate.is_some()
        {
            return None;
        }
        let options = session.config_options();
        if !reuses(options) {
            return None;
        }
        let artifacts = Arc::clone(&session.config().get_extension::<PlanReuse>()?.0);
        let salt = salt_in(session.config());
        let key = |filters: &[Expr], limit: Option<usize>| {
            let mut key = Fingerprinter::new(&salt);
            key.write_str("iceberg planned files");
            key.write_u64(VERSION);
            key.write_str(&scan.table_uri);
            key.write_str(&scan.table_id);
            key.write_hash(&snapshot.snapshot_id());
            key.write_str(snapshot.manifest_list());
            key.write_hash(&scan.schema.schema_id());
            key.write_schema(&scan.arrow_schema);
            key.write_hash(&projection);
            key.write_hash(filters);
            key.write_hash(&limit);
            key.write_hash(&scan.top_n);
            key.write_hash(&scan.index_config);
            key.write_bool(scan.input_file_metadata_required);
            // The files of a query that reads no estimates hold none for another.
            key.write_bool(!filters.is_empty() && estimates_unread());
            // The counts of groups of columns from the table's statistics files, which the files
            // of a scan carry for its estimates and which a statistics file listed later changes.
            key.write_hash(scan.column_groups.as_slice());
            key.finish()
        };
        let all = (!filters.is_empty() && limit.is_none() && scan.top_n.is_none())
            .then(|| key(&[], None));
        Some(Self {
            verify: artifacts.verify(options),
            artifacts,
            key: key(filters, limit),
            all,
        })
    }

    /// The planned files kept of the scan of all of the snapshot's files with this scan's
    /// projection, if they were kept as one scan reads them: of those, a scan whose selection
    /// answers its filters whole reads those it selects as that scan reads them (see
    /// `IcebergScan::derive_planned_files`).
    pub fn all(&self) -> Option<Arc<PlannedFiles>> {
        let all = self.artifacts.get(self.all.as_ref()?)?;
        let all = all.downcast::<PlannedFiles>().ok()?;
        all.layout().is_some().then_some(all)
    }

    /// Whether the session plans again what it would take, to compare.
    pub fn verifies(&self) -> bool {
        self.verify
    }

    /// The planned files kept for this scan's query, unless the session verifies what it takes:
    /// it then plans them again (see [`Self::keep`]).
    pub fn take(&self, filters: &[Expr]) -> Option<Arc<PlannedFiles>> {
        if self.verify {
            return None;
        }
        // Filters hash alike where their literals differ in type alone, as `1` and `1L`: the
        // files kept are taken, and counted as used, only for the same filters.
        let kept = self.artifacts.peek(&self.key)?;
        if kept.downcast_ref::<PlannedFiles>()?.filters != filters {
            return None;
        }
        self.artifacts
            .get(&self.key)?
            .downcast::<PlannedFiles>()
            .ok()
    }

    /// Keeps `planned`, which took `cost` to plan. A session that verifies fails if planned files
    /// kept for the same query plan otherwise.
    pub fn keep(&self, planned: &Arc<PlannedFiles>, cost: Duration) -> Result<()> {
        if self.verify
            && let Some(kept) = self
                .artifacts
                .peek(&self.key)
                .and_then(|kept| kept.downcast::<PlannedFiles>().ok())
        {
            if !kept.plans_as(planned) {
                return plan_err!(
                    "the files kept for a scan of this query differ from those planned again; \
                     set lakeserve.reuse.enabled = false to plan every scan's files"
                );
            }
            return Ok(());
        }
        let artifact: Arc<dyn std::any::Any + Send + Sync> = Arc::clone(planned) as _;
        self.artifacts
            .insert(self.key, artifact, planned.bytes(), cost);
        Ok(())
    }
}

/// Whether a session with `options` keeps and takes the files its scans planned: if it reuses
/// what its plans compute (`lakeserve.reuse.enabled`) and their planned files
/// (`lakeserve.reuse.scan_files`), as it does by default.
fn reuses(options: &datafusion::config::ConfigOptions) -> bool {
    ["lakeserve.reuse.enabled", "lakeserve.reuse.scan_files"]
        .iter()
        .all(|key| lakeserve_option_or(options, key, true))
}
