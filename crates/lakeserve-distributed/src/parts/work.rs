//! How long the ranges of a scan take, as far as its plan tells, and the parts that this asks for
//! where cutting a range costs little.

use std::borrow::Borrow;
use std::sync::Arc;

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, ParquetSource};
use datafusion::execution::cache::condition_cache::{ConditionEntry, ConditionKey};
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion_datasource::ScanCost;

use super::{MAX_READ_PARTS, PARTS_PER_CORE, PageLayout, chosen, row_groups_in};

/// The least that a part is estimated to take, in nanoseconds: several times what a scan takes to
/// open one more part.
const MIN_PART_NANOS: u128 = 1_000_000;

/// The nanoseconds a row takes, roughly: to come through a node that computes little of it, to be
/// looked up in the hash table of a join, and to be put in a hash table or a sorted run.
const PASS: u32 = 1;
const PROBE: u32 = 20;
const KEEP: u32 = 50;

/// What the operators above each scan of a plan do with each of its rows, up to the first that
/// keeps the rows: they run as the scan's partition is read, and take the longer for each of its
/// ranges.
pub(super) struct RowWork(Vec<(Arc<dyn ExecutionPlan>, u32)>);

impl RowWork {
    pub(super) fn of(plan: &Arc<dyn ExecutionPlan>) -> Self {
        let mut scans = vec![];
        let mut nodes = vec![(plan, 0u32)];
        while let Some((node, above)) = nodes.pop() {
            let children = node.children();
            if children.is_empty() {
                scans.push((Arc::clone(node), above));
            }
            for (index, child) in children.into_iter().enumerate() {
                nodes.push((child, work_below(node, index, above)));
            }
        }
        Self(scans)
    }

    /// The nanoseconds that the operators above `scan` take for a row of it.
    pub(super) fn above(&self, scan: &Arc<dyn ExecutionPlan>) -> u32 {
        let mut scans = self.0.iter();
        scans
            .find(|(node, _)| Arc::ptr_eq(node, scan))
            .map_or(0, |(_, work)| *work)
    }
}

/// What a row of input `index` of `node` takes in it and the nodes above, which take `above`.
fn work_below(node: &Arc<dyn ExecutionPlan>, index: usize, above: u32) -> u32 {
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        let distinct = aggregate.aggr_expr().iter().any(|f| f.is_distinct());
        return match aggregate.group_expr().is_empty() && !distinct {
            true => PASS,
            false => KEEP,
        };
    }
    if node.downcast_ref::<HashJoinExec>().is_some() {
        return match index {
            0 => KEEP,
            _ => above + PROBE,
        };
    }
    if let Some(sort) = node.downcast_ref::<SortExec>() {
        return match sort.fetch() {
            Some(_) => PASS,
            None => KEEP,
        };
    }
    if node.downcast_ref::<WindowAggExec>().is_some()
        || node.downcast_ref::<BoundedWindowAggExec>().is_some()
    {
        return KEEP;
    }
    above + PASS
}

/// What earlier runs of a scan's filter recorded of each of its files in the condition cache,
/// whose rows the scan does not read again.
#[derive(Default)]
pub(super) struct Recorded {
    entries: Vec<Option<Arc<ConditionEntry>>>,
    /// Of a file that the cache knows nothing of, but will once the scan has read it.
    pub(super) missing: Option<ConditionKey>,
}

impl Recorded {
    /// What is recorded of the objects with `layouts` that `files` are ranges of.
    pub(super) fn of(
        source: &ParquetSource,
        files: &[&PartitionedFile],
        of_file: &[usize],
        layouts: &[PageLayout],
    ) -> Self {
        let cache = source
            .parquet_file_reader_factory()
            .and_then(|f| f.condition_cache());
        let enabled =
            source.table_parquet_options().global.condition_cache && source.adaptive_row_filters();
        let (Some(cache), true) = (cache, enabled) else {
            return Self::default();
        };
        let mut objects = vec![None; layouts.len()];
        for (file, &object) in files.iter().zip(of_file) {
            objects[object] = Some(&file.object_meta);
        }
        let mut missing = None;
        let entries = objects.into_iter().zip(layouts).map(|(meta, layout)| {
            let key = ConditionKey::new(meta?, layout.condition?);
            let entry = cache.get(&key);
            if entry.is_none() {
                missing.get_or_insert(key);
            }
            entry
        });
        Self {
            entries: entries.collect(),
            missing,
        }
    }

    /// At most how many of the `rows` rows of row group `group` of file `object` the filter may
    /// keep.
    fn left(&self, object: usize, group: usize, rows: u128) -> u128 {
        match self.entries.get(object) {
            Some(Some(entry)) => rows.saturating_sub(entry.skippable_rows(group) as u128),
            _ => rows,
        }
    }

    /// As many of the `count` parts of a range of `file`, of `object`, as the filter leaves of its
    /// rows.
    pub(super) fn share(
        &self,
        count: usize,
        file: &PartitionedFile,
        object: usize,
        footer: &ParquetMetaData,
    ) -> usize {
        let (mut all, mut left) = (0, 0);
        for index in row_groups_in(footer.row_groups(), file.range.as_ref()) {
            let rows = u128::try_from(footer.row_group(index).num_rows()).unwrap_or(0);
            all += rows;
            left += self.left(object, index, rows);
        }
        (count as u128 * left).div_ceil(all.max(1)).max(1) as usize
    }
}

/// Whether [`finer`] may cut the ranges of a scan with file `groups` on `cores` cores, before its
/// footers are read: they are fewer than [`PARTS_PER_CORE`] a core, of known cost.
pub(super) fn may_be_finer(groups: &[FileGroup], cores: usize) -> bool {
    let files = || groups.iter().flat_map(FileGroup::iter);
    let count = files().count();
    count > 0
        && (count as u128) < PARTS_PER_CORE * cores as u128
        && !groups.iter().any(chosen)
        && files().all(|file| file.extensions.contains::<ScanCost>())
}

/// The parts of each range of `files` for a scan on `cores` cores whose operators take
/// `row_work` nanoseconds for a row: as many of [`PARTS_PER_CORE`] a core in all as it holds of the
/// time that the scan is estimated to take. A partition that takes the scan's last range then
/// ends soon after the others, whichever range that is. The rows that `recorded` rules out take it
/// no time. `None` if no range needs more than one,
/// has no known cost, or if the pages of a column that the scan reads are not known, in which case a
/// part reads and decodes much of what the others do.
pub(super) fn finer(
    files: &[&PartitionedFile],
    of_file: &[usize],
    footers: &[Arc<ParquetMetaData>],
    layouts: &[impl Borrow<PageLayout>],
    recorded: &Recorded,
    cores: usize,
    row_work: u32,
) -> Option<Vec<usize>> {
    let cores = cores.max(1);
    let nanos = files
        .iter()
        .zip(of_file)
        .map(|(file, &object)| {
            let (footer, layout) = (&footers[object], layouts[object].borrow());
            let ScanCost(bytes) = file.extensions.get::<ScanCost>()?;
            let mut rows = 0;
            let mut kept = 0;
            for index in row_groups_in(footer.row_groups(), file.range.as_ref()) {
                layout.starts.get(index)?.as_ref()?;
                let all = u128::try_from(footer.row_group(index).num_rows()).unwrap_or(0);
                rows += all;
                let in_pages = match layout.kept.get(index) {
                    Some(Some(selection)) => selection.row_count() as u128,
                    _ => all,
                };
                kept += in_pages.min(recorded.left(object, index, all));
            }
            // A compressed byte takes about a nanosecond to read, decompress and decode.
            let read = u128::from(*bytes) * kept / rows.max(1);
            Some(read + kept * u128::from(row_work))
        })
        .collect::<Option<Vec<u128>>>()?;
    let part = (nanos.iter().sum::<u128>() / (PARTS_PER_CORE * cores as u128)).max(MIN_PART_NANOS);
    let most = MAX_READ_PARTS.max(cores) as u128;
    let counts: Vec<usize> = nanos
        .iter()
        .map(|nanos| nanos.div_ceil(part).clamp(1, most) as usize)
        .collect();
    counts.iter().any(|&count| count > 1).then_some(counts)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
