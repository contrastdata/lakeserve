//! Splitting data files into byte ranges placed by rendezvous hashing, so that each range is read,
//! and cached, by the same worker for every query while the membership is unchanged.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, is_scoped_store_url, parquet_scan};
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::OwnedRange;
use twox_hash::XxHash3_64;

use super::qualify::scan_files;
use crate::locality::{RangeRead, ReadLocality, worker_bit};

/// The placement unit, a multiple of the block cache's blocks; coordinators sharing workers must
/// agree on it.
pub(crate) const RANGE_BYTES: u64 = 64 << 20;

/// A byte range of a data file.
#[derive(Debug, Clone)]
pub(super) struct Split {
    pub(super) file: PartitionedFile,
    /// The index of the range within its file, which placement hashes.
    pub(super) range: u64,
    pub(super) bytes: u64,
    /// The columns its scan reads, by name; none if not known.
    pub(super) columns: Arc<[Arc<str>]>,
}

/// The rendezvous score of a worker for a range: the worker with the highest score owns it.
fn score(worker: &str, path: &str, range: u64) -> u64 {
    score_with(
        &mut Vec::with_capacity(worker.len() + path.len() + 9),
        worker,
        path,
        range,
    )
}

fn score_with(key: &mut Vec<u8>, worker: &str, path: &str, range: u64) -> u64 {
    key.clear();
    key.extend_from_slice(worker.as_bytes());
    key.push(0);
    key.extend_from_slice(path.as_bytes());
    key.extend_from_slice(&range.to_le_bytes());
    XxHash3_64::oneshot(key)
}

/// What `splits` read of their file ranges.
pub(crate) fn reads<'a>(splits: impl IntoIterator<Item = &'a Split>) -> Arc<[RangeRead]> {
    splits.into_iter().map(range_read).collect()
}

/// The range `split` reads, as the cluster's locality knows ranges.
pub(super) fn range_read(split: &Split) -> RangeRead {
    RangeRead {
        location: split.file.object_meta.location.to_string(),
        range: split.range,
        columns: Arc::clone(&split.columns),
    }
}

/// `splits` of a scan that reads `columns`.
pub(super) fn reading(mut splits: Vec<Split>, columns: &Arc<[Arc<str>]>) -> Vec<Split> {
    for split in &mut splits {
        split.columns = Arc::clone(columns);
    }
    splits
}

/// The worker of `workers` that owns a range: the first of [`ranked_workers`].
pub(crate) fn owner_of(workers: &[WorkerInfo], path: &str, range: u64) -> Option<usize> {
    let mut key = Vec::with_capacity(path.len() + 32);
    (workers.iter().enumerate())
        .map(|(i, w)| (score_with(&mut key, &w.id, path, range), i))
        .max()
        .map(|(_, i)| i)
}

/// Whether workers read the files of the store at `url` from one another's caches: those of S3,
/// which caches serve, when every worker keeps blocks on disk to serve them from.
pub(crate) fn peer_readable(url: &str) -> bool {
    url.starts_with("s3://")
}

/// Whether every worker of `workers` keeps a disk block cache that serves its peers.
pub(crate) fn serve_peers(workers: &[WorkerInfo]) -> bool {
    (workers.iter()).all(|worker| worker.disk_cache_bytes.is_some_and(|bytes| bytes > 0))
}

/// How far over its share of a stage a worker may take the ranges it caches when ranges read away
/// from it come from object storage: a cold read costs that worker's share several times over.
const STORE_LOAD_BOUND: f64 = 1.25;

/// How far over its share of a stage a worker may take the ranges it caches, before they go to the
/// next worker of their ranking: `configured` if set, otherwise 1 when the stage's workers read
/// one another's caches (`peer_reads`), as a range given to another worker then reads from its
/// owner's cache at a small part of the cost of the stage's slowest worker running longer, and
/// [`STORE_LOAD_BOUND`] when it would come from object storage. A bound over 1 also gives back to
/// a loaded worker, which sheds part of its share, much of what it shed.
pub(crate) fn load_bound(configured: f64, peer_reads: bool) -> f64 {
    match configured > 0.0 && configured.is_finite() {
        true => configured.max(1.0),
        false if peer_reads => 1.0,
        false => STORE_LOAD_BOUND,
    }
}

/// Whether work that reads files of the stores at `stores` reads them from peers' caches, when
/// the session reads peers' caches (`on`) and runs on `workers`.
pub(crate) fn reads_peers<'a>(
    on: bool,
    workers: &[WorkerInfo],
    mut stores: impl Iterator<Item = &'a str>,
) -> bool {
    on && workers.len() > 1 && serve_peers(workers) && stores.all(peer_readable)
}

/// The placement ranges of the data files that the Parquet scans of `plan` read, each with the
/// worker of `workers` that owns it, where fanned-out stages read and cache it; those of the
/// worker `except` left out. Files of stores that a read registered with credentials of its own
/// have none: no cache shares them.
///
/// Of the ranges `except` owns, with `locality`, each that another worker read is given with that
/// worker, to be asked only for what it holds and kept ([`OwnedRange::keep`]): the worker that owned
/// it before the workers changed, or one that read it while its owner shed load or ran another
/// query. A worker reads a range it owns from its own cache; on a miss it takes the blocks such a
/// worker holds before it asks the store, so that a range that changed owners moves from one
/// cache to the other rather than being fetched again.
pub(crate) fn owned_ranges(
    plan: &Arc<dyn ExecutionPlan>,
    workers: &[WorkerInfo],
    except: Option<usize>,
    locality: Option<&ReadLocality>,
) -> Vec<OwnedRange> {
    let mut seen = HashSet::new();
    let mut owned = vec![];
    let _ = plan.apply(|node| {
        let Some((config, _)) = parquet_scan(node) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let store = config.object_store_url.as_str();
        if is_scoped_store_url(&config.object_store_url) || !peer_readable(store) {
            return Ok(TreeNodeRecursion::Continue);
        }
        let columns = super::qualify::read_column_names(config);
        for split in split_files(scan_files(config)) {
            let location = split.file.object_meta.location.as_ref();
            let Some(bytes) = &split.file.range else {
                continue;
            };
            let (Ok(start), Ok(end)) = (u64::try_from(bytes.start), u64::try_from(bytes.end))
            else {
                continue;
            };
            let Some(owner) = owner_of(workers, location, split.range) else {
                continue;
            };
            if start >= end || !seen.insert((store, location.to_string(), start)) {
                continue;
            }
            let (owner, held_only) = match Some(owner) == except {
                false => (owner, false),
                true => match locality.and_then(|locality| {
                    holder(workers, locality, location, split.range, &columns, owner)
                }) {
                    Some(holder) => (holder, true),
                    None => continue,
                },
            };
            owned.push(OwnedRange {
                store: store.to_string(),
                location: location.to_string(),
                start,
                end,
                owner: workers[owner].id.clone(),
                placement: split.range,
                held_only,
                keep: held_only,
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });
    owned
}

/// The owners of the ranges of a steered stage for one of its tasks: `placed`, those of the ranges
/// placed on its worker, as they are, and of the rest of the stage's, `stage`, which the worker
/// reads only of a piece moved to it, owners asked only for what they hold
/// ([`OwnedRange::held_only`]).
pub(crate) fn with_movable(mut placed: Vec<OwnedRange>, stage: Vec<OwnedRange>) -> Vec<OwnedRange> {
    let known: HashSet<(String, String, u64)> = placed
        .iter()
        .map(|range| (range.store.clone(), range.location.clone(), range.start))
        .collect();
    let movable = stage.into_iter().filter(|range| {
        !known.contains(&(range.store.clone(), range.location.clone(), range.start))
    });
    placed.extend(movable.map(|range| OwnedRange {
        held_only: true,
        ..range
    }));
    placed
}

/// The worker other than `owner` first in the range's ranking that read every one of `columns` of
/// range `range` of the file at `location`, as `locality` recorded; `None` if none did, or if
/// `owner` did too: an owner that read the range keeps it, and asking another worker for what it
/// lacks of it would only delay its own fetch. What is left is a range that changed owners, as
/// when a worker joins, which the workers that read it before still hold.
fn holder(
    workers: &[WorkerInfo],
    locality: &ReadLocality,
    location: &str,
    range: u64,
    columns: &[Arc<str>],
    owner: usize,
) -> Option<usize> {
    let readers = locality.readers([(location, range, columns)]);
    let held = readers
        .first()?
        .iter()
        .fold(u64::MAX, |held, read| held & read);
    if held & worker_bit(&workers[owner].id) != 0 || held == 0 {
        return None;
    }
    ranked_workers(workers, location, range)
        .into_iter()
        .find(|&w| w != owner && held & worker_bit(&workers[w].id) != 0)
}

/// The workers in order of preference for a range: its owner first, then its replacements.
pub(crate) fn ranked_workers(workers: &[WorkerInfo], path: &str, range: u64) -> Vec<usize> {
    let mut ranked: Vec<(u64, usize)> = workers
        .iter()
        .enumerate()
        .map(|(i, w)| (score(&w.id, path, range), i))
        .collect();
    ranked.sort_unstable_by(|a, b| b.cmp(a));
    ranked.into_iter().map(|(_, i)| i).collect()
}

/// The workers in order of preference for a range, each worker's rendezvous score scaled by its
/// weight in `weights`: weighted rendezvous hashing, where a worker of weight `w` owns a range
/// that its score `-ln(u) / w` is the least of, `u` its hash as a fraction. A worker whose weight
/// falls owns a subset of the ranges it owned before, whatever the query, and each range it no
/// longer owns goes to the worker that came next for that range, as if it were unweighted. With
/// every weight equal, the order is [`ranked_workers`]'.
pub(crate) fn weighted_ranked_workers(
    workers: &[WorkerInfo],
    path: &str,
    range: u64,
    weights: &[f64],
) -> Vec<usize> {
    let mut ranked: Vec<(f64, u64, usize)> = workers
        .iter()
        .enumerate()
        .map(|(i, w)| {
            let hash = score(&w.id, path, range);
            // The hash as a fraction in (0, 1].
            let fraction = (hash as f64 + 1.0) / (u64::MAX as f64 + 1.0);
            let weight = weights
                .get(i)
                .copied()
                .unwrap_or(1.0)
                .max(f64::MIN_POSITIVE);
            (-fraction.ln() / weight, hash, i)
        })
        .collect();
    // The least scaled score first; equal ones, as among equal weights, by the larger hash.
    ranked.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(b.1.cmp(&a.1)));
    ranked.into_iter().map(|(_, _, i)| i).collect()
}

/// Rank a whole task by the bytes whose preferred range owner is each worker. The largest
/// range breaks ties, retaining the original ranking for single-file lookups and retries.
pub(super) fn by_owned_bytes<'a>(
    workers: &[WorkerInfo],
    splits: impl Iterator<Item = &'a Split> + Clone,
) -> Vec<(usize, u64)> {
    if workers.len() == 1 {
        return vec![(
            0,
            splits.fold(0u64, |sum, split| sum.saturating_add(split.bytes)),
        )];
    }
    let Some(largest) = splits
        .clone()
        .max_by_key(|s| (s.bytes, &s.file.object_meta.location, s.range))
    else {
        return (0..workers.len()).map(|w| (w, 0)).collect();
    };
    let mut ranked = ranked_workers(
        workers,
        largest.file.object_meta.location.as_ref(),
        largest.range,
    );
    if splits.clone().nth(1).is_none() {
        return ranked
            .into_iter()
            .enumerate()
            .map(|(rank, worker)| (worker, if rank == 0 { largest.bytes } else { 0 }))
            .collect();
    }
    // Rendezvous scores cost one hash per split and worker, which on thousands of small files
    // would add milliseconds to a query small enough for one worker. Past a budget, score only
    // the largest splits, which hold the most cacheable bytes and which every coordinator picks
    // alike, and scale their owners' bytes to the whole task.
    let mut sampled: Vec<&Split> = splits.collect();
    let limit = (OWNER_SCORE_BUDGET / workers.len()).max(1);
    let total: u128 = sampled.iter().map(|s| u128::from(s.bytes)).sum();
    if sampled.len() > limit {
        sampled.select_nth_unstable_by(limit - 1, |a, b| {
            (b.bytes, &b.file.object_meta.location, b.range).cmp(&(
                a.bytes,
                &a.file.object_meta.location,
                a.range,
            ))
        });
        sampled.truncate(limit);
    }
    let mut owned = vec![0u128; workers.len()];
    let mut buffer = Vec::new();
    for split in &sampled {
        let path = split.file.object_meta.location.as_ref();
        if let Some(owner) = (0..workers.len())
            .max_by_key(|&w| score_with(&mut buffer, &workers[w].id, path, split.range))
        {
            owned[owner] += u128::from(split.bytes);
        }
    }
    let scored: u128 = owned.iter().sum();
    let bytes: Vec<u64> = owned
        .iter()
        .map(|&b| match scored {
            0 => 0,
            scored => u64::try_from(b * total / scored).unwrap_or(u64::MAX),
        })
        .collect();
    ranked.sort_by_key(|&w| std::cmp::Reverse(bytes[w]));
    ranked.into_iter().map(|w| (w, bytes[w])).collect()
}

/// The most rendezvous scores that ranking a single-worker task computes, which bounds what
/// placement adds to a query small enough for one worker.
pub(super) const OWNER_SCORE_BUDGET: usize = 16 << 10;

/// Splits each file of a scan once into placement ranges, whatever ranges the scan reads it in,
/// keeping the ranges that some unit of the scan reads part of. A scan as planned reads every
/// range of its files; one whose units a join pruned keeps only the ranges of the survivors.
pub(super) fn split_files<'a>(files: impl IntoIterator<Item = &'a PartitionedFile>) -> Vec<Split> {
    let files: Vec<&PartitionedFile> = files.into_iter().collect();
    // The byte ranges the scan's units read, by file.
    let mut read: HashMap<&str, Vec<(u64, u64)>> = HashMap::new();
    for file in &files {
        let size = file.object_meta.size;
        let range = match &file.range {
            Some(range) => (
                u64::try_from(range.start).unwrap_or(0),
                u64::try_from(range.end).unwrap_or(size),
            ),
            None => (0, size),
        };
        read.entry(file.object_meta.location.as_ref())
            .or_default()
            .push(range);
    }
    let mut seen = HashSet::new();
    let mut splits = vec![];
    for file in files {
        let location = file.object_meta.location.as_ref();
        if !seen.insert(location) {
            continue;
        }
        let size = file.object_meta.size;
        let bounds = row_group_bounds(file, size).unwrap_or_else(|| fixed_bounds(size));
        let units = read.get(location).map(Vec::as_slice).unwrap_or_default();
        for (range, bytes) in placement_ranges(&bounds) {
            // An empty file has one empty range, which no unit overlaps but which is kept.
            let read = units
                .iter()
                .any(|&(start, end)| start < bytes.end && bytes.start < end);
            if !read && !bytes.is_empty() {
                continue;
            }
            let mut split = file.clone();
            split.range = Some(FileRange {
                start: bytes.start as i64,
                end: bytes.end as i64,
            });
            splits.push(Split {
                file: split,
                range,
                bytes: bytes.end - bytes.start,
                columns: Arc::new([]),
            });
        }
    }
    splits
}

/// Range bounds of a Parquet file whose footer planning read: see [`run_bounds`].
fn row_group_bounds(file: &PartitionedFile, size: u64) -> Option<Vec<u64>> {
    let groups = &file.extensions.get::<ParquetScanMetadata>()?.row_groups;
    let offsets = groups
        .iter()
        .map(|group| u64::try_from(group.offset).ok())
        .collect::<Option<Vec<_>>>()?;
    run_bounds(&offsets, size)
}

/// Range bounds of a Parquet file of `size` bytes whose row groups start at `offsets`: runs of
/// whole row groups spanning at least [`RANGE_BYTES`], each starting at a row group's first page,
/// which only its range reads. Planning learns the starts from the footer and a commit from the
/// data file's split offsets, so that both place the file's ranges alike.
///
/// `None` if the starts are out of order or outside the file.
pub(crate) fn run_bounds(offsets: &[u64], size: u64) -> Option<Vec<u64>> {
    let mut bounds = vec![0];
    let (mut run, mut last) = (None, None);
    for &offset in offsets {
        if offset >= size || last.is_some_and(|last| offset <= last) {
            return None;
        }
        match run {
            Some(start) if offset - start < RANGE_BYTES => {}
            Some(_) => {
                bounds.push(offset);
                run = Some(offset);
            }
            None => run = Some(offset),
        }
        last = Some(offset);
    }
    bounds.push(size);
    Some(bounds)
}

/// The placement ranges that `bounds` divide a file into, each with its index.
pub(crate) fn placement_ranges(bounds: &[u64]) -> impl Iterator<Item = (u64, Range<u64>)> + '_ {
    bounds
        .windows(2)
        .map(|bound| (bound[0] / RANGE_BYTES, bound[0]..bound[1]))
}

/// The bounds of fixed ranges of a file of `size` bytes, for a file without row group starts.
pub(crate) fn fixed_bounds(size: u64) -> Vec<u64> {
    let ranges = size.div_ceil(RANGE_BYTES).max(1);
    (0..=ranges)
        .map(|range| (range * RANGE_BYTES).min(size))
        .collect()
}

/// `splits` divided at row group starts into runs of similar row counts, so that a worker with
/// fewer splits than scan partitions keeps them all busy; placement stays with the undivided
/// splits.
pub(super) fn divide_splits(splits: Vec<Split>, parts: usize) -> Vec<Split> {
    if splits.is_empty() || splits.len() >= parts {
        return splits;
    }
    let pieces = parts.div_ceil(splits.len()) as u64;
    splits
        .into_iter()
        .flat_map(|split| divide(split, pieces))
        .collect()
}

/// The placement key of piece `piece` of placement range `range`: the range's own for the first
/// piece, and one of its own for each other, so that rendezvous hashing ranks the workers for each
/// piece apart rather than putting every piece of a range on its owner.
fn piece_range(range: u64, piece: usize) -> u64 {
    match piece {
        0 => range,
        piece => range ^ ((piece as u64) << 40),
    }
}

/// A split cut into at most `pieces` runs of its row groups; whole without footer metadata.
fn divide(split: Split, pieces: u64) -> Vec<Split> {
    let (Some(range), Some(metadata)) = (
        split.file.range.as_ref(),
        split.file.extensions.get::<ParquetScanMetadata>(),
    ) else {
        return vec![split];
    };
    let groups: Vec<_> = metadata
        .row_groups
        .iter()
        .filter(|group| (range.start..range.end).contains(&group.offset))
        .collect();
    let rows: u64 = groups.iter().map(|group| group.num_rows).sum();
    let target = rows.div_ceil(pieces).max(1);
    let (mut bounds, mut bytes) = (vec![range.start], vec![0]);
    let mut done = 0;
    for group in groups {
        if done >= target * bytes.len() as u64 {
            bounds.push(group.offset);
            bytes.push(0);
        }
        done += group.num_rows;
        if let Some(last) = bytes.last_mut() {
            *last += group.compressed_size;
        }
    }
    bounds.push(range.end);
    bounds
        .windows(2)
        .zip(bytes)
        .enumerate()
        .map(|(piece, (bound, bytes))| {
            let mut file = split.file.clone();
            file.range = Some(FileRange {
                start: bound[0],
                end: bound[1],
            });
            Split {
                file,
                range: piece_range(split.range, piece),
                bytes,
                columns: Arc::clone(&split.columns),
            }
        })
        .collect()
}

/// Groups splits into at most `groups` file groups of similar size, largest first.
pub(super) fn group_splits(mut splits: Vec<Split>, groups: usize) -> Vec<FileGroup> {
    let groups = groups.clamp(1, splits.len().max(1));
    splits.sort_by_key(|s| std::cmp::Reverse(s.bytes));
    let mut bins: Vec<(u64, Vec<PartitionedFile>)> = vec![(0, vec![]); groups];
    for split in splits {
        let lightest =
            (1..bins.len()).fold(0, |min, i| if bins[i].0 < bins[min].0 { i } else { min });
        bins[lightest].0 += split.bytes;
        bins[lightest].1.push(split.file);
    }
    bins.into_iter()
        .map(|(_, files)| FileGroup::new(files))
        .collect()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_common_datafusion::scan::ParquetRowGroup;

    use super::*;
    use crate::test::worker;

    #[test]
    fn a_range_a_worker_owns_is_read_from_a_worker_that_read_every_column_of_it() {
        let workers = [worker("a", 8), worker("b", 8), worker("c", 8)];
        let owner = owner_of(&workers, "t/0", 0).unwrap();
        let others: Vec<usize> = ranked_workers(&workers, "t/0", 0)
            .into_iter()
            .filter(|&w| w != owner)
            .collect();
        let locality = ReadLocality::default();
        let columns: Arc<[Arc<str>]> = [Arc::from("x"), Arc::from("y")].into();
        let read = |columns: &[&str]| RangeRead {
            location: "t/0".into(),
            range: 0,
            columns: columns.iter().map(|&c| Arc::from(c)).collect(),
        };
        let held_by =
            |locality: &ReadLocality| holder(&workers, locality, "t/0", 0, &columns, owner);
        // No worker read it.
        assert_eq!(held_by(&locality), None);
        // One read a column of it: it holds part of what is read.
        locality.record(&workers[others[1]].id, &[read(&["x"])]);
        assert_eq!(held_by(&locality), None);
        // One read all of it; of two, the first in the range's ranking.
        locality.record(&workers[others[1]].id, &[read(&["y"])]);
        assert_eq!(held_by(&locality), Some(others[1]));
        locality.record(&workers[others[0]].id, &[read(&[])]);
        assert_eq!(held_by(&locality), Some(others[0]));
        // Once the owner read all of it, it holds it itself, whoever else does.
        locality.record(&workers[owner].id, &[read(&["x", "y"])]);
        assert_eq!(held_by(&locality), None);
    }

    #[test]
    fn a_steered_task_asks_the_owners_of_ranges_placed_elsewhere_only_for_what_they_hold() {
        let range = |location: &str, owner: &str, held_only: bool, keep: bool| OwnedRange {
            store: "s3://bucket".into(),
            location: location.into(),
            start: 0,
            end: 100,
            owner: owner.into(),
            placement: 0,
            held_only,
            keep,
        };
        let placed = vec![
            range("t/0", "b", false, false),
            range("t/1", "c", true, true),
        ];
        let stage = vec![
            range("t/0", "b", false, false),
            range("t/1", "c", true, true),
            range("t/2", "b", false, false),
            range("t/3", "c", true, true),
        ];
        assert_eq!(
            with_movable(placed, stage),
            [
                // Placed on the task's worker: its owner fetches what it lacks, as before.
                range("t/0", "b", false, false),
                range("t/1", "c", true, true),
                // Moved to it only if the owner falls behind: the owner serves what it holds.
                range("t/2", "b", true, false),
                // A range the task's worker owns, held by another, stays one it keeps.
                range("t/3", "c", true, true),
            ]
        );
    }

    #[test]
    fn the_load_bound_balances_workers_that_read_each_others_caches() {
        assert_eq!(load_bound(0.0, true), 1.0);
        assert_eq!(load_bound(0.0, false), STORE_LOAD_BOUND);
        assert_eq!(load_bound(f64::NAN, false), STORE_LOAD_BOUND);
        // A configured bound holds either way, and never below 1.
        assert_eq!(load_bound(1.5, true), 1.5);
        assert_eq!(load_bound(1.1, false), 1.1);
        assert_eq!(load_bound(0.5, true), 1.0);
    }

    #[test]
    fn work_reads_peers_caches_only_of_stores_they_serve_on_workers_that_cache() {
        let cached = |id| WorkerInfo {
            disk_cache_bytes: Some(1 << 30),
            ..worker(id, 8)
        };
        let workers = [cached("a"), cached("b")];
        let s3 = || ["s3://bucket", "s3://other"].into_iter();
        assert!(reads_peers(true, &workers, s3()));
        assert!(!reads_peers(false, &workers, s3()));
        // Stores that no cache serves, and workers without a disk cache to serve from.
        assert!(!reads_peers(
            true,
            &workers,
            ["s3://bucket", "gs://bucket"].into_iter()
        ));
        assert!(!reads_peers(true, &[cached("a"), worker("b", 8)], s3()));
        assert!(!reads_peers(true, &workers[..1], s3()));
    }

    #[test]
    fn files_split_into_aligned_ranges_once() {
        let file = PartitionedFile::new("t/data/a.parquet", 2 * RANGE_BYTES + 10);
        let mut part = file.clone();
        part.range = Some(FileRange { start: 0, end: 100 });
        let splits = split_files([&file, &part, &PartitionedFile::new("t/b.parquet", 0)]);
        let ranges: Vec<(i64, i64)> = splits
            .iter()
            .map(|s| {
                let r = s.file.range.as_ref().unwrap();
                (r.start, r.end)
            })
            .collect();
        let m = RANGE_BYTES as i64;
        assert_eq!(ranges, [(0, m), (m, 2 * m), (2 * m, 2 * m + 10), (0, 0)]);
        assert_eq!(
            splits.iter().map(|s| s.range).collect::<Vec<_>>(),
            [0, 1, 2, 0]
        );
    }

    #[test]
    fn rendezvous_moves_only_the_ranges_of_a_lost_worker() {
        let all: Vec<WorkerInfo> = (0..8).map(|i| worker(&format!("worker-{i}"), 4)).collect();
        let fewer: Vec<WorkerInfo> = all.iter().filter(|w| w.id != "worker-3").cloned().collect();
        let mut owned = vec![0usize; all.len()];
        for range in 0..4000u64 {
            let path = format!("t/data/{}.parquet", range / 16);
            let before = &all[ranked_workers(&all, &path, range)[0]];
            let after = &fewer[ranked_workers(&fewer, &path, range)[0]];
            if before.id != "worker-3" {
                assert_eq!(before.id, after.id);
            }
            owned[ranked_workers(&all, &path, range)[0]] += 1;
        }
        // Each worker owns about an eighth of the ranges.
        assert!(owned.iter().all(|&n| (400..600).contains(&n)), "{owned:?}");
    }

    #[test]
    fn ranges_of_a_parquet_file_are_runs_of_whole_row_groups() {
        let mib = |n: u64| n << 20;
        // Five row groups of 40 MiB from byte 4, and a footer.
        let row_groups = (0..5)
            .map(|i| ParquetRowGroup {
                offset: 4 + i * (40 << 20),
                compressed_size: mib(40),
                num_rows: 1000,
                column_sizes: vec![],
            })
            .collect();
        let size = 4 + mib(200) + 1000;
        let file =
            PartitionedFile::new("f".to_string(), size).with_extension(ParquetScanMetadata {
                dictionaries: None,
                row_groups,
                columns: vec![].into(),
            });
        let ranges: Vec<(i64, i64)> = split_files(&[file])
            .iter()
            .map(|split| split.file.range.as_ref().map(|r| (r.start, r.end)).unwrap())
            .collect();
        let at = |group: i64| 4 + group * (40 << 20);
        assert_eq!(
            ranges,
            vec![(0, at(2)), (at(2), at(4)), (at(4), size as i64)]
        );
        // Each range starts at least RANGE_BYTES after the previous: placement keys differ.
        let indexes: Vec<u64> = ranges.iter().map(|r| r.0 as u64 / RANGE_BYTES).collect();
        assert_eq!(indexes, vec![0, 1, 2]);
        // Without footer metadata, ranges are fixed byte ranges.
        let plain = split_files(&[PartitionedFile::new("g".to_string(), size)]);
        assert_eq!(plain.len(), 4);
    }

    #[test]
    fn the_total_owned_bytes_rank_a_whole_query() {
        let workers = [crate::test::worker("a", 4), crate::test::worker("b", 4)];
        let paths = |owner, size, n| {
            (0..100)
                .map(|i| format!("file-{i}.parquet"))
                .filter(|path| ranked_workers(&workers, path, 0)[0] == owner)
                .take(n)
                .map(|path| PartitionedFile::new(path, size))
                .collect::<Vec<_>>()
        };
        let mut files = paths(0, 10, 1);
        files.extend(paths(1, 8, 3));
        let splits = split_files(&files);
        assert_eq!(by_owned_bytes(&workers, splits.iter()), [(1, 24), (0, 10)]);
        assert_eq!(
            by_owned_bytes(&workers, splits.iter().rev()),
            [(1, 24), (0, 10)]
        );
    }

    #[test]
    fn ranking_many_small_files_scores_the_largest_and_scales_to_the_total() {
        let workers: Vec<_> = (0..4)
            .map(|i| crate::test::worker(&format!("w{i}"), 4))
            .collect();
        let limit = OWNER_SCORE_BUDGET / workers.len();
        // Many small files, and a few large ones whose owner should lead the ranking.
        let mut files: Vec<_> = (0..3 * limit)
            .map(|i| PartitionedFile::new(format!("small-{i}.parquet"), 10))
            .collect();
        let large: Vec<_> = (0..)
            .map(|i| format!("large-{i}.parquet"))
            .filter(|path| ranked_workers(&workers, path, 0)[0] == 2)
            .take(8)
            .collect();
        files.extend(
            large
                .iter()
                .map(|path| PartitionedFile::new(path.clone(), 1 << 20)),
        );
        let splits = split_files(&files);
        let total: u64 = splits.iter().map(|s| s.bytes).sum();
        let ranking = by_owned_bytes(&workers, splits.iter());
        assert_eq!(ranking[0].0, 2);
        let estimated: u64 = ranking.iter().map(|&(_, bytes)| bytes).sum();
        assert!(
            total - estimated < workers.len() as u64,
            "{estimated} of {total}"
        );
        // The order of the splits does not change the ranking.
        assert_eq!(by_owned_bytes(&workers, splits.iter().rev()), ranking);
        // Within the budget, the bytes are exact.
        let few = split_files(&files[..limit / 2]);
        let exact = by_owned_bytes(&workers, few.iter());
        assert_eq!(
            exact.iter().map(|&(_, b)| b).sum::<u64>(),
            10 * (limit / 2) as u64
        );
    }

    #[test]
    fn only_the_ranges_that_a_scan_unit_reads_are_placed() {
        let mib = |n: u64| n << 20;
        // Five row groups of 40 MiB from byte 4: ranges at row groups 0, 2 and 4.
        let row_groups: Vec<ParquetRowGroup> = (0..5)
            .map(|i| ParquetRowGroup {
                offset: 4 + i * (40 << 20),
                compressed_size: mib(40),
                num_rows: 1000,
                column_sizes: vec![],
            })
            .collect();
        let size = 4 + mib(200) + 1000;
        let at = |group: i64| 4 + group * (40 << 20);
        let unit = |group: i64| {
            let mut unit =
                PartitionedFile::new("f".to_string(), size).with_extension(ParquetScanMetadata {
                    dictionaries: None,
                    row_groups: row_groups
                        .iter()
                        .map(|g| ParquetRowGroup {
                            offset: g.offset,
                            compressed_size: g.compressed_size,
                            num_rows: g.num_rows,
                            column_sizes: vec![],
                        })
                        .collect(),
                    columns: vec![].into(),
                });
            let end = if group == 4 {
                size as i64
            } else {
                at(group + 1)
            };
            unit.range = Some(FileRange {
                start: at(group),
                end,
            });
            unit
        };
        let ranges = |units: &[PartitionedFile]| -> Vec<(i64, i64)> {
            split_files(units)
                .iter()
                .map(|split| split.file.range.as_ref().map(|r| (r.start, r.end)).unwrap())
                .collect()
        };
        // Every row group as a unit, as a scan is planned: every range.
        let all: Vec<PartitionedFile> = (0..5).map(unit).collect();
        assert_eq!(
            ranges(&all),
            vec![(0, at(2)), (at(2), at(4)), (at(4), size as i64)]
        );
        // The units of row groups 1 and 4 survive: the first and last ranges.
        assert_eq!(
            ranges(&[unit(1), unit(4)]),
            vec![(0, at(2)), (at(4), size as i64)]
        );
        // A unit of the whole file reads every range.
        let whole = PartitionedFile::new("f".to_string(), size);
        assert_eq!(ranges(&[whole]).len(), 4);
        assert!(split_files(&Vec::<PartitionedFile>::new()).is_empty());
    }

    #[test]
    fn runs_follow_the_starts_of_row_groups_whatever_lies_between_them() {
        let mib = |n: u64| n << 20;
        // Row groups of 30 MiB, each followed by 2 MiB of Bloom filters: the runs are those that
        // a commit finds from the data file's split offsets alone.
        let offsets: Vec<u64> = (0..6).map(|i| 4 + i * mib(32)).collect();
        let size = 4 + mib(6 * 32) + 1000;
        let bounds = run_bounds(&offsets, size).unwrap();
        assert_eq!(bounds, vec![0, offsets[2], offsets[4], size]);
        let row_groups = offsets
            .iter()
            .map(|&offset| ParquetRowGroup {
                offset: offset as i64,
                compressed_size: mib(30),
                num_rows: 1000,
                column_sizes: vec![],
            })
            .collect();
        let file =
            PartitionedFile::new("f".to_string(), size).with_extension(ParquetScanMetadata {
                dictionaries: None,
                row_groups,
                columns: vec![].into(),
            });
        let planned: Vec<(u64, Range<u64>)> = split_files(&[file])
            .iter()
            .map(|split| {
                let range = split.file.range.as_ref().unwrap();
                (split.range, range.start as u64..range.end as u64)
            })
            .collect();
        assert_eq!(planned, placement_ranges(&bounds).collect::<Vec<_>>());
        assert_eq!(run_bounds(&[8, 4], size), None);
        assert_eq!(run_bounds(&[size], size), None);
        assert_eq!(run_bounds(&[], size), Some(vec![0, size]));
    }

    #[test]
    fn splits_divide_into_runs_of_row_groups_while_fewer_than_parts() {
        // Eight row groups of 1000 rows and 1 KiB from byte 4: one split of the whole file.
        let row_groups = (0..8)
            .map(|i| ParquetRowGroup {
                offset: 4 + i * 1024,
                compressed_size: 1024,
                num_rows: 1000,
                column_sizes: vec![],
            })
            .collect();
        let size = 4 + 8 * 1024 + 100;
        let file =
            PartitionedFile::new("f".to_string(), size).with_extension(ParquetScanMetadata {
                dictionaries: None,
                row_groups,
                columns: vec![].into(),
            });
        let ranges = |splits: &[Split]| -> Vec<(i64, i64)> {
            splits
                .iter()
                .map(|s| s.file.range.as_ref().map(|r| (r.start, r.end)).unwrap())
                .collect()
        };
        let whole = split_files(&[file]);
        let pieces = divide_splits(whole.clone(), 4);
        let at = |group: i64| 4 + group * 1024;
        assert_eq!(
            ranges(&pieces),
            [
                (0, at(2)),
                (at(2), at(4)),
                (at(4), at(6)),
                (at(6), size as i64)
            ]
        );
        assert!(pieces.iter().all(|s| s.bytes == 2048));
        // Each piece is placed on its own: the first keeps its range's key, the others have
        // keys of their own.
        let keys: HashSet<u64> = pieces.iter().map(|s| s.range).collect();
        assert_eq!(keys.len(), pieces.len());
        assert_eq!(pieces[0].range, 0);
        // Never finer than a row group, and splits enough already stay whole.
        assert_eq!(divide_splits(whole.clone(), 100).len(), 8);
        assert_eq!(ranges(&divide_splits(whole.clone(), 1)), ranges(&whole));
        // Without footer metadata a split stays whole.
        let plain = split_files(&[PartitionedFile::new("g".to_string(), size)]);
        assert_eq!(divide_splits(plain, 4).len(), 1);
    }

    #[test]
    fn groups_balance_bytes() {
        let splits: Vec<Split> = [50, 40, 30, 20, 10, 10]
            .iter()
            .enumerate()
            .map(|(i, &bytes)| Split {
                file: PartitionedFile::new(format!("f{i}"), bytes),
                range: 0,
                bytes,
                columns: Arc::new([]),
            })
            .collect();
        let groups = group_splits(splits, 2);
        let sizes: Vec<u64> = groups
            .iter()
            .map(|g| g.iter().map(|f| f.object_meta.size).sum())
            .collect();
        assert_eq!(sizes, [80, 80]);
        assert_eq!(group_splits(vec![], 4).len(), 1);
    }
}
