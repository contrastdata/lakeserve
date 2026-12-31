//! A bounded hint for idle maintenance, collected from the files already selected by
//! selective reads. Keep it on the cached snapshot so a commit starts with no credit.
//! Neither inserts nor the scheduler have to enumerate finished files.

use std::sync::{Arc, Mutex, Weak};

use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use lakeserve_maintenance::compaction::idle;
use lakeserve_maintenance::{Action, Policy, SortedSnapshot, TableFileCounts};

use super::{IcebergFileScanTask, IcebergScan};
use crate::cache::IcebergMetadataCache;
use crate::datasource::predicate::{Operation, Predicate};
use crate::spec::manifest::DataFileFormat;
use crate::spec::types::values::PrimitiveLiteral;
use crate::spec::{DataFile, TableMetadata, Transform};

#[cfg(test)]
mod tests;

/// Enough depth to eliminate at least three of four file probes on a typical point
/// lookup. Bound both work in the planner and state retained beyond the query.
const MIN_DEPTH: usize = 4;
/// One competing lookup might have to read every file of the group after
/// a rewrite. Charge up to this many file opens against the evidence for it.
const SAMPLE: usize = 16;
/// Allow for sorting, encoding and writing the replacement. Charge at least one
/// unit per row group or file-open cost of input, whichever is larger.
const PROBES_PER_UNIT: usize = 64;

/// Weak references never keep a decoded manifest's data alive. Losing the sample
/// to eviction or contention simply defers this optional work.
#[derive(Default)]
pub(crate) struct Overlap(Mutex<Sample>);

#[derive(Default)]
struct Sample {
    field: i32,
    files: Vec<Weak<DataFile>>,
    probes: usize,
    regions: u64,
}

fn number(value: &PrimitiveLiteral) -> Option<i64> {
    match value {
        PrimitiveLiteral::Int(i) => Some(i64::from(*i)),
        PrimitiveLiteral::Long(i) => Some(*i),
        _ => None,
    }
}

fn bounds(file: &DataFile, field: i32) -> Option<(i64, i64)> {
    Some((
        number(&file.lower_bounds.get(&field)?.literal)?,
        number(&file.upper_bounds.get(&field)?.literal)?,
    ))
}

pub(crate) fn leading_field(metadata: &TableMetadata) -> Option<i32> {
    let order = metadata.sort_orders.iter().find(|order| {
        Some(order.order_id) == metadata.default_sort_order_id.map(i64::from)
            && !order.is_unsorted()
    })?;
    let field = order.fields.first()?;
    (field.transform == Transform::Identity && field.source_ids.is_empty())
        .then_some(field.source_id)
}

/// Bounds of a point or two-sided range on the leading field. Only use
/// conjuncts that apply to every selected file. No string truncation or NaNs.
fn probe(predicates: &[(&Expr, Predicate)], field: i32) -> Option<(i64, i64)> {
    let (mut lower, mut upper) = (None, None);
    for (_, p) in predicates {
        let Predicate::Leaf { id, operation, .. } = p else {
            continue;
        };
        if *id != field {
            continue;
        }
        match operation {
            Operation::Eq(v) => {
                let x = number(v)?;
                return Some((x, x));
            }
            Operation::Gt(v) | Operation::GtEq(v) => lower = number(v),
            Operation::Lt(v) | Operation::LtEq(v) => upper = number(v),
            _ => {}
        }
    }
    let pair = (lower?, upper?);
    (pair.0 <= pair.1).then_some(pair)
}

impl Overlap {
    pub(super) fn observe(
        &self,
        scan: &IcebergScan,
        predicates: &[(&Expr, Predicate)],
        tasks: &[IcebergFileScanTask],
    ) {
        if predicates.is_empty()
            || tasks.is_empty()
            || scan.is_scoped()
            || scan.top_n.is_some()
            || scan.file_sample.is_some()
            || scan.copy_on_write_predicate.is_some()
        {
            return;
        }
        let Some(metadata) = scan.metadata.upgrade() else {
            return;
        };
        let Some(id) = leading_field(&metadata) else {
            return;
        };
        if !lakeserve_maintenance::is_maintained(&metadata.properties) {
            return;
        }
        // An ordered merge can scatter the rows of a different column across
        // every output. Discount a competing lookup that prunes well today.
        if tasks.len() < MIN_DEPTH {
            let competing = predicates.iter().any(|(_, predicate)| {
                matches!(predicate, Predicate::Leaf { id: key, operation: Operation::Eq(_), .. } if *key != id)
            });
            if competing && let Ok(mut sample) = self.0.try_lock() {
                sample.probes = sample.probes.saturating_sub(SAMPLE);
            }
            return;
        }
        let Some((start, end)) = probe(predicates, id) else {
            return;
        };
        let mut selected = tasks
            .iter()
            .take(SAMPLE)
            .filter_map(|task| {
                let file = &task.data_file;
                let (lo, hi) = bounds(file, id)?;
                (lo < start
                    && end < hi
                    && start.abs_diff(end) <= hi.abs_diff(lo) / 8
                    && file.sort_order_id == metadata.default_sort_order_id
                    && file.partition_spec_id == metadata.default_spec_id
                    && task.delete_files() == 0
                    && file.file_format == DataFileFormat::Parquet)
                    .then_some(file)
            })
            .peekable();
        let Some(first) = selected.peek().copied() else {
            return;
        };
        let selected = selected.filter(|file| file.partition == first.partition);
        let Ok(mut sample) = self.0.try_lock() else {
            return;
        };
        if sample.field != id
            || !sample
                .files
                .iter()
                .map(Weak::as_ptr)
                .eq(selected.clone().map(Arc::as_ptr))
        {
            let files: Vec<_> = selected.map(Arc::downgrade).collect();
            if files.len() < MIN_DEPTH {
                return;
            }
            *sample = Sample {
                field: id,
                files,
                ..Default::default()
            };
        }
        // One hot value can occupy several entire outputs even after sorting.
        // Remember the parts of the range looked up, never the query literals.
        if let Some((lo, hi)) = bounds(first, id) {
            let region = u128::from(start.abs_diff(lo)) * u128::from(u64::BITS)
                / u128::from(hi.abs_diff(lo));
            sample.regions |= 1 << region;
            sample.probes = sample.probes.saturating_add(1);
        }
    }
}

impl Sample {
    fn select(&self, key: &SortedSnapshot, policy: &Policy) -> Option<Action> {
        if policy.file_cost == 0
            || self.field != key.field_id
            || self.probes < PROBES_PER_UNIT
            || self.regions.count_ones() < 2
        {
            return None;
        }
        // A common point alone can join files that only barely overlap. Require
        // the intersection to span at least half of the combined key interval.
        let mut paths = vec![];
        let mut bytes = 0u64;
        let mut units = 1;
        let (mut left, mut right) = (i64::MIN, i64::MAX);
        let (mut low, mut high) = (i64::MAX, i64::MIN);
        for file in self.files.iter().filter_map(Weak::upgrade) {
            let size = file.file_size_in_bytes;
            if file.partition_spec_id != key.spec_id
                || file.sort_order_id != Some(key.order_id)
                || size < policy.min_file_size
                || size == 0
                || size > policy.max_bytes_per_run - bytes
            {
                continue;
            }
            let (lo, hi) = bounds(&file, self.field)?;
            let intersection = right.min(hi).abs_diff(left.max(lo));
            let span = high.max(hi).abs_diff(low.min(lo));
            if right.min(hi) <= left.max(lo) || intersection < span.div_ceil(2) {
                continue;
            }
            (left, right) = (left.max(lo), right.min(hi));
            (low, high) = (low.min(lo), high.max(hi));
            bytes += size;
            paths.push(file.file_path.clone());
            let opens = size.div_ceil(policy.file_cost);
            units = units
                .max(file.split_offsets.len())
                .max(usize::try_from(opens).ok()?);
            if paths.len() >= policy.max_files_per_run {
                break;
            }
        }
        (paths.len() >= MIN_DEPTH && self.probes >= units.saturating_mul(PROBES_PER_UNIT))
            .then_some(Action::Recluster { paths, bytes })
    }
}

/// Select at most one group of overlapping finished files on an idle snapshot.
/// Call after all regular maintenance is caught up. Reads only the session cache.
pub async fn recluster(
    ctx: &SessionContext,
    counts: &TableFileCounts,
    policy: &Policy,
    now_ms: i64,
) -> Option<Action> {
    let key = counts.clustering.as_ref()?;
    if !counts.maintained || !policy.recluster || !idle(policy, counts.snapshot_ms, now_ms) {
        return None;
    }
    let cache = IcebergMetadataCache::of(ctx.state().config()).ok()?;
    let snapshot = cache.snapshots.get(&key.manifest_list).await?;
    if snapshot.has_delete_manifests() {
        return None;
    }
    snapshot.overlap.0.try_lock().ok()?.select(key, policy)
}
