//! Pure maintenance policy over a live Iceberg table snapshot: debt accounting, backpressure
//! classification, and next-action selection (compaction, delete cleanup, or snapshot expiry).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use lakeserve_iceberg::datasource::scan::IcebergFileScanTask;
use lakeserve_iceberg::live_files::{LiveTable, count_expirable_snapshots};
use lakeserve_iceberg::spec::PartitionKey;
use lakeserve_ingest::Pressure;
use serde::Serialize;

const TARGET_FILE_SIZE_PROPERTY: &str = "write.target-file-size-bytes";
const MAX_SNAPSHOT_AGE_PROPERTY: &str = "history.expire.max-snapshot-age-ms";
const MIN_SNAPSHOTS_KEEP_PROPERTY: &str = "history.expire.min-snapshots-to-keep";

const DEFAULT_TARGET_FILE_SIZE_BYTES: u64 = 512 << 20;
const L0_TRIGGER_FILES: usize = 32;
const L0_MAX_FILES: usize = 64;
const L1_MAX_FILES: usize = 512;
const DELETE_RATIO_NUM: u64 = 3;
const DELETE_RATIO_DENOM: u64 = 10;
const DELETE_TRIGGER_FILES: usize = 8;
const DELETE_MAX_FILES: usize = 128;
const SNAPSHOT_GRACE_MS: i64 = 5 * 60 * 1000;

// Backpressure thresholds (soft / hard / stop).
const SOFT_L0_FILES: u64 = 64;
const HARD_L0_FILES: u64 = 256;
const STOP_L0_FILES: u64 = 1024;
const SOFT_DELETE_FILES: u64 = 16;
const HARD_DELETE_FILES: u64 = 64;
const STOP_DELETE_FILES: u64 = 256;
const SOFT_MANIFESTS: u64 = 100;
const HARD_MANIFESTS: u64 = 500;
const STOP_MANIFESTS: u64 = 2000;

/// Retention bounds from `maintenance.*` configuration.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PolicyConfig {
    pub snapshot_max_age: Duration,
    pub max_snapshots: u32,
}

/// Measured file and metadata debt of a table at its last read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Debt {
    pub l0_files: u64,
    pub l0_bytes: u64,
    pub l1_files: u64,
    pub l1_bytes: u64,
    pub l2_files: u64,
    pub l2_bytes: u64,
    pub delete_files: u64,
    pub files_with_deletes: u64,
    pub snapshots: u64,
    pub manifests: u64,
    pub manifest_bytes: u64,
}

impl Debt {
    /// Data files below full (`L2`) size.
    pub fn small_files(&self) -> u64 {
        self.l0_files + self.l1_files
    }
}

/// One data-file compaction or delete-cleanup batch chosen directly from a table's live scan tasks.
pub(crate) struct RewriteAction {
    pub kind: &'static str,
    pub tasks: Vec<IcebergFileScanTask>,
    pub target_file_size: u64,
    pub min_file_size: u64,
    pub sort: bool,
    pub remove_dangling_deletes: bool,
}

/// The next maintenance action chosen for a table.
pub(crate) enum Action {
    Rewrite(RewriteAction),
    ExpireSnapshots {
        older_than_ms: i64,
        retain_last: i32,
    },
}

impl Action {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Rewrite(rewrite) => rewrite.kind,
            Self::ExpireSnapshots { .. } => "expire_snapshots",
        }
    }
}

/// Policy assessment of a live table snapshot.
pub(crate) struct Assessment {
    pub debt: Debt,
    pub pressure: Pressure,
    pub action: Option<Action>,
}

/// Evaluates `live` at `now_ms` (Unix epoch milliseconds): computes debt, backpressure, and the
/// highest-priority maintenance action, if any.
pub(crate) fn assess(live: &LiveTable, config: &PolicyConfig, now_ms: i64) -> Assessment {
    let target = table_u64(
        &live.metadata.properties,
        TARGET_FILE_SIZE_PROPERTY,
        DEFAULT_TARGET_FILE_SIZE_BYTES,
    )
    .max(1024);
    let l1_min = (target / 16).max(1);
    let l2_min = (target.saturating_mul(3) / 4).max(l1_min);
    let has_sort_order = live.metadata.sort_orders.iter().any(|order| {
        Some(order.order_id) == live.metadata.default_sort_order_id.map(i64::from)
            && !order.is_unsorted()
    });

    let mut debt = Debt {
        delete_files: live.delete_files,
        snapshots: live.metadata.snapshots.len() as u64,
        manifests: live.manifests,
        manifest_bytes: live.manifest_bytes,
        ..Debt::default()
    };

    let mut l0_by_partition: HashMap<PartitionKey, Vec<usize>> = HashMap::new();
    let mut l1_by_partition: HashMap<PartitionKey, Vec<usize>> = HashMap::new();
    let mut dirty_by_partition: HashMap<PartitionKey, Vec<usize>> = HashMap::new();
    let mut referenced_deletes: HashSet<&str> = HashSet::new();

    for (idx, task) in live.tasks.iter().enumerate() {
        let bytes = task.data_file.file_size_in_bytes;
        let partition =
            PartitionKey::new(task.data_file.partition_spec_id, &task.data_file.partition);
        if bytes < l1_min {
            debt.l0_files += 1;
            debt.l0_bytes = debt.l0_bytes.saturating_add(bytes);
            l0_by_partition
                .entry(partition.clone())
                .or_default()
                .push(idx);
        } else if bytes < l2_min {
            debt.l1_files += 1;
            debt.l1_bytes = debt.l1_bytes.saturating_add(bytes);
            l1_by_partition
                .entry(partition.clone())
                .or_default()
                .push(idx);
        } else {
            debt.l2_files += 1;
            debt.l2_bytes = debt.l2_bytes.saturating_add(bytes);
        }

        let del_files = task.delete_files();
        if del_files > 0 {
            debt.files_with_deletes += 1;
            for d in &task.deletes.positional {
                referenced_deletes.insert(d.data_file.file_path.as_str());
            }
            for d in &task.deletes.equality {
                referenced_deletes.insert(d.data_file.file_path.as_str());
            }
            let deleted = task.deleted_records();
            let records = task.data_file.record_count;
            let heavy_deletes = del_files >= DELETE_TRIGGER_FILES
                || (deleted > 0
                    && (records == 0
                        || u128::from(deleted) * u128::from(DELETE_RATIO_DENOM)
                            >= u128::from(records) * u128::from(DELETE_RATIO_NUM)));
            if heavy_deletes {
                dirty_by_partition.entry(partition).or_default().push(idx);
            }
        }
    }

    let pressure = classify_pressure(&debt, config.max_snapshots);
    let max_snaps = u64::from(config.max_snapshots.max(1));

    // 1. Urgent snapshot expiry when snapshot count is at hard pressure.
    if debt.snapshots >= max_snaps.saturating_mul(2)
        && let Some(expire) = plan_expire(live, config, now_ms, true)
    {
        return Assessment {
            debt,
            pressure,
            action: Some(expire),
        };
    }

    // 2. Fast L0 compaction (merge tiny ingest files into medium L1 files without sorting).
    if let Some(rewrite) = pick_l0_rewrite(&live.tasks, l0_by_partition, target, l1_min) {
        return Assessment {
            debt,
            pressure,
            action: Some(Action::Rewrite(rewrite)),
        };
    }

    // 3. Delete cleanup (files with heavy deletes, or dangling deletes left by prior commits).
    if let Some(rewrite) = pick_delete_rewrite(
        &live.tasks,
        dirty_by_partition,
        live.delete_files,
        referenced_deletes.len() as u64,
        target,
        has_sort_order,
    ) {
        return Assessment {
            debt,
            pressure,
            action: Some(Action::Rewrite(rewrite)),
        };
    }

    // 4. Full L1 -> L2 compaction (sorted if the table defines a default sort order).
    if let Some(rewrite) = pick_l1_rewrite(&live.tasks, l1_by_partition, target, has_sort_order) {
        return Assessment {
            debt,
            pressure,
            action: Some(Action::Rewrite(rewrite)),
        };
    }

    // 5. Routine snapshot expiry (age-based or cap-based).
    let action = plan_expire(live, config, now_ms, false);
    Assessment {
        debt,
        pressure,
        action,
    }
}

/// Priority key for ordering tables in the scheduler: higher sorts first.
pub(crate) fn urgency(debt: &Debt, pressure: Pressure, max_snapshots: u32) -> (Pressure, u64) {
    let ratio = |value: u64, threshold: u64| -> u64 {
        value
            .saturating_mul(1000)
            .checked_div(threshold.max(1))
            .unwrap_or(0)
    };
    let max_snaps = u64::from(max_snapshots.max(1));
    let score = ratio(debt.l0_files, SOFT_L0_FILES)
        .max(ratio(debt.delete_files, SOFT_DELETE_FILES))
        .max(ratio(debt.snapshots, max_snaps))
        .max(ratio(debt.manifests, SOFT_MANIFESTS))
        .max(debt.l1_files);
    (pressure, score)
}

fn classify_pressure(debt: &Debt, max_snapshots: u32) -> Pressure {
    let max_snaps = u64::from(max_snapshots.max(1));
    if debt.l0_files >= STOP_L0_FILES
        || debt.delete_files >= STOP_DELETE_FILES
        || debt.snapshots >= max_snaps.saturating_mul(5)
        || debt.manifests >= STOP_MANIFESTS
    {
        Pressure::Stop
    } else if debt.l0_files >= HARD_L0_FILES
        || debt.delete_files >= HARD_DELETE_FILES
        || debt.snapshots >= max_snaps.saturating_mul(2)
        || debt.manifests >= HARD_MANIFESTS
    {
        Pressure::Hard
    } else if debt.l0_files >= SOFT_L0_FILES
        || debt.delete_files >= SOFT_DELETE_FILES
        || debt.snapshots >= max_snaps
        || debt.manifests >= SOFT_MANIFESTS
    {
        Pressure::Soft
    } else {
        Pressure::None
    }
}

fn pick_l0_rewrite(
    tasks: &[IcebergFileScanTask],
    by_partition: HashMap<PartitionKey, Vec<usize>>,
    target: u64,
    l1_min: u64,
) -> Option<RewriteAction> {
    let l0_max_bytes = (target / 2).max(l1_min);
    let mut best: Option<(usize, u64, Vec<usize>)> = None;
    for mut indices in by_partition.into_values() {
        if indices.len() < 2 {
            continue;
        }
        let total_bytes: u64 = indices
            .iter()
            .map(|&i| tasks[i].data_file.file_size_in_bytes)
            .fold(0, u64::saturating_add);
        if total_bytes < l1_min && indices.len() < L0_TRIGGER_FILES {
            continue;
        }
        indices.sort_by_key(|&i| tasks[i].data_file.file_size_in_bytes);
        let first_size = tasks[indices[0]].data_file.file_size_in_bytes.max(1);
        let mut chosen = Vec::with_capacity(indices.len().min(L0_MAX_FILES));
        let mut chosen_bytes = 0u64;
        for idx in indices {
            let size = tasks[idx].data_file.file_size_in_bytes;
            if chosen.len() >= L0_MAX_FILES {
                break;
            }
            if !chosen.is_empty() && chosen_bytes.saturating_add(size) > l0_max_bytes {
                break;
            }
            if chosen.len() >= 2
                && (chosen_bytes >= l1_min || chosen.len() >= L0_TRIGGER_FILES)
                && size > first_size.saturating_mul(4)
            {
                break;
            }
            chosen.push(idx);
            chosen_bytes = chosen_bytes.saturating_add(size);
        }
        if chosen.len() < 2 {
            continue;
        }
        let better = best
            .as_ref()
            .is_none_or(|(best_n, best_b, _)| (chosen.len(), chosen_bytes) > (*best_n, *best_b));
        if better {
            best = Some((chosen.len(), chosen_bytes, chosen));
        }
    }
    let (_, batch_bytes, indices) = best?;
    let (target_file_size, min_file_size) = balanced_target(batch_bytes, target);
    Some(RewriteAction {
        kind: "compact_l0",
        tasks: indices.into_iter().map(|i| tasks[i].clone()).collect(),
        target_file_size,
        min_file_size,
        sort: false,
        remove_dangling_deletes: true,
    })
}

fn pick_delete_rewrite(
    tasks: &[IcebergFileScanTask],
    by_partition: HashMap<PartitionKey, Vec<usize>>,
    total_delete_files: u64,
    referenced_delete_files: u64,
    target: u64,
    has_sort_order: bool,
) -> Option<RewriteAction> {
    let mut best: Option<(usize, u64, Vec<usize>)> = None;
    for mut indices in by_partition.into_values() {
        indices.sort_by(|&a, &b| {
            let key = |i: usize| (tasks[i].delete_files(), tasks[i].deleted_records());
            key(b).cmp(&key(a))
        });
        let mut chosen = Vec::with_capacity(indices.len().min(DELETE_MAX_FILES));
        let mut chosen_bytes = 0u64;
        for idx in indices {
            let size = tasks[idx].data_file.file_size_in_bytes;
            if chosen.len() >= DELETE_MAX_FILES {
                break;
            }
            if !chosen.is_empty() && chosen_bytes.saturating_add(size) > target {
                break;
            }
            chosen.push(idx);
            chosen_bytes = chosen_bytes.saturating_add(size);
        }
        let deletes: usize = chosen.iter().map(|&i| tasks[i].delete_files()).sum();
        let better = best
            .as_ref()
            .is_none_or(|(best_d, best_b, _)| (deletes, chosen_bytes) > (*best_d, *best_b));
        if better {
            best = Some((deletes, chosen_bytes, chosen));
        }
    }
    if let Some((_, batch_bytes, indices)) = best {
        let (target_file_size, min_file_size) = balanced_target(batch_bytes, target);
        return Some(RewriteAction {
            kind: "compact_deletes",
            tasks: indices.into_iter().map(|i| tasks[i].clone()).collect(),
            target_file_size,
            min_file_size,
            sort: has_sort_order,
            remove_dangling_deletes: true,
        });
    }

    // Dangling delete files that no live data file references: rewrite the smallest file with
    // `remove_dangling_deletes = true` to clear them from the snapshot.
    let dangling = total_delete_files.saturating_sub(referenced_delete_files);
    if dangling >= DELETE_TRIGGER_FILES as u64 {
        let smallest = tasks
            .iter()
            .min_by_key(|task| task.data_file.file_size_in_bytes)?
            .clone();
        let (target_file_size, min_file_size) =
            balanced_target(smallest.data_file.file_size_in_bytes, target);
        return Some(RewriteAction {
            kind: "compact_deletes",
            tasks: vec![smallest],
            target_file_size,
            min_file_size,
            sort: has_sort_order,
            remove_dangling_deletes: true,
        });
    }
    None
}

fn pick_l1_rewrite(
    tasks: &[IcebergFileScanTask],
    by_partition: HashMap<PartitionKey, Vec<usize>>,
    target: u64,
    has_sort_order: bool,
) -> Option<RewriteAction> {
    let mut best: Option<(u64, Vec<usize>)> = None;
    for mut indices in by_partition.into_values() {
        if indices.len() < 2 {
            continue;
        }
        let total_bytes: u64 = indices
            .iter()
            .map(|&i| tasks[i].data_file.file_size_in_bytes)
            .fold(0, u64::saturating_add);
        if total_bytes < target {
            continue;
        }
        indices.sort_by_key(|&i| tasks[i].data_file.file_size_in_bytes);
        let mut chosen = Vec::with_capacity(indices.len().min(L1_MAX_FILES));
        let mut chosen_bytes = 0u64;
        for idx in indices {
            let size = tasks[idx].data_file.file_size_in_bytes;
            if chosen.len() >= L1_MAX_FILES {
                break;
            }
            if chosen.len() >= 2 && chosen_bytes >= target {
                break;
            }
            chosen.push(idx);
            chosen_bytes = chosen_bytes.saturating_add(size);
        }
        if chosen.len() < 2 {
            continue;
        }
        let better = best
            .as_ref()
            .is_none_or(|(best_b, _)| chosen_bytes > *best_b);
        if better {
            best = Some((chosen_bytes, chosen));
        }
    }
    let (batch_bytes, indices) = best?;
    let (target_file_size, min_file_size) = balanced_target(batch_bytes, target);
    Some(RewriteAction {
        kind: "compact_l1",
        tasks: indices.into_iter().map(|i| tasks[i].clone()).collect(),
        target_file_size,
        min_file_size,
        sort: has_sort_order,
        remove_dangling_deletes: true,
    })
}

fn plan_expire(
    live: &LiveTable,
    config: &PolicyConfig,
    now_ms: i64,
    urgent: bool,
) -> Option<Action> {
    let default_age_ms = i64::try_from(config.snapshot_max_age.as_millis()).unwrap_or(i64::MAX);
    let max_age_ms = table_i64(
        &live.metadata.properties,
        MAX_SNAPSHOT_AGE_PROPERTY,
        default_age_ms,
    )
    .max(0);
    let min_keep = table_i32(&live.metadata.properties, MIN_SNAPSHOTS_KEEP_PROPERTY, 1).max(1);
    let max_snaps = i32::try_from(config.max_snapshots.max(1)).unwrap_or(i32::MAX);
    let snapshots = live.metadata.snapshots.len();

    let age_cutoff = now_ms.saturating_sub(max_age_ms);
    let age_expirable =
        count_expirable_snapshots(&live.metadata, now_ms, age_cutoff, min_keep).unwrap_or(0);

    // Cap-based expiry when snapshot count exceeds `max_snapshots`, respecting a short grace
    // window (capped by the table's max age) so concurrent queries keep their snapshot.
    let grace_ms = SNAPSHOT_GRACE_MS.min(max_age_ms);
    let cap_cutoff = now_ms.saturating_sub(grace_ms);
    let cap_retain = min_keep.max(max_snaps);
    let cap_batch = if urgent {
        1
    } else {
        (config.max_snapshots as usize / 10).clamp(1, 20)
    };
    let cap_expirable = if snapshots > cap_retain as usize && cap_cutoff > age_cutoff {
        count_expirable_snapshots(&live.metadata, now_ms, cap_cutoff, cap_retain).unwrap_or(0)
    } else {
        0
    };

    if cap_expirable >= cap_batch && cap_expirable >= age_expirable {
        return Some(Action::ExpireSnapshots {
            older_than_ms: cap_cutoff,
            retain_last: cap_retain,
        });
    }
    if age_expirable > 0 {
        return Some(Action::ExpireSnapshots {
            older_than_ms: age_cutoff,
            retain_last: min_keep,
        });
    }
    None
}

fn balanced_target(batch_bytes: u64, target: u64) -> (u64, u64) {
    if batch_bytes <= target {
        return (target.max(2), (target / 2).max(1));
    }
    let files = batch_bytes.div_ceil(target).max(1);
    let balanced = batch_bytes.div_ceil(files).max(2);
    (balanced, (balanced / 2).max(1))
}

fn table_u64(props: &HashMap<String, String>, key: &str, default: u64) -> u64 {
    props
        .get(key)
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn table_i64(props: &HashMap<String, String>, key: &str, default: i64) -> i64 {
    props
        .get(key)
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn table_i32(props: &HashMap<String, String>, key: &str, default: i32) -> i32 {
    props
        .get(key)
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}
