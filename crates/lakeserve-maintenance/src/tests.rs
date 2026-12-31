use std::collections::HashMap;
use std::time::Duration;

use crate::compaction::{effective_base, select, select_in_partition};
use crate::{
    Action, DataFileInfo, InsertPressure, LastRuns, PartitionId, Policy, PressureLevel,
    SnapshotInfo, StatisticsState, TableFileCounts, insert_pressure, is_maintained,
    partition_pressure, plan,
};

const MIB: u64 = 1 << 20;
const HOUR_MS: i64 = 60 * 60 * 1000;

fn partition(index: u32) -> PartitionId {
    PartitionId {
        spec_id: 0,
        key: index.to_le_bytes().to_vec(),
    }
}

fn table(policy: &Policy) -> TableFileCounts {
    TableFileCounts {
        maintained: true,
        min_file_size: policy.min_file_size,
        ..TableFileCounts::default()
    }
}

/// Adds `sizes` to partition `index` as appends at `added_ms`, one data sequence number each.
fn append(counts: &mut TableFileCounts, index: u32, sizes: &[u64], added_ms: i64) {
    for size in sizes {
        let sequence = counts.unfinished_files() as i64 + counts.data_files().0 as i64 + 1;
        counts.add_data_file(
            partition(index),
            || format!("p={index}"),
            DataFileInfo {
                path: format!("p{index}-{sequence}-{size}"),
                size: *size,
                records: *size / 100,
                data_sequence: sequence,
                added_ms,
            },
            true,
        );
    }
}

#[test]
fn a_maintained_table_is_checked_for_orphan_files_even_if_its_snapshot_never_changes() {
    let policy = Policy::default();
    assert!(
        plan(&table(&policy), &policy, 48 * HOUR_MS, &LastRuns::default())
            .actions
            .iter()
            .any(|action| action.kind() == "remove_orphan_files")
    );
    let last = LastRuns {
        orphan_ms: Some(HOUR_MS),
        ..Default::default()
    };
    let due = |policy: &Policy, now| {
        plan(&table(policy), policy, now, &last)
            .actions
            .contains(&Action::RemoveOrphanFiles)
    };
    assert!(!due(&policy, 25 * HOUR_MS - 1));
    assert!(due(&policy, 25 * HOUR_MS));
    let fast = Policy::for_table(
        &[(
            "lakeserve.maintenance.orphan-interval-ms".into(),
            "50".into(),
        )]
        .into(),
    );
    assert!(!due(&fast, HOUR_MS + 49));
    assert!(due(&fast, HOUR_MS + 50));
    assert!(!due(
        &Policy {
            gc_enabled: false,
            ..fast
        },
        HOUR_MS + 50
    ));
}

#[test]
fn maintenance_only_schedules_gc_when_the_procedure_allows_it() {
    for (property, enabled) in [(" FALSE ", false), ("bad", false), (" TrUe ", true)] {
        let policy = Policy::for_table(&[("gc.enabled".into(), property.into())].into());
        let actions = plan(&table(&policy), &policy, 48 * HOUR_MS, &LastRuns::default()).actions;
        assert_eq!(
            actions.contains(&Action::RemoveOrphanFiles),
            enabled,
            "{property}"
        );
    }
}

#[test]
fn table_properties_override_the_policy() {
    let properties: HashMap<String, String> = [
        ("write.target-file-size-bytes", "1000"),
        ("lakeserve.maintenance.base", "5"),
        ("lakeserve.maintenance.max-snapshots", "20"),
        ("lakeserve.maintenance.idle-after-ms", "60000"),
        ("lakeserve.maintenance.file-cost-bytes", "not a number"),
        ("history.expire.max-snapshot-age-ms", "1000"),
        ("gc.enabled", "false"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    let policy = Policy::for_table(&properties);
    assert_eq!(policy.target_file_size, 1000);
    assert_eq!(policy.min_file_size, 750);
    assert_eq!(policy.base, 5.0);
    assert_eq!(policy.max_snapshots, 20);
    assert_eq!(policy.idle_after, Duration::from_secs(60));
    assert_eq!(policy.file_cost, Policy::default().file_cost);
    assert_eq!(policy.max_snapshot_age, Duration::from_secs(1));
    assert!(!policy.gc_enabled);
    assert!(!is_maintained(&properties));
    let marked = HashMap::from([(crate::MAINTAINED_PROPERTY.to_string(), "true".to_string())]);
    assert!(is_maintained(&marked));
}

#[test]
fn done_threshold_uses_the_writers_target() {
    for (size, min) in [(1, 0), (7, 5), (1023, 767)] {
        let policy =
            Policy::for_table(&[(crate::TARGET_FILE_SIZE.into(), size.to_string())].into());
        assert_eq!((policy.target_file_size, policy.min_file_size), (size, min));
    }
}

#[test]
fn delete_ratio_can_be_passed_to_rewrite_data_files() {
    for value in ["0", "1.01"] {
        let policy = Policy::for_table(
            &[("lakeserve.maintenance.delete-ratio".into(), value.into())].into(),
        );
        assert_eq!(policy.delete_ratio, Policy::default().delete_ratio);
    }
}

#[test]
fn invalid_float_properties_keep_the_default_policy() {
    let defaults = Policy::default();
    for value in ["NaN", "-inf", "inf", "-1"] {
        let properties = ["base", "min-base", "delete-ratio", "stats-changed-ratio"]
            .map(|name| (format!("lakeserve.maintenance.{name}"), value.to_owned()))
            .into();
        let policy = Policy::for_table(&properties);
        assert_eq!(policy.base, defaults.base);
        assert_eq!(policy.min_base, defaults.min_base);
        assert_eq!(policy.delete_ratio, defaults.delete_ratio);
        assert_eq!(policy.stats_changed_ratio, defaults.stats_changed_ratio);
    }
}

#[test]
fn zero_stats_threshold_only_recomputes_after_a_change() {
    let policy = Policy {
        stats_changed_ratio: 0.0,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    counts.records = 10;
    counts.statistics.present = true;
    assert!(
        plan(&counts, &policy, 0, &LastRuns::default())
            .actions
            .is_empty()
    );
    counts.statistics.unreflected_rows = 1;
    assert_eq!(
        plan(&counts, &policy, 0, &LastRuns::default()).next(),
        Some(&Action::ComputeStats)
    );
}

#[test]
fn largest_snapshot_cap_never_expires_young_snapshots() {
    let policy = Policy {
        max_snapshots: usize::MAX,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    for id in [1, 2] {
        counts.snapshots.push(SnapshotInfo {
            id,
            parent_id: None,
            timestamp_ms: 0,
        });
    }
    assert!(
        plan(&counts, &policy, 1, &LastRuns::default())
            .actions
            .is_empty()
    );
}

#[test]
fn an_empty_backlog_never_blocks_inserts() {
    let policy = Policy {
        slow_files: 0,
        reject_files: 0,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    assert_eq!(insert_pressure(&counts, &policy), InsertPressure::None);
    append(&mut counts, 0, &[MIB], 0);
    assert_eq!(
        partition_pressure(&counts.partitions[&partition(0)], &policy),
        PressureLevel::None
    );
}

#[test]
fn pressure_excludes_files_that_no_capped_run_can_reduce() {
    let policy = Policy {
        target_file_size: 100,
        min_file_size: 75,
        max_files_per_run: 2,
        max_bytes_per_run: 100,
        reject_files: 3,
        slow_files: 2,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    append(&mut counts, 0, &[60, 60, 60], 0);
    assert_eq!(insert_pressure(&counts, &policy), InsertPressure::None);
    append(&mut counts, 0, &[30], 0);
    let backlog = plan(&counts, &policy, HOUR_MS, &LastRuns::default()).backlog;
    assert_eq!(backlog.mergeable_files, 2);
    assert_eq!(backlog.pressure, Some(PressureLevel::Slow));
}

#[test]
fn urgency_lowers_the_base_with_files_and_age() {
    let policy = Policy::default();
    let young = Duration::from_secs(1);
    assert_eq!(effective_base(&policy, 4, young), 8.0);
    assert_eq!(effective_base(&policy, 40, young), 5.0);
    assert_eq!(effective_base(&policy, 64, young), 2.0);
    assert_eq!(effective_base(&policy, 4, Duration::from_secs(3600)), 2.0);
    let half = Duration::from_secs(10) + Duration::from_secs(3590) / 2;
    assert!((effective_base(&policy, 4, half) - 5.0).abs() < 1e-9);
}

#[test]
fn only_balanced_runs_of_young_files_are_merged() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    let now = 1_000_000;
    append(&mut counts, 0, &[200 * MIB, MIB], now);
    assert!(
        select(&counts, &policy, now).is_empty(),
        "a large file with one small file is unbalanced"
    );
    append(&mut counts, 0, &[MIB; 8], now);
    let runs = select(&counts, &policy, now);
    let [run] = runs.as_slice() else {
        unreachable!("one partition has one run: {runs:?}");
    };
    assert_eq!(
        run.paths.len(),
        9,
        "the small files are merged, the large one is not"
    );
    assert_eq!(run.outputs, 1);
    assert_eq!(run.removes(), 8);
}

#[test]
fn an_idle_partition_that_fits_in_one_file_finishes_in_one_pass() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    append(&mut counts, 0, &[100 * MIB, 30 * MIB, 4 * MIB, 50 * MIB], 0);
    assert!(select(&counts, &policy, 60_000).is_empty());
    let mut now = HOUR_MS + 1;
    let mut compactions = 0;
    loop {
        let runs = select(&counts, &policy, now);
        let Some(run) = runs.first() else { break };
        compactions += 1;
        assert!(compactions < 10, "the partition does not converge");
        let partition = counts
            .partitions
            .get(&run.partition)
            .cloned()
            .unwrap_or_default();
        for file in partition
            .unfinished
            .iter()
            .filter(|file| run.paths.contains(&file.path))
        {
            counts.remove_data_file(&run.partition, &file.path, file.size, file.records);
        }
        counts.add_data_file(
            run.partition.clone(),
            String::new,
            DataFileInfo {
                path: format!("compacted-{compactions}"),
                size: run.bytes,
                records: run.bytes / 100,
                data_sequence: 100 + compactions,
                added_ms: now,
            },
            false,
        );
        now += 1000;
    }
    assert_eq!(compactions, 1);
    assert_eq!(counts.data_files(), (1, 184 * MIB));
}

#[test]
fn finishing_an_idle_partition_respects_limits_and_leaves_finished_files_alone() {
    let policy = Policy {
        min_file_size: 102 * MIB,
        max_bytes_per_run: 102 * MIB,
        max_files_per_run: 3,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    append(
        &mut counts,
        0,
        &[policy.min_file_size, 100 * MIB, MIB, MIB],
        0,
    );
    let run = &select(&counts, &policy, HOUR_MS)[0];
    assert_eq!(run.bytes, 102 * MIB);
    assert_eq!(run.paths.len(), 3);
    assert_eq!(run.outputs, 1);
    assert_eq!(run.score, (57 * MIB) as f64);
    for capped in [
        Policy {
            max_files_per_run: 2,
            ..policy.clone()
        },
        Policy {
            max_bytes_per_run: 102 * MIB - 1,
            ..policy.clone()
        },
    ] {
        let run = &select(&counts, &capped, HOUR_MS)[0];
        assert_eq!(run.bytes, 2 * MIB);
        assert_eq!(run.paths.len(), 2);
    }
}

#[test]
fn a_busy_partition_keeps_its_cheaper_run_until_it_goes_idle() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    append(&mut counts, 0, &[10 * MIB, MIB, MIB, MIB], 0);
    // Both runs are balanced just before the cutoff. The three small files cost less.
    let young = select(&counts, &policy, HOUR_MS - 1);
    assert_eq!(young[0].bytes, 3 * MIB);
    assert_eq!(select(&counts, &policy, HOUR_MS)[0].bytes, 13 * MIB);
}

#[test]
fn an_idle_partition_that_could_finish_a_subset_still_picks_the_best_score() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    append(&mut counts, 0, &[policy.min_file_size - MIB, MIB, MIB], 0);
    assert_eq!(select(&counts, &policy, HOUR_MS)[0].bytes, 2 * MIB);
}

#[test]
fn a_table_of_many_partitions_of_one_small_file_has_no_backpressure() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    for index in 0..1024 {
        append(&mut counts, index, &[MIB], 0);
    }
    assert_eq!(counts.unfinished_files(), 1024);
    assert_eq!(insert_pressure(&counts, &policy), InsertPressure::None);
    let planned = plan(&counts, &policy, 60_000, &LastRuns::default());
    assert_eq!(planned.backlog.mergeable_files, 0);
    assert_eq!(planned.backlog.pressure, Some(PressureLevel::None));
    assert!(planned.actions.is_empty(), "{:?}", planned.actions);
}

#[test]
fn backpressure_grows_with_the_mergeable_files_of_one_partition() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    append(&mut counts, 0, &[MIB; 20], 0);
    assert_eq!(
        partition_pressure(&counts.partitions[&partition(0)], &policy),
        PressureLevel::Compact
    );
    assert_eq!(insert_pressure(&counts, &policy), InsertPressure::None);
    append(&mut counts, 1, &[MIB; 225], 0);
    let InsertPressure::Slow { extra_interval } = insert_pressure(&counts, &policy) else {
        unreachable!("{:?}", insert_pressure(&counts, &policy));
    };
    assert!(extra_interval > Duration::ZERO && extra_interval < policy.max_insert_delay);
    append(&mut counts, 1, &[MIB; 100], 0);
    assert_eq!(
        insert_pressure(&counts, &policy),
        InsertPressure::Reject {
            retry_after: policy.reject_retry_after
        }
    );
    counts.maintained = false;
    assert_eq!(insert_pressure(&counts, &policy), InsertPressure::None);
}

#[test]
fn compaction_relaxes_insert_pressure_before_spending_the_byte_budget_elsewhere() {
    let policy = Policy {
        slow_files: 4,
        reject_files: 4,
        max_bytes_per_run: 40 * MIB,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    append(&mut counts, 0, &[MIB; 2], 0);
    append(&mut counts, 1, &[10 * MIB; 4], 0);
    assert!(matches!(
        insert_pressure(&counts, &policy),
        InsertPressure::Reject { .. }
    ));
    let runs = select(&counts, &policy, HOUR_MS);
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].partition, partition(1));
}

#[test]
fn compaction_under_pressure_comes_before_the_other_actions() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    counts.records = 1000;
    append(&mut counts, 0, &[MIB; 40], 0);
    let planned = plan(&counts, &policy, 1000, &LastRuns::default());
    let kinds: Vec<_> = planned.actions.iter().map(Action::kind).collect();
    assert_eq!(kinds, ["compact", "compute_stats"]);
}

#[test]
fn statistics_are_computed_when_missing_or_stale() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    counts.records = 1000;
    let due = |counts: &TableFileCounts, last: &LastRuns| {
        plan(counts, &policy, 10 * HOUR_MS, last)
            .actions
            .contains(&Action::ComputeStats)
    };
    assert!(due(&counts, &LastRuns::default()), "no statistics");
    counts.statistics = StatisticsState {
        present: true,
        unreflected_rows: 99,
        appends_only_since: false,
    };
    assert!(!due(&counts, &LastRuns::default()), "under the threshold");
    counts.statistics.unreflected_rows = 100;
    assert!(due(&counts, &LastRuns::default()), "at the threshold");
    let recent = LastRuns {
        stats_ms: Some(10 * HOUR_MS - 1000),
        ..LastRuns::default()
    };
    assert!(!due(&counts, &recent), "computed a moment ago");
    counts.records = 0;
    assert!(!due(&counts, &LastRuns::default()), "an empty table");
}

#[test]
fn snapshots_expire_past_the_cap_or_their_age() {
    let policy = Policy {
        max_snapshots: 10,
        ..Policy::default()
    };
    let mut counts = table(&policy);
    let now = 100 * HOUR_MS;
    let snapshots = |count: i64, step: i64| -> Vec<SnapshotInfo> {
        (1..=count)
            .map(|id| SnapshotInfo {
                id,
                parent_id: (id > 1).then_some(id - 1),
                timestamp_ms: now - (count - id + 1) * step,
            })
            .collect()
    };
    counts.snapshots = snapshots(11, 1000);
    counts.snapshot_id = Some(11);
    let expiry = |counts: &TableFileCounts, last: &LastRuns| {
        plan(counts, &policy, now, last)
            .actions
            .into_iter()
            .find(|action| matches!(action, Action::ExpireSnapshots { .. }))
    };
    assert_eq!(
        expiry(&counts, &LastRuns::default()),
        None,
        "within the slack"
    );
    counts.snapshots = snapshots(12, 1000);
    counts.snapshot_id = Some(12);
    assert_eq!(
        expiry(&counts, &LastRuns::default()),
        Some(Action::ExpireSnapshots {
            older_than_ms: Some(now - 10 * 1000)
        })
    );
    counts.snapshots = snapshots(3, 3 * 24 * HOUR_MS);
    counts.snapshot_id = Some(3);
    assert_eq!(
        expiry(&counts, &LastRuns::default()),
        Some(Action::ExpireSnapshots {
            older_than_ms: None
        })
    );
    let recent = LastRuns {
        expire_ms: Some(now - 1000),
        ..LastRuns::default()
    };
    assert_eq!(expiry(&counts, &recent), None);
    let kept = Policy {
        gc_enabled: false,
        ..policy.clone()
    };
    assert!(
        plan(&counts, &kept, now, &LastRuns::default())
            .actions
            .is_empty()
    );
}

#[test]
fn files_with_many_deletes_are_rewritten_on_their_own() {
    let policy = Policy::default();
    let mut counts = table(&policy);
    append(&mut counts, 0, &[400 * MIB], 0);
    for _ in 0..3 {
        counts.change_delete_file(partition(0), String::new, 1_000_000, true);
    }
    let planned = plan(&counts, &policy, 10 * HOUR_MS, &LastRuns::default());
    assert_eq!(
        planned.actions,
        [Action::RemoveDeletes {
            partitions: vec!["p=0".to_string()]
        }]
    );
    let other = select_in_partition(&partition(0), &counts.partitions[&partition(0)], &policy, 0);
    assert_eq!(other, None);
}

#[test]
fn reclustering_can_be_disabled_without_disabling_size_compaction() {
    let properties = [(
        "lakeserve.maintenance.recluster".to_string(),
        "FALSE".to_string(),
    )]
    .into();
    let policy = Policy::for_table(&properties);
    assert_eq!(
        policy,
        Policy {
            recluster: false,
            ..Policy::default()
        }
    );
    assert!(Policy::default().recluster);
}
