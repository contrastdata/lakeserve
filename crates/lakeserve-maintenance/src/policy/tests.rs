#![expect(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use super::*;
use crate::action::{Argument, ColumnPredicate};
use crate::table::{
    ManifestStats, PartitionField, PartitionSpec, PartitionValue, SnapshotInfo, Transform,
};
use crate::testing::{day, day_spec};

const TARGET: u64 = 1600;
const L1_MIN: u64 = 100;
const FULL_MIN: u64 = 1200;
const NOW: i64 = 1_800_000_000_000;
const MINUTE: i64 = 60_000;

fn policy() -> Policy {
    Policy::new(PolicyConfig::default()).unwrap()
}

fn file(partition: PartitionKey, size: u64) -> DataFile {
    DataFile {
        partition,
        size_bytes: size,
        record_count: 100,
        deleted_rows: 0,
        delete_files: 0,
        added_at_ms: Some(NOW),
    }
}

fn state(files: Vec<DataFile>) -> TableState {
    TableState {
        specs: day_spec(),
        data_files: files,
        properties: TableProperties {
            target_file_size_bytes: Some(TARGET),
            ..TableProperties::default()
        },
        ..TableState::default()
    }
}

fn files(partition: i32, sizes: impl IntoIterator<Item = u64>) -> Vec<DataFile> {
    sizes
        .into_iter()
        .map(|size| file(day(partition), size))
        .collect()
}

fn rewrite(planned: &Planned) -> &RewriteDataFiles {
    match &planned.action {
        Action::RewriteDataFiles(rewrite) => Some(rewrite),
        _ => None,
    }
    .unwrap()
}

fn pass(planned: &Planned) -> Pass {
    match &planned.key {
        PlanKey::Rewrite { pass, .. } => Some(*pass),
        _ => None,
    }
    .unwrap()
}

#[test]
fn bounds_come_from_the_table_property_or_the_default() {
    let policy = policy();
    let bounds = policy.bounds(&state(Vec::new()).properties);
    assert_eq!(
        (bounds.target, bounds.l1_min, bounds.full_min),
        (TARGET, L1_MIN, FULL_MIN)
    );
    let default = policy.bounds(&TableProperties::default());
    assert_eq!(default.target, 512 << 20);
    assert_eq!(default.l1_min, 32 << 20);
    assert_eq!(default.full_min, 384 << 20);
}

#[test]
fn a_healthy_table_has_no_work_and_no_pressure() {
    let mut all = files(1, [3; 31]);
    all.extend(files(1, [200, 300, 400]));
    all.extend(files(1, [1200, 1600, 5000]));
    all.extend(files(2, [20; 4]));
    let assessment = policy().assess(&state(all), NOW);
    assert_eq!(assessment.candidates, Vec::new());
    assert_eq!(assessment.pressure, Pressure::None);
    let debt = assessment.debt;
    assert_eq!(debt.partitions, 2);
    assert_eq!(
        debt.l0,
        TierDebt {
            files: 35,
            bytes: 173
        }
    );
    assert_eq!(
        debt.l1,
        TierDebt {
            files: 3,
            bytes: 900
        }
    );
    assert_eq!(
        debt.l2,
        TierDebt {
            files: 3,
            bytes: 7800
        }
    );
    assert_eq!(debt.worst_partition_small_files, 34);
    assert_eq!(debt.worst_partition_small_bytes, 993);
    assert_eq!(debt.small_files(), 38);
    assert_eq!(debt.small_bytes(), 1073);
    assert_eq!(debt.target_file_size_bytes, TARGET);
    assert_eq!(assessment.headroom, Headroom { files: 1, bytes: 7 });
}

#[test]
fn l0_files_are_merged_once_they_make_an_l1_file() {
    let below = policy().assess(&state(files(1, [24; 4])), NOW);
    assert_eq!(below.candidates, Vec::new());
    assert_eq!(
        below.headroom,
        Headroom {
            files: 28,
            bytes: 4
        }
    );

    let assessment = policy().assess(&state(files(1, [25; 4])), NOW);
    assert_eq!(assessment.pressure, Pressure::Soft);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::L0Bytes);
    assert_eq!(pass(planned), Pass::L0);
    assert_eq!((planned.input_files, planned.input_bytes), (4, 100));
    let rewrite = rewrite(planned);
    assert_eq!(
        rewrite.input_size,
        SizeRange {
            min: 0,
            max: L1_MIN
        }
    );
    assert_eq!(rewrite.target_file_size_bytes, TARGET);
    assert_eq!(rewrite.min_input_files, 2);
    assert_eq!(rewrite.strategy, RewriteStrategy::Binpack);
    assert_eq!(rewrite.deletes, None);
    assert_eq!(rewrite.partition.key, day(1));
}

#[test]
fn a_promotion_takes_the_whole_tier_whatever_its_sizes() {
    let lopsided = policy().assess(&state(files(1, [5, 5, 89])), NOW);
    assert_eq!(lopsided.candidates, Vec::new());

    let assessment = policy().assess(&state(files(1, [5, 6, 89, 300])), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::L0Bytes);
    assert_eq!((planned.input_files, planned.input_bytes), (3, 100));

    let single = policy().assess(&state(files(1, [99, 300])), NOW);
    assert_eq!(single.candidates, Vec::new());
}

#[test]
fn crowded_l0_merges_only_similar_files() {
    let mut sizes = vec![1; 31];
    sizes.push(60);
    let assessment = policy().assess(&state(files(1, sizes)), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::L0Files);
    assert_eq!((planned.input_files, planned.input_bytes), (31, 31));
    assert_eq!(rewrite(planned).input_size, SizeRange { min: 0, max: 60 });
}

#[test]
fn crowded_l0_without_similar_files_merges_all_of_it() {
    let spread = [1u64, 2, 4, 8, 16, 32];
    assert_eq!(
        policy().assess(&state(files(1, spread)), NOW).candidates,
        Vec::new()
    );

    let config = PolicyConfig {
        l0_soft_files: 6,
        hard_small_files: 64,
        ..PolicyConfig::default()
    };
    let crowded = Policy::new(config)
        .unwrap()
        .assess(&state(files(1, spread)), NOW);
    let planned = crowded.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::L0Files);
    assert_eq!((planned.input_files, planned.input_bytes), (6, 63));
    assert_eq!(rewrite(planned).input_size.max, L1_MIN);
}

#[test]
fn l1_files_are_merged_into_full_files_of_even_size() {
    let below = policy().assess(&state(files(1, [500, 500, 599])), NOW);
    assert_eq!(below.candidates, Vec::new());
    assert_eq!(below.headroom.bytes, 1);

    let assessment = policy().assess(&state(files(1, [500, 500, 600, 400, 1300])), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::L1Bytes);
    assert_eq!(pass(planned), Pass::L1);
    assert_eq!((planned.input_files, planned.input_bytes), (4, 2000));
    let merged = rewrite(planned);
    assert_eq!(
        merged.input_size,
        SizeRange {
            min: L1_MIN,
            max: FULL_MIN
        }
    );
    assert_eq!(merged.target_file_size_bytes, 2000);

    let two = policy().assess(&state(files(1, [1100, 1100, 1100])), NOW);
    assert_eq!(
        rewrite(two.next(|_| false).unwrap()).target_file_size_bytes,
        1650
    );
}

#[test]
fn full_files_are_left_alone_without_deletes() {
    let assessment = policy().assess(&state(files(1, [1200; 300])), NOW);
    assert_eq!(assessment.candidates, Vec::new());
    assert_eq!(assessment.pressure, Pressure::None);
    assert_eq!(assessment.debt.l2.files, 300);
}

#[test]
fn hollow_files_are_rewritten_for_their_deletes() {
    let mut all = files(1, [1600, 1600, 50]);
    all[0].deleted_rows = 29;
    let clean = policy().assess(&state(all.clone()), NOW);
    assert_eq!(clean.candidates, Vec::new());

    all[0].deleted_rows = 30;
    all[2].delete_files = 8;
    let mut table = state(all);
    table.delete_file_count = 9;
    let assessment = policy().assess(&table, NOW);
    assert_eq!(assessment.pressure, Pressure::Soft);
    assert_eq!(assessment.debt.hollow_data_files, 2);
    assert_eq!(assessment.debt.delete_files, 9);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::Deletes);
    assert_eq!(pass(planned), Pass::Deletes);
    assert_eq!(planned.input_files, 2);
    let rewrite = rewrite(planned);
    assert_eq!(rewrite.input_size, SizeRange::ALL);
    assert_eq!(rewrite.min_input_files, 1);
    assert_eq!(
        rewrite.deletes,
        Some(DeleteThresholds {
            ratio_percent: 30,
            delete_files: 8
        })
    );
}

#[test]
fn a_pass_stays_within_its_budget() {
    let config = PolicyConfig {
        max_rewrite_files: 40,
        ..PolicyConfig::default()
    };
    let sizes = (0..200).map(|index| 10 + index % 50);
    let assessment = Policy::new(config)
        .unwrap()
        .assess(&state(files(1, sizes)), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(pass(planned), Pass::L0);
    assert_eq!(planned.input_files, 40);
    assert_eq!(rewrite(planned).input_size, SizeRange { min: 0, max: 20 });

    let config = PolicyConfig {
        max_rewrite_bytes: 1,
        ..PolicyConfig::default()
    };
    let l1 = (0..40).map(|index| 300 + index);
    let assessment = Policy::new(config)
        .unwrap()
        .assess(&state(files(1, l1)), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(pass(planned), Pass::L1);
    assert!(planned.input_bytes <= 2 * TARGET, "{planned:?}");
    assert_eq!(planned.input_files, 10);
    assert_eq!(rewrite(planned).max_group_bytes, 2 * TARGET);
}

#[test]
fn hard_pressure_always_comes_with_a_pass() {
    let by_count = policy().assess(&state(files(1, (0..128).map(|index| 1 + index % 3))), NOW);
    assert_eq!(by_count.pressure, Pressure::Hard);
    assert_eq!(pass(by_count.next(|_| false).unwrap()), Pass::L0);

    let soft = policy().assess(&state(files(1, (0..127).map(|index| 1 + index % 3))), NOW);
    assert_eq!(soft.pressure, Pressure::Soft);

    let l1_only = policy().assess(&state(files(1, [100; 128])), NOW);
    assert_eq!(l1_only.pressure, Pressure::Hard);
    assert_eq!(pass(l1_only.next(|_| false).unwrap()), Pass::L1);

    let by_bytes = policy().assess(&state(files(1, [1199; 11])), NOW);
    assert_eq!(by_bytes.debt.worst_partition_small_bytes, 13_189);
    assert_eq!(by_bytes.pressure, Pressure::Hard);
    assert!(by_bytes.next(|_| false).is_some());
    let under = policy().assess(&state(files(1, [1199; 10])), NOW);
    assert_eq!(under.pressure, Pressure::Soft);
}

#[test]
fn stop_pressure_takes_the_hard_bounds_many_times_over() {
    let sizes = |count: u64| (0..count).map(|index| 1 + index % 3);
    let hard = policy().assess(&state(files(1, sizes(511))), NOW);
    assert_eq!(hard.pressure, Pressure::Hard);
    let stop = policy().assess(&state(files(1, sizes(512))), NOW);
    assert_eq!(stop.pressure, Pressure::Stop);
    assert_eq!(pass(stop.next(|_| false).unwrap()), Pass::L0);

    let by_bytes = policy().assess(&state(files(1, [1199; 43])), NOW);
    assert_eq!(by_bytes.pressure, Pressure::Stop);
    let under = policy().assess(&state(files(1, [1199; 42])), NOW);
    assert_eq!(under.pressure, Pressure::Hard);

    let blocked = stop.pressure_unless(|key| matches!(key, PlanKey::Rewrite { .. }));
    assert_eq!(blocked, Pressure::Soft);
}

#[test]
fn l0_passes_have_their_own_smaller_budget() {
    let sizes = || (0..300).map(|index| 1 + index % 99);
    let assessment = policy().assess(&state(files(1, sizes())), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(pass(planned), Pass::L0);
    assert!((48..=64).contains(&planned.input_files), "{planned:?}");

    let config = PolicyConfig {
        max_l0_rewrite_bytes: 1,
        ..PolicyConfig::default()
    };
    let assessment = Policy::new(config)
        .unwrap()
        .assess(&state(files(1, sizes())), NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(pass(planned), Pass::L0);
    assert!(
        (L1_MIN..=2 * L1_MIN).contains(&planned.input_bytes),
        "{planned:?}"
    );
}

#[test]
fn a_side_pass_selects_none_of_the_running_actions_files() {
    let mut all = files(1, [10; 130]);
    all.extend(files(2, [10; 60]));
    all.extend(files(3, [700; 3]));
    let assessment = policy().assess(&state(all), NOW);
    let running = assessment.next(|_| false).unwrap();
    assert_eq!(rewrite(running).partition.key, day(1));
    let beside = assessment.next_beside(running, |_| false).unwrap();
    assert_eq!(rewrite(beside).partition.key, day(2));
    assert_eq!(pass(beside), Pass::L0);
    assert!(beside.disjoint(running) && running.disjoint(beside));
    assert!(!running.disjoint(running));
    assert!(
        assessment
            .next_beside(running, |key| matches!(
                key,
                PlanKey::Rewrite { partition, .. } if *partition == day(2)
            ))
            .is_none()
    );

    let one = policy().assess(&state(files(1, [10; 130])), NOW);
    let running = one.next(|_| false).unwrap();
    assert!(one.next_beside(running, |_| false).is_none());
}

#[test]
fn the_partition_under_hard_pressure_goes_first() {
    let mut all = files(1, [10; 40]);
    all.extend(files(2, [10; 130]));
    all.extend(files(3, [10; 60]));
    let assessment = policy().assess(&state(all), NOW);
    let order: Vec<_> = assessment
        .candidates
        .iter()
        .map(|planned| rewrite(planned).partition.key.clone())
        .collect();
    assert_eq!(order, vec![day(2), day(3), day(1)]);
    let skipped = assessment
        .next(|key| matches!(key, PlanKey::Rewrite { partition, .. } if *partition == day(2)))
        .unwrap();
    assert_eq!(rewrite(skipped).partition.key, day(3));
    assert!(assessment.next(|_| true).is_none());
}

#[test]
fn candidates_are_capped() {
    let all: Vec<_> = (0..100)
        .flat_map(|partition| files(partition, [10; 40]))
        .collect();
    let assessment = policy().assess(&state(all), NOW);
    assert_eq!(assessment.candidates.len(), MAX_CANDIDATES);
    assert_eq!(assessment.debt.partitions, 100);
}

fn snapshots(ages_minutes: impl IntoIterator<Item = i64>) -> Vec<SnapshotInfo> {
    ages_minutes
        .into_iter()
        .enumerate()
        .map(|(index, age)| SnapshotInfo {
            snapshot_id: index as i64,
            timestamp_ms: NOW - age * MINUTE,
            referenced: false,
        })
        .collect()
}

fn expire(assessment: &Assessment) -> Option<ExpireSnapshots> {
    assessment
        .candidates
        .iter()
        .find_map(|planned| match planned.action {
            Action::ExpireSnapshots(expire) => Some(expire),
            _ => None,
        })
}

/// A policy that expires snapshots after fifteen minutes, as a table's own property would.
fn short_history() -> Policy {
    Policy::new(PolicyConfig {
        snapshot_max_age: Duration::from_secs(15 * 60),
        ..PolicyConfig::default()
    })
    .unwrap()
}

#[test]
fn old_snapshots_are_expired_past_the_soft_count() {
    let mut table = state(Vec::new());
    table.snapshots = snapshots((0..140).map(|index| index / 2));
    let assessment = short_history().assess(&table, NOW);
    assert_eq!(assessment.debt.snapshots, 140);
    assert_eq!(assessment.debt.expirable_snapshots, 108);
    assert_eq!(assessment.pressure, Pressure::Soft);
    assert_eq!(
        expire(&assessment),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 15 * MINUTE,
            retain_last: 1
        })
    );

    table.snapshots = snapshots((0..120).map(|index| index / 2));
    let fewer = short_history().assess(&table, NOW);
    assert_eq!(fewer.debt.expirable_snapshots, 88);
    assert_eq!(expire(&fewer), None);
    assert_eq!(fewer.pressure, Pressure::None);
}

#[test]
fn history_is_kept_for_five_days_and_capped_at_a_count() {
    const HOUR: i64 = 60 * MINUTE;
    let mut table = state(Vec::new());

    // Hourly snapshots: under the cap, and the ones older than five days expire.
    table.snapshots = snapshots((0..300).map(|index| index * 60));
    let aged = policy().assess(&table, NOW);
    assert_eq!(aged.debt.expirable_snapshots, 179);
    assert_eq!(
        expire(&aged),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 120 * HOUR,
            retain_last: 1
        })
    );

    // A snapshot a minute: all younger than five days, and the cut-off is the oldest of the
    // newest 500.
    table.snapshots = snapshots(0..600);
    let capped = policy().assess(&table, NOW);
    assert_eq!(capped.debt.snapshots, 600);
    assert_eq!(capped.debt.expirable_snapshots, 100);
    assert_eq!(capped.pressure, Pressure::Soft);
    assert_eq!(
        expire(&capped),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 499 * MINUTE,
            retain_last: 1
        })
    );

    table.snapshots = snapshots(0..599);
    let under = policy().assess(&table, NOW);
    assert_eq!(under.debt.expirable_snapshots, 99);
    assert_eq!(expire(&under), None);
    assert_eq!(under.pressure, Pressure::None);

    // The cap does not reach into the grace: 4000 snapshots of the last four minutes stay.
    table.snapshots = snapshots((0..4000).map(|index| index / 1000));
    let young = policy().assess(&table, NOW);
    assert_eq!(young.debt.expirable_snapshots, 0);
    assert_eq!(expire(&young), None);

    // Past the grace it does, down to the grace and no further.
    table.snapshots = snapshots((0..4000).map(|index| index / 400));
    let busy = policy().assess(&table, NOW);
    assert_eq!(
        expire(&busy),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 5 * MINUTE,
            retain_last: 1
        })
    );
    assert_eq!(busy.debt.expirable_snapshots, 4000 - 6 * 400);

    // A table that keeps more snapshots than the cap whatever their age keeps them.
    table.snapshots = snapshots(0..900);
    table.properties.min_snapshots_to_keep = Some(700);
    let kept = policy().assess(&table, NOW);
    assert_eq!(kept.debt.expirable_snapshots, 200);
    assert_eq!(
        expire(&kept),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 499 * MINUTE,
            retain_last: 700
        })
    );
}

#[test]
fn table_retention_wins_and_the_grace_is_a_floor() {
    let mut table = state(Vec::new());
    table.snapshots = snapshots(0..400);
    table.properties.max_snapshot_age_ms = Some(120 * MINUTE as u64);
    table.properties.min_snapshots_to_keep = Some(50);
    let long = policy().assess(&table, NOW);
    assert_eq!(long.debt.expirable_snapshots, 279);
    assert_eq!(
        expire(&long),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 120 * MINUTE,
            retain_last: 50
        })
    );

    table.properties.max_snapshot_age_ms = Some(1000);
    table.properties.min_snapshots_to_keep = None;
    let short = policy().assess(&table, NOW);
    assert_eq!(
        expire(&short),
        Some(ExpireSnapshots {
            older_than_ms: NOW - 5 * MINUTE,
            retain_last: 1
        })
    );
    assert_eq!(short.debt.expirable_snapshots, 394);

    table.properties.max_snapshot_age_ms = Some(u64::MAX);
    let forever = policy().assess(&table, NOW);
    assert_eq!(forever.debt.expirable_snapshots, 0);
    assert_eq!(expire(&forever), None);

    // A table that sets its own age is not capped at a count.
    table.snapshots = snapshots(0..2000);
    table.properties.max_snapshot_age_ms = Some(3000 * MINUTE as u64);
    let uncapped = policy().assess(&table, NOW);
    assert_eq!(uncapped.debt.snapshots, 2000);
    assert_eq!(uncapped.debt.expirable_snapshots, 0);
    assert_eq!(expire(&uncapped), None);
}

#[test]
fn referenced_snapshots_and_tables_without_gc_are_not_expired() {
    let mut table = state(Vec::new());
    table.snapshots = snapshots(100..300);
    for snapshot in table.snapshots.iter_mut().take(150) {
        snapshot.referenced = true;
    }
    let tagged = short_history().assess(&table, NOW);
    assert_eq!(tagged.debt.expirable_snapshots, 50);
    assert_eq!(expire(&tagged), None);

    // Referenced snapshots stay under the cap on the count as well.
    table.snapshots = snapshots(0..700);
    for snapshot in table.snapshots.iter_mut().skip(550) {
        snapshot.referenced = true;
    }
    let capped = policy().assess(&table, NOW);
    assert_eq!(capped.debt.expirable_snapshots, 50);
    assert_eq!(expire(&capped), None);

    table.snapshots = snapshots(100..6000);
    let hard = policy().assess(&table, NOW);
    assert_eq!(hard.debt.expirable_snapshots, 5400);
    assert_eq!(hard.pressure, Pressure::Hard);
    assert!(expire(&hard).is_some());

    table.properties.gc_enabled = false;
    let disabled = policy().assess(&table, NOW);
    assert_eq!(disabled.debt.expirable_snapshots, 0);
    assert_eq!(disabled.debt.snapshots, 5900);
    assert_eq!(expire(&disabled), None);
    assert_eq!(disabled.pressure, Pressure::None);
}

#[test]
fn manifests_are_rewritten_when_far_more_than_their_bytes_need() {
    let manifests = |assessment: &Assessment| {
        assessment
            .candidates
            .iter()
            .any(|planned| planned.action == Action::RewriteManifests)
    };
    let mut table = state(Vec::new());
    table.manifests = ManifestStats {
        count: 199,
        bytes: 199 * 8192,
    };
    assert!(!manifests(&policy().assess(&table, NOW)));

    table.manifests.count = 200;
    let soft = policy().assess(&table, NOW);
    assert!(manifests(&soft));
    assert_eq!(soft.debt.excess_manifests, 199);
    assert_eq!(soft.pressure, Pressure::Soft);

    table.manifests = ManifestStats {
        count: 300,
        bytes: 200 * (8 << 20),
    };
    let needed = policy().assess(&table, NOW);
    assert!(!manifests(&needed));
    assert_eq!(needed.debt.excess_manifests, 100);

    table.properties.manifest_target_size_bytes = Some(64 << 20);
    assert!(manifests(&policy().assess(&table, NOW)));

    table.properties.manifest_target_size_bytes = None;
    table.manifests.count = 1200;
    let hard = policy().assess(&table, NOW);
    assert!(manifests(&hard));
    assert_eq!(hard.pressure, Pressure::Hard);
}

#[test]
fn metadata_work_runs_before_soft_rewrites_and_after_hard_ones() {
    let mut table = state(files(1, [10; 40]));
    table.snapshots = snapshots(100..300);
    table.manifests = ManifestStats {
        count: 400,
        bytes: 400 * 8192,
    };
    let kinds = |table: &TableState| -> Vec<&'static str> {
        short_history()
            .assess(table, NOW)
            .candidates
            .iter()
            .map(|planned| planned.action.procedure())
            .collect()
    };
    assert_eq!(
        kinds(&table),
        vec![
            "expire_snapshots",
            "rewrite_manifests",
            "rewrite_data_files"
        ]
    );
    table.data_files = files(1, [10; 140]);
    assert_eq!(
        kinds(&table),
        vec![
            "rewrite_data_files",
            "expire_snapshots",
            "rewrite_manifests"
        ]
    );
}

#[test]
fn a_quiet_partition_is_settled() {
    let quiet = |sizes: &[u64], age_minutes: i64| {
        let mut all = files(1, sizes.iter().copied());
        for file in &mut all {
            file.added_at_ms = Some(NOW - age_minutes * MINUTE);
        }
        all
    };
    let busy = policy().assess(&state(quiet(&[10, 10, 300], 9)), NOW);
    assert_eq!(busy.candidates, Vec::new());

    let assessment = policy().assess(&state(quiet(&[10, 10, 300], 10)), NOW);
    assert_eq!(assessment.pressure, Pressure::None);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(planned.reason, Reason::Settle);
    assert_eq!((planned.input_files, planned.input_bytes), (2, 20));
    assert_eq!(rewrite(planned).input_size, SizeRange { min: 0, max: 300 });

    let unequal = policy().assess(&state(quiet(&[20, 30, 120], 30)), NOW);
    assert_eq!(unequal.candidates, Vec::new());

    let across = policy().assess(&state(quiet(&[20, 30, 45, 190], 30)), NOW);
    let planned = across.next(|_| false).unwrap();
    assert_eq!((planned.input_files, planned.input_bytes), (3, 95));
    assert_eq!(rewrite(planned).input_size, SizeRange { min: 0, max: 190 });

    let across = policy().assess(&state(quiet(&[20, 30, 45, 150, 190], 30)), NOW);
    let planned = across.next(|_| false).unwrap();
    assert_eq!((planned.input_files, planned.input_bytes), (5, 435));
    assert_eq!(
        rewrite(planned).input_size,
        SizeRange {
            min: 0,
            max: FULL_MIN
        }
    );

    let lone = policy().assess(&state(quiet(&[10, 1300, 1300], 30)), NOW);
    assert_eq!(lone.candidates, Vec::new());

    let mut one_new = quiet(&[10, 10, 300], 30);
    one_new.push(file(day(1), 1600));
    assert_eq!(policy().assess(&state(one_new), NOW).candidates, Vec::new());

    let mut unknown = quiet(&[10, 10, 300], 30);
    unknown[2].added_at_ms = None;
    assert_eq!(policy().assess(&state(unknown), NOW).candidates, Vec::new());
}

#[test]
fn sorted_tables_are_rewritten_sorted() {
    let mut table = state(files(1, [30; 4]));
    table.sorted = true;
    let assessment = policy().assess(&table, NOW);
    assert_eq!(
        rewrite(assessment.next(|_| false).unwrap()).strategy,
        RewriteStrategy::Sort
    );
    let config = PolicyConfig {
        sort_ordered_tables: false,
        ..PolicyConfig::default()
    };
    let assessment = Policy::new(config).unwrap().assess(&table, NOW);
    assert_eq!(
        rewrite(assessment.next(|_| false).unwrap()).strategy,
        RewriteStrategy::Binpack
    );
}

#[test]
fn a_partition_that_cannot_be_named_asks_for_as_many_files_as_it_has() {
    let bucket = PartitionKey {
        spec_id: 0,
        values: vec![PartitionValue::Int(3)],
    };
    let mut table = state((0..40).map(|_| file(bucket.clone(), 10)).collect());
    table.specs = BTreeMap::from([(
        0,
        PartitionSpec {
            fields: vec![PartitionField {
                name: "id_bucket".to_string(),
                source_column: "id".to_string(),
                transform: Transform::Bucket(16),
            }],
        },
    )]);
    let assessment = policy().assess(&table, NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(rewrite(planned).min_input_files, 40);
    assert_eq!(planned.action.procedure_call().argument("where"), None);

    let mut two_specs = state(files(1, [10; 40]));
    two_specs.data_files.push(file(
        PartitionKey {
            spec_id: 1,
            values: Vec::new(),
        },
        1600,
    ));
    let assessment = policy().assess(&two_specs, NOW);
    let planned = assessment.next(|_| false).unwrap();
    assert_eq!(rewrite(planned).min_input_files, 40);
    match planned.action.procedure_call().argument("where") {
        Some(Argument::Predicate(predicate)) => assert_eq!(
            predicate.terms,
            vec![ColumnPredicate::Range {
                column: "ts".to_string(),
                lower: PartitionValue::Date(1),
                upper: PartitionValue::Date(2),
            }]
        ),
        other => assert_eq!(format!("{other:?}"), "a predicate"),
    }
}

#[test]
fn invalid_configuration_is_refused() {
    let config = PolicyConfig {
        l1_fanout: 1,
        ..PolicyConfig::default()
    };
    assert!(Policy::new(config).is_err());
    let config = PolicyConfig {
        settle_after: Duration::ZERO,
        ..PolicyConfig::default()
    };
    assert!(Policy::new(config).is_ok());
}
