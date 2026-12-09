//! The compaction simulator: streams of inserts replayed through the planning functions, with
//! compactions that take time and inserts that wait or retry as the backpressure tells them,
//! reporting the write amplification and the files per partition. It settles the policy's
//! base, file cost and urgency ranges; `cargo test -p lakeserve-maintenance --test simulator
//! -- --ignored --nocapture` prints the comparison of candidate policies.

use std::collections::BTreeMap;
use std::time::Duration;

use lakeserve_maintenance::{
    Action, DataFileInfo, InsertPressure, LastRuns, PartitionId, Policy, TableFileCounts,
    insert_pressure, plan,
};

const MIB: u64 = 1 << 20;
const SECOND: i64 = 1000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

/// The least interval between two commits of inserts, as async insert keeps it.
const COMMIT_INTERVAL: i64 = 500;
/// How often the scheduler looks at the table while it changes.
const CHECK_INTERVAL: i64 = 2 * SECOND;
/// What a compaction costs: a fixed time to plan, commit and open files, and its bytes at a
/// rewrite rate to object storage.
const ACTION_OVERHEAD: i64 = 2 * SECOND;
const REWRITE_BYTES_PER_SECOND: u64 = 100 * MIB;

/// A stream of inserts: at a time since the start, the bytes each commit writes to each
/// partition, or nothing once the stream has stopped for good at `ends`.
struct Pattern {
    /// `steady`: 1 MiB per commit for 3 h; `burst`: 4 MiB per commit for 10 min, then 2 h of
    /// silence; `partitions`: 16 KiB to each of 256 partitions per commit for 30 min, then
    /// 90 min of silence.
    name: &'static str,
    partitions: u32,
    bytes_per_partition: u64,
    writes_until: i64,
    ends: i64,
    /// The write amplification that the default policy stays under: higher for tiny files,
    /// whose rewrites cost few bytes.
    max_write_amplification: f64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Report {
    inserted: u64,
    write_amplification: f64,
    average_files: f64,
    peak_files: usize,
    final_files: f64,
    average_unfinished: f64,
    peak_unfinished: usize,
    final_unfinished: f64,
    compactions: u64,
    slowed_commits: u64,
    rejected_commits: u64,
}

struct Running {
    finishes: i64,
    sequence: i64,
    runs: Vec<(PartitionId, Vec<String>, u64, usize)>,
}

fn simulate(pattern: &Pattern, policy: &Policy) -> Report {
    let mut counts = TableFileCounts {
        maintained: true,
        min_file_size: policy.min_file_size,
        ..TableFileCounts::default()
    };
    let mut now = 0i64;
    let mut sequence = 0i64;
    let mut next_file = 0u64;
    let mut rewritten = 0u64;
    let mut pending: BTreeMap<u32, u64> = BTreeMap::new();
    let mut next_commit = 0i64;
    let mut next_check = 0i64;
    let mut running: Option<Running> = None;
    let mut report = Report::default();
    let (mut file_sum, mut unfinished_sum, mut samples) = (0f64, 0f64, 0u64);
    let partition = |index: u32| PartitionId {
        spec_id: 0,
        key: index.to_le_bytes().to_vec(),
    };
    while now <= pattern.ends {
        if let Some(done) = running.as_ref().filter(|running| running.finishes <= now) {
            for (id, paths, bytes, outputs) in &done.runs {
                let Some(files) = counts.partitions.get(id) else {
                    continue;
                };
                let removed: Vec<DataFileInfo> = files
                    .unfinished
                    .iter()
                    .filter(|file| paths.contains(&file.path))
                    .cloned()
                    .collect();
                for file in &removed {
                    counts.remove_data_file(id, &file.path, file.size, file.records);
                }
                let outputs = (*outputs).max(1) as u64;
                for output in 0..outputs {
                    next_file += 1;
                    let size = bytes / outputs + u64::from(output < bytes % outputs);
                    counts.add_data_file(
                        id.clone(),
                        String::new,
                        DataFileInfo {
                            path: format!("f{next_file}"),
                            size,
                            records: size / 100,
                            data_sequence: done.sequence,
                            added_ms: now,
                        },
                        false,
                    );
                }
                rewritten += bytes;
            }
            sequence += 1;
            running = None;
        }
        if now < pattern.writes_until && now % COMMIT_INTERVAL == 0 {
            for index in 0..pattern.partitions {
                *pending.entry(index).or_default() += pattern.bytes_per_partition;
            }
        }
        if !pending.is_empty() && now >= next_commit {
            match insert_pressure(&counts, policy) {
                InsertPressure::Reject { retry_after } => {
                    report.rejected_commits += 1;
                    next_commit = now + i64::try_from(retry_after.as_millis()).unwrap_or(0);
                }
                pressure => {
                    sequence += 1;
                    for (index, bytes) in std::mem::take(&mut pending) {
                        next_file += 1;
                        report.inserted += bytes;
                        counts.add_data_file(
                            partition(index),
                            String::new,
                            DataFileInfo {
                                path: format!("f{next_file}"),
                                size: bytes,
                                records: bytes / 100,
                                data_sequence: sequence,
                                added_ms: now,
                            },
                            true,
                        );
                    }
                    let extra = match pressure {
                        InsertPressure::Slow { extra_interval } => {
                            report.slowed_commits += 1;
                            i64::try_from(extra_interval.as_millis()).unwrap_or(0)
                        }
                        _ => 0,
                    };
                    next_commit = now + COMMIT_INTERVAL + extra;
                }
            }
        }
        if running.is_none() && now >= next_check {
            let planned = plan(&counts, policy, now, &LastRuns::default());
            if let Some(Action::Compact { runs }) = planned
                .actions
                .into_iter()
                .find(|action| matches!(action, Action::Compact { .. }))
            {
                let bytes: u64 = runs.iter().map(|run| run.bytes).sum();
                let duration = ACTION_OVERHEAD
                    + i64::try_from(bytes * 1000 / REWRITE_BYTES_PER_SECOND).unwrap_or(0);
                report.compactions += 1;
                running = Some(Running {
                    finishes: now + duration,
                    sequence,
                    runs: runs
                        .into_iter()
                        .map(|run| (run.partition, run.paths, run.bytes, run.outputs))
                        .collect(),
                });
            }
            next_check = now + CHECK_INTERVAL;
        }
        if now % SECOND == 0 && !counts.partitions.is_empty() {
            let files: Vec<u64> = counts.partitions.values().map(|p| p.files).collect();
            file_sum += files.iter().sum::<u64>() as f64 / files.len() as f64;
            samples += 1;
            let peak = files.iter().copied().max().unwrap_or(0);
            report.peak_files = report.peak_files.max(usize::try_from(peak).unwrap_or(0));
            let unfinished: Vec<usize> = counts
                .partitions
                .values()
                .map(|p| p.unfinished.len())
                .collect();
            unfinished_sum += unfinished.iter().sum::<usize>() as f64 / unfinished.len() as f64;
            let peak = unfinished.iter().copied().max().unwrap_or(0);
            report.peak_unfinished = report.peak_unfinished.max(peak);
        }
        now += 100;
    }
    let files: Vec<u64> = counts.partitions.values().map(|p| p.files).collect();
    report.final_files = files.iter().sum::<u64>() as f64 / files.len().max(1) as f64;
    report.average_files = file_sum / samples.max(1) as f64;
    report.average_unfinished = unfinished_sum / samples.max(1) as f64;
    let unfinished: Vec<usize> = counts
        .partitions
        .values()
        .map(|p| p.unfinished.len())
        .collect();
    report.final_unfinished =
        unfinished.iter().sum::<usize>() as f64 / unfinished.len().max(1) as f64;
    report.write_amplification =
        (report.inserted + rewritten) as f64 / report.inserted.max(1) as f64;
    report
}

fn patterns() -> [Pattern; 3] {
    [
        Pattern {
            name: "steady",
            partitions: 1,
            bytes_per_partition: MIB,
            writes_until: 3 * HOUR,
            ends: 3 * HOUR,
            max_write_amplification: 4.0,
        },
        Pattern {
            name: "burst",
            partitions: 1,
            bytes_per_partition: 4 * MIB,
            writes_until: 10 * MINUTE,
            ends: 10 * MINUTE + 2 * HOUR,
            max_write_amplification: 4.0,
        },
        Pattern {
            name: "partitions",
            partitions: 256,
            bytes_per_partition: 16 << 10,
            writes_until: 30 * MINUTE,
            ends: 2 * HOUR,
            max_write_amplification: 6.0,
        },
    ]
}

#[test]
fn slow_commits_preserve_the_insert_stream() {
    let [mut pattern, ..] = patterns();
    pattern.writes_until = 3 * SECOND;
    pattern.ends = 30 * SECOND;
    let policy = Policy {
        slow_files: 2,
        reject_files: 8,
        ..Policy::default()
    };
    let report = simulate(&pattern, &policy);
    assert!(report.slowed_commits > 0);
    assert_eq!(report.inserted, 6 * pattern.bytes_per_partition);
}

fn print(pattern: &Pattern, label: &str, report: &Report) {
    println!(
        "{:<10} {label:<26} WA {:>5.2} | files avg {:>6.1} peak {:>4} end {:>5.1} | unfinished avg {:>5.1} peak {:>4} end {:>4.1} | compactions {:>5} slowed {:>5} rejected {:>4}",
        pattern.name,
        report.write_amplification,
        report.average_files,
        report.peak_files,
        report.final_files,
        report.average_unfinished,
        report.peak_unfinished,
        report.final_unfinished,
        report.compactions,
        report.slowed_commits,
        report.rejected_commits,
    );
}

/// The default policy keeps each pattern's files few at a low write amplification, without
/// pushing back on the inserts, and lets every partition converge once its writes stop.
#[test]
fn the_default_policy_keeps_up_with_each_pattern() {
    let policy = Policy::default();
    for pattern in patterns() {
        let report = simulate(&pattern, &policy);
        print(&pattern, "default", &report);
        assert!(
            report.write_amplification < pattern.max_write_amplification,
            "{}: {report:?}",
            pattern.name
        );
        assert_eq!(report.slowed_commits, 0, "{}: {report:?}", pattern.name);
        assert!(
            report.peak_unfinished < policy.slow_files,
            "{}: {report:?}",
            pattern.name
        );
        assert_eq!(report.rejected_commits, 0, "{}: {report:?}", pattern.name);
        if pattern.writes_until < pattern.ends {
            assert!(
                report.final_unfinished <= 1.0,
                "{}: {report:?}",
                pattern.name
            );
        }
    }
}

/// Compares candidate bases, file costs and urgency ranges on every pattern.
#[test]
#[ignore = "prints the comparison that settled the default policy"]
fn compare_policies() {
    let mut candidates: Vec<(String, Policy)> = vec![];
    for base in [4.0, 5.0, 8.0, 12.0] {
        for cost in [0, MIB, 4 * MIB, 16 * MIB] {
            candidates.push((
                format!("base {base} cost {}M", cost / MIB),
                Policy {
                    base,
                    file_cost: cost,
                    ..Policy::default()
                },
            ));
        }
    }
    for (label, files, age) in [
        ("urgency 8..32, 10s..10m", (8, 32), Duration::from_secs(600)),
        (
            "urgency 32..128, 10s..1h",
            (32, 128),
            Duration::from_secs(3600),
        ),
        (
            "no urgency",
            (100_000, 100_000),
            Duration::from_secs(1 << 30),
        ),
    ] {
        candidates.push((
            label.to_string(),
            Policy {
                urgent_files: files,
                urgent_age: (Duration::from_secs(10), age),
                ..Policy::default()
            },
        ));
    }
    for pattern in patterns() {
        for (label, policy) in &candidates {
            print(&pattern, label, &simulate(&pattern, policy));
        }
        println!();
    }
}
