//! Long seeded append streams through the policy and the model table of `testing`.
//!
//! Each stream appends once a second, as the ingest publisher does, and lets maintenance run a
//! bounded number of passes between two appends. At hard pressure publication waits, so
//! maintenance runs until the pressure is gone. Every pass must make progress, which is what
//! ends all work: a data pass leaves fewer files than it found and appends add a known number.
//!
//! What the streams establish, with the default configuration (512 MiB target, so L1 starts at
//! 32 MiB and 32 L0 files make a crowd):
//!
//! - a partition never holds more files below full size than `hard_small_files` plus what
//!   one commit adds, and no more than about `l0_soft_files + l1_fanout` when one pass per
//!   append is enough to keep up;
//! - with appended files of 1 MiB or more (`target / (l1_fanout * l0_soft_files)`), no byte
//!   is written more than three times, so write amplification is at most 3.0. A writer that
//!   misses its target size by up to 10% costs a few percent more;
//! - smaller files cost extra rewrites inside L0, each of which multiplies the size of the
//!   file a byte lives in by at least `similar_size_ratio`;
//! - a partition that no `where` can name (a hash bucket) is compacted by passes that cover
//!   every bucket. Buckets that are not ready are then merged early, which costs more: 3.9
//!   in the stream here;
//! - full files are rewritten only once deletes pass a threshold;
//! - snapshots stay within `max_snapshots`, or the commits of `snapshot_grace` (appends and
//!   passes together) where those are more, plus `soft_expirable_snapshots`.

#![expect(clippy::unwrap_used)]

use std::collections::BTreeMap;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::action::{Action, Outcome};
use crate::config::PolicyConfig;
use crate::policy::{Policy, Pressure, Tier};
use crate::table::{
    PartitionField, PartitionKey, PartitionSpec, PartitionValue, TableProperties, Transform,
};
use crate::testing::{MIB, ModelTable, TestClock, day};

const KIB: u64 = 1 << 10;
const SECOND: i64 = 1000;

#[derive(Clone, Copy)]
enum Sizes {
    Uniform(u64, u64),
    /// Every order of magnitude between the two is as likely as any other.
    LogUniform(u64, u64),
}

impl Sizes {
    fn draw(self, random: &mut StdRng) -> u64 {
        match self {
            Self::Uniform(low, high) => random.random_range(low..=high),
            Self::LogUniform(low, high) => {
                let exponent = random.random_range((low as f64).ln()..=(high as f64).ln());
                (exponent.exp() as u64).clamp(low, high)
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Partitions {
    One,
    /// A new day every `commits` appends. One append in ten goes to the day before.
    Rolling {
        commits: usize,
    },
    /// `files` files per append, each to one of `partitions`, the low ones favoured.
    Skewed {
        partitions: i32,
        files: usize,
    },
    /// One file per append to one of `buckets` hash buckets. A bucket cannot be named in a
    /// `where`, so every pass covers all of them.
    Buckets {
        buckets: i64,
    },
}

struct Stream {
    seed: u64,
    commits: usize,
    sizes: Sizes,
    partitions: Partitions,
    /// Maintenance passes that fit between two appends.
    passes_per_commit: u64,
    /// Appends per burst and the quiet seconds after it.
    bursts: Option<(usize, i64)>,
    writer_noise: bool,
    merge_manifests_on_commit: bool,
    /// Every this many appends, deletes land on two full files: half the rows of one, a
    /// twentieth of another.
    delete_every: Option<usize>,
}

impl Stream {
    fn new(seed: u64, commits: usize, sizes: Sizes) -> Self {
        Self {
            seed,
            commits,
            sizes,
            partitions: Partitions::One,
            passes_per_commit: 1,
            bursts: None,
            writer_noise: false,
            merge_manifests_on_commit: true,
            delete_every: None,
        }
    }
}

struct Report {
    table: ModelTable,
    policy: Policy,
    passes: BTreeMap<&'static str, u64>,
    /// Passes that ran while publication waited at hard pressure.
    forced_passes: u64,
    max_small_files: u64,
    max_files_per_commit_partition: u64,
    max_snapshots: usize,
    max_manifests: u64,
    drain_passes: u64,
    settle_passes: u64,
    now: i64,
}

impl Report {
    fn total_passes(&self) -> u64 {
        self.passes.values().sum()
    }

    fn summary(&self, name: &str) -> String {
        format!(
            "{name}: appended {} MiB, {} files at the end; write amplification {:.3}, most writes of one \
             byte {}; most small files in a partition {}; snapshots at most {}, manifests at \
             most {}; passes {:?}, {} forced, {} to drain, {} to settle",
            self.table.appended_bytes / MIB,
            self.table.writes.len(),
            self.table.write_amplification(),
            self.table.max_writes,
            self.max_small_files,
            self.max_snapshots,
            self.max_manifests,
            self.passes,
            self.forced_passes,
            self.drain_passes,
            self.settle_passes,
        )
    }
}

/// Runs maintenance at the report's time: up to `budget` passes, and for as long as pressure is hard.
/// Returns the passes run and how many of them were forced.
fn maintain(report: &mut Report, budget: u64) -> (u64, u64) {
    let now = report.now;
    let (mut passes, mut forced) = (0u64, 0u64);
    loop {
        let assessment = report.policy.assess(&report.table.state, now);
        let hard = assessment.pressure == Pressure::Hard;
        let next = assessment.next(|_| false);
        assert!(!hard || next.is_some(), "hard pressure with nothing to run");
        if !hard && passes >= budget {
            break;
        }
        let Some(planned) = next else {
            break;
        };
        let outcome = report.table.run(&planned.action, now).unwrap();
        assert!(
            outcome.made_progress(&planned.action),
            "no progress: {planned:?} gave {outcome:?}"
        );
        if let (
            Action::RewriteDataFiles(rewrite),
            Outcome::RewriteDataFiles {
                rewritten_data_files,
                rewritten_bytes,
                ..
            },
        ) = (&planned.action, outcome)
        {
            if rewrite.partition.predicate().exact {
                assert_eq!(rewritten_data_files, planned.input_files, "{planned:?}");
                if rewrite.deletes.is_none() {
                    assert_eq!(rewritten_bytes, planned.input_bytes, "{planned:?}");
                }
            } else {
                assert!(rewritten_data_files >= planned.input_files, "{planned:?}");
            }
        }
        *report.passes.entry(planned.reason.as_str()).or_default() += 1;
        passes += 1;
        forced += u64::from(hard);
        assert!(passes < 100_000, "maintenance does not come to rest");
    }
    (passes, forced)
}

fn simulate(stream: &Stream, config: PolicyConfig) -> Report {
    let policy = Policy::new(config).unwrap();
    let bounds = policy.bounds(&TableProperties::default());
    let mut random = StdRng::seed_from_u64(stream.seed);
    let mut table = ModelTable::new(bounds);
    table.merge_manifests_on_commit = stream.merge_manifests_on_commit;
    if let Partitions::Buckets { buckets } = stream.partitions {
        let field = PartitionField {
            name: "id_bucket".to_string(),
            source_column: "id".to_string(),
            transform: Transform::Bucket(buckets as u32),
        };
        table.state.specs = BTreeMap::from([(
            0,
            PartitionSpec {
                fields: vec![field],
            },
        )]);
    }
    if stream.writer_noise {
        table.writer_noise = Some(StdRng::seed_from_u64(stream.seed ^ 0x5eed));
    }
    let mut report = Report {
        table,
        policy,
        passes: BTreeMap::new(),
        forced_passes: 0,
        max_small_files: 0,
        max_files_per_commit_partition: 0,
        max_snapshots: 0,
        max_manifests: 0,
        drain_passes: 0,
        settle_passes: 0,
        now: TestClock::BASE_MS,
    };
    for commit in 0..stream.commits {
        report.now += SECOND;
        if let Some((burst, quiet)) = stream.bursts
            && commit > 0
            && commit % burst == 0
        {
            for _ in 0..quiet / 60 {
                report.now += 60 * SECOND;
                maintain(&mut report, u64::MAX);
            }
        }
        let (_, forced) = maintain(&mut report, stream.passes_per_commit);
        report.forced_passes += forced;

        let mut files: Vec<(PartitionKey, u64)> = Vec::new();
        match stream.partitions {
            Partitions::One => files.push((day(0), stream.sizes.draw(&mut random))),
            Partitions::Rolling { commits } => {
                let today = (commit / commits) as i32;
                let late = today > 0 && random.random_range(0..10) == 0;
                let partition = day(today - i32::from(late));
                files.push((partition, stream.sizes.draw(&mut random)));
            }
            Partitions::Skewed {
                partitions,
                files: count,
            } => {
                for _ in 0..count {
                    let a = random.random_range(0..partitions);
                    let b = random.random_range(0..partitions);
                    files.push((day(a.min(b)), stream.sizes.draw(&mut random)));
                }
            }
            Partitions::Buckets { buckets } => {
                let partition = PartitionKey {
                    spec_id: 0,
                    values: vec![PartitionValue::Int(random.random_range(0..buckets))],
                };
                files.push((partition, stream.sizes.draw(&mut random)));
            }
        }
        let mut per_partition: BTreeMap<&PartitionKey, u64> = BTreeMap::new();
        for (partition, _) in &files {
            *per_partition.entry(partition).or_default() += 1;
        }
        let most = per_partition.values().copied().max().unwrap_or(0);
        report.max_files_per_commit_partition = report.max_files_per_commit_partition.max(most);
        report.table.append(report.now, &files);

        if let Some(every) = stream.delete_every
            && commit % every == every - 1
        {
            let full: Vec<usize> = (0..report.table.state.data_files.len())
                .filter(|index| {
                    let file = &report.table.state.data_files[*index];
                    bounds.tier(file.size_bytes) == Tier::L2 && file.deleted_rows == 0
                })
                .collect();
            if full.len() >= 2 {
                let first = random.random_range(0..full.len());
                let second = (first + 1 + random.random_range(0..full.len() - 1)) % full.len();
                report.table.delete_rows(report.now, full[first], 50);
                report.table.delete_rows(report.now, full[second], 5);
            }
        }

        report.max_small_files = report.max_small_files.max(report.table.max_small_files());
        report.max_snapshots = report.max_snapshots.max(report.table.state.snapshots.len());
        report.max_manifests = report.max_manifests.max(report.table.state.manifests.count);
    }

    report.now += SECOND;
    let passes = maintain(&mut report, u64::MAX).0;
    report.drain_passes = passes;
    for _ in 0..30 {
        report.now += 60 * SECOND;
        let passes = maintain(&mut report, u64::MAX).0;
        report.settle_passes += passes;
    }
    report
}

/// What every stream must satisfy, whatever its shape.
fn check_invariants(name: &str, stream: &Stream, report: &Report) {
    println!("{}", report.summary(name));
    let config = report.policy.config();
    let table = &report.table;

    let hard_bound = u64::from(config.hard_small_files) - 1 + report.max_files_per_commit_partition;
    assert!(
        report.max_small_files <= hard_bound,
        "{name}: {} small files in a partition, more than {hard_bound}",
        report.max_small_files
    );
    assert_eq!(
        table.full_rewritten_without_deletes, 0,
        "{name}: full files were rewritten without deletes"
    );

    let grace_commits = config.snapshot_grace.as_secs() * (1 + stream.passes_per_commit);
    let snapshot_bound = grace_commits.max(u64::from(config.max_snapshots))
        + u64::from(config.soft_expirable_snapshots)
        + report.forced_passes
        + 2;
    assert!(
        report.max_snapshots as u64 <= snapshot_bound,
        "{name}: {} snapshots, more than {snapshot_bound}",
        report.max_snapshots
    );

    let appends = stream.commits as u64;
    assert!(
        report.total_passes() <= appends * report.max_files_per_commit_partition.max(1) * 2,
        "{name}: {} passes for {appends} appends",
        report.total_passes()
    );

    let assessment = report.policy.assess(&table.state, report.now);
    assert_eq!(assessment.candidates, Vec::new(), "{name}: work is left");
    assert_eq!(assessment.pressure, Pressure::None, "{name}");
    let ratio = u64::from(config.settle_ratio);
    for (partition, files) in table.small_files_by_partition() {
        let mut sizes: Vec<u64> = table
            .state
            .data_files
            .iter()
            .filter(|file| &file.partition == partition && file.size_bytes < table.bounds.full_min)
            .map(|file| file.size_bytes)
            .collect();
        sizes.sort_unstable();
        let total: u64 = sizes.iter().sum();
        let largest = sizes.last().copied().unwrap_or(0);
        assert!(
            files < 2 || total < largest * ratio,
            "{name}: partition {partition:?} is left with mergeable files {sizes:?}"
        );
    }
}

fn default_bounds() -> (u64, u64) {
    let config = PolicyConfig::default();
    let target = config.default_target_file_size_bytes;
    let l1_min = target / u64::from(config.l1_fanout);
    (l1_min, l1_min / u64::from(config.l0_soft_files))
}

#[test]
fn steady_stream_is_written_three_times_at_most() {
    let (_, smallest_three_write_file) = default_bounds();
    assert_eq!(smallest_three_write_file, MIB);
    let stream = Stream::new(1, 30_000, Sizes::Uniform(MIB, 8 * MIB));
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("steady", &stream, &report);
    assert!(report.table.max_writes <= 3);
    assert!(report.table.write_amplification() <= 3.0);
    assert!(report.table.write_amplification() > 2.9);
    assert!(
        report.max_small_files <= 32 + 16 + 2,
        "{}",
        report.max_small_files
    );
    assert_eq!(report.forced_passes, 0);
    assert!(report.max_snapshots <= 1200, "{}", report.max_snapshots);
    assert!(report.max_manifests <= 100);
}

#[test]
fn mixed_sizes_are_written_three_times_at_most() {
    for seed in [2, 3, 4] {
        let stream = Stream::new(seed, 12_000, Sizes::LogUniform(MIB, 96 * MIB));
        let report = simulate(&stream, PolicyConfig::default());
        check_invariants("mixed sizes", &stream, &report);
        assert!(report.table.max_writes <= 3);
        assert!(report.table.write_amplification() <= 3.0);
        assert!(
            report.max_small_files <= 32 + 16 + 2,
            "{}",
            report.max_small_files
        );
        assert_eq!(report.forced_passes, 0);
    }
}

#[test]
fn rolling_partitions_are_settled_behind_the_stream() {
    let mut stream = Stream::new(5, 20_000, Sizes::LogUniform(MIB, 24 * MIB));
    stream.partitions = Partitions::Rolling { commits: 1500 };
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("rolling days", &stream, &report);
    assert!(report.table.write_amplification() <= 3.0);
    assert!(
        report.max_small_files <= 32 + 16 + 2,
        "{}",
        report.max_small_files
    );
    assert_eq!(report.forced_passes, 0);
    assert!(report.passes.get("settle").copied().unwrap_or(0) > 0);
    let small = report.table.small_files_by_partition();
    let most = small.values().copied().max().unwrap_or(0);
    assert!(most <= 6, "closed partitions keep {small:?}");
}

#[test]
fn skewed_partitions_stay_bounded_when_maintenance_keeps_up() {
    let mut stream = Stream::new(6, 10_000, Sizes::LogUniform(MIB, 16 * MIB));
    stream.partitions = Partitions::Skewed {
        partitions: 8,
        files: 3,
    };
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("skewed tenants", &stream, &report);
    assert!(report.table.max_writes <= 3);
    assert!(report.table.write_amplification() <= 3.0);
    assert!(
        report.max_small_files <= 32 + 16 + 6,
        "{}",
        report.max_small_files
    );
    assert_eq!(report.forced_passes, 0);
}

#[test]
fn partitions_that_cannot_be_named_are_compacted_by_wider_passes() {
    let mut stream = Stream::new(15, 20_000, Sizes::LogUniform(MIB, 16 * MIB));
    stream.partitions = Partitions::Buckets { buckets: 8 };
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("buckets", &stream, &report);
    assert!(report.table.write_amplification() <= 4.5);
    assert!(
        report.max_small_files <= 32 + 16 + 2,
        "{}",
        report.max_small_files
    );
    assert_eq!(report.forced_passes, 0);
}

#[test]
fn many_partitions_are_held_at_the_hard_bound() {
    let mut stream = Stream::new(7, 1500, Sizes::Uniform(200 * KIB, 400 * KIB));
    stream.partitions = Partitions::Skewed {
        partitions: 48,
        files: 96,
    };
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("many partitions", &stream, &report);
    assert!(
        report.forced_passes > 0,
        "the stream was meant to outrun one pass per append"
    );
    assert!(report.max_small_files >= 128);
}

#[test]
fn very_small_files_cost_a_logarithmic_number_of_rewrites() {
    let (l1_min, _) = default_bounds();
    for (seed, low, high) in [(8, 16 * KIB, 64 * KIB), (9, 64 * KIB, 512 * KIB)] {
        let stream = Stream::new(seed, 40_000, Sizes::LogUniform(low, high));
        let report = simulate(&stream, PolicyConfig::default());
        check_invariants("very small files", &stream, &report);
        let l0_rewrites = ((l1_min / low) as f64).log(4.0).ceil() as u32;
        assert!(
            report.table.max_writes <= 2 + l0_rewrites,
            "{} writes of one byte, more than {}",
            report.table.max_writes,
            2 + l0_rewrites
        );
        assert!(report.table.write_amplification() <= 6.0);
        assert!(
            report.max_small_files <= 32 + 16 + 2,
            "{}",
            report.max_small_files
        );
        assert_eq!(report.forced_passes, 0);
    }
}

#[test]
fn an_imprecise_writer_costs_a_few_percent() {
    let mut stream = Stream::new(10, 30_000, Sizes::Uniform(MIB, 8 * MIB));
    stream.writer_noise = true;
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("imprecise writer", &stream, &report);
    assert!(report.table.write_amplification() <= 3.1);
    assert!(
        report.max_small_files <= 32 + 16 + 4,
        "{}",
        report.max_small_files
    );
}

#[test]
fn bursts_are_settled_without_rewriting_the_table_each_time() {
    let mut stream = Stream::new(11, 12_000, Sizes::Uniform(MIB, 4 * MIB));
    stream.bursts = Some((150, 20 * 60));
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("bursts", &stream, &report);
    assert!(report.passes.get("settle").copied().unwrap_or(0) > 0);
    assert!(report.table.write_amplification() <= 4.0);
    assert!(
        report.max_small_files <= 32 + 16 + 2,
        "{}",
        report.max_small_files
    );
}

#[test]
fn deletes_rewrite_only_the_files_they_hollow_out() {
    let mut stream = Stream::new(12, 20_000, Sizes::Uniform(2 * MIB, 12 * MIB));
    stream.delete_every = Some(1000);
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("deletes", &stream, &report);
    assert!(report.passes.get("deletes").copied().unwrap_or(0) >= 15);
    let files = &report.table.state.data_files;
    assert!(
        files
            .iter()
            .all(|file| file.deleted_rows * 100 < file.record_count * 30)
    );
    assert!(files.iter().any(|file| file.deleted_rows > 0));
}

#[test]
fn manifests_are_rewritten_when_commits_do_not_merge_them() {
    let mut stream = Stream::new(13, 5000, Sizes::Uniform(MIB, 8 * MIB));
    stream.merge_manifests_on_commit = false;
    let report = simulate(&stream, PolicyConfig::default());
    check_invariants("unmerged manifests", &stream, &report);
    assert!(report.passes.get("manifests").copied().unwrap_or(0) >= 20);
    assert!(report.max_manifests <= 200 + 2, "{}", report.max_manifests);
}

#[test]
fn table_retention_is_kept() {
    let stream = Stream::new(14, 6000, Sizes::Uniform(MIB, 8 * MIB));
    let policy = Policy::new(PolicyConfig::default()).unwrap();
    let mut table = ModelTable::new(policy.bounds(&TableProperties::default()));
    table.state.properties.max_snapshot_age_ms = Some(3_600_000);
    table.state.properties.min_snapshots_to_keep = Some(10);
    let mut random = StdRng::seed_from_u64(stream.seed);
    let mut now = TestClock::BASE_MS;
    for _ in 0..stream.commits {
        now += SECOND;
        let assessment = policy.assess(&table.state, now);
        if let Some(planned) = assessment.next(|_| false) {
            table.run(&planned.action, now).unwrap();
        }
        table.append(now, &[(day(0), stream.sizes.draw(&mut random))]);
        let oldest = table.state.snapshots.first().unwrap().timestamp_ms;
        let snapshots = table.state.snapshots.len();
        assert!(
            now - oldest <= 3_600_000 + 200 * SECOND || snapshots <= 10,
            "a snapshot of age {} ms is kept",
            now - oldest
        );
        let young = table
            .state
            .snapshots
            .iter()
            .filter(|snapshot| now - snapshot.timestamp_ms < 3_600_000)
            .count() as i64;
        assert!(
            young >= (now - TestClock::BASE_MS).min(3_600_000) / SECOND,
            "a snapshot younger than the table's retention is gone"
        );
    }
}
