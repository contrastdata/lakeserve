//! The compaction policy: from a table's state to its debt, its pressure and the next actions.
//!
//! Data files are tiered by size against the table's target file size, per partition:
//!
//! - L0: fresh small files, below `target / l1_fanout`;
//! - L1: merged mid-size files, up to `full_file_percent` of the target;
//! - L2: full files. They are rewritten only when deletes hollow them out.
//!
//! A pass rewrites one tier of one partition. L0 files are merged once they add up to an L1
//! file, and L1 files once they add up to the target, so a row appended to a table is written
//! at most three times: by the append, into L1 and into L2. That holds while appended files
//! are at least `target / (l1_fanout * l0_soft_files)` large. A partition that collects
//! `l0_soft_files` smaller files merges them before they add up to an L1 file, and then only
//! files of similar size, so that every such merge multiplies the size of the file a row
//! lives in by `similar_size_ratio`: very small files cost a number of extra rewrites that
//! grows with the logarithm of their size, not with their count.
//!
//! The policy is a pure function of the state and the clock. It keeps nothing between calls.

mod tiers;

#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::BTreeMap;

use tiers::{Budget, Prefix, balanced_target, prefixes};
pub use tiers::{Tier, TierBounds};

use crate::action::{
    Action, DeleteThresholds, ExpireSnapshots, PartitionFilter, RewriteDataFiles, RewriteStrategy,
    SizeRange,
};
use crate::config::PolicyConfig;
use crate::error::Result;
use crate::table::{DataFile, PartitionKey, TableProperties, TableState};

/// How far behind maintenance is on a table. Ingest publishes less often at `Hard` and stops at
/// `Stop`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Pressure {
    /// Nothing to do.
    #[default]
    None,
    /// Work is scheduled.
    Soft,
    /// A hard threshold is passed: more appends make the table slower to read than
    /// maintenance can repair in time. Fewer, larger appends make fewer files.
    Hard,
    /// A hard threshold is passed many times over: appends wait for maintenance.
    Stop,
}

impl Pressure {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Soft => "soft",
            Self::Hard => "hard",
            Self::Stop => "stop",
        }
    }
}

/// Files and bytes of one tier.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TierDebt {
    pub files: u64,
    pub bytes: u64,
}

/// What a table owes: everything maintenance could still improve, whether or not a threshold
/// is passed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Debt {
    /// The target file size the tiers were measured against.
    pub target_file_size_bytes: u64,
    /// Partitions with at least one live data file.
    pub partitions: u64,
    pub l0: TierDebt,
    pub l1: TierDebt,
    pub l2: TierDebt,
    /// Files below full size in the partition that has the most. Files merge only within a
    /// partition, and a pruned read sees only its own.
    pub worst_partition_small_files: u64,
    /// Bytes below full size in the partition that has the most.
    pub worst_partition_small_bytes: u64,
    /// Delete files of the snapshot.
    pub delete_files: u64,
    /// Data files past a delete threshold.
    pub hollow_data_files: u64,
    pub snapshots: u64,
    /// Snapshots an expiry would remove now.
    pub expirable_snapshots: u64,
    pub manifests: u64,
    /// Manifests beyond what their bytes need at the manifest target size.
    pub excess_manifests: u64,
}

impl Debt {
    /// Files below full size, over all partitions.
    pub fn small_files(&self) -> u64 {
        self.l0.files + self.l1.files
    }

    /// Bytes below full size, over all partitions.
    pub fn small_bytes(&self) -> u64 {
        self.l0.bytes + self.l1.bytes
    }
}

/// The kinds of data file pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Pass {
    L0,
    L1,
    Deletes,
    Settle,
}

/// What an action works on. The scheduler runs one action per key at a time and stops
/// repeating a key that makes no progress.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PlanKey {
    Rewrite { partition: PartitionKey, pass: Pass },
    ExpireSnapshots,
    RewriteManifests,
}

/// Why an action was planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// L0 files of a partition add up to an L1 file.
    L0Bytes,
    /// A partition holds `l0_soft_files` L0 files.
    L0Files,
    /// L1 files of a partition add up to the target file size.
    L1Bytes,
    /// Files past a delete threshold.
    Deletes,
    /// A partition with no new files has small files left.
    Settle,
    /// Snapshots old enough to expire.
    Snapshots,
    /// More manifests than their bytes need.
    Manifests,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::L0Bytes => "l0_bytes",
            Self::L0Files => "l0_files",
            Self::L1Bytes => "l1_bytes",
            Self::Deletes => "deletes",
            Self::Settle => "settle",
            Self::Snapshots => "snapshots",
            Self::Manifests => "manifests",
        }
    }
}

/// An action the policy wants, with what it expects to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    pub key: PlanKey,
    pub reason: Reason,
    pub action: Action,
    /// Data files the pass selects. Zero for metadata actions.
    pub input_files: u64,
    pub input_bytes: u64,
    /// Whether the pass's `where` selects the files of its partition only.
    pub names_partition: bool,
}

impl Planned {
    /// Whether this action and `other` can never select the same file, so that one may run
    /// while the other does: data passes of different partitions that each name their own,
    /// or passes of one partition over sizes that do not overlap and that no delete
    /// threshold widens.
    pub fn disjoint(&self, other: &Planned) -> bool {
        let (Action::RewriteDataFiles(this), Action::RewriteDataFiles(that)) =
            (&self.action, &other.action)
        else {
            return false;
        };
        if this.partition.key != that.partition.key {
            return self.names_partition && other.names_partition;
        }
        this.deletes.is_none()
            && that.deletes.is_none()
            && (this.input_size.max <= that.input_size.min
                || that.input_size.max <= this.input_size.min)
    }

    fn is_l0(&self) -> bool {
        matches!(self.key, PlanKey::Rewrite { pass: Pass::L0, .. })
    }
}

/// How many more appended files and bytes a table can take before a threshold may be passed.
/// The scheduler reads the table's state again once reported commits use it up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Headroom {
    pub files: u64,
    pub bytes: u64,
}

/// The policy's reading of one table state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assessment {
    pub debt: Debt,
    pub pressure: Pressure,
    pub headroom: Headroom,
    /// Actions worth running now, most urgent first, at most [`MAX_CANDIDATES`].
    pub candidates: Vec<Planned>,
    /// The keys of the candidates that relieve hard pressure.
    pub relieving: Vec<PlanKey>,
}

impl Assessment {
    /// The most urgent action whose key is not blocked.
    pub fn next(&self, blocked: impl Fn(&PlanKey) -> bool) -> Option<&Planned> {
        self.candidates
            .iter()
            .find(|candidate| !blocked(&candidate.key))
    }

    /// The most urgent L0 pass whose key is not blocked and that selects no file `running`
    /// may select: the pass a side lane runs beside a long action.
    pub fn next_beside(
        &self,
        running: &Planned,
        blocked: impl Fn(&PlanKey) -> bool,
    ) -> Option<&Planned> {
        self.candidates.iter().find(|candidate| {
            candidate.is_l0() && !blocked(&candidate.key) && candidate.disjoint(running)
        })
    }

    /// The pressure that holds publication back: hard or stop only while an action that
    /// relieves it is not set aside. Publication held back for work that makes no progress
    /// would wait for ever while the journal grows.
    pub fn pressure_unless(&self, blocked: impl Fn(&PlanKey) -> bool) -> Pressure {
        if self.pressure >= Pressure::Hard && self.relieving.iter().all(blocked) {
            Pressure::Soft
        } else {
            self.pressure
        }
    }
}

/// The most candidates an assessment lists.
pub const MAX_CANDIDATES: usize = 16;

#[derive(Default)]
struct PartitionFiles {
    l0: Vec<u64>,
    l1: Vec<u64>,
    l2: TierDebt,
    hollow: u64,
    newest_ms: Option<i64>,
    unknown_age: bool,
}

struct Candidate {
    class: u8,
    partition_small_files: u64,
    planned: Planned,
}

const CLASS_HARD_DATA: u8 = 0;
const CLASS_HARD_SNAPSHOTS: u8 = 1;
const CLASS_HARD_MANIFESTS: u8 = 2;
const CLASS_SNAPSHOTS: u8 = 3;
const CLASS_MANIFESTS: u8 = 4;
const CLASS_DATA: u8 = 5;
const CLASS_DELETES: u8 = 6;
const CLASS_SETTLE: u8 = 7;

/// The compaction policy under one configuration.
#[derive(Debug, Clone)]
pub struct Policy {
    config: PolicyConfig,
}

impl Policy {
    pub fn new(config: PolicyConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self { config })
    }

    pub fn config(&self) -> &PolicyConfig {
        &self.config
    }

    /// The tier boundaries of a table with these properties.
    pub fn bounds(&self, properties: &TableProperties) -> TierBounds {
        let target = properties
            .target_file_size_bytes
            .unwrap_or(self.config.default_target_file_size_bytes)
            .max(1);
        TierBounds::new(target, self.config.l1_fanout, self.config.full_file_percent)
    }

    fn is_hollow(&self, file: &DataFile) -> bool {
        let ratio = file.record_count > 0
            && u128::from(file.deleted_rows) * 100
                >= u128::from(file.record_count) * u128::from(self.config.delete_ratio_percent);
        ratio || file.delete_files >= self.config.delete_file_threshold
    }

    /// Reads a table state: its debt, its pressure, and the actions worth running at
    /// `now_ms` (milliseconds since the epoch).
    pub fn assess(&self, state: &TableState, now_ms: i64) -> Assessment {
        let config = &self.config;
        let bounds = self.bounds(&state.properties);
        let budget = Budget {
            files: config.max_rewrite_files as usize,
            bytes: config
                .max_rewrite_bytes
                .max(bounds.target.saturating_mul(2)),
        };
        let l0_budget = Budget {
            files: (config.max_l0_rewrite_files as usize).min(budget.files),
            bytes: config
                .max_l0_rewrite_bytes
                .max(bounds.l1_min.saturating_mul(2))
                .min(budget.bytes),
        };
        let hard_small_files = u64::from(config.hard_small_files);
        let hard_small_bytes = bounds
            .target
            .saturating_mul(u64::from(config.hard_small_bytes_targets));
        let stop = u64::from(config.stop_multiple);

        let mut partitions: BTreeMap<&PartitionKey, PartitionFiles> = BTreeMap::new();
        for file in &state.data_files {
            let partition = partitions.entry(&file.partition).or_default();
            match bounds.tier(file.size_bytes) {
                Tier::L0 => partition.l0.push(file.size_bytes),
                Tier::L1 => partition.l1.push(file.size_bytes),
                Tier::L2 => {
                    partition.l2.files += 1;
                    partition.l2.bytes = partition.l2.bytes.saturating_add(file.size_bytes);
                }
            }
            if self.is_hollow(file) {
                partition.hollow += 1;
            }
            match file.added_at_ms {
                Some(added) => {
                    partition.newest_ms = Some(partition.newest_ms.map_or(added, |m| m.max(added)));
                }
                None => partition.unknown_age = true,
            }
        }
        let one_spec = {
            let mut specs = partitions.keys().map(|key| key.spec_id);
            let first = specs.next();
            specs.all(|spec| Some(spec) == first)
        };

        let mut debt = Debt {
            target_file_size_bytes: bounds.target,
            partitions: partitions.len() as u64,
            delete_files: state.delete_file_count,
            snapshots: state.snapshots.len() as u64,
            manifests: state.manifests.count,
            ..Debt::default()
        };
        let mut hard = false;
        let mut stopped = false;
        let mut headroom = Headroom {
            files: u64::from(config.l0_soft_files),
            bytes: bounds.l1_min,
        };
        let mut candidates = Vec::new();
        let strategy = if state.sorted && config.sort_ordered_tables {
            RewriteStrategy::Sort
        } else {
            RewriteStrategy::Binpack
        };

        for (key, files) in &mut partitions {
            files.l0.sort_unstable();
            files.l1.sort_unstable();
            let l0_bytes = files
                .l0
                .iter()
                .fold(0u64, |sum, size| sum.saturating_add(*size));
            let l1_bytes = files
                .l1
                .iter()
                .fold(0u64, |sum, size| sum.saturating_add(*size));
            let small_files = (files.l0.len() + files.l1.len()) as u64;
            let small_bytes = l0_bytes.saturating_add(l1_bytes);
            debt.l0.files += files.l0.len() as u64;
            debt.l0.bytes = debt.l0.bytes.saturating_add(l0_bytes);
            debt.l1.files += files.l1.len() as u64;
            debt.l1.bytes = debt.l1.bytes.saturating_add(l1_bytes);
            debt.l2.files += files.l2.files;
            debt.l2.bytes = debt.l2.bytes.saturating_add(files.l2.bytes);
            debt.hollow_data_files += files.hollow;
            debt.worst_partition_small_files = debt.worst_partition_small_files.max(small_files);
            debt.worst_partition_small_bytes = debt.worst_partition_small_bytes.max(small_bytes);
            headroom.files = headroom
                .files
                .min(u64::from(config.l0_soft_files).saturating_sub(files.l0.len() as u64));
            headroom.bytes = headroom
                .bytes
                .min(bounds.l1_min.saturating_sub(l0_bytes))
                .min(bounds.target.saturating_sub(l1_bytes));

            let partition_hard = small_files >= hard_small_files || small_bytes >= hard_small_bytes;
            hard |= partition_hard;
            // Reads open every file, whatever its size: the files, not their bytes, have a
            // ceiling. Bytes of files below full size are merge work that is late.
            stopped |= small_files >= hard_small_files.saturating_mul(stop);
            let data_class = if partition_hard {
                CLASS_HARD_DATA
            } else {
                CLASS_DATA
            };
            let mut plan = |class: u8,
                            pass: Pass,
                            reason: Reason,
                            input_size: SizeRange,
                            input: Prefix,
                            deletes: Option<DeleteThresholds>| {
                let filter = PartitionFilter {
                    key: (*key).clone(),
                    fields: state
                        .specs
                        .get(&key.spec_id)
                        .map(|spec| spec.fields.clone())
                        .unwrap_or_default(),
                };
                let exact = one_spec && filter.predicate().exact;
                let min_input_files = if deletes.is_some() {
                    1
                } else if exact {
                    2
                } else {
                    u32::try_from(input.len).unwrap_or(u32::MAX).max(2)
                };
                candidates.push(Candidate {
                    class,
                    partition_small_files: small_files,
                    planned: Planned {
                        key: PlanKey::Rewrite {
                            partition: (*key).clone(),
                            pass,
                        },
                        reason,
                        action: Action::RewriteDataFiles(RewriteDataFiles {
                            partition: filter,
                            input_size,
                            min_input_files,
                            target_file_size_bytes: balanced_target(input.bytes, bounds.target),
                            max_group_bytes: budget.bytes,
                            strategy,
                            deletes,
                        }),
                        input_files: input.len as u64,
                        input_bytes: input.bytes,
                        names_partition: exact,
                    },
                });
            };

            let l0 = prefixes(&files.l0, u64::from(config.similar_size_ratio), l0_budget);
            let promotion = l0
                .largest
                .filter(|prefix| prefix.len >= 2 && prefix.bytes >= bounds.l1_min);
            let crowded = (files.l0.len() >= config.l0_soft_files as usize)
                .then(|| l0.similar.or(l0.largest))
                .flatten()
                .filter(|prefix| prefix.len >= 2);
            if let Some((reason, input)) = promotion
                .map(|prefix| (Reason::L0Bytes, prefix))
                .or(crowded.map(|prefix| (Reason::L0Files, prefix)))
            {
                let range = SizeRange {
                    min: 0,
                    max: input.cut.unwrap_or(bounds.l1_min),
                };
                plan(data_class, Pass::L0, reason, range, input, None);
            }

            if l1_bytes >= bounds.target
                && let Some(input) = prefixes(&files.l1, 0, budget)
                    .largest
                    .filter(|prefix| prefix.len >= 2)
            {
                let range = SizeRange {
                    min: bounds.l1_min,
                    max: input.cut.unwrap_or(bounds.full_min),
                };
                plan(data_class, Pass::L1, Reason::L1Bytes, range, input, None);
            }

            if files.hollow > 0 {
                let input = Prefix {
                    len: files.hollow as usize,
                    bytes: 0,
                    cut: None,
                };
                let deletes = DeleteThresholds {
                    ratio_percent: config.delete_ratio_percent,
                    delete_files: config.delete_file_threshold,
                };
                plan(
                    CLASS_DELETES,
                    Pass::Deletes,
                    Reason::Deletes,
                    SizeRange::ALL,
                    input,
                    Some(deletes),
                );
            }

            let settle_before = now_ms.saturating_sub(millis(config.settle_after));
            let idle = !files.unknown_age && files.newest_ms.is_some_and(|ms| ms <= settle_before);
            if idle && small_files >= 2 {
                let mut small = files.l0.clone();
                small.extend_from_slice(&files.l1);
                if let Some(input) =
                    prefixes(&small, u64::from(config.settle_ratio), budget).similar
                {
                    let range = SizeRange {
                        min: 0,
                        max: input.cut.unwrap_or(bounds.full_min),
                    };
                    plan(
                        CLASS_SETTLE,
                        Pass::Settle,
                        Reason::Settle,
                        range,
                        input,
                        None,
                    );
                }
            }
        }

        if let Some((older_than_ms, retain_last, expirable)) = self.expirable(state, now_ms) {
            debt.expirable_snapshots = expirable;
            let over_hard = expirable >= u64::from(config.hard_expirable_snapshots);
            hard |= over_hard;
            stopped |= expirable >= u64::from(config.hard_expirable_snapshots).saturating_mul(stop);
            if expirable >= u64::from(config.soft_expirable_snapshots) {
                candidates.push(Candidate {
                    class: if over_hard {
                        CLASS_HARD_SNAPSHOTS
                    } else {
                        CLASS_SNAPSHOTS
                    },
                    partition_small_files: 0,
                    planned: Planned {
                        key: PlanKey::ExpireSnapshots,
                        reason: Reason::Snapshots,
                        action: Action::ExpireSnapshots(ExpireSnapshots {
                            older_than_ms,
                            retain_last,
                        }),
                        input_files: 0,
                        input_bytes: 0,
                        names_partition: false,
                    },
                });
            }
        }

        let manifest_target = state
            .properties
            .manifest_target_size_bytes
            .unwrap_or(config.manifest_target_size_bytes)
            .max(1);
        let needed_manifests = state.manifests.bytes.div_ceil(manifest_target).max(1);
        debt.excess_manifests = state.manifests.count.saturating_sub(needed_manifests);
        let manifests_hard = debt.excess_manifests >= u64::from(config.hard_excess_manifests);
        let manifests_soft = state.manifests.count >= u64::from(config.soft_manifests)
            && state.manifests.count >= needed_manifests.saturating_mul(2);
        hard |= manifests_hard;
        stopped |=
            debt.excess_manifests >= u64::from(config.hard_excess_manifests).saturating_mul(stop);
        if manifests_hard || manifests_soft {
            candidates.push(Candidate {
                class: if manifests_hard {
                    CLASS_HARD_MANIFESTS
                } else {
                    CLASS_MANIFESTS
                },
                partition_small_files: 0,
                planned: Planned {
                    key: PlanKey::RewriteManifests,
                    reason: Reason::Manifests,
                    action: Action::RewriteManifests,
                    input_files: 0,
                    input_bytes: 0,
                    names_partition: false,
                },
            });
        }

        candidates.sort_by(|a, b| {
            (
                a.class,
                Reverse(a.partition_small_files),
                Reverse(a.planned.input_files),
            )
                .cmp(&(
                    b.class,
                    Reverse(b.partition_small_files),
                    Reverse(b.planned.input_files),
                ))
                .then_with(|| a.planned.key.cmp(&b.planned.key))
        });
        let scheduled = candidates
            .iter()
            .any(|candidate| candidate.class != CLASS_SETTLE);
        let pressure = if stopped {
            Pressure::Stop
        } else if hard {
            Pressure::Hard
        } else if scheduled {
            Pressure::Soft
        } else {
            Pressure::None
        };
        candidates.truncate(MAX_CANDIDATES);
        let relieving = candidates
            .iter()
            .filter(|candidate| candidate.class <= CLASS_HARD_MANIFESTS)
            .map(|candidate| candidate.planned.key.clone())
            .collect();
        headroom.files = headroom.files.max(1);
        headroom.bytes = headroom.bytes.max(1);
        Assessment {
            debt,
            pressure,
            headroom,
            candidates: candidates
                .into_iter()
                .map(|candidate| candidate.planned)
                .collect(),
            relieving,
        }
    }

    /// The expiry the table allows now: its cut-off time, how many snapshots it keeps
    /// regardless, and how many it would remove. `None` when the table forbids expiry.
    ///
    /// The table's own `history.expire.*` properties decide the age and the count; the
    /// configuration only fills in for absent ones. A table that sets no age keeps
    /// `snapshot_max_age` of history, but no more than its newest `max_snapshots`
    /// snapshots: the cut-off moves up to the oldest of those. The grace is a floor under
    /// every cut-off.
    fn expirable(&self, state: &TableState, now_ms: i64) -> Option<(i64, u32, u64)> {
        if !state.properties.gc_enabled {
            return None;
        }
        let config = &self.config;
        let retain_last = state
            .properties
            .min_snapshots_to_keep
            .unwrap_or(config.min_snapshots_to_keep)
            .max(1);
        let mut snapshots: Vec<_> = state.snapshots.iter().collect();
        snapshots.sort_unstable_by_key(|snapshot| {
            Reverse((snapshot.timestamp_ms, snapshot.snapshot_id))
        });
        let cut_off = match state.properties.max_snapshot_age_ms {
            Some(age) => now_ms.saturating_sub(i64::try_from(age).unwrap_or(i64::MAX)),
            None => {
                let by_age = now_ms.saturating_sub(millis(config.snapshot_max_age));
                let oldest_kept = (config.max_snapshots as usize)
                    .checked_sub(1)
                    .and_then(|last| snapshots.get(last));
                oldest_kept.map_or(by_age, |snapshot| by_age.max(snapshot.timestamp_ms))
            }
        };
        let older_than_ms = cut_off.min(now_ms.saturating_sub(millis(config.snapshot_grace)));
        let expirable = snapshots
            .iter()
            .skip(retain_last as usize)
            .filter(|snapshot| !snapshot.referenced && snapshot.timestamp_ms < older_than_ms)
            .count();
        Some((older_than_ms, retain_last, expirable as u64))
    }
}

fn millis(duration: std::time::Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
