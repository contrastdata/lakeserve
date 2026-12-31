//! What maintenance and insert backpressure know of a table: its data files by partition, with
//! the files below the size at which a file is done listed one by one, its snapshots and the
//! state of its statistics, all as Iceberg metadata tells them.

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;

use crate::Policy;

/// A partition of a table: the ID of its partition spec and an encoding of its values that is
/// equal for equal values.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct PartitionId {
    pub spec_id: i32,
    #[serde(skip)]
    pub key: Vec<u8>,
}

/// An unfinished data file tracked for size-based compaction and insert pressure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DataFileInfo {
    pub path: String,
    pub size: u64,
    pub records: u64,
    /// The data sequence number of the file, by which the files of a partition are ordered:
    /// a compaction merges files that are next to each other in that order.
    pub data_sequence: i64,
    /// When the snapshot that added the file was committed, in milliseconds since the epoch.
    pub added_ms: i64,
}

/// The data files of one partition.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct PartitionFiles {
    /// The partition as Iceberg names its directory, such as `day=2026-12-01/kind=a`.
    pub name: String,
    /// All live data files of the partition and their bytes.
    pub files: u64,
    pub bytes: u64,
    pub records: u64,
    /// The unfinished data files, by data sequence number and then path.
    pub unfinished: Vec<DataFileInfo>,
    /// The delete files of the partition and the rows they delete.
    pub delete_files: u64,
    pub deleted_records: u64,
    /// When the newest data file that a commit other than a compaction added to the partition
    /// was committed; `None` if every live file came from compactions.
    pub last_append_ms: Option<i64>,
}

impl PartitionFiles {
    /// The bytes of the unfinished files.
    pub fn unfinished_bytes(&self) -> u64 {
        self.unfinished.iter().map(|file| file.size).sum()
    }

    /// Files in at least one capped run that could remove a file once idle.
    pub fn mergeable(&self, policy: &Policy) -> usize {
        let files = &self.unfinished;
        if files.len() < 2 {
            return 0;
        }
        let group = files.len().min(policy.max_files_per_run).min(4);
        let bound = u128::from(policy.min_file_size.saturating_sub(1)) * group as u128;
        let target = u128::from(policy.target_file_size);
        if group >= 2
            && bound <= u128::from(policy.max_bytes_per_run)
            && bound <= target * (group - 1) as u128
        {
            return files.len();
        }
        let (mut start, mut bytes, mut covered, mut count) = (0, 0u128, 0, 0);
        for (i, file) in files.iter().enumerate() {
            let end = i + 1;
            bytes += u128::from(file.size);
            while end - start > policy.max_files_per_run || bytes > policy.max_bytes_per_run.into()
            {
                bytes -= u128::from(files[start].size);
                start += 1;
            }
            if end - start >= 2 && bytes <= target * (end - start - 1) as u128 {
                count += end - covered.max(start);
                covered = end;
            }
        }
        count
    }
}

/// A snapshot of the table, as its expiry is planned by.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SnapshotInfo {
    pub id: i64,
    pub parent_id: Option<i64>,
    pub timestamp_ms: i64,
}

/// The table's statistics, as the markers in its metadata tell them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StatisticsState {
    /// Whether the current snapshot or one of its ancestors has a statistics file.
    pub present: bool,
    /// The row changes that the statistics do not reflect: those since they were last computed
    /// in full that no append merged into them, and those of the snapshots after them.
    pub unreflected_rows: u64,
    /// Whether every snapshot after the one whose statistics the table reads is an append.
    pub appends_only_since: bool,
}

/// The cached snapshot and leading sort field to consult for selective reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortedSnapshot {
    pub manifest_list: String,
    pub spec_id: i32,
    pub order_id: i32,
    pub field_id: i32,
}

/// What Iceberg metadata tells of a table at one snapshot, for planning its maintenance and for
/// pushing back on inserts into it. A reader keeps one per table and updates it from the
/// manifests that the snapshots after it added.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct TableFileCounts {
    /// The table's name in its catalog, `[catalog, database..., table]`.
    pub name: Vec<String>,
    pub uuid: Option<String>,
    /// The table's properties, which its [`crate::Policy`] is read from.
    #[serde(skip)]
    pub properties: HashMap<String, String>,
    /// Whether the table sets [`crate::MAINTAINED_PROPERTY`].
    pub maintained: bool,
    /// The snapshot that the counts are of, `None` for a table without one.
    pub snapshot_id: Option<i64>,
    /// When that snapshot was committed, in milliseconds since the epoch.
    pub snapshot_ms: Option<i64>,
    /// The size below which files were counted as unfinished.
    pub min_file_size: u64,
    /// Whether the table has a sort order, which a compaction sorts the rows it writes by.
    pub sorted: bool,
    /// Present for a supported sort order on a maintained table with a snapshot.
    #[serde(skip)]
    pub clustering: Option<SortedSnapshot>,
    pub partitions: BTreeMap<PartitionId, PartitionFiles>,
    /// All snapshots of the table, its references' and those no reference reaches.
    pub snapshots: Vec<SnapshotInfo>,
    /// The manifests of the current snapshot and their bytes.
    pub manifests: u64,
    pub manifest_bytes: u64,
    /// The rows of the current snapshot, as its summary counts them.
    pub records: u64,
    pub statistics: StatisticsState,
}

impl TableFileCounts {
    /// Counts a data file that a snapshot added; `appended` when the commit was not a
    /// compaction.
    pub fn add_data_file(
        &mut self,
        partition: PartitionId,
        name: impl FnOnce() -> String,
        file: DataFileInfo,
        appended: bool,
    ) {
        let unfinished = file.size < self.min_file_size;
        let entry = self
            .partitions
            .entry(partition)
            .or_insert_with(|| PartitionFiles {
                name: name(),
                ..PartitionFiles::default()
            });
        entry.files += 1;
        entry.bytes = entry.bytes.saturating_add(file.size);
        entry.records = entry.records.saturating_add(file.records);
        if appended {
            entry.last_append_ms = Some(
                entry
                    .last_append_ms
                    .map_or(file.added_ms, |ms| ms.max(file.added_ms)),
            );
        }
        if unfinished {
            let at = entry.unfinished.partition_point(|other| {
                (other.data_sequence, &other.path) < (file.data_sequence, &file.path)
            });
            entry.unfinished.insert(at, file);
        }
    }

    /// Forgets a data file that a snapshot deleted.
    pub fn remove_data_file(
        &mut self,
        partition: &PartitionId,
        path: &str,
        size: u64,
        records: u64,
    ) {
        let Some(entry) = self.partitions.get_mut(partition) else {
            return;
        };
        entry.files = entry.files.saturating_sub(1);
        entry.bytes = entry.bytes.saturating_sub(size);
        entry.records = entry.records.saturating_sub(records);
        if size < self.min_file_size {
            entry.unfinished.retain(|file| file.path != path);
        }
        if entry.files == 0 && entry.delete_files == 0 {
            self.partitions.remove(partition);
        }
    }

    /// Counts a delete file that a snapshot added (`added`) or deleted, which deletes
    /// `records` rows.
    pub fn change_delete_file(
        &mut self,
        partition: PartitionId,
        name: impl FnOnce() -> String,
        records: u64,
        added: bool,
    ) {
        if added {
            let entry = self
                .partitions
                .entry(partition)
                .or_insert_with(|| PartitionFiles {
                    name: name(),
                    ..PartitionFiles::default()
                });
            entry.delete_files += 1;
            entry.deleted_records = entry.deleted_records.saturating_add(records);
        } else if let Some(entry) = self.partitions.get_mut(&partition) {
            entry.delete_files = entry.delete_files.saturating_sub(1);
            entry.deleted_records = entry.deleted_records.saturating_sub(records);
            if entry.files == 0 && entry.delete_files == 0 {
                self.partitions.remove(&partition);
            }
        }
    }

    /// The live data files of the table and their bytes.
    pub fn data_files(&self) -> (u64, u64) {
        self.partitions
            .values()
            .fold((0, 0), |(files, bytes), partition| {
                (
                    files + partition.files,
                    bytes.saturating_add(partition.bytes),
                )
            })
    }

    /// The unfinished data files of the table.
    pub fn unfinished_files(&self) -> usize {
        self.partitions
            .values()
            .map(|partition| partition.unfinished.len())
            .sum()
    }

    /// The delete files of the table.
    pub fn delete_files(&self) -> u64 {
        self.partitions
            .values()
            .map(|partition| partition.delete_files)
            .sum()
    }

    /// The snapshots of the current snapshot's history, newest first.
    pub fn history(&self) -> Vec<&SnapshotInfo> {
        let by_id: BTreeMap<i64, &SnapshotInfo> = self
            .snapshots
            .iter()
            .map(|snapshot| (snapshot.id, snapshot))
            .collect();
        let mut history = vec![];
        let mut next = self.snapshot_id;
        while let Some(snapshot) = next.and_then(|id| by_id.get(&id)) {
            if history.len() > by_id.len() {
                break;
            }
            history.push(*snapshot);
            next = snapshot.parent_id;
        }
        history
    }
}
