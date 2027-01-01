//! A snapshot's summary as Iceberg's `SnapshotSummary` writes it: counters of the files and rows
//! it adds and removes, each present only when not zero, the number of partitions it changes,
//! and totals carried forward from the parent's summary.

use std::collections::HashSet;

use crate::spec::snapshots::Summary;
use crate::spec::{DataContentType, DataFile, Operation, PartitionKey};

/// The summary property of the id a write-audit-publish snapshot is staged under.
pub(crate) const WAP_ID: &str = "wap.id";
/// That of the id whose snapshot a cherry-pick published.
pub(crate) const PUBLISHED_WAP_ID: &str = "published-wap-id";
/// That of the snapshot a cherry-pick took its changes from.
pub(crate) const SOURCE_SNAPSHOT_ID: &str = "source-snapshot-id";

/// What a snapshot adds and removes.
#[derive(Debug, Clone, Default)]
pub(crate) struct SnapshotMetrics {
    added_files: u64,
    removed_files: u64,
    added_eq_delete_files: u64,
    removed_eq_delete_files: u64,
    added_pos_delete_files: u64,
    removed_pos_delete_files: u64,
    added_dvs: u64,
    removed_dvs: u64,
    added_records: u64,
    deleted_records: u64,
    added_size: u64,
    removed_size: u64,
    added_pos_deletes: u64,
    removed_pos_deletes: u64,
    added_eq_deletes: u64,
    removed_eq_deletes: u64,
    partitions: HashSet<PartitionKey>,
}

/// The totals a summary carries forward, with the counters that change them.
const TOTALS: [(&str, &str, &str); 6] = [
    ("total-records", "added-records", "deleted-records"),
    ("total-files-size", "added-files-size", "removed-files-size"),
    ("total-data-files", "added-data-files", "deleted-data-files"),
    (
        "total-delete-files",
        "added-delete-files",
        "removed-delete-files",
    ),
    (
        "total-position-deletes",
        "added-position-deletes",
        "removed-position-deletes",
    ),
    (
        "total-equality-deletes",
        "added-equality-deletes",
        "removed-equality-deletes",
    ),
];

impl SnapshotMetrics {
    pub(crate) fn added(&mut self, file: &DataFile) {
        self.partitions
            .insert(PartitionKey::new(file.partition_spec_id, &file.partition));
        self.added_size += content_size(file);
        match file.content {
            DataContentType::Data => {
                self.added_files += 1;
                self.added_records += file.record_count;
            }
            DataContentType::PositionDeletes => {
                if file.is_deletion_vector() {
                    self.added_dvs += 1;
                } else {
                    self.added_pos_delete_files += 1;
                }
                self.added_pos_deletes += file.record_count;
            }
            DataContentType::EqualityDeletes => {
                self.added_eq_delete_files += 1;
                self.added_eq_deletes += file.record_count;
            }
        }
    }

    pub(crate) fn removed(&mut self, file: &DataFile) {
        self.partitions
            .insert(PartitionKey::new(file.partition_spec_id, &file.partition));
        self.removed_size += content_size(file);
        match file.content {
            DataContentType::Data => {
                self.removed_files += 1;
                self.deleted_records += file.record_count;
            }
            DataContentType::PositionDeletes => {
                if file.is_deletion_vector() {
                    self.removed_dvs += 1;
                } else {
                    self.removed_pos_delete_files += 1;
                }
                self.removed_pos_deletes += file.record_count;
            }
            DataContentType::EqualityDeletes => {
                self.removed_eq_delete_files += 1;
                self.removed_eq_deletes += file.record_count;
            }
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.added_files += other.added_files;
        self.removed_files += other.removed_files;
        self.added_eq_delete_files += other.added_eq_delete_files;
        self.removed_eq_delete_files += other.removed_eq_delete_files;
        self.added_pos_delete_files += other.added_pos_delete_files;
        self.removed_pos_delete_files += other.removed_pos_delete_files;
        self.added_dvs += other.added_dvs;
        self.removed_dvs += other.removed_dvs;
        self.added_records += other.added_records;
        self.deleted_records += other.deleted_records;
        self.added_size += other.added_size;
        self.removed_size += other.removed_size;
        self.added_pos_deletes += other.added_pos_deletes;
        self.removed_pos_deletes += other.removed_pos_deletes;
        self.added_eq_deletes += other.added_eq_deletes;
        self.removed_eq_deletes += other.removed_eq_deletes;
        self.partitions.extend(other.partitions.iter().cloned());
    }

    /// The summary of a snapshot whose parent's summary is `previous`, or that has no parent.
    pub(crate) fn summary(&self, operation: Operation, previous: Option<&Summary>) -> Summary {
        let added_delete_files =
            self.added_eq_delete_files + self.added_pos_delete_files + self.added_dvs;
        let removed_delete_files =
            self.removed_eq_delete_files + self.removed_pos_delete_files + self.removed_dvs;
        let mut summary = Summary::new(operation);
        for (key, value) in [
            ("added-data-files", self.added_files),
            ("deleted-data-files", self.removed_files),
            ("added-equality-delete-files", self.added_eq_delete_files),
            (
                "removed-equality-delete-files",
                self.removed_eq_delete_files,
            ),
            ("added-position-delete-files", self.added_pos_delete_files),
            ("added-dvs", self.added_dvs),
            (
                "removed-position-delete-files",
                self.removed_pos_delete_files,
            ),
            ("removed-dvs", self.removed_dvs),
            ("added-delete-files", added_delete_files),
            ("removed-delete-files", removed_delete_files),
            ("added-records", self.added_records),
            ("deleted-records", self.deleted_records),
            ("added-files-size", self.added_size),
            ("removed-files-size", self.removed_size),
            ("added-position-deletes", self.added_pos_deletes),
            ("removed-position-deletes", self.removed_pos_deletes),
            ("added-equality-deletes", self.added_eq_deletes),
            ("removed-equality-deletes", self.removed_eq_deletes),
        ] {
            if value > 0 {
                summary = summary.with_property(key, value.to_string());
            }
        }
        summary =
            summary.with_property("changed-partition-count", self.partitions.len().to_string());
        for (total, added, removed) in TOTALS {
            // A first snapshot starts from zero; a parent without the total leaves it out.
            let previous_total = match previous {
                Some(previous) => previous
                    .additional_properties
                    .get(total)
                    .and_then(|value| value.parse::<i64>().ok()),
                None => Some(0),
            };
            let Some(previous_total) = previous_total else {
                continue;
            };
            let counter = |key: &str| {
                summary
                    .additional_properties
                    .get(key)
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(0)
            };
            let Some(value) = previous_total
                .checked_add(counter(added))
                .and_then(|value| value.checked_sub(counter(removed)))
            else {
                continue;
            };
            if previous_total >= 0 && value >= 0 {
                summary = summary.with_property(total, value.to_string());
            }
        }
        summary
            .with_property("engine-name", "lakeserve")
            .with_property("engine-version", env!("CARGO_PKG_VERSION"))
    }
}

/// The bytes a file adds to a table: a deletion vector's blob, otherwise the whole file.
fn content_size(file: &DataFile) -> u64 {
    match file.content_size_in_bytes {
        Some(size) if file.is_deletion_vector() => size.max(0) as u64,
        _ => file.file_size_in_bytes,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::spec::{DataFileFormat, Literal, PrimitiveLiteral};

    fn file(content: DataContentType, part: i32, records: u64, size: u64) -> DataFile {
        DataFile {
            content,
            file_path: format!("data/{part}-{records}.parquet"),
            file_format: DataFileFormat::Parquet,
            partition: vec![Some(Literal::Primitive(PrimitiveLiteral::Int(part)))],
            record_count: records,
            file_size_in_bytes: size,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        }
    }

    fn get<'a>(summary: &'a Summary, key: &str) -> Option<&'a str> {
        summary.additional_properties.get(key).map(String::as_str)
    }

    #[test]
    fn counters_appear_when_not_zero_and_totals_carry_forward() {
        let mut metrics = SnapshotMetrics::default();
        metrics.added(&file(DataContentType::Data, 1, 10, 100));
        metrics.removed(&file(DataContentType::Data, 2, 4, 40));
        metrics.removed(&file(DataContentType::PositionDeletes, 2, 3, 7));
        let previous = Summary::new(Operation::Append)
            .with_property("total-records", "50")
            .with_property("total-files-size", "500")
            .with_property("total-data-files", "5")
            .with_property("total-delete-files", "1")
            .with_property("total-position-deletes", "3");
        let summary = metrics.summary(Operation::Overwrite, Some(&previous));
        for (key, value) in [
            ("added-data-files", Some("1")),
            ("deleted-data-files", Some("1")),
            ("added-records", Some("10")),
            ("deleted-records", Some("4")),
            ("added-files-size", Some("100")),
            ("removed-files-size", Some("47")),
            ("removed-position-delete-files", Some("1")),
            ("removed-delete-files", Some("1")),
            ("removed-position-deletes", Some("3")),
            ("added-delete-files", None),
            ("changed-partition-count", Some("2")),
            ("total-records", Some("56")),
            ("total-files-size", Some("553")),
            ("total-data-files", Some("5")),
            ("total-delete-files", Some("0")),
            ("total-position-deletes", Some("0")),
            // The parent has no equality delete total, so the snapshot has none.
            ("total-equality-deletes", None),
            ("engine-name", Some("lakeserve")),
        ] {
            assert_eq!(get(&summary, key), value, "{key}");
        }
    }

    #[test]
    fn invalid_or_overflowing_parent_totals_are_omitted() {
        let mut metrics = SnapshotMetrics::default();
        metrics.added(&file(DataContentType::Data, 1, 1, 1));
        for value in [i64::MAX.to_string(), "-1".into(), "invalid".into()] {
            let previous = Summary::new(Operation::Append).with_property("total-records", value);
            let summary = metrics.summary(Operation::Append, Some(&previous));
            assert_eq!(get(&summary, "total-records"), None);
            assert_eq!(get(&summary, "added-records"), Some("1"));
        }
    }

    #[test]
    fn a_first_snapshot_counts_totals_from_zero() {
        let mut metrics = SnapshotMetrics::default();
        let mut vector = file(DataContentType::PositionDeletes, 1, 2, 1000);
        vector.file_format = DataFileFormat::Puffin;
        vector.content_size_in_bytes = Some(30);
        metrics.added(&vector);
        let summary = metrics.summary(Operation::Delete, None);
        assert_eq!(get(&summary, "added-dvs"), Some("1"));
        assert_eq!(get(&summary, "added-files-size"), Some("30"));
        assert_eq!(get(&summary, "total-delete-files"), Some("1"));
        assert_eq!(get(&summary, "total-data-files"), Some("0"));
        assert_eq!(get(&summary, "total-equality-deletes"), Some("0"));
    }
}
