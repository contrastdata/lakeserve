//! A scan's statistics for planning: the snapshot's rows and the distinct counts of its Puffin
//! statistics, the decoded sizes of its columns, and the exact statistics of planned files.

use std::collections::HashMap;

use datafusion::common::ScalarValue;
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};

use super::{IcebergScan, IcebergScanPlan};
use crate::datasource::type_converter::iceberg_field_id;
pub(super) use crate::operations::statistics_file::snapshot_statistics_file;
use crate::spec::{Snapshot, TableMetadata};

/// The columns of a table's schema whose statistics are built.
#[derive(Debug, Clone)]
pub(super) enum StatisticsColumns {
    All,
    /// Whether each column of the schema is wanted.
    Only(Vec<bool>),
}

impl StatisticsColumns {
    /// The `columns` of a schema of `count` columns.
    pub(super) fn of(count: usize, columns: &[usize]) -> Self {
        let mut wanted = vec![false; count];
        for &column in columns {
            wanted[column] = true;
        }
        Self::Only(wanted)
    }

    pub(super) fn contains(&self, column: usize) -> bool {
        match self {
            Self::All => true,
            Self::Only(wanted) => wanted[column],
        }
    }
}

impl IcebergScan {
    /// Whether the files of `planned` answer row counts and column bounds exactly: no limit,
    /// deletes or residual filters apply to them.
    pub(crate) fn has_exact_statistics(&self, planned: &IcebergScanPlan) -> bool {
        planned.limit.is_none()
            && planned
                .tasks
                .iter()
                .all(|task| task.deletes.is_empty() && task.residual.is_empty())
    }

    /// Prove a constant from bounds on the immutable files in this request. Iceberg
    /// bounds enclose the actual values even when string bounds were truncated.
    pub(crate) fn uniform_value(
        &self,
        planned: &IcebergScanPlan,
        name: &str,
    ) -> Option<ScalarValue> {
        let field = self.arrow_schema.field_with_name(name).ok()?;
        let id = iceberg_field_id(field).ok()??;
        // Floating-point bounds cannot distinguish signed zero or account for NaN.
        if !matches!(
            field.data_type(),
            datafusion::arrow::datatypes::DataType::Int32
                | datafusion::arrow::datatypes::DataType::Int64
                | datafusion::arrow::datatypes::DataType::Utf8
                | datafusion::arrow::datatypes::DataType::Utf8View
                | datafusion::arrow::datatypes::DataType::LargeUtf8
        ) {
            return None;
        }
        let mut uniform = None;
        for task in &planned.tasks {
            let file = &task.data_file;
            if file.record_count == 0 {
                continue;
            }
            let nulls = *file.null_value_counts().get(&id)?;
            let value = if nulls == file.record_count {
                ScalarValue::try_new_null(field.data_type()).ok()?
            } else {
                let lower = file.lower_bounds().get(&id)?;
                if nulls != 0 || lower != file.upper_bounds().get(&id)? {
                    return None;
                }
                self.statistic_scalar(file, id, lower, field.data_type())?
            };
            if uniform.as_ref().is_some_and(|previous| *previous != value) {
                return None;
            }
            uniform = Some(value);
        }
        uniform
    }

    /// The exact statistics of `planned`'s files for one column of the table, when
    /// [`Self::has_exact_statistics`].
    pub(crate) fn exact_column_statistics(
        &self,
        planned: &IcebergScanPlan,
        column: usize,
    ) -> Option<ColumnStatistics> {
        self.aggregate_statistics(
            planned.tasks.iter().map(|task| task.data_file.as_ref()),
            &StatisticsColumns::of(self.arrow_schema.fields().len(), &[column]),
        )
        .column_statistics
        .into_iter()
        .nth(column)
    }

    /// The table's statistics as planning sees them: the rows of the snapshot from its summary,
    /// the share of them a file sample expects to read, and the distinct values of the columns
    /// the table has statistics for.
    pub(crate) fn table_statistics(&self) -> Statistics {
        let fraction = self.file_sample.map_or(1.0, |sample| sample.fraction());
        let counted = |snapshot: &Snapshot, count: &str| -> Option<usize> {
            (snapshot.summary.additional_properties.get(count)?)
                .parse()
                .ok()
        };
        let num_rows = match (&self.changes, &self.snapshot) {
            (Some(changes), _) => (changes.snapshots.iter())
                .flat_map(|snapshot| {
                    let deleted = changes
                        .deletions
                        .then(|| counted(snapshot, "deleted-records"));
                    // A snapshot that deletes nothing has no count of it.
                    [
                        counted(snapshot, "added-records"),
                        deleted
                            .map(|count| Some(count.unwrap_or(0)))
                            .unwrap_or(Some(0)),
                    ]
                })
                .sum(),
            (None, Some(snapshot)) => counted(snapshot, "total-records"),
            (None, None) => None,
        };
        let num_rows = num_rows.map_or(Precision::Absent, |rows| {
            Precision::Inexact((rows as f64 * fraction).round() as usize)
        });
        let column_statistics = self
            .output_schema
            .fields()
            .iter()
            .map(|field| {
                let distinct_count = self
                    .schema
                    .field_by_name(field.name())
                    .and_then(|field| self.column_ndv.get(&field.id))
                    .map_or(Precision::Absent, |&ndv| Precision::Inexact(ndv as usize));
                ColumnStatistics {
                    distinct_count,
                    ..ColumnStatistics::new_unknown()
                }
            })
            .collect();
        Statistics {
            num_rows,
            total_byte_size: Precision::Absent,
            column_statistics,
        }
    }

    /// Sets the distinct counts that the table's statistics files record for the snapshot, at
    /// most the rows the scan reads.
    pub(super) fn apply_distinct_counts(&self, statistics: &mut Statistics) {
        let rows = statistics.num_rows.get_value().copied();
        for (field, column) in self
            .arrow_schema
            .fields()
            .iter()
            .zip(statistics.column_statistics.iter_mut())
        {
            let Some(field_id) = iceberg_field_id(field).unwrap_or_default() else {
                continue;
            };
            if let Some(&ndv) = self.column_ndv.get(&field_id) {
                let ndv = usize::try_from(ndv).unwrap_or(usize::MAX);
                column.distinct_count = Precision::Inexact(rows.map_or(ndv, |rows| ndv.min(rows)));
            }
        }
    }
}

/// Distinct counts by field ID from the `ndv` property of the theta sketches that
/// `compute_table_stats` writes, for the snapshot or its nearest ancestor with statistics.
pub(super) fn snapshot_column_ndv(metadata: &TableMetadata, snapshot_id: i64) -> HashMap<i32, u64> {
    snapshot_statistics_file(metadata, snapshot_id)
        .into_iter()
        .flat_map(|file| &file.blob_metadata)
        .filter(|blob| blob.r#type == "apache-datasketches-theta-v1")
        .filter_map(|blob| match blob.fields.as_slice() {
            [field] => Some((*field, blob.properties.get("ndv")?.parse().ok()?)),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::common::Result;

    use super::*;
    use crate::datasource::scan::tests::statistics_fixture;

    /// Table metadata with snapshots 1 <- 2 <- 3 and 4 (no parent), and statistics for
    /// snapshot 1 only.
    #[expect(clippy::unwrap_used)]
    fn metadata_with_statistics() -> TableMetadata {
        let snapshot = |id: i64, parent: Option<i64>| {
            let mut snapshot = serde_json::json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": 0,
                "manifest-list": "metadata/snap.avro",
                "summary": {"operation": "append"}
            });
            if let Some(parent) = parent {
                snapshot["parent-snapshot-id"] = parent.into();
            }
            snapshot
        };
        let metadata = serde_json::json!({
            "format-version": 2,
            "location": "file:///tmp/table",
            "last-sequence-number": 4,
            "last-updated-ms": 0,
            "last-column-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "last-partition-id": 0,
            "properties": {},
            "current-snapshot-id": 3,
            "snapshots": [snapshot(1, None), snapshot(2, Some(1)), snapshot(3, Some(2)),
                snapshot(4, None)],
            "statistics": [{
                "snapshot-id": 1,
                "statistics-path": "metadata/stats.puffin",
                "file-size-in-bytes": 100,
                "file-footer-size-in-bytes": 10,
                "blob-metadata": [{
                    "type": "apache-datasketches-theta-v1",
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [7],
                    "properties": {"ndv": "100"}
                }]
            }],
            "snapshot-log": [],
            "metadata-log": []
        });
        TableMetadata::from_json(&serde_json::to_vec(&metadata).unwrap()).unwrap()
    }

    #[test]
    fn distinct_counts_come_from_the_nearest_ancestor_with_statistics() {
        let metadata = metadata_with_statistics();
        let ndv = HashMap::from([(7, 100)]);
        assert_eq!(snapshot_column_ndv(&metadata, 1), ndv);
        assert_eq!(snapshot_column_ndv(&metadata, 3), ndv);
        assert!(snapshot_column_ndv(&metadata, 4).is_empty());
    }

    #[test]
    fn distinct_counts_from_table_statistics_are_capped_by_the_rows_read() -> Result<()> {
        let (mut read_scan, file) = statistics_fixture("statistics")?;
        read_scan.column_ndv = Arc::new(HashMap::from([(1, 1), (2, 1000)]));
        let mut stats = read_scan.aggregate_statistics([&file], &StatisticsColumns::All);
        read_scan.apply_distinct_counts(&mut stats);
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        // Two rows hold at most two distinct values.
        assert_eq!(
            stats.column_statistics[1].distinct_count,
            Precision::Inexact(2)
        );
        Ok(())
    }
}
