//! The distinct combinations of groups of a table's columns that its statistics count, for the
//! estimates of joins and aggregations on several columns of the table. The table's metadata
//! lists them with the statistics file that holds their sketches
//! ([`listed_column_groups`]), so planning reads no file for them.

use std::sync::Arc;

use datafusion::config::ConfigOptions;
use lakeserve_common_datafusion::scan::{ColumnGroupCount, ColumnGroupStatistics};

use super::IcebergScan;
use crate::datasource::type_converter::iceberg_field_id;
use crate::operations::statistics_file::{listed_column_groups, snapshot_statistics_file};
use crate::spec::TableMetadata;

/// The session option of whether planning estimates with the counts of groups of columns.
const USE_OPTION: &str = "optimizer.column_group_statistics";
/// The session option of whether planning logs the groups it estimated without a count.
const LOG_OPTION: &str = "optimizer.log_wanted_column_groups";

/// The groups of columns, by their field IDs, whose combinations the statistics of the snapshot,
/// or of its nearest ancestor with statistics, count, with their counts.
pub(super) fn snapshot_column_groups(
    metadata: &TableMetadata,
    snapshot_id: i64,
) -> Vec<(Vec<i32>, u64)> {
    snapshot_statistics_file(metadata, snapshot_id)
        .map(listed_column_groups)
        .unwrap_or_default()
}

/// Whether a session's planning estimates with the counts of groups of columns
/// (`lakeserve.optimizer.column_group_statistics`, by default), and whether it logs the groups it
/// estimated without a count of exactly them (`lakeserve.optimizer.log_wanted_column_groups`).
pub(crate) fn column_group_options(options: &ConfigOptions) -> (bool, bool) {
    let mut use_groups = true;
    let mut log_wanted = false;
    for (prefix, extension) in options.extensions.iter() {
        if prefix != "lakeserve" {
            continue;
        }
        for entry in extension.entries() {
            let key = entry.key.strip_prefix("lakeserve.").unwrap_or(&entry.key);
            let value = entry.value.as_deref().map(str::parse::<bool>);
            match (key, value) {
                (USE_OPTION, Some(Ok(value))) => use_groups = value,
                (LOG_OPTION, Some(Ok(value))) => log_wanted = value,
                _ => {}
            }
        }
    }
    (use_groups, log_wanted)
}

impl IcebergScan {
    /// The counts of groups of the table's columns for planning, if the scan reads a snapshot:
    /// none if the session does not estimate with them, so that its estimates are those of single
    /// columns, but planning still notes the groups it wanted
    /// ([`lakeserve_common_datafusion::scan::wanted_column_groups`]).
    pub(super) fn column_group_statistics(
        &self,
        options: &ConfigOptions,
    ) -> Option<Arc<ColumnGroupStatistics>> {
        self.snapshot.as_ref()?;
        let (use_groups, log_wanted) = column_group_options(options);
        let groups = if use_groups {
            self.column_groups
                .iter()
                .filter_map(|(fields, ndv)| self.named_group(fields, *ndv))
                .collect()
        } else {
            vec![]
        };
        Some(Arc::new(ColumnGroupStatistics::new(
            self.table_uri.clone(),
            groups,
            log_wanted,
        )))
    }

    /// The group of `fields` by the names of its columns in the scan's schema, if it has them all.
    fn named_group(&self, fields: &[i32], distinct: u64) -> Option<ColumnGroupCount> {
        let mut columns = fields
            .iter()
            .map(|&id| {
                self.arrow_schema
                    .fields()
                    .iter()
                    .find(|field| iceberg_field_id(field).ok().flatten() == Some(id))
                    .map(|field| field.name().clone())
            })
            .collect::<Option<Vec<_>>>()?;
        columns.sort();
        columns.dedup();
        (columns.len() > 1).then_some(ColumnGroupCount { columns, distinct })
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::{config_namespace, extensions_options};
    use datafusion::config::ConfigExtension;

    use super::*;
    use crate::datasource::scan::tests::statistics_fixture;
    use crate::spec::Snapshot;

    config_namespace! {
        pub struct TestOptimizer {
            pub column_group_statistics: bool, default = true
            pub log_wanted_column_groups: bool, default = false
        }
    }

    extensions_options! {
        pub struct TestLakeserve {
            pub optimizer: TestOptimizer, default = TestOptimizer::default()
        }
    }

    impl ConfigExtension for TestLakeserve {
        const PREFIX: &'static str = "lakeserve";
    }

    fn options(settings: &[(&str, &str)]) -> ConfigOptions {
        let mut options = ConfigOptions::default();
        options.extensions.insert(TestLakeserve::default());
        for (key, value) in settings {
            options.set(key, value).unwrap();
        }
        options
    }

    #[test]
    fn scans_take_the_group_counts_that_the_table_metadata_lists() {
        let (mut scan, _) = statistics_fixture("groups").unwrap();
        // A scan of no snapshot has no rows to estimate.
        assert!(scan.column_group_statistics(&options(&[])).is_none());
        scan.snapshot = Some(
            serde_json::from_value::<Snapshot>(serde_json::json!({
                "snapshot-id": 1,
                "sequence-number": 1,
                "timestamp-ms": 0,
                "manifest-list": "metadata/snap.avro",
                "summary": {"operation": "append"}
            }))
            .unwrap(),
        );
        // Groups of a column the schema no longer has are left out.
        scan.column_groups = Arc::new(vec![(vec![2, 1], 1002), (vec![1, 9], 5)]);
        let groups = scan.column_group_statistics(&options(&[])).unwrap();
        assert_eq!(
            groups.groups,
            vec![ColumnGroupCount {
                columns: vec!["id".to_string(), "score".to_string()],
                distinct: 1002,
            }]
        );
        assert!(!groups.log_wanted);
        assert_eq!(groups.table, "file:///tmp/groups/");

        // Sessions that do not estimate with group counts attach none, but still note the groups
        // they want.
        let off = options(&[("lakeserve.optimizer.column_group_statistics", "false")]);
        let groups = scan.column_group_statistics(&off).unwrap();
        assert!(groups.groups.is_empty());
        let logging = options(&[
            ("lakeserve.optimizer.column_group_statistics", "false"),
            ("lakeserve.optimizer.log_wanted_column_groups", "true"),
        ]);
        assert!(scan.column_group_statistics(&logging).unwrap().log_wanted);
        assert_eq!(column_group_options(&logging), (false, true));
    }
}
