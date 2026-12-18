//! Chooses how each Iceberg scan of a query takes its snapshot's files: as its plan lists them,
//! while it reads them, or from a list chosen at planning.
//!
//! A scan whose files are not at hand reads them as they are listed when it is the only scan of a
//! read-only query: nothing else in the plan asks for its files. A query of several scans, or one
//! that writes, chooses the files of each at planning, where joins are planned by the scans'
//! statistics, a join with a side without files is dropped, joins prune each other's files, and
//! what the query computes is kept for later queries by the files it read.
//!
//! A scan of a read-only query of several scans whose snapshot holds at least
//! `lakeserve.optimizer.listed_join_scan_min_files` data files reads them as they are listed too,
//! when that option is not 0.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::{LogicalPlan, TableScan};
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;

use super::IcebergTableSource;

/// The logical extensions that only read: a plan with any other may write, or run a command.
const READ_ONLY_EXTENSIONS: &[&str] = &[
    "ExplicitRepartition",
    "MonotonicId",
    "Range",
    "RemoteCheckpointRelation",
    "RequiredSort",
    "SchemaPivot",
    "ShowString",
    "SortWithinPartitions",
    "SparkPartitionId",
];

/// The session option of the fewest data files for which a scan of a read-only query of several
/// scans reads its files as they are listed.
const LISTED_JOIN_SCAN_OPTION: &str = "optimizer.listed_join_scan_min_files";

/// The fewest data files of a scan's snapshot for which a scan of a read-only query of several
/// scans reads its files as they are listed (`lakeserve.optimizer.listed_join_scan_min_files`);
/// 0 if none does.
fn listed_join_scan_min_files(options: &ConfigOptions) -> u64 {
    options
        .extensions
        .iter()
        .filter(|(prefix, _)| *prefix == "lakeserve")
        .flat_map(|(_, extension)| extension.entries())
        .find(|entry| {
            entry.key.strip_prefix("lakeserve.").unwrap_or(&entry.key) == LISTED_JOIN_SCAN_OPTION
        })
        .and_then(|entry| entry.value?.parse().ok())
        .unwrap_or(0)
}

#[derive(Debug)]
pub struct IcebergFileBindingRewriter;

#[async_trait]
impl LogicalRewriter for IcebergFileBindingRewriter {
    fn name(&self) -> &str {
        "iceberg_file_binding"
    }

    async fn rewrite(
        &self,
        plan: LogicalPlan,
        session: &dyn Session,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut scans = 0usize;
        let mut writes = false;
        plan.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::TableScan(_) => scans += 1,
                LogicalPlan::Dml(_) | LogicalPlan::Copy(_) => writes = true,
                LogicalPlan::Extension(extension) => {
                    writes |= !READ_ONLY_EXTENSIONS.contains(&extension.node.name())
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if scans <= 1 && !writes {
            return Ok(Transformed::no(plan));
        }
        // Read past the plans of one scan: finding an option by its key lists them all.
        let min_files = listed_join_scan_min_files(session.config_options());
        plan.transform_up_with_subqueries(|node| {
            let LogicalPlan::TableScan(scan) = node else {
                return Ok(Transformed::no(node));
            };
            let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() else {
                return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
            };
            if source.scan().plans_files() {
                return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
            }
            if min_files > 0
                && !writes
                && source
                    .scan()
                    .data_files()
                    .is_some_and(|files| files >= min_files)
            {
                return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
            }
            Ok(Transformed::yes(LogicalPlan::TableScan(TableScan {
                source: Arc::new(source.with_planned_files()),
                ..scan
            })))
        })
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::{config_namespace, extensions_options};
    use datafusion::config::ConfigExtension;

    use super::*;

    config_namespace! {
        pub struct TestOptimizer {
            pub listed_join_scan_min_files: u64, default = 0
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

    #[test]
    fn listed_join_scans_follow_the_session_option() {
        // Without Lakeserve's options, no scan of a join is listed.
        assert_eq!(listed_join_scan_min_files(&ConfigOptions::default()), 0);
        let mut options = ConfigOptions::default();
        options.extensions.insert(TestLakeserve::default());
        assert_eq!(listed_join_scan_min_files(&options), 0);
        options
            .set("lakeserve.optimizer.listed_join_scan_min_files", "16")
            .unwrap();
        assert_eq!(listed_join_scan_min_files(&options), 16);
    }
}
