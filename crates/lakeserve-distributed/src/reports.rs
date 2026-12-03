//! What the stages that workers run observe of the rows of their scans and joins, for the
//! coordinator's history of row counts (see `lakeserve_common_datafusion::history`).
//!
//! A worker's stage keys what it observes as the coordinator does: the coordinator sends the table
//! version of each file a stage scans with the stage, which the worker attaches to its scans. A
//! stage that ends, as the stage of a task or as the writer of an exchange, sends what it observed
//! to the coordinator, as lower bounds only if it did not run to its end.
//!
//! The coordinator waits for every worker that runs a stage before it keeps the stage's rows:
//! each worker reads its own share of the scans, and the rows of a key are the sum of the
//! workers' shares. Workers that read the same files, as each does for a broadcast join's build
//! side, ran the same work, which counts once. What a query's stages did not all report by the
//! time it ends is kept as lower bounds.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::history::{CardinalityHistory, JoinKey, Observation, observe};
use lakeserve_common_datafusion::scan::ScanTable;
use lakeserve_mesh::proto::{FileTable, StageObservation, StageObservations, TableVersion};
use lakeserve_mesh::{Frame, FrameKind, Mux};

use crate::gather::GatherExec;

/// How long after a query ends the coordinator waits for the reports of its last stages.
const LATE_REPORTS: Duration = Duration::from_secs(5);

/// The table versions of the files `plan` scans, which the worker that runs it attaches to its
/// scans.
pub(crate) fn file_tables(plan: &Arc<dyn ExecutionPlan>, reuse: bool) -> Vec<FileTable> {
    let mut tables = vec![];
    let _ = plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
        {
            for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                let table = file.extensions.get::<ScanTable>();
                if reuse || table.is_some() {
                    tables.push(FileTable {
                        location: file.object_meta.location.to_string(),
                        store: config.object_store_url.as_str().to_string(),
                        e_tag: if reuse {
                            file.object_meta.e_tag.clone()
                        } else {
                            None
                        },
                        version: if reuse {
                            file.object_meta.version.clone()
                        } else {
                            None
                        },
                        table: table.map(|table| TableVersion {
                            table: table.table.to_string(),
                            snapshot: table.snapshot,
                            rows: table.rows,
                        }),
                    });
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    tables.sort_by(|a, b| (&a.store, &a.location).cmp(&(&b.store, &b.location)));
    // Two scans can read different versions at the same location. Without a unique
    // identity the decoded scan must forgo reuse and observations for that file.
    tables
        .chunk_by(|a, b| a.store == b.store && a.location == b.location)
        .filter_map(|group| {
            let first = &group[0];
            group
                .iter()
                .all(|entry| entry == first)
                .then(|| first.clone())
        })
        .collect()
}

/// `plan` with the table version of each of its scans' files that `tables` names attached to it.
pub(crate) fn attach_file_tables(
    plan: Arc<dyn ExecutionPlan>,
    tables: &[FileTable],
) -> Result<Arc<dyn ExecutionPlan>> {
    if tables.is_empty() {
        return Ok(plan);
    }
    let tables: HashMap<_, _> = tables
        .iter()
        .map(|file| ((file.store.as_str(), file.location.as_str()), file))
        .collect();
    plan.transform_up(|node| {
        let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(Transformed::no(node));
        };
        let mut config = config.clone();
        let mut attached = false;
        for group in &mut config.file_groups {
            let statistics = group.file_statistics(None).cloned().map(Arc::new);
            let mut files = group.files().to_vec();
            for file in &mut files {
                if let Some(entry) = tables.get(&(
                    config.object_store_url.as_str(),
                    file.object_meta.location.as_ref(),
                )) {
                    if let Some(table) = &entry.table {
                        file.extensions.insert(ScanTable {
                            table: Arc::from(table.table.as_str()),
                            snapshot: table.snapshot,
                            rows: table.rows,
                        });
                    }
                    file.object_meta.e_tag.clone_from(&entry.e_tag);
                    file.object_meta.version.clone_from(&entry.version);
                    attached = true;
                }
            }
            let mut rebuilt = FileGroup::new(files);
            if let Some(statistics) = statistics {
                rebuilt = rebuilt.with_statistics(statistics);
            }
            *group = rebuilt;
        }
        if !attached {
            return Ok(Transformed::no(node));
        }
        Ok(Transformed::yes(
            DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
        ))
    })
    .map(|transformed| transformed.data)
}

/// Sends what `plan`, a stage of query `query_id` that produces `exchange` (0 for a task's own
/// stage), observed to the coordinator over `mux`; as lower bounds unless `complete`.
pub(crate) async fn report_stage(
    mux: &Mux,
    plan: &Arc<dyn ExecutionPlan>,
    query_id: &str,
    attempt: u32,
    exchange: u32,
    complete: bool,
) {
    let observations = lakeserve_memory::detached(|| observe(plan));
    if observations.is_empty() {
        return;
    }
    let report = StageObservations {
        query_id: query_id.to_string(),
        attempt,
        exchange,
        complete,
        observations: observations
            .into_iter()
            .map(|observation| StageObservation {
                key: observation.key.0,
                leaves: observation.leaves.iter().map(|leaf| leaf.0).collect(),
                rows: observation.rows,
                exact: observation.exact && complete,
                tables: observation
                    .tables
                    .into_iter()
                    .map(|table| TableVersion {
                        table: table.table.to_string(),
                        snapshot: table.snapshot,
                        rows: table.rows,
                    })
                    .collect(),
                files: observation.files,
            })
            .collect(),
    };
    if let Err(e) = mux
        .send(Frame::control(FrameKind::Observations, &report))
        .await
    {
        log::debug!("cannot report what a stage of query {query_id} observed: {e}");
    }
}

/// What the coordinator gathers of the reports of its queries' stages.
#[derive(Debug)]
pub(crate) struct Reports {
    history: Arc<CardinalityHistory>,
    queries: Mutex<HashMap<String, Expected>>,
}

/// The reports a query's stages are to send, and those they sent.
#[derive(Debug, Default)]
struct Expected {
    /// The workers that report, by the exchange their stage produces (0 for tasks' own stages).
    reporters: HashMap<u32, usize>,
    received: HashMap<u32, Vec<StageObservations>>,
}

/// What the reports of a stage observed of one key.
struct Merged {
    /// The most rows each share of files output.
    shares: HashMap<u64, u64>,
    exact: bool,
    tables: Vec<ScanTable>,
    leaves: Vec<JoinKey>,
}

impl Reports {
    pub(crate) fn new(history: Arc<CardinalityHistory>) -> Self {
        Self {
            history,
            queries: Mutex::default(),
        }
    }

    /// Expects the reports of the stages of the placed `plan`'s queries, that scan tables;
    /// returns what keeps the rest once the plan's stream ends.
    pub(crate) fn expect(self: &Arc<Self>, plan: &Arc<dyn ExecutionPlan>) -> ReportsEnd {
        let mut queries = HashMap::<String, Expected>::new();
        let _ = plan.apply(|node| {
            let Some(gather) = node.downcast_ref::<GatherExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let expected = queries.entry(gather.query().id.to_string()).or_default();
            for task in gather.tasks() {
                if !task.file_tables.is_empty() {
                    *expected.reporters.entry(0).or_default() += 1;
                }
                for producer in &task.producers {
                    if !producer.file_tables.is_empty() {
                        *expected.reporters.entry(producer.exchange).or_default() += 1;
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        let ids = queries.keys().cloned().collect();
        if let Ok(mut pending) = self.queries.lock() {
            pending.extend(queries);
        }
        ReportsEnd {
            reports: Arc::clone(self),
            queries: ids,
        }
    }

    /// Takes the report a worker sent, keeping a stage's rows once all its workers reported.
    pub(crate) fn receive(&self, report: StageObservations) {
        log::debug!(
            "stage {} of query {} reported {} observations",
            report.exchange,
            report.query_id,
            report.observations.len()
        );
        let Ok(mut queries) = self.queries.lock() else {
            return;
        };
        let Some(expected) = queries.get_mut(&report.query_id) else {
            // A report after its query ended: what it saw, as lower bounds.
            drop(queries);
            self.keep(vec![report], false);
            return;
        };
        let exchange = report.exchange;
        let received = expected.received.entry(exchange).or_default();
        received.push(report);
        if received.len() >= expected.reporters.get(&exchange).copied().unwrap_or(0) {
            let reports = expected.received.remove(&exchange).unwrap_or_default();
            expected.reporters.remove(&exchange);
            drop(queries);
            self.keep(reports, true);
        }
    }

    /// Keeps what the reports of one stage observed: the rows of a key summed over the workers
    /// that read different files, each such share once; exact if every report is and `all` of
    /// the stage's workers reported.
    fn keep(&self, reports: Vec<StageObservations>, all: bool) {
        let mut merged = HashMap::<u64, Merged>::new();
        for report in reports {
            for observation in report.observations {
                let Merged {
                    shares,
                    exact,
                    tables,
                    ..
                } = merged.entry(observation.key).or_insert_with(|| Merged {
                    shares: HashMap::new(),
                    exact: true,
                    tables: vec![],
                    leaves: observation.leaves.iter().copied().map(JoinKey).collect(),
                });
                let share = shares.entry(observation.files).or_default();
                *share = (*share).max(observation.rows);
                *exact &= observation.exact && report.complete;
                for table in observation.tables {
                    let table = ScanTable {
                        table: Arc::from(table.table.as_str()),
                        snapshot: table.snapshot,
                        rows: table.rows,
                    };
                    if !tables.contains(&table) {
                        tables.push(table);
                    }
                }
            }
        }
        let observations = merged
            .into_iter()
            .map(|(key, merged)| Observation {
                key: JoinKey(key),
                leaves: merged.leaves,
                rows: merged.shares.values().sum(),
                exact: merged.exact && all,
                tables: merged.tables,
                files: 0,
            })
            .collect::<Vec<_>>();
        let history = &self.history;
        lakeserve_memory::detached(|| history.record(observations));
    }

    /// Keeps what the stages of `query` reported that not all their workers did, as lower
    /// bounds, and forgets the query.
    fn end(&self, query: &str) {
        let Some(expected) = self
            .queries
            .lock()
            .ok()
            .and_then(|mut queries| queries.remove(query))
        else {
            return;
        };
        for (_, reports) in expected.received {
            self.keep(reports, false);
        }
    }
}

/// Keeps what a placed plan's stages reported, once its stream ends and their last reports had
/// time to arrive.
pub(crate) struct ReportsEnd {
    reports: Arc<Reports>,
    queries: Vec<String>,
}

impl Drop for ReportsEnd {
    fn drop(&mut self) {
        let (reports, queries) = (Arc::clone(&self.reports), std::mem::take(&mut self.queries));
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            for query in &queries {
                reports.end(query);
            }
            return;
        };
        runtime.spawn(async move {
            tokio::time::sleep(LATE_REPORTS).await;
            for query in &queries {
                reports.end(query);
            }
        });
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_common_datafusion::history::{Feedback, HistoryOptions};

    use super::*;

    fn table() -> TableVersion {
        TableVersion {
            table: "t".to_string(),
            snapshot: 1,
            rows: Some(100),
        }
    }

    fn report(exchange: u32, key: u64, rows: u64, files: u64) -> StageObservations {
        StageObservations {
            query_id: "q".to_string(),
            attempt: 0,
            exchange,
            complete: true,
            observations: vec![StageObservation {
                key,
                leaves: vec![key],
                rows,
                exact: true,
                tables: vec![table()],
                files,
            }],
        }
    }

    fn reports() -> Arc<Reports> {
        Arc::new(Reports::new(Arc::new(CardinalityHistory::new(
            HistoryOptions {
                size_limit: 1 << 20,
                max_drift: 0.2,
                switch_margin: 2.0,
                join_reorder: true,
                validate_plans: false,
            },
        ))))
    }

    fn current() -> Vec<ScanTable> {
        vec![ScanTable {
            table: Arc::from("t"),
            snapshot: 1,
            rows: Some(100),
        }]
    }

    #[test]
    fn a_worker_receives_only_unambiguous_object_identities() {
        use datafusion::datasource::listing::PartitionedFile;

        use crate::test::parquet_scan_of;

        let mut files = crate::test::files(&["a", "a", "b", "b"]);
        files[2].object_meta.version = Some("1".into());
        files[3].object_meta.version = Some("2".into());
        let stage = parquet_scan_of(files, None);
        let identities = file_tables(&stage, true);
        assert_eq!(identities.len(), 1);
        let decoded = parquet_scan_of(
            vec![
                PartitionedFile::new("a", 1000),
                PartitionedFile::new("b", 1000),
            ],
            None,
        );
        let attached = attach_file_tables(decoded, &identities).unwrap();
        let (scan, _) = lakeserve_common_datafusion::scan::parquet_scan(&attached).unwrap();
        let files = scan.file_groups[0].files();
        assert_eq!(files[0].object_meta.e_tag.as_deref(), Some("etag-a"));
        assert_eq!(files[1].object_meta.e_tag, None);
        assert_eq!(files[1].object_meta.version, None);
    }

    #[test]
    fn workers_shares_sum_and_replicated_work_counts_once() {
        let reports = reports();
        reports.queries.lock().unwrap().insert(
            "q".to_string(),
            Expected {
                reporters: HashMap::from([(3, 3)]),
                received: HashMap::new(),
            },
        );
        // Two workers read different files of the scan, a third the same as the first.
        reports.receive(report(3, 7, 40, 1));
        reports.receive(report(3, 7, 60, 2));
        assert_eq!(reports.history.lookup(JoinKey(7), &current()), None);
        reports.receive(report(3, 7, 40, 1));
        assert_eq!(
            reports.history.lookup(JoinKey(7), &current()),
            Some(Feedback::Exact(100.0))
        );
    }

    /// A Parquet scan of `rows` rows of column `name`, whose values `values` gives, in a file
    /// of table `name` written to `dir`.
    fn scan_of_written(
        dir: &std::path::Path,
        name: &str,
        rows: i64,
        values: fn(i64) -> i64,
    ) -> Arc<dyn ExecutionPlan> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::parquet::arrow::ArrowWriter;

        let column: ArrayRef = Arc::new(Int64Array::from_iter_values((0..rows).map(values)));
        let batch = RecordBatch::try_from_iter([(name, column)]).unwrap();
        let path = dir.join(format!("{name}.parquet"));
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        let mut file = PartitionedFile::new(path.to_string_lossy().trim_start_matches('/'), size);
        file.extensions.insert(ScanTable {
            table: Arc::from(name),
            snapshot: 1,
            rows: Some(rows as u64),
        });
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(batch.schema())),
        )
        .with_file_group(FileGroup::new(vec![file]))
        .build();
        DataSourceExec::from_data_source(config)
    }

    #[tokio::test]
    async fn a_stage_s_join_whose_filter_reached_its_scan_observes_its_rows_exact() {
        use datafusion::common::JoinType;
        use datafusion::config::ConfigOptions;
        use datafusion::execution::TaskContext;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::physical_plan::joins::PartitionMode;

        use crate::proto::{
            RemoteExecutionCodec, decode_remote_physical_plan, encode_remote_physical_plan,
        };

        let dir = tempfile::tempdir().unwrap();
        // The 5 rows of `a` below 5 joined to the 2,000 of `k`, 20 of each of its 100 values.
        let below = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            lit(5i64),
        ));
        let build = Arc::new(
            FilterExec::try_new(below, scan_of_written(dir.path(), "a", 100, |i| i)).unwrap(),
        );
        let probe = scan_of_written(dir.path(), "k", 2_000, |i| i % 100);
        let join =
            crate::test::hash_join(build, probe, JoinType::Inner, PartitionMode::CollectLeft)
                .build_exec()
                .unwrap();
        let mut config = ConfigOptions::new();
        config.execution.parquet.pushdown_filters = true;
        let planned = FilterPushdown::new_post_optimization()
            .optimize(join, &config)
            .unwrap();
        // Sent to a worker as a stage: the join and the scan decode with one filter.
        let tables = file_tables(&planned, false);
        let encoded = encode_remote_physical_plan(&RemoteExecutionCodec, planned).unwrap();
        let ctx = Arc::new(TaskContext::default());
        let decoded = decode_remote_physical_plan(&ctx, &RemoteExecutionCodec, &encoded).unwrap();
        let stage = attach_file_tables(decoded, &tables).unwrap();
        assert_eq!(stage.dynamic_expressions_produced().len(), 1);
        datafusion::physical_plan::collect(Arc::clone(&stage), ctx)
            .await
            .unwrap();
        let mut observations = observe(&stage)
            .into_iter()
            .map(|o| (o.rows, o.exact))
            .collect::<Vec<_>>();
        observations.sort_unstable();
        // The filter reduced the scan, read only below the join; the join's rows are exact.
        assert_eq!(observations, vec![(5, true), (100, false), (100, true)]);
    }

    #[test]
    fn what_not_all_workers_reported_is_a_lower_bound() {
        let reports = reports();
        reports.queries.lock().unwrap().insert(
            "q".to_string(),
            Expected {
                reporters: HashMap::from([(0, 2)]),
                received: HashMap::new(),
            },
        );
        reports.receive(report(0, 9, 30, 1));
        reports.end("q");
        assert_eq!(
            reports.history.lookup(JoinKey(9), &current()),
            Some(Feedback::AtLeast(30.0))
        );
    }
}
