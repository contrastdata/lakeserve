#![expect(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::{AppConfig, CatalogCacheConfig, CatalogType, MaintenanceConfig};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseExecutionContext,
    LakehouseFormat, LakehouseOperation, ScanAuthority,
};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_iceberg::commit_observer::CommitObservers;
use lakeserve_iceberg::datasource::scan::IcebergFileScanTask;
use lakeserve_iceberg::live_files::LiveTable;
use lakeserve_iceberg::spec::delete_index::MatchedDeletes;
use lakeserve_iceberg::spec::manifest::{DataContentType, DataFile, DataFileFormat};
use lakeserve_iceberg::spec::snapshots::{
    MAIN_BRANCH, Operation, Snapshot, SnapshotReference, SnapshotRetention, Summary,
};
use lakeserve_iceberg::spec::{FormatVersion, TableMetadata};
use lakeserve_ingest::{Pressure, TableId};
use lakeserve_session::error::SessionResult;
use lakeserve_session::runtime::ServerResources;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_session::session_manager::SessionManager;
use serde_json::Value;
use tempfile::TempDir;
use tokio::runtime::Handle;
use url::Url;
use uuid::Uuid;

use super::policy::{Action, Debt, PolicyConfig, assess};
use super::{ENABLED_PROPERTY, MaintenanceHooks, MaintenanceService, RunningMaintenance, Scope};
use crate::http::run_sql;
use crate::server::SparkConnectServer;
use crate::session_manager::create_spark_session_manager;
use crate::testing::init_test_telemetry;

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

fn synthetic_live(
    tasks: Vec<IcebergFileScanTask>,
    snapshots: Vec<Snapshot>,
    properties: HashMap<String, String>,
) -> LiveTable {
    let current_snapshot_id = snapshots.last().map(|s| s.snapshot_id);
    let mut refs = HashMap::new();
    if let Some(id) = current_snapshot_id {
        refs.insert(
            MAIN_BRANCH.to_string(),
            SnapshotReference {
                snapshot_id: id,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            },
        );
    }
    let metadata = TableMetadata {
        format_version: FormatVersion::V2,
        table_uuid: Some(Uuid::new_v4()),
        location: "file:///tmp/t".to_string(),
        last_sequence_number: snapshots.len() as i64,
        last_updated_ms: 0,
        last_column_id: 1,
        current_schema_id: 0,
        schemas: vec![],
        default_spec_id: 0,
        partition_specs: vec![],
        last_partition_id: 0,
        properties,
        current_snapshot_id,
        snapshots,
        snapshot_log: vec![],
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs,
        statistics: vec![],
        partition_statistics: vec![],
        encryption_keys: vec![],
        next_row_id: Some(0),
    };
    let delete_files = tasks.iter().map(|t| t.delete_files() as u64).sum();
    LiveTable {
        name: vec!["local".into(), "default".into(), "t".into()],
        path: "file:///tmp/t".into(),
        table_url: Url::parse("file:///tmp/t/").unwrap(),
        table_properties: vec![],
        lakehouse_table: LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("local".into()),
            vec!["local".into(), "default".into(), "t".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("file:///tmp/t".into()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        ),
        metadata_location: "file:///tmp/t/metadata/v1.metadata.json".into(),
        metadata: Arc::new(metadata),
        scan: None,
        tasks,
        delete_files,
        manifests: 1,
        manifest_bytes: 1024,
    }
}

fn file_task(path: &str, bytes: u64, records: u64) -> IcebergFileScanTask {
    IcebergFileScanTask {
        data_file: Arc::new(DataFile {
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: records,
            file_size_in_bytes: bytes,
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
        }),
        data_sequence_number: 1,
        deletes: MatchedDeletes::default(),
        residual: vec![],
    }
}

fn snapshot(id: i64, parent: Option<i64>, timestamp_ms: i64) -> Snapshot {
    Snapshot {
        snapshot_id: id,
        parent_snapshot_id: parent,
        sequence_number: id,
        timestamp_ms,
        manifest_list: format!("file:///tmp/t/metadata/snap-{id}.avro"),
        summary: Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        },
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
        key_id: None,
        manifests: None,
    }
}

#[test]
fn scope_defaults_on_for_local_and_opt_in_for_other_catalogs() {
    let scope = Scope::new(vec![("local".into(), true), ("rest".into(), false)]);
    let empty = HashMap::new();
    let on = HashMap::from([(ENABLED_PROPERTY.into(), "true".into())]);
    let off = HashMap::from([(ENABLED_PROPERTY.into(), "false".into())]);

    assert!(scope.table_enabled("local", &empty));
    assert!(!scope.table_enabled("local", &off));
    assert!(scope.table_enabled("local", &on));
    assert!(!scope.table_enabled("rest", &empty));
    assert!(scope.table_enabled("rest", &on));
    assert!(!scope.table_enabled("unknown", &on));
}

#[test]
fn policy_compacts_l0_files_and_classifies_pressure() {
    let cfg = PolicyConfig {
        snapshot_max_age: Duration::from_secs(3600),
        max_snapshots: 500,
    };
    let tasks: Vec<_> = (0..40)
        .map(|i| file_task(&format!("f{i}.parquet"), 1024, 10))
        .collect();
    let live = synthetic_live(tasks, vec![snapshot(1, None, 1_000_000)], HashMap::new());
    let assessed = assess(&live, &cfg, 1_000_000);
    assert_eq!(assessed.debt.l0_files, 40);
    assert_eq!(assessed.pressure, Pressure::None);
    match assessed.action {
        Some(Action::Rewrite(r)) => {
            assert_eq!(r.kind, "compact_l0");
            assert_eq!(r.tasks.len(), 40);
            assert!(!r.sort);
        }
        _ => unreachable!("expected L0 rewrite"),
    }

    // 300 L0 files puts the table under hard pressure; 1100 under stop pressure.
    let hard_tasks: Vec<_> = (0..300)
        .map(|i| file_task(&format!("f{i}.parquet"), 1024, 10))
        .collect();
    let hard = assess(
        &synthetic_live(
            hard_tasks,
            vec![snapshot(1, None, 1_000_000)],
            HashMap::new(),
        ),
        &cfg,
        1_000_000,
    );
    assert_eq!(hard.pressure, Pressure::Hard);

    let stop_tasks: Vec<_> = (0..1100)
        .map(|i| file_task(&format!("f{i}.parquet"), 1024, 10))
        .collect();
    let stop = assess(
        &synthetic_live(
            stop_tasks,
            vec![snapshot(1, None, 1_000_000)],
            HashMap::new(),
        ),
        &cfg,
        1_000_000,
    );
    assert_eq!(stop.pressure, Pressure::Stop);
}

#[test]
fn policy_respects_gc_disabled_and_expires_old_snapshots() {
    let cfg = PolicyConfig {
        snapshot_max_age: Duration::from_secs(60),
        max_snapshots: 50,
    };
    let snaps = vec![
        snapshot(1, None, 1_000),
        snapshot(2, Some(1), 2_000),
        snapshot(3, Some(2), 1_000_000),
    ];

    let mut gc_off = HashMap::new();
    gc_off.insert("gc.enabled".into(), "false".into());
    let disabled = assess(
        &synthetic_live(vec![], snaps.clone(), gc_off),
        &cfg,
        1_000_000,
    );
    assert!(disabled.action.is_none());

    let enabled = assess(
        &synthetic_live(vec![], snaps, HashMap::new()),
        &cfg,
        1_000_000,
    );
    assert!(matches!(
        enabled.action,
        Some(Action::ExpireSnapshots { retain_last: 1, .. })
    ));
}

async fn setup_local_server(
    maintenance_cfg: MaintenanceConfig,
) -> (
    TempDir,
    ActorSystem,
    SessionManager,
    Arc<SparkConnectServer>,
    Arc<MaintenanceService>,
    Arc<RunningMaintenance>,
) {
    let dir = TempDir::new().unwrap();
    let warehouse = dir.path().join("warehouse");
    std::fs::create_dir_all(warehouse.join("default")).unwrap();

    let mut config = AppConfig::load(None).unwrap();
    config.catalog.default_catalog = Some("local".to_string());
    config.catalog.list = vec![CatalogType::IcebergLocal {
        name: "local".to_string(),
        warehouse: warehouse.to_string_lossy().into_owned(),
        cache: CatalogCacheConfig::default(),
    }];
    config.maintenance = maintenance_cfg;
    let config = Arc::new(config);
    init_test_telemetry(&config).unwrap();

    let commit_observers = Arc::new(CommitObservers::default());
    let resources = ServerResources {
        commit_observers: Arc::clone(&commit_observers),
        ..Default::default()
    };
    let mut system = ActorSystem::new();
    let sessions = create_spark_session_manager(
        Arc::clone(&config),
        RuntimeHandle::new(Handle::current(), Handle::current()),
        resources,
        Box::new(LocalJobs),
        &mut system,
    )
    .unwrap();
    let server = Arc::new(SparkConnectServer::new(
        sessions.clone(),
        Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        Arc::default(),
    ));
    let running = Arc::new(RunningMaintenance::default());
    let hooks = MaintenanceHooks {
        running: Arc::clone(&running),
    };
    let service = MaintenanceService::start(
        &config.maintenance,
        &config.catalog,
        sessions.clone(),
        &commit_observers,
        &hooks,
    )
    .unwrap();
    server.set_maintenance(Arc::clone(&service));
    (dir, system, sessions, server, service, running)
}

async fn sql(server: &SparkConnectServer, statement: &str) -> Vec<Vec<Value>> {
    run_sql(server, "test-session", statement.to_string(), None)
        .await
        .unwrap()
        .rows
}

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pred()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacts_small_files_expires_snapshots_and_serves_http_status() {
    let cfg = MaintenanceConfig {
        enabled: true,
        catalogs: vec![],
        max_concurrent_jobs: 2,
        snapshot_max_age_secs: 1,
        max_snapshots: 2,
        shutdown_grace_secs: 5,
    };
    let (_dir, mut system, sessions, server, service, running) = setup_local_server(cfg).await;

    // Create two tables: one maintained (small target so 4 inserts trigger L0 compaction) and one
    // opted out via `lakeserve.maintenance.enabled = 'false'`.
    sql(
        &server,
        "CREATE TABLE local.default.events (id BIGINT, v STRING) USING iceberg \
         TBLPROPERTIES ('write.target-file-size-bytes' = '2048')",
    )
    .await;
    sql(
        &server,
        "CREATE TABLE local.default.opted_out (id BIGINT) USING iceberg \
         TBLPROPERTIES ('write.target-file-size-bytes' = '2048', 'lakeserve.maintenance.enabled' = 'false')",
    )
    .await;

    for i in 0..4 {
        sql(
            &server,
            &format!(
                "INSERT INTO local.default.events VALUES ({i}, 'payload-{i}-xxxxxxxxxxxxxxxxxxxx')"
            ),
        )
        .await;
        sql(
            &server,
            &format!("INSERT INTO local.default.opted_out VALUES ({i})"),
        )
        .await;
    }

    // Wait for automatic compaction to rewrite the small files of `events`.
    let compacted = wait_until(Duration::from_secs(15), || {
        service
            .counters()
            .into_iter()
            .any(|(name, _, val)| name == "rewrites" && val >= 1)
    })
    .await;
    assert!(
        compacted,
        "expected automatic rewrite: {:?}",
        service.status()
    );

    // Data integrity preserved after compaction.
    let rows = sql(
        &server,
        "SELECT COUNT(*), SUM(id) FROM local.default.events",
    )
    .await;
    assert_eq!(rows, vec![vec![Value::from("4"), Value::from("6")]]);

    // Wait past snapshot_max_age_secs=1 and trigger expiry check.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    service.wake_table(vec!["local".into(), "default".into(), "events".into()]);
    let expired = wait_until(Duration::from_secs(15), || {
        service
            .counters()
            .into_iter()
            .any(|(name, _, val)| name == "expired_snapshots" && val >= 1)
    })
    .await;
    assert!(expired, "expected snapshot expiry: {:?}", service.status());

    // Opted-out table is not tracked in maintenance status.
    let status = service.status();
    assert!(
        status
            .tables
            .iter()
            .any(|t| t.table == "local.default.events")
    );
    assert!(
        !status
            .tables
            .iter()
            .any(|t| t.table == "local.default.opted_out")
    );

    // HTTP endpoint returns valid JSON both when enabled and when disabled.
    let enabled_resp = super::http::get(Some(&service));
    let enabled_bytes = enabled_resp.into_body().collect().await.unwrap().to_bytes();
    let enabled_json: Value = serde_json::from_slice(&enabled_bytes).unwrap();
    assert_eq!(enabled_json["enabled"], Value::Bool(true));

    let disabled_resp = super::http::get(None);
    let disabled_bytes = disabled_resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    let disabled_json: Value = serde_json::from_slice(&disabled_bytes).unwrap();
    assert_eq!(disabled_json["enabled"], Value::Bool(false));

    // PublishGate strips ingest's trailing UUID segment when querying table pressure.
    {
        let mut state = service.shared.state.lock().unwrap();
        if let Some(entry) = state.tables.get_mut(&vec![
            "local".to_string(),
            "default".to_string(),
            "events".to_string(),
        ]) {
            entry.pressure = Pressure::Hard;
            entry.debt = Some(Debt {
                l0_files: 300,
                ..Debt::default()
            });
        }
    }
    let gate = running.gate();
    let with_uuid =
        TableId::new(["local", "default", "events", &Uuid::new_v4().to_string()]).unwrap();
    assert_eq!(gate.pressure(&with_uuid), Pressure::Hard);

    service.shutdown().await;
    sessions.shutdown().await.unwrap();
    system.join().await;
}
