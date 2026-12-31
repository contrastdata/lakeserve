#![expect(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Once};
use std::time::{Duration, SystemTime};

use http_body_util::BodyExt;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::{AppConfig, CatalogCacheConfig, CatalogType};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_iceberg::file_counts::FileCounts;
use lakeserve_maintenance::{
    InsertPressure, MAINTAINED_PROPERTY, Policy, PressureLevel, TableFileCounts, insert_pressure,
};
use lakeserve_maintenance_service::{
    Clock, MaintenanceOptions, MaintenanceService, ServiceStatus, SystemClock,
};
use lakeserve_session::error::SessionResult;
use lakeserve_session::runtime::ServerResources;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_session::session_manager::SessionManager;
use lakeserve_spark_connect::http::run_sql;
use lakeserve_spark_connect::maintenance::{self, ServerSessions};
use lakeserve_spark_connect::server::SparkConnectServer;
use lakeserve_spark_connect::session_manager::create_spark_session_manager;
use lakeserve_telemetry::telemetry::init_telemetry;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use serde_json::Value;
use tempfile::TempDir;
use tokio::runtime::Handle;

/// Telemetry is set up once for the process, as a server does at start.
static TELEMETRY: Once = Once::new();

/// The longest the service may take to do what a test waits for.
const PATIENCE: Duration = Duration::from_secs(60);

async fn commit_gate(server: &Server) -> tokio::sync::OwnedMutexGuard<()> {
    table_gate(server, server.dir.path()).await
}

async fn table_gate(server: &Server, root: &std::path::Path) -> tokio::sync::OwnedMutexGuard<()> {
    let ctx = server
        .sessions
        .get_or_create_session_context("gate".into(), "test".into())
        .await
        .unwrap();
    let path = root.join("warehouse/default/t");
    let url = lakeserve_iceberg::lake_source::IcebergLakeSource::parse_table_url(vec![
        path.to_str().unwrap().into(),
    ])
    .await
    .unwrap();
    lakeserve_iceberg::operations::commit_retry::commit_turn(ctx.state().config(), url.as_str())
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repro_cancelled_stats_leaves_no_precommit_upload() {
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    let gate = commit_gate(&server).await;
    let service = server.service();
    let count = || {
        std::fs::read_dir(server.dir.path().join("warehouse/default/t/metadata"))
            .unwrap()
            .flatten()
            .filter(|item| item.path().extension().is_some_and(|e| e == "stats"))
            .count()
    };
    assert!(eventually(|| async { count() > 0 }).await);
    service.cancel_running();
    service.shutdown().await;
    drop(gate);
    assert!(!server.counts("t").await.statistics.present);
    assert_eq!(count(), 0);
}

async fn pending_expiry(
    server: &Server,
) -> (Arc<MaintenanceService>, tokio::sync::OwnedMutexGuard<()>) {
    server.sql("CREATE TABLE local.default.t (id INT) USING iceberg TBLPROPERTIES ('lakeserve.maintenance.max-snapshots'='1')").await;
    server.sql("INSERT INTO local.default.t VALUES(1)").await;
    server.sql("INSERT INTO local.default.t VALUES(2)").await;

    let ctx = server
        .sessions
        .get_or_create_session_context("gate".into(), "test".into())
        .await
        .unwrap();
    let path = server.dir.path().join("warehouse/default/t");
    let url = lakeserve_iceberg::lake_source::IcebergLakeSource::parse_table_url(vec![
        path.to_str().unwrap().into(),
    ])
    .await
    .unwrap();
    let gate = lakeserve_iceberg::operations::commit_retry::commit_turn(
        ctx.state().config(),
        url.as_str(),
    )
    .await
    .unwrap();
    let service = server.service();
    assert!(
        eventually(|| async {
            table_status(&service.status(), "t")
                .is_some_and(|s| s.running == Some("expire_snapshots"))
        })
        .await
    );
    (service, gate)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_distinguishes_age_but_cannot_delete_a_pending_publishers_file() {
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    let gate = commit_gate(&server).await;
    let second = Server::in_warehouse(false, 1024, Some(server.dir.path())).await;
    let mut insert = Box::pin(server.sql("INSERT INTO local.default.t VALUES (2)"));
    let before = server.stored_files("t");
    tokio::select! {
        _ = &mut insert => unreachable!("commit gate is held"),
        ready = eventually(|| async { server.stored_files("t").len() > before.len() }) => assert!(ready),
    }
    let pending = server
        .stored_files("t")
        .difference(&before)
        .next()
        .unwrap()
        .clone();
    let call = "CALL local.system.remove_orphan_files(table => 'default.t'";
    let orphan = Path::new(&pending).with_file_name("unpublished.parquet");
    std::fs::write(&orphan, b"orphan").unwrap();
    assert!(
        second
            .rows(&format!("{call}, dry_run => true)"))
            .await
            .is_empty()
    );
    backdate(&orphan);
    let listed = second.rows(&format!("{call}, dry_run => true)")).await;
    assert_eq!(
        listed
            .iter()
            .map(|path| local_path(path))
            .collect::<Vec<_>>(),
        [orphan.to_string_lossy()]
    );
    assert_eq!(second.rows(&format!("{call})")).await, listed);
    assert!(!orphan.exists());
    assert!(Path::new(&pending).is_file());
    drop(gate);
    insert.await;
    assert!(
        second
            .rows(&format!("{call}, dry_run => true)"))
            .await
            .is_empty()
    );
    assert_eq!(
        second.rows("SELECT sum(id) FROM local.default.t").await,
        ["3"]
    );
}

fn backdate(path: &Path) {
    std::fs::File::open(path)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(4 * 24 * 3600))
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_writer_handoff_discards_its_parquet_upload() {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions, collect};
    use lakeserve_common_datafusion::catalog::PublishDeadline;
    use lakeserve_iceberg::physical_plan::IcebergCommitExec;
    use lakeserve_iceberg::physical_plan::action_schema::{
        decode_actions_and_meta_from_batch, encode_add_data_files, encode_commit_meta,
        iceberg_action_schema,
    };
    use lakeserve_plan::resolver::PlanResolver;
    use lakeserve_sql_analyzer::parser::parse_one_statement;
    use lakeserve_sql_analyzer::statement::from_ast_statement;

    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    let before = server.stored_files("t");
    let ctx = server
        .sessions
        .get_or_create_session_context("handoff".into(), "test".into())
        .await
        .unwrap();
    let resolver = PlanResolver::new(&ctx, Arc::default());
    let statement = parse_one_statement("INSERT INTO local.default.t VALUES (2)").unwrap();
    let logical = resolver
        .resolve_named_plan(from_ast_statement(statement).unwrap())
        .await
        .unwrap();
    let mut plan = ctx
        .state()
        .create_physical_plan(&logical.plan)
        .await
        .unwrap();
    while !plan.is::<IcebergCommitExec>() {
        let children = plan.children();
        assert_eq!(children.len(), 1, "no commit beneath {}", plan.name());
        plan = Arc::clone(children[0]);
    }
    let commit = plan.downcast_ref::<IcebergCommitExec>().unwrap();
    let uploads = collect(Arc::clone(commit.input()), ctx.task_ctx())
        .await
        .unwrap();
    let stored = server.stored_files("t");
    let pending: Vec<_> = stored.difference(&before).collect();
    assert_eq!(pending.len(), 1);
    let reader = Server::in_warehouse(false, 1024, Some(server.dir.path())).await;
    assert!(
        reader
            .rows("CALL local.system.remove_orphan_files(table => 'default.t')")
            .await
            .is_empty()
    );
    assert!(Path::new(pending[0]).is_file());

    let mut expired = vec![];
    for batch in uploads {
        let (added, deleted, metas) = decode_actions_and_meta_from_batch(&batch).unwrap();
        assert!(deleted.is_empty());
        expired.push(encode_add_data_files(added).unwrap());
        for mut meta in metas {
            if let Some(deadline) = meta.publish_deadline {
                deadline.check().unwrap();
                meta.publish_deadline = Some(PublishDeadline::from_unix_millis(0));
            }
            expired.push(encode_commit_meta(meta).unwrap());
        }
    }
    let input =
        MemorySourceConfig::try_new_exec(&[expired], iceberg_action_schema().unwrap(), None)
            .unwrap();
    let replay = plan
        .replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .unwrap();
    let error = collect(replay, ctx.task_ctx()).await.unwrap_err();
    assert!(error.to_string().contains("publish deadline"), "{error}");
    assert!(eventually(|| async { server.stored_files("t") == before }).await);
    assert_eq!(reader.rows("SELECT id FROM local.default.t").await, ["1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_destructive_sweep_lists_without_the_lock_and_rechecks_head_briefly() {
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    let root = server.dir.path().join("warehouse");
    let orphan = root.join("default/t/data/unpublished.parquet");
    std::fs::write(&orphan, b"orphan").unwrap();
    backdate(&orphan);
    let table_lock_path = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".lakeserve-table-")
        })
        .unwrap();
    let table_lock = std::fs::File::open(table_lock_path).unwrap();
    table_lock.try_lock().unwrap();
    let warehouse_lock = std::fs::File::open(root.join(".lakeserve-warehouse.lock")).unwrap();
    let mut sweep =
        Box::pin(server.rows("CALL local.system.remove_orphan_files(table => 'default.t')"));
    tokio::select! {
        _ = &mut sweep => unreachable!("sweep completed without rechecking head under the table lock"),
        waiting = eventually(|| async {
            match warehouse_lock.try_lock() {
                Ok(()) => { warehouse_lock.unlock().unwrap(); false }
                Err(std::fs::TryLockError::WouldBlock) => true,
                Err(std::fs::TryLockError::Error(error)) => unreachable!("{error}"),
            }
        }) => assert!(waiting, "sweep never reached its brief head-recheck lock"),
    }
    // Listing already finished before the sweep waited on the table lock, so a file created now
    // was not in the candidate set, whereas the previously listed orphan is deleted after the
    // brief head recheck completes.
    let later = orphan.with_file_name("added-while-locked.parquet");
    std::fs::write(&later, b"later").unwrap();
    backdate(&later);
    drop(table_lock);
    let removed = sweep.await;
    assert_eq!(
        removed
            .iter()
            .map(|path| local_path(path))
            .collect::<Vec<_>>(),
        [orphan.to_string_lossy()]
    );
    assert!(!orphan.exists());
    assert!(later.exists());
    assert_eq!(server.rows("SELECT id FROM local.default.t").await, ["1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_destructive_sweep_enforces_the_minimum_age_and_defaults_to_three_days() {
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    let young_orphan = server
        .dir
        .path()
        .join("warehouse/default/t/data/young-unpublished.parquet");
    let old_orphan = server
        .dir
        .path()
        .join("warehouse/default/t/data/old-unpublished.parquet");
    let now = SystemTime::now();
    std::fs::File::create(&young_orphan)
        .unwrap()
        .set_modified(now - Duration::from_secs(60 * 3600))
        .unwrap();
    std::fs::File::create(&old_orphan)
        .unwrap()
        .set_modified(now - Duration::from_secs(80 * 3600))
        .unwrap();
    let cutoff = |hours: u64| {
        let epoch_seconds = (now - Duration::from_secs(hours * 3600))
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        datafusion::arrow::temporal_conversions::timestamp_s_to_datetime(epoch_seconds as i64)
            .unwrap()
            .to_string()
    };
    let call = "CALL local.system.remove_orphan_files(table => 'default.t'";
    for unsafe_cutoff in [
        "2100-01-01 00:00:00".to_string(),
        cutoff(24),
        cutoff(47),
        cutoff(71),
    ] {
        let error = run_sql(
            &server.server,
            "unsafe-cutoff",
            format!("{call}, older_than => TIMESTAMP '{unsafe_cutoff}')"),
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("older_than"), "{error}");
        assert!(young_orphan.is_file());
        assert!(old_orphan.is_file());
    }
    let removed = server.rows(&format!("{call})")).await;
    assert_eq!(
        removed
            .iter()
            .map(|path| local_path(path))
            .collect::<Vec<_>>(),
        [old_orphan.to_string_lossy()]
    );
    assert!(!old_orphan.exists());
    assert!(young_orphan.is_file());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_destructive_sweep_keeps_every_file_if_a_historical_manifest_list_is_unreadable() {
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    let lists = server
        .rows("SELECT manifest_list FROM local.default.t.snapshots")
        .await;
    assert_eq!(lists.len(), 1);
    server.sql("INSERT INTO local.default.t VALUES (2)").await;
    let orphan = server
        .dir
        .path()
        .join("warehouse/default/t/data/unpublished.parquet");
    std::fs::write(&orphan, b"orphan").unwrap();
    backdate(&orphan);
    let historical = local_path(&lists[0]);
    let saved = server.dir.path().join("saved-manifest-list.avro");
    std::fs::rename(&historical, &saved).unwrap();
    let before = server.stored_files("t");
    let fresh = Server::in_warehouse(false, 1024, Some(server.dir.path())).await;
    let call = "CALL local.system.remove_orphan_files(table => 'default.t')";
    let error = run_sql(&fresh.server, "corrupt", call.into(), None)
        .await
        .err()
        .unwrap();
    let missing = std::fs::File::open(&historical).unwrap_err().to_string();
    assert!(error.to_string().contains(&missing), "{error}");
    assert_eq!(server.stored_files("t"), before);
    std::fs::rename(saved, &historical).unwrap();
    let removed = fresh.rows(call).await;
    assert_eq!(
        removed
            .iter()
            .map(|path| local_path(path))
            .collect::<Vec<_>>(),
        [orphan.to_string_lossy()]
    );
    assert!(!orphan.exists());
    assert_eq!(
        fresh
            .rows("SELECT id FROM local.default.t ORDER BY id")
            .await,
        ["1", "2"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_compaction_leaves_only_its_unpublished_output_on_the_orphan_list() {
    sweep_after_kill(
        "a_killed_compaction_leaves_only_its_unpublished_output_on_the_orphan_list",
        "CALL local.system.rewrite_data_files(table => 'default.t', options => map('rewrite-all', 'true'))",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_insert_leaves_only_its_unpublished_output_on_the_orphan_list() {
    sweep_after_kill(
        "a_killed_insert_leaves_only_its_unpublished_output_on_the_orphan_list",
        "INSERT INTO local.default.t VALUES (3)",
    )
    .await;
}

async fn sweep_after_kill(test_name: &str, write: &str) {
    const CHILD: &str = "LAKESERVE_TEST_KILLED_WRITER_WAREHOUSE";
    if let Some(path) = std::env::var_os(CHILD) {
        let root = std::path::Path::new(&path);
        let server = Server::in_warehouse(false, 1024, Some(root)).await;
        let _gate = table_gate(&server, root).await;
        server.sql(write).await;
        unreachable!("commit gate is held");
    }
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    server.sql("INSERT INTO local.default.t VALUES (2)").await;
    let before = server.stored_files("t");
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name])
        .env(CHILD, server.dir.path())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    assert!(eventually(|| async { server.stored_files("t").len() > before.len() }).await);
    child.kill().await.unwrap();
    let fresh = Server::in_warehouse(false, 1024, Some(server.dir.path())).await;
    let orphans: BTreeSet<_> = server
        .stored_files("t")
        .difference(&before)
        .cloned()
        .collect();
    assert!(!orphans.is_empty());
    for path in &orphans {
        backdate(Path::new(path));
    }
    let call = "CALL local.system.remove_orphan_files(table => 'default.t'";
    let listed = fresh.rows(&format!("{call}, dry_run => true)")).await;
    assert_eq!(
        listed
            .iter()
            .map(|p| local_path(p))
            .collect::<BTreeSet<_>>(),
        orphans
    );
    assert!(orphans.iter().all(|p| Path::new(p).is_file()));
    let removed = fresh.rows(&format!("{call})")).await;
    assert_eq!(removed, listed);
    assert_eq!(server.stored_files("t"), before);
    assert_eq!(
        fresh
            .rows("SELECT id FROM local.default.t ORDER BY id")
            .await,
        ["1", "2"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orphan_candidates_with_a_matching_path_use_sparks_prefix_rules() {
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.t USING iceberg AS SELECT 1 AS id")
        .await;
    server
        .sql("CALL local.system.compute_table_stats(table => 'default.t')")
        .await;
    let directory = server.dir.path().join("warehouse/default/t/metadata");
    let version = std::fs::read_to_string(directory.join("version-hint.text")).unwrap();
    let file = directory.join(format!("v{}.metadata.json", version.trim()));
    let mut meta: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    let statistics = meta["statistics"][0]["statistics-path"]
        .as_str()
        .unwrap()
        .to_owned();
    meta["statistics"][0]["statistics-path"] =
        Value::String(statistics.replacen("file://", "legacy://old-bucket", 1));
    std::fs::write(&file, serde_json::to_vec(&meta).unwrap()).unwrap();
    let fresh = Server::in_warehouse(false, 1024, Some(server.dir.path())).await;
    let call = "CALL local.system.remove_orphan_files(table => 'default.t', location => 'metadata/', older_than => TIMESTAMP '2100-01-01 00:00:00', dry_run => true";
    let error = run_sql(&fresh.server, "prefix-error", format!("{call})"), None)
        .await
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("Conflicting scheme or authority"),
        "{error}"
    );
    assert!(
        fresh
            .rows(&format!("{call}, prefix_mismatch_mode => 'IGNORE')"))
            .await
            .is_empty()
    );
    assert_eq!(
        fresh
            .rows(&format!("{call}, prefix_mismatch_mode => 'DELETE')"))
            .await,
        [statistics]
    );
    assert!(fresh.rows(&format!("{call}, equal_schemes => map('legacy,legacy2', 'file'), equal_authorities => map('old-bucket', ''))")).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orphan_detection_accepts_a_tables_separate_data_directory() {
    let server = Server::new(false).await;
    let data = server.dir.path().join("objects");
    let data = data.to_str().unwrap();
    server.sql(&format!("CREATE TABLE local.default.t (id INT) USING iceberg TBLPROPERTIES ('write.data.path' = '{data}')")).await;
    server.sql("INSERT INTO local.default.t VALUES (1)").await;
    let orphan = std::path::Path::new(data).join("unpublished.parquet");
    std::fs::write(&orphan, b"unpublished").unwrap();
    let listed = server.rows(&format!("CALL local.system.remove_orphan_files(table => 'default.t', location => '{data}', older_than => TIMESTAMP '2100-01-01 00:00:00', dry_run => true)")).await;
    assert_eq!(
        listed.iter().map(|p| local_path(p)).collect::<Vec<_>>(),
        [orphan.to_string_lossy()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_flight_expiry_skips_an_opted_out_table() {
    let first = Server::new(true).await;
    let second = Server::in_warehouse(true, 1024, Some(first.dir.path())).await;
    let (service, gate) = pending_expiry(&first).await;
    second.sql("ALTER TABLE local.default.t SET TBLPROPERTIES ('lakeserve.maintenance.enabled'='false')").await;
    drop(gate);
    assert!(eventually(|| async { table_status(&service.status(), "t").is_none() }).await);
    service.shutdown().await;
    assert_eq!(first.counts("t").await.snapshots.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_flight_expiry_skips_a_replacement_table() {
    let first = Server::new(true).await;
    let second = Server::in_warehouse(true, 1024, Some(first.dir.path())).await;
    second
        .sql("CREATE TABLE local.default.t (id INT) USING iceberg")
        .await;
    second.sql("INSERT INTO local.default.t VALUES(10)").await;
    second.sql("INSERT INTO local.default.t VALUES(20)").await;
    let replacement = second.counts("t").await;
    let table_path = first.dir.path().join("warehouse/default/t");
    let archive = first.dir.path().join("archive");
    std::fs::rename(&table_path, &archive).unwrap();
    let (service, gate) = pending_expiry(&first).await;
    second.sql("DROP TABLE local.default.t").await;
    std::fs::rename(&archive, &table_path).unwrap();
    drop(gate);
    assert!(
        eventually(|| async {
            table_status(&service.status(), "t")
                .is_some_and(|s| s.snapshot_id == replacement.snapshot_id)
        })
        .await
    );
    service.shutdown().await;
    assert_eq!(first.counts("t").await.snapshots.len(), 2);
}

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// A server whose catalog `local` marks its new tables as maintained, as `lakeserve start`
/// sets it up, and which keeps statistics on write if `statistics_on_write`.
struct Server {
    dir: TempDir,
    system: ActorSystem,
    sessions: SessionManager,
    server: Arc<SparkConnectServer>,
}

impl Server {
    async fn new(statistics_on_write: bool) -> Self {
        Self::with_limit(statistics_on_write, 1024).await
    }

    async fn with_limit(statistics_on_write: bool, max_sessions: usize) -> Self {
        Self::in_warehouse(statistics_on_write, max_sessions, None).await
    }
    async fn in_warehouse(
        statistics_on_write: bool,
        max_sessions: usize,
        path: Option<&std::path::Path>,
    ) -> Self {
        let dir = TempDir::new().unwrap();
        let warehouse = path.unwrap_or(dir.path()).join("warehouse");
        std::fs::create_dir_all(warehouse.join("default")).unwrap();
        let mut config = AppConfig::load(None).unwrap();
        config.spark.max_sessions = max_sessions;
        config.catalog.default_catalog = Some("local".to_string());
        config.catalog.list = vec![CatalogType::IcebergLocal {
            name: "local".to_string(),
            warehouse: warehouse.to_string_lossy().into_owned(),
            table_defaults: BTreeMap::from([(MAINTAINED_PROPERTY.to_string(), "true".to_string())]),
            cache: CatalogCacheConfig::default(),
        }];
        let config = Arc::new(config);
        TELEMETRY.call_once(|| init_telemetry(&config.telemetry, &config.catalog.system).unwrap());
        let resources = ServerResources {
            iceberg_cache: Arc::new(IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
                statistics_on_write,
                ..IcebergMetadataCacheOptions::default()
            })),
            ..Default::default()
        };
        let mut system = ActorSystem::new();
        let sessions = create_spark_session_manager(
            config,
            RuntimeHandle::new(Handle::current(), Handle::current()),
            resources,
            Box::new(LocalJobs),
            None,
            &mut system,
        )
        .unwrap();
        let server = Arc::new(SparkConnectServer::new(
            sessions.clone(),
            Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
            Arc::default(),
        ));
        Self {
            dir,
            system,
            sessions,
            server,
        }
    }

    /// A maintenance service of the catalog `local`, with counts of its own.
    fn service(&self) -> Arc<MaintenanceService> {
        let service = self.started(Duration::ZERO, Arc::new(SystemClock));
        service.wake();
        service
    }

    /// The same service as a server starts it, which first looks after `startup_delay`.
    fn started(&self, startup_delay: Duration, clock: Arc<dyn Clock>) -> Arc<MaintenanceService> {
        MaintenanceService::start(
            MaintenanceOptions {
                catalogs: vec!["local".to_string()],
                concurrency: 2,
                startup_delay,
                shutdown_grace: Duration::from_secs(5),
            },
            Arc::new(ServerSessions::new(self.sessions.clone())),
            Arc::new(FileCounts::new()),
            clock,
        )
    }

    async fn sql(&self, statement: &str) -> Vec<Vec<Value>> {
        run_sql(&self.server, "test-session", statement.to_string(), None)
            .await
            .unwrap_or_else(|error| unreachable!("{statement}: {error}"))
            .rows
    }

    /// The rows of `sql` as text, one string a row.
    async fn rows(&self, statement: &str) -> Vec<String> {
        self.sql(statement)
            .await
            .into_iter()
            .map(|row| {
                row.iter()
                    .map(|value| match value {
                        Value::String(text) => text.clone(),
                        other => other.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect()
    }

    /// The data files of `local.default.<table>`.
    async fn data_files(&self, table: &str) -> Vec<String> {
        let mut files = self
            .rows(&format!(
                "SELECT file_path FROM local.default.{table}.files WHERE content = 0"
            ))
            .await;
        files.sort();
        files
    }

    /// The counts of `local.default.<table>`, read afresh.
    async fn counts(&self, table: &str) -> Arc<TableFileCounts> {
        let ctx = self
            .sessions
            .get_or_create_session_context("counts".to_string(), "test".to_string())
            .await
            .unwrap();
        FileCounts::new()
            .refresh(&ctx, &["local".into(), "default".into(), table.into()])
            .await
            .unwrap()
            .unwrap()
    }

    /// The Parquet files under the table's data directory.
    fn stored_files(&self, table: &str) -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        let mut pending = vec![
            self.dir
                .path()
                .join("warehouse/default")
                .join(table)
                .join("data"),
        ];
        while let Some(dir) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.extension().is_some_and(|ext| ext == "parquet") {
                    found.insert(path.canonicalize().unwrap().to_string_lossy().into_owned());
                }
            }
        }
        found
    }

    /// Checks that the table's data directory holds exactly the data files its current snapshot
    /// names, once the deletes of failed writes have settled. Every older snapshot is expired
    /// first, which deletes the files that compactions replaced but leaves any file that no
    /// snapshot named, such as one an interrupted compaction left behind.
    async fn no_stray_files(&self, table: &str) {
        self.sql(&format!(
            "CALL local.system.expire_snapshots(table => 'default.{table}', \
             older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1)"
        ))
        .await;
        let referenced: BTreeSet<String> = self
            .data_files(table)
            .await
            .into_iter()
            .map(|path| local_path(&path))
            .collect();
        let settled = eventually(|| async { self.stored_files(table) == referenced }).await;
        assert!(
            settled,
            "stored {:?}, referenced {referenced:?}",
            self.stored_files(table)
        );
    }

    async fn stop(mut self) {
        self.sessions.shutdown().await.unwrap();
        self.system.join().await;
    }
}

fn local_path(uri: &str) -> String {
    let path = uri
        .trim_start_matches("file://")
        .trim_start_matches("file:");
    std::path::Path::new(path).canonicalize().map_or_else(
        |_| path.to_string(),
        |path| path.to_string_lossy().into_owned(),
    )
}

/// Whether `check` comes true within [`PATIENCE`].
async fn eventually<F, Fut>(mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        if check().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn counter(service: &MaintenanceService, name: &str) -> u64 {
    service
        .counters()
        .described()
        .into_iter()
        .find(|(counter, _, _)| *counter == name)
        .map_or(0, |(_, _, value)| value)
}

fn table_status<'a>(
    status: &'a ServiceStatus,
    table: &str,
) -> Option<&'a lakeserve_maintenance_service::TableStatus> {
    status
        .tables
        .iter()
        .find(|entry| entry.table == format!("local.default.{table}"))
}

/// Nine appends of a few rows each: small files enough for a balanced run.
async fn small_appends(server: &Server, table: &str) {
    for insert in 0..9 {
        server
            .sql(&format!(
                "INSERT INTO local.default.{table} VALUES ({}, 'v{insert}'), ({}, 'w{insert}')",
                insert * 2 + 1,
                insert * 2
            ))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_table_is_marked_compacted_and_reported() {
    let server = Server::new(true).await;
    server
        .sql("CREATE TABLE local.default.t (id BIGINT, v STRING) USING iceberg")
        .await;
    server
        .sql(
            "CREATE TABLE local.default.own (id BIGINT, v STRING) USING iceberg \
              TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'false')",
        )
        .await;
    let properties: BTreeMap<String, String> = server
        .sql("SHOW TBLPROPERTIES local.default.t")
        .await
        .into_iter()
        .filter_map(|row| match row.as_slice() {
            [Value::String(key), Value::String(value)] => Some((key.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        properties.get(MAINTAINED_PROPERTY).map(String::as_str),
        Some("true")
    );
    assert_eq!(
        properties
            .get("write.metadata.delete-after-commit.enabled")
            .map(String::as_str),
        Some("true")
    );
    small_appends(&server, "t").await;
    small_appends(&server, "own").await;
    let before = server
        .rows("SELECT id, v FROM local.default.t ORDER BY id")
        .await;
    assert_eq!(server.data_files("t").await.len(), 9);

    let service = server.service();
    assert!(
        eventually(|| async { server.data_files("t").await.len() == 1 }).await,
        "{:?}",
        service.status()
    );
    assert_eq!(
        server
            .rows("SELECT id, v FROM local.default.t ORDER BY id")
            .await,
        before
    );
    assert!(counter(&service, "compactions_total") >= 1);
    assert_eq!(
        server.data_files("own").await.len(),
        9,
        "a table that opted out is left alone"
    );

    let status = service.status();
    assert!(table_status(&status, "t").is_some(), "{status:?}");
    assert!(table_status(&status, "own").is_none(), "{status:?}");
    let response = maintenance::status(Some(&service));
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["enabled"], Value::Bool(true));
    assert!(
        json["tables"]
            .as_array()
            .is_some_and(|tables| !tables.is_empty())
    );
    let response = maintenance::status(None);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["enabled"], Value::Bool(false));

    service.shutdown().await;
    server.no_stray_files("t").await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_does_not_consume_the_only_client_session() {
    let server = Server::with_limit(false, 1).await;
    let sessions = ServerSessions::new(server.sessions.clone());
    lakeserve_maintenance_service::Sessions::session(&sessions)
        .await
        .unwrap();
    server.sql("SELECT 1").await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_targets_a_namespace_named_after_a_catalog() {
    let server = Server::new(false).await;
    server.sql("CREATE DATABASE local.local").await;
    server.sql("CREATE TABLE local.local.t (id BIGINT)").await;
    server.sql("INSERT INTO local.local.t VALUES (1)").await;
    let sql = lakeserve_maintenance_service::execute::statement(
        &["local".into(), "local".into(), "t".into()],
        &lakeserve_maintenance::Action::ComputeStats,
        &Policy::default(),
        false,
    )
    .unwrap();
    server.sql(&sql).await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_started_server_leaves_its_tables_alone_for_the_startup_delay() {
    struct Set(AtomicI64);
    impl Clock for Set {
        fn now_ms(&self) -> i64 {
            self.0.load(Ordering::Relaxed)
        }
    }
    let server = Server::new(false).await;
    server
        .sql("CREATE TABLE local.default.s USING iceberg AS SELECT 1 AS id")
        .await;
    let clock = Arc::new(Set(AtomicI64::new(1_000_000)));
    let service = server.started(Duration::from_secs(60), clock.clone());
    assert!(eventually(|| async { !service.status().tables.is_empty() }).await);
    clock.0.store(1_059_999, Ordering::Relaxed);
    // Longer than the scheduler sleeps between two rounds.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(counter(&service, "checks_total"), 0);
    clock.0.store(1_060_000, Ordering::Relaxed);
    assert!(
        eventually(|| async { counter(&service, "statistics_total") == 1 }).await,
        "{:?}",
        service.status()
    );
    service.shutdown().await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recreated_table_does_not_inherit_statistics_throttle() {
    let server = Server::new(false).await;
    let create = "CREATE TABLE local.default.s USING iceberg AS SELECT 1 AS id";
    server.sql(create).await;
    let service = server.service();
    assert!(eventually(|| async { counter(&service, "statistics_total") == 1 }).await);
    assert!(eventually(|| async { service.status().tables[0].next.is_none() }).await);
    server.sql("DROP TABLE local.default.s").await;
    server.sql(create).await;
    service.wake();
    assert!(
        eventually(|| async { counter(&service, "statistics_total") == 2 }).await,
        "{:?}",
        service.status()
    );
    service.shutdown().await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_are_computed_without_analyze() {
    let server = Server::new(false).await;
    server
        .sql(
            "CREATE TABLE local.default.s (id BIGINT, v STRING) USING iceberg \
              TBLPROPERTIES ('lakeserve.maintenance.stats-min-interval-ms' = '0', \
              'write.delete.mode' = 'merge-on-read', 'format-version' = '2')",
        )
        .await;
    server
        .sql("INSERT INTO local.default.s SELECT id, concat('v', id) FROM range(0, 1000)")
        .await;
    let counts = server.counts("s").await;
    assert!(!counts.statistics.present, "{:?}", counts.statistics);

    let service = server.service();
    assert!(
        eventually(|| async { server.counts("s").await.statistics.present }).await,
        "no statistics computed: {:?}",
        service.status()
    );
    let computed = counter(&service, "statistics_total");
    assert!(computed >= 1);

    server
        .sql("DELETE FROM local.default.s WHERE id < 300")
        .await;
    let stale = server.counts("s").await;
    assert!(
        stale.statistics.unreflected_rows >= 100,
        "{:?}",
        stale.statistics
    );
    service.wake();
    assert!(
        eventually(|| async { server.counts("s").await.statistics.unreflected_rows == 0 }).await,
        "statistics not recomputed: {:?}",
        service.status()
    );
    assert!(counter(&service, "statistics_total") > computed);
    service.shutdown().await;
    server.stop().await;
}

/// What a data file holds of the table's write properties: its sort order, its column bounds,
/// whether its column `v` has a Bloom filter, and whether its ids are in order.
async fn written_as(server: &Server, path: &str) -> (String, bool, bool) {
    let metadata = server
        .rows(&format!(
            "SELECT sort_order_id, size(lower_bounds), size(upper_bounds) \
             FROM local.default.b.files WHERE file_path = '{path}'"
        ))
        .await;
    let reader = SerializedFileReader::new(std::fs::File::open(local_path(path)).unwrap()).unwrap();
    let bloom = reader.metadata().row_groups().iter().all(|group| {
        group
            .columns()
            .iter()
            .filter(|column| column.column_path().string() == "v")
            .all(|column| column.bloom_filter_offset().is_some())
    });
    let mut ids = vec![];
    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        ids.push(row.get_long(0).unwrap());
    }
    let ordered = ids.windows(2).all(|pair| pair[0] <= pair[1]);
    (metadata.join(";"), bloom, ordered)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_file_is_written_as_an_inserted_one() {
    let server = Server::new(true).await;
    server
        .sql(
            "CREATE TABLE local.default.b (id BIGINT, v STRING) USING iceberg \
              TBLPROPERTIES ('write.parquet.bloom-filter-enabled.column.v' = 'true')",
        )
        .await;
    server
        .sql("ALTER TABLE local.default.b WRITE ORDERED BY id")
        .await;
    small_appends(&server, "b").await;
    let inserted = server.data_files("b").await;
    let inserted = written_as(&server, &inserted[0]).await;
    assert!(inserted.1, "an inserted file has a Bloom filter");
    assert!(inserted.2);

    let service = server.service();
    assert!(
        eventually(|| async { server.data_files("b").await.len() == 1 }).await,
        "{:?}",
        service.status()
    );
    let compacted = server.data_files("b").await;
    let compacted = written_as(&server, &compacted[0]).await;
    assert_eq!(compacted, inserted);
    service.shutdown().await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_services_on_one_table_are_safe() {
    let server = Server::new(true).await;
    server
        .sql("CREATE TABLE local.default.d (id BIGINT, v STRING) USING iceberg")
        .await;
    small_appends(&server, "d").await;
    let before = server
        .rows("SELECT id, v FROM local.default.d ORDER BY id")
        .await;
    let first = server.service();
    let second = server.service();
    assert!(
        eventually(|| async { server.data_files("d").await.len() == 1 }).await,
        "{:?} {:?}",
        first.status(),
        second.status()
    );
    // A second round of appends, which both compact again.
    small_appends(&server, "d").await;
    first.wake();
    second.wake();
    assert!(
        eventually(|| async { server.data_files("d").await.len() <= 2 }).await,
        "{:?} {:?}",
        first.status(),
        second.status()
    );
    let after = server
        .rows("SELECT count(*), count(DISTINCT id) FROM local.default.d")
        .await;
    assert_eq!(after, ["36|18"]);
    let twice: Vec<String> = before
        .iter()
        .flat_map(|row| [row.clone(), row.clone()])
        .collect();
    assert_eq!(
        server
            .rows("SELECT id, v FROM local.default.d ORDER BY id")
            .await,
        twice
    );
    first.shutdown().await;
    second.shutdown().await;
    server.no_stray_files("d").await;
    server.stop().await;
}

/// A compaction cancelled while it runs, as a server killed during it leaves it, commits nothing
/// and leaves no file behind; a new service over the same catalog then converges.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_compaction_leaves_the_table_intact_and_a_new_service_converges() {
    let server = Server::new(true).await;
    server
        .sql("CREATE TABLE local.default.k (id BIGINT, v STRING) USING iceberg")
        .await;
    for insert in 0..9 {
        server
            .sql(&format!(
                "INSERT INTO local.default.k SELECT id, concat('value-', id) FROM range({}, {})",
                insert * 200_000,
                (insert + 1) * 200_000
            ))
            .await;
    }
    let before = server
        .rows("SELECT count(*), sum(id) FROM local.default.k")
        .await;
    let files = server.data_files("k").await;
    assert_eq!(files.len(), 9);

    let service = server.service();
    let started = eventually(|| async {
        table_status(&service.status(), "k").is_some_and(|table| table.running == Some("compact"))
    })
    .await;
    assert!(started, "{:?}", service.status());
    service.cancel_running();
    assert!(
        eventually(|| async { counter(&service, "cancelled_total") >= 1 }).await,
        "{:?}",
        service.status()
    );
    service.shutdown().await;
    assert_eq!(
        server.data_files("k").await,
        files,
        "the cancelled compaction committed"
    );
    assert_eq!(
        server
            .rows("SELECT count(*), sum(id) FROM local.default.k")
            .await,
        before
    );
    server.no_stray_files("k").await;

    let fresh = server.service();
    assert!(
        eventually(|| async { server.data_files("k").await.len() < 9 }).await,
        "{:?}",
        fresh.status()
    );
    assert_eq!(
        server
            .rows("SELECT count(*), sum(id) FROM local.default.k")
            .await,
        before
    );
    fresh.shutdown().await;
    server.no_stray_files("k").await;
    server.stop().await;
}

/// A table of 1,024 partitions holding one small file each, as one insert into each leaves it,
/// has nothing to compact and so pushes back on no insert.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_of_many_partitions_of_one_small_file_has_no_backpressure() {
    let server = Server::new(true).await;
    server
        .sql("CREATE TABLE local.default.wide (id BIGINT, p BIGINT) USING iceberg PARTITIONED BY (p)")
        .await;
    server
        .sql("INSERT INTO local.default.wide SELECT id, id FROM range(0, 1024)")
        .await;
    assert_eq!(server.data_files("wide").await.len(), 1024);
    let counts = server.counts("wide").await;
    assert!(counts.maintained);
    assert_eq!(counts.partitions.len(), 1024);
    assert_eq!(counts.unfinished_files(), 1024);
    let policy = Policy::for_table(&counts.properties);
    assert_eq!(insert_pressure(&counts, &policy), InsertPressure::None);

    let service = server.service();
    assert!(
        eventually(|| async {
            table_status(&service.status(), "wide")
                .and_then(|table| table.backlog.clone())
                .is_some()
                && counter(&service, "checks_total") >= 3
        })
        .await,
        "{:?}",
        service.status()
    );
    let backlog = table_status(&service.status(), "wide")
        .and_then(|table| table.backlog.clone())
        .unwrap();
    assert_eq!(backlog.peak_mergeable_files, 0, "{backlog:?}");
    assert_eq!(backlog.pressure, Some(PressureLevel::None), "{backlog:?}");
    assert_eq!(counter(&service, "compactions_total"), 0);
    assert_eq!(server.data_files("wide").await.len(), 1024);
    service.shutdown().await;
    server.stop().await;
}

/// A partition that stops receiving inserts has its small files merged once it has been idle
/// for `idle-after-ms`, though they are too few and too young to make a balanced run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_partition_converges_to_few_files_without_new_inserts() {
    let server = Server::new(true).await;
    server
        .sql(
            "CREATE TABLE local.default.quiet (id BIGINT, p BIGINT) USING iceberg \
              PARTITIONED BY (p) TBLPROPERTIES ( \
              'lakeserve.maintenance.idle-after-ms' = '3000', \
              'lakeserve.maintenance.urgent-age-from-ms' = '3600000', \
              'lakeserve.maintenance.urgent-age-to-ms' = '7200000')",
        )
        .await;
    for insert in 0..3 {
        server
            .sql(&format!(
                "INSERT INTO local.default.quiet VALUES ({insert}, 1)"
            ))
            .await;
    }
    server
        .sql("INSERT INTO local.default.quiet VALUES (10, 2)")
        .await;
    let before = server
        .rows("SELECT id, p FROM local.default.quiet ORDER BY id")
        .await;
    assert_eq!(server.data_files("quiet").await.len(), 4);
    let counts = server.counts("quiet").await;
    let policy = Policy::for_table(&counts.properties);
    assert!(
        lakeserve_maintenance::compaction::select(&counts, &policy, counts.snapshot_ms.unwrap())
            .is_empty(),
        "three young small files make no balanced run"
    );

    let service = server.service();
    assert!(
        eventually(|| async { server.data_files("quiet").await.len() == 2 }).await,
        "{:?}",
        service.status()
    );
    assert_eq!(
        server
            .rows("SELECT id, p FROM local.default.quiet ORDER BY id")
            .await,
        before
    );
    assert_eq!(counter(&service, "compactions_total"), 1);
    service.shutdown().await;
    server.no_stray_files("quiet").await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_reports_each_candidate_returned_by_its_orphan_sweep() {
    let server = Server::new(true).await;
    server
        .sql(
            "CREATE TABLE local.default.t USING iceberg \
             TBLPROPERTIES ('lakeserve.maintenance.orphan-interval-ms' = '1') \
             AS SELECT 1 AS id",
        )
        .await;
    for (file, bytes) in [
        ("first.parquet", b"abcdef".as_slice()),
        ("second.parquet", b"0123456789".as_slice()),
    ] {
        let path = server
            .dir
            .path()
            .join("warehouse/default/t/data")
            .join(file);
        std::fs::write(&path, bytes).unwrap();
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1))
            .unwrap();
    }
    let service = server.service();
    assert!(
        eventually(|| async { counter(&service, "orphan_candidates_total") == 2 }).await,
        "{:?}",
        service.status()
    );
    assert_eq!(counter(&service, "orphan_bytes_found_total"), 16);
    assert_eq!(counter(&service, "orphan_bytes_deleted_total"), 16);
    service.shutdown().await;
    server.stop().await;
}

/// Iceberg can skip a file when a filter falls outside the file's key bounds.
/// A second round of lookups of the same keys must not rewrite the files again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selective_reads_of_overlapping_finished_files_converge() {
    let server = Server::new(true).await;
    server
        .sql(
            "CREATE TABLE local.default.t (k BIGINT, x BIGINT) USING iceberg \
                TBLPROPERTIES ('lakeserve.maintenance.idle-after-ms'='0')",
        )
        .await;
    server
        .sql("ALTER TABLE local.default.t WRITE ORDERED BY k")
        .await;
    for i in 0..8 {
        server
            .sql(&format!(
                "INSERT INTO local.default.t SELECT id, id + {} FROM range(16384)",
                i * 16384
            ))
            .await;
    }
    let files = server.data_files("t").await;
    assert_eq!(files.len(), 8);
    let size = files
        .iter()
        .map(|p| std::fs::metadata(local_path(p)).unwrap().len())
        .min()
        .unwrap();
    server.sql(&format!("ALTER TABLE local.default.t SET TBLPROPERTIES ('write.target-file-size-bytes'='{size}')")).await;
    let counts = server.counts("t").await;
    assert_eq!(counts.unfinished_files(), 0);
    let ctx = server
        .sessions
        .get_or_create_session_context("counts".into(), "test".into())
        .await
        .unwrap();
    let due = |c: &TableFileCounts| {
        lakeserve_iceberg::file_counts::recluster(
            &ctx,
            c,
            &Policy::for_table(&c.properties),
            i64::MAX,
        )
    };
    let lookup = |j: i64| {
        let server = &server;
        async move {
            let k = (j * 797) % 16380 + 2;
            let sql = format!("SELECT sum(x) FROM local.default.t WHERE k = {k}");
            assert_eq!(server.rows(&sql).await, [(8 * k + 28 * 16384).to_string()]);
        }
    };
    lookup(0).await;
    assert!(due(&counts).is_none());
    for j in 1..300 {
        lookup(j).await;
    }
    assert!(due(&counts).is_some());
    let service = server.service();
    assert!(
        eventually(|| async { server.data_files("t").await != files }).await,
        "{:?}",
        service.status()
    );
    service.shutdown().await;
    let after = server.counts("t").await;
    for j in 0..300 {
        lookup(j).await;
    }
    assert!(due(&after).is_none());
    assert_eq!(
        server
            .rows("SELECT count(*), count(DISTINCT x), sum(k) FROM local.default.t")
            .await,
        [format!("131072|131072|{}", 8_i64 * 16383 * 16384 / 2)]
    );
    server.stop().await;
}
