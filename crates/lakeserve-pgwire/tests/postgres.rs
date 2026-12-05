//! Serve the PostgreSQL endpoint over Iceberg tables in a temporary directory, and use it as a
//! PostgreSQL driver does.
#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use lakeserve_common::config::{AppConfig, ENV_VAR_PREFIX};
use lakeserve_common::runtime::{RuntimeHandle, RuntimeManager};
use lakeserve_common_datafusion::session::job::JobRunner;
use lakeserve_distributed::{
    BackgroundOptions, CLUSTERED_SESSION_DEFAULTS, Cluster, DistributedJobRunnerFactory,
    WorkerOptions, run_worker,
};
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use lakeserve_pgwire::{PasswordAuth, PgEndpoint, endpoint};
use lakeserve_session::error::SessionResult;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_spark_connect::auth::Password;
use lakeserve_spark_connect::entrypoint::{ServerServices, serve_with};
use lakeserve_telemetry::telemetry::init_telemetry;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// The longest a test may take.
const TIMEOUT: Duration = Duration::from_secs(120);

struct LocalJobs;

impl SessionJobRunnerFactory for LocalJobs {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>> {
        Ok(Box::new(LocalJobRunner::new(session_id)))
    }
}

/// The configuration of a server whose tables are Iceberg tables under `dir`.
fn config(dir: &Path, session: &[(&str, &str)]) -> Arc<AppConfig> {
    let warehouse = dir.join("warehouse");
    std::fs::create_dir_all(warehouse.join("default")).unwrap();
    let defaults = [
        (
            "catalog.list",
            format!(
                "[{{name=\"local\", type=\"iceberg_local\", warehouse={:?}}}]",
                warehouse.to_str().unwrap()
            ),
        ),
        ("catalog.default_catalog", "local".to_string()),
    ];
    let figment = AppConfig::figment(ENV_VAR_PREFIX, &[], &defaults, None).unwrap();
    let mut config = AppConfig::from_figment(&figment).unwrap();
    for (key, value) in session {
        config.session.insert(key.to_string(), value.to_string());
    }
    Arc::new(config)
}

/// Serves the PostgreSQL endpoint with `pg` and `password`, and runs `test` with its address.
async fn with_server<F, Fut>(
    config: Arc<AppConfig>,
    job_runners: Box<dyn SessionJobRunnerFactory>,
    pg: PgEndpoint,
    password: Option<Password>,
    test: F,
) where
    F: FnOnce(SocketAddr) -> Fut,
    Fut: Future<Output = ()>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = pg_listener.local_addr().unwrap();
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners,
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password,
    };
    let test = async move {
        tokio::time::timeout(TIMEOUT, test(address))
            .await
            .expect("the test timed out");
    };
    serve_with(
        listener,
        None,
        vec![endpoint(pg_listener, pg)],
        test,
        config,
        services,
    )
    .await
    .unwrap();
}

/// Runs `test` on runtimes like the server's, whose threads have room for its deep futures.
/// The tests share them, and the telemetry that they start once.
fn run(config: &AppConfig, test: impl Future<Output = ()>) {
    static RUNTIME: OnceLock<RuntimeManager> = OnceLock::new();
    let runtime = RUNTIME.get_or_init(|| {
        let runtime = RuntimeManager::try_new(&config.runtime).unwrap();
        runtime.handle().primary().block_on(async {
            init_telemetry(&config.telemetry, &config.catalog.system).unwrap();
        });
        runtime
    });
    runtime.handle().primary().block_on(test);
}

async fn connect(address: SocketAddr, extra: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} user=tester dbname=default {extra}",
            address.ip(),
            address.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    client
}

/// The rows of a simple query, as text.
async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_string))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// The rows a simple query affected, as its command tag counts them.
async fn affected(client: &Client, sql: &str) -> u64 {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .find_map(|message| match message {
            SimpleQueryMessage::CommandComplete(rows) => Some(rows),
            _ => None,
        })
        .unwrap()
}

fn code(error: &tokio_postgres::Error) -> SqlState {
    error
        .code()
        .cloned()
        .unwrap_or_else(|| panic!("no SQLSTATE: {error:?}"))
}

#[test]
fn a_driver_writes_and_reads_tables() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move {
                let client = connect(address, "").await;
                client
                .batch_execute(
                    "CREATE TABLE people (id INT, name TEXT, score DOUBLE PRECISION, born DATE)",
                )
                .await
                .unwrap();
                // A driver's parameters, in the binary format, of the types the table tells.
                let inserted = client
                .execute(
                    "INSERT INTO people (id, name, score, born) VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)",
                    &[
                        &1i32,
                        &"Ada",
                        &1.5f64,
                        &chrono::NaiveDate::from_ymd_opt(1815, 12, 10).unwrap(),
                        &2i32,
                        &"O'Brien \\ \"quoted\"",
                        &2.25f64,
                        &chrono::NaiveDate::from_ymd_opt(1990, 1, 2).unwrap(),
                    ],
                )
                .await
                .unwrap();
                assert_eq!(inserted, 2);
                assert_eq!(
                    affected(&client, "INSERT INTO people VALUES (3, NULL, NULL, NULL)").await,
                    1
                );

                let rows = client
                    .query(
                        "SELECT id, name, score, born FROM people WHERE id >= $1 ORDER BY id",
                        &[&1i32],
                    )
                    .await
                    .unwrap();
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0].get::<_, i32>(0), 1);
                assert_eq!(rows[0].get::<_, String>(1), "Ada");
                assert_eq!(rows[1].get::<_, String>(1), "O'Brien \\ \"quoted\"");
                assert_eq!(rows[1].get::<_, f64>(2), 2.25);
                assert_eq!(
                    rows[1].get::<_, chrono::NaiveDate>(3),
                    chrono::NaiveDate::from_ymd_opt(1990, 1, 2).unwrap()
                );
                assert_eq!(rows[2].get::<_, Option<String>>(1), None);

                // A parameter that would close its string is a value, never SQL.
                let rows = client
                    .query(
                        "SELECT count(*) FROM people WHERE name = $1",
                        &[&"x' OR '1'='1"],
                    )
                    .await
                    .unwrap();
                assert_eq!(rows[0].get::<_, i64>(0), 0);

                // An array parameter compared with `= ANY`, as ORMs send lists.
                let rows = client
                    .query(
                        "SELECT id FROM people WHERE id = ANY($1) ORDER BY id",
                        &[&vec![1i32, 3]],
                    )
                    .await
                    .unwrap();
                let ids: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
                assert_eq!(ids, [1, 3]);

                // Quoted values take the types of the columns they are inserted into.
                assert_eq!(
                    affected(
                        &client,
                        "INSERT INTO people VALUES (4, 'Grace', '3.5', '1906-12-09')"
                    )
                    .await,
                    1
                );
                let rows = client
                    .query("SELECT score, born FROM people WHERE id = 4", &[])
                    .await
                    .unwrap();
                assert_eq!(rows[0].get::<_, f64>(0), 3.5);
                assert_eq!(
                    rows[0].get::<_, chrono::NaiveDate>(1),
                    chrono::NaiveDate::from_ymd_opt(1906, 12, 9).unwrap()
                );
                client
                    .batch_execute("DELETE FROM people WHERE id = 4")
                    .await
                    .unwrap();

                // Text results of a simple query, with PostgreSQL's casts and operators.
                let rows = simple_rows(
                    &client,
                    "SELECT 1::bigint + 1 AS two, 'a' || 'b' AS ab, true AS t, \
                 CAST(1.25 AS NUMERIC(10, 2)) AS n, TIMESTAMP '2024-01-02 03:04:05' AS ts, \
                 name ILIKE 'ada' AS i FROM people WHERE id = 1",
                )
                .await;
                assert_eq!(
                    rows,
                    vec![vec![
                        Some("2".to_string()),
                        Some("ab".to_string()),
                        Some("t".to_string()),
                        Some("1.25".to_string()),
                        Some("2024-01-02 03:04:05".to_string()),
                        Some("t".to_string()),
                    ]]
                );

                // A query whose rows are none still describes them.
                let rows = client
                    .query("SELECT id FROM people WHERE false", &[])
                    .await
                    .unwrap();
                assert!(rows.is_empty());

                // Errors carry PostgreSQL's codes.
                let error = client
                    .simple_query("SELECT * FROM missing")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::UNDEFINED_TABLE, "{error:?}");
                let error = client
                    .simple_query("INSERT INTO people (id) VALUES (4) RETURNING id")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
                let error = client.simple_query("SELEC 1").await.unwrap_err();
                assert_eq!(code(&error), SqlState::SYNTAX_ERROR, "{error:?}");

                // The connection goes on after an error.
                assert_eq!(
                    simple_rows(&client, "SELECT 1").await,
                    vec![vec![Some("1".to_string())]]
                );
            },
        ),
    );
}

#[test]
fn sessions_transactions_portals_and_cancellation_behave_as_postgresql() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move {
                let mut client = connect(address, "application_name=tests").await;
                client
                    .batch_execute("CREATE TABLE t (a BIGINT)")
                    .await
                    .unwrap();

                // Settings.
                client
                    .batch_execute("SET statement_timeout = '5s'")
                    .await
                    .unwrap();
                assert_eq!(
                    simple_rows(&client, "SHOW statement_timeout").await,
                    vec![vec![Some("5s".to_string())]]
                );
                assert_eq!(
                    simple_rows(&client, "SHOW application_name").await,
                    vec![vec![Some("tests".to_string())]]
                );

                // A transaction holds one write, which commits as it runs.
                client.batch_execute("BEGIN").await.unwrap();
                client
                    .batch_execute("INSERT INTO t VALUES (1)")
                    .await
                    .unwrap();
                let error = client
                    .batch_execute("INSERT INTO t VALUES (2)")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
                let error = client.batch_execute("SELECT 1").await.unwrap_err();
                assert_eq!(
                    code(&error),
                    SqlState::IN_FAILED_SQL_TRANSACTION,
                    "{error:?}"
                );
                client.batch_execute("ROLLBACK").await.unwrap();
                assert_eq!(
                    simple_rows(&client, "SELECT count(*) FROM t").await,
                    vec![vec![Some("1".to_string())]]
                );

                // A portal sends its rows a few at a time.
                let transaction = client.transaction().await.unwrap();
                let statement = transaction
                    .prepare("SELECT id FROM range(5) ORDER BY id")
                    .await
                    .unwrap();
                let portal = transaction.bind(&statement, &[]).await.unwrap();
                let mut ids = Vec::new();
                loop {
                    let rows = transaction.query_portal(&portal, 2).await.unwrap();
                    if rows.is_empty() {
                        break;
                    }
                    assert!(rows.len() <= 2);
                    ids.extend(rows.iter().map(|row| row.get::<_, i64>(0)));
                }
                assert_eq!(ids, vec![0, 1, 2, 3, 4]);
                transaction.commit().await.unwrap();

                // A cancel request stops the statement that runs.
                let token = client.cancel_token();
                let cancel = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    token.cancel_query(NoTls).await.unwrap();
                });
                let error = client
                    .simple_query("SELECT sum(id) FROM range(1000000000000)")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::QUERY_CANCELED, "{error:?}");
                cancel.await.unwrap();

                // As does the statement timeout.
                client
                    .batch_execute("SET statement_timeout = 300")
                    .await
                    .unwrap();
                let error = client
                    .simple_query("SELECT sum(id) FROM range(1000000000000)")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::QUERY_CANCELED, "{error:?}");
                assert!(
                    error.to_string().contains("timeout")
                        || format!("{error:?}").contains("timeout")
                );
                client
                    .batch_execute("RESET statement_timeout")
                    .await
                    .unwrap();
                assert_eq!(
                    simple_rows(&client, "SELECT 2").await,
                    vec![vec![Some("2".to_string())]]
                );
            },
        ),
    );
}

#[test]
fn clients_read_the_catalog_as_postgresql_s() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move {
                let client = connect(address, "").await;
                client
                .batch_execute("CREATE TABLE orders (id BIGINT NOT NULL, amount NUMERIC(12, 2), note VARCHAR(20))")
                .await
                .unwrap();
                client
                .batch_execute("CREATE TEMPORARY VIEW big_orders AS SELECT * FROM orders WHERE amount > 100")
                .await
                .unwrap();

                let version = simple_rows(&client, "SELECT version()").await;
                assert!(
                    version[0][0].as_deref().unwrap().contains("Lakeserve"),
                    "{version:?}"
                );
                assert_eq!(
                    simple_rows(&client, "SELECT current_database(), current_schema()").await,
                    vec![vec![
                        Some("default".to_string()),
                        Some("public".to_string())
                    ]]
                );

                let tables = simple_rows(
                    &client,
                    "SELECT table_name, table_type FROM information_schema.tables \
                 WHERE table_schema = 'public' ORDER BY table_name",
                )
                .await;
                assert_eq!(
                    tables,
                    vec![
                        vec![Some("big_orders".to_string()), Some("VIEW".to_string())],
                        vec![Some("orders".to_string()), Some("BASE TABLE".to_string())],
                    ]
                );

                // psql's `\dt`.
                let rows = simple_rows(
                &client,
                "SELECT n.nspname as \"Schema\", c.relname as \"Name\", \
                 CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' END as \"Type\", \
                 pg_catalog.pg_get_userbyid(c.relowner) as \"Owner\" \
                 FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.relkind IN ('r','p','') AND n.nspname <> 'pg_catalog' \
                 AND n.nspname !~ '^pg_toast' AND n.nspname <> 'information_schema' \
                 AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 1,2",
            )
            .await;
                assert_eq!(rows.len(), 1, "{rows:?}");
                assert_eq!(rows[0][1].as_deref(), Some("orders"));

                // The columns of a table, as psql's `\d` and ORMs read them.
                let rows = simple_rows(
                &client,
                "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull \
                 FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = 'orders'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
                 ORDER BY a.attnum",
            )
            .await;
                assert_eq!(rows.len(), 3, "{rows:?}");
                assert_eq!(rows[0][0].as_deref(), Some("id"));
                assert_eq!(rows[0][1].as_deref(), Some("bigint"));
                assert_eq!(rows[1][1].as_deref(), Some("numeric(12,2)"));

                let columns = client
                .query(
                    "SELECT column_name, data_type, is_nullable FROM information_schema.columns \
                     WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
                    &[&"public", &"orders"],
                )
                .await
                .unwrap();
                let columns: Vec<(String, String)> =
                    columns.iter().map(|row| (row.get(0), row.get(1))).collect();
                assert_eq!(columns[0], ("id".to_string(), "bigint".to_string()));
                assert_eq!(columns.len(), 3);

                // The types that a driver looks up by OID.
                let rows = client
                    .query(
                        "SELECT typname FROM pg_catalog.pg_type WHERE oid = $1",
                        &[&20u32],
                    )
                    .await
                    .unwrap();
                assert_eq!(rows[0].get::<_, String>(0), "int8");
            },
        ),
    );
}

#[test]
fn a_server_with_a_password_checks_it() {
    let dir = tempfile::tempdir().unwrap();
    for method in [PasswordAuth::Scram, PasswordAuth::Password] {
        let config = config(dir.path(), &[]);
        let password = Password::with_iterations("open sesame", 4096).unwrap();
        run(
            &config,
            with_server(
                Arc::clone(&config),
                Box::new(LocalJobs),
                PgEndpoint {
                    password_auth: method,
                    ..Default::default()
                },
                Some(password),
                |address| async move {
                    let url = |password: &str| {
                        format!(
                            "host={} port={} user=tester dbname=default password='{password}'",
                            address.ip(),
                            address.port()
                        )
                    };
                    let (client, connection) = tokio_postgres::connect(&url("open sesame"), NoTls)
                        .await
                        .unwrap();
                    tokio::spawn(connection);
                    assert_eq!(
                        simple_rows(&client, "SELECT 1").await,
                        vec![vec![Some("1".to_string())]]
                    );
                    let error = tokio_postgres::connect(&url("wrong"), NoTls)
                        .await
                        .err()
                        .unwrap();
                    assert_eq!(code(&error), SqlState::INVALID_PASSWORD, "{error:?}");
                    let error = tokio_postgres::connect(
                        &format!("host={} port={} user=tester", address.ip(), address.port()),
                        NoTls,
                    )
                    .await
                    .err()
                    .unwrap();
                    assert!(
                        format!("{error:?}").to_lowercase().contains("password"),
                        "{error:?}"
                    );
                },
            ),
        );
    }
}

#[test]
fn a_client_connects_over_tls() {
    let dir = tempfile::tempdir().unwrap();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    std::fs::write(dir.path().join("cert.pem"), certified.cert.pem()).unwrap();
    std::fs::write(
        dir.path().join("key.pem"),
        certified.signing_key.serialize_pem(),
    )
    .unwrap();
    let tls = lakeserve_pgwire::tls::server_config(
        &dir.path().join("cert.pem"),
        &dir.path().join("key.pem"),
    )
    .unwrap();
    let config = config(dir.path(), &[]);
    let cert = certified.cert.der().clone();
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint {
                tls: Some(tls),
                ..Default::default()
            },
            None,
            |address| async move {
                let mut roots = rustls::RootCertStore::empty();
                roots.add(cert).unwrap();
                let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
                let tls = tokio_postgres_rustls::MakeRustlsConnect::new(config);
                let (client, connection) = tokio_postgres::connect(
                    &format!(
                        "host=localhost port={} user=tester dbname=default sslmode=require",
                        address.port()
                    ),
                    tls,
                )
                .await
                .unwrap();
                tokio::spawn(connection);
                assert_eq!(
                    simple_rows(&client, "SELECT 'secret'").await,
                    vec![vec![Some("secret".to_string())]]
                );
            },
        ),
    );
}

#[test]
fn a_coordinator_places_postgresql_queries_on_its_workers() {
    let dir = tempfile::tempdir().unwrap();
    let mut session = vec![("lakeserve.distributed.single_worker_threshold", "0")];
    session.extend(CLUSTERED_SESSION_DEFAULTS);
    let config = config(dir.path(), &session);
    run(&Arc::clone(&config), async move {
        let secret = Secret::new(b"a secret of the test cluster");
        let runtime = Handle::current();
        let (coordinator, mesh) = Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
            .await
            .unwrap();
        let mut membership = coordinator.membership();
        for id in 0..2 {
            let worker = datafusion::execution::SessionStateBuilder::new()
                .with_default_features()
                .build();
            tokio::spawn(run_worker(
                worker,
                WorkerOptions {
                    id: format!("worker-{id}"),
                    coordinators: vec![mesh.to_string()],
                    secret: secret.clone(),
                    mesh_address: "127.0.0.1:0".parse().unwrap(),
                    compression: MeshCompression::None,
                    connections_per_peer: 1,
                    mesh: runtime.clone(),
                    background: runtime.clone(),
                },
            ));
        }
        membership
            .wait_for(|m| m.workers.len() == 2 && m.workers.iter().all(|w| !w.address.is_empty()))
            .await
            .unwrap();
        let cluster = Cluster::new(coordinator);
        let job_runners = DistributedJobRunnerFactory::new(
            Some(cluster.clone()),
            BackgroundOptions {
                runtime: Handle::current(),
                scan_bytes_threshold: u64::MAX,
                max_waiting: 1,
            },
        );
        with_server(
            Arc::clone(&config),
            Box::new(job_runners),
            PgEndpoint::default(),
            None,
            |address| async move {
                let client = connect(address, "").await;
                client
                    .batch_execute("CREATE TABLE events (k BIGINT, v BIGINT)")
                    .await
                    .unwrap();
                client
                    .batch_execute("INSERT INTO events SELECT id % 10, id FROM range(10000)")
                    .await
                    .unwrap();
                let before = cluster.placements().counts();
                let rows = client
                    .query(
                        "SELECT k, sum(v) FROM events WHERE k < $1 GROUP BY k ORDER BY k",
                        &[&3i64],
                    )
                    .await
                    .unwrap();
                let sums: Vec<(i64, i64)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
                assert_eq!(sums, vec![(0, 4_995_000), (1, 4_996_000), (2, 4_997_000)]);
                let after = cluster.placements().counts();
                assert!(
                    after.workers_full + after.workers_partial
                        > before.workers_full + before.workers_partial,
                    "the query ran on the coordinator: {after:?}"
                );
            },
        )
        .await;
    });
}

/// Runs `test` with a client of a server whose warehouse is empty.
fn with_client<F, Fut>(test: F)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = ()>,
{
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move { test(connect(address, "").await).await },
        ),
    );
}

fn texts(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|v| Some((*v).to_string())).collect()
}

#[test]
fn primary_keys_are_constraints_and_indexes_of_the_catalog() {
    with_client(|client| async move {
        client
            .batch_execute("CREATE TABLE keyprobe (id INT NOT NULL, name STRING)")
            .await
            .unwrap();
        // The key of an Iceberg table is its identifier fields.
        client
            .batch_execute("ALTER TABLE keyprobe SET IDENTIFIER FIELDS id")
            .await
            .unwrap();
        let rows = simple_rows(
            &client,
            "SELECT con.conname, a.attname, i.indisprimary, ic.relname, ic.relkind \
             FROM pg_catalog.pg_constraint con \
             JOIN pg_catalog.pg_index i ON i.indexrelid = con.conindid \
             JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = ANY (con.conkey) \
             WHERE con.conrelid = 'keyprobe'::regclass AND con.contype = 'p'",
        )
        .await;
        assert_eq!(
            rows,
            vec![texts(&["keyprobe_pkey", "id", "t", "keyprobe_pkey", "i"])]
        );
        let rows = simple_rows(
            &client,
            "SELECT pg_catalog.pg_get_constraintdef(oid), \
             pg_catalog.pg_get_indexdef(conindid) \
             FROM pg_catalog.pg_constraint WHERE conrelid = 'keyprobe'::regclass",
        )
        .await;
        assert_eq!(
            rows,
            vec![texts(&[
                "PRIMARY KEY (id)",
                "CREATE UNIQUE INDEX keyprobe_pkey ON public.keyprobe USING btree (id)"
            ])]
        );
        let rows = simple_rows(
            &client,
            "SELECT tc.constraint_type, k.column_name \
             FROM information_schema.table_constraints tc \
             JOIN information_schema.key_column_usage k \
             ON k.constraint_name = tc.constraint_name AND k.table_name = tc.table_name \
             WHERE tc.table_schema = 'public' AND tc.table_name = 'keyprobe'",
        )
        .await;
        assert_eq!(rows, vec![texts(&["PRIMARY KEY", "id"])]);
    });
}

#[test]
fn a_temporary_view_has_an_oid_of_its_own() {
    with_client(|client| async move {
        client
            .batch_execute("CREATE TABLE shadowed (id INT)")
            .await
            .unwrap();
        client
            .batch_execute("CREATE TEMPORARY VIEW shadowed AS SELECT 1 AS one")
            .await
            .unwrap();
        let rows = simple_rows(
            &client,
            "SELECT relkind, relpersistence, count(*) OVER () FROM pg_catalog.pg_class \
             WHERE relname = 'shadowed' ORDER BY relkind",
        )
        .await;
        assert_eq!(rows, vec![texts(&["r", "p", "2"]), texts(&["v", "t", "2"])]);
        // The search path finds the temporary view first; its schema names the table.
        let rows = simple_rows(
            &client,
            "SELECT attname FROM pg_catalog.pg_attribute \
             WHERE attrelid = 'shadowed'::regclass AND attnum > 0",
        )
        .await;
        assert_eq!(rows, vec![texts(&["one"])]);
        let rows = simple_rows(
            &client,
            "SELECT attname FROM pg_catalog.pg_attribute \
             WHERE attrelid = 'public.shadowed'::regclass AND attnum > 0",
        )
        .await;
        assert_eq!(rows, vec![texts(&["id"])]);
    });
}

#[test]
fn quoted_catalog_names_are_read_from_the_catalog() {
    with_client(|client| async move {
        let rows = simple_rows(
            &client,
            "SELECT typname FROM \"pg_catalog\".\"pg_type\" WHERE oid = 23",
        )
        .await;
        assert_eq!(rows, vec![texts(&["int4"])]);
    });
}

#[test]
fn set_config_changes_nothing_it_cannot_change() {
    with_client(|client| async move {
        let error = client
            .simple_query("SELECT set_config('bytea_output', 'escape', false)")
            .await
            .unwrap_err();
        assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
        assert_eq!(
            simple_rows(&client, "SHOW bytea_output").await,
            vec![texts(&["hex"])]
        );
        // Setting a parameter to what it is already is a change that it makes.
        assert_eq!(
            simple_rows(
                &client,
                "SELECT set_config('bytea_output', current_setting('bytea_output'), false)"
            )
            .await,
            vec![texts(&["hex"])]
        );
    });
}

#[test]
fn comments_are_described() {
    with_client(|client| async move {
        client
            .batch_execute(
                "CREATE TABLE described (id INT, name STRING COMMENT 'nm') COMMENT 'a table'",
            )
            .await
            .unwrap();
        let rows = simple_rows(
            &client,
            "SELECT pg_catalog.obj_description('described'::regclass, 'pg_class'), \
             pg_catalog.col_description('described'::regclass, 2)",
        )
        .await;
        assert_eq!(rows, vec![texts(&["a table", "nm"])]);
        let rows = simple_rows(
            &client,
            "SELECT d.description, d.objsubid FROM pg_catalog.pg_description d \
             WHERE d.objoid = 'described'::regclass ORDER BY d.objsubid",
        )
        .await;
        assert_eq!(rows, vec![texts(&["a table", "0"]), texts(&["nm", "2"])]);
    });
}

#[test]
fn describe_and_execute_agree_on_types() {
    use tokio_postgres::types::Type;
    with_client(|client| async move {
        let statement = client
            .prepare("SELECT pg_backend_pid() FROM pg_catalog.pg_class WHERE oid = $1")
            .await
            .unwrap();
        assert_eq!(statement.params(), &[Type::OID]);
        assert_eq!(statement.columns()[0].type_(), &Type::INT4);
        let rows = client.query(&statement, &[&1259u32]).await.unwrap();
        assert!(rows[0].get::<_, i32>(0) > 0);

        let statement = client
            .prepare(
                "SELECT array_agg(oid ORDER BY oid) FROM pg_catalog.pg_type WHERE oid IN (23, 25)",
            )
            .await
            .unwrap();
        assert_eq!(statement.columns()[0].type_(), &Type::OID_ARRAY);
        let rows = client.query(&statement, &[]).await.unwrap();
        assert_eq!(rows[0].get::<_, Vec<u32>>(0), vec![23, 25]);
    });
}

#[test]
fn regclass_names_the_system_catalogs() {
    with_client(|client| async move {
        let rows = simple_rows(
            &client,
            "SELECT 'pg_catalog.pg_constraint'::regclass::oid, 'pg_class'::regclass::oid, \
             'pg_catalog.pg_type'::regclass",
        )
        .await;
        assert_eq!(rows, vec![texts(&["2606", "1259", "pg_type"])]);
        // SQLAlchemy's key reflection joins `pg_description` on a class named so.
        let rows = simple_rows(
            &client,
            "SELECT relname FROM pg_catalog.pg_class WHERE oid = 'pg_catalog.pg_constraint'::regclass",
        )
        .await;
        assert_eq!(rows, vec![texts(&["pg_constraint"])]);
        let error = client
            .simple_query("SELECT 'no_such_table'::regclass")
            .await
            .unwrap_err();
        assert_eq!(code(&error), SqlState::UNDEFINED_TABLE, "{error:?}");
    });
}

#[test]
fn array_types_are_postgresqls() {
    with_client(|client| async move {
        // Npgsql tells arrays by their receive function and their element type.
        let rows = simple_rows(
            &client,
            "SELECT t.typname, e.typname FROM pg_catalog.pg_type t \
             JOIN pg_catalog.pg_type e ON e.oid = t.typelem \
             WHERE t.typreceive = 'array_recv'::regproc AND t.oid IN (1005, 1009, 1028) \
             ORDER BY t.oid",
        )
        .await;
        assert_eq!(
            rows,
            vec![
                texts(&["_int2", "int2"]),
                texts(&["_text", "text"]),
                texts(&["_oid", "oid"])
            ]
        );
        let rows = simple_rows(
            &client,
            "SELECT typreceive, typsend, typinput = 'int4in'::regproc FROM pg_catalog.pg_type \
             WHERE oid = 23",
        )
        .await;
        assert_eq!(rows, vec![texts(&["int4recv", "int4send", "t"])]);
    });
}

#[test]
fn client_metadata_queries_are_answered() {
    with_client(|client| async move {
        client
            .batch_execute("CREATE TABLE sample (id INT NOT NULL, name STRING)")
            .await
            .unwrap();
        // pgjdbc's `DatabaseMetaData.getColumns`.
        let rows = simple_rows(
            &client,
            "SELECT * FROM (SELECT n.nspname,c.relname,a.attname,a.atttypid,a.attnotnull OR (t.typtype = 'd' AND t.typnotnull) AS attnotnull,a.atttypmod,a.attlen,t.typtypmod,row_number() OVER (PARTITION BY a.attrelid ORDER BY a.attnum) AS attnum, nullif(a.attidentity, '') as attidentity,nullif(a.attgenerated, '') as attgenerated,pg_catalog.pg_get_expr(def.adbin, def.adrelid) AS adsrc,dsc.description,t.typbasetype,t.typtype  FROM pg_catalog.pg_namespace n  JOIN pg_catalog.pg_class c ON (c.relnamespace = n.oid)  JOIN pg_catalog.pg_attribute a ON (a.attrelid=c.oid)  JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid)  LEFT JOIN pg_catalog.pg_attrdef def ON (a.attrelid=def.adrelid AND a.attnum = def.adnum)  LEFT JOIN pg_catalog.pg_description dsc ON (c.oid=dsc.objoid AND a.attnum = dsc.objsubid)  LEFT JOIN pg_catalog.pg_class dc ON (dc.oid=dsc.classoid AND dc.relname='pg_class')  LEFT JOIN pg_catalog.pg_namespace dn ON (dc.relnamespace=dn.oid AND dn.nspname='pg_catalog')  WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 AND NOT a.attisdropped  AND n.nspname LIKE 'public' AND c.relname LIKE 'sample') c WHERE true  AND attname LIKE '%' ORDER BY nspname,c.relname,attnum",
        )
        .await;
        let columns: Vec<_> = rows.iter().map(|r| (r[2].clone(), r[8].clone())).collect();
        assert_eq!(
            columns,
            vec![
                (Some("id".to_string()), Some("1".to_string())),
                (Some("name".to_string()), Some("2".to_string()))
            ]
        );
        // pgjdbc's `getTypeInfo`.
        let rows = simple_rows(
            &client,
            "SELECT typinput='pg_catalog.array_in'::regproc as is_array, typtype, typname, pg_type.oid   FROM pg_catalog.pg_type   LEFT JOIN (select ns.oid as nspoid, ns.nspname, r.r           from pg_namespace as ns           join ( select s.r, (current_schemas(false))[s.r] as nspname                    from generate_series(1, array_upper(current_schemas(false), 1)) as s(r) ) as r          using ( nspname )        ) as sp     ON sp.nspoid = typnamespace  ORDER BY sp.r, pg_type.oid DESC",
        )
        .await;
        assert!(
            rows.iter()
                .any(|r| r[2].as_deref() == Some("_int4") && r[0].as_deref() == Some("t"))
        );
        // psql's `\d+ sample`.
        let rows = simple_rows(
            &client,
            "SELECT c.relchecks, c.relkind, c.relhasindex, pg_catalog.array_to_string(c.reloptions || array(select 'toast.' || x from pg_catalog.unnest(tc.reloptions) x), ', ') \
             , c.relpersistence, am.amname \
             FROM pg_catalog.pg_class c \
             LEFT JOIN pg_catalog.pg_class tc ON (c.reltoastrelid = tc.oid) \
             LEFT JOIN pg_catalog.pg_am am ON (c.relam = am.oid) \
             WHERE c.oid = 'sample'::regclass",
        )
        .await;
        assert_eq!(rows, vec![texts(&["0", "r", "f", "", "p", "heap"])]);
    });
}
