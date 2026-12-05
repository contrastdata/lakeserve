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

/// A client that speaks the protocol by hand, for what drivers do not send.
struct Raw {
    stream: tokio::net::TcpStream,
}

/// A NUL-terminated string, as the protocol writes strings.
fn cstr(s: &str) -> Vec<u8> {
    let mut bytes = s.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

impl Raw {
    /// Connects with the protocol `3.minor`, and reads what the server sends up to its first
    /// `ReadyForQuery`, or its first error.
    async fn connect(address: SocketAddr, minor: u32) -> (Raw, Vec<(u8, Vec<u8>)>) {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let mut body = (3u32 << 16 | minor).to_be_bytes().to_vec();
        body.extend(cstr("user"));
        body.extend(cstr("tester"));
        body.extend(cstr("database"));
        body.extend(cstr("default"));
        body.push(0);
        let mut packet = ((body.len() + 4) as u32).to_be_bytes().to_vec();
        packet.extend(body);
        stream.write_all(&packet).await.unwrap();
        let mut raw = Raw { stream };
        let mut messages = Vec::new();
        loop {
            let message = raw.read().await;
            let tag = message.0;
            messages.push(message);
            if tag == b'Z' || tag == b'E' {
                return (raw, messages);
            }
        }
    }

    async fn send(&mut self, tag: u8, body: &[u8]) {
        use tokio::io::AsyncWriteExt;
        let mut message = vec![tag];
        message.extend(((body.len() + 4) as u32).to_be_bytes());
        message.extend(body);
        self.stream.write_all(&message).await.unwrap();
    }

    async fn read(&mut self) -> (u8, Vec<u8>) {
        use tokio::io::AsyncReadExt;
        let mut head = [0u8; 5];
        self.stream.read_exact(&mut head).await.unwrap();
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        self.stream.read_exact(&mut body).await.unwrap();
        (head[0], body)
    }

    /// The messages up to `ReadyForQuery`: their tags, and the SQLSTATE of each error.
    async fn cycle(&mut self) -> (String, Vec<String>) {
        let mut tags = String::new();
        let mut codes = Vec::new();
        loop {
            let (tag, body) = self.read().await;
            tags.push(char::from(tag));
            if tag == b'E' {
                let mut fields = body.split(|b| *b == 0);
                codes.extend(fields.by_ref().find_map(|field| {
                    field
                        .strip_prefix(b"C")
                        .map(|code| String::from_utf8_lossy(code).into_owned())
                }));
            }
            if tag == b'Z' {
                return (tags, codes);
            }
        }
    }

    async fn parse(&mut self, name: &str, sql: &str) {
        let mut body = cstr(name);
        body.extend(cstr(sql));
        body.extend(0u16.to_be_bytes());
        self.send(b'P', &body).await;
    }

    async fn bind(&mut self, portal: &str, statement: &str, result_formats: &[i16]) {
        let mut body = cstr(portal);
        body.extend(cstr(statement));
        body.extend(0u16.to_be_bytes());
        body.extend(0u16.to_be_bytes());
        body.extend((result_formats.len() as u16).to_be_bytes());
        for format in result_formats {
            body.extend(format.to_be_bytes());
        }
        self.send(b'B', &body).await;
    }

    async fn execute(&mut self, portal: &str) {
        let mut body = cstr(portal);
        body.extend(0i32.to_be_bytes());
        self.send(b'E', &body).await;
    }

    async fn sync(&mut self) {
        self.send(b'S', &[]).await;
    }

    async fn query(&mut self, sql: &str) {
        self.send(b'Q', &cstr(sql)).await;
    }
}

#[test]
fn the_extended_protocol_recovers_and_refuses_as_postgresql_does() {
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
                let (mut raw, messages) = Raw::connect(address, 0).await;
                assert_eq!(messages.last().unwrap().0, b'Z', "{messages:?}");
                assert!(messages.iter().all(|(tag, _)| *tag != b'v'));

                // After an error, a pipelined simple query is discarded up to the `Sync`.
                let mut describe = vec![b'S'];
                describe.extend(cstr("missing"));
                raw.send(b'D', &describe).await;
                raw.query("SHOW application_name").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["26000".to_string()])
                );
                raw.query("SELECT 1").await;
                assert_eq!(raw.cycle().await.0, "TDCZ");

                // A function call fails at once, in a cycle of its own.
                let mut call = 1u32.to_be_bytes().to_vec();
                call.extend(0u16.to_be_bytes());
                call.extend(0u16.to_be_bytes());
                call.extend(0u16.to_be_bytes());
                raw.send(b'F', &call).await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["0A000".to_string()])
                );

                // A statement with a semicolon after it is that statement.
                raw.parse("", "SHOW application_name;").await;
                raw.bind("", "", &[]).await;
                raw.execute("").await;
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "12DCZ");

                // Formats are checked.
                raw.parse("one", "SELECT 1").await;
                raw.bind("", "one", &[2]).await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("1EZ".to_string(), vec!["22023".to_string()])
                );
                raw.bind("", "one", &[0, 1]).await;
                raw.execute("").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("2EZ".to_string(), vec!["08P01".to_string()])
                );

                // A named portal is not bound twice.
                raw.query("BEGIN").await;
                assert_eq!(raw.cycle().await.0, "CZ");
                raw.bind("p", "one", &[]).await;
                raw.bind("p", "one", &[]).await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("2EZ".to_string(), vec!["42P03".to_string()])
                );
                raw.query("ROLLBACK").await;
                assert_eq!(raw.cycle().await.0, "CZ");

                // A parameter number past the protocol's counts is refused before anything
                // is made of it.
                raw.parse("", "SELECT $4294967295").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["42P02".to_string()])
                );

                // A client of protocol 3.2 is told the server speaks 3.0.
                let (_raw, messages) = Raw::connect(address, 2).await;
                let (tag, body) = &messages[0];
                assert_eq!(*tag, b'v', "{messages:?}");
                assert_eq!(body[..4], 196_608u32.to_be_bytes());
                assert_eq!(messages.last().unwrap().0, b'Z', "{messages:?}");
            },
        ),
    );
}

#[test]
fn statements_keep_their_shapes_results_and_transactions() {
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
                let mut client = connect(address, "").await;

                // A prepared statement whose result type changed fails rather than send rows
                // that the client decodes by the old type.
                client
                    .batch_execute("CREATE TABLE ct (n INT)")
                    .await
                    .unwrap();
                client
                    .batch_execute("INSERT INTO ct VALUES (1)")
                    .await
                    .unwrap();
                let statement = client.prepare("SELECT n FROM ct").await.unwrap();
                let rows = client.query(&statement, &[]).await.unwrap();
                assert_eq!(rows[0].get::<_, i32>(0), 1);
                client.batch_execute("DROP TABLE ct").await.unwrap();
                client
                    .batch_execute("CREATE TABLE ct (n REAL)")
                    .await
                    .unwrap();
                client
                    .batch_execute("INSERT INTO ct VALUES (1)")
                    .await
                    .unwrap();
                let error = client.query(&statement, &[]).await.unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");

                // Describing EXPLAIN ANALYZE does not run what it explains.
                client
                    .batch_execute("CREATE TABLE e (a INT)")
                    .await
                    .unwrap();
                if let Ok(explain) = client
                    .prepare("EXPLAIN ANALYZE INSERT INTO e VALUES (1)")
                    .await
                {
                    assert_eq!(explain.columns()[0].name(), "plan");
                }
                if let Ok(explain) = client.prepare("EXPLAIN INSERT INTO e VALUES (1)").await {
                    assert_eq!(explain.columns()[0].name(), "plan");
                }
                assert_eq!(
                    simple_rows(&client, "SELECT count(*) FROM e").await,
                    vec![vec![Some("0".to_string())]]
                );

                // A write that starts with WITH is a write.
                client
                    .batch_execute("CREATE TABLE w (a INT)")
                    .await
                    .unwrap();
                let error = client
                    .batch_execute(
                        "WITH s AS (SELECT 1 AS a) INSERT INTO w SELECT a FROM s; \
                         WITH s AS (SELECT 2 AS a) INSERT INTO w SELECT a FROM s",
                    )
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
                client.batch_execute("BEGIN").await.unwrap();
                client
                    .batch_execute("WITH s AS (SELECT 1 AS a) INSERT INTO w SELECT a FROM s")
                    .await
                    .unwrap();
                let error = client
                    .batch_execute("WITH s AS (SELECT 2 AS a) INSERT INTO w SELECT a FROM s")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
                client.batch_execute("ROLLBACK").await.unwrap();
                assert_eq!(
                    simple_rows(&client, "SELECT count(*) FROM w").await,
                    vec![vec![Some("1".to_string())]]
                );

                // A query in parentheses returns its rows.
                assert_eq!(
                    simple_rows(&client, "(SELECT 1) UNION ALL (SELECT 2) ORDER BY 1").await,
                    vec![vec![Some("1".to_string())], vec![Some("2".to_string())]]
                );
                let rows = client
                    .query("(SELECT 1 AS a) UNION ALL (SELECT 2)", &[])
                    .await
                    .unwrap();
                assert_eq!(rows.len(), 2);

                // Savepoints, which Lakeserve cannot roll back to, are refused.
                client.batch_execute("BEGIN").await.unwrap();
                let error = client.batch_execute("SAVEPOINT p").await.unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
                let error = client.batch_execute("ROLLBACK TO p").await.unwrap_err();
                assert_eq!(
                    code(&error),
                    SqlState::IN_FAILED_SQL_TRANSACTION,
                    "{error:?}"
                );
                client.batch_execute("ROLLBACK").await.unwrap();

                // A value that cannot be encoded fails its statement, and leaves the
                // connection in step.
                let error = client
                    .simple_query("SELECT date_from_unix_date(100000000)")
                    .await
                    .unwrap_err();
                assert!(error.code().is_some(), "{error:?}");
                assert_eq!(
                    simple_rows(&client, "SELECT 3").await,
                    vec![vec![Some("3".to_string())]]
                );

                // A session command's portal sends rows a few at a time.
                let transaction = client.transaction().await.unwrap();
                let show = transaction.prepare("SHOW ALL").await.unwrap();
                let portal = transaction.bind(&show, &[]).await.unwrap();
                assert_eq!(transaction.query_portal(&portal, 1).await.unwrap().len(), 1);
                assert_eq!(transaction.query_portal(&portal, 2).await.unwrap().len(), 2);

                // The end of a transaction closes its portals.
                let ids = transaction
                    .prepare("SELECT id FROM range(5) ORDER BY id")
                    .await
                    .unwrap();
                let portal = transaction.bind(&ids, &[]).await.unwrap();
                assert_eq!(transaction.query_portal(&portal, 1).await.unwrap().len(), 1);
                transaction.batch_execute("COMMIT").await.unwrap();
                let error = transaction.query_portal(&portal, 1).await.unwrap_err();
                assert_eq!(code(&error), SqlState::INVALID_CURSOR_NAME, "{error:?}");
                drop(transaction);
                assert_eq!(
                    simple_rows(&client, "SELECT 4").await,
                    vec![vec![Some("4".to_string())]]
                );
            },
        ),
    );
}

#[test]
fn startup_selects_the_database_before_its_settings() {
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
                    .batch_execute("CREATE SCHEMA analytics")
                    .await
                    .unwrap();
                client
                    .batch_execute("CREATE TABLE analytics.only_here (a INT)")
                    .await
                    .unwrap();
                client
                    .batch_execute("INSERT INTO analytics.only_here VALUES (7)")
                    .await
                    .unwrap();

                let analytics = connect(address, "options='-c search_path=analytics'").await;
                assert_eq!(
                    simple_rows(&analytics, "SHOW search_path").await,
                    vec![vec![Some("analytics".to_string())]]
                );
                assert_eq!(
                    simple_rows(&analytics, "SELECT a FROM only_here").await,
                    vec![vec![Some("7".to_string())]]
                );

                // A setting that is not valid fails the startup.
                let url = |extra: &str| {
                    format!(
                        "host={} port={} user=tester dbname=default {extra}",
                        address.ip(),
                        address.port()
                    )
                };
                let error = tokio_postgres::connect(&url("options='-c no_such_setting=1'"), NoTls)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(code(&error), SqlState::UNDEFINED_OBJECT, "{error:?}");
                let error =
                    tokio_postgres::connect(&url("options='-c TimeZone=Nowhere/Nothing'"), NoTls)
                        .await
                        .err()
                        .unwrap();
                assert_eq!(code(&error), SqlState::INVALID_PARAMETER_VALUE, "{error:?}");

                // A connection idle in its transaction past its timeout is closed.
                let idle = connect(address, "").await;
                idle.batch_execute("SET idle_in_transaction_session_timeout = 200")
                    .await
                    .unwrap();
                idle.batch_execute("BEGIN").await.unwrap();
                tokio::time::sleep(Duration::from_millis(1000)).await;
                assert!(idle.simple_query("SELECT 1").await.is_err());
                assert!(idle.is_closed());
            },
        ),
    );
}

/// A server configuration with a self-signed certificate for `localhost` in `dir`, and a
/// connector that trusts it.
fn tls_pair(
    dir: &Path,
) -> (
    Arc<rustls::ServerConfig>,
    tokio_postgres_rustls::MakeRustlsConnect,
) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    std::fs::write(dir.join("cert.pem"), certified.cert.pem()).unwrap();
    std::fs::write(dir.join("key.pem"), certified.signing_key.serialize_pem()).unwrap();
    let server =
        lakeserve_pgwire::tls::server_config(&dir.join("cert.pem"), &dir.join("key.pem")).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    (
        server,
        tokio_postgres_rustls::MakeRustlsConnect::new(client),
    )
}

#[test]
fn a_full_endpoint_cancels_refuses_and_frees_places() {
    let dir = tempfile::tempdir().unwrap();
    let (tls, connector) = tls_pair(dir.path());
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint {
                tls: Some(tls),
                max_connections: 1,
                ..Default::default()
            },
            None,
            |address| async move {
                let url = |extra: &str| {
                    format!(
                        "host=localhost port={} user=tester dbname=default {extra}",
                        address.port()
                    )
                };
                let (client, connection) = tokio_postgres::connect(&url(""), NoTls).await.unwrap();
                let connection = tokio::spawn(connection);
                assert_eq!(
                    simple_rows(&client, "SHOW max_connections").await,
                    vec![vec![Some("1".to_string())]]
                );

                // Others are refused, after TLS for those that ask for it.
                let error = tokio_postgres::connect(&url(""), NoTls)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS, "{error:?}");
                let error = tokio_postgres::connect(&url("sslmode=prefer"), connector.clone())
                    .await
                    .err()
                    .unwrap();
                assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS, "{error:?}");

                // A cancel request needs no place.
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
                drop(client);
                connection.await.unwrap().unwrap();

                // A client that goes away while its statement runs frees its place.
                let connect_again = || async {
                    for _ in 0..100 {
                        if let Ok((client, connection)) =
                            tokio_postgres::connect(&url(""), NoTls).await
                        {
                            return (client, tokio::spawn(connection));
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    panic!("the endpoint kept its only place");
                };
                let (client, connection) = connect_again().await;
                drop(client);
                connection.await.unwrap().unwrap();
                let mut raw = loop {
                    let (raw, messages) = Raw::connect(address, 0).await;
                    if messages.last().unwrap().0 == b'Z' {
                        break raw;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                };
                raw.query("SELECT sum(id) FROM range(1000000000000)").await;
                tokio::time::sleep(Duration::from_millis(500)).await;
                drop(raw);
                let (client, _connection) = connect_again().await;
                assert_eq!(
                    simple_rows(&client, "SELECT 5").await,
                    vec![vec![Some("5".to_string())]]
                );
            },
        ),
    );
}

#[test]
fn a_server_that_requires_tls_refuses_connections_in_clear() {
    let dir = tempfile::tempdir().unwrap();
    let (tls, connector) = tls_pair(dir.path());
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint {
                tls: Some(tls),
                require_tls: true,
                ..Default::default()
            },
            None,
            |address| async move {
                let url = |extra: &str| {
                    format!(
                        "host=localhost port={} user=tester dbname=default {extra}",
                        address.port()
                    )
                };
                let error = tokio_postgres::connect(&url("sslmode=disable"), NoTls)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(
                    code(&error),
                    SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
                    "{error:?}"
                );
                let (client, connection) =
                    tokio_postgres::connect(&url("sslmode=require"), connector)
                        .await
                        .unwrap();
                tokio::spawn(connection);
                assert_eq!(
                    simple_rows(&client, "SELECT 6").await,
                    vec![vec![Some("6".to_string())]]
                );
            },
        ),
    );
}
