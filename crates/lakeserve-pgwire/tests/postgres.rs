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
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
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
use lakeserve_spark_connect::auth::{
    Password, read_password_files, scram_file, write_password_files,
};
use lakeserve_spark_connect::entrypoint::{Endpoint, ServerServices, serve_with};
use lakeserve_spark_connect::server::SparkConnectServer;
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
fn parameters_and_results_keep_their_postgresql_types() {
    use tokio_postgres::types::{Format, FromSql, IsNull, ToSql, Type, to_sql_checked};

    type BoxError = Box<dyn std::error::Error + Sync + Send>;

    /// A parameter's bytes as a client sends them, in either format.
    #[derive(Debug)]
    struct Param(&'static [u8], Format);

    impl ToSql for Param {
        fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, BoxError> {
            out.extend_from_slice(self.0);
            Ok(IsNull::No)
        }

        fn accepts(_: &Type) -> bool {
            true
        }

        fn encode_format(&self, _: &Type) -> Format {
            self.1
        }

        to_sql_checked!();
    }

    /// A result's bytes, whatever its type.
    struct Raw(Vec<u8>);

    impl<'a> FromSql<'a> for Raw {
        fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
            Ok(Raw(raw.to_vec()))
        }

        fn accepts(_: &Type) -> bool {
            true
        }
    }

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

                // A numeric's exponent sets its precision, and its special values fail.
                let numeric = client
                    .prepare_typed("SELECT $1", &[Type::NUMERIC])
                    .await
                    .unwrap();
                let rows = client
                    .query(&numeric, &[&Param(b"1e3", Format::Text)])
                    .await
                    .unwrap();
                assert_eq!(
                    rows[0].get::<_, Raw>(0).0,
                    [0, 1, 0, 0, 0, 0, 0, 0, 0x03, 0xe8]
                );
                let infinity: &'static [u8] = &[0, 0, 0, 0, 0xD0, 0, 0, 0];
                let error = client
                    .query(&numeric, &[&Param(infinity, Format::Binary)])
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");

                // A timestamptz without an offset is of the session's time zone.
                client
                    .batch_execute("SET TIME ZONE 'America/New_York'")
                    .await
                    .unwrap();
                let rows = client
                    .query_typed(
                        "SELECT $1",
                        &[(
                            &Param(b"2026-07-01 12:00:00", Format::Text),
                            Type::TIMESTAMPTZ,
                        )],
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    rows[0]
                        .get::<_, chrono::DateTime<chrono::Utc>>(0)
                        .to_rfc3339(),
                    "2026-07-01T16:00:00+00:00"
                );
                client.batch_execute("SET TIME ZONE 'UTC'").await.unwrap();

                // An interval's text is an interval, as the statement was described.
                let interval = client
                    .prepare_typed("SELECT $1", &[Type::INTERVAL])
                    .await
                    .unwrap();
                assert_eq!(interval.columns()[0].type_(), &Type::INTERVAL);
                let rows = client
                    .query(&interval, &[&Param(b"1 day 00:00:01", Format::Text)])
                    .await
                    .unwrap();
                let raw = rows[0].get::<_, Raw>(0).0;
                assert_eq!(raw.len(), 16, "{raw:?}");
                let micros = i64::from_be_bytes(raw[..8].try_into().unwrap());
                let days = i64::from(i32::from_be_bytes(raw[8..12].try_into().unwrap()));
                assert_eq!(micros + days * 86_400_000_000, 86_401_000_000);

                // Variants nested in arrays and maps are their JSON, and a map whose keys are
                // not strings is an array of entries.
                assert_eq!(
                    simple_rows(
                        &client,
                        "SELECT array(parse_json('\"red\"')), map('a', parse_json('[1]')), map(1, 5)"
                    )
                    .await,
                    vec![vec![
                        Some(r#"["red"]"#.to_string()),
                        Some(r#"{"a":[1]}"#.to_string()),
                        Some(r#"[{"key":1,"value":5}]"#.to_string()),
                    ]]
                );

                // A text value with a NUL fails after the rows before it, and the stream stays
                // whole for the next query.
                let error = client
                    .simple_query(
                        "SELECT decode(unhex(h), 'UTF-8') FROM VALUES ('41'), ('410042') AS t(h)",
                    )
                    .await
                    .unwrap_err();
                assert_eq!(
                    code(&error),
                    SqlState::CHARACTER_NOT_IN_REPERTOIRE,
                    "{error:?}"
                );
                let error = client
                    .query("SELECT decode(unhex('410042'), 'UTF-8')", &[])
                    .await
                    .unwrap_err();
                assert_eq!(
                    code(&error),
                    SqlState::CHARACTER_NOT_IN_REPERTOIRE,
                    "{error:?}"
                );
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

/// The SQLSTATE that `sql` fails with as a simple query.
async fn fails(client: &Client, sql: &str) -> SqlState {
    match client.simple_query(sql).await {
        Ok(_) => panic!("{sql}: succeeded"),
        Err(error) => code(&error),
    }
}

#[test]
fn postgresql_syntax_settings_and_transactions_keep_their_meaning() {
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
                let one = |rows: Vec<Vec<Option<String>>>| rows[0][0].clone();

                // A CHECK's comparison drops neither the constraint's neighbours nor columns.
                client
                    .batch_execute(
                        "CREATE TABLE checked (a int, CHECK (a < 4), b text NOT NULL, \
                         c int DEFAULT NULL, d int, PRIMARY KEY (a, d))",
                    )
                    .await
                    .unwrap();
                client
                    .batch_execute("INSERT INTO checked (a, b, c, d) VALUES (1, 'x', NULL, 2)")
                    .await
                    .unwrap();
                assert_eq!(
                    simple_rows(&client, "SELECT b, c FROM checked").await,
                    vec![vec![Some("x".to_string()), None]]
                );
                // The table's primary key made its columns NOT NULL.
                let nullable = simple_rows(
                    &client,
                    "SELECT column_name, is_nullable FROM information_schema.columns \
                     WHERE table_name = 'checked' ORDER BY ordinal_position",
                )
                .await;
                assert_eq!(nullable[0][1].as_deref(), Some("NO"), "{nullable:?}");
                assert_eq!(nullable[1][1].as_deref(), Some("NO"), "{nullable:?}");
                assert_eq!(nullable[2][1].as_deref(), Some("YES"), "{nullable:?}");
                assert_eq!(nullable[3][1].as_deref(), Some("NO"), "{nullable:?}");

                // CAST maps types as `::` does, for values and parameters.
                let row = client
                    .query_one("SELECT CAST(200 AS int8), 200::int8", &[])
                    .await
                    .unwrap();
                assert_eq!(row.get::<_, i64>(0), 200);
                let statement = client.prepare("SELECT CAST($1 AS int8)").await.unwrap();
                assert_eq!(statement.params(), &[tokio_postgres::types::Type::INT8]);
                assert_eq!(
                    statement.columns()[0].type_(),
                    &tokio_postgres::types::Type::INT8
                );
                let statement = client.prepare("SELECT $1::oid").await.unwrap();
                assert_eq!(statement.params(), &[tokio_postgres::types::Type::OID]);

                // ANY's operand is whole, or the statement fails; regex keeps tokens apart.
                assert_eq!(
                    fails(&client, "SELECT 1+2 = ANY(ARRAY[3])").await,
                    SqlState::FEATURE_NOT_SUPPORTED
                );
                assert_eq!(
                    one(simple_rows(&client, "SELECT (1+2) = ANY(ARRAY[3])").await).as_deref(),
                    Some("t")
                );
                assert_eq!(
                    one(simple_rows(
                        &client,
                        "SELECT count(*) FROM (SELECT 'ax' AS id) s WHERE id~'x'"
                    )
                    .await)
                    .as_deref(),
                    Some("1")
                );

                // array_agg keeps NULLs, and has no rows to aggregate in an empty group.
                assert_eq!(
                    one(simple_rows(
                        &client,
                        "SELECT array_agg(x) FROM (VALUES (1), (NULL), (2)) AS v(x)",
                    )
                    .await)
                    .as_deref(),
                    Some("{1,NULL,2}")
                );
                assert_eq!(
                    simple_rows(
                        &client,
                        "SELECT array_agg(x) FROM (VALUES (1)) AS v(x) WHERE x > 1"
                    )
                    .await,
                    vec![vec![None]]
                );

                // Prefixed strings keep their values.
                assert_eq!(
                    simple_rows(
                        &client,
                        r"SELECT N'x', E'\xC3\xA9', U&'d!0061ta' UESCAPE '!'"
                    )
                    .await,
                    vec![vec![
                        Some("x".to_string()),
                        Some("é".to_string()),
                        Some("data".to_string())
                    ]]
                );
                assert_eq!(
                    fails(&client, r"SELECT E'\xC3'").await,
                    SqlState::CHARACTER_NOT_IN_REPERTOIRE
                );

                // `public` as an alias is not the schema; unquoted aliases fold.
                assert_eq!(
                    one(
                        simple_rows(&client, "SELECT public.id FROM (SELECT 1 AS id) AS public")
                            .await
                    )
                    .as_deref(),
                    Some("1")
                );
                let statement = client
                    .prepare(r#"SELECT 1 AS MixedName, 2 AS "Kept""#)
                    .await
                    .unwrap();
                assert_eq!(statement.columns()[0].name(), "mixedname");
                assert_eq!(statement.columns()[1].name(), "Kept");

                // A column aliased `returning` is not the clause.
                client
                    .batch_execute("CREATE TABLE ret (returning int)")
                    .await
                    .unwrap();
                client
                    .batch_execute("INSERT INTO ret SELECT 7 AS returning")
                    .await
                    .unwrap();

                // Settings that Lakeserve cannot honour fail; set_config's settings are real.
                assert_eq!(
                    fails(&client, "SET standard_conforming_strings = off").await,
                    SqlState::FEATURE_NOT_SUPPORTED
                );

                // SET LOCAL ends with its transaction; ROLLBACK undoes SET.
                client
                    .batch_execute("BEGIN; SET LOCAL application_name = 'local'")
                    .await
                    .unwrap();
                assert_eq!(
                    one(simple_rows(&client, "SHOW application_name").await).as_deref(),
                    Some("local")
                );
                client.batch_execute("COMMIT").await.unwrap();
                assert_eq!(
                    one(simple_rows(&client, "SHOW application_name").await).as_deref(),
                    Some("")
                );
                client
                    .batch_execute("BEGIN; SET application_name = 'undone'; ROLLBACK")
                    .await
                    .unwrap();
                assert_eq!(
                    one(simple_rows(&client, "SHOW application_name").await).as_deref(),
                    Some("")
                );

                // A read-only transaction refuses writes, also after AND CHAIN.
                client.batch_execute("BEGIN READ ONLY").await.unwrap();
                assert_eq!(
                    fails(&client, "INSERT INTO ret VALUES (1)").await,
                    SqlState::READ_ONLY_SQL_TRANSACTION
                );
                client.batch_execute("ROLLBACK AND CHAIN").await.unwrap();
                assert_eq!(
                    one(simple_rows(&client, "SHOW transaction_read_only").await).as_deref(),
                    Some("on")
                );
                assert_eq!(
                    fails(&client, "INSERT INTO ret VALUES (1)").await,
                    SqlState::READ_ONLY_SQL_TRANSACTION
                );
                client.batch_execute("ROLLBACK").await.unwrap();
                assert_eq!(
                    fails(&client, "BEGIN ISOLATION LEVEL SERIALIZABLE").await,
                    SqlState::FEATURE_NOT_SUPPORTED
                );

                // Savepoints: exact when nothing was written after them, refused otherwise.
                {
                    let mut transaction = client.transaction().await.unwrap();
                    let nested = transaction.transaction().await.unwrap();
                    nested.batch_execute("SELECT 1").await.unwrap();
                    nested.rollback().await.unwrap();
                    let nested = transaction.transaction().await.unwrap();
                    nested.commit().await.unwrap();
                    transaction.commit().await.unwrap();
                }
                client
                    .batch_execute("BEGIN; SAVEPOINT a; INSERT INTO ret VALUES (2)")
                    .await
                    .unwrap();
                assert_eq!(
                    fails(&client, "ROLLBACK TO SAVEPOINT a").await,
                    SqlState::FEATURE_NOT_SUPPORTED
                );
                client.batch_execute("ROLLBACK").await.unwrap();
                client.batch_execute("BEGIN").await.unwrap();
                assert_eq!(
                    fails(&client, "ROLLBACK TO SAVEPOINT nowhere").await,
                    SqlState::from_code("3B001")
                );
                client.batch_execute("ROLLBACK").await.unwrap();

                // RESET search_path returns to the database the session started in, a failed
                // change leaves it as it was, and DISCARD ALL starts a new session.
                for sql in [
                    "CREATE DATABASE analytics",
                    "CREATE TABLE analytics.only_here (a INT)",
                    "CREATE TEMPORARY VIEW temporary_one AS SELECT 1 AS x",
                ] {
                    client.batch_execute(sql).await.unwrap();
                }
                client
                    .batch_execute("SET search_path = analytics")
                    .await
                    .unwrap();
                assert!(
                    simple_rows(&client, "SELECT * FROM only_here")
                        .await
                        .is_empty()
                );
                client.batch_execute("RESET search_path").await.unwrap();
                assert_eq!(
                    fails(&client, "SELECT * FROM only_here").await,
                    SqlState::UNDEFINED_TABLE
                );
                fails(&client, "SET search_path = no_such_database").await;
                assert_eq!(
                    one(simple_rows(&client, "SHOW search_path").await).as_deref(),
                    Some("\"$user\", public")
                );
                client
                    .batch_execute("SET search_path = analytics")
                    .await
                    .unwrap();
                client.batch_execute("DISCARD ALL").await.unwrap();
                assert_eq!(
                    fails(&client, "SELECT * FROM only_here").await,
                    SqlState::UNDEFINED_TABLE
                );
                assert_eq!(
                    fails(&client, "SELECT * FROM temporary_one").await,
                    SqlState::UNDEFINED_TABLE
                );
                assert_eq!(
                    one(simple_rows(&client, "SELECT count(*) FROM checked").await).as_deref(),
                    Some("1")
                );
                client.batch_execute("BEGIN").await.unwrap();
                assert_eq!(
                    fails(&client, "DISCARD ALL").await,
                    SqlState::ACTIVE_SQL_TRANSACTION
                );
                client.batch_execute("ROLLBACK").await.unwrap();
            },
        ),
    );
}

/// The configuration of [`config`] with `change` made to it.
fn config_with(dir: &Path, change: impl FnOnce(&mut AppConfig)) -> Arc<AppConfig> {
    let mut config = (*config(dir, &[])).clone();
    change(&mut config);
    Arc::new(config)
}

/// Serves the PostgreSQL endpoint as [`with_server`] does, and runs `test` with its address and
/// the server behind it.
async fn with_server_handle<F, Fut>(config: Arc<AppConfig>, pg: PgEndpoint, test: F)
where
    F: FnOnce(SocketAddr, Arc<SparkConnectServer>) -> Fut,
    Fut: Future<Output = ()>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = pg_listener.local_addr().unwrap();
    let services = ServerServices {
        runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
        resources: Default::default(),
        job_runners: Box::new(LocalJobs),
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password: None,
    };
    let (server_tx, server_rx) = tokio::sync::oneshot::channel();
    let inner = endpoint(pg_listener, pg);
    let endpoint: Endpoint = Box::new(move |server, authenticator, shutdown| {
        let _ = server_tx.send(Arc::clone(&server));
        inner(server, authenticator, shutdown)
    });
    let test = async move {
        let server = server_rx.await.unwrap();
        tokio::time::timeout(TIMEOUT, test(address, server))
            .await
            .expect("the test timed out");
    };
    serve_with(listener, None, vec![endpoint], test, config, services)
        .await
        .unwrap();
}

#[test]
fn a_driver_authenticates_against_a_password_as_lakeserve_provisions_it() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    // As `lakeserve password` and `lakeserve start` write it, and `coordinator` reads it.
    write_password_files(&file, &Password::new("open sesame").unwrap()).unwrap();
    assert!(scram_file(&file).exists());
    let config = config(dir.path(), &[]);
    let url = |address: SocketAddr, password: &str| {
        format!(
            "host={} port={} user=tester dbname=default password='{password}'",
            address.ip(),
            address.port()
        )
    };
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            Some(read_password_files(&file).unwrap()),
            |address| async move {
                let (client, connection) =
                    tokio_postgres::connect(&url(address, "open sesame"), NoTls)
                        .await
                        .unwrap();
                tokio::spawn(connection);
                assert_eq!(
                    simple_rows(&client, "SELECT 1").await,
                    vec![vec![Some("1".to_string())]]
                );
                let error = tokio_postgres::connect(&url(address, "open sesam"), NoTls)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(code(&error), SqlState::INVALID_PASSWORD, "{error:?}");
            },
        ),
    );

    // A password file from before Lakeserve wrote SCRAM verifiers: PostgreSQL clients are told
    // what the operator must do, and the password itself is still checked in clear if asked.
    std::fs::remove_file(scram_file(&file)).unwrap();
    for method in [PasswordAuth::Scram, PasswordAuth::Password] {
        run(
            &config,
            with_server(
                Arc::clone(&config),
                Box::new(LocalJobs),
                PgEndpoint {
                    password_auth: method,
                    ..Default::default()
                },
                Some(read_password_files(&file).unwrap()),
                |address| async move {
                    let connected =
                        tokio_postgres::connect(&url(address, "open sesame"), NoTls).await;
                    match method {
                        PasswordAuth::Scram => {
                            let error = connected.err().unwrap();
                            assert_eq!(
                                code(&error),
                                SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
                                "{error:?}"
                            );
                            let message = error.as_db_error().unwrap().message().to_string();
                            assert!(message.contains("lakeserve password --file"), "{message}");
                        }
                        PasswordAuth::Password => {
                            let (client, connection) = connected.unwrap();
                            tokio::spawn(connection);
                            assert_eq!(
                                simple_rows(&client, "SELECT 1").await,
                                vec![vec![Some("1".to_string())]]
                            );
                        }
                    }
                },
            ),
        );
    }
}

#[test]
fn an_open_connection_keeps_its_session_however_long_it_is_idle() {
    let dir = tempfile::tempdir().unwrap();
    let config = config_with(dir.path(), |config| {
        config.spark.session_timeout_secs = 1;
        config.spark.max_sessions = 1;
    });
    run(
        &config,
        with_server_handle(
            Arc::clone(&config),
            PgEndpoint::default(),
            |address, server| async move {
                let client = connect(address, "").await;
                client
                    .batch_execute("CREATE TEMPORARY VIEW kept AS SELECT 42 AS n")
                    .await
                    .unwrap();
                // Idle beyond the session timeout, and past the delay after which a session is
                // closed for a new one, which the only session the server may run is not.
                tokio::time::sleep(Duration::from_secs(3)).await;
                let error = tokio_postgres::connect(
                    &format!(
                        "host={} port={} user=tester dbname=default",
                        address.ip(),
                        address.port()
                    ),
                    NoTls,
                )
                .await
                .err()
                .unwrap();
                assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS, "{error:?}");
                assert_eq!(
                    simple_rows(&client, "SELECT n FROM kept").await,
                    vec![vec![Some("42".to_string())]]
                );

                // A session closed under its connection ends the connection, clearly.
                for context in server.session_manager().running_contexts().unwrap() {
                    context
                        .extension::<ActivityTracker>()
                        .unwrap()
                        .mark_closed();
                }
                let error = client.simple_query("SELECT 1").await.err().unwrap();
                assert_eq!(code(&error), SqlState::ADMIN_SHUTDOWN, "{error:?}");
                assert!(client.is_closed());
            },
        ),
    );
}

#[test]
fn a_stopping_server_lets_postgresql_statements_run_for_its_grace_period() {
    let dir = tempfile::tempdir().unwrap();
    let grace = Duration::from_secs(2);
    let config = config_with(dir.path(), |config| {
        config.spark.shutdown_grace_secs = grace.as_secs();
    });
    let outcome = Arc::new(std::sync::Mutex::new(None));
    let stopped_at = Arc::new(std::sync::Mutex::new(None));
    let late = Arc::new(std::sync::Mutex::new(None));
    let started = std::time::Instant::now();
    run(&config, {
        let (outcome, stopped_at, late) = (
            Arc::clone(&outcome),
            Arc::clone(&stopped_at),
            Arc::clone(&late),
        );
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move {
                let client = connect(address, "").await;
                tokio::spawn(async move {
                    let result = client
                        .simple_query("SELECT sum(id) FROM range(1000000000000)")
                        .await;
                    let failed = result.err().map(|error| code(&error));
                    *outcome.lock().unwrap() = Some((std::time::Instant::now(), failed));
                });
                // A client that connects once the server stops is refused.
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    let connected = tokio_postgres::connect(
                        &format!(
                            "host={} port={} user=tester dbname=default",
                            address.ip(),
                            address.port()
                        ),
                        NoTls,
                    )
                    .await;
                    *late.lock().unwrap() = Some(connected.is_ok());
                });
                tokio::time::sleep(Duration::from_millis(500)).await;
                *stopped_at.lock().unwrap() = Some(std::time::Instant::now());
            },
        )
    });
    let finished = std::time::Instant::now();
    let stopped_at = stopped_at.lock().unwrap().unwrap();
    // The statement ran on for the grace period, and was then interrupted.
    let (ended, failed) = outcome.lock().unwrap().take().unwrap();
    assert_eq!(failed, Some(SqlState::QUERY_CANCELED));
    assert!(
        ended >= stopped_at + grace - Duration::from_millis(200),
        "interrupted {:?} after the server was told to stop",
        ended - stopped_at
    );
    assert!(finished >= stopped_at + grace - Duration::from_millis(200));
    assert!(finished - started < Duration::from_secs(30));
    assert_eq!(*late.lock().unwrap(), Some(false));
}
