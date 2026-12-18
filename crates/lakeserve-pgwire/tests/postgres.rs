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
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
use lakeserve_pgwire::{PasswordAuth, PgEndpoint, endpoint};
use lakeserve_session::error::SessionResult;
use lakeserve_session::runtime::ServerResources;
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
        resources: ServerResources {
            iceberg_cache: Arc::new(IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
                text_indexes: config.iceberg.text_indexes,
                ..Default::default()
            })),
            ..Default::default()
        },
        job_runners,
        admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
        queries: Arc::default(),
        password,
        inserts: None,
        maintenance: Default::default(),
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
                let days = i32::from_be_bytes(raw[8..12].try_into().unwrap());
                // The day stays a day, apart from the second.
                assert_eq!((days, micros), (1, 1_000_000));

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
fn a_prepared_numeric_keeps_its_description_whatever_precision_is_bound() {
    use tokio_postgres::types::{Format, FromSql, IsNull, ToSql, Type, to_sql_checked};

    type BoxError = Box<dyn std::error::Error + Sync + Send>;

    /// A numeric parameter in text, whose precision and scale are its own.
    #[derive(Debug)]
    struct Text(&'static str);

    impl ToSql for Text {
        fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, BoxError> {
            out.extend_from_slice(self.0.as_bytes());
            Ok(IsNull::No)
        }

        fn accepts(_: &Type) -> bool {
            true
        }

        fn encode_format(&self, _: &Type) -> Format {
            Format::Text
        }

        to_sql_checked!();
    }

    /// A numeric result, from PostgreSQL's binary format, as text.
    struct Numeric(String);

    impl<'a> FromSql<'a> for Numeric {
        fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
            let word = |i: usize| i16::from_be_bytes([raw[2 * i], raw[2 * i + 1]]);
            let (count, weight, sign, scale) = (word(0), word(1), word(2), word(3) as usize);
            let digit = |i: i32| {
                if i < 0 || i >= i32::from(count) {
                    0
                } else {
                    word(4 + i as usize)
                }
            };
            let mut text = if sign == 0x4000 {
                "-".to_string()
            } else {
                String::new()
            };
            if weight < 0 {
                text.push('0');
            }
            for i in 0..=i32::from(weight) {
                if i == 0 {
                    text.push_str(&digit(i).to_string());
                } else {
                    text.push_str(&format!("{:04}", digit(i)));
                }
            }
            if scale > 0 {
                let mut fraction = String::new();
                let mut i = i32::from(weight) + 1;
                while fraction.len() < scale {
                    fraction.push_str(&format!("{:04}", digit(i)));
                    i += 1;
                }
                fraction.truncate(scale);
                text.push('.');
                text.push_str(&fraction);
            }
            Ok(Numeric(text))
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::NUMERIC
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
                // Described with a null for its parameter, the column is a numeric of the widest
                // precision; bound, it has the precision of its value: the same type to a client,
                // which every execution must keep to.
                let typed = client
                    .prepare_typed("SELECT $1", &[Type::NUMERIC])
                    .await
                    .unwrap();
                let cast = client.prepare("SELECT $1::numeric").await.unwrap();
                // A bare `numeric` cast is a DECIMAL of a fixed scale, which pads the value.
                let unpadded = |text: String| {
                    if text.contains('.') {
                        text.trim_end_matches('0').trim_end_matches('.').to_string()
                    } else {
                        text
                    }
                };
                for (statement, padded) in [(&typed, false), (&cast, true)] {
                    assert_eq!(statement.params(), &[Type::NUMERIC]);
                    assert_eq!(statement.columns()[0].type_(), &Type::NUMERIC);
                    for value in ["1.5", "12345678901234.123456", "-0.001", "1.5"] {
                        let rows = client.query(statement, &[&Text(value)]).await.unwrap();
                        let got = rows[0].get::<_, Numeric>(0).0;
                        let got = if padded { unpadded(got) } else { got };
                        assert_eq!(got, value);
                    }
                    let rows = client.query(statement, &[&None::<Text>]).await.unwrap();
                    assert!(rows[0].get::<_, Option<Numeric>>(0).is_none());
                }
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
                // PostgreSQL's text of a double, a function of the coordinator's session alone,
                // is written on the coordinator.
                let rows = client
                    .query(
                        "SELECT k::text, (CAST(v AS DOUBLE) * 1e20)::text FROM events \
                         WHERE v = 3 OR v = 1001 ORDER BY v",
                        &[],
                    )
                    .await
                    .unwrap();
                let texts: Vec<(String, String)> =
                    rows.iter().map(|r| (r.get(0), r.get(1))).collect();
                assert_eq!(
                    texts,
                    vec![
                        ("3".to_string(), "3e+20".to_string()),
                        ("1".to_string(), "1.001e+23".to_string())
                    ]
                );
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
        inserts: None,
        maintenance: Default::default(),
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
                // The connection ends at once, without waiting for the client's next message
                // (its 57P01 is checked where the connection's end is read), and what the client
                // sends next finds it closed.
                for _ in 0..100 {
                    if client.is_closed() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                assert!(client.is_closed());
                let error = client.simple_query("SELECT 1").await.err().unwrap();
                assert!(error.is_closed(), "{error:?}");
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
    let (outcome_tx, outcome) = std::sync::mpsc::channel();
    let (late_tx, late) = std::sync::mpsc::channel();
    let mut stopped_at = None;
    let started = std::time::Instant::now();
    run(&config, {
        let stopped_at = &mut stopped_at;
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
                    outcome_tx
                        .send((std::time::Instant::now(), failed))
                        .unwrap();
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
                    late_tx.send(connected.is_ok()).unwrap();
                });
                tokio::time::sleep(Duration::from_millis(500)).await;
                *stopped_at = Some(std::time::Instant::now());
            },
        )
    });
    let finished = std::time::Instant::now();
    let stopped_at = stopped_at.unwrap();
    // The server can finish before the drivers consume the last messages.
    // Record shutdown first, then wait for both clients within the same deadline.
    let deadline = started + Duration::from_secs(30);
    let remaining = || deadline.saturating_duration_since(std::time::Instant::now());
    let (ended, failed) = outcome.recv_timeout(remaining()).unwrap();
    assert_eq!(failed, Some(SqlState::QUERY_CANCELED));
    assert!(
        ended >= stopped_at + grace - Duration::from_millis(200),
        "interrupted {:?} after the server was told to stop",
        ended - stopped_at
    );
    assert!(finished >= stopped_at + grace - Duration::from_millis(200));
    assert!(finished < deadline);
    assert!(!late.recv_timeout(remaining()).unwrap());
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

                // A savepoint rolls back to what it saw, but not past the block's write, which
                // Lakeserve committed as it ran: that is refused, and fails the transaction.
                client.batch_execute("BEGIN").await.unwrap();
                client.batch_execute("SAVEPOINT p").await.unwrap();
                client.batch_execute("ROLLBACK TO p").await.unwrap();
                client
                    .batch_execute("WITH s AS (SELECT 3 AS a) INSERT INTO w SELECT a FROM s")
                    .await
                    .unwrap();
                let error = client.batch_execute("ROLLBACK TO p").await.unwrap_err();
                assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
                let error = client.batch_execute("SELECT 1").await.unwrap_err();
                assert_eq!(
                    code(&error),
                    SqlState::IN_FAILED_SQL_TRANSACTION,
                    "{error:?}"
                );
                client.batch_execute("ROLLBACK").await.unwrap();

                // A value that cannot be encoded, a date past PostgreSQL's range, fails its
                // statement, and leaves the connection in step.
                let error = client
                    .simple_query("SELECT date_from_unix_date(2147483647)")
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

/// Runs `test` with a client of a server whose warehouse is empty.
fn with_client<F, Fut>(test: F)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = ()>,
{
    with_client_config(|_| {}, test);
}

fn with_client_config<F, Fut>(change: impl FnOnce(&mut AppConfig), test: F)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = ()>,
{
    let dir = tempfile::tempdir().unwrap();
    let config = config_with(dir.path(), change);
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
fn explicitly_disabled_text_indexes_explain_how_to_opt_in() {
    with_client_config(
        |config| config.iceberg.text_indexes = false,
        |client| async move {
            client
                .batch_execute("CREATE TABLE tickets (message TEXT)")
                .await
                .unwrap();
            let error = client
                .batch_execute("CREATE INDEX words ON tickets (message)")
                .await
                .unwrap_err();
            assert_eq!(code(&error), SqlState::SYNTAX_ERROR, "{error:?}");
            assert!(
                error
                    .as_db_error()
                    .unwrap()
                    .message()
                    .contains("USING text (message)")
            );
            let error = client
                .batch_execute("CREATE INDEX words ON tickets USING text (message)")
                .await
                .unwrap_err();
            assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
            let message = error.as_db_error().unwrap().message();
            assert!(
                message.contains("LAKESERVE_ICEBERG__TEXT_INDEXES=true"),
                "{message}"
            );
            assert!(
                simple_rows(&client, "SHOW INDEXES FROM tickets")
                    .await
                    .is_empty()
            );
        },
    );
}

#[test]
fn create_index_reports_the_required_type_and_a_working_statement() {
    with_client_config(
        |config| assert!(config.iceberg.text_indexes),
        |client| async move {
            client
                .batch_execute("CREATE TABLE tickets (message TEXT)")
                .await
                .unwrap();
            let create = "CREATE INDEX words ON tickets USING text (message)";
            let error = client
                .batch_execute("CREATE INDEX words ON tickets (message)")
                .await
                .unwrap_err();
            assert_eq!(code(&error), SqlState::SYNTAX_ERROR, "{error:?}");
            let message = error.as_db_error().unwrap().message();
            assert!(message.contains("requires an index type"), "{message}");
            assert!(message.contains(create), "{message}");
            client.batch_execute(create).await.unwrap();
            let row = client
                .query_one("SHOW INDEXES FROM tickets", &[])
                .await
                .unwrap();
            assert_eq!(row.get::<_, String>("index_name"), "words");
            assert_eq!(row.get::<_, String>("index_type"), "text");
            assert_eq!(row.get::<_, String>("column_name"), "message");

            let error = client
                .execute(
                    "CREATE INDEX IF NOT EXISTS words ON tickets USING btree (message)",
                    &[],
                )
                .await
                .unwrap_err();
            assert_eq!(code(&error), SqlState::FEATURE_NOT_SUPPORTED, "{error:?}");
            let message = error.as_db_error().unwrap().message();
            assert!(message.contains("Unknown index type 'btree'"), "{message}");
            assert!(message.contains("USING text (message)"), "{message}");
            client
                .batch_execute("DROP INDEX words ON tickets")
                .await
                .unwrap();
            assert!(
                simple_rows(&client, "SHOW INDEXES FROM tickets")
                    .await
                    .is_empty()
            );
        },
    );
}

#[test]
fn preparing_index_maintenance_does_no_work_and_executing_it_requires_a_write() {
    with_client_config(
        |config| assert!(config.iceberg.text_indexes),
        |client| async move {
            for sql in [
                "CREATE TABLE tickets (message TEXT)",
                "INSERT INTO tickets VALUES ('old ticket')",
                "CREATE INDEX words ON tickets USING text (message)",
            ] {
                client.batch_execute(sql).await.unwrap();
            }

            let alter = "ALTER TABLE tickets MATERIALIZE INDEX words";
            let call = "CALL system.materialize_index('tickets', 'words')";
            let report = client
                .prepare("SHOW INDEXES EXTENDED VERIFY FROM tickets")
                .await
                .unwrap();
            let build = client.prepare(alter).await.unwrap();
            let repeat = client.prepare(call).await.unwrap();
            let before = client.query_one(&report, &[]).await.unwrap();
            assert_eq!(before.get::<_, f64>("coverage_pct"), 0.0);
            for sql in [alter, call] {
                client.batch_execute("BEGIN READ ONLY").await.unwrap();
                assert_eq!(
                    fails(&client, sql).await,
                    SqlState::READ_ONLY_SQL_TRANSACTION
                );
                client.batch_execute("ROLLBACK").await.unwrap();
            }

            let built = client.query_one(&build, &[]).await.unwrap();
            assert_eq!(built.get::<_, i64>("built_files"), 1);
            let after = client.query_one(&report, &[]).await.unwrap();
            assert_eq!(after.get::<_, f64>("coverage_pct"), 100.0);
            assert_eq!(
                after.get::<_, i64>("snapshot_id"),
                built.get::<_, i64>("snapshot_id")
            );
            let noop = client.query_one(&repeat, &[]).await.unwrap();
            assert_eq!(noop.get::<_, i64>("selected_files"), 0);
            assert_eq!(noop.get::<_, Option<i64>>("snapshot_id"), None);
        },
    );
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
fn an_index_is_found_wherever_the_catalog_tells_of_it() {
    with_client(|client| async move {
        client
            .batch_execute("CREATE TABLE gprobe (id INT NOT NULL)")
            .await
            .unwrap();
        client
            .batch_execute("ALTER TABLE gprobe SET IDENTIFIER FIELDS id")
            .await
            .unwrap();
        for (sql, expected) in [
            (
                "SELECT relkind FROM pg_catalog.pg_class WHERE relname = 'gprobe_pkey'",
                vec![texts(&["i"])],
            ),
            (
                "SELECT 'gprobe_pkey'::regclass::text, 'public.gprobe_pkey'::regclass::oid = \
                 (SELECT indexrelid FROM pg_catalog.pg_index WHERE indrelid = 'gprobe'::regclass)",
                vec![texts(&["gprobe_pkey", "t"])],
            ),
            (
                "SELECT hasindexes FROM pg_catalog.pg_tables WHERE tablename = 'gprobe'",
                vec![texts(&["t"])],
            ),
            (
                "SELECT relname FROM pg_catalog.pg_class \
                 WHERE relkind = 'i' AND relnamespace = 'public'::regnamespace",
                vec![texts(&["gprobe_pkey"])],
            ),
            (
                "SELECT indexname FROM pg_catalog.pg_indexes WHERE tablename = 'gprobe'",
                vec![texts(&["gprobe_pkey"])],
            ),
        ] {
            assert_eq!(simple_rows(&client, sql).await, expected, "{sql}");
        }
        // An index outside the search path is named with its schema, as its table is.
        for sql in [
            "CREATE SCHEMA elsewhere",
            "CREATE TABLE elsewhere.gprobe (id INT NOT NULL)",
            "ALTER TABLE elsewhere.gprobe SET IDENTIFIER FIELDS id",
        ] {
            client.batch_execute(sql).await.unwrap();
        }
        assert_eq!(
            simple_rows(
                &client,
                "SELECT indrelid::regclass::text, indexrelid::regclass::text, \
                 indexrelid = 'elsewhere.gprobe_pkey'::regclass \
                 FROM pg_catalog.pg_index WHERE indrelid = 'elsewhere.gprobe'::regclass",
            )
            .await,
            vec![texts(&["elsewhere.gprobe", "elsewhere.gprobe_pkey", "t"])]
        );
    });
}

#[test]
fn queries_of_bi_tools_and_drivers_are_answered_as_postgresql_answers_them() {
    with_client(|client| async move {
        client
            .batch_execute("CREATE TABLE gtable (id INT)")
            .await
            .unwrap();
        for (sql, expected) in [
            // Metabase names and quotes with format().
            (
                "SELECT format('%I.%I', 'public', 'Mixed Case'), format('%L', 'it''s'), \
                 format('%s-%s', 1, NULL), format('%2$s %1$s|%-4s|', 'a', 'b')",
                vec![texts(&[
                    "public.\"Mixed Case\"",
                    "'it''s'",
                    "1-",
                    "b a|b   |",
                ])],
            ),
            (
                "SELECT parse_ident('public.\"Mixed Case\"')",
                vec![texts(&["{public,\"Mixed Case\"}"])],
            ),
            // Grafana's query builder lists the tables of the search path.
            (
                "select quote_ident(table_name) as \"table\" from information_schema.tables \
                 where quote_ident(table_schema) not in ('information_schema', 'pg_catalog', \
                 '_timescaledb_cache', '_timescaledb_catalog', '_timescaledb_internal', \
                 '_timescaledb_config', 'timescaledb_information', 'timescaledb_experimental') \
                 and table_type = 'BASE TABLE' and quote_ident(table_schema) IN (SELECT CASE \
                 WHEN trim(s[i]) = '\"$user\"' THEN user ELSE trim(s[i]) END FROM \
                 generate_series(array_lower(string_to_array(current_setting('search_path'),','),1), \
                 array_upper(string_to_array(current_setting('search_path'),','),1)) as i, \
                 string_to_array(current_setting('search_path'),',') s)",
                vec![texts(&["gtable"])],
            ),
            // pgAdmin's first statement.
            (
                "SELECT set_config('bytea_output','hex',false) FROM pg_show_all_settings() \
                 WHERE name = 'bytea_output'",
                vec![texts(&["hex"])],
            ),
            // pgjdbc's getSQLKeywords.
            (
                "SELECT count(*), count(*) FILTER (WHERE catcode = 'R') FROM pg_catalog.pg_get_keywords()",
                vec![texts(&["471", "78"])],
            ),
            // SQLAlchemy and DBeaver read settings the server does not have.
            (
                "SELECT current_setting('max_index_keys'), \
                 (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'default_table_access_method')",
                vec![texts(&["32", "heap"])],
            ),
            // DBeaver's navigator reads catalogs that have nothing to tell.
            (
                "SELECT (SELECT count(*) FROM pg_catalog.pg_aggregate), \
                 (SELECT count(*) FROM pg_catalog.pg_conversion), \
                 (SELECT count(*) FROM pg_catalog.pg_subscription WHERE subenabled), \
                 pg_catalog.pg_stat_get_numscans('gtable'::regclass)",
                vec![texts(&["0", "0", "0", "0"])],
            ),
            (
                "SELECT DISTINCT ON (nspname = 'public') nspname = 'public', nspname \
                 FROM pg_catalog.pg_namespace \
                 WHERE nspname IN ('public', 'pg_catalog', 'information_schema') \
                 ORDER BY nspname = 'public', nspname DESC",
                vec![texts(&["f", "pg_catalog"]), texts(&["t", "public"])],
            ),
        ] {
            assert_eq!(simple_rows(&client, sql).await, expected, "{sql}");
        }
        assert_eq!(
            fails(&client, "SELECT * FROM pg_catalog.pg_class, count(1)").await,
            SqlState::GROUPING_ERROR
        );
        assert_eq!(
            fails(
                &client,
                "SELECT oid FROM pg_catalog.pg_class UNION SELECT 'a'::text"
            )
            .await,
            SqlState::DATATYPE_MISMATCH
        );
    });
}

#[test]
fn regprocedure_names_functions_by_their_signatures() {
    with_client(|client| async move {
        assert_eq!(
            simple_rows(
                &client,
                "SELECT 'int4in(cstring)'::regprocedure::text, \
                 'pg_catalog.numeric_in(cstring, oid, integer)'::regprocedure::oid, \
                 1701::regprocedure::text, \
                 pg_catalog.to_regprocedure('int4in(text)') IS NULL",
            )
            .await,
            vec![texts(&[
                "int4in(cstring)",
                "1701",
                "numeric_in(cstring,oid,integer)",
                "t"
            ])]
        );
        for (sql, state) in [
            (
                "SELECT 'int4in'::regprocedure",
                SqlState::INVALID_TEXT_REPRESENTATION,
            ),
            (
                "SELECT 'int4in(integer)'::regprocedure",
                SqlState::UNDEFINED_FUNCTION,
            ),
            (
                "SELECT 'int4in(nosuchtype)'::regprocedure",
                SqlState::UNDEFINED_OBJECT,
            ),
        ] {
            assert_eq!(fails(&client, sql).await, state, "{sql}");
        }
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

#[test]
fn quoted_values_are_read_as_postgresql_reads_them() {
    with_client(|client| async move {
        client
            .batch_execute(
                "CREATE TABLE typed_values (i int, n numeric(5,2), b bytea, ia int[], ta text[])",
            )
            .await
            .unwrap();
        // A value PostgreSQL refuses is refused, whatever Spark's ANSI mode, and writes nothing.
        client
            .batch_execute("SET spark.sql.ansi.enabled = false")
            .await
            .unwrap();
        for (sql, state) in [
            (
                "INSERT INTO typed_values (i) VALUES ('not an integer')",
                SqlState::INVALID_TEXT_REPRESENTATION,
            ),
            (
                "INSERT INTO typed_values (n) VALUES ('1234.5')",
                SqlState::NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                "INSERT INTO typed_values (ia) VALUES ('{1,x}')",
                SqlState::INVALID_TEXT_REPRESENTATION,
            ),
            ("SELECT 'abc'::int", SqlState::INVALID_TEXT_REPRESENTATION),
        ] {
            assert_eq!(fails(&client, sql).await, state, "{sql}");
        }
        assert_eq!(
            simple_rows(&client, "SELECT count(*) FROM typed_values").await,
            vec![texts(&["0"])]
        );
        // bytea's escapes are its bytes, and an array's text its elements.
        affected(
            &client,
            r"INSERT INTO typed_values VALUES ('7', '12.345', '\x00ff', '{1,2,NULL}', '{}')",
        )
        .await;
        assert_eq!(
            simple_rows(
                &client,
                "SELECT i, n, b, octet_length(b), ia, ta FROM typed_values"
            )
            .await,
            vec![vec![
                Some("7".into()),
                Some("12.35".into()),
                Some(r"\x00ff".into()),
                Some("2".into()),
                Some("{1,2,NULL}".into()),
                Some("{}".into()),
            ]]
        );
        assert_eq!(
            simple_rows(
                &client,
                "SELECT '\\x00ff'::bytea, '{1,2}'::int[], CAST(0.0000000000000000001 AS numeric), \
                 (ARRAY[10,20])[1], (ARRAY[10,20])[0], (NULL::int) = ANY('{}'::int[])"
            )
            .await,
            vec![vec![
                Some(r"\x00ff".into()),
                Some("{1,2}".into()),
                Some("0.0000000000000000001".into()),
                Some("10".into()),
                None,
                Some("f".into()),
            ]]
        );
        assert_eq!(
            fails(&client, "SELECT CAST(1 AS numeric(60,40))").await,
            SqlState::FEATURE_NOT_SUPPORTED
        );
        // A timestamp without a time zone has its epoch as if at UTC, whatever the session's.
        client
            .batch_execute("SET TIME ZONE 'America/New_York'")
            .await
            .unwrap();
        assert_eq!(
            simple_rows(
                &client,
                "SELECT EXTRACT(EPOCH FROM TIMESTAMP '1970-01-01 00:00:00'), \
                 EXTRACT(EPOCH FROM TIMESTAMPTZ '1970-01-01 00:00:00+00'), \
                 date_part('epoch', INTERVAL '1 day'), to_timestamp(0) = TIMESTAMPTZ 'epoch'"
            )
            .await,
            vec![texts(&["0", "0", "86400", "t"])]
        );
        // Functions that Spark means otherwise keep PostgreSQL's meaning, or fail.
        assert_eq!(
            simple_rows(
                &client,
                "SELECT log(100), to_char(DATE '2024-12-30', 'YYYY-MM-DD'), \
                 to_char(DATE '2024-03-05', 'FMDay'), concat('a', NULL, 'b')"
            )
            .await,
            vec![texts(&["2", "2024-12-30", "Tuesday", "ab"])]
        );
        assert_eq!(
            fails(&client, "SELECT regexp_replace('aa', 'a', 'b')").await,
            SqlState::FEATURE_NOT_SUPPORTED
        );
        // Lakeserve comments on tables and columns.
        for sql in [
            "COMMENT ON TABLE typed_values IS 'typed'",
            "COMMENT ON COLUMN typed_values.i IS 'an int'",
        ] {
            client.batch_execute(sql).await.unwrap();
        }
        assert_eq!(
            simple_rows(
                &client,
                "SELECT obj_description('typed_values'::regclass), col_description('typed_values'::regclass, 1)"
            )
            .await,
            vec![texts(&["typed", "an int"])]
        );
        assert_eq!(
            fails(&client, "CREATE TABLE broken (, a int)").await,
            SqlState::SYNTAX_ERROR
        );
    });
}

#[test]
fn settings_and_bound_intervals_keep_postgresql_s_meaning() {
    use tokio_postgres::types::{Format, FromSql, IsNull, ToSql, Type, to_sql_checked};

    type BoxError = Box<dyn std::error::Error + Sync + Send>;

    #[derive(Debug)]
    struct Text(&'static str);

    impl ToSql for Text {
        fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, BoxError> {
            out.extend_from_slice(self.0.as_bytes());
            Ok(IsNull::No)
        }

        fn accepts(_: &Type) -> bool {
            true
        }

        fn encode_format(&self, _: &Type) -> Format {
            Format::Text
        }

        to_sql_checked!();
    }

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
                // asyncpg names the encoding `'utf-8'`, quotes included.
                let client = connect(address, r"options='-c client_encoding=\'utf-8\''").await;
                assert_eq!(
                    simple_rows(&client, "SHOW client_encoding").await,
                    vec![texts(&["UTF8"])]
                );
                // A bound interval keeps its days apart from its time, and one too long for
                // Lakeserve fails rather than becoming NULL.
                let interval = client
                    .prepare_typed("SELECT $1", &[Type::INTERVAL])
                    .await
                    .unwrap();
                for (text, expected) in [("1 day", (0, 1)), ("24 hours", (86_400_000_000, 0))] {
                    let rows = client.query(&interval, &[&Text(text)]).await.unwrap();
                    let raw = rows[0].get::<_, Raw>(0).0;
                    let micros = i64::from_be_bytes(raw[..8].try_into().unwrap());
                    let days = i32::from_be_bytes(raw[8..12].try_into().unwrap());
                    assert_eq!((micros, days), expected, "{text}");
                }
                let error = client
                    .query(&interval, &[&Text("100000000 hours")])
                    .await
                    .unwrap_err();
                assert_eq!(code(&error), SqlState::INTERVAL_FIELD_OVERFLOW, "{error:?}");

                // Spark's setting of the time zone is PostgreSQL's.
                client
                    .batch_execute("SET spark.sql.session.timeZone = 'Asia/Tokyo'")
                    .await
                    .unwrap();
                assert_eq!(
                    simple_rows(&client, "SELECT current_timezone()").await,
                    vec![texts(&["Asia/Tokyo"])]
                );
                assert_eq!(
                    simple_rows(&client, "SHOW TimeZone").await,
                    vec![texts(&["Asia/Tokyo"])]
                );
                assert_eq!(
                    fails(&client, "RESET").await,
                    SqlState::FEATURE_NOT_SUPPORTED
                );

                // A quoted name in search_path is one name, not two.
                client.batch_execute("CREATE DATABASE east").await.unwrap();
                assert!(
                    client
                        .batch_execute("SET search_path TO \"east, west\"")
                        .await
                        .is_err()
                );
                assert_eq!(
                    simple_rows(&client, "SELECT current_database()").await,
                    vec![texts(&["default"])]
                );
                client
                    .batch_execute("SET search_path TO east, public")
                    .await
                    .unwrap();
                assert_eq!(
                    simple_rows(&client, "SELECT current_database()").await,
                    vec![texts(&["east"])]
                );

                // Settings Lakeserve cannot honour fail rather than being reported.
                assert_eq!(
                    fails(&client, "SET idle_session_timeout TO 'nonsense'").await,
                    SqlState::INVALID_PARAMETER_VALUE
                );
                assert_eq!(
                    fails(&client, "SET DateStyle TO 'ISO, DMY'").await,
                    SqlState::FEATURE_NOT_SUPPORTED
                );
                assert_eq!(
                    simple_rows(&client, "SHOW max_index_keys").await,
                    vec![texts(&["32"])]
                );
                assert_eq!(
                    simple_rows(&client, "SHOW default_table_access_method").await,
                    vec![texts(&["heap"])]
                );
                // A read-only transaction stays read-only once it has queried.
                client.batch_execute("BEGIN READ ONLY").await.unwrap();
                client.simple_query("SELECT 1").await.unwrap();
                let error = client
                    .batch_execute("SET TRANSACTION READ WRITE")
                    .await
                    .unwrap_err();
                assert_eq!(code(&error).code(), "25001", "{error:?}");
                client.batch_execute("ROLLBACK").await.unwrap();
            },
        ),
    );
}

impl Raw {
    async fn flush(&mut self) {
        self.send(b'H', &[]).await;
    }

    async fn describe_statement(&mut self, name: &str) {
        let mut body = vec![b'S'];
        body.extend(cstr(name));
        self.send(b'D', &body).await;
    }

    /// The next message, which must come within a few seconds.
    async fn next(&mut self) -> (u8, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(10), self.read())
            .await
            .expect("the server sent nothing")
    }
}

/// The SQLSTATE of an `ErrorResponse` body.
fn error_code(body: &[u8]) -> String {
    body.split(|b| *b == 0)
        .find_map(|field| field.strip_prefix(b"C"))
        .map(|code| String::from_utf8_lossy(code).into_owned())
        .unwrap_or_default()
}

#[test]
fn an_error_is_sent_before_sync_to_a_client_that_flushes() {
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
                let (mut raw, _) = Raw::connect(address, 0).await;
                // As asyncpg and postgres.js do: Parse, Describe and Flush, then wait.
                raw.parse("", "SELECT * FROM no_such_table_xyz").await;
                raw.describe_statement("").await;
                raw.flush().await;
                loop {
                    let (tag, body) = raw.next().await;
                    if tag == b'E' {
                        assert_eq!(error_code(&body), "42P01");
                        break;
                    }
                }
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "Z");
                // A Bind of a statement that does not exist, then Flush.
                raw.bind("", "missing", &[]).await;
                raw.flush().await;
                let (tag, body) = raw.next().await;
                assert_eq!((tag, error_code(&body).as_str()), (b'E', "26000"));
                // What follows up to Sync is still discarded.
                raw.query("SELECT 1").await;
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "Z");

                // A statement that does not parse fails at Parse.
                raw.parse("", "SELEC 1").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["42601".to_string()])
                );

                // A failed Parse of the unnamed statement leaves no statement before it to bind.
                raw.parse("", "SELECT 1").await;
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "1Z");
                raw.parse("", "SELECT 1; SELECT 2").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["42601".to_string()])
                );
                raw.bind("", "", &[]).await;
                raw.execute("").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["26000".to_string()])
                );

                // A rollback to a savepoint closes the portals bound since it.
                raw.parse("one", "SELECT 1").await;
                raw.query("BEGIN").await;
                assert_eq!(raw.cycle().await.0, "1CZ");
                raw.bind("before", "one", &[]).await;
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "2Z");
                raw.query("SAVEPOINT s").await;
                assert_eq!(raw.cycle().await.0, "CZ");
                raw.bind("after", "one", &[]).await;
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "2Z");
                raw.query("ROLLBACK TO SAVEPOINT s").await;
                assert_eq!(raw.cycle().await.0, "CZ");
                raw.execute("after").await;
                raw.sync().await;
                assert_eq!(
                    raw.cycle().await,
                    ("EZ".to_string(), vec!["34000".to_string()])
                );
                raw.query("ROLLBACK TO SAVEPOINT s").await;
                assert_eq!(raw.cycle().await.0, "CZ");
                raw.execute("before").await;
                raw.sync().await;
                assert_eq!(raw.cycle().await.0, "DCZ");
                raw.query("ROLLBACK").await;
                assert_eq!(raw.cycle().await.0, "CZ");
            },
        ),
    );
}

/// Serves the PostgreSQL endpoint as [`with_server`] does, with an admission that refuses every
/// execution while `open` is false, as a server at capacity does.
async fn with_server_admitting<F, Fut>(
    config: Arc<AppConfig>,
    open: Arc<std::sync::atomic::AtomicBool>,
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
        job_runners: Box::new(LocalJobs),
        admission: Arc::new(move |_| {
            let open = open.load(std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                if open {
                    Ok(Box::new(()) as Box<dyn Send + Sync>)
                } else {
                    Err(datafusion::common::DataFusionError::ResourcesExhausted(
                        "the server is at capacity".to_string(),
                    ))
                }
            })
        }),
        queries: Arc::default(),
        password: None,
        inserts: None,
        maintenance: Default::default(),
    };
    let test = async move {
        tokio::time::timeout(TIMEOUT, test(address))
            .await
            .expect("the test timed out");
    };
    serve_with(
        listener,
        None,
        vec![endpoint(pg_listener, PgEndpoint::default())],
        test,
        config,
        services,
    )
    .await
    .unwrap();
}

#[test]
fn session_commands_and_startup_need_no_place_among_the_queries() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    let open = Arc::new(std::sync::atomic::AtomicBool::new(true));
    run(&config, {
        let open = Arc::clone(&open);
        with_server_admitting(
            Arc::clone(&config),
            Arc::clone(&open),
            |address| async move {
                let client = connect(address, "").await;
                for schema in ["analytics", "other"] {
                    client
                        .batch_execute(&format!("CREATE SCHEMA {schema}"))
                        .await
                        .unwrap();
                }
                open.store(false, std::sync::atomic::Ordering::SeqCst);
                // The server refuses executions, but still lets clients in, in the database they
                // name, and runs their session commands and catalog queries.
                let analytics = tokio_postgres::connect(
                    &format!(
                        "host={} port={} user=tester dbname=analytics",
                        address.ip(),
                        address.port()
                    ),
                    NoTls,
                )
                .await;
                let (analytics, connection) = analytics.unwrap();
                tokio::spawn(connection);
                assert_eq!(
                    simple_rows(&analytics, "SELECT current_database()").await,
                    vec![vec![Some("analytics".to_string())]]
                );
                analytics
                    .batch_execute("SET search_path = other; SET TIME ZONE 'America/New_York'")
                    .await
                    .unwrap();
                assert_eq!(
                    simple_rows(&analytics, "SELECT current_database()").await,
                    vec![vec![Some("other".to_string())]]
                );
                // A database that does not exist is still told apart from a busy server.
                let error = tokio_postgres::connect(
                    &format!(
                        "host={} port={} user=tester dbname=no_such_database",
                        address.ip(),
                        address.port()
                    ),
                    NoTls,
                )
                .await
                .err()
                .unwrap();
                assert_eq!(code(&error), SqlState::INVALID_CATALOG_NAME, "{error:?}");
                open.store(true, std::sync::atomic::Ordering::SeqCst);
                // What the session commands set is what Lakeserve runs with.
                assert_eq!(
                    simple_rows(&analytics, "SELECT current_timezone()").await,
                    vec![vec![Some("America/New_York".to_string())]]
                );
            },
        )
    });
}

#[test]
fn settings_and_transactions_recover_as_postgresql_s() {
    with_client(|client| async move {
        // A new session runs in the time zone the client is told of, whatever the host's.
        let shown = one(simple_rows(&client, "SHOW TimeZone").await);
        assert_eq!(
            one(simple_rows(&client, "SELECT current_timezone()").await),
            shown
        );

        // A failed query of several statements outside a block undoes the settings it made.
        client
            .batch_execute("SET application_name = before")
            .await
            .unwrap();
        fails(
            &client,
            "SET application_name = after; SELECT * FROM no_such_table",
        )
        .await;
        assert_eq!(
            one(simple_rows(&client, "SHOW application_name").await).as_deref(),
            Some("before")
        );

        // A write refused before it ran leaves its savepoint to roll back to, and the block may
        // still write.
        client
            .batch_execute("CREATE TABLE kept (a INT)")
            .await
            .unwrap();
        client.batch_execute("BEGIN; SAVEPOINT s").await.unwrap();
        assert_eq!(
            fails(&client, "INSERT INTO no_such_table VALUES (1)").await,
            SqlState::UNDEFINED_TABLE
        );
        client
            .batch_execute("ROLLBACK TO SAVEPOINT s")
            .await
            .unwrap();
        assert_eq!(affected(&client, "INSERT INTO kept VALUES (1)").await, 1);
        client.batch_execute("COMMIT").await.unwrap();

        // A read-only block is fixed once it has run a query, and within a savepoint.
        client.batch_execute("BEGIN READ ONLY").await.unwrap();
        client
            .batch_execute("SET TRANSACTION READ WRITE")
            .await
            .unwrap();
        client
            .batch_execute("SET TRANSACTION READ ONLY")
            .await
            .unwrap();
        client.batch_execute("SELECT 1").await.unwrap();
        assert_eq!(
            fails(&client, "SET TRANSACTION READ WRITE").await,
            SqlState::ACTIVE_SQL_TRANSACTION
        );
        client.batch_execute("ROLLBACK").await.unwrap();
        client.batch_execute("BEGIN READ ONLY").await.unwrap();
        client.batch_execute("SELECT 1").await.unwrap();
        assert_eq!(
            fails(&client, "SET transaction_read_only = off").await,
            SqlState::ACTIVE_SQL_TRANSACTION
        );
        client.batch_execute("ROLLBACK").await.unwrap();
        client
            .batch_execute("BEGIN READ ONLY; SAVEPOINT s")
            .await
            .unwrap();
        assert_eq!(
            fails(&client, "SET TRANSACTION READ WRITE").await,
            SqlState::ACTIVE_SQL_TRANSACTION
        );
        client.batch_execute("ROLLBACK").await.unwrap();
        assert_eq!(
            one(simple_rows(&client, "SHOW transaction_read_only").await).as_deref(),
            Some("off")
        );
    });
}

/// The one value of `rows`.
fn one(rows: Vec<Vec<Option<String>>>) -> Option<String> {
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows.into_iter().next().unwrap().into_iter().next().unwrap()
}

#[test]
fn a_connection_ends_when_its_client_or_its_session_goes_whatever_it_waits_for() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server_handle(
            Arc::clone(&config),
            PgEndpoint {
                max_connections: 1,
                ..Default::default()
            },
            |address, server| async move {
                let url = format!(
                    "host={} port={} user=tester dbname=default",
                    address.ip(),
                    address.port()
                );
                let connect_again = || async {
                    for _ in 0..50 {
                        if let Ok((client, connection)) = tokio_postgres::connect(&url, NoTls).await
                        {
                            return (client, tokio::spawn(connection));
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    panic!("the endpoint kept its only place");
                };
                // A client that goes away while the reader is held back behind a running
                // statement, by what it pipelined after it, still stops the statement.
                let mut raw = loop {
                    let (raw, messages) = Raw::connect(address, 0).await;
                    if messages.last().unwrap().0 == b'Z' {
                        break raw;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                };
                raw.query("SELECT sum(id) FROM range(1000000000000)").await;
                for _ in 0..500 {
                    raw.sync().await;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
                drop(raw);
                let (client, connection) = connect_again().await;

                // A session closed while its connection waits for its client ends the
                // connection at once, which frees its place.
                for context in server.session_manager().running_contexts().unwrap() {
                    context
                        .extension::<ActivityTracker>()
                        .unwrap()
                        .mark_closed();
                }
                let ended = tokio::time::timeout(Duration::from_secs(10), connection)
                    .await
                    .expect("the connection was kept")
                    .unwrap();
                let error = ended.err().unwrap();
                assert_eq!(code(&error), SqlState::ADMIN_SHUTDOWN, "{error:?}");
                drop(client);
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
fn cancel_requests_need_no_handshake_place_and_others_are_told_the_endpoint_is_full() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint {
                max_connections: 2,
                ..Default::default()
            },
            None,
            |address| async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let client = connect(address, "").await;
                let cancel = client.cancel_token();
                let running = tokio::spawn(async move {
                    let result = client
                        .simple_query("SELECT sum(id) FROM range(1000000000000)")
                        .await;
                    result.err().map(|error| code(&error))
                });
                // Every place among the handshakes is held by a client that asked for TLS,
                // was refused it, and sends nothing more.
                let mut held = Vec::new();
                for _ in 0..(2 + 64) {
                    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
                    stream
                        .write_all(&[0, 0, 0, 8, 4, 210, 22, 47])
                        .await
                        .unwrap();
                    let mut answer = [0u8; 1];
                    stream.read_exact(&mut answer).await.unwrap();
                    assert_eq!(&answer, b"N");
                    held.push(stream);
                }
                // A client that starts up is told the server is full.
                let error = tokio_postgres::connect(
                    &format!(
                        "host={} port={} user=tester dbname=default sslmode=disable",
                        address.ip(),
                        address.port()
                    ),
                    NoTls,
                )
                .await
                .err()
                .unwrap();
                assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS, "{error:?}");
                // A cancel request still cancels.
                tokio::time::sleep(Duration::from_millis(300)).await;
                cancel.cancel_query(NoTls).await.unwrap();
                let failed = tokio::time::timeout(Duration::from_secs(20), running)
                    .await
                    .expect("the statement was not cancelled")
                    .unwrap();
                assert_eq!(failed, Some(SqlState::QUERY_CANCELED));
                drop(held);
            },
        ),
    );
}

#[test]
fn a_server_that_requires_tls_takes_cancel_requests_in_tls_only() {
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
                let (client, connection) = tokio_postgres::connect(
                    &format!(
                        "host=localhost port={} user=tester dbname=default sslmode=prefer",
                        address.port()
                    ),
                    connector.clone(),
                )
                .await
                .unwrap();
                tokio::spawn(connection);
                let cancel = client.cancel_token();
                let running = tokio::spawn(async move {
                    let result = client
                        .simple_query("SELECT sum(id) FROM range(1000000000000)")
                        .await;
                    result.err().map(|error| code(&error))
                });
                tokio::time::sleep(Duration::from_millis(300)).await;
                // In clear, the request is ignored: the client prefers TLS, so it sends the
                // request in clear when it is given no TLS for it.
                cancel.cancel_query(NoTls).await.unwrap();
                tokio::time::sleep(Duration::from_millis(1000)).await;
                assert!(!running.is_finished());
                // In TLS, it cancels, and the connection ends as TLS ends one.
                cancel.cancel_query(connector).await.unwrap();
                let failed = tokio::time::timeout(Duration::from_secs(20), running)
                    .await
                    .expect("the statement was not cancelled")
                    .unwrap();
                assert_eq!(failed, Some(SqlState::QUERY_CANCELED));
            },
        ),
    );
}

#[test]
fn a_password_in_clear_accepted_before_is_taken_while_others_are_throttled() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    let password = Password::with_iterations("open sesame", 4096).unwrap();
    run(
        &config,
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint {
                password_auth: PasswordAuth::Password,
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
                drop(client);
                let mut throttled = false;
                for _ in 0..10 {
                    let error = tokio_postgres::connect(&url("wrong"), NoTls)
                        .await
                        .err()
                        .unwrap();
                    throttled |= error
                        .as_db_error()
                        .is_some_and(|error| error.message().contains("too many"));
                }
                assert!(throttled);
                let (client, connection) = tokio_postgres::connect(&url("open sesame"), NoTls)
                    .await
                    .unwrap();
                tokio::spawn(connection);
                assert_eq!(
                    simple_rows(&client, "SELECT 1").await,
                    vec![vec![Some("1".to_string())]]
                );
            },
        ),
    );
}

#[test]
fn a_stopping_server_starts_no_more_statements() {
    let dir = tempfile::tempdir().unwrap();
    let grace = Duration::from_secs(2);
    let config = config_with(dir.path(), |config| {
        config.spark.shutdown_grace_secs = grace.as_secs();
    });
    let refused = Arc::new(std::sync::Mutex::new(None));
    run(&config, {
        let refused = Arc::clone(&refused);
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move {
                let busy = connect(address, "").await;
                tokio::spawn(async move {
                    let _ = busy
                        .simple_query("SELECT sum(id) FROM range(1000000000000)")
                        .await;
                });
                let idle = connect(address, "").await;
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    let result = idle.simple_query("SELECT 1").await;
                    *refused.lock().unwrap() = Some(result.err().and_then(|e| e.code().cloned()));
                });
                tokio::time::sleep(Duration::from_millis(500)).await;
            },
        )
    });
    assert_eq!(
        *refused.lock().unwrap(),
        Some(Some(SqlState::ADMIN_SHUTDOWN))
    );
}

#[test]
fn pool_resets_and_unknown_columns_answer_as_postgresql() {
    with_client(|client| async move {
        // asyncpg's pool resets a connection with this: no advisory lock is ever held.
        client
            .batch_execute("SELECT pg_advisory_unlock_all(); CLOSE ALL; UNLISTEN *; RESET ALL")
            .await
            .unwrap();
        assert_eq!(
            simple_rows(&client, "SELECT pg_advisory_unlock_all()").await,
            vec![texts(&[""])]
        );
        for sql in [
            "SELECT pg_advisory_lock(1)",
            "SELECT pg_try_advisory_lock(1)",
            "SELECT pg_advisory_xact_lock(1, 2)",
            "SELECT pg_advisory_unlock(1)",
        ] {
            assert_eq!(
                fails(&client, sql).await,
                SqlState::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
        client
            .batch_execute("CREATE TABLE named_columns (id int)")
            .await
            .unwrap();
        let error = client
            .simple_query("SELECT nope FROM named_columns")
            .await
            .unwrap_err();
        let error = error.as_db_error().unwrap();
        assert_eq!(*error.code(), SqlState::UNDEFINED_COLUMN);
        assert_eq!(error.message(), r#"column "nope" does not exist"#);
    });
}

#[test]
fn the_session_s_database_and_time_zone_follow_what_changed_them() {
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
                let other = connect(address, "").await;
                client
                    .batch_execute("CREATE SCHEMA round3_db")
                    .await
                    .unwrap();
                client.batch_execute("CREATE SCHEMA gone").await.unwrap();

                // A failed SET after USE leaves the database USE made current.
                client.batch_execute("USE round3_db").await.unwrap();
                assert_eq!(
                    current_database(&client).await.as_deref(),
                    Some("round3_db")
                );
                assert_eq!(
                    fails(&client, "SET search_path = no_such_db").await,
                    SqlState::INVALID_CATALOG_NAME
                );
                assert_eq!(
                    current_database(&client).await.as_deref(),
                    Some("round3_db")
                );
                // A block that rolls back returns to the database current as it began.
                client
                    .batch_execute("BEGIN; SET search_path TO DEFAULT; ROLLBACK")
                    .await
                    .unwrap();
                assert_eq!(
                    current_database(&client).await.as_deref(),
                    Some("round3_db")
                );

                // A rollback that cannot return to a dropped database still returns to the
                // time zone, and statements fail until the database is set again.
                let zone = one(simple_rows(&client, "SHOW TimeZone").await).unwrap();
                client
                    .batch_execute("SET search_path = gone")
                    .await
                    .unwrap();
                client
                    .batch_execute(
                        "BEGIN; SET search_path = round3_db; SET TimeZone = 'Asia/Kolkata'",
                    )
                    .await
                    .unwrap();
                other.batch_execute("DROP SCHEMA gone").await.unwrap();
                assert_eq!(
                    fails(&client, "ROLLBACK").await,
                    SqlState::INVALID_CATALOG_NAME
                );
                assert_eq!(
                    one(simple_rows(&client, "SHOW TimeZone").await).as_deref(),
                    Some(zone.as_str())
                );
                for _ in 0..2 {
                    assert_eq!(
                        fails(&client, "SELECT 1").await,
                        SqlState::INVALID_CATALOG_NAME
                    );
                }
                client
                    .batch_execute("SET search_path = round3_db")
                    .await
                    .unwrap();
                assert_eq!(
                    current_database(&client).await.as_deref(),
                    Some("round3_db")
                );
                assert_eq!(
                    one(simple_rows(&client, "SELECT current_timezone()").await),
                    Some(zone.clone())
                );

                // DataFusion's name of the time zone sets PostgreSQL's, and is undone with it.
                client
                    .batch_execute("SET datafusion.execution.time_zone = 'America/New_York'")
                    .await
                    .unwrap();
                for sql in ["SHOW TimeZone", "SELECT current_timezone()"] {
                    assert_eq!(
                        one(simple_rows(&client, sql).await).as_deref(),
                        Some("America/New_York"),
                        "{sql}"
                    );
                }
                client
                    .batch_execute(
                        "BEGIN; SET datafusion.execution.time_zone = 'Asia/Tokyo'; ROLLBACK",
                    )
                    .await
                    .unwrap();
                for sql in ["SHOW TimeZone", "SELECT current_timezone()"] {
                    assert_eq!(
                        one(simple_rows(&client, sql).await).as_deref(),
                        Some("America/New_York"),
                        "{sql}"
                    );
                }
                client
                    .batch_execute("RESET datafusion.execution.time_zone")
                    .await
                    .unwrap();
                for sql in ["SHOW TimeZone", "SELECT current_timezone()"] {
                    assert_eq!(
                        one(simple_rows(&client, sql).await).as_deref(),
                        Some(zone.as_str()),
                        "{sql}"
                    );
                }

                // A query that fails after a transaction ends undoes the settings made after it.
                client
                    .batch_execute("SET application_name = before")
                    .await
                    .unwrap();
                fails(
                    &client,
                    "BEGIN; COMMIT; SET application_name = after; SELECT * FROM no_such_table",
                )
                .await;
                assert_eq!(
                    one(simple_rows(&client, "SHOW application_name").await).as_deref(),
                    Some("before")
                );

                // The engine's settings at startup are set as SET sets them, and checked so.
                let engine = connect(address, "options='-c lakeserve.reuse.enabled=false'").await;
                assert_eq!(
                    one(simple_rows(&engine, "SELECT 1").await).as_deref(),
                    Some("1")
                );
                engine.batch_execute("DISCARD ALL").await.unwrap();
                let error = tokio_postgres::connect(
                    &format!(
                        "host={} port={} user=tester dbname=default \
                         options='-c lakeserve.reuse.enabled=sometimes'",
                        address.ip(),
                        address.port()
                    ),
                    NoTls,
                )
                .await
                .err()
                .unwrap();
                assert_eq!(code(&error), SqlState::INVALID_PARAMETER_VALUE, "{error:?}");
            },
        ),
    );
}

/// The database a client's session is in.
async fn current_database(client: &Client) -> Option<String> {
    one(simple_rows(client, "SELECT current_database()").await)
}

#[test]
fn a_pooled_connection_resets_as_npgsql_resets_it() {
    with_client(|client| async move {
        let statement = client.prepare("SELECT $1::int + 1").await.unwrap();
        client
            .batch_execute("CREATE TEMPORARY VIEW temporary_rows AS SELECT 1 AS one")
            .await
            .unwrap();
        client
            .batch_execute(
                "SET SESSION AUTHORIZATION DEFAULT;RESET ALL;CLOSE ALL;UNLISTEN *;\
                 SELECT pg_advisory_unlock_all();DISCARD SEQUENCES;DISCARD TEMP",
            )
            .await
            .unwrap();
        assert_eq!(
            fails(&client, "SELECT * FROM temporary_rows").await,
            SqlState::UNDEFINED_TABLE
        );
        // With no temporary view left, DISCARD TEMP has nothing to do.
        client.batch_execute("DISCARD TEMP").await.unwrap();
        client.batch_execute("DISCARD PLANS").await.unwrap();
        // The statements prepared before stay.
        let rows = client.query(&statement, &[&41i32]).await.unwrap();
        assert_eq!(rows[0].get::<_, i32>(0), 42);
        // DISCARD ALL cannot run in the implicit transaction of several statements.
        assert_eq!(
            fails(&client, "SELECT 1; DISCARD ALL").await,
            SqlState::ACTIVE_SQL_TRANSACTION
        );
        // Settings that BI tools and drivers read and set are taken.
        client
            .batch_execute("SET plan_cache_mode = force_custom_plan")
            .await
            .unwrap();
        assert_eq!(
            one(simple_rows(&client, "SHOW default_tablespace").await).as_deref(),
            Some("")
        );
        assert_eq!(
            fails(&client, "SET default_table_access_method = columnar").await,
            SqlState::INVALID_PARAMETER_VALUE
        );
    });
}

#[test]
fn casts_to_text_write_postgresql_s_text_after_discard_all() {
    with_client(|client| async move {
        let text = "SELECT 1.5::float8::text, '{1,2}'::int[]::text";
        assert_eq!(
            simple_rows(&client, text).await,
            vec![texts(&["1.5", "{1,2}"])]
        );
        // DISCARD ALL replaces the session in Lakeserve: the new one translates casts as well.
        client.batch_execute("DISCARD ALL").await.unwrap();
        assert_eq!(
            simple_rows(&client, text).await,
            vec![texts(&["1.5", "{1,2}"])]
        );
        let row = client
            .query_one("SELECT $1::float8::text", &[&0.25f64])
            .await
            .unwrap();
        assert_eq!(row.get::<_, String>(0), "0.25");
    });
}

#[test]
fn expressions_of_the_catalog_are_pg_node_trees_that_pg_get_expr_reads() {
    with_client(|client| async move {
        client
            .batch_execute("CREATE TABLE described (id BIGINT NOT NULL, note STRING)")
            .await
            .unwrap();
        // psql 16's `\d+` reads the publications of a table so.
        let publications = "SELECT pubname, NULL, NULL FROM pg_catalog.pg_publication p \
             JOIN pg_catalog.pg_publication_namespace pn ON p.oid = pn.pnpubid \
             JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.pnnspid \
             WHERE pc.oid = 'described'::regclass \
             AND pg_catalog.pg_relation_is_publishable('described'::regclass) \
             UNION SELECT pubname, pg_get_expr(pr.prqual, c.oid), NULL \
             FROM pg_catalog.pg_publication p \
             JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid \
             JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid \
             WHERE pr.prrelid = 'described'::regclass ORDER BY 1";
        assert_eq!(simple_rows(&client, publications).await.len(), 0);
        for sql in [
            "SELECT pg_get_expr(proargdefaults, 0), pg_get_expr(prosqlbody, 0) FROM pg_proc",
            "SELECT pg_get_expr(tgqual, tgrelid) FROM pg_trigger",
            "SELECT pg_get_expr(stxexprs, stxrelid) FROM pg_statistic_ext",
        ] {
            simple_rows(&client, sql).await;
        }
    });
}

#[test]
fn pgadmin_s_server_statistics_read_no_replication() {
    with_client(|client| async move {
        assert_eq!(
            simple_rows(
                &client,
                "SELECT count(*) FROM pg_catalog.pg_stat_replication"
            )
            .await,
            vec![texts(&["0"])]
        );
        assert_eq!(
            simple_rows(
                &client,
                "SELECT pid, state || ' (' || sent_lsn || ' sent)', client_addr::text, \
                 sync_priority::text, write_lag FROM pg_catalog.pg_stat_replication sa \
                 WHERE (SELECT r.rolsuper OR r.oid = sa.usesysid FROM pg_catalog.pg_roles r \
                 WHERE r.rolname = current_user)"
            )
            .await
            .len(),
            0
        );
    });
}

#[test]
fn close_all_closes_the_portals_of_the_extended_protocol() {
    with_server_raw(|mut raw| async move {
        raw.query("BEGIN").await;
        assert_eq!(raw.cycle().await, ("CZ".to_string(), vec![]));
        raw.parse("", "SELECT 1").await;
        raw.bind("kept", "", &[]).await;
        raw.sync().await;
        assert_eq!(raw.cycle().await, ("12Z".to_string(), vec![]));
        raw.query("CLOSE ALL").await;
        assert_eq!(raw.cycle().await, ("CZ".to_string(), vec![]));
        raw.execute("kept").await;
        raw.sync().await;
        assert_eq!(
            raw.cycle().await,
            ("EZ".to_string(), vec!["34000".to_string()])
        );
    });
}

#[test]
fn names_of_statements_are_charged_to_what_a_connection_keeps() {
    with_server_raw(|mut raw| async move {
        // Each name is 4 MiB, so the connection's 256 MiB holds fewer than 64 of them.
        let mut codes = Vec::new();
        for i in 0..70 {
            let name = format!("{i}{}", "n".repeat(4 << 20));
            raw.parse(&name, "SELECT 1").await;
            raw.sync().await;
            let (_, mut failed) = raw.cycle().await;
            codes.append(&mut failed);
            if !codes.is_empty() {
                break;
            }
        }
        assert_eq!(codes, vec!["53200".to_string()]);
    });
}

/// Runs `test` with a raw connection to a server of its own.
fn with_server_raw<F, Fut>(test: F)
where
    F: FnOnce(Raw) -> Fut,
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
            |address| async move {
                let (raw, messages) = Raw::connect(address, 0).await;
                assert_eq!(messages.last().unwrap().0, b'Z');
                test(raw).await
            },
        ),
    );
}

#[test]
fn a_stopping_server_starts_no_statement_of_a_portal_bound_before() {
    let dir = tempfile::tempdir().unwrap();
    let grace = Duration::from_secs(2);
    let config = config_with(dir.path(), |config| {
        config.spark.shutdown_grace_secs = grace.as_secs();
    });
    let refused = Arc::new(std::sync::Mutex::new(None));
    run(&config, {
        let refused = Arc::clone(&refused);
        with_server(
            Arc::clone(&config),
            Box::new(LocalJobs),
            PgEndpoint::default(),
            None,
            |address| async move {
                let busy = connect(address, "").await;
                tokio::spawn(async move {
                    let _ = busy
                        .simple_query("SELECT sum(id) FROM range(1000000000000)")
                        .await;
                });
                let (mut raw, _) = Raw::connect(address, 0).await;
                raw.query("BEGIN").await;
                raw.cycle().await;
                raw.parse("", "SHOW TimeZone").await;
                raw.bind("bound", "", &[]).await;
                raw.sync().await;
                assert_eq!(raw.cycle().await, ("12Z".to_string(), vec![]));
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    raw.execute("bound").await;
                    raw.sync().await;
                    let (tag, body) = raw.read().await;
                    *refused.lock().unwrap() = Some((tag, error_code(&body)));
                });
                tokio::time::sleep(Duration::from_millis(500)).await;
            },
        )
    });
    assert_eq!(*refused.lock().unwrap(), Some((b'E', "57P01".to_string())));
}

#[test]
fn a_cancel_request_in_tls_has_handshakes_of_its_own() {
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
                max_connections: 1,
                ..Default::default()
            },
            None,
            |address| async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let url = format!(
                    "host=localhost port={} user=tester dbname=default sslmode=require",
                    address.port()
                );
                let (client, connection) = tokio_postgres::connect(&url, connector.clone())
                    .await
                    .unwrap();
                tokio::spawn(connection);
                let cancel = client.cancel_token();
                let running = tokio::spawn(async move {
                    let result = client
                        .simple_query("SELECT sum(id) FROM range(1000000000000)")
                        .await;
                    result.err().map(|error| code(&error))
                });
                // Every place among the handshakes is held by a client that was granted TLS
                // and never starts its handshake.
                let mut held = Vec::new();
                for _ in 0..(1 + 64) {
                    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
                    stream
                        .write_all(&[0, 0, 0, 8, 4, 210, 22, 47])
                        .await
                        .unwrap();
                    let mut answer = [0u8; 1];
                    stream.read_exact(&mut answer).await.unwrap();
                    assert_eq!(&answer, b"S");
                    held.push(stream);
                }
                // A client that starts up in a place kept for cancel requests is refused.
                let error = tokio_postgres::connect(&url, connector.clone())
                    .await
                    .err()
                    .unwrap();
                assert_eq!(code(&error), SqlState::TOO_MANY_CONNECTIONS, "{error:?}");
                // A cancel request in TLS still cancels.
                tokio::time::sleep(Duration::from_millis(300)).await;
                cancel.cancel_query(connector).await.unwrap();
                let failed = tokio::time::timeout(Duration::from_secs(20), running)
                    .await
                    .expect("the statement was not cancelled")
                    .unwrap();
                assert_eq!(failed, Some(SqlState::QUERY_CANCELED));
                drop(held);
            },
        ),
    );
}

#[test]
fn literals_casts_and_errors_keep_postgresql_s_values() {
    use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};

    type BoxError = Box<dyn std::error::Error + Sync + Send>;

    #[derive(Debug)]
    struct Text(&'static str);

    impl ToSql for Text {
        fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, BoxError> {
            out.extend_from_slice(self.0.as_bytes());
            Ok(IsNull::No)
        }

        fn accepts(_: &Type) -> bool {
            true
        }

        fn encode_format(&self, _: &Type) -> Format {
            Format::Text
        }

        to_sql_checked!();
    }

    with_client(|client| async move {
        client
            .batch_execute("SET TIME ZONE 'America/New_York'")
            .await
            .unwrap();
        // Casts to text write PostgreSQL's text, as drivers read it back.
        assert_eq!(
            simple_rows(
                &client,
                "SELECT (TIMESTAMPTZ '2024-07-04 12:00:00+00')::text, \
                 INTERVAL '1 year 2 months 3 days 04:05:06.789'::text, \
                 CAST('{1,NULL}'::int[] AS text), 1.5e300::float8::text, \
                 '\\x41ff'::bytea::text, CAST('\\x00ff'::bytea AS varchar), 5::text, \
                 1.50::numeric::text, 'abc'::text"
            )
            .await,
            vec![texts(&[
                "2024-07-04 08:00:00-04",
                "1 year 2 mons 3 days 04:05:06.789",
                "{1,NULL}",
                "1.5e+300",
                r"\x41ff",
                r"\x00ff",
                "5",
                "1.50",
                "abc"
            ])]
        );
        let rows = client
            .query(
                "SELECT now()::text AS now, x::text FROM (VALUES (1)) v(x)",
                &[],
            )
            .await
            .unwrap();
        let now: String = rows[0].get(0);
        assert!(now.ends_with("-04") || now.ends_with("-05"), "{now}");
        assert_eq!(rows[0].columns()[1].name(), "x");
        // Interval literals are PostgreSQL's: a day is a calendar day, and fields mix.
        assert_eq!(
            simple_rows(
                &client,
                "SELECT INTERVAL '1 day', INTERVAL '3 days 04:05:06', \
                 TIMESTAMPTZ '2024-01-31 00:00:00+00' + 2 * INTERVAL '1 MONTH'"
            )
            .await,
            vec![texts(&[
                "1 day",
                "3 days 04:05:06",
                "2024-03-30 19:00:00-04"
            ])]
        );
        // Values that the rewrites once changed.
        let rows = client
            .query(
                "SELECT trunc(1 + 1.9)::text, 1e-19::numeric::text, \
                 floor(1.5e300::float8)::text, ceil(-2.5::float8)::text, \
                 substring('fillfactor=70' FROM 'fillfactor=([0-9]*)'), \
                 substring('abc' FROM 'x')",
                &[],
            )
            .await
            .unwrap();
        let row = &rows[0];
        assert_eq!(row.get::<_, String>(0), "2");
        assert_eq!(row.get::<_, String>(1), "0.0000000000000000001");
        assert_eq!(row.get::<_, String>(2), "1.5e+300");
        assert_eq!(row.get::<_, String>(3), "-2");
        assert_eq!(row.get::<_, String>(4), "70");
        assert_eq!(row.get::<_, Option<String>>(5), None);
        let statement = client
            .prepare_typed("SELECT $1[1]", &[Type::INT4_ARRAY])
            .await
            .unwrap();
        let rows = client.query(&statement, &[&vec![10i32, 20]]).await.unwrap();
        assert_eq!(rows[0].get::<_, i32>(0), 10);
        // A prepared epoch of an interval parameter is described, and computed.
        for sql in [
            "SELECT EXTRACT(EPOCH FROM $1)",
            "SELECT EXTRACT(EPOCH FROM $1::interval)",
        ] {
            let statement = client.prepare_typed(sql, &[Type::INTERVAL]).await.unwrap();
            let rows = client.query(&statement, &[&Text("3 days")]).await.unwrap();
            assert_eq!(rows[0].get::<_, f64>(0), 259_200.0, "{sql}");
        }
        assert_eq!(
            fails(
                &client,
                "SELECT EXTRACT(EPOCH FROM '1 day'::interval + '2 days'::interval)"
            )
            .await,
            SqlState::FEATURE_NOT_SUPPORTED
        );
        // EXPLAIN takes PostgreSQL's options it can honor.
        assert!(
            !simple_rows(&client, "EXPLAIN (VERBOSE, COSTS false) SELECT 1")
                .await
                .is_empty()
        );
        for (sql, state) in [
            (
                "EXPLAIN (VERBOSE, FORMAT JSON) SELECT 1",
                SqlState::FEATURE_NOT_SUPPORTED,
            ),
            ("SELECT 5 % 0", SqlState::DIVISION_BY_ZERO),
            (
                r"SELECT '\xA B'::bytea",
                SqlState::INVALID_TEXT_REPRESENTATION,
            ),
        ] {
            assert_eq!(fails(&client, sql).await, state, "{sql}");
        }
        client
            .batch_execute("CREATE TABLE required_text (id int PRIMARY KEY, t text NOT NULL)")
            .await
            .unwrap();
        assert_eq!(
            fails(&client, "INSERT INTO required_text (id) VALUES (2)").await,
            SqlState::NOT_NULL_VIOLATION
        );
    });
}

/// Serves the endpoint over a fresh catalog and runs `test` with its address.
fn with_address<F, Fut>(test: F)
where
    F: FnOnce(SocketAddr) -> Fut,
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
            test,
        ),
    );
}

/// The table OID and column number of each column of a `RowDescription`.
fn row_description_origins(body: &[u8]) -> Vec<(u32, i16)> {
    let count = i16::from_be_bytes([body[0], body[1]]);
    let mut at = 2;
    let mut out = Vec::new();
    for _ in 0..count {
        at += body[at..].iter().position(|b| *b == 0).unwrap() + 1;
        let table = u32::from_be_bytes(body[at..at + 4].try_into().unwrap());
        let column = i16::from_be_bytes(body[at + 4..at + 6].try_into().unwrap());
        out.push((table, column));
        at += 18;
    }
    out
}

#[test]
fn oids_and_column_origins_are_the_same_on_every_connection() {
    with_address(|address| async move {
        let first = connect(address, "").await;
        for sql in [
            "CREATE TABLE oid_a (x INT)",
            "CREATE TABLE oid_b (id INT NOT NULL, t STRING)",
        ] {
            first.batch_execute(sql).await.unwrap();
        }
        let oid_of = |rows: Vec<Vec<Option<String>>>| -> u32 {
            rows[0][0].as_deref().unwrap().parse().unwrap()
        };
        let b = oid_of(simple_rows(&first, "SELECT 'oid_b'::regclass::oid").await);
        // Another connection that meets the tables in another order gives them the same OIDs,
        // and finds a table by an OID it has not given out itself.
        let second = connect(address, "").await;
        let a = oid_of(simple_rows(&second, "SELECT 'oid_a'::regclass::oid").await);
        assert_ne!(a, b);
        assert_eq!(
            oid_of(simple_rows(&second, "SELECT 'oid_b'::regclass::oid").await),
            b
        );
        let third = connect(address, "").await;
        assert_eq!(
            simple_rows(
                &third,
                &format!("SELECT relname FROM pg_catalog.pg_class WHERE oid = {b}")
            )
            .await,
            vec![texts(&["oid_b"])]
        );
        // OIDs are of user objects, which clients read as positive 32-bit integers.
        assert!((16_384..=i32::MAX as u32).contains(&b));

        // A result tells the table and column of each plain column reference.
        let statement = first
            .prepare("SELECT t, ob.id, id + 1 AS n FROM oid_b ob WHERE id = $1")
            .await
            .unwrap();
        let origins: Vec<_> = statement
            .columns()
            .iter()
            .map(|c| (c.table_oid(), c.column_id()))
            .collect();
        assert_eq!(
            origins,
            vec![(Some(b), Some(2)), (Some(b), Some(1)), (None, None)]
        );
        let statement = first
            .prepare("SELECT * FROM oid_a, public.oid_b")
            .await
            .unwrap();
        let origins: Vec<_> = statement
            .columns()
            .iter()
            .map(|c| (c.table_oid(), c.column_id()))
            .collect();
        assert_eq!(
            origins,
            vec![(Some(a), Some(1)), (Some(b), Some(1)), (Some(b), Some(2))]
        );
        let statement = first
            .prepare("SELECT c.relname, oid FROM pg_catalog.pg_class c")
            .await
            .unwrap();
        let origins: Vec<_> = statement
            .columns()
            .iter()
            .map(|c| (c.table_oid(), c.column_id()))
            .collect();
        assert_eq!(origins, vec![(Some(1259), Some(2)), (Some(1259), Some(1))]);
        // What a driver asks of a column by its origin, as pgjdbc's `isNullable`.
        assert_eq!(
            simple_rows(
                &first,
                &format!(
                    "SELECT a.attname, a.attnotnull FROM pg_catalog.pg_attribute a \
                     WHERE a.attrelid = {b} AND a.attnum = 1"
                )
            )
            .await,
            vec![texts(&["id", "t"])]
        );

        // A simple query's description tells them too.
        let (mut raw, _) = Raw::connect(address, 0).await;
        raw.query("SELECT t, id, 1 FROM oid_b").await;
        let (tag, body) = raw.read().await;
        assert_eq!(tag, b'T');
        assert_eq!(row_description_origins(&body), vec![(b, 2), (b, 1), (0, 0)]);
        assert_eq!(raw.cycle().await.0, "CZ");
    });
}

#[test]
fn pgadmin_reads_the_catalog_objects_and_functions_it_needs() {
    with_client(|client| async move {
        for relation in [
            "pg_seclabels",
            "pg_seclabel",
            "pg_shseclabel",
            "pg_stat_database",
            "pg_statio_all_indexes",
            "pg_statio_user_indexes",
            "pg_shdepend",
            "pg_opfamily",
            "pg_available_extensions",
            "pg_available_extension_versions",
            "pg_available_extensions()",
            "pg_available_extension_versions()",
            "pg_stats",
            "pg_db_role_setting",
        ] {
            assert_eq!(
                simple_rows(
                    &client,
                    &format!("SELECT count(*) FROM pg_catalog.{relation}")
                )
                .await,
                vec![texts(&["0"])],
                "{relation}"
            );
        }
        // The columns of PostgreSQL 16's statistics and lock views.
        for sql in [
            "SELECT seq_tup_read, idx_scan, n_tup_ins, n_tup_newpage_upd, last_autoanalyze, \
             autoanalyze_count FROM pg_catalog.pg_stat_all_tables",
            "SELECT page, tuple, virtualxid, transactionid, classid, objid, objsubid, \
             virtualtransaction, fastpath, waitstart FROM pg_catalog.pg_locks",
            "SELECT idx_blks_read, idx_blks_hit FROM pg_catalog.pg_statio_all_indexes",
        ] {
            assert_eq!(
                simple_rows(&client, sql).await,
                Vec::<Vec<_>>::new(),
                "{sql}"
            );
        }
        assert_eq!(
            simple_rows(
                &client,
                "SELECT lanname, lanplcallfoid, laninline, lanvalidator, lanacl \
                 FROM pg_catalog.pg_language WHERE lanname = 'sql'"
            )
            .await,
            vec![vec![
                Some("sql".to_string()),
                Some("0".to_string()),
                Some("0".to_string()),
                Some("2248".to_string()),
                None
            ]]
        );

        // pgAdmin finds a key's constraint from its index by their dependency.
        for sql in [
            "CREATE TABLE keyed (c INT NOT NULL, a INT NOT NULL, b INT NOT NULL, v STRING)",
            "ALTER TABLE keyed SET IDENTIFIER FIELDS c, a, b",
        ] {
            client.batch_execute(sql).await.unwrap();
        }
        let rows = simple_rows(
            &client,
            "SELECT cls.relname, con.conname, con.conkey, pg_catalog.pg_get_constraintdef(con.oid) \
             FROM pg_catalog.pg_index idx \
             JOIN pg_catalog.pg_class cls ON cls.oid=indexrelid \
             LEFT JOIN pg_catalog.pg_depend dep ON (dep.classid = cls.tableoid AND \
                 dep.objid = cls.oid AND dep.refobjsubid = '0' AND \
                 dep.refclassid=(SELECT oid FROM pg_catalog.pg_class WHERE relname='pg_constraint') AND \
                 dep.deptype='i') \
             LEFT OUTER JOIN pg_catalog.pg_constraint con ON (con.tableoid = dep.refclassid AND \
                 con.oid = dep.refobjid) \
             WHERE indrelid = 'keyed'::regclass::oid AND contype='p'",
        )
        .await;
        // Iceberg keeps identifier fields as a set: a key lists them in column order.
        assert_eq!(
            rows,
            vec![texts(&[
                "keyed_pkey",
                "keyed_pkey",
                "{1,2,3}",
                "PRIMARY KEY (c, a, b)"
            ])]
        );
        let rows = simple_rows(
            &client,
            "SELECT classid::regclass, refclassid::regclass, refobjsubid, deptype \
             FROM pg_catalog.pg_depend WHERE refobjid = 'keyed'::regclass ORDER BY 1, 3",
        )
        .await;
        assert_eq!(rows.len(), 6);
        assert!(rows.iter().all(|r| r[3].as_deref() == Some("a")));

        // Functions of pgAdmin's queries.
        assert_eq!(
            simple_rows(
                &client,
                "SELECT substring('fillfactor=70' FROM 'fillfactor=([0-9]*)'), \
                 substring(relname FROM 'pg_c.*'), substring('x' FROM 'y'), \
                 substring('hello' FROM 2 FOR 3) \
                 FROM pg_catalog.pg_class WHERE oid = 1259"
            )
            .await,
            vec![vec![
                Some("70".to_string()),
                Some("pg_class".to_string()),
                None,
                Some("ell".to_string())
            ]]
        );
        assert_eq!(
            simple_rows(
                &client,
                "SELECT pg_catalog.row_to_json(t) FROM (SELECT \
                 (SELECT count(*) FROM pg_catalog.pg_stat_activity) AS \"Total\", \
                 'x' AS b, NULL AS c) t"
            )
            .await,
            vec![texts(&[r#"{"Total":1,"b":"x","c":null}"#])]
        );
        client
            .batch_execute("SET TimeZone = 'America/New_York'")
            .await
            .unwrap();
        assert_eq!(
            simple_rows(
                &client,
                "SELECT pg_catalog.to_char(TIMESTAMPTZ '2024-07-04 12:05:06+00', \
                 'YYYY-MM-DD HH24:MI:SS TZ OF FMMonth Dy') FROM pg_catalog.pg_class WHERE oid = 1259"
            )
            .await,
            vec![texts(&["2024-07-04 08:05:06 EDT -04 July Thu"])]
        );
        let rows = simple_rows(
            &client,
            "SELECT pg_catalog.to_char(backend_start, 'YYYY-MM-DD HH24:MI:SS TZ'), \
             array_to_string(pg_catalog.pg_blocking_pids(pid), ', ') \
             FROM pg_catalog.pg_stat_activity",
        )
        .await;
        let started = rows[0][0].as_deref().unwrap();
        assert!(
            started.ends_with(" EST") || started.ends_with(" EDT"),
            "{started}"
        );
        assert_eq!(rows[0][1].as_deref(), Some(""));
        assert_eq!(
            simple_rows(
                &client,
                "SELECT proargtypes::regtype[], format_type(194, NULL), format_type(28, NULL), \
                 (SELECT pg_typeof(indkey) FROM pg_catalog.pg_index LIMIT 1) \
                 FROM pg_catalog.pg_proc WHERE proname = 'array_in'"
            )
            .await,
            vec![texts(&[
                "{cstring,oid,integer}",
                "pg_node_tree",
                "xid",
                "int2vector"
            ])]
        );
        // pgAdmin's privileges of a schema, its dashboard's activity, and its database
        // properties.
        assert_eq!(
            simple_rows(
                &client,
                "SELECT (d).grantee, (d).privilege_type FROM \
                 (SELECT pg_catalog.aclexplode(nsp.nspacl) AS d FROM pg_catalog.pg_namespace nsp) a"
            )
            .await,
            Vec::<Vec<_>>::new()
        );
        assert_eq!(
            simple_rows(
                &client,
                "SELECT EXTRACT(EPOCH FROM TIMESTAMPTZ '2024-01-01 00:01:00.5+00' - \
                 TIMESTAMPTZ '2024-01-01 00:00:00+00'), \
                 ROUND((extract(epoch from now() - backend_start) / 60)::numeric, 2) >= 0, \
                 extract(epoch from now() - query_start) \
                 FROM pg_catalog.pg_stat_activity"
            )
            .await,
            vec![vec![
                Some("60.500000".to_string()),
                Some("t".to_string()),
                None
            ]]
        );
        assert_eq!(
            simple_rows(
                &client,
                "SELECT acldefault('d', 10), (a).grantee, (a).grantor, (a).privilege_type, \
                 (a).is_grantable FROM (SELECT aclexplode(acldefault('d', 10)) AS a) s"
            )
            .await,
            [
                ["0", "TEMPORARY"],
                ["0", "CONNECT"],
                ["10", "CREATE"],
                ["10", "TEMPORARY"],
                ["10", "CONNECT"]
            ]
            .iter()
            .map(|[grantee, privilege]| texts(&[
                "{=Tc/tester,tester=CTc/tester}",
                grantee,
                "10",
                privilege,
                "f"
            ]))
            .collect::<Vec<_>>()
        );
        assert_eq!(
            simple_rows(
                &client,
                "SELECT pg_catalog.current_setting('default_tablespace')"
            )
            .await,
            vec![texts(&[""])]
        );
        client
            .batch_execute(
                "SET default_tablespace = pg_default; SET plan_cache_mode = force_custom_plan",
            )
            .await
            .unwrap();
        assert_eq!(
            fails(&client, "SET default_tablespace = fast").await,
            SqlState::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            fails(&client, "SET plan_cache_mode = sometimes").await,
            SqlState::INVALID_PARAMETER_VALUE
        );
    });
}

#[test]
fn pg_sleep_and_pg_cancel_backend_stop_as_postgresql_s_do() {
    with_address(|address| async move {
        let client = connect(address, "").await;
        assert_eq!(
            simple_rows(&client, "SELECT pg_sleep(0.05), pg_sleep(0)").await,
            vec![texts(&["", ""])]
        );
        client
            .batch_execute("SET statement_timeout = '200ms'")
            .await
            .unwrap();
        let started = std::time::Instant::now();
        assert_eq!(
            fails(&client, "SELECT pg_sleep(30)").await,
            SqlState::QUERY_CANCELED
        );
        assert!(started.elapsed() < Duration::from_secs(10));
        client
            .batch_execute("RESET statement_timeout")
            .await
            .unwrap();

        // Another connection of the same user cancels a statement by its process ID.
        let sleeper = connect(address, "").await;
        let pid: i32 = simple_rows(&sleeper, "SELECT pg_backend_pid()").await[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        let sleeping = tokio::spawn(async move {
            let started = std::time::Instant::now();
            let error = sleeper
                .simple_query("SELECT pg_sleep(60)")
                .await
                .unwrap_err();
            (error.code().cloned(), started.elapsed(), sleeper)
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            simple_rows(&client, &format!("SELECT pg_cancel_backend({pid})")).await,
            vec![texts(&["t"])]
        );
        let (code, elapsed, sleeper) = sleeping.await.unwrap();
        assert_eq!(code, Some(SqlState::QUERY_CANCELED));
        assert!(elapsed < Duration::from_secs(10));
        // The canceled connection goes on.
        assert_eq!(simple_rows(&sleeper, "SELECT 1").await, vec![texts(&["1"])]);
        assert_eq!(
            simple_rows(&client, "SELECT pg_cancel_backend(1)").await,
            vec![texts(&["f"])]
        );

        // Another user's connection may be neither canceled nor terminated.
        let other = connect(address, "user=other").await;
        assert_eq!(
            fails(&other, &format!("SELECT pg_cancel_backend({pid})")).await,
            SqlState::INSUFFICIENT_PRIVILEGE
        );
        assert_eq!(
            fails(&other, &format!("SELECT pg_terminate_backend({pid})")).await,
            SqlState::INSUFFICIENT_PRIVILEGE
        );

        // `pg_terminate_backend` ends the connection.
        assert_eq!(
            simple_rows(&client, &format!("SELECT pg_terminate_backend({pid})")).await,
            vec![texts(&["t"])]
        );
        let ended = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if sleeper.simple_query("SELECT 1").await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(ended.is_ok());
    });
}

/// What a test of the isolation of queries from connections measures: how long `run` took, and
/// whether it succeeded.
async fn timed<T>(run: impl Future<Output = T>) -> (Duration, T) {
    let started = std::time::Instant::now();
    let value = run.await;
    (started.elapsed(), value)
}

/// The status line of `GET /` on the HTTP endpoint at `address`.
async fn http_get(address: SocketAddr) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8_lossy(&response)
        .lines()
        .next()
        .unwrap_or_default()
        .to_string()
}

/// A query whose join condition rejects every pair: its operators work long without producing a
/// row.
const LONG_JOIN: &str = "SELECT count(*) FROM range(0, 40000) a CROSS JOIN range(0, 40000) b \
                         WHERE a.id + b.id = 7";

#[test]
fn a_long_join_delays_neither_connections_nor_other_queries_nor_its_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), &[]);
    // The operators run on one thread of their own, as a server's run on threads apart from those
    // that serve connections, so that the join would hold it if it did not yield.
    static OPERATORS: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    let operators = OPERATORS
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_stack_size(config.runtime.stack_size)
                .enable_all()
                .build()
                .unwrap()
        })
        .handle()
        .clone();
    run(&config, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pg_listener.local_addr().unwrap();
        let http_address = http_listener.local_addr().unwrap();
        let services = ServerServices {
            runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
            resources: Default::default(),
            job_runners: Box::new(
                lakeserve_session::session_factory::RuntimeJobRunnerFactory::new(
                    Box::new(LocalJobs),
                    operators,
                ),
            ),
            admission: Arc::new(|_| Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })),
            queries: Arc::default(),
            password: None,
            inserts: None,
            maintenance: Default::default(),
        };
        let http = lakeserve_spark_connect::http::HttpEndpoint {
            listener: http_listener,
            allowed_hosts: lakeserve_spark_connect::http::AllowedHosts::new(vec![]),
            contrast_link: false,
        };
        let test = async move {
            tokio::time::timeout(TIMEOUT, async move {
                let client = connect(address, "").await;
                let cancel = client.cancel_token();
                let long = tokio::spawn(async move {
                    let (took, result) = timed(client.simple_query(LONG_JOIN)).await;
                    (took, result.err().map(|error| code(&error)))
                });
                tokio::time::sleep(Duration::from_secs(2)).await;
                assert!(
                    !long.is_finished(),
                    "the join ended too soon to test anything"
                );

                // A new connection, a session command, the HTTP endpoint and another query are
                // all answered while the join runs.
                let (took, other) = timed(async {
                    let other = connect(address, "").await;
                    assert_eq!(
                        one(simple_rows(&other, "SHOW server_version").await),
                        Some("16.6".to_string())
                    );
                    other
                })
                .await;
                assert!(took < Duration::from_secs(3), "connected in {took:?}");
                let (took, status) = timed(http_get(http_address)).await;
                assert!(status.contains("200"), "{status}");
                assert!(took < Duration::from_secs(3), "HTTP answered in {took:?}");
                let (took, rows) =
                    timed(simple_rows(&other, "SELECT count(*) FROM range(0, 10)")).await;
                assert_eq!(one(rows), Some("10".to_string()));
                assert!(took < Duration::from_secs(5), "a query took {took:?}");
                assert!(
                    !long.is_finished(),
                    "the join ended before it was cancelled"
                );

                // A cancel request stops the join at once, and frees its thread.
                let cancelled = std::time::Instant::now();
                cancel.cancel_query(NoTls).await.unwrap();
                let (_, failed) = long.await.unwrap();
                assert_eq!(failed, Some(SqlState::QUERY_CANCELED));
                let took = cancelled.elapsed();
                assert!(took < Duration::from_secs(3), "cancelled in {took:?}");
                let (took, rows) =
                    timed(simple_rows(&other, "SELECT count(*) FROM range(0, 11)")).await;
                assert_eq!(one(rows), Some("11".to_string()));
                assert!(took < Duration::from_secs(5), "a query took {took:?}");

                // So does its statement timeout.
                simple_rows(&other, "SET statement_timeout = '1s'").await;
                let (took, result) = timed(other.simple_query(LONG_JOIN)).await;
                assert_eq!(
                    result.err().map(|error| code(&error)),
                    Some(SqlState::QUERY_CANCELED)
                );
                assert!(took < Duration::from_secs(4), "timed out in {took:?}");
                let (took, rows) =
                    timed(simple_rows(&other, "SELECT count(*) FROM range(0, 12)")).await;
                assert_eq!(one(rows), Some("12".to_string()));
                assert!(took < Duration::from_secs(5), "a query took {took:?}");
            })
            .await
            .expect("the test timed out");
        };
        serve_with(
            listener,
            Some(http),
            vec![endpoint(pg_listener, PgEndpoint::default())],
            test,
            Arc::clone(&config),
            services,
        )
        .await
        .unwrap();
    });
}

/// Sends an HTTP/1.1 request that keeps the connection open, and reads its response's first
/// chunk.
async fn http_request(
    stream: &mut tokio::net::TcpStream,
    method: &str,
    path: &str,
    body: &str,
) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let request = format!(
        "{method} {path} HTTP/1.1\r\nhost: 127.0.0.1\r\ncontent-type: application/json\r\n\
         content-length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut buffer = vec![0; 64 * 1024];
    let read = stream.read(&mut buffer).await.unwrap();
    String::from_utf8_lossy(&buffer[..read]).to_string()
}

/// When `stream` reaches its end, read past whatever arrives before it.
async fn closed_at(mut stream: tokio::net::TcpStream) -> std::time::Instant {
    use tokio::io::AsyncReadExt;
    let mut buffer = vec![0; 64 * 1024];
    while stream.read(&mut buffer).await.is_ok_and(|read| read > 0) {}
    std::time::Instant::now()
}

#[test]
fn a_stopping_server_closes_its_http_connections() {
    let dir = tempfile::tempdir().unwrap();
    let grace = Duration::from_secs(2);
    let config = config_with(dir.path(), |config| {
        config.spark.shutdown_grace_secs = grace.as_secs();
    });
    let idle_closed = Arc::new(std::sync::Mutex::new(None));
    let busy_closed = Arc::new(std::sync::Mutex::new(None));
    let stopped_at = Arc::new(std::sync::Mutex::new(None));
    run(&config, {
        let (idle_closed, busy_closed, stopped_at) = (
            Arc::clone(&idle_closed),
            Arc::clone(&busy_closed),
            Arc::clone(&stopped_at),
        );
        let config = Arc::clone(&config);
        async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = http_listener.local_addr().unwrap();
            let services = ServerServices {
                runtime: RuntimeHandle::new(Handle::current(), Handle::current()),
                resources: Default::default(),
                job_runners: Box::new(LocalJobs),
                admission: Arc::new(|_| {
                    Box::pin(async { Ok(Box::new(()) as Box<dyn Send + Sync>) })
                }),
                queries: Arc::default(),
                password: None,
                inserts: None,
                maintenance: Default::default(),
            };
            let http = lakeserve_spark_connect::http::HttpEndpoint {
                listener: http_listener,
                allowed_hosts: lakeserve_spark_connect::http::AllowedHosts::new(vec![]),
                contrast_link: false,
            };
            let test = async move {
                // A connection that waits for its next request after its first.
                let mut idle = tokio::net::TcpStream::connect(http_address).await.unwrap();
                let answer =
                    http_request(&mut idle, "POST", "/v1/query", r#"{"sql":"SELECT 1"}"#).await;
                assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
                tokio::spawn(async move {
                    *idle_closed.lock().unwrap() = Some(closed_at(idle).await);
                });
                // And one whose request runs past the grace period.
                let mut busy = tokio::net::TcpStream::connect(http_address).await.unwrap();
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let body = r#"{"sql":"SELECT sum(id) FROM range(1000000000000)"}"#;
                    let request = format!(
                        "POST /v1/query HTTP/1.1\r\nhost: 127.0.0.1\r\n\
                         content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    busy.write_all(request.as_bytes()).await.unwrap();
                    *busy_closed.lock().unwrap() = Some(closed_at(busy).await);
                });
                tokio::time::sleep(Duration::from_millis(500)).await;
                *stopped_at.lock().unwrap() = Some(std::time::Instant::now());
            };
            serve_with(listener, Some(http), vec![], test, config, services)
                .await
                .unwrap();
            // What the connections' tasks see once the server has stopped.
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    let stopped_at = stopped_at.lock().unwrap().unwrap();
    let idle = idle_closed
        .lock()
        .unwrap()
        .expect("the idle HTTP connection is still open");
    assert!(
        idle - stopped_at < Duration::from_secs(1),
        "the idle connection closed {:?} after the server was told to stop",
        idle - stopped_at
    );
    let busy = busy_closed
        .lock()
        .unwrap()
        .expect("the busy HTTP connection is still open");
    assert!(
        busy >= stopped_at + grace - Duration::from_millis(200),
        "the busy connection closed {:?} after the server was told to stop",
        busy - stopped_at
    );
}
