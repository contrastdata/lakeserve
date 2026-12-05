//! The endpoint's connections: startup, TLS and authentication, then the simple and extended
//! query protocols over a Lakeserve session, with cancellation from other connections.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::Cursor;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::{Buf, Bytes};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use futures::stream::BoxStream;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::SessionLease;
use lakeserve_session::error::SessionError;
use lakeserve_spark_connect::auth::{Authenticator, Verdict, too_many_attempts};
use lakeserve_spark_connect::entrypoint::{Endpoint, EndpointShutdown};
use lakeserve_spark_connect::server::SparkConnectServer;
use lakeserve_spark_connect::spark::connect::execute_plan_response::{
    ResponseType, SqlCommandResult,
};
use lakeserve_spark_connect::spark::connect::{
    ExecutePlanResponse, LocalRelation, Relation, relation,
};
use log::{debug, warn};
use ring::rand::{SecureRandom, SystemRandom};
use rustls::ServerConfig;
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use uuid::Uuid;

use crate::auth::{MECHANISM, ScramExchange};
use crate::catalog::{self, CatalogSession, Oids, is_catalog_query};
use crate::error::{PgError, code, from_status};
use crate::lexer::significant;
use crate::protocol::{
    FieldDescription, Frontend, Output, Startup, parse_frontend, read_message, read_startup,
};
use crate::session::{
    Changed, Discard, SERVER_VERSION, SessionCommand, Settings, parse_session_command,
};
use crate::translate::{
    ParamContext, Params, command_tag, first_keyword, insert_literals, insert_values_rows,
    is_query, param_hints, quote_identifier, returns_rows, translate, translate_with_casts,
};
use crate::types::{
    ColumnEncoder, EncodeContext, Value, decode_param, oid, pg_type_of, render_literal,
    spark_cast_type, type_info, type_len, write_row,
};

/// How long a client has to start up and authenticate, as PostgreSQL's
/// `authentication_timeout`.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
/// The largest message a client may send before it has authenticated.
const MAX_STARTUP_MESSAGE_BYTES: usize = 64 * 1024;
/// How much output is buffered before it is sent while rows stream.
const FLUSH_BYTES: usize = 256 * 1024;
/// The database names a client may connect to that stand for the session's default database.
const DEFAULT_DATABASES: &[&str] = &["postgres", "template1"];

/// How a server with a password checks the clients of its PostgreSQL endpoint.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PasswordAuth {
    /// SCRAM-SHA-256, which never sends the password, and proves the server to the client.
    #[default]
    Scram,
    /// The password in clear, as PostgreSQL's `password` method: for clients without SCRAM,
    /// over TLS.
    Password,
}

/// The configuration of the PostgreSQL endpoint.
#[derive(Clone)]
pub struct PgEndpoint {
    /// TLS for clients that ask for it, if the server has a certificate.
    pub tls: Option<Arc<ServerConfig>>,
    pub password_auth: PasswordAuth,
    /// The most connections open at once.
    pub max_connections: usize,
}

impl Default for PgEndpoint {
    fn default() -> Self {
        Self {
            tls: None,
            password_auth: PasswordAuth::Scram,
            max_connections: 256,
        }
    }
}

/// The endpoint on `listener`, for the server to serve with its sessions and password.
pub fn endpoint(listener: TcpListener, config: PgEndpoint) -> Endpoint {
    Box::new(move |server, authenticator, shutdown| {
        Box::pin(serve(listener, server, authenticator, config, shutdown))
    })
}

/// What the connections of an endpoint share.
struct Shared {
    server: Arc<SparkConnectServer>,
    authenticator: Option<Arc<Authenticator>>,
    config: PgEndpoint,
    tls: Option<TlsAcceptor>,
    /// The connections that a cancel request may name, by process ID.
    backends: Mutex<HashMap<i32, Arc<Backend>>>,
    /// When the endpoint started, in microseconds since the epoch.
    started: i64,
    /// Cancelled when the server closes its connections as it stops.
    closing: CancellationToken,
}

/// What a cancel request needs of a connection: its key, and the statement it runs.
struct Backend {
    secret: i32,
    running: Mutex<Option<CancellationToken>>,
}

impl Shared {
    fn register(&self) -> (i32, Arc<Backend>) {
        let random = SystemRandom::new();
        let mut backends = self.backends.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let mut bytes = [0u8; 8];
            if random.fill(&mut bytes).is_err() {
                continue;
            }
            let pid =
                (i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) & 0x3fff_ffff).max(1);
            let secret = i32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
            if backends.contains_key(&pid) {
                continue;
            }
            let backend = Arc::new(Backend {
                secret,
                running: Mutex::new(None),
            });
            backends.insert(pid, Arc::clone(&backend));
            return (pid, backend);
        }
    }

    fn unregister(&self, pid: i32) {
        self.backends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&pid);
    }

    /// Cancels the statement that the connection `pid` runs, if `secret` is its key.
    fn cancel(&self, pid: i32, secret: &[u8]) {
        let backend = self
            .backends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&pid)
            .cloned();
        let Some(backend) = backend else {
            return;
        };
        if secret != backend.secret.to_be_bytes() {
            return;
        }
        if let Some(token) = backend
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            token.cancel();
        }
    }
}

/// Serves the endpoint on `listener` until `shutdown` tells it to stop taking connections, and
/// its connections until it tells it to close them, or until the future is dropped, which closes
/// them at once.
pub async fn serve(
    listener: TcpListener,
    server: Arc<SparkConnectServer>,
    authenticator: Option<Arc<Authenticator>>,
    config: PgEndpoint,
    shutdown: EndpointShutdown,
) {
    let tls = config.tls.clone().map(TlsAcceptor::from);
    let slots = Arc::new(Semaphore::new(config.max_connections.max(1)));
    let shared = Arc::new(Shared {
        server,
        authenticator,
        config,
        tls,
        backends: Mutex::new(HashMap::new()),
        started: chrono::Utc::now().timestamp_micros(),
        closing: shutdown.closing.clone(),
    });
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        warn!("cannot accept a PostgreSQL connection: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let shared = Arc::clone(&shared);
                let slot = Arc::clone(&slots).try_acquire_owned();
                connections.spawn(async move {
                    match slot {
                        Ok(_slot) => handle(stream, peer, shared).await,
                        Err(_) => refuse(stream, PgError::fatal(
                            code::TOO_MANY_CONNECTIONS,
                            "sorry, too many clients already",
                        )).await,
                    }
                });
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            () = shutdown.stopping.cancelled() => break,
        }
    }
    // The server stops: no more connections, while those open run their statements on until it
    // closes them, which tells each client; one still starting up is closed with the rest.
    drop(listener);
    shutdown.closing.cancelled().await;
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.shutdown().await;
}

/// A connection's stream, in clear or in TLS.
trait Io: AsyncRead + AsyncWrite + Unpin + Send + Sync {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + Sync> Io for T {}

/// Answers a client with a fatal error before its startup, and closes the connection.
async fn refuse(mut stream: TcpStream, error: PgError) {
    // A client reads the error only after its startup packet; one that sent a cancel request
    // or nothing at all just sees the connection close.
    if let Ok(Ok(Some(Startup::Connect { .. }))) =
        tokio::time::timeout(Duration::from_secs(5), read_startup(&mut stream)).await
    {
        let mut out = Output::default();
        out.error(&error);
        let _ = out.flush(&mut stream).await;
    }
}

async fn handle(stream: TcpStream, peer: SocketAddr, shared: Arc<Shared>) {
    let source = Some(peer.ip());
    let started = tokio::time::timeout(STARTUP_TIMEOUT, start(stream, source, &shared)).await;
    let (stream, startup) = match started {
        Ok(Ok(Some(started))) => started,
        Ok(Ok(None)) => return,
        Ok(Err((mut stream, error))) => {
            if let Some(stream) = stream.as_mut() {
                let mut out = Output::default();
                out.error(&error);
                let _ = out.flush(stream).await;
            }
            debug!(
                "PostgreSQL connection from {peer} failed to start: {}",
                error.message
            );
            return;
        }
        Err(_) => return,
    };
    let session_id = Uuid::new_v4().to_string();
    let mut stream = stream;
    let lease = match shared
        .server
        .session_manager()
        .lease_session(session_id.clone(), startup.user.clone())
        .await
    {
        Ok((_, lease)) => lease,
        Err(error) => {
            let mut out = Output::default();
            out.error(&session_unavailable(&error));
            let _ = out.flush(&mut stream).await;
            return;
        }
    };
    let (pid, backend) = shared.register();
    let (reader, writer) = tokio::io::split(stream);
    let mut connection = Connection {
        writer: Box::new(writer),
        out: Output::default(),
        shared: Arc::clone(&shared),
        session_id: session_id.clone(),
        lease,
        user: startup.user.clone(),
        pid,
        backend: Arc::clone(&backend),
        settings: Settings::new(&startup.user),
        oids: Mutex::new(Oids::default()),
        transaction: Transaction::Idle,
        wrote: false,
        statements: HashMap::new(),
        portals: HashMap::new(),
    };
    let mut reader = BufReader::new(reader);
    match connection.begin(&startup, backend.secret).await {
        Ok(()) => {
            let closing = shared.closing.clone();
            let ran = tokio::select! {
                ran = connection.run(&mut reader) => ran,
                () = closing.cancelled() => Err(PgError::fatal(
                    code::ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                )),
            };
            if let Err(error) = ran {
                debug!("PostgreSQL connection from {peer} ended: {}", error.message);
                if error.code != code::SUCCESSFUL_COMPLETION {
                    connection.out.error(&error);
                    let _ = connection.flush().await;
                }
            }
        }
        Err(error) => {
            connection.out.error(&error);
            let _ = connection.flush().await;
        }
    }
    shared.unregister(pid);
    let _ = shared
        .server
        .session_manager()
        .delete_session(connection.session_id.clone())
        .await;
}

/// What a client asked for in its startup packet.
struct StartupParams {
    user: String,
    database: Option<String>,
    minor: u16,
    params: Vec<(String, String)>,
}

type StartError = (Option<Box<dyn Io>>, PgError);

/// Negotiates TLS, reads the startup packet and authenticates the client: `None` if the
/// connection was only a cancel request, or closed.
async fn start(
    stream: TcpStream,
    source: Option<IpAddr>,
    shared: &Shared,
) -> Result<Option<(Box<dyn Io>, StartupParams)>, StartError> {
    let mut first = [0u8; 1];
    let direct_tls = matches!(stream.peek(&mut first).await, Ok(1) if first[0] == 0x16);
    let mut stream: Box<dyn Io> = if direct_tls {
        // A client that starts TLS at once, as `sslnegotiation=direct` does, must name
        // PostgreSQL's protocol by ALPN.
        let Some(tls) = &shared.tls else {
            return Ok(None);
        };
        let Ok(stream) = tls.accept(stream).await else {
            return Ok(None);
        };
        if stream.get_ref().1.alpn_protocol() != Some(crate::tls::ALPN) {
            return Ok(None);
        }
        Box::new(stream)
    } else {
        let mut stream = stream;
        loop {
            let startup = match read_startup(&mut stream).await {
                Ok(Some(startup)) => startup,
                Ok(None) => return Ok(None),
                Err(error) => return Err((Some(Box::new(stream)), error)),
            };
            match startup {
                Startup::SslRequest => match &shared.tls {
                    Some(tls) => {
                        if stream.write_all(b"S").await.is_err() {
                            return Ok(None);
                        }
                        let Ok(stream) = tls.accept(stream).await else {
                            return Ok(None);
                        };
                        break Box::new(stream);
                    }
                    None => {
                        if stream.write_all(b"N").await.is_err() {
                            return Ok(None);
                        }
                    }
                },
                Startup::GssEncRequest => {
                    if stream.write_all(b"N").await.is_err() {
                        return Ok(None);
                    }
                }
                Startup::Cancel { pid, secret } => {
                    shared.cancel(pid, &secret);
                    return Ok(None);
                }
                Startup::Connect { minor, params } => {
                    return finish_start(Box::new(stream), minor, params, source, shared).await;
                }
            }
        }
    };
    let startup = match read_startup(&mut stream).await {
        Ok(Some(startup)) => startup,
        Ok(None) => return Ok(None),
        Err(error) => return Err((Some(stream), error)),
    };
    match startup {
        Startup::Connect { minor, params } => {
            finish_start(stream, minor, params, source, shared).await
        }
        Startup::Cancel { pid, secret } => {
            shared.cancel(pid, &secret);
            Ok(None)
        }
        Startup::SslRequest | Startup::GssEncRequest => Err((
            Some(stream),
            PgError::protocol("unexpected encryption request after encryption"),
        )),
    }
}

/// Reads the client's startup parameters and authenticates it.
async fn finish_start(
    mut stream: Box<dyn Io>,
    minor: u16,
    params: Vec<(String, String)>,
    source: Option<IpAddr>,
    shared: &Shared,
) -> Result<Option<(Box<dyn Io>, StartupParams)>, StartError> {
    let mut user = None;
    let mut database = None;
    for (name, value) in &params {
        match name.as_str() {
            "user" => user = Some(value.clone()),
            "database" => database = Some(value.clone()),
            "replication" if !matches!(value.as_str(), "false" | "off" | "0" | "no") => {
                return Err((
                    Some(stream),
                    PgError::fatal(
                        code::FEATURE_NOT_SUPPORTED,
                        "Lakeserve does not support replication connections",
                    ),
                ));
            }
            _ => {}
        }
    }
    let user = match user.filter(|u| !u.is_empty()) {
        Some(user) => user,
        None => {
            return Err((
                Some(stream),
                PgError::fatal(
                    code::INVALID_AUTHORIZATION_SPECIFICATION,
                    "no PostgreSQL user name specified in startup packet",
                ),
            ));
        }
    };
    if let Some(authenticator) = &shared.authenticator
        && let Err(error) = authenticate(
            &mut stream,
            authenticator,
            shared.config.password_auth,
            source,
            &user,
        )
        .await
    {
        return Err((Some(stream), error));
    }
    Ok(Some((
        stream,
        StartupParams {
            user,
            database,
            minor,
            params,
        },
    )))
}

fn password_failed(user: &str) -> PgError {
    PgError::fatal(
        code::INVALID_PASSWORD,
        format!("password authentication failed for user \"{user}\""),
    )
}

/// Reads a message during authentication, of no more than [`MAX_STARTUP_MESSAGE_BYTES`].
async fn read_auth_message(stream: &mut Box<dyn Io>) -> Result<Bytes, PgError> {
    let mut head = [0u8; 5];
    stream.read_exact(&mut head).await?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if head[0] != b'p' {
        return Err(PgError::protocol(format!(
            "expected a password response, got message type {}",
            char::from(head[0]).escape_default()
        )));
    }
    if !(4..=MAX_STARTUP_MESSAGE_BYTES).contains(&len) {
        return Err(PgError::protocol("invalid message length"));
    }
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).await?;
    Ok(Bytes::from(body))
}

fn read_cstr(body: &mut Bytes) -> Result<String, PgError> {
    let end = body
        .iter()
        .position(|b| *b == 0)
        .ok_or_else(|| PgError::protocol("unterminated string"))?;
    let text = String::from_utf8(body.split_to(end).to_vec())
        .map_err(|_| PgError::protocol("a string is not UTF-8"))?;
    body.advance(1);
    Ok(text)
}

async fn authenticate(
    stream: &mut Box<dyn Io>,
    authenticator: &Authenticator,
    method: PasswordAuth,
    source: Option<IpAddr>,
    user: &str,
) -> Result<(), PgError> {
    if let Some(Verdict::Throttled { seconds }) = authenticator.throttled(source) {
        return Err(PgError::fatal(
            code::INVALID_PASSWORD,
            too_many_attempts(seconds),
        ));
    }
    let mut out = Output::default();
    match method {
        PasswordAuth::Password => {
            out.authentication(3, &[]);
            out.flush(stream).await?;
            let mut body = read_auth_message(stream).await?;
            let password = read_cstr(&mut body)?;
            match authenticator.check(Some(password), source).await {
                Verdict::Admitted => {}
                Verdict::Refused => return Err(password_failed(user)),
                Verdict::Throttled { seconds } => {
                    return Err(PgError::fatal(
                        code::INVALID_PASSWORD,
                        too_many_attempts(seconds),
                    ));
                }
            }
        }
        PasswordAuth::Scram => {
            let verifier = authenticator.scram_verifier().map_err(|reason| {
                PgError::fatal(code::INVALID_AUTHORIZATION_SPECIFICATION, reason)
            })?;
            out.authentication_sasl(&[MECHANISM]);
            out.flush(stream).await?;
            let mut body = read_auth_message(stream).await?;
            let mechanism = read_cstr(&mut body)?;
            if mechanism != MECHANISM {
                return Err(PgError::fatal(
                    code::PROTOCOL_VIOLATION,
                    format!(
                        "client selected an invalid SASL authentication mechanism: {mechanism}"
                    ),
                ));
            }
            if body.remaining() < 4 {
                return Err(PgError::protocol("malformed SASL initial response"));
            }
            let len = body.get_i32();
            if len < 0 || len as usize > body.remaining() {
                return Err(PgError::protocol("malformed SASL initial response"));
            }
            let client_first = String::from_utf8(body.split_to(len as usize).to_vec())
                .map_err(|_| PgError::protocol("a SCRAM message is not UTF-8"))?;
            let (exchange, server_first) = ScramExchange::start(verifier, &client_first)?;
            out.authentication(11, server_first.as_bytes());
            out.flush(stream).await?;
            let body = read_auth_message(stream).await?;
            let client_final = String::from_utf8(body.to_vec())
                .map_err(|_| PgError::protocol("a SCRAM message is not UTF-8"))?;
            let client_final = ScramExchange::parse_final(&client_final)?;
            let mut server_final = None;
            let verdict = authenticator.check_proof(source, || {
                server_final = exchange.verify(&client_final);
                server_final.is_some()
            });
            match (verdict, server_final) {
                (Verdict::Admitted, Some(server_final)) => {
                    out.authentication(12, server_final.as_bytes());
                }
                (Verdict::Throttled { seconds }, _) => {
                    return Err(PgError::fatal(
                        code::INVALID_PASSWORD,
                        too_many_attempts(seconds),
                    ));
                }
                _ => return Err(password_failed(user)),
            }
        }
    }
    out.flush(stream).await?;
    Ok(())
}

/// The state of a connection's transaction block, as `ReadyForQuery` reports it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Transaction {
    Idle,
    Block,
    Failed,
}

impl Transaction {
    fn status(self) -> u8 {
        match self {
            Transaction::Idle => b'I',
            Transaction::Block => b'T',
            Transaction::Failed => b'E',
        }
    }
}

/// What a statement is, which tells what runs it.
enum Kind {
    Empty,
    Session(SessionCommand),
    Catalog,
    Lakeserve,
}

fn classify(sql: &str) -> Result<Kind, PgError> {
    if significant(sql)?.is_empty() {
        return Ok(Kind::Empty);
    }
    if let Some(command) = parse_session_command(sql)? {
        return Ok(Kind::Session(command));
    }
    if is_catalog_query(sql) {
        return Ok(Kind::Catalog);
    }
    Ok(Kind::Lakeserve)
}

/// Whether a statement of Lakeserve's commits a write.
fn is_write(sql: &str) -> bool {
    matches!(
        first_keyword(sql).as_str(),
        "insert"
            | "update"
            | "delete"
            | "merge"
            | "create"
            | "drop"
            | "alter"
            | "truncate"
            | "replace"
            | "comment"
            | "grant"
            | "revoke"
            | "copy"
            | "refresh"
            | "optimize"
            | "vacuum"
    )
}

/// The largest parameter number in `sql`.
fn param_count(sql: &str) -> usize {
    significant(sql)
        .map(|tokens| tokens.iter().filter_map(|t| t.param()).max().unwrap_or(0))
        .unwrap_or(0)
}

/// A prepared statement.
struct Prepared {
    sql: String,
    kind: Kind,
    param_types: Vec<u32>,
}

/// A bound statement, and its rows once it runs.
struct Portal {
    statement: Arc<Prepared>,
    params: Vec<Value>,
    formats: Vec<i16>,
    /// The rows a `Describe` told the client of, if it described them.
    described: Option<Option<SchemaRef>>,
    running: Option<Running>,
    /// Whether it ran to its end, after which executing it again completes with no rows.
    done: bool,
}

/// Where a statement's rows come from.
enum Source {
    /// The stream is behind a mutex only so that a connection is `Sync`; it is never locked
    /// but through `&mut`.
    Spark(
        Mutex<BoxStream<'static, Result<ExecutePlanResponse, Status>>>,
        VecDeque<RecordBatch>,
    ),
    Batches(VecDeque<RecordBatch>),
}

struct Rows {
    source: Source,
    schema: Option<SchemaRef>,
}

impl Rows {
    fn spark(stream: BoxStream<'static, Result<ExecutePlanResponse, Status>>) -> Self {
        Self {
            source: Source::Spark(Mutex::new(stream), VecDeque::new()),
            schema: None,
        }
    }

    fn batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            source: Source::Batches(batches.into()),
            schema: Some(schema),
        }
    }

    async fn next(&mut self, guard: &Guard) -> Result<Option<RecordBatch>, PgError> {
        loop {
            match &mut self.source {
                Source::Batches(batches) => return Ok(batches.pop_front()),
                Source::Spark(stream, pending) => {
                    if let Some(batch) = pending.pop_front() {
                        return Ok(Some(batch));
                    }
                    let stream = stream.get_mut().unwrap_or_else(PoisonError::into_inner);
                    let Some(response) = guard.run(async { Ok(stream.next().await) }).await? else {
                        return Ok(None);
                    };
                    let response = response.map_err(|status| from_status(&status))?;
                    let data = match response.response_type {
                        Some(ResponseType::ArrowBatch(batch)) => batch.data,
                        Some(ResponseType::SqlCommandResult(SqlCommandResult {
                            relation:
                                Some(Relation {
                                    rel_type:
                                        Some(relation::RelType::LocalRelation(LocalRelation {
                                            data: Some(data),
                                            ..
                                        })),
                                    ..
                                }),
                        })) => data,
                        _ => continue,
                    };
                    let reader = StreamReader::try_new(Cursor::new(data), None)?;
                    if self.schema.is_none() {
                        self.schema = Some(reader.schema());
                    }
                    for batch in reader {
                        pending.push_back(batch?);
                    }
                }
            }
        }
    }

    fn push_front(&mut self, batch: RecordBatch) {
        match &mut self.source {
            Source::Spark(_, pending) | Source::Batches(pending) => pending.push_front(batch),
        }
    }

    /// The schema of the rows, waiting for the first of them if it is not known yet.
    async fn schema(&mut self, guard: &Guard) -> Result<Option<SchemaRef>, PgError> {
        if self.schema.is_none()
            && let Some(batch) = self.next(guard).await?
        {
            self.schema.get_or_insert_with(|| batch.schema());
            self.push_front(batch);
        }
        Ok(self.schema.clone())
    }
}

/// A column of a result as it is sent.
#[derive(Clone)]
struct Column {
    oid: u32,
    binary: bool,
}

/// A statement's rows as they are sent.
struct Running {
    rows: Rows,
    columns: Option<Vec<Column>>,
    /// A batch partly sent, and the row it is sent up to.
    batch: Option<(RecordBatch, usize)>,
    sent: u64,
    /// The original statement, for its tag.
    sql: String,
}

/// What stops a statement: a cancel request, and its timeout.
#[derive(Clone)]
struct Guard {
    token: CancellationToken,
    deadline: Option<Instant>,
}

impl Guard {
    async fn run<T>(&self, work: impl Future<Output = Result<T, PgError>>) -> Result<T, PgError> {
        let timeout = async {
            match self.deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.token.cancelled() => Err(PgError::canceled()),
            () = timeout => Err(PgError::timed_out()),
            result = work => result,
        }
    }
}

fn is_binary(formats: &[i16], i: usize) -> bool {
    match formats {
        [] => false,
        [format] => *format == 1,
        formats => formats.get(i) == Some(&1),
    }
}

fn columns_of(schema: &Schema, formats: &[i16]) -> Vec<Column> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| Column {
            oid: pg_type_of(field).0,
            binary: is_binary(formats, i),
        })
        .collect()
}

fn fields_of(schema: &Schema, formats: &[i16]) -> Vec<FieldDescription> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let (type_oid, type_modifier) = pg_type_of(field);
            FieldDescription {
                name: field.name().clone(),
                table_oid: 0,
                column: 0,
                type_oid,
                type_len: type_len(type_oid),
                type_modifier,
                format: i16::from(is_binary(formats, i)),
            }
        })
        .collect()
}

/// A schema of text columns named `names`, as session commands answer.
fn text_schema(names: &[&str]) -> SchemaRef {
    Arc::new(Schema::new(
        names
            .iter()
            .map(|name| Field::new(*name, datafusion::arrow::datatypes::DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ))
}

/// The columns of a session command's rows, if it returns any.
fn session_columns(command: &SessionCommand) -> Option<Vec<String>> {
    match command {
        SessionCommand::Show(name) => Some(vec![name.to_ascii_lowercase()]),
        SessionCommand::ShowAll => Some(vec![
            "name".to_string(),
            "setting".to_string(),
            "description".to_string(),
        ]),
        _ => None,
    }
}

/// The text literal of each parameter, as a translated statement takes them.
struct Literals(Vec<String>);

impl Params for Literals {
    fn literal(&self, n: usize) -> Result<String, PgError> {
        self.0.literal(n)
    }
}

struct Connection {
    writer: Box<dyn AsyncWrite + Unpin + Send + Sync>,
    out: Output,
    shared: Arc<Shared>,
    session_id: String,
    /// Holds the session open while the connection is.
    lease: SessionLease,
    user: String,
    pid: i32,
    backend: Arc<Backend>,
    settings: Settings,
    oids: Mutex<Oids>,
    transaction: Transaction,
    /// Whether the transaction block has run a write, which committed.
    wrote: bool,
    statements: HashMap<String, Arc<Prepared>>,
    portals: HashMap<String, Portal>,
}

impl Connection {
    async fn flush(&mut self) -> Result<(), PgError> {
        self.out.flush(&mut self.writer).await?;
        Ok(())
    }

    async fn flush_if_full(&mut self) -> Result<(), PgError> {
        if self.out.len() >= FLUSH_BYTES {
            self.flush().await?;
        }
        Ok(())
    }

    fn server(&self) -> &SparkConnectServer {
        &self.shared.server
    }

    async fn context(&self) -> Result<SessionContext, PgError> {
        self.server()
            .session_manager()
            .get_or_create_session_context(self.session_id.clone(), self.user.clone())
            .await
            .map_err(|e| from_status(&Status::internal(e.to_string())))
    }

    /// The session's current database, which stands for the schema `public`.
    async fn database(&self) -> Result<String, PgError> {
        let ctx = self.context().await?;
        let manager = ctx.extension::<CatalogManager>()?;
        let namespace = manager.default_database().map_err(PgError::internal)?;
        let parts: Vec<Arc<str>> = namespace.into();
        Ok(parts
            .iter()
            .map(|p| p.as_ref())
            .collect::<Vec<_>>()
            .join("."))
    }

    fn guard(&self) -> Guard {
        let token = CancellationToken::new();
        *self
            .backend
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(token.clone());
        Guard {
            token,
            deadline: self
                .settings
                .statement_timeout
                .map(|timeout| Instant::now() + timeout),
        }
    }

    fn unguard(&self) {
        self.backend
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    /// Runs a statement of Lakeserve's to its end, for the endpoint's own needs.
    async fn run_internal(&self, sql: String) -> Result<(), PgError> {
        let guard = Guard {
            token: CancellationToken::new(),
            deadline: None,
        };
        let stream = self
            .server()
            .execute_sql_responses(self.session_id.clone(), self.user.clone(), sql, None)
            .await
            .map_err(|status| from_status(&status))?;
        let mut rows = Rows::spark(stream);
        while rows.next(&guard).await?.is_some() {}
        Ok(())
    }

    /// Tells the client it is in, after its authentication.
    async fn begin(&mut self, startup: &StartupParams, secret: i32) -> Result<(), PgError> {
        let mut unknown = Vec::new();
        for (name, value) in &startup.params {
            match name.as_str() {
                "user" | "database" | "replication" => {}
                "options" => {
                    // `-c name=value` and `--name=value`, as libpq's `options`.
                    let mut words = value.split_whitespace();
                    while let Some(word) = words.next() {
                        let setting = if word == "-c" {
                            words.next().unwrap_or_default()
                        } else {
                            word.strip_prefix("-c")
                                .or_else(|| word.strip_prefix("--"))
                                .unwrap_or_default()
                        };
                        if let Some((name, value)) = setting.split_once('=') {
                            let _ = self
                                .apply_setting(&name.replace('-', "_"), Some(value))
                                .await;
                        }
                    }
                }
                name if name.starts_with("_pq_.") => unknown.push(name.to_string()),
                name => {
                    let _ = self.apply_setting(name, Some(value)).await;
                }
            }
        }
        self.out.buf.clear();
        if startup.minor > 0 || !unknown.is_empty() {
            self.out.negotiate_protocol_version(0, &unknown);
        }
        if let Some(database) = &startup.database
            && !database.is_empty()
            && !DEFAULT_DATABASES.contains(&database.as_str())
        {
            let used = self
                .run_internal(format!("USE {}", quote_identifier(database)))
                .await;
            // libpq names the user's database when the client names none, which Lakeserve
            // seldom has: the session stays in its default database then.
            if used.is_err() && *database != startup.user {
                return Err(PgError::fatal(
                    code::INVALID_CATALOG_NAME,
                    format!("database \"{database}\" does not exist"),
                ));
            }
        }
        let database = self.database().await?;
        self.settings.connected(database);
        self.out.authentication(0, &[]);
        for (name, value) in self.settings.reported() {
            self.out.parameter_status(name, &value);
        }
        self.out.parameter_status("server_version", SERVER_VERSION);
        self.out.backend_key_data(self.pid, secret);
        self.out.ready_for_query(Transaction::Idle.status());
        self.flush().await
    }

    /// Sets `name`, and tells the client and Lakeserve of what changed.
    async fn apply_setting(&mut self, name: &str, value: Option<&str>) -> Result<(), PgError> {
        self.apply_setting_scoped(name, value, false).await
    }

    /// Sets `name` for the session, or until the transaction ends if `local`, and tells the
    /// client and Lakeserve of what changed; if Lakeserve refuses the change, the setting
    /// keeps its value. `set_config(name, value, is_local)` takes this too.
    async fn apply_setting_scoped(
        &mut self,
        name: &str,
        value: Option<&str>,
        local: bool,
    ) -> Result<(), PgError> {
        let saved = self.settings.clone();
        let changed = self.settings.set_scoped(name, value, local)?;
        if let Err(error) = self.apply_changes(vec![changed]).await {
            self.settings = saved;
            return Err(error);
        }
        Ok(())
    }

    /// Tells Lakeserve, then the client, of what settings changed.
    async fn apply_changes(&mut self, changes: Vec<Changed>) -> Result<(), PgError> {
        for changed in &changes {
            if let Some(time_zone) = &changed.time_zone {
                self.run_internal(format!(
                    "SET TIME ZONE {}",
                    crate::types::spark_string(time_zone)
                ))
                .await?;
            }
            if let Some(database) = &changed.database {
                self.run_internal(format!("USE {}", quote_identifier(database)))
                    .await?;
            }
        }
        for changed in changes {
            if let Some((name, value)) = changed.report {
                self.out.parameter_status(name, &value);
            }
            if let Some(notice) = changed.notice {
                self.out.error(&notice);
            }
        }
        Ok(())
    }

    async fn run<R: AsyncRead + Unpin>(&mut self, reader: &mut R) -> Result<(), PgError> {
        // After an error in the extended protocol, messages are skipped until `Sync`.
        let mut skipping = false;
        loop {
            let Some((tag, body)) = read_message(reader).await? else {
                return Ok(());
            };
            if self.lease.is_closed() {
                return Err(session_closed());
            }
            let message = parse_frontend(tag, body)?;
            match message {
                Frontend::Terminate => return Ok(()),
                Frontend::Sync => {
                    skipping = false;
                    if self.transaction == Transaction::Idle {
                        self.portals.clear();
                    }
                    self.out.ready_for_query(self.transaction.status());
                    self.flush().await?;
                }
                Frontend::Flush => self.flush().await?,
                Frontend::Query(sql) => {
                    skipping = false;
                    self.simple_query(&sql).await?;
                    self.out.ready_for_query(self.transaction.status());
                    self.flush().await?;
                }
                _ if skipping => {}
                Frontend::Password => {
                    return Err(PgError::protocol("unexpected password message"));
                }
                Frontend::CopyData | Frontend::CopyDone | Frontend::CopyFail => {}
                message => {
                    if let Err(error) = self.extended(message).await {
                        if error.severity == crate::error::Severity::Fatal {
                            return Err(error);
                        }
                        self.fail(&error);
                        skipping = true;
                    }
                }
            }
        }
    }

    /// Reports `error` for a statement, which fails the transaction block it is in.
    fn fail(&mut self, error: &PgError) {
        self.out.error(error);
        if self.transaction == Transaction::Block {
            self.transaction = Transaction::Failed;
        }
    }

    async fn simple_query(&mut self, sql: &str) -> Result<(), PgError> {
        let statements = match crate::lexer::split_statements(sql) {
            Ok(statements) => statements,
            Err(error) => {
                self.fail(&error);
                return Ok(());
            }
        };
        if statements.iter().all(|s| s.trim().is_empty()) {
            self.out.empty_query_response();
            return Ok(());
        }
        // Several statements in one query run in one implicit transaction in PostgreSQL;
        // Lakeserve commits each write on its own, so only one of them may write.
        let writes = statements.iter().filter(|s| is_write(s)).count();
        if statements.len() > 1 && writes > 1 && self.transaction != Transaction::Failed {
            self.fail(
                &PgError::unsupported(
                    "several writes in one query: Lakeserve commits each write on its own",
                )
                .with_hint("send each write as a query of its own"),
            );
            return Ok(());
        }
        for statement in statements {
            let kind = match classify(statement) {
                Ok(Kind::Empty) => continue,
                Ok(kind) => kind,
                Err(error) => {
                    self.fail(&error);
                    return Ok(());
                }
            };
            let prepared = Arc::new(Prepared {
                sql: statement.to_string(),
                kind,
                param_types: vec![],
            });
            let mut portal = Portal {
                statement: prepared,
                params: vec![],
                formats: vec![],
                described: None,
                running: None,
                done: false,
            };
            let guard = self.guard();
            let result = self.execute(&mut portal, 0, true, &guard).await;
            self.unguard();
            match result {
                Ok(_) => {}
                Err(error) if error.severity == crate::error::Severity::Fatal => return Err(error),
                Err(error) => {
                    self.fail(&error);
                    return Ok(());
                }
            }
            self.flush_if_full().await?;
        }
        Ok(())
    }

    async fn extended(&mut self, message: Frontend) -> Result<(), PgError> {
        match message {
            Frontend::Parse { name, query, types } => {
                if !name.is_empty() && self.statements.contains_key(&name) {
                    return Err(PgError::new(
                        code::DUPLICATE_PREPARED_STATEMENT,
                        format!("prepared statement \"{name}\" already exists"),
                    ));
                }
                let statements = crate::lexer::split_statements(&query)?;
                if statements.iter().filter(|s| !s.trim().is_empty()).count() > 1 {
                    return Err(PgError::syntax(
                        "cannot insert multiple commands into a prepared statement",
                    ));
                }
                let kind = classify(&query)?;
                let param_types = self.param_types(&query, &kind, &types).await?;
                if let Kind::Lakeserve = kind {
                    let literals = null_literals(&param_types);
                    translate(&query, &literals, &self.database().await?)?;
                }
                self.statements.insert(
                    name,
                    Arc::new(Prepared {
                        sql: query,
                        kind,
                        param_types,
                    }),
                );
                self.out.parse_complete();
            }
            Frontend::Bind {
                portal,
                statement,
                param_formats,
                params,
                result_formats,
            } => {
                let prepared = self.statement(&statement)?;
                if params.len() != prepared.param_types.len() {
                    return Err(PgError::new(
                        code::PROTOCOL_VIOLATION,
                        format!(
                            "bind message supplies {} parameters, but prepared statement \"{statement}\" requires {}",
                            params.len(),
                            prepared.param_types.len()
                        ),
                    ));
                }
                if param_formats.len() > 1 && param_formats.len() != params.len() {
                    return Err(PgError::new(
                        code::PROTOCOL_VIOLATION,
                        format!(
                            "bind message has {} parameter formats but {} parameters",
                            param_formats.len(),
                            params.len()
                        ),
                    ));
                }
                let time_zone = self.settings.time_zone;
                let values = params
                    .iter()
                    .enumerate()
                    .map(|(i, value)| match value {
                        None => Ok(Value::Null),
                        Some(bytes) => decode_param(
                            prepared.param_types[i],
                            is_binary(&param_formats, i),
                            bytes,
                            &time_zone,
                        ),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if self.transaction == Transaction::Failed && !is_transaction_end(&prepared.kind) {
                    return Err(aborted());
                }
                self.portals.insert(
                    portal,
                    Portal {
                        statement: prepared,
                        params: values,
                        formats: result_formats,
                        described: None,
                        running: None,
                        done: false,
                    },
                );
                self.out.bind_complete();
            }
            Frontend::Describe {
                portal: false,
                name,
            } => {
                let prepared = self.statement(&name)?;
                self.out.parameter_description(&prepared.param_types);
                let literals = null_literals(&prepared.param_types);
                let schema = self.describe(&prepared, &literals).await?;
                match schema {
                    Some(schema) => self.out.row_description(&fields_of(&schema, &[])),
                    None => self.out.no_data(),
                }
            }
            Frontend::Describe { portal: true, name } => {
                let mut portal = self.portals.remove(&name).ok_or_else(|| {
                    PgError::new(
                        code::INVALID_CURSOR_NAME,
                        format!("portal \"{name}\" does not exist"),
                    )
                })?;
                let schema = match &portal.described {
                    Some(schema) => Ok(schema.clone()),
                    None => {
                        let literals =
                            Literals(literals_of(&portal.params, &portal.statement.param_types));
                        let statement = Arc::clone(&portal.statement);
                        self.describe(&statement, &literals).await
                    }
                };
                let schema = match schema {
                    Ok(schema) => schema,
                    Err(error) => {
                        self.portals.insert(name, portal);
                        return Err(error);
                    }
                };
                match &schema {
                    Some(schema) => self
                        .out
                        .row_description(&fields_of(schema, &portal.formats)),
                    None => self.out.no_data(),
                }
                portal.described = Some(schema);
                self.portals.insert(name, portal);
            }
            Frontend::Execute {
                portal: name,
                max_rows,
            } => {
                let mut portal = self.portals.remove(&name).ok_or_else(|| {
                    PgError::new(
                        code::INVALID_CURSOR_NAME,
                        format!("portal \"{name}\" does not exist"),
                    )
                })?;
                let guard = self.guard();
                let max = usize::try_from(max_rows).unwrap_or(0);
                let result = self.execute(&mut portal, max, false, &guard).await;
                self.unguard();
                if !matches!(result, Ok(true)) {
                    portal.running = None;
                    portal.done = true;
                }
                self.portals.insert(name, portal);
                result?;
            }
            Frontend::Close { portal, name } => {
                if portal {
                    self.portals.remove(&name);
                } else {
                    self.statements.remove(&name);
                }
                self.out.close_complete();
            }
            Frontend::FunctionCall => {
                return Err(PgError::unsupported("the function call protocol"));
            }
            _ => return Err(PgError::protocol("unexpected message")),
        }
        Ok(())
    }

    fn statement(&self, name: &str) -> Result<Arc<Prepared>, PgError> {
        self.statements.get(name).cloned().ok_or_else(|| {
            PgError::new(
                code::INVALID_SQL_STATEMENT_NAME,
                format!("prepared statement \"{name}\" does not exist"),
            )
        })
    }

    fn catalog_session(&self, database: String) -> CatalogSession {
        CatalogSession {
            database,
            user: self.user.clone(),
            pid: self.pid,
            settings: self.settings.all(),
            application_name: self
                .settings
                .get("application_name")
                .unwrap_or_default()
                .to_string(),
            started: self.shared.started,
        }
    }

    async fn plan_catalog(&self, sql: &str) -> Result<catalog::CatalogQuery, PgError> {
        let ctx = self.context().await?;
        let database = self.database().await?;
        let session = self.catalog_session(database);
        catalog::plan(sql, &ctx, session, &self.oids).await
    }

    /// The types of the parameters of `sql`: those the client gave, and for the others what
    /// the statement tells, or `text`.
    async fn param_types(
        &self,
        sql: &str,
        kind: &Kind,
        given: &[u32],
    ) -> Result<Vec<u32>, PgError> {
        let count = param_count(sql).max(given.len());
        let mut types = vec![0u32; count];
        types[..given.len()].copy_from_slice(given);
        if types.iter().all(|t| *t != 0) {
            return Ok(types);
        }
        match kind {
            Kind::Catalog => {
                let inferred = match self.plan_catalog(sql).await {
                    Ok(query) => query.parameter_types(count),
                    Err(error) => Err(error),
                };
                match inferred {
                    Ok(inferred) => {
                        for (slot, inferred) in types.iter_mut().zip(inferred) {
                            if *slot == 0 {
                                *slot = inferred;
                            }
                        }
                    }
                    // A query of Lakeserve's tables that calls a catalog function.
                    Err(error) if error.code == code::UNDEFINED_TABLE => {
                        return Box::pin(self.param_types(sql, &Kind::Lakeserve, &types)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
            Kind::Lakeserve => {
                let database = self.database().await?;
                let hints = param_hints(sql, &database)?;
                let mut tables: Vec<&String> = hints.tables.iter().collect();
                if let Some(table) = &hints.insert_table {
                    tables.push(table);
                }
                let mut columns: HashMap<String, u32> = HashMap::new();
                let mut table_columns: HashMap<&String, HashMap<String, u32>> = HashMap::new();
                let mut insert_columns: Vec<(String, u32)> = Vec::new();
                for table in tables {
                    let Ok(Some(schema)) = self
                        .server()
                        .describe_sql(
                            self.session_id.clone(),
                            self.user.clone(),
                            format!("SELECT * FROM {table}"),
                        )
                        .await
                    else {
                        continue;
                    };
                    for field in schema.fields() {
                        let type_oid = pg_type_of(field).0;
                        columns
                            .entry(field.name().to_ascii_lowercase())
                            .or_insert(type_oid);
                        table_columns
                            .entry(table)
                            .or_default()
                            .insert(field.name().to_ascii_lowercase(), type_oid);
                        if Some(table) == hints.insert_table.as_ref() {
                            insert_columns.push((field.name().to_ascii_lowercase(), type_oid));
                        }
                    }
                }
                for (n, context) in &hints.contexts {
                    let Some(slot) = n.checked_sub(1).and_then(|i| types.get_mut(i)) else {
                        continue;
                    };
                    if *slot != 0 {
                        continue;
                    }
                    *slot = match context {
                        ParamContext::Column {
                            qualifier,
                            name,
                            array,
                        } => {
                            // A qualifier that names no table read, as a subquery's alias,
                            // leaves the column to any table.
                            let columns = match qualifier.as_deref().and_then(|q| hints.table_of(q))
                            {
                                Some(table) => table_columns.get(table),
                                None => Some(&columns),
                            };
                            match columns.and_then(|c| c.get(&name.to_ascii_lowercase())) {
                                Some(type_oid) if *array => {
                                    type_info(*type_oid).map_or(0, |info| info.array)
                                }
                                Some(type_oid) => *type_oid,
                                None => 0,
                            }
                        }
                        ParamContext::Insert { index, name } => match name {
                            Some(name) => insert_columns
                                .iter()
                                .find(|(column, _)| column == &name.to_ascii_lowercase())
                                .map_or(0, |(_, t)| *t),
                            None => insert_columns.get(*index).map_or(0, |(_, t)| *t),
                        },
                        ParamContext::Count => oid::INT8,
                        ParamContext::Cast(type_oid) => *type_oid,
                    };
                }
            }
            Kind::Empty | Kind::Session(_) => {}
        }
        for slot in &mut types {
            if *slot == 0 {
                *slot = oid::TEXT;
            }
        }
        Ok(types)
    }

    /// The rows that `statement` returns with `literals` for its parameters, without
    /// running it if it can be told otherwise.
    async fn describe(
        &mut self,
        statement: &Prepared,
        literals: &Literals,
    ) -> Result<Option<SchemaRef>, PgError> {
        match &statement.kind {
            Kind::Empty => Ok(None),
            Kind::Session(command) => Ok(session_columns(command)
                .map(|names| text_schema(&names.iter().map(String::as_str).collect::<Vec<_>>()))),
            Kind::Catalog => {
                let described = match self.plan_catalog(&statement.sql).await {
                    Ok(query) => query.describe(param_count(&statement.sql)),
                    Err(error) => Err(error),
                };
                match described {
                    Ok(schema) => Ok(Some(schema)),
                    Err(error) if error.code == code::UNDEFINED_TABLE => {
                        let fallback = Prepared {
                            sql: statement.sql.clone(),
                            kind: Kind::Lakeserve,
                            param_types: statement.param_types.clone(),
                        };
                        Box::pin(self.describe(&fallback, literals)).await
                    }
                    Err(error) => Err(error),
                }
            }
            Kind::Lakeserve => {
                if !returns_rows(&statement.sql) {
                    return Ok(None);
                }
                let database = self.database().await?;
                let translation = translate(&statement.sql, literals, &database)?;
                if is_query(&statement.sql) {
                    return self
                        .server()
                        .describe_sql(self.session_id.clone(), self.user.clone(), translation.sql)
                        .await
                        .map_err(|status| from_status(&status));
                }
                // A command that lists something, as `SHOW TABLES`, tells its rows only by
                // running; it changes nothing.
                let guard = self.guard();
                let result = async {
                    let stream = self
                        .server()
                        .execute_sql_responses(
                            self.session_id.clone(),
                            self.user.clone(),
                            translation.sql,
                            guard.deadline,
                        )
                        .await
                        .map_err(|status| from_status(&status))?;
                    Rows::spark(stream).schema(&guard).await
                }
                .await;
                self.unguard();
                result
            }
        }
    }

    /// Runs `portal` and sends up to `max` of its rows, or all if 0: `Ok(true)` if rows remain.
    /// With `describe`, the rows come after their `RowDescription`, as a simple query sends.
    async fn execute(
        &mut self,
        portal: &mut Portal,
        max: usize,
        describe: bool,
        guard: &Guard,
    ) -> Result<bool, PgError> {
        let statement = Arc::clone(&portal.statement);
        if self.transaction == Transaction::Failed && !is_transaction_end(&statement.kind) {
            return Err(aborted());
        }
        if portal.done {
            self.out.command_complete(&command_tag(&statement.sql, 0));
            return Ok(false);
        }
        if portal.running.is_none() {
            let rows = match &statement.kind {
                Kind::Empty => {
                    self.out.empty_query_response();
                    return Ok(false);
                }
                Kind::Session(command) => {
                    let tag = self
                        .session_command(command, describe, &portal.formats)
                        .await?;
                    self.out.command_complete(&tag);
                    return Ok(false);
                }
                Kind::Catalog => {
                    let result = match self.plan_catalog(&statement.sql).await {
                        Ok(query) => query.run(&portal.params),
                        Err(error) => Err(error),
                    };
                    match result {
                        Ok((schema, batches)) => Rows::batches(schema, batches),
                        Err(error) if error.code == code::UNDEFINED_TABLE => {
                            match self.start_lakeserve(&statement, portal, guard).await? {
                                Some(rows) => rows,
                                None => return Ok(false),
                            }
                        }
                        Err(error) => return Err(error),
                    }
                }
                Kind::Lakeserve => match self.start_lakeserve(&statement, portal, guard).await? {
                    Some(rows) => rows,
                    None => return Ok(false),
                },
            };
            portal.running = Some(Running {
                rows,
                columns: None,
                batch: None,
                sent: 0,
                sql: statement.sql.clone(),
            });
        }
        self.send_portal(portal, &statement, max, describe, guard)
            .await
    }

    /// Starts `statement` in Lakeserve: its rows, or `None` if it is a command, which has run
    /// to its end and been completed.
    /// The Spark types that the string literals of `INSERT ... VALUES` are cast to, from the
    /// columns they are written to, by token index: PostgreSQL types a quoted value from its
    /// column, where Spark does not write a string into a column of another type.
    async fn insert_casts(
        &self,
        sql: &str,
        database: &str,
    ) -> Result<HashMap<usize, String>, PgError> {
        let literals = insert_literals(sql);
        if literals.is_empty() {
            return Ok(HashMap::new());
        }
        let Some(table) = param_hints(sql, database)?.insert_table else {
            return Ok(HashMap::new());
        };
        let Ok(Some(schema)) = self
            .server()
            .describe_sql(
                self.session_id.clone(),
                self.user.clone(),
                format!("SELECT * FROM {table}"),
            )
            .await
        else {
            return Ok(HashMap::new());
        };
        let fields = schema.fields();
        Ok(literals
            .into_iter()
            .filter_map(|(j, context)| {
                let ParamContext::Insert { index, name } = context else {
                    return None;
                };
                let field = match name {
                    Some(name) => fields.iter().find(|f| f.name().eq_ignore_ascii_case(&name)),
                    None => fields.get(index),
                }?;
                spark_cast_type(field.data_type()).map(|spark| (j, spark))
            })
            .collect())
    }

    async fn start_lakeserve(
        &mut self,
        statement: &Prepared,
        portal: &Portal,
        guard: &Guard,
    ) -> Result<Option<Rows>, PgError> {
        let sql = &statement.sql;
        if is_write(sql) && self.settings.read_only() {
            return Err(Settings::read_only_error());
        }
        if is_write(sql) && self.transaction == Transaction::Block {
            if self.wrote {
                return Err(PgError::unsupported(
                    "a second write in a transaction block: Lakeserve commits each write on its own, so a transaction can hold one write",
                )
                .with_hint("commit the transaction before the next write"));
            }
            self.wrote = true;
        }
        let literals = Literals(literals_of(&portal.params, &statement.param_types));
        let database = self.database().await?;
        let casts = self.insert_casts(sql, &database).await?;
        let translation = translate_with_casts(sql, &literals, &database, &casts)?;
        for notice in &translation.notices {
            self.out.error(notice);
        }
        let stream = guard
            .run(async {
                self.server()
                    .execute_sql_responses(
                        self.session_id.clone(),
                        self.user.clone(),
                        translation.sql.clone(),
                        guard.deadline,
                    )
                    .await
                    .map_err(|status| from_status(&status))
            })
            .await?;
        let mut rows = Rows::spark(stream);
        if !returns_rows(sql) {
            while rows.next(guard).await?.is_some() {}
            let count = insert_values_rows(sql).unwrap_or(0);
            self.out.command_complete(&command_tag(sql, count));
            return Ok(None);
        }
        Ok(Some(rows))
    }

    /// Sends the rows of a running portal, after their description if `describe`.
    async fn send_portal(
        &mut self,
        portal: &mut Portal,
        statement: &Prepared,
        max: usize,
        describe: bool,
        guard: &Guard,
    ) -> Result<bool, PgError> {
        let Some(mut running) = portal.running.take() else {
            return Ok(false);
        };
        if running.columns.is_none() {
            let schema = match &portal.described {
                Some(schema) => schema.clone(),
                None => running.rows.schema(guard).await?,
            };
            let schema = match schema {
                Some(schema) => Some(schema),
                // A query with no rows may send no schema: Lakeserve tells it.
                None if is_query(&running.sql) => {
                    let literals = Literals(literals_of(&portal.params, &statement.param_types));
                    let translation = translate(&running.sql, &literals, &self.database().await?)?;
                    self.server()
                        .describe_sql(self.session_id.clone(), self.user.clone(), translation.sql)
                        .await
                        .map_err(|status| from_status(&status))?
                }
                None => None,
            };
            if let Some(schema) = &schema {
                if describe {
                    self.out
                        .row_description(&fields_of(schema, &portal.formats));
                }
                running.columns = Some(columns_of(schema, &portal.formats));
            } else {
                running.columns = Some(vec![]);
            }
        }
        let more = self.send_rows(&mut running, max, guard).await?;
        if more {
            self.out.portal_suspended();
            portal.running = Some(running);
            return Ok(true);
        }
        self.out
            .command_complete(&command_tag(&running.sql, running.sent));
        Ok(false)
    }

    /// Sends rows until `max` of them, or all if 0: whether rows remain.
    async fn send_rows(
        &mut self,
        running: &mut Running,
        max: usize,
        guard: &Guard,
    ) -> Result<bool, PgError> {
        let columns = running.columns.clone().unwrap_or_default();
        let context = EncodeContext {
            time_zone: self.settings.time_zone,
        };
        let mut sent = 0usize;
        loop {
            if max > 0 && sent >= max {
                // Rows remain only if there is another; a portal that ends exactly at `max`
                // still suspends, as PostgreSQL's does.
                return Ok(true);
            }
            let (batch, offset) = match running.batch.take() {
                Some(pending) => pending,
                None => match running.rows.next(guard).await? {
                    Some(batch) => (batch, 0),
                    None => return Ok(false),
                },
            };
            if batch.num_columns() != columns.len() {
                return Err(PgError::internal(format!(
                    "a result has {} columns where {} were described",
                    batch.num_columns(),
                    columns.len()
                )));
            }
            let end = if max == 0 {
                batch.num_rows()
            } else {
                batch.num_rows().min(offset + (max - sent))
            };
            // Only the rows sent now are converted.
            let rows = batch.slice(offset, end - offset);
            let schema = rows.schema();
            let encoders = rows
                .columns()
                .iter()
                .zip(schema.fields())
                .zip(&columns)
                .map(|((array, field), column)| {
                    ColumnEncoder::try_new(field, array, column.oid, column.binary, &context)
                })
                .collect::<Result<Vec<_>, _>>()?;
            for row in 0..rows.num_rows() {
                let start = self.out.len();
                let at = self.out.begin_data_row(encoders.len());
                if let Err(error) = write_row(&encoders, row, &mut self.out.buf) {
                    self.out.buf.truncate(start);
                    return Err(error);
                }
                self.out.end_data_row(at);
                if self.out.len() >= FLUSH_BYTES {
                    guard.run(async { self.flush().await }).await?;
                }
            }
            sent += end - offset;
            running.sent += (end - offset) as u64;
            if end < batch.num_rows() {
                running.batch = Some((batch, end));
            }
        }
    }

    /// Runs a session command and sends its rows: its tag.
    async fn session_command(
        &mut self,
        command: &SessionCommand,
        describe: bool,
        formats: &[i16],
    ) -> Result<String, PgError> {
        let tag = command.tag().to_string();
        match command {
            SessionCommand::Set { name, value, local } => {
                self.apply_setting_scoped(name, value.as_deref(), *local)
                    .await?;
            }
            SessionCommand::Reset(Some(name)) => self.apply_setting(name, None).await?,
            SessionCommand::Reset(None) => self.reset().await?,
            SessionCommand::Show(name) => {
                let value = self.settings.get(name).map(str::to_string).ok_or_else(|| {
                    PgError::new(
                        code::UNDEFINED_OBJECT,
                        format!("unrecognized configuration parameter \"{name}\""),
                    )
                })?;
                let column = name.to_ascii_lowercase();
                self.text_rows(&[column.as_str()], vec![vec![value]], describe, formats);
            }
            SessionCommand::ShowAll => {
                let rows = self
                    .settings
                    .all()
                    .into_iter()
                    .map(|(name, value, description)| {
                        vec![name.to_string(), value, description.to_string()]
                    })
                    .collect();
                self.text_rows(&["name", "setting", "description"], rows, describe, formats);
            }
            SessionCommand::Begin(modes) => {
                if self.transaction != Transaction::Idle {
                    self.out.error(&PgError::warning(
                        "there is already a transaction in progress",
                    ));
                    self.settings.set_transaction(modes)?;
                } else {
                    self.transaction = Transaction::Block;
                    self.wrote = false;
                    self.settings.begin(modes);
                }
            }
            SessionCommand::Commit { chain } | SessionCommand::Rollback { chain } => {
                let failed = self.transaction == Transaction::Failed;
                let commit = matches!(command, SessionCommand::Commit { .. }) && !failed;
                if self.transaction == Transaction::Idle {
                    if *chain {
                        return Err(PgError::new(
                            code::NO_ACTIVE_SQL_TRANSACTION,
                            format!("{tag} AND CHAIN can only be used in transaction blocks"),
                        ));
                    }
                    self.out
                        .error(&PgError::warning("there is no transaction in progress"));
                }
                if !commit && self.wrote {
                    self.out.error(&PgError::warning(
                        "the write of this transaction was already committed: Lakeserve commits each write as it runs",
                    ));
                }
                let changes = self.settings.end(commit, *chain);
                self.transaction = if *chain {
                    Transaction::Block
                } else {
                    Transaction::Idle
                };
                self.wrote = false;
                self.apply_changes(changes).await?;
                if failed {
                    return Ok("ROLLBACK".to_string());
                }
            }
            SessionCommand::Savepoint(_)
            | SessionCommand::Release(_)
            | SessionCommand::RollbackTo(_)
                if self.transaction == Transaction::Idle =>
            {
                return Err(PgError::new(
                    code::NO_ACTIVE_SQL_TRANSACTION,
                    format!("{tag} can only be used in transaction blocks"),
                ));
            }
            SessionCommand::Savepoint(name) => self.settings.savepoint(name, self.wrote),
            SessionCommand::Release(name) => self.settings.release(name)?,
            SessionCommand::RollbackTo(name) => {
                let changes = self.settings.rollback_to(name, self.wrote)?;
                self.transaction = Transaction::Block;
                self.apply_changes(changes).await?;
            }
            SessionCommand::SetTransaction(modes) => {
                let changed = self.settings.set_transaction(modes)?;
                self.apply_changes(vec![changed]).await?;
            }
            SessionCommand::SetSessionCharacteristics(modes) => {
                let saved = self.settings.clone();
                match self.settings.set_session_characteristics(modes) {
                    Ok(changes) => self.apply_changes(changes).await?,
                    Err(error) => {
                        self.settings = saved;
                        return Err(error);
                    }
                }
            }
            SessionCommand::SetRole(role) => {
                if let Some(role) = role
                    && *role != self.user
                {
                    return Err(PgError::unsupported(format!(
                        "roles are not supported by Lakeserve: the session's user is \"{}\"",
                        self.user
                    )));
                }
            }
            SessionCommand::Discard(Discard::Plans | Discard::Sequences) => {}
            SessionCommand::Discard(Discard::All) => {
                if self.transaction != Transaction::Idle {
                    return Err(PgError::new(
                        "25001",
                        "DISCARD ALL cannot run inside a transaction block",
                    ));
                }
                self.statements.clear();
                self.portals.clear();
                self.discard_session().await?;
            }
            SessionCommand::Deallocate(name) => match name {
                Some(name) => {
                    if self.statements.remove(name).is_none() {
                        return Err(PgError::new(
                            code::INVALID_SQL_STATEMENT_NAME,
                            format!("prepared statement \"{name}\" does not exist"),
                        ));
                    }
                }
                None => self.statements.clear(),
            },
        }
        Ok(tag)
    }

    /// Resets every setting to the value it connected with.
    async fn reset(&mut self) -> Result<(), PgError> {
        let changes = self.settings.reset_all();
        self.apply_changes(changes).await
    }

    /// Replaces the session in Lakeserve with a new one, which has none of the old one's
    /// temporary views, Spark settings or current database, and resets every setting.
    async fn discard_session(&mut self) -> Result<(), PgError> {
        let old = std::mem::replace(&mut self.session_id, Uuid::new_v4().to_string());
        self.server()
            .session_manager()
            .delete_session(old)
            .await
            .map_err(|e| from_status(&Status::internal(e.to_string())))?;
        // The old session's lease now tells that it was closed: the new one holds the new session.
        let (_, lease) = self
            .server()
            .session_manager()
            .lease_session(self.session_id.clone(), self.user.clone())
            .await
            .map_err(|error| session_unavailable(&error))?;
        self.lease = lease;
        let changes = self.settings.discard_all();
        self.apply_changes(changes).await
    }

    fn text_rows(
        &mut self,
        names: &[&str],
        rows: Vec<Vec<String>>,
        describe: bool,
        formats: &[i16],
    ) {
        if describe {
            let schema = text_schema(names);
            self.out.row_description(&fields_of(&schema, formats));
        }
        for row in rows {
            let at = self.out.begin_data_row(row.len());
            for value in row {
                let start = self.out.begin_value();
                self.out.buf.extend_from_slice(value.as_bytes());
                self.out.end_value(start);
            }
            self.out.end_data_row(at);
        }
    }
}

/// The error that ends a connection whose Lakeserve session was closed under it, as when a
/// Spark Connect client released it: what the connection set and created in it is gone.
pub(crate) fn session_closed() -> PgError {
    PgError::fatal(
        code::ADMIN_SHUTDOWN,
        "terminating connection because its Lakeserve session was closed",
    )
}

/// The error that refuses a connection whose Lakeserve session cannot be created.
fn session_unavailable(error: &SessionError) -> PgError {
    match error {
        SessionError::Unavailable(message) => {
            PgError::fatal(code::TOO_MANY_CONNECTIONS, message.clone())
        }
        error => PgError::fatal(code::INTERNAL_ERROR, error.to_string()),
    }
}

fn is_transaction_end(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Session(
            SessionCommand::Commit { .. }
                | SessionCommand::Rollback { .. }
                | SessionCommand::RollbackTo(_)
        )
    )
}

fn aborted() -> PgError {
    PgError::new(
        code::IN_FAILED_SQL_TRANSACTION,
        "current transaction is aborted, commands ignored until end of transaction block",
    )
}

/// Literals of nulls of each parameter's type, to plan a statement before its values are bound.
fn null_literals(types: &[u32]) -> Literals {
    Literals(
        types
            .iter()
            .map(|t| render_literal(&Value::Null, *t))
            .collect(),
    )
}

fn literals_of(values: &[Value], types: &[u32]) -> Vec<String> {
    values
        .iter()
        .zip(types)
        .map(|(value, t)| render_literal(value, *t))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_are_told_from_reads() {
        assert!(is_write("INSERT INTO t VALUES (1)"));
        assert!(is_write("  create table t (a int)"));
        assert!(!is_write("SELECT 1"));
        assert!(!is_write("WITH x AS (SELECT 1) SELECT * FROM x"));
    }

    #[test]
    fn parameters_are_counted_by_their_largest_number() {
        assert_eq!(param_count("SELECT $1, $3"), 3);
        assert_eq!(param_count("SELECT '$1'"), 0);
    }

    #[test]
    fn result_formats_apply_to_one_column_or_all() {
        assert!(!is_binary(&[], 2));
        assert!(is_binary(&[1], 2));
        assert!(is_binary(&[0, 1], 1));
        assert!(!is_binary(&[0, 1], 0));
    }
}
