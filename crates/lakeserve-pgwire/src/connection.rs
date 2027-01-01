//! The endpoint's connections: startup, TLS and authentication, then the simple and extended
//! query protocols over a Lakeserve session, with cancellation from other connections.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::Cursor;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::logical_expr::ScalarUDF;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use futures::stream::BoxStream;
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::DropTemporaryViewOptions;
use lakeserve_common::spec;
use lakeserve_common_datafusion::command::{materialize_index_schema, show_indexes_schema};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::SessionLease;
use lakeserve_session::error::SessionError;
use lakeserve_spark_connect::auth::{Authenticator, Verdict, too_many_attempts};
use lakeserve_spark_connect::entrypoint::{Endpoint, EndpointShutdown};
use lakeserve_spark_connect::server::{PlanningWork, SparkConnectServer};
use lakeserve_spark_connect::spark::connect::execute_plan_response::{
    ResponseType, SqlCommandResult,
};
use lakeserve_spark_connect::spark::connect::{
    ExecutePlanResponse, LocalRelation, Relation, relation,
};
use lakeserve_sql_analyzer::parser::{check_one_statement, parse_one_statement};
use lakeserve_sql_analyzer::statement::from_ast_statement;
use log::{debug, info, warn};
use ring::rand::{SecureRandom, SystemRandom};
use rustls::ServerConfig;
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest, ReadHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::task_tracker::TaskTrackerToken;
use tonic::Status;
use uuid::Uuid;

use crate::auth::{MECHANISM, ScramExchange};
use crate::catalog::{self, CatalogSession, Oids, is_catalog_query};
use crate::error::{PgError, Severity, code, from_status, is_session_closed, session_closed};
use crate::lexer::significant;
use crate::protocol::{
    FieldDescription, Frontend, Output, Startup, check_columns, check_length, parse_frontend,
    read_body, read_startup,
};
use crate::session::{
    Changed, Discard, SERVER_VERSION, SessionCommand, Settings, is_engine_time_zone,
    parse_duration_ms, parse_session_command,
};
use crate::translate::{
    ParamContext, Params, command_tag, first_keyword, insert_literals, insert_values_rows,
    is_query, param_hints, returns_rows, translate, translate_with_literals,
};
use crate::types::{
    ColumnEncoder, EncodeContext, PgText, Value, column_literal, decode_param, oid, pg_type_of,
    render_literal, type_info, type_len, write_row,
};

/// How long a client has to start up and authenticate, as PostgreSQL's
/// `authentication_timeout`.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a new connection has to send its first packet, before it takes a place among the
/// handshakes: a cancel request needs none, and a socket that sends nothing holds none for long.
const FIRST_PACKET_TIMEOUT: Duration = Duration::from_secs(10);
/// How many connections beyond the handshakes may be waiting for their first packet, which
/// tells a cancel request, which needs no place, from a client that starts up.
const EXTRA_FIRST_PACKETS: usize = 1024;
/// The largest message a client may send before it has authenticated.
const MAX_STARTUP_MESSAGE_BYTES: usize = 64 * 1024;
/// How much output is buffered before it is sent.
const FLUSH_BYTES: usize = 256 * 1024;
/// How many bytes of messages a connection reads ahead of the one it handles, which bounds
/// pipelining: past this, the client waits for the server to catch up.
const QUEUED_BYTES: usize = 1 << 20;
/// What a queued message costs beyond its bytes, so that many tiny messages are bounded too.
const QUEUED_MESSAGE_COST: usize = 64;
/// How many bytes of client messages the connections of an endpoint hold at once, read but not
/// yet handled; a message that would pass it ends its connection, as PostgreSQL's out of memory.
const INPUT_BYTES: usize = 1 << 30;
/// How many connections may be starting up, beyond `max_connections`: the TLS handshakes,
/// startup packets, cancel requests and refusals that hold no session.
const EXTRA_HANDSHAKES: usize = 64;
/// How many TLS handshakes beyond the others may run when those are all taken, for clients
/// that may send a cancel request in TLS: a client that starts up after one is refused.
const EXTRA_CANCEL_HANDSHAKES: usize = 16;
/// How long a connection of the [`EXTRA_CANCEL_HANDSHAKES`] has to finish its handshake and send
/// its cancel request, so that what holds those places holds them briefly.
const CANCEL_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// The most named prepared statements a connection keeps.
const MAX_STATEMENTS: usize = 10_000;
/// The most portals a connection keeps open, each of which may hold an execution.
const MAX_PORTALS: usize = 1_000;
/// How many bytes of prepared statements and bound portals a connection keeps, which are
/// charged to the endpoint's [`INPUT_BYTES`] too, from the message that made them until they are
/// closed or replaced.
const RETAINED_BYTES: usize = 256 << 20;
/// What a kept prepared statement or portal costs beyond its text and values.
const RETAINED_COST: usize = 256;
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
    /// Whether clients must connect over TLS, which needs `tls`.
    pub require_tls: bool,
}

impl Default for PgEndpoint {
    fn default() -> Self {
        Self {
            tls: None,
            password_auth: PasswordAuth::Scram,
            max_connections: 256,
            require_tls: false,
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
    /// The OIDs of the catalog's objects, the same on every connection.
    oids: Arc<Mutex<Oids>>,
    /// When the endpoint started, in microseconds since the epoch.
    started: i64,
    /// Cancelled when the server is told to stop: connections start no more statements.
    stopping: CancellationToken,
    /// Cancelled when the server closes its connections as it stops.
    closing: CancellationToken,
    /// A place for each of the `max_connections` sessions.
    slots: Arc<Semaphore>,
    /// The bytes of client messages read and not yet handled, of [`INPUT_BYTES`].
    input: Arc<Semaphore>,
}

/// What a cancel request needs of a connection: its key, and the statement it runs.
struct Backend {
    secret: i32,
    /// The user the connection runs as, whom `pg_cancel_backend` checks.
    user: String,
    running: Mutex<Option<Active>>,
    /// Cancelled by `pg_terminate_backend`: the connection ends.
    terminate: CancellationToken,
}

/// A statement that a connection runs: what cancels it, and its place among what a stopping
/// server waits for.
struct Active {
    token: CancellationToken,
    _tracked: TaskTrackerToken,
}

impl Backend {
    /// Whether the connection runs a statement.
    fn is_running(&self) -> bool {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Cancels the statement the connection runs, if it runs one.
    fn cancel_running(&self) {
        if let Some(active) = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            active.token.cancel();
        }
    }
}

impl Shared {
    fn register(&self, user: &str) -> (i32, Arc<Backend>) {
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
                user: user.to_string(),
                running: Mutex::new(None),
                terminate: CancellationToken::new(),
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

    /// Cancels the statement that the connection `pid` runs, or ends the connection if
    /// `terminate`, as `user` asks with `pg_cancel_backend` or `pg_terminate_backend`: whether
    /// there is such a connection, which must run as `user`.
    fn signal(&self, pid: i32, user: &str, terminate: bool) -> Result<bool, PgError> {
        let backend = self
            .backends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&pid)
            .cloned();
        let Some(backend) = backend else {
            return Ok(false);
        };
        if backend.user != user {
            let (what, whose) = if terminate {
                ("terminate process", "terminated")
            } else {
                ("cancel query", "canceled")
            };
            return Err(
                PgError::new("42501", format!("permission denied to {what}")).with_hint(format!(
                    "only the role whose process is being {whose} may do this"
                )),
            );
        }
        if terminate {
            backend.terminate.cancel();
        } else {
            backend.cancel_running();
        }
        Ok(true)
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
        backend.cancel_running();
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
    if config.require_tls && tls.is_none() {
        warn!(
            "the PostgreSQL endpoint requires TLS but has no certificate: it refuses every client"
        );
    }
    let handshakes = Arc::new(Semaphore::new(
        config.max_connections.max(1) + EXTRA_HANDSHAKES,
    ));
    let cancel_handshakes = Arc::new(Semaphore::new(EXTRA_CANCEL_HANDSHAKES));
    let first_packets = Arc::new(Semaphore::new(
        config.max_connections.max(1) + EXTRA_HANDSHAKES + EXTRA_FIRST_PACKETS,
    ));
    let shared = Arc::new(Shared {
        server,
        authenticator,
        tls,
        backends: Mutex::new(HashMap::new()),
        oids: Oids::shared(),
        started: chrono::Utc::now().timestamp_micros(),
        stopping: shutdown.stopping.clone(),
        closing: shutdown.closing.clone(),
        slots: Arc::new(Semaphore::new(config.max_connections.max(1))),
        input: Arc::new(Semaphore::new(INPUT_BYTES)),
        config,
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
                // A connection first waits briefly for its first packet, among a bounded number
                // of others: a cancel request is served then, and needs no more; past the bound,
                // the connection is closed at once.
                let Ok(arrival) = Arc::clone(&first_packets).try_acquire_owned() else {
                    debug!("refusing a PostgreSQL connection from {peer}: too many connections starting");
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let shared = Arc::clone(&shared);
                let handshakes = Handshakes {
                    all: Arc::clone(&handshakes),
                    cancels: Arc::clone(&cancel_handshakes),
                };
                connections.spawn(handle(stream, peer, shared, arrival, handshakes));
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

/// A connection's place among those a cancel request may name, which it leaves when this is
/// dropped, however the connection ends, a panic among the ways.
struct Registration {
    shared: Arc<Shared>,
    pid: i32,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.shared.unregister(self.pid);
    }
}

/// A task that is aborted when this is dropped, however its owner ends, so that it never
/// outlives the connection it serves with the socket it holds.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The places of the connections that start up: one for each handshake, and those kept for
/// cancel requests in TLS once the others are taken.
struct Handshakes {
    all: Arc<Semaphore>,
    cancels: Arc<Semaphore>,
}

async fn handle(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Arc<Shared>,
    arrival: OwnedSemaphorePermit,
    handshakes: Handshakes,
) {
    let source = Some(peer.ip());
    let hangup = hangup_socket(&stream);
    let first = tokio::time::timeout(
        FIRST_PACKET_TIMEOUT,
        first_packet(stream, &shared, &handshakes),
    )
    .await;
    drop(arrival);
    let Ok(Some((stream, first, handshake, cancel_only))) = first else {
        return;
    };
    let timeout = if cancel_only {
        CANCEL_HANDSHAKE_TIMEOUT
    } else {
        STARTUP_TIMEOUT
    };
    let started =
        tokio::time::timeout(timeout, start(stream, first, source, &shared, cancel_only)).await;
    drop(handshake);
    let (stream, startup) = match started {
        Ok(Ok(Some(started))) => started,
        Ok(Ok(None)) => return,
        Ok(Err((mut stream, error))) => {
            if let Some(stream) = stream.as_mut() {
                let mut out = Output::default();
                out.error(&error);
                let _ = tokio::time::timeout(STARTUP_TIMEOUT, out.flush(stream)).await;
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
            let _ = tokio::time::timeout(STARTUP_TIMEOUT, out.flush(&mut stream)).await;
            return;
        }
    };
    let (pid, backend) = shared.register(&startup.user);
    let registration = Registration {
        shared: Arc::clone(&shared),
        pid,
    };
    let (reader, writer) = tokio::io::split(stream);
    let closed = CancellationToken::new();
    let (messages, inbox) = mpsc::channel(64);
    let reading = AbortOnDrop(tokio::spawn(read_messages(
        reader,
        messages,
        closed.clone(),
        Arc::clone(&shared.input),
    )));
    // The reader sees the client go away only once it has read what the client sent before; a
    // reader held back by statements still running would not, so the socket's hangup is watched
    // apart from it.
    let _watching =
        hangup.map(|socket| AbortOnDrop(tokio::spawn(watch_hangup(socket, closed.clone()))));
    let mut settings = Settings::new(&startup.user);
    settings.show_server_setting(
        "max_connections",
        shared.config.max_connections.max(1).to_string(),
    );
    let mut connection = Connection {
        writer: Box::new(writer),
        out: Output::default(),
        shared: Arc::clone(&shared),
        session_id: session_id.clone(),
        lease,
        user: startup.user.clone(),
        pid,
        backend: Arc::clone(&backend),
        settings,
        transaction: Transaction::Idle,
        wrote: false,
        savepoints: Vec::new(),
        statements: HashMap::new(),
        portals: HashMap::new(),
        next_portal: 0,
        retained: Arc::new(Semaphore::new(RETAINED_BYTES)),
        unsynced: Unsynced::default(),
        implicit_block: false,
        engine_settings: Vec::new(),
        session_deleted: false,
        closed,
    };
    let mut inbox = inbox;
    match connection.begin(&startup, backend.secret).await {
        Ok(()) => {
            let ran =
                run_until_closed(&mut connection, &mut inbox, &shared.closing, &backend).await;
            if let Err(error) = ran {
                debug!("PostgreSQL connection from {peer} ended: {}", error.message);
                if error.code != code::SUCCESSFUL_COMPLETION && !connection.closed.is_cancelled() {
                    connection.out.error(&error);
                    let _ = tokio::time::timeout(STARTUP_TIMEOUT, connection.flush()).await;
                }
            }
        }
        Err(error) => {
            connection.out.error(&error);
            let _ = tokio::time::timeout(STARTUP_TIMEOUT, connection.flush()).await;
        }
    }
    // The client learns at once that the connection is over, as PostgreSQL's backend closes its
    // socket after its last message, before the session is cleaned up.
    let _ = tokio::time::timeout(Duration::from_secs(1), connection.writer.shutdown()).await;
    drop(reading);
    drop(registration);
    // The portals hold the executions they stream, which end as they are dropped.
    connection.portals.clear();
    drop(startup);
    let _ = shared
        .server
        .session_manager()
        .delete_session(connection.session_id.clone())
        .await;
    connection.session_deleted = true;
}

/// How long a closing connection waits for the statement it runs, which the server interrupted
/// before closing the connections, to tell its client so.
const CLOSING_DRAIN: Duration = Duration::from_millis(500);

/// Runs the connection until it ends, or until the server closes its connections: then the
/// statement it runs, already interrupted, may still send its error, briefly, before the
/// connection is ended with `57P01`.
async fn run_until_closed(
    connection: &mut Connection,
    inbox: &mut mpsc::Receiver<Result<Incoming, PgError>>,
    closing: &CancellationToken,
    backend: &Backend,
) -> Result<(), PgError> {
    let run = connection.run(inbox);
    tokio::pin!(run);
    tokio::select! {
        ran = &mut run => return ran,
        () = closing.cancelled() => {}
        () = backend.terminate.cancelled() => {}
    }
    // What still runs is stopped, a statement of the endpoint's own as well as an execution,
    // which the server interrupted.
    backend.cancel_running();
    let drained = tokio::time::timeout(CLOSING_DRAIN, async {
        while backend.is_running() {
            tokio::select! {
                ran = &mut run => return Some(ran),
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
        None
    })
    .await;
    match drained {
        Ok(Some(ran)) => ran,
        _ => Err(admin_shutdown()),
    }
}

/// How long a statement running when the server closes its connections has to end with its own
/// outcome, as an execution that the server has just interrupted does, before it ends with the
/// connection.
const SHUTDOWN_SETTLE: Duration = Duration::from_millis(500);

/// The error that ends a connection as the server stops.
fn admin_shutdown() -> PgError {
    PgError::fatal(
        code::ADMIN_SHUTDOWN,
        "terminating connection due to administrator command",
    )
}

/// A message from the client, with the input budget it holds until it is handled.
struct Incoming {
    tag: u8,
    body: Bytes,
    _queued: OwnedSemaphorePermit,
    _input: Option<OwnedSemaphorePermit>,
}

/// Reads the client's messages ahead of the connection, which handles them in turn, until the
/// client terminates or the connection closes: `closed` is cancelled when the client goes away
/// without terminating, which stops what the connection runs. It reads at most
/// [`QUEUED_BYTES`] ahead, and holds the endpoint's `input` for what it has read.
async fn read_messages(
    mut reader: ReadHalf<Box<dyn Io>>,
    messages: mpsc::Sender<Result<Incoming, PgError>>,
    closed: CancellationToken,
    input: Arc<Semaphore>,
) {
    let queue = Arc::new(Semaphore::new(QUEUED_BYTES));
    loop {
        let mut head = [0u8; 5];
        if reader.read_exact(&mut head).await.is_err() {
            closed.cancel();
            return;
        }
        let tag = head[0];
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        if let Err(error) = check_length(tag, len) {
            let _ = messages.send(Err(error)).await;
            return;
        }
        let cost = (len + QUEUED_MESSAGE_COST).min(QUEUED_BYTES) as u32;
        let Ok(queued) = Arc::clone(&queue).acquire_many_owned(cost).await else {
            return;
        };
        let mut held: Option<OwnedSemaphorePermit> = None;
        let mut refused = None;
        let mut body = BytesMut::new();
        let read = read_body(&mut reader, &mut body, len - 4, |part| {
            match Arc::clone(&input).try_acquire_many_owned(part as u32) {
                Ok(permit) => {
                    match held.as_mut() {
                        Some(held) => held.merge(permit),
                        None => held = Some(permit),
                    }
                    Ok(())
                }
                Err(_) => {
                    let error = PgError::fatal(
                        code::OUT_OF_MEMORY,
                        "out of memory: the server holds too much input from its clients",
                    );
                    refused = Some(error.clone());
                    Err(error)
                }
            }
        })
        .await;
        if read.is_err() {
            match refused {
                Some(error) => {
                    let _ = messages.send(Err(error)).await;
                }
                None => closed.cancel(),
            }
            return;
        }
        let incoming = Incoming {
            tag,
            body: body.freeze(),
            _queued: queued,
            _input: held,
        };
        if messages.send(Ok(incoming)).await.is_err() || tag == b'X' {
            return;
        }
    }
}

/// What a client asked for in its startup packet, and its place among the sessions.
struct StartupParams {
    user: String,
    database: Option<String>,
    params: Vec<(String, String)>,
    _slot: OwnedSemaphorePermit,
}

type StartError = (Option<Box<dyn Io>>, PgError);

/// A second handle on the connection's socket, by which its hangup is seen however far behind
/// the reader is.
fn hangup_socket(stream: &TcpStream) -> Option<TcpStream> {
    use std::os::fd::AsFd;
    let socket = std::net::TcpStream::from(stream.as_fd().try_clone_to_owned().ok()?);
    TcpStream::from_std(socket).ok()
}

/// Cancels `closed` once the client has closed its side of the connection, even if what it sent
/// before has yet to be read, as PostgreSQL's `client_connection_check_interval` sees a hangup.
async fn watch_hangup(socket: TcpStream, closed: CancellationToken) {
    loop {
        let ready = tokio::select! {
            () = closed.cancelled() => return,
            ready = socket.ready(Interest::READABLE) => ready,
        };
        match ready {
            Ok(ready) if ready.is_read_closed() => {
                closed.cancel();
                return;
            }
            // Data to read, which is the reader's: only the readiness is cleared, so that the
            // next wake is new data or the hangup.
            Ok(_) => {
                let _ = socket.try_io(Interest::READABLE, || {
                    Err::<(), _>(std::io::ErrorKind::WouldBlock.into())
                });
            }
            Err(_) => return,
        }
    }
}

/// Reads the first packet of a connection before it takes a place among the handshakes, so
/// that a cancel request is served however many clients are starting up; then takes a place
/// for the rest: the stream, its first packet (`None` if it starts TLS directly), its place,
/// and whether it may only cancel, or `None` if the connection is done with. A client that
/// starts TLS when the handshakes are all taken may still send a cancel request in TLS, in one
/// of the places kept for that.
async fn first_packet(
    mut stream: TcpStream,
    shared: &Shared,
    handshakes: &Handshakes,
) -> Option<(TcpStream, Option<Startup>, OwnedSemaphorePermit, bool)> {
    let mut byte = [0u8; 1];
    let direct_tls = matches!(stream.peek(&mut byte).await, Ok(1) if byte[0] == 0x16);
    let first = if direct_tls {
        None
    } else {
        match read_startup(&mut stream).await {
            Ok(Some(Startup::Cancel { pid, secret })) => {
                cancel_in_clear(shared, pid, &secret);
                return None;
            }
            Ok(Some(startup)) => Some(startup),
            Ok(None) => return None,
            Err(error) => {
                let mut out = Output::default();
                out.error(&error);
                let _ = out.flush(&mut stream).await;
                return None;
            }
        }
    };
    if let Ok(handshake) = Arc::clone(&handshakes.all).try_acquire_owned() {
        return Some((stream, first, handshake, false));
    }
    let starts_tls = direct_tls || matches!(first, Some(Startup::SslRequest));
    if starts_tls
        && shared.tls.is_some()
        && let Ok(handshake) = Arc::clone(&handshakes.cancels).try_acquire_owned()
    {
        return Some((stream, first, handshake, true));
    }
    debug!("refusing a PostgreSQL connection: too many handshakes");
    // A client that starts in clear is told why, as PostgreSQL tells one past its limit.
    if let Some(Startup::Connect { .. }) = first {
        let mut out = Output::default();
        out.error(&too_many_clients());
        let _ = out.flush(&mut stream).await;
    }
    None
}

fn too_many_clients() -> PgError {
    PgError::fatal(
        code::TOO_MANY_CONNECTIONS,
        "sorry, too many clients already",
    )
}

/// Serves a cancel request sent in clear, unless the server accepts only connections in TLS:
/// then the request is ignored, as it would have sent the connection's key in clear.
fn cancel_in_clear(shared: &Shared, pid: i32, secret: &[u8]) {
    if shared.config.require_tls {
        debug!("ignoring a PostgreSQL cancel request in clear: the server requires TLS");
        return;
    }
    shared.cancel(pid, secret);
}

/// Negotiates TLS, reads the rest of the startup and authenticates the client, after the
/// connection's `first` packet, or after a TLS handshake that the client starts directly if
/// `None`: `None` if the connection was only a cancel request, or closed. With `cancel_only`,
/// in a place kept for cancel requests, a client that starts up is refused.
async fn start(
    stream: TcpStream,
    first: Option<Startup>,
    source: Option<IpAddr>,
    shared: &Shared,
    cancel_only: bool,
) -> Result<Option<(Box<dyn Io>, StartupParams)>, StartError> {
    let direct_tls = first.is_none();
    let mut next = first;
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
            let startup = match next.take() {
                Some(startup) => startup,
                None => match read_startup(&mut stream).await {
                    Ok(Some(startup)) => startup,
                    Ok(None) => return Ok(None),
                    Err(error) => return Err((Some(Box::new(stream)), error)),
                },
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
                    cancel_in_clear(shared, pid, &secret);
                    return Ok(None);
                }
                Startup::Connect { .. } if cancel_only => {
                    return Err((Some(Box::new(stream)), too_many_clients()));
                }
                Startup::Connect { minor, params } => {
                    return finish_start(Box::new(stream), false, minor, params, source, shared)
                        .await;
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
        Startup::Connect { .. } if cancel_only => Err((Some(stream), too_many_clients())),
        Startup::Connect { minor, params } => {
            finish_start(stream, true, minor, params, source, shared).await
        }
        Startup::Cancel { pid, secret } => {
            shared.cancel(pid, &secret);
            // The connection ends with TLS's close_notify, as PostgreSQL's does, so that the
            // client sees it end rather than break off.
            let _ = tokio::time::timeout(Duration::from_secs(1), stream.shutdown()).await;
            Ok(None)
        }
        Startup::SslRequest | Startup::GssEncRequest => Err((
            Some(stream),
            PgError::protocol("unexpected encryption request after encryption"),
        )),
    }
}

/// Reads the client's startup parameters, gives it a place among the sessions and authenticates
/// it. `encrypted` tells whether the connection is in TLS.
async fn finish_start(
    mut stream: Box<dyn Io>,
    encrypted: bool,
    minor: u16,
    params: Vec<(String, String)>,
    source: Option<IpAddr>,
    shared: &Shared,
) -> Result<Option<(Box<dyn Io>, StartupParams)>, StartError> {
    let mut user = None;
    let mut database = None;
    let mut unknown = Vec::new();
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
            name if name.starts_with("_pq_.") => unknown.push(name.to_string()),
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
    if shared.config.require_tls && !encrypted {
        return Err((
            Some(stream),
            PgError::fatal(
                code::INVALID_AUTHORIZATION_SPECIFICATION,
                "the server accepts only connections encrypted with TLS",
            )
            .with_hint("connect with sslmode=require"),
        ));
    }
    let Ok(slot) = Arc::clone(&shared.slots).try_acquire_owned() else {
        return Err((Some(stream), too_many_clients()));
    };
    // A client that asks for a newer protocol, or for options, is told what the server speaks
    // before it authenticates.
    if minor > 0 || !unknown.is_empty() {
        let mut out = Output::default();
        out.negotiate_protocol_version(0, &unknown);
        if out.flush(&mut stream).await.is_err() {
            return Ok(None);
        }
    }
    if let Some(authenticator) = &shared.authenticator
        && let Err(error) = authenticate(
            &mut stream,
            authenticator,
            shared.config.password_auth,
            encrypted,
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
            params,
            _slot: slot,
        },
    )))
}

/// Whether a client may send its password in clear: over TLS, or from this host.
fn may_take_password_in_clear(encrypted: bool, source: Option<IpAddr>) -> bool {
    encrypted || source.is_some_and(|ip| ip.to_canonical().is_loopback())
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
    encrypted: bool,
    source: Option<IpAddr>,
    user: &str,
) -> Result<(), PgError> {
    let mut out = Output::default();
    match method {
        PasswordAuth::Password => {
            if !may_take_password_in_clear(encrypted, source) {
                return Err(PgError::fatal(
                    code::INVALID_AUTHORIZATION_SPECIFICATION,
                    "the server takes a password in clear only over TLS",
                )
                .with_hint("connect with sslmode=require"));
            }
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
            // A SCRAM exchange cannot be told from a guess until it ends, so a throttled client
            // is refused before it starts; a password in clear is checked as the other
            // endpoints check it, which recognises one accepted before even while throttled.
            if let Some(Verdict::Throttled { seconds }) = authenticator.throttled(source) {
                return Err(PgError::fatal(
                    code::INVALID_PASSWORD,
                    too_many_attempts(seconds),
                ));
            }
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

/// What a statement of Lakeserve's is, as Lakeserve parses it, which tells whether it returns
/// rows, whether it writes, and its tag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// A query, whose rows Lakeserve tells without running it.
    Query,
    /// A command that lists something and changes nothing, such as `SHOW TABLES`, whose rows
    /// are told only by running it.
    Listing,
    /// Index listings have a fixed schema even when checking remote objects.
    Indexes { extended: bool },
    /// `EXPLAIN`, whose one column of text is told without running it; `writes` if it is
    /// `EXPLAIN ANALYZE` of a write, which runs the write it explains.
    Explain { writes: bool },
    /// A command that commits a write.
    Write(WriteKind),
    /// A command that changes only the session, such as `USE`.
    Command,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteKind {
    Insert,
    Update,
    Delete,
    Merge,
    MaterializeIndex,
    Other,
}

impl Shape {
    /// The shape of `spark_sql`, the translation of `sql`, as Lakeserve parses it, or as the
    /// first word of `sql` tells if it does not parse: then it fails as it runs.
    fn of(spark_sql: &str, sql: &str) -> Shape {
        match parse_one_statement(spark_sql).and_then(from_ast_statement) {
            Ok(spec::Plan::Query(_)) => Shape::Query,
            Ok(spec::Plan::Command(command)) => Shape::of_command(command.node),
            Err(_) => Shape::of_keyword(sql),
        }
    }

    fn of_command(node: spec::CommandNode) -> Shape {
        use spec::CommandNode as C;
        match node {
            C::WithRelations { root, .. } => Shape::of_command(root.node),
            C::Explain { mode, input } => Shape::Explain {
                writes: mode == spec::ExplainMode::Analyze
                    && match *input {
                        spec::Plan::Command(command) => Shape::of_command(command.node).is_write(),
                        spec::Plan::Query(_) => false,
                    },
            },
            C::ShowString { .. }
            | C::HtmlString { .. }
            | C::CurrentDatabase
            | C::CurrentCatalog
            | C::ListDatabases { .. }
            | C::ListCatalogs { .. }
            | C::ShowTableProperties { .. }
            | C::ShowTables { .. }
            | C::ShowPartitions { .. }
            | C::ShowTableExtended { .. }
            | C::ShowFunctions { .. }
            | C::ListTables { .. }
            | C::ListViews { .. }
            | C::ListFunctions { .. }
            | C::ListColumns { .. }
            | C::GetDatabase { .. }
            | C::GetTable { .. }
            | C::GetFunction { .. }
            | C::DatabaseExists { .. }
            | C::TableExists { .. }
            | C::FunctionExists { .. }
            | C::IsCached { .. }
            | C::DescribeQuery { .. }
            | C::ShowCreateTable { .. }
            | C::ShowVariables { .. }
            | C::DescribeFunction { .. }
            | C::DescribeCatalog { .. }
            | C::DescribeDatabase { .. }
            | C::DescribeTable { .. } => Shape::Listing,
            C::SetCurrentDatabase { .. }
            | C::SetCurrentCatalog { .. }
            | C::SetVariable { .. }
            | C::ResetVariable { .. }
            | C::DeclareSessionVariables { .. }
            | C::SetSessionVariables { .. }
            | C::DropSessionVariable { .. }
            | C::CacheTable { .. }
            | C::UncacheTable { .. }
            | C::ClearCache
            | C::CreateTemporaryView { .. }
            | C::DropTemporaryView { .. }
            | C::RegisterFunction { .. }
            | C::RegisterTableFunction { .. } => Shape::Command,
            C::ExecuteImmediate {
                variables: None, ..
            } => Shape::Listing,
            C::ExecuteImmediate { .. } => Shape::Command,
            C::WithParameters { input, .. } => Shape::of_command(input.node),
            C::ShowIndexes { extended, .. } => Shape::Indexes { extended },
            C::MaterializeIndex { .. } => Shape::Write(WriteKind::MaterializeIndex),
            C::CallProcedure { procedure, .. }
                if matches!(procedure.parts(), [.., namespace, name]
                    if namespace.as_ref().eq_ignore_ascii_case("system") &&
                    name.as_ref().eq_ignore_ascii_case("materialize_index")) =>
            {
                Shape::Write(WriteKind::MaterializeIndex)
            }
            C::InsertInto { .. } | C::MultiInsert { .. } => Shape::Write(WriteKind::Insert),
            C::Update { .. } => Shape::Write(WriteKind::Update),
            C::Delete { .. } => Shape::Write(WriteKind::Delete),
            C::MergeInto { .. } => Shape::Write(WriteKind::Merge),
            _ => Shape::Write(WriteKind::Other),
        }
    }

    fn of_keyword(sql: &str) -> Shape {
        if is_write(sql) {
            return Shape::Write(match first_keyword(sql).as_str() {
                "insert" => WriteKind::Insert,
                "update" => WriteKind::Update,
                "delete" => WriteKind::Delete,
                "merge" => WriteKind::Merge,
                _ => WriteKind::Other,
            });
        }
        if is_query(sql) {
            Shape::Query
        } else if first_keyword(sql) == "explain" {
            Shape::Explain { writes: false }
        } else if returns_rows(sql) {
            Shape::Listing
        } else {
            Shape::Command
        }
    }

    fn returns_rows(self) -> bool {
        matches!(
            self,
            Shape::Query
                | Shape::Listing
                | Shape::Explain { .. }
                | Shape::Indexes { .. }
                | Shape::Write(WriteKind::MaterializeIndex)
        )
    }

    fn is_write(self) -> bool {
        matches!(self, Shape::Write(_) | Shape::Explain { writes: true })
    }

    /// The tag of a `CommandComplete` for `sql` of this shape, which affected or returned
    /// `rows` rows: a query is a `SELECT` however it is written, as a write is by what it does.
    fn tag(self, sql: &str, rows: u64) -> String {
        match self {
            Shape::Query => format!("SELECT {rows}"),
            Shape::Write(WriteKind::Insert) => format!("INSERT 0 {rows}"),
            Shape::Write(WriteKind::Update) => format!("UPDATE {rows}"),
            Shape::Write(WriteKind::Delete) => format!("DELETE {rows}"),
            Shape::Write(WriteKind::Merge) => format!("MERGE {rows}"),
            _ => command_tag(sql, rows),
        }
    }
}

/// The largest parameter number in `sql`; the lexer refuses numbers outside `$1` to `$65535`.
fn param_count(sql: &str) -> Result<usize, PgError> {
    Ok(significant(sql)?
        .iter()
        .filter_map(|t| t.param())
        .max()
        .unwrap_or(0))
}

/// A prepared statement.
struct Prepared {
    sql: String,
    kind: Kind,
    param_types: Vec<u32>,
    /// The rows that a `Describe` of the statement told the client of, which every execution
    /// must keep to: a client decodes the rows by them.
    described: Mutex<Option<Option<SchemaRef>>>,
    /// What the connection is charged for keeping the statement, if it keeps it.
    _retained: Option<Retained>,
}

impl Prepared {
    fn new(sql: String, kind: Kind, param_types: Vec<u32>) -> Self {
        Self {
            sql,
            kind,
            param_types,
            described: Mutex::new(None),
            _retained: None,
        }
    }

    /// What keeping the statement costs.
    fn retained_bytes(&self) -> usize {
        RETAINED_COST + self.sql.len() + self.param_types.len() * size_of::<u32>()
    }

    fn described(&self) -> Option<Option<SchemaRef>> {
        self.described
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// The budgets that a kept statement or portal is charged to, the connection's and the
/// endpoint's, until it is dropped.
struct Retained {
    _connection: OwnedSemaphorePermit,
    _endpoint: OwnedSemaphorePermit,
}

/// What keeping `value` costs.
fn value_bytes(value: &Value) -> usize {
    size_of::<Value>()
        + match value {
            Value::Numeric(text) | Value::Text(text) => text.len(),
            Value::Bytes(bytes) => bytes.len(),
            Value::Array(values, _) => values.iter().map(value_bytes).sum(),
            _ => 0,
        }
}

/// A bound statement, and its rows once it runs.
struct Portal {
    statement: Arc<Prepared>,
    planning_bytes: usize,
    /// When it was bound, in the order of the connection's portals, which tells the portals that
    /// a rollback to a savepoint closes.
    seq: u64,
    /// What the connection is charged for keeping it, if it keeps it.
    _retained: Option<Retained>,
    params: Vec<Value>,
    formats: Vec<i16>,
    /// The rows a `Describe` told the client of, if it described them.
    described: Option<Option<SchemaRef>>,
    running: Option<Running>,
    /// Whether it ran to its end, after which executing it again completes with no rows.
    done: bool,
}

impl Portal {
    fn new(statement: Arc<Prepared>, params: Vec<Value>, formats: Vec<i16>) -> Self {
        Self {
            planning_bytes: statement.sql.len(),
            statement,
            seq: 0,
            _retained: None,
            params,
            formats,
            described: None,
            running: None,
            done: false,
        }
    }

    /// The rows the client was told of, by a `Describe` of the portal or of its statement.
    fn described(&self) -> Option<Option<SchemaRef>> {
        self.described
            .clone()
            .or_else(|| self.statement.described())
    }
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
    shape: Shape,
    /// The tag of a statement whose tag does not count its rows, such as `SHOW`.
    tag: Option<String>,
}

impl Running {
    fn new(rows: Rows, sql: String, shape: Shape) -> Self {
        Self {
            rows,
            columns: None,
            batch: None,
            sent: 0,
            sql,
            shape,
            tag: None,
        }
    }

    fn tag(&self) -> String {
        self.tag
            .clone()
            .unwrap_or_else(|| self.shape.tag(&self.sql, self.sent))
    }
}

/// What stops a statement: a cancel request, its timeout, the client going away, and the
/// server closing its connections as it stops.
#[derive(Clone)]
struct Guard {
    token: CancellationToken,
    deadline: Option<Instant>,
    closed: CancellationToken,
    shutdown: CancellationToken,
}

impl Guard {
    async fn run<T>(&self, work: impl Future<Output = Result<T, PgError>>) -> Result<T, PgError> {
        let timeout = async {
            match self.deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(work);
        tokio::select! {
            biased;
            () = self.closed.cancelled() => return Err(client_gone()),
            () = self.shutdown.cancelled() => {}
            () = self.token.cancelled() => return Err(PgError::canceled()),
            () = timeout => return Err(PgError::timed_out()),
            result = &mut work => return result,
        }
        // The server interrupts the executions still running before it closes its connections:
        // a statement that ends soon after ends with its own outcome, as its interruption.
        tokio::time::timeout(SHUTDOWN_SETTLE, work)
            .await
            .unwrap_or_else(|_| Err(admin_shutdown()))
    }

    /// What stops a catalog query of the statement: its cancel token, which the client going
    /// away cancels too, and its timeout.
    fn interrupt(&self) -> catalog::Interrupt {
        catalog::Interrupt {
            token: self.token.clone(),
            deadline: self.deadline,
        }
    }
}

/// The error of a connection that would keep more than `limit` of `what`.
fn too_many(what: &str, limit: usize) -> PgError {
    PgError::new(
        code::PROGRAM_LIMIT_EXCEEDED,
        format!("a connection keeps at most {limit} {what}"),
    )
    .with_hint("close or deallocate what is no longer used")
}

/// The error that ends a connection whose client went away.
fn client_gone() -> PgError {
    PgError::fatal(code::CONNECTION_FAILURE, "the client closed the connection")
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
            let (table_oid, column) = crate::origins::origin_of(field);
            FieldDescription {
                name: field.name().clone(),
                table_oid,
                column,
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

/// What of the session in Lakeserve may differ from the connection's settings.
#[derive(Clone, Copy, Debug, Default)]
struct Unsynced {
    database: bool,
    time_zone: bool,
}

impl Unsynced {
    fn any(self) -> bool {
        self.database || self.time_zone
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
    transaction: Transaction,
    /// Whether the transaction block has run a write that committed, or may have.
    wrote: bool,
    /// The savepoints of the transaction block, with the first portal set after each.
    savepoints: Vec<(String, u64)>,
    statements: HashMap<String, Arc<Prepared>>,
    portals: HashMap<String, Portal>,
    /// The order of the next portal bound.
    next_portal: u64,
    /// The connection's budget of [`RETAINED_BYTES`] for what it keeps.
    retained: Arc<Semaphore>,
    /// What of the session in Lakeserve may differ from the settings, as a change that failed or
    /// was interrupted halfway leaves it: it is set again before the next statement, which
    /// fails while it cannot be.
    unsynced: Unsynced,
    /// Whether the statement running is one of several of a simple query outside a transaction
    /// block, which run in an implicit transaction block.
    implicit_block: bool,
    /// The engine's settings the client gave as it connected, which `DISCARD ALL` sets again.
    engine_settings: Vec<(String, String)>,
    /// Whether the session in Lakeserve was deleted as the connection ended.
    session_deleted: bool,
    /// Cancelled when the client goes away without terminating.
    closed: CancellationToken,
}

impl Drop for Connection {
    /// A connection that ends without its cleanup, as by a panic, still deletes its session,
    /// which would otherwise wait for its idle timeout.
    fn drop(&mut self) {
        if self.session_deleted {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let server = Arc::clone(&self.shared.server);
            let session_id = self.session_id.clone();
            runtime.spawn(async move {
                let _ = server.session_manager().delete_session(session_id).await;
            });
        }
    }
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
            .map_err(|e| {
                let message = e.to_string();
                if is_session_closed(None, &message) {
                    session_closed()
                } else {
                    from_status(&Status::internal(message))
                }
            })
    }

    /// The session's current database, which stands for the schema `public`.
    async fn database(&self) -> Result<String, PgError> {
        current_database(&self.context().await?)
    }

    fn guard(&self) -> Guard {
        // A child of the disconnect token, so that what checks only the token, as a catalog
        // query does, stops when the client goes away too.
        let token = self.closed.child_token();
        *self
            .backend
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Active {
            token: token.clone(),
            _tracked: self.server().track_statement(),
        });
        Guard {
            token,
            deadline: self
                .settings
                .statement_timeout
                .map(|timeout| Instant::now() + timeout),
            closed: self.closed.clone(),
            shutdown: self.shared.closing.clone(),
        }
    }

    fn unguard(&self) {
        self.backend
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    /// Tells the client it is in, after its authentication: in the database it named, with the
    /// settings it gave, which must all be valid.
    async fn begin(&mut self, startup: &StartupParams, secret: i32) -> Result<(), PgError> {
        let mut settings = Vec::new();
        for (name, value) in &startup.params {
            match name.as_str() {
                "user" | "database" | "replication" => {}
                "options" => {
                    // `-c name=value` and `--name=value`, as libpq's `options`.
                    let mut words = value.split_whitespace();
                    while let Some(word) = words.next() {
                        let setting = if word == "-c" {
                            words.next().unwrap_or_default()
                        } else if let Some(setting) =
                            word.strip_prefix("-c").or_else(|| word.strip_prefix("--"))
                        {
                            setting
                        } else {
                            return Err(PgError::fatal(
                                code::PROTOCOL_VIOLATION,
                                format!("invalid command-line argument for server process: {word}"),
                            ));
                        };
                        let Some((name, value)) = setting.split_once('=') else {
                            return Err(PgError::fatal(
                                code::SYNTAX_ERROR,
                                format!("--{setting} requires a value"),
                            ));
                        };
                        settings.push((name.replace('-', "_"), value.to_string()));
                    }
                }
                name if name.starts_with("_pq_.") => {}
                name => settings.push((name.to_string(), value.clone())),
            }
        }
        self.register_functions().await?;
        // The database comes first, so that a `search_path` among the settings is the last word
        // on the session's database, as it is on what `SHOW search_path` reports. It is set
        // without an execution, so that a server busy with queries still lets clients in.
        if let Some(database) = &startup.database
            && !database.is_empty()
            && !DEFAULT_DATABASES.contains(&database.as_str())
        {
            let ctx = self.context().await?;
            match use_database(&ctx, database).await {
                Ok(()) => {}
                // libpq names the user's database when the client names none, which Lakeserve
                // seldom has: the session stays in its default database then.
                Err(error) if error.code == code::INVALID_CATALOG_NAME => {
                    if *database != startup.user {
                        return Err(PgError::fatal(
                            code::INVALID_CATALOG_NAME,
                            format!("database \"{database}\" does not exist"),
                        ));
                    }
                }
                Err(error) => {
                    return Err(PgError {
                        severity: Severity::Fatal,
                        ..error
                    });
                }
            }
        }
        // The settings that follow fall back on the database the session started in.
        let database = self.database().await?;
        self.settings.connected(database);
        for (name, value) in &settings {
            // A dotted name that is not one of PostgreSQL's is the engine's, as in `SET`.
            let applied = if name.contains('.') && !is_engine_time_zone(name) {
                match self.context().await {
                    Ok(ctx) => SparkConnectServer::set_session_config(&ctx, name, value)
                        .await
                        .map_err(|status| {
                            PgError::new(
                                code::INVALID_PARAMETER_VALUE,
                                format!(
                                    "invalid value for parameter \"{name}\": {}",
                                    status.message()
                                ),
                            )
                        }),
                    Err(error) => Err(error),
                }
            } else {
                self.apply_setting(name, Some(value)).await
            };
            if let Err(error) = applied {
                return Err(PgError {
                    severity: Severity::Fatal,
                    ..error
                });
            }
            if name.contains('.') && !is_engine_time_zone(name) {
                self.engine_settings.push((name.clone(), value.clone()));
            }
        }
        // What the client set at startup is what RESET and DISCARD ALL return to, as the database
        // it ended up in is the one `search_path` falls back on.
        let database = self.database().await?;
        self.settings.connected(database);
        // A new session in Lakeserve has the host's time zone: it takes the connection's, which
        // the client is told of, so that both read a timestamp alike.
        let time_zone = self.settings.time_zone.name().to_string();
        if let Err(error) = self.sync_engine(None, Some(&time_zone)).await {
            return Err(PgError {
                severity: Severity::Fatal,
                ..error
            });
        }
        self.out.buf.clear();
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
    /// client and Lakeserve of what changed. The change is made on a copy of the settings, which
    /// takes their place only once Lakeserve has taken it: a refused or interrupted change leaves
    /// the setting as it was.
    async fn apply_setting_scoped(
        &mut self,
        name: &str,
        value: Option<&str>,
        local: bool,
    ) -> Result<(), PgError> {
        let mut staged = self.settings.clone();
        let changed = staged.set_scoped(name, value, local)?;
        self.check_transaction_modes(&staged)?;
        self.publish(staged, vec![changed]).await
    }

    /// Makes `staged` the settings once Lakeserve has taken what `changes` tell it of, then
    /// tells the client what changed. A change that fails, or is interrupted, leaves the settings
    /// as they were, and what it may have changed in Lakeserve is set back from them before the
    /// next statement.
    async fn publish(&mut self, staged: Settings, changes: Vec<Changed>) -> Result<(), PgError> {
        let database = changes.iter().rev().find_map(|c| c.database.clone());
        let time_zone = changes.iter().rev().find_map(|c| c.time_zone.clone());
        self.unsynced.database |= database.is_some();
        self.unsynced.time_zone |= time_zone.is_some();
        self.sync_engine(database.as_deref(), time_zone.as_deref())
            .await?;
        self.settings = staged;
        if database.is_some() {
            self.unsynced.database = false;
        }
        if time_zone.is_some() {
            self.unsynced.time_zone = false;
        }
        self.report(changes);
        Ok(())
    }

    /// Tells the client, then Lakeserve, of settings that have changed already, as the end of a
    /// transaction changes them. Each of the database and the time zone is set in Lakeserve on
    /// its own: one that Lakeserve does not take stays to be set, and statements fail until it
    /// is.
    async fn apply_changes(&mut self, changes: Vec<Changed>) -> Result<(), PgError> {
        self.unsynced.database |= changes.iter().any(|c| c.database.is_some());
        self.unsynced.time_zone |= changes.iter().any(|c| c.time_zone.is_some());
        self.report(changes);
        self.ensure_synced().await
    }

    /// Tells the client of what settings changed.
    fn report(&mut self, changes: Vec<Changed>) {
        for changed in changes {
            if let Some((name, value)) = changed.report {
                self.out.parameter_status(name, &value);
            }
            if let Some(notice) = changed.notice {
                self.out.error(&notice);
            }
        }
    }

    /// Sets the session's `database` and `time_zone` in Lakeserve, without an execution, so that
    /// neither waits for a place among the queries: each changes the session at once or not at
    /// all, the database once Lakeserve has found it.
    async fn sync_engine(
        &self,
        database: Option<&str>,
        time_zone: Option<&str>,
    ) -> Result<(), PgError> {
        let ctx = self.context().await?;
        if let Some(database) = database {
            use_database(&ctx, database).await?;
        }
        if let Some(time_zone) = time_zone {
            SparkConnectServer::set_session_time_zone(&ctx, time_zone)
                .map_err(|status| from_status(&status))?;
        }
        Ok(())
    }

    /// Sets what of the session in Lakeserve may differ from the settings again from them, each
    /// of the database and the time zone on its own: a database that the session has already is
    /// not set again, so that one dropped since does not fail. What cannot be set stays to be
    /// set, and fails each statement until it is, as by a `SET` of it.
    async fn ensure_synced(&mut self) -> Result<(), PgError> {
        if !self.unsynced.any() {
            return Ok(());
        }
        let ctx = self.context().await?;
        let mut failed = None;
        if self.unsynced.database {
            let wanted = self.settings.database().to_string();
            let synced = match current_database(&ctx) {
                Ok(current) if current == wanted => Ok(()),
                _ => use_database(&ctx, &wanted).await,
            };
            match synced {
                Ok(()) => self.unsynced.database = false,
                Err(error) => {
                    failed = Some(diverged(
                        error,
                        format!("database \"{wanted}\""),
                        "SET search_path to a database that exists",
                    ));
                }
            }
        }
        if self.unsynced.time_zone {
            let wanted = self.settings.time_zone.name().to_string();
            match SparkConnectServer::set_session_time_zone(&ctx, &wanted) {
                Ok(()) => self.unsynced.time_zone = false,
                Err(status) => {
                    failed.get_or_insert(diverged(
                        from_status(&status),
                        format!("time zone \"{wanted}\""),
                        "SET TimeZone to a time zone that Lakeserve takes",
                    ));
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Sets the session in Lakeserve again from the settings, as [`Connection::ensure_synced`]
    /// does, before a statement of `kind` that Lakeserve plans or runs: a session command runs
    /// without, so that it may set what cannot be set again.
    async fn ensure_synced_for(&mut self, kind: &Kind) -> Result<(), PgError> {
        match kind {
            Kind::Catalog | Kind::Lakeserve => self.ensure_synced().await,
            Kind::Empty | Kind::Session(_) => Ok(()),
        }
    }

    /// Takes the database current in Lakeserve as the session's, after a statement of Lakeserve's
    /// that may have changed it, as `USE` does.
    async fn track_database(&mut self) {
        if self.unsynced.database {
            return;
        }
        if let Ok(ctx) = self.context().await
            && let Ok(database) = current_database(&ctx)
        {
            self.settings.used(database);
        }
    }

    /// Fails if `staged` changes the read-only mode or isolation level of the transaction block
    /// after PostgreSQL would have fixed them: once the block has run a query, or, for read-write
    /// mode, within a savepoint of a read-only block.
    fn check_transaction_modes(&self, staged: &Settings) -> Result<(), PgError> {
        if self.transaction == Transaction::Idle {
            return Ok(());
        }
        if self.settings.read_only() && !staged.read_only() {
            if !self.savepoints.is_empty() {
                return Err(PgError::new(
                    code::ACTIVE_SQL_TRANSACTION,
                    "cannot set transaction read-write mode inside a read-only transaction",
                ));
            }
            if self.settings.queried() {
                return Err(PgError::new(
                    code::ACTIVE_SQL_TRANSACTION,
                    "transaction read-write mode must be set before any query",
                ));
            }
        }
        if self.settings.get("transaction_isolation") != staged.get("transaction_isolation") {
            if self.settings.queried() {
                return Err(PgError::new(
                    code::ACTIVE_SQL_TRANSACTION,
                    "SET TRANSACTION ISOLATION LEVEL must be called before any query",
                ));
            }
            if !self.savepoints.is_empty() {
                return Err(PgError::new(
                    code::ACTIVE_SQL_TRANSACTION,
                    "SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction",
                ));
            }
        }
        Ok(())
    }

    /// How long the connection may wait for its client's next message, as PostgreSQL's
    /// `idle_session_timeout` and `idle_in_transaction_session_timeout`.
    fn idle_timeout(&self) -> Option<(Duration, PgError)> {
        let (setting, error) = match self.transaction {
            Transaction::Idle => (
                "idle_session_timeout",
                PgError::fatal(
                    code::IDLE_SESSION_TIMEOUT,
                    "terminating connection due to idle-session timeout",
                ),
            ),
            Transaction::Block | Transaction::Failed => (
                "idle_in_transaction_session_timeout",
                PgError::fatal(
                    code::IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
                    "terminating connection due to idle-in-transaction timeout",
                ),
            ),
        };
        let timeout = parse_duration_ms(self.settings.get(setting)?).ok()?;
        (!timeout.is_zero()).then_some((timeout, error))
    }

    async fn run(
        &mut self,
        inbox: &mut mpsc::Receiver<Result<Incoming, PgError>>,
    ) -> Result<(), PgError> {
        // After an error in the extended protocol, messages are skipped until `Sync`.
        let mut skipping = false;
        let server = Arc::clone(&self.shared.server);
        loop {
            let (timeout, idle_error) = match self.idle_timeout() {
                Some((timeout, error)) => (Some(timeout), Some(error)),
                None => (None, None),
            };
            let next = tokio::select! {
                next = inbox.recv() => next,
                () = async {
                    match timeout {
                        Some(timeout) => tokio::time::sleep(timeout).await,
                        None => std::future::pending().await,
                    }
                } => {
                    return Err(idle_error.unwrap_or_else(session_closed));
                }
                // A session closed on purpose, as by its deletion, ends a connection waiting
                // for its client at once, which frees its place.
                () = self.lease.closed() => return Err(session_closed()),
            };
            // A client that went away has its pipelined messages dropped with it.
            let Some(incoming) = next.filter(|_| !self.closed.is_cancelled()) else {
                return Ok(());
            };
            if self.lease.is_closed() {
                return Err(session_closed());
            }
            let incoming = incoming?;
            let size = incoming.body.len();
            let request_work = server.planning_work(size);
            let message = server
                .plan_work(size, request_work.as_ref(), async {
                    parse_frontend(incoming.tag, incoming.body.clone())
                })
                .await?;
            // A stopping server starts no more statements; what a connection runs already, as
            // the rows of a portal, goes on.
            if self.shared.stopping.is_cancelled()
                && matches!(
                    message,
                    Frontend::Query(_)
                        | Frontend::Parse { .. }
                        | Frontend::Bind { .. }
                        | Frontend::FunctionCall
                )
            {
                return Err(admin_shutdown());
            }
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
                // What follows an error in the extended protocol is discarded up to its `Sync`,
                // a simple query and a function call among it.
                _ if skipping => {}
                Frontend::Flush => self.flush().await?,
                Frontend::Query(sql) => {
                    Box::pin(self.simple_query(&sql, request_work)).await?;
                    self.out.ready_for_query(self.transaction.status());
                    self.flush().await?;
                }
                Frontend::FunctionCall => {
                    // A cycle of its own, as libpq's `PQfn` waits for `ReadyForQuery`.
                    self.fail(&PgError::unsupported(
                        "the function call protocol is not supported by Lakeserve",
                    ));
                    self.out.ready_for_query(self.transaction.status());
                    self.flush().await?;
                }
                Frontend::Password => {
                    return Err(PgError::protocol("unexpected password message"));
                }
                Frontend::CopyData | Frontend::CopyDone | Frontend::CopyFail => {}
                message => {
                    if let Err(error) = Box::pin(self.extended(message, size, request_work)).await {
                        if error.severity == Severity::Fatal {
                            return Err(error);
                        }
                        log_failure(&error, None);
                        self.fail(&error);
                        skipping = true;
                        // The error is sent at once, as PostgreSQL sends it: a client that sent
                        // `Flush` rather than `Sync` waits for it before it sends anything else.
                        self.flush().await?;
                    }
                }
            }
            drop(incoming);
            self.flush_if_full().await?;
        }
    }

    /// Reports `error` for a statement, which fails the transaction block it is in.
    fn fail(&mut self, error: &PgError) {
        self.out.error(error);
        if self.transaction == Transaction::Block {
            self.transaction = Transaction::Failed;
        }
    }

    /// The shape of `statement` of Lakeserve's, translated with nulls for its parameters.
    async fn shape_of(&self, statement: &str) -> Shape {
        let Ok(database) = self.database().await else {
            return Shape::of_keyword(statement);
        };
        match translate(statement, &Literals(vec![]), &database) {
            Ok(translation) => Shape::of(&translation.sql, statement),
            Err(_) => Shape::of_keyword(statement),
        }
    }

    async fn simple_query(&mut self, sql: &str, work: Option<PlanningWork>) -> Result<(), PgError> {
        // A simple query ends the unnamed statement and portal, as PostgreSQL's does.
        self.statements.remove("");
        self.portals.remove("");
        let result = self.simple_statements(sql, work).await;
        // Outside a transaction block a simple query runs in a transaction of its own, whose
        // end closes the portals.
        if self.transaction == Transaction::Idle {
            self.portals.clear();
        }
        result
    }

    async fn simple_statements(
        &mut self,
        sql: &str,
        work: Option<PlanningWork>,
    ) -> Result<(), PgError> {
        let server = Arc::clone(&self.shared.server);
        let mut parse_work = work.or_else(|| server.planning_work(sql.len()));
        // Gate only parsing, classification and pre-execution write checks here, never execution
        // or result streaming.
        let parsed = server
            .plan_work(sql.len(), parse_work.as_ref(), async {
                let statements = match crate::lexer::split_statements(sql) {
                    Ok(statements) => statements,
                    Err(error) => return Ok(Err((error, sql))),
                };
                if statements.iter().all(|s| s.trim().is_empty()) {
                    return Ok(Ok(None));
                }
                let mut kinds = Vec::with_capacity(statements.len());
                for statement in &statements {
                    match classify(statement) {
                        Ok(Kind::Empty) => {}
                        Ok(kind) => kinds.push((*statement, kind)),
                        Err(error) => return Ok(Err((error, *statement))),
                    }
                }
                // What is planned before the statements run is stopped as a statement is. The
                // session in Lakeserve is set again from the settings before each statement that
                // runs there, so that a session command among them may set what cannot be.
                let guard = self.guard();
                let prepared = guard.run(self.check_writes(&kinds)).await;
                self.unguard();
                match prepared {
                    Ok(()) => Ok(Ok(Some(kinds))),
                    Err(error) if error.severity == Severity::Fatal => Err(error),
                    Err(error) => Ok(Err((error, sql))),
                }
            })
            .await?;
        let kinds = match parsed {
            Ok(Some(kinds)) => kinds,
            Ok(None) => {
                self.out.empty_query_response();
                return Ok(());
            }
            Err((error, text)) => {
                self.fail_statement(&error, text);
                return Ok(());
            }
        };
        // Several statements outside a transaction block run in an implicit transaction, whose
        // failure undoes the settings they made. A statement that ends a transaction or opens a
        // block ends it, and one that leaves the connection outside a block opens another for
        // the statements after it, as PostgreSQL's does.
        let several = kinds.len() > 1;
        let count = kinds.len();
        let mut implicit =
            (several && self.transaction == Transaction::Idle).then(|| self.settings.clone());
        for (i, (statement, kind)) in kinds.into_iter().enumerate() {
            let boundary = matches!(
                kind,
                Kind::Session(
                    SessionCommand::Begin(_)
                        | SessionCommand::Commit { .. }
                        | SessionCommand::Rollback { .. }
                )
            );
            if boundary {
                implicit = None;
            }
            let stmt_work = if count == 1 { parse_work.take() } else { None };
            let prepared = Arc::new(Prepared::new(statement.to_string(), kind, vec![]));
            let mut portal = Portal::new(prepared, vec![], vec![]);
            let guard = self.guard();
            self.implicit_block = several && self.transaction == Transaction::Idle;
            let result = Box::pin(self.execute(&mut portal, 0, true, &guard, stmt_work)).await;
            self.implicit_block = false;
            self.unguard();
            match result {
                Ok(_) => {}
                Err(error) if error.severity == Severity::Fatal => return Err(error),
                Err(error) => {
                    self.fail_statement(&error, statement);
                    if let Some(settings) = implicit
                        && self.transaction == Transaction::Idle
                    {
                        self.undo_settings(settings);
                    }
                    return Ok(());
                }
            }
            if boundary && self.transaction == Transaction::Idle && i + 1 < count {
                implicit = Some(self.settings.clone());
            }
            self.flush_if_full().await?;
        }
        Ok(())
    }

    /// Fails a query of several statements of which more than one writes: they would run in one
    /// implicit transaction in PostgreSQL, where Lakeserve commits each write on its own.
    async fn check_writes(&self, kinds: &[(&str, Kind)]) -> Result<(), PgError> {
        if kinds.len() < 2 || self.transaction == Transaction::Failed {
            return Ok(());
        }
        let mut writes = 0;
        for (statement, kind) in kinds {
            if matches!(kind, Kind::Lakeserve) && self.shape_of(statement).await.is_write() {
                writes += 1;
            }
        }
        if writes > 1 {
            return Err(PgError::unsupported(
                "several writes in one query: Lakeserve commits each write on its own",
            )
            .with_hint("send each write as a query of its own"));
        }
        Ok(())
    }

    /// Returns the settings, the session's database among them, to `settings`, as the rollback
    /// of an implicit transaction does, and tells the client what that changed; the session in
    /// Lakeserve is set again before the next statement.
    fn undo_settings(&mut self, settings: Settings) {
        let before = self.settings.reported();
        self.unsynced.database |= settings.database() != self.settings.database();
        self.unsynced.time_zone |= settings.time_zone != self.settings.time_zone;
        self.settings = settings;
        for (name, value) in self.settings.reported() {
            if !before.contains(&(name, value.clone())) {
                self.out.parameter_status(name, &value);
            }
        }
    }

    /// Reports `error` of the statement `sql`, which fails the transaction block it is in, and
    /// logs it by its SQLSTATE and the kind of statement, never its text, which may hold
    /// secrets, as the literals of a storage option do.
    fn fail_statement(&mut self, error: &PgError, sql: &str) {
        log_failure(error, Some(sql));
        self.fail(error);
    }

    async fn extended(
        &mut self,
        message: Frontend,
        size: usize,
        request_work: Option<PlanningWork>,
    ) -> Result<(), PgError> {
        let server = Arc::clone(&self.shared.server);
        match message {
            Frontend::Parse { name, query, types } => {
                // The unnamed statement goes first, as in PostgreSQL, so that a Parse that
                // fails leaves nothing of the statement before it to bind.
                if name.is_empty() {
                    self.statements.remove("");
                }
                if !name.is_empty() && self.statements.contains_key(&name) {
                    return Err(PgError::new(
                        code::DUPLICATE_PREPARED_STATEMENT,
                        format!("prepared statement \"{name}\" already exists"),
                    ));
                }
                if !name.is_empty() && self.statements.len() >= MAX_STATEMENTS {
                    return Err(too_many("prepared statements", MAX_STATEMENTS));
                }
                // Planning what a statement's parameters are can read tables: it is stopped as
                // a statement is.
                let bytes = size.max(query.len());
                let guard = self.guard();
                let prepared = guard
                    .run(server.plan_work(
                        bytes,
                        request_work.as_ref(),
                        self.prepare(&query, &types),
                    ))
                    .await;
                self.unguard();
                let mut prepared = prepared?;
                // The name is kept as the statement's key, and charged with it.
                prepared._retained = Some(self.retain(prepared.retained_bytes() + name.len())?);
                self.statements.insert(name, Arc::new(prepared));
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
                // The unnamed portal is replaced, as in PostgreSQL, before the new one is made.
                if portal.is_empty() {
                    self.portals.remove("");
                }
                if !portal.is_empty() && self.portals.contains_key(&portal) {
                    return Err(PgError::new(
                        code::DUPLICATE_CURSOR,
                        format!("portal \"{portal}\" already exists"),
                    ));
                }
                if !self.portals.contains_key(&portal) && self.portals.len() >= MAX_PORTALS {
                    return Err(too_many("open portals", MAX_PORTALS));
                }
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
                if let Some(format) = param_formats
                    .iter()
                    .chain(&result_formats)
                    .find(|f| !matches!(f, 0 | 1))
                {
                    return Err(PgError::new(
                        code::INVALID_PARAMETER_VALUE,
                        format!("unsupported format code: {format}"),
                    ));
                }
                let time_zone = self.settings.time_zone;
                let bind_bytes = size.saturating_add(prepared.sql.len());
                let (values, parameter_bytes, planning_bytes) = server
                    .plan_work(bind_bytes, request_work.as_ref(), async {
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
                        let (parameter_bytes, largest) = values
                            .iter()
                            .map(value_bytes)
                            .fold((0usize, 0usize), |(sum, max), bytes| {
                                (sum + bytes, max.max(bytes))
                            });
                        let sql = &prepared.sql;
                        let small = lakeserve_spark_connect::insert::SMALL_WORK;
                        let mut planning_bytes = sql.len().saturating_add(parameter_bytes);
                        if planning_bytes < small
                            && largest.saturating_mul(sql.len()) >= small - sql.len()
                        {
                            let references = significant(sql)?
                                .iter()
                                .filter(|t| t.param().is_some())
                                .count();
                            let expanded = largest.saturating_mul(2).saturating_mul(references);
                            planning_bytes = planning_bytes.max(sql.len().saturating_add(expanded));
                        }
                        Ok::<_, PgError>((values, parameter_bytes, planning_bytes))
                    })
                    .await?;
                if self.transaction == Transaction::Failed && !is_transaction_end(&prepared.kind) {
                    return Err(aborted());
                }
                let bytes = RETAINED_COST
                    + portal.len()
                    + parameter_bytes
                    + result_formats.len() * size_of::<i16>();
                let retained = self.retain(bytes)?;
                let mut bound = Portal::new(prepared, values, result_formats);
                bound.planning_bytes = planning_bytes;
                bound.seq = self.next_portal;
                bound._retained = Some(retained);
                self.next_portal += 1;
                self.portals.insert(portal, bound);
                self.out.bind_complete();
            }
            Frontend::Describe {
                portal: false,
                name,
            } => {
                let prepared = self.statement(&name)?;
                let literals = null_literals(&prepared.param_types);
                let guard = self.guard();
                let describe_bytes = size.saturating_add(prepared.sql.len());
                let schema = match guard.run(self.ensure_synced_for(&prepared.kind)).await {
                    Ok(()) => {
                        guard
                            .run(server.plan_work(
                                describe_bytes,
                                request_work.as_ref(),
                                self.describe(&prepared, &literals, &guard),
                            ))
                            .await
                    }
                    Err(error) => Err(error),
                };
                self.unguard();
                let schema = schema?;
                self.out.parameter_description(&prepared.param_types);
                match &schema {
                    Some(schema) => self.out.row_description(&fields_of(schema, &[]))?,
                    None => self.out.no_data(),
                }
                *prepared
                    .described
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(schema);
            }
            Frontend::Describe { portal: true, name } => {
                let mut portal = self.portals.remove(&name).ok_or_else(|| {
                    PgError::new(
                        code::INVALID_CURSOR_NAME,
                        format!("portal \"{name}\" does not exist"),
                    )
                })?;
                let schema = match portal.described() {
                    Some(schema) => Ok(schema),
                    None => {
                        let literals =
                            Literals(literals_of(&portal.params, &portal.statement.param_types));
                        let statement = Arc::clone(&portal.statement);
                        let guard = self.guard();
                        let describe_bytes = size.saturating_add(portal.planning_bytes);
                        let schema = guard
                            .run(server.plan_work(
                                describe_bytes,
                                request_work.as_ref(),
                                self.describe(&statement, &literals, &guard),
                            ))
                            .await;
                        self.unguard();
                        schema
                    }
                };
                let schema = schema.and_then(|schema| {
                    if let Some(schema) = &schema {
                        check_formats(&portal.formats, schema.fields().len())?;
                    }
                    Ok(schema)
                });
                let schema = match schema {
                    Ok(schema) => schema,
                    Err(error) => {
                        self.portals.insert(name, portal);
                        return Err(error);
                    }
                };
                let described = match &schema {
                    Some(schema) => self
                        .out
                        .row_description(&fields_of(schema, &portal.formats)),
                    None => {
                        self.out.no_data();
                        Ok(())
                    }
                };
                if let Err(error) = described {
                    self.portals.insert(name, portal);
                    return Err(error);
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
                let result = Box::pin(self.execute(&mut portal, max, false, &guard, None)).await;
                self.unguard();
                if !matches!(result, Ok(true)) {
                    portal.running = None;
                    portal.done = true;
                }
                // A portal that ended its transaction block is closed with the others then.
                if result.is_err() || !self.ended_transaction(&portal) {
                    self.portals.insert(name, portal);
                }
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
            _ => return Err(PgError::protocol("unexpected message")),
        }
        Ok(())
    }

    /// Whether `portal` ran the end of a transaction block, which closes the portals.
    fn ended_transaction(&self, portal: &Portal) -> bool {
        matches!(
            portal.statement.kind,
            Kind::Session(SessionCommand::Commit { .. } | SessionCommand::Rollback { .. })
        )
    }

    /// The statement `query` that a `Parse` names, with the parameter types the client `given`.
    async fn prepare(&mut self, query: &str, given: &[u32]) -> Result<Prepared, PgError> {
        let statements = crate::lexer::split_statements(query)?;
        let mut statements = statements.into_iter().filter(|s| !s.trim().is_empty());
        let query = statements.next().unwrap_or_default();
        if statements.next().is_some() {
            return Err(PgError::syntax(
                "cannot insert multiple commands into a prepared statement",
            ));
        }
        let kind = classify(query)?;
        self.ensure_synced_for(&kind).await?;
        let param_types = self.param_types(query, &kind, given).await?;
        if let Kind::Lakeserve = kind {
            let literals = null_literals(&param_types);
            let translation = translate(query, &literals, &self.database().await?)?;
            // A statement that does not parse fails at Parse, as in PostgreSQL, rather than
            // when it runs.
            if let Err(error) = check_one_statement(&translation.sql) {
                return Err(PgError::syntax(error.to_string()));
            }
        }
        Ok(Prepared::new(query.to_string(), kind, param_types))
    }

    /// Charges `bytes` that the connection keeps, of a statement or a portal, to its budget and
    /// the endpoint's, until the returned charge is dropped with what it keeps.
    fn retain(&self, bytes: usize) -> Result<Retained, PgError> {
        let permits = u32::try_from(bytes).unwrap_or(u32::MAX);
        let refused = |whose: &str| {
            PgError::new(
                code::OUT_OF_MEMORY,
                format!("out of memory: {whose} keeps too many prepared statements and portals"),
            )
            .with_hint("close or deallocate what is no longer used")
        };
        let connection = Arc::clone(&self.retained)
            .try_acquire_many_owned(permits)
            .map_err(|_| refused("the connection"))?;
        let endpoint = Arc::clone(&self.shared.input)
            .try_acquire_many_owned(permits)
            .map_err(|_| refused("the server"))?;
        Ok(Retained {
            _connection: connection,
            _endpoint: endpoint,
        })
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
            signal: {
                let shared = Arc::clone(&self.shared);
                let user = self.user.clone();
                Some(Arc::new(move |pid, terminate| {
                    shared.signal(pid, &user, terminate)
                }))
            },
        }
    }

    /// `schema`, the result of `sql`, with the tables and columns its columns read.
    async fn with_table_origins(&self, sql: &str, schema: SchemaRef) -> SchemaRef {
        if schema
            .fields()
            .iter()
            .any(|f| f.metadata().contains_key(crate::origins::TABLE_KEY))
        {
            return schema;
        }
        match self.context().await {
            Ok(ctx) => catalog::with_table_origins(sql, schema, &ctx, &self.shared.oids).await,
            Err(_) => schema,
        }
    }

    async fn plan_catalog(
        &self,
        sql: &str,
        given: &[u32],
    ) -> Result<Option<catalog::CatalogQuery<'_>>, PgError> {
        let ctx = self.context().await?;
        let database = self.database().await?;
        let session = self.catalog_session(database);
        catalog::plan(sql, &ctx, session, &self.shared.oids, given)
    }

    /// The types of the parameters of `sql`: those the client gave, and for the others what
    /// the statement tells, or `text`.
    async fn param_types(
        &self,
        sql: &str,
        kind: &Kind,
        given: &[u32],
    ) -> Result<Vec<u32>, PgError> {
        let count = param_count(sql)?.max(given.len());
        let mut types = vec![0u32; count];
        types[..given.len()].copy_from_slice(given);
        if types.iter().all(|t| *t != 0) {
            return Ok(types);
        }
        match kind {
            Kind::Catalog => {
                match self.plan_catalog(sql, &types).await? {
                    Some(query) => {
                        for (slot, inferred) in types.iter_mut().zip(query.parameter_types()) {
                            if *slot == 0 {
                                *slot = inferred;
                            }
                        }
                    }
                    // A query of Lakeserve's tables that calls a catalog function.
                    None => {
                        return Box::pin(self.param_types(sql, &Kind::Lakeserve, &types)).await;
                    }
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

    /// The rows that `statement` returns with `literals` for its parameters, never by running
    /// what could change anything or take as long as running it: a query is planned, and only
    /// a command that lists something runs.
    async fn describe(
        &self,
        statement: &Prepared,
        literals: &Literals,
        guard: &Guard,
    ) -> Result<Option<SchemaRef>, PgError> {
        match &statement.kind {
            Kind::Empty => Ok(None),
            Kind::Session(command) => Ok(session_columns(command)
                .map(|names| text_schema(&names.iter().map(String::as_str).collect::<Vec<_>>()))),
            Kind::Catalog => {
                let described = self
                    .plan_catalog(&statement.sql, &statement.param_types)
                    .await?
                    .map(|query| query.describe());
                match described {
                    Some(schema) => Ok(Some(schema)),
                    None => {
                        let fallback = Prepared::new(
                            statement.sql.clone(),
                            Kind::Lakeserve,
                            statement.param_types.clone(),
                        );
                        Box::pin(self.describe(&fallback, literals, guard)).await
                    }
                }
            }
            Kind::Lakeserve => {
                let database = self.database().await?;
                let translation = translate(&statement.sql, literals, &database)?;
                match Shape::of(&translation.sql, &statement.sql) {
                    Shape::Query => {
                        let schema = self
                            .server()
                            .describe_sql(
                                self.session_id.clone(),
                                self.user.clone(),
                                translation.sql,
                            )
                            .await
                            .map_err(|status| from_status(&status))?;
                        match schema {
                            Some(schema) => {
                                Ok(Some(self.with_table_origins(&statement.sql, schema).await))
                            }
                            None => Ok(None),
                        }
                    }
                    // `EXPLAIN` answers its plan as one column of text, and `EXPLAIN ANALYZE`
                    // runs what it explains: neither is run to be described.
                    Shape::Explain { .. } => Ok(Some(text_schema(&["plan"]))),
                    // A command that lists something tells its rows only by running; it changes
                    // nothing.
                    Shape::Listing => {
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
                        Rows::spark(stream).schema(guard).await
                    }
                    Shape::Indexes { extended } => Ok(Some(show_indexes_schema(extended))),
                    Shape::Write(WriteKind::MaterializeIndex) => {
                        Ok(Some(materialize_index_schema()))
                    }
                    Shape::Write(_) | Shape::Command => Ok(None),
                }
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
        work: Option<PlanningWork>,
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
            // A stopping server starts no more statements, of a portal bound before it was told
            // to stop, or of a simple query's statements after the one it ran.
            if self.shared.stopping.is_cancelled() {
                return Err(admin_shutdown());
            }
            guard.run(self.ensure_synced_for(&statement.kind)).await?;
            if matches!(statement.kind, Kind::Catalog | Kind::Lakeserve) {
                self.settings.statement_ran();
            }
            let running = match &statement.kind {
                Kind::Empty => {
                    self.out.empty_query_response();
                    return Ok(false);
                }
                Kind::Session(command) => match guard.run(self.session_command(command)).await? {
                    SessionOutcome::Done(tag) => {
                        self.out.command_complete(&tag);
                        return Ok(false);
                    }
                    SessionOutcome::Rows(running) => running,
                },
                Kind::Catalog => {
                    let result = guard
                        .run(async {
                            match self
                                .plan_catalog(&statement.sql, &statement.param_types)
                                .await?
                            {
                                Some(query) => {
                                    Ok(Some(query.run(&portal.params, guard.interrupt()).await?))
                                }
                                None => Ok(None),
                            }
                        })
                        .await?;
                    match result {
                        Some((schema, batches)) => Running::new(
                            Rows::batches(schema, batches),
                            statement.sql.clone(),
                            Shape::Query,
                        ),
                        None => {
                            match Box::pin(self.start_lakeserve(&statement, portal, guard, work))
                                .await?
                            {
                                Some(running) => running,
                                None => return Ok(false),
                            }
                        }
                    }
                }
                Kind::Lakeserve => {
                    match Box::pin(self.start_lakeserve(&statement, portal, guard, work)).await? {
                        Some(running) => running,
                        None => return Ok(false),
                    }
                }
            };
            portal.running = Some(running);
        }
        self.send_portal(portal, &statement, max, describe, guard)
            .await
    }

    /// The Spark literals that the string literals of `INSERT ... VALUES` are written as, by
    /// token index: PostgreSQL reads a quoted value as a value of its column's type, and
    /// refuses what that type does not take, where Spark would write NULL without ANSI mode.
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
        let mut replacements = HashMap::new();
        for (j, context, value) in literals {
            let ParamContext::Insert { index, name } = context else {
                continue;
            };
            let field = match name {
                Some(name) => fields.iter().find(|f| f.name().eq_ignore_ascii_case(&name)),
                None => fields.get(index),
            };
            if let Some(field) = field
                && let Some(literal) = column_literal(field, &value)?
            {
                replacements.insert(j, literal);
            }
        }
        Ok(replacements)
    }

    /// Starts `statement` in Lakeserve: its rows, or `None` if it is a command, which has run
    /// to its end and been completed.
    async fn start_lakeserve(
        &mut self,
        statement: &Prepared,
        portal: &Portal,
        guard: &Guard,
        work: Option<PlanningWork>,
    ) -> Result<Option<Running>, PgError> {
        let server = Arc::clone(&self.shared.server);
        let sql = &statement.sql;
        let planning_bytes = portal.planning_bytes.max(sql.len());
        let work = work.or_else(|| server.planning_work(planning_bytes));
        let literals = Literals(literals_of(&portal.params, &statement.param_types));
        let translation = guard
            .run(server.plan_work(planning_bytes, work.as_ref(), async {
                let database = self.database().await?;
                let casts = self.insert_casts(sql, &database).await?;
                translate_with_literals(sql, &literals, &database, &casts)
            }))
            .await?;
        let shape = Shape::of(&translation.sql, sql);
        if shape.is_write() && self.settings.read_only() {
            return Err(Settings::read_only_error());
        }
        let block_write = shape.is_write() && self.transaction == Transaction::Block;
        if block_write && self.wrote {
            return Err(PgError::unsupported(
                "a second write in a transaction block: Lakeserve commits each write on its own, so a transaction can hold one write",
            )
            .with_hint("commit the transaction before the next write"));
        }
        for notice in &translation.notices {
            self.out.error(notice);
        }
        let started = self
            .run_lakeserve(sql, &translation.sql, shape, guard, planning_bytes, work)
            .await;
        // A command such as `USE` may have changed the session's database, however it ended.
        if shape == Shape::Command {
            self.track_database().await;
        }
        // A write of the block counts once it may have committed: a write refused before it ran,
        // as one of a table that does not exist, leaves a savepoint before it to roll back to.
        if block_write
            && started
                .as_ref()
                .err()
                .is_none_or(|error| !ran_nothing(error))
        {
            self.wrote = true;
        }
        started
    }

    /// Runs the translation `spark_sql` of `sql`, of `shape`: its rows, or `None` if it is a
    /// command, which has run to its end and been completed.
    async fn run_lakeserve(
        &mut self,
        sql: &str,
        spark_sql: &str,
        shape: Shape,
        guard: &Guard,
        planning_bytes: usize,
        work: Option<PlanningWork>,
    ) -> Result<Option<Running>, PgError> {
        let stream = guard
            .run(async {
                self.server()
                    .execute_sql_responses_with_work(
                        self.session_id.clone(),
                        self.user.clone(),
                        spark_sql.to_string(),
                        guard.deadline,
                        planning_bytes,
                        work.as_ref(),
                    )
                    .await
                    .map_err(|status| from_status(&status))
            })
            .await?;
        let mut rows = Rows::spark(stream);
        if !shape.returns_rows() {
            while rows.next(guard).await?.is_some() {}
            let count = insert_values_rows(sql).unwrap_or(0);
            self.out.command_complete(&shape.tag(sql, count));
            return Ok(None);
        }
        Ok(Some(Running::new(rows, sql.to_string(), shape)))
    }

    /// Sends the rows of a running portal, after their description if `describe`. Rows that
    /// differ from what a `Describe` told the client fail before any of them is sent.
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
            let described = portal.described();
            let schema = match running.rows.schema(guard).await? {
                Some(schema) => Some(schema),
                None => match &described {
                    Some(schema) => schema.clone(),
                    // A query with no rows may send no schema: Lakeserve tells it.
                    None if running.shape == Shape::Query => {
                        let literals =
                            Literals(literals_of(&portal.params, &statement.param_types));
                        let sql = running.sql.clone();
                        guard
                            .run(async {
                                let translation =
                                    translate(&sql, &literals, &self.database().await?)?;
                                self.server()
                                    .describe_sql(
                                        self.session_id.clone(),
                                        self.user.clone(),
                                        translation.sql,
                                    )
                                    .await
                                    .map_err(|status| from_status(&status))
                            })
                            .await?
                    }
                    None => None,
                },
            };
            if let Some(described) = &described {
                check_unchanged(described.as_ref(), schema.as_ref())?;
            }
            let schema = match schema {
                Some(schema)
                    if describe
                        && running.shape == Shape::Query
                        && matches!(running.rows.source, Source::Spark(..)) =>
                {
                    let sql = running.sql.clone();
                    Some(
                        guard
                            .run(async { Ok(self.with_table_origins(&sql, schema).await) })
                            .await?,
                    )
                }
                schema => schema,
            };
            if let Some(schema) = &schema {
                check_formats(&portal.formats, schema.fields().len())?;
                check_columns(schema.fields().len())?;
                if describe {
                    self.out
                        .row_description(&fields_of(schema, &portal.formats))?;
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
        self.out.command_complete(&running.tag());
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
                let at = self.out.begin_data_row(encoders.len());
                if let Err(error) = write_row(&encoders, row, &mut self.out.buf) {
                    // The row is taken back, so that the error follows whole messages.
                    self.out.abandon_data_row(at);
                    return Err(error);
                }
                self.out.end_data_row(at)?;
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

    /// Runs a session command: its tag, or the rows it shows.
    async fn session_command(
        &mut self,
        command: &SessionCommand,
    ) -> Result<SessionOutcome, PgError> {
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
                return text_rows(&[column.as_str()], vec![vec![value]], tag);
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
                return text_rows(&["name", "setting", "description"], rows, tag);
            }
            SessionCommand::Begin(modes) => {
                if self.transaction != Transaction::Idle {
                    self.out.error(&PgError::warning(
                        "there is already a transaction in progress",
                    ));
                    let mut staged = self.settings.clone();
                    staged.set_transaction(modes)?;
                    self.check_transaction_modes(&staged)?;
                    self.settings = staged;
                } else {
                    self.transaction = Transaction::Block;
                    self.wrote = false;
                    self.savepoints.clear();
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
                self.savepoints.clear();
                // The end of a transaction closes its portals, as their cursors end with it.
                self.portals.clear();
                self.apply_changes(changes).await?;
                if failed {
                    return Ok(SessionOutcome::Done("ROLLBACK".to_string()));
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
            SessionCommand::Savepoint(name) => {
                self.settings.savepoint(name, self.wrote)?;
                self.savepoints.push((name.clone(), self.next_portal));
            }
            SessionCommand::Release(name) => {
                self.settings.release(name)?;
                if let Some(at) = self.savepoints.iter().rposition(|(n, _)| n == name) {
                    self.savepoints.truncate(at);
                }
            }
            SessionCommand::RollbackTo(name) => {
                let changes = self.settings.rollback_to(name, self.wrote)?;
                self.transaction = Transaction::Block;
                // The portals bound since the savepoint are closed, as their cursors are in
                // PostgreSQL.
                if let Some(at) = self.savepoints.iter().rposition(|(n, _)| n == name) {
                    let first = self.savepoints[at].1;
                    self.savepoints.truncate(at + 1);
                    self.portals.retain(|_, portal| portal.seq < first);
                }
                self.apply_changes(changes).await?;
            }
            SessionCommand::SetTransaction(modes) => {
                let mut staged = self.settings.clone();
                let changed = staged.set_transaction(modes)?;
                self.check_transaction_modes(&staged)?;
                self.publish(staged, vec![changed]).await?;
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
            // Lakeserve keeps no plans and no sequences: a prepared statement is planned as it
            // runs.
            SessionCommand::Discard(Discard::Plans | Discard::Sequences) => {}
            SessionCommand::Discard(Discard::Temp) => self.discard_temp().await?,
            SessionCommand::Discard(Discard::All) => {
                if self.transaction != Transaction::Idle || self.implicit_block {
                    return Err(PgError::new(
                        "25001",
                        "DISCARD ALL cannot run inside a transaction block",
                    ));
                }
                self.statements.clear();
                self.portals.clear();
                self.savepoints.clear();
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
            // The portals are closed but the one that runs this, which the connection holds
            // apart from the others while it runs, as PostgreSQL keeps its active portal.
            SessionCommand::CloseAll => self.portals.clear(),
            SessionCommand::Nothing(_) => {}
        }
        Ok(SessionOutcome::Done(tag))
    }

    /// Drops the session's temporary views, its only temporary objects, as `DISCARD TEMP` drops
    /// a session's temporary tables. Global temporary views belong to every session, and stay.
    async fn discard_temp(&self) -> Result<(), PgError> {
        let ctx = self.context().await?;
        let manager = ctx.extension::<CatalogManager>()?;
        let catalog_error = |error: CatalogError| from_status(&Status::internal(error.to_string()));
        for view in manager
            .list_temporary_views(None)
            .await
            .map_err(catalog_error)?
        {
            manager
                .drop_temporary_view(&view.name, DropTemporaryViewOptions { if_exists: true })
                .await
                .map_err(catalog_error)?;
        }
        Ok(())
    }

    /// Resets every setting to the value it connected with.
    async fn reset(&mut self) -> Result<(), PgError> {
        let changes = self.settings.reset_all();
        self.apply_changes(changes).await
    }

    /// Registers the functions that translated statements call on the session in Lakeserve:
    /// PostgreSQL's text of a value, which `x::text` translates to, is a function of PostgreSQL
    /// sessions only.
    async fn register_functions(&self) -> Result<(), PgError> {
        self.context()
            .await?
            .extension::<CatalogManager>()?
            .register_function(ScalarUDF::from(PgText::new()))
            .map_err(PgError::internal)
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
        self.register_functions().await?;
        let changes = self.settings.discard_all();
        self.apply_changes(changes).await?;
        // What the engine was set to as the client connected is set again, as `RESET ALL`
        // returns PostgreSQL's settings to what the client connected with.
        let ctx = self.context().await?;
        for (name, value) in &self.engine_settings {
            SparkConnectServer::set_session_config(&ctx, name, value)
                .await
                .map_err(|status| from_status(&status))?;
        }
        Ok(())
    }
}

/// What a session command did: completed with its tag, or showed rows.
enum SessionOutcome {
    Done(String),
    Rows(Running),
}

/// The text rows of a session command, under columns `names`, which complete with `tag`.
fn text_rows(
    names: &[&str],
    rows: Vec<Vec<String>>,
    tag: String,
) -> Result<SessionOutcome, PgError> {
    let schema = text_schema(names);
    let columns = (0..names.len())
        .map(|i| {
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row[i].as_str()),
            )) as ArrayRef
        })
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let mut running = Running::new(
        Rows::batches(schema, vec![batch]),
        String::new(),
        Shape::Listing,
    );
    running.tag = Some(tag);
    Ok(SessionOutcome::Rows(running))
}

/// Fails if the rows of `schema` differ in their types from the rows that a `Describe` told the
/// client of, `described`: the client would decode them by the types it was told.
fn check_unchanged(
    described: Option<&SchemaRef>,
    schema: Option<&SchemaRef>,
) -> Result<(), PgError> {
    let types = |schema: Option<&SchemaRef>| -> Vec<u32> {
        schema
            .map(|schema| {
                schema
                    .fields()
                    .iter()
                    .map(|field| pg_type_of(field).0)
                    .collect()
            })
            .unwrap_or_default()
    };
    if types(described) == types(schema) {
        Ok(())
    } else {
        Err(
            PgError::unsupported("cached plan must not change result type").with_hint(
                "prepare the statement again: what it reads changed since it was described",
            ),
        )
    }
}

/// Fails unless `formats` gives one format for every column of `columns`, or one for all.
fn check_formats(formats: &[i16], columns: usize) -> Result<(), PgError> {
    if formats.len() > 1 && formats.len() != columns {
        return Err(PgError::new(
            code::PROTOCOL_VIOLATION,
            format!(
                "bind message has {} result formats but query has {columns} columns",
                formats.len()
            ),
        ));
    }
    Ok(())
}

/// The current database of the session of `ctx` in Lakeserve.
fn current_database(ctx: &SessionContext) -> Result<String, PgError> {
    let manager = ctx.extension::<CatalogManager>()?;
    let namespace = manager.default_database().map_err(PgError::internal)?;
    let parts: Vec<Arc<str>> = namespace.into();
    Ok(parts
        .iter()
        .map(|p| p.as_ref())
        .collect::<Vec<_>>()
        .join("."))
}

/// The error of a statement refused because the session in Lakeserve differs from the settings
/// in `what`, which cannot be set again for `error`.
fn diverged(error: PgError, what: String, hint: &str) -> PgError {
    PgError {
        message: format!(
            "the session cannot return to its {what}, which its settings name: {}",
            error.message
        ),
        hint: Some(format!(
            "{hint}, or reconnect: statements fail until the session is set again"
        )),
        ..error
    }
}

/// Makes `database` the current database of the session of `ctx`, as `USE` does, but without
/// an execution: it needs no place among the queries, and changes the session only once the
/// database is found, so that an interrupted change leaves it as it was.
async fn use_database(ctx: &SessionContext, database: &str) -> Result<(), PgError> {
    let manager = ctx.extension::<CatalogManager>()?;
    manager
        .set_default_database(vec![database.to_string()])
        .await
        .map_err(|error| match error {
            CatalogError::NotFound(..) => PgError::new(
                code::INVALID_CATALOG_NAME,
                format!("database \"{database}\" does not exist"),
            ),
            error => from_status(&Status::internal(error.to_string())),
        })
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

/// Whether `error` refused a statement before it ran, so that a write it failed has not
/// committed: it was refused as it was analyzed (class 42), as unsupported, or for want of a
/// place among the queries.
fn ran_nothing(error: &PgError) -> bool {
    error.code.starts_with("42")
        || error.code == code::FEATURE_NOT_SUPPORTED
        || error.code == code::INSUFFICIENT_RESOURCES
}

fn aborted() -> PgError {
    PgError::new(
        code::IN_FAILED_SQL_TRANSACTION,
        "current transaction is aborted, commands ignored until end of transaction block",
    )
}

/// Logs that a statement failed with `error`: its SQLSTATE and the kind of `sql`, its first
/// keyword, at INFO; its message, which may quote what the statement holds, only at DEBUG.
fn log_failure(error: &PgError, sql: Option<&str>) {
    let kind = sql
        .map(statement_kind)
        .unwrap_or_else(|| "extended protocol".to_string());
    info!(
        "PostgreSQL statement failed with SQLSTATE {} ({kind})",
        error.code
    );
    debug!(
        "PostgreSQL statement failed with {}: {}",
        error.code, error.message
    );
}

/// The kind of `sql` for a log: its first keyword in upper case, which holds nothing of its
/// values.
fn statement_kind(sql: &str) -> String {
    let keyword = first_keyword(sql);
    if !keyword.is_empty() && keyword.chars().all(|c| c.is_ascii_alphabetic()) {
        keyword.to_ascii_uppercase()
    } else {
        "unknown".to_string()
    }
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
#[expect(clippy::unwrap_used)]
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
        assert_eq!(param_count("SELECT $1, $3").unwrap(), 3);
        assert_eq!(param_count("SELECT '$1'").unwrap(), 0);
    }

    #[test]
    fn parameter_numbers_past_the_protocol_s_count_are_refused() {
        assert_eq!(param_count("SELECT $65535").unwrap(), 65_535);
        for sql in [
            "SELECT $0",
            "SELECT $65536",
            "SELECT $4294967296",
            "SELECT $99999999999999999999999",
        ] {
            let error = param_count(sql).unwrap_err();
            assert_eq!(error.code, code::UNDEFINED_PARAMETER, "{sql}");
        }
    }

    #[test]
    fn statements_are_told_by_how_lakeserve_parses_them() {
        let shape = |sql: &str| Shape::of(sql, sql);
        assert_eq!(
            shape("WITH src AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM src"),
            Shape::Write(WriteKind::Insert)
        );
        assert_eq!(shape("(SELECT 1) UNION (SELECT 2)"), Shape::Query);
        assert_eq!(shape("WITH x AS (SELECT 1) SELECT * FROM x"), Shape::Query);
        assert_eq!(shape("EXPLAIN SELECT 1"), Shape::Explain { writes: false });
        assert!(shape("EXPLAIN ANALYZE INSERT INTO t VALUES (1)").is_write());
        assert!(!shape("EXPLAIN ANALYZE SELECT 1").is_write());
        assert!(!shape("EXPLAIN INSERT INTO t VALUES (1)").is_write());
        assert_eq!(shape("SHOW TABLES"), Shape::Listing);
        assert_eq!(
            shape("SHOW INDEXES EXTENDED VERIFY FROM t"),
            Shape::Indexes { extended: true }
        );
        for sql in [
            "ALTER TABLE t MATERIALIZE INDEX words",
            "CALL spark_catalog.system.materialize_index('t', 'words')",
        ] {
            assert!(shape(sql).is_write());
            assert!(shape(sql).returns_rows());
        }
        assert_eq!(
            shape("CREATE TABLE t (a INT)"),
            Shape::Write(WriteKind::Other)
        );
        assert_eq!(
            shape("DELETE FROM t WHERE a = 1"),
            Shape::Write(WriteKind::Delete)
        );
        assert_eq!(shape("USE analytics"), Shape::Command);
        // What does not parse is told by its first word, and fails as it runs.
        assert_eq!(shape("INSERT INTO"), Shape::Write(WriteKind::Insert));
    }

    #[test]
    fn tags_name_what_a_statement_did() {
        let sql = "WITH src AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM src";
        assert_eq!(Shape::of(sql, sql).tag(sql, 1), "INSERT 0 1");
        let sql = "(SELECT 1) UNION (SELECT 2)";
        assert_eq!(Shape::of(sql, sql).tag(sql, 2), "SELECT 2");
    }

    fn schema_of(types: &[datafusion::arrow::datatypes::DataType]) -> SchemaRef {
        Arc::new(Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true))
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn a_described_result_must_keep_its_types() {
        use datafusion::arrow::datatypes::DataType;
        let int = schema_of(&[DataType::Int32]);
        let float = schema_of(&[DataType::Float32]);
        assert!(check_unchanged(Some(&int), Some(&schema_of(&[DataType::Int32]))).is_ok());
        let error = check_unchanged(Some(&int), Some(&float)).unwrap_err();
        assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED);
        assert!(check_unchanged(None, Some(&int)).is_err());
        assert!(check_unchanged(Some(&int), None).is_err());
        assert!(check_unchanged(None, None).is_ok());
    }

    #[test]
    fn result_formats_must_match_the_columns() {
        assert!(check_formats(&[], 3).is_ok());
        assert!(check_formats(&[1], 3).is_ok());
        assert!(check_formats(&[0, 1, 1], 3).is_ok());
        assert_eq!(
            check_formats(&[0, 1], 3).unwrap_err().code,
            code::PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn a_password_in_clear_crosses_only_tls_or_this_host() {
        let remote: IpAddr = "203.0.113.7".parse().unwrap();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        assert!(!may_take_password_in_clear(false, Some(remote)));
        assert!(may_take_password_in_clear(true, Some(remote)));
        assert!(may_take_password_in_clear(false, Some(mapped)));
        assert!(may_take_password_in_clear(
            false,
            Some(IpAddr::from([127, 0, 0, 1]))
        ));
        assert!(!may_take_password_in_clear(false, None));
    }

    #[test]
    fn result_formats_apply_to_one_column_or_all() {
        assert!(!is_binary(&[], 2));
        assert!(is_binary(&[1], 2));
        assert!(is_binary(&[0, 1], 1));
        assert!(!is_binary(&[0, 1], 0));
    }
}
