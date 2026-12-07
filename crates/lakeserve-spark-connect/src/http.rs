//! A small HTTP interface beside Spark Connect: `POST /v1/query` runs SQL through the same service
//! that Spark Connect clients use, with its sessions, admission and query counters, `GET /`
//! serves a page that runs queries from a browser, and `POST /v1/caches/clear` empties the caches
//! of the server and its workers, so that the queries after it run cold.
//!
//! A request is a JSON object `{"sql": "...", "session": "<uuid>", "max_wait_ms": N}`; the session
//! is optional, and the response names the session it ran in, so that a client keeps its `USE` and
//! `SET` across requests by sending it back. `max_wait_ms`, also optional, is the most the request
//! waits for a place when the server is busy. The response holds the columns, with their Arrow
//! types, and up to [`MAX_ROWS`] rows with each value as its text, or `{"error": "..."}`: with
//! status 503 when the server is at capacity, so that a retry may succeed, with `Retry-After` and
//! `retry_after_ms` when the server names how long to wait first, and 400 for any other failure, as
//! Spark Connect reports analysis, execution and internal errors alike. A failed write whose commit
//! may have taken effect all the same also has `"commit_state_unknown": true`: its client must
//! read the table to learn whether it did before it writes again.
//!
//! Before the password, every request must name an allowed host in `Host`, against DNS rebinding,
//! and a POST from a browser must come from a page of this server.
//!
//! A request without the password gets 401, and one whose password is not checked, as too many
//! have been tried (see [`crate::auth`]), 429 with `Retry-After` and `retry_after_ms`.

use std::convert::Infallible;
use std::io::Cursor;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::StreamExt;
use futures::future::BoxFuture;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{
    AUTHORIZATION, CONTENT_TYPE, HOST, HeaderMap, HeaderName, HeaderValue, ORIGIN, RETRY_AFTER,
    WWW_AUTHENTICATE,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use lakeserve_common::storage_credentials::redact_storage_options;
use log::{info, warn};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tonic::{Code, Status};
use tonic_types::StatusExt;
use uuid::Uuid;

use crate::auth::{Authenticator, Verdict, presented, too_many_attempts};
use crate::entrypoint::EndpointShutdown;
use crate::server::SparkConnectServer;
use crate::spark::connect::data_type::Kind;
use crate::spark::connect::execute_plan_response::{ResponseType, SqlCommandResult};
use crate::spark::connect::{self as sc, LocalRelation, Relation, relation};

/// The page that `GET /` serves.
const PAGE: &str = include_str!("http/index.html");

/// The page without its link to Contrast, for a server whose operator turned that off.
static PAGE_WITHOUT_CONTRAST_LINK: LazyLock<String> = LazyLock::new(|| {
    // The link's whole line, from its indentation to its line end.
    let link = PAGE.find("<a id=\"contrast\"").and_then(|link| {
        let start = PAGE[..link].rfind('\n').map_or(0, |newline| newline + 1);
        let end = link + PAGE[link..].find("</a>")? + "</a>".len();
        Some((start, end + usize::from(PAGE[end..].starts_with('\n'))))
    });
    match link {
        Some((start, end)) => format!("{}{}", &PAGE[..start], &PAGE[end..]),
        // Unreachable while the page has the link, which a test checks.
        None => PAGE.to_string(),
    }
});

/// The page the endpoint serves at `/`.
fn page(contrast_link: bool) -> &'static str {
    if contrast_link {
        PAGE
    } else {
        PAGE_WITHOUT_CONTRAST_LINK.as_str()
    }
}

/// The most rows a response holds: the rest of a larger result is not read.
pub const MAX_ROWS: usize = 10_000;

/// The largest request body accepted.
const MAX_REQUEST_BYTES: usize = 1 << 20;

/// The user that HTTP sessions belong to.
const USER_ID: &str = "http";

/// The most connections the endpoint serves at once; further clients wait to be accepted.
const MAX_CONNECTIONS: usize = 1024;

/// How long a client of an HTTP listener has to send a request's headers, from when it connects
/// or from the previous response on the connection, before the connection is closed.
pub const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// HTTP/1 connections as Lakeserve's listeners serve them: a client that does not send its
/// request's headers within [`HEADER_READ_TIMEOUT`], or that keeps an idle connection open that
/// long, is disconnected. Reading a body and running a request take as long as they need.
pub fn http1_builder() -> http1::Builder {
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    builder
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRequest {
    sql: String,
    session: Option<String>,
    /// The most the request waits for a place when the server is busy, in milliseconds; as long
    /// as the server lets queries wait if unset.
    max_wait_ms: Option<u64>,
}

/// The HTTP endpoint: where it listens, and the host names besides IP addresses and `localhost`
/// that a request may name in its `Host` header.
pub struct HttpEndpoint {
    pub listener: TcpListener,
    pub allowed_hosts: AllowedHosts,
    /// Whether the page links to Contrast's hosted Lakeserve (`banner.contrast_link`).
    pub contrast_link: bool,
    /// Empties the caches of the server and its workers for `POST /v1/caches/clear`; without
    /// it, that path is not found.
    pub clear_caches: Option<ClearCaches>,
}

/// Empties the caches of a server and of its workers, as a restart of them all would, waiting up
/// to the duration for the fetches in flight that would fill their block caches again; then
/// what each node removed.
pub type ClearCaches =
    Arc<dyn Fn(Duration) -> BoxFuture<'static, Vec<NodeCachesCleared>> + Send + Sync>;

/// What one node removed from its caches, or why it did not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeCachesCleared {
    /// `coordinator`, or the worker's name.
    pub node: String,
    pub cleared: Result<CachesCleared, String>,
}

/// What one node removed from its caches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CachesCleared {
    /// The disk space of the blocks and object metadata that the block cache held.
    pub block_cache_bytes: u64,
    /// The block cache's fetches still in flight once the wait for them ran out, which may cache
    /// their blocks after all.
    pub fetches_in_flight: u64,
    /// The bytes of decoded metadata, decompressed pages and reusable results held in memory.
    pub memory_bytes: u64,
}

/// The host names that a request's `Host` header may give besides IP addresses and `localhost`,
/// which a DNS rebinding cannot reach: names the operator gives, as of a load balancer or a
/// Kubernetes service, or any name with `*`.
#[derive(Clone, Debug, Default)]
pub struct AllowedHosts(Vec<String>);

impl AllowedHosts {
    /// Allows `names`, each a host name with or without a port, or `*` for any host.
    pub fn new(names: impl IntoIterator<Item = String>) -> Self {
        Self(
            names
                .into_iter()
                .map(|name| {
                    if name == "*" {
                        return name;
                    }
                    normalized_host(split_authority(&name).map_or(name.as_str(), |(host, _)| host))
                })
                .collect(),
        )
    }

    fn allows_any(&self) -> bool {
        self.0.iter().any(|name| name == "*")
    }

    /// Whether a request whose `Host` header is `host` may be served: an IP literal, `localhost`
    /// or an allowed name, with or without a port.
    fn admits(&self, host: Option<&str>) -> bool {
        if self.allows_any() {
            return true;
        }
        let Some((host, _)) = host.and_then(split_authority) else {
            return false;
        };
        let host = normalized_host(host);
        is_ip_literal(&host) || host == "localhost" || self.0.contains(&host)
    }
}

/// A value of `--http-allowed-host` as [`AllowedHosts`] compares it: `*`, or a host name or IP
/// address, with or without a port, in lower case and without a trailing dot. Anything else,
/// such as a URL, would match no request, and is refused with a message that names it.
pub fn allowed_host(value: &str) -> Result<String, String> {
    if value == "*" {
        return Ok(value.to_string());
    }
    match split_authority(value).map(|(host, _)| normalized_host(host)) {
        Some(host) if is_host_name(&host) || is_ip_literal(&host) => Ok(host),
        _ => Err(format!(
            "{value} is not a host name: give one such as lakeserve.example.com, without a scheme \
             or path, or * for any host"
        )),
    }
}

/// Whether `host`, in lower case, is a host name: dot-separated labels of letters, digits, inner
/// hyphens and underscores, which names such as Docker Compose services have and browsers send.
fn is_host_name(host: &str) -> bool {
    host.len() <= 253
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        })
}

/// Whether `host` is an IPv4 address or a bracketed IPv6 address.
fn is_ip_literal(host: &str) -> bool {
    host.parse::<Ipv4Addr>().is_ok()
        || host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .is_some_and(|host| host.parse::<Ipv6Addr>().is_ok())
}

/// Splits an authority, `host[:port]`, into its host and port; an IPv6 literal keeps its
/// brackets. `None` if it is not of that form.
fn split_authority(authority: &str) -> Option<(&str, Option<&str>)> {
    let (host, port) = if authority.starts_with('[') {
        let end = authority.find(']')? + 1;
        let (host, rest) = authority.split_at(end);
        match rest {
            "" => (host, None),
            rest => (host, Some(rest.strip_prefix(':')?)),
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    let port_valid = port.is_none_or(|port| port.bytes().all(|b| b.is_ascii_digit()));
    (!host.is_empty() && port_valid).then_some((host, port.filter(|port| !port.is_empty())))
}

/// A host as compared: in lower case, without the trailing dot of a fully qualified name.
fn normalized_host(host: &str) -> String {
    host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase()
}

/// Whether a request with these headers may change state: one that a browser sends from a page
/// of this server (`Sec-Fetch-Site: same-origin`, or `none` when the user made it), or with an
/// `Origin` of the request's own host and port, or one with neither header, which is not from a
/// browser. This is the algorithm of OWASP's cheat sheet on CSRF and of Go's
/// `CrossOriginProtection`.
fn same_origin(sec_fetch_site: Option<&str>, origin: Option<&str>, host: Option<&str>) -> bool {
    if let Some(site) = sec_fetch_site {
        return site == "same-origin" || site == "none";
    }
    let Some(origin) = origin else {
        return true;
    };
    let authority = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"));
    match (
        authority.and_then(split_authority),
        host.and_then(split_authority),
    ) {
        (Some((origin_host, origin_port)), Some((host, port))) => {
            normalized_host(origin_host) == normalized_host(host) && origin_port == port
        }
        _ => false,
    }
}

/// The value of the header `name`; a value that is not visible ASCII, or a header given more than
/// once, reads as empty, so that it matches nothing rather than counting as absent.
fn header<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Option<&'a str> {
    let mut values = headers.get_all(name).into_iter();
    let value = values.next()?;
    Some(if values.next().is_some() {
        ""
    } else {
        value.to_str().unwrap_or_default()
    })
}

/// The response that refuses a request, before its password is checked or its body read: 403 for
/// a `Host` that is not allowed, which is how a DNS rebinding reaches the server, and for a POST
/// that a browser sends from a page of another origin. A GET, which serves only the page, may
/// come from a link on another site, and an `OPTIONS` (a CORS preflight) gets the 404 of any
/// other path, with no CORS headers.
fn refusal(
    allowed_hosts: &AllowedHosts,
    method: &Method,
    headers: &HeaderMap,
) -> Option<Response<Full<Bytes>>> {
    let host = header(headers, &HOST);
    if !allowed_hosts.admits(host) {
        let message = match host {
            Some(host) => format!(
                "the host {host} is not allowed: reach the server by IP address or localhost, or \
                 allow the name with --http-allowed-host"
            ),
            None => "a request must name the server in a Host header".to_string(),
        };
        return Some(error(StatusCode::FORBIDDEN, None, &message));
    }
    let safe = [Method::GET, Method::HEAD, Method::OPTIONS].contains(method);
    let sec_fetch_site = header(headers, &HeaderName::from_static("sec-fetch-site"));
    if !safe && !same_origin(sec_fetch_site, header(headers, &ORIGIN), host) {
        return Some(error(
            StatusCode::FORBIDDEN,
            None,
            "a browser request from another site is refused: send it from the server's own page \
             or from a client that is not a browser",
        ));
    }
    None
}

/// Serves HTTP on `endpoint` until its listener fails or the server stops, to clients with the
/// password of `authenticator` if there is one. Told to stop, it closes its listener, and each
/// connection closes once its request in flight, if any, has its response; the connections still
/// open once the server closes are dropped, and waited for.
pub(crate) async fn serve_http(
    endpoint: HttpEndpoint,
    server: Arc<SparkConnectServer>,
    authenticator: Option<Arc<Authenticator>>,
    shutdown: EndpointShutdown,
) {
    let HttpEndpoint {
        listener,
        allowed_hosts,
        contrast_link,
        clear_caches,
    } = endpoint;
    if let Ok(address) = listener.local_addr() {
        info!("HTTP endpoint listening on {address}");
    }
    let allowed_hosts = Arc::new(allowed_hosts);
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut tasks = JoinSet::new();
    loop {
        let accept = async {
            let connection = Arc::clone(&connections)
                .acquire_owned()
                .await
                .map_err(std::io::Error::other)?;
            let (stream, peer) = listener.accept().await?;
            Ok::<_, std::io::Error>((connection, stream, peer))
        };
        let (connection, stream, peer) = tokio::select! {
            accepted = accept => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    log::error!("the HTTP endpoint stopped: {e}");
                    break;
                }
            },
            Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
            () = shutdown.stopping.cancelled() => break,
        };
        // As on the Spark Connect listener: a small response written in pieces is not held
        // back for the client's delayed acknowledgement of the previous one.
        if let Err(e) = stream.set_nodelay(true) {
            warn!("cannot disable Nagle's algorithm on an HTTP connection: {e}");
        }
        let server = Arc::clone(&server);
        let authenticator = authenticator.clone();
        let allowed_hosts = Arc::clone(&allowed_hosts);
        let clear_caches = clear_caches.clone();
        let stopping = shutdown.stopping.clone();
        tasks.spawn(async move {
            let service = service_fn(move |request: Request<Incoming>| {
                let server = Arc::clone(&server);
                let authenticator = authenticator.clone();
                let allowed_hosts = Arc::clone(&allowed_hosts);
                let clear_caches = clear_caches.clone();
                async move {
                    let response = if let Some(refused) =
                        refusal(&allowed_hosts, request.method(), request.headers())
                    {
                        refused
                    } else {
                        let plain = password(&request);
                        let endpoint = Routes {
                            server: &server,
                            contrast_link,
                            clear_caches: clear_caches.as_ref(),
                        };
                        match authenticator.as_deref() {
                            None => respond(endpoint, request).await,
                            Some(authenticator) => {
                                match authenticator.check(plain, Some(peer.ip())).await {
                                    Verdict::Admitted => respond(endpoint, request).await,
                                    Verdict::Refused => unauthorized(),
                                    Verdict::Throttled { seconds } => throttled(seconds),
                                }
                            }
                        }
                    };
                    Ok::<_, Infallible>(response)
                }
            });
            let serving = http1_builder().serve_connection(TokioIo::new(stream), service);
            tokio::pin!(serving);
            let served = tokio::select! {
                served = serving.as_mut() => served,
                () = stopping.cancelled() => {
                    serving.as_mut().graceful_shutdown();
                    serving.await
                }
            };
            if let Err(e) = served {
                warn!("HTTP connection failed: {e}");
            }
            drop(connection);
        });
    }
    drop(listener);
    // The connections finish their requests while the server lets executions run, and those
    // still open once it closes are dropped.
    tokio::select! {
        () = async { while tasks.join_next().await.is_some() {} } => {}
        () = shutdown.closing.cancelled() => tasks.abort_all(),
    }
    while tasks.join_next().await.is_some() {}
}

/// The password that `request` presents in `Authorization`.
fn password(request: &Request<Incoming>) -> Option<String> {
    let authorization = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    presented(authorization, None)
}

/// Refuses a request whose password is not checked, as too many have been tried, for `seconds`.
fn throttled(seconds: u64) -> Response<Full<Bytes>> {
    let mut response = json_response(
        StatusCode::TOO_MANY_REQUESTS,
        json!({
            "session": null,
            "error": too_many_attempts(seconds),
            "retry_after_ms": seconds * 1000,
        }),
    );
    response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from(seconds));
    response
}

/// Asks for the password, which browsers do with a dialog of their own.
fn unauthorized() -> Response<Full<Bytes>> {
    let mut response = error(StatusCode::UNAUTHORIZED, None, "a password is required");
    response.headers_mut().insert(
        WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"Lakeserve\", charset=\"UTF-8\""),
    );
    response
}

/// What the endpoint answers a request with.
#[derive(Clone, Copy)]
struct Routes<'a> {
    server: &'a SparkConnectServer,
    contrast_link: bool,
    clear_caches: Option<&'a ClearCaches>,
}

async fn respond(endpoint: Routes<'_>, request: Request<Incoming>) -> Response<Full<Bytes>> {
    match (
        request.method(),
        request.uri().path(),
        endpoint.clear_caches,
    ) {
        (&Method::GET, "/", _) => response(
            StatusCode::OK,
            "text/html; charset=utf-8",
            page(endpoint.contrast_link),
        ),
        (&Method::POST, "/v1/query", _) => query(endpoint.server, request).await,
        (&Method::POST, "/v1/caches/clear", Some(clear)) => {
            clear_caches(endpoint.server, clear, request.uri().query()).await
        }
        _ => response(StatusCode::NOT_FOUND, "text/plain", "not found\n"),
    }
}

/// How long `POST /v1/caches/clear` waits for the fetches in flight, unless it names a wait.
const CLEAR_WAIT: Duration = Duration::from_secs(10);
/// The longest wait that `POST /v1/caches/clear` may name.
const MAX_CLEAR_WAIT: Duration = Duration::from_secs(600);

/// Empties what the sessions of `server` share of catalogs and files, then the caches of the
/// server and its workers with `clear`, waiting for the fetches in flight as long as `query`'s
/// `wait_ms` says; then what each node removed, with status 200 if every node emptied its caches
/// and 502 if one did not. The catalogs go first, so that none loads a table's metadata again
/// from what the caches still hold.
async fn clear_caches(
    server: &SparkConnectServer,
    clear: &ClearCaches,
    query: Option<&str>,
) -> Response<Full<Bytes>> {
    let wait = match clear_wait(query) {
        Ok(wait) => wait,
        Err(message) => return error(StatusCode::BAD_REQUEST, None, &message),
    };
    let started = Instant::now();
    server.clear_session_caches();
    let nodes = clear(wait).await;
    let all = nodes.iter().all(|node| node.cleared.is_ok());
    let nodes = nodes
        .iter()
        .map(|node| match &node.cleared {
            Ok(cleared) => json!({
                "node": node.node,
                "block_cache_bytes": cleared.block_cache_bytes,
                "fetches_in_flight": cleared.fetches_in_flight,
                "memory_bytes": cleared.memory_bytes,
            }),
            Err(message) => json!({ "node": node.node, "error": message }),
        })
        .collect::<Vec<_>>();
    let status = match all {
        true => StatusCode::OK,
        false => StatusCode::BAD_GATEWAY,
    };
    json_response(
        status,
        json!({
            "nodes": nodes,
            "elapsed_ms": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        }),
    )
}

/// The wait for fetches in flight that the query string of `POST /v1/caches/clear` names as
/// `wait_ms`, else [`CLEAR_WAIT`].
fn clear_wait(query: Option<&str>) -> Result<Duration, String> {
    let mut wait = CLEAR_WAIT;
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|p| !p.is_empty())
    {
        match pair.split_once('=') {
            Some(("wait_ms", value)) => {
                let millis = value
                    .parse::<u64>()
                    .map_err(|_| format!("wait_ms must be a number of milliseconds: {value}"))?;
                wait = Duration::from_millis(millis);
                if wait > MAX_CLEAR_WAIT {
                    return Err(format!(
                        "wait_ms may be at most {}",
                        MAX_CLEAR_WAIT.as_millis()
                    ));
                }
            }
            _ => return Err(format!("unknown parameter: {pair}")),
        }
    }
    Ok(wait)
}

async fn query(server: &SparkConnectServer, request: Request<Incoming>) -> Response<Full<Bytes>> {
    let body = match Limited::new(request.into_body(), MAX_REQUEST_BYTES)
        .collect()
        .await
    {
        Ok(body) => body.to_bytes(),
        Err(e) if e.is::<LengthLimitError>() => {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                None,
                "the request is too large",
            );
        }
        Err(e) => return error(StatusCode::BAD_REQUEST, None, &e.to_string()),
    };
    let request: QueryRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                None,
                &format!("invalid request: {e}"),
            );
        }
    };
    let session = request
        .session
        .filter(|session| Uuid::parse_str(session).is_ok())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let deadline = request
        .max_wait_ms
        .map(|wait| Instant::now() + Duration::from_millis(wait));
    match run_sql(server, &session, request.sql, deadline).await {
        Ok(table) => json_response(
            StatusCode::OK,
            json!({
                "session": session,
                "columns": table.columns,
                "rows": table.rows,
                "truncated": table.truncated,
            }),
        ),
        Err(status) => failed(&status, &session),
    }
}

/// The response to a request that failed with `status`: 503 when the server is at capacity, with
/// how long to wait before a retry if the server names it, and 400 otherwise.
fn failed(status: &Status, session: &str) -> Response<Full<Bytes>> {
    let code = match status.code() {
        Code::Unavailable | Code::ResourceExhausted => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::BAD_REQUEST,
    };
    match status
        .get_details_retry_info()
        .and_then(|info| info.retry_delay)
    {
        // `Retry-After` takes whole seconds; the body has the delay in milliseconds.
        Some(delay) if code == StatusCode::SERVICE_UNAVAILABLE => {
            let mut response = json_response(
                code,
                json!({
                    "session": session,
                    "error": redact_storage_options(status.message()),
                    "retry_after_ms": delay.as_millis() as u64,
                }),
            );
            let seconds = delay.as_secs() + u64::from(delay.subsec_nanos() > 0);
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from(seconds.max(1)));
            response
        }
        _ if is_commit_state_unknown(status) => json_response(
            code,
            json!({
                "session": session,
                "error": redact_storage_options(status.message()),
                "commit_state_unknown": true,
            }),
        ),
        _ => error(code, Some(session), status.message()),
    }
}

/// Whether `status` reports a write that may have committed although it failed, which Spark
/// Connect sends as Iceberg's `CommitStateUnknownException`.
fn is_commit_state_unknown(status: &Status) -> bool {
    status
        .get_details_error_info()
        .is_some_and(|info| info.reason == crate::error::COMMIT_STATE_UNKNOWN_CLASS)
}

/// Runs `sql` in `session` in one execution: a query returns its rows, and a command runs to its
/// end before its result, so that reading only part of a result never stops a command.
async fn run_sql(
    server: &SparkConnectServer,
    session: &str,
    sql: String,
    deadline: Option<Instant>,
) -> Result<Table, Status> {
    let mut responses = server
        .execute_sql(session.to_string(), USER_ID.to_string(), sql, deadline)
        .await?;
    let mut table = Table::default();
    while let Some(response) = responses.next().await {
        let response = response?;
        if let Some(schema) = &response.schema {
            table.name_time_columns(schema);
        }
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
        table.append(&data)?;
        if table.truncated {
            break;
        }
    }
    Ok(table)
}

/// A result as JSON: its columns, and up to [`MAX_ROWS`] rows of values as text.
#[derive(Default)]
struct Table {
    columns: Vec<Value>,
    rows: Vec<Vec<Value>>,
    truncated: bool,
    /// The types of the TIME columns, by position, which the Arrow batches send in nanoseconds
    /// whatever their precision.
    time_types: Vec<Option<DataType>>,
}

impl Table {
    /// Notes the TIME columns of the result's `schema`, which name their type by precision.
    fn name_time_columns(&mut self, schema: &sc::DataType) {
        let Some(Kind::Struct(schema)) = &schema.kind else {
            return;
        };
        self.time_types = schema
            .fields
            .iter()
            .map(
                |field| match field.data_type.as_ref().and_then(|t| t.kind.as_ref()) {
                    // The Arrow types of the precisions that Lakeserve's TIME has: 0, 3 and 6.
                    Some(Kind::Time(time)) => Some(match time.precision {
                        Some(0) => DataType::Time32(TimeUnit::Second),
                        Some(3) => DataType::Time32(TimeUnit::Millisecond),
                        _ => DataType::Time64(TimeUnit::Microsecond),
                    }),
                    _ => None,
                },
            )
            .collect();
    }

    /// Adds the rows of `data`, an Arrow IPC stream, until the table holds [`MAX_ROWS`].
    fn append(&mut self, data: &[u8]) -> Result<(), Status> {
        let reader = StreamReader::try_new(Cursor::new(data), None).map_err(internal)?;
        if self.columns.is_empty() {
            self.columns = reader
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    let kind = match self.time_types.get(i) {
                        Some(Some(time)) => time.to_string(),
                        _ => field.data_type().to_string(),
                    };
                    json!({ "name": field.name(), "type": kind })
                })
                .collect();
        }
        for batch in reader {
            self.add(&batch.map_err(internal)?)?;
            if self.truncated {
                break;
            }
        }
        Ok(())
    }

    fn add(&mut self, batch: &RecordBatch) -> Result<(), Status> {
        let options = FormatOptions::default();
        let formatters = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        for row in 0..batch.num_rows() {
            if self.rows.len() == MAX_ROWS {
                self.truncated = true;
                return Ok(());
            }
            self.rows.push(
                batch
                    .columns()
                    .iter()
                    .zip(&formatters)
                    .map(|(column, formatter)| {
                        if column.is_null(row) {
                            Value::Null
                        } else {
                            Value::String(formatter.value(row).to_string())
                        }
                    })
                    .collect(),
            );
        }
        Ok(())
    }
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}

fn response(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body.into()));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

fn json_response(status: StatusCode, value: Value) -> Response<Full<Bytes>> {
    response(status, "application/json", value.to_string())
}

fn error(status: StatusCode, session: Option<&str>, message: &str) -> Response<Full<Bytes>> {
    // An error can quote the statement, and so the storage credentials a view gives.
    let message = redact_storage_options(message);
    json_response(status, json!({ "session": session, "error": message }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::error::DataFusionError;
    use lakeserve_common_datafusion::error::UnavailableError;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::error::SparkError;

    fn body(response: Response<Full<Bytes>>) -> Value {
        let bytes = futures::executor::block_on(response.into_body().collect())
            .unwrap()
            .to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn the_page_links_to_contrast_only_when_the_setting_allows() {
        let with = page(true);
        let without = page(false);
        assert!(with.contains("id=\"contrast\"") && with.contains("rel=\"noopener noreferrer\""));
        assert!(!without.contains("id=\"contrast\"") && !without.contains("calendly.com"));
        // Only the link goes: the header around it and the rest of the page stay.
        let line = with[..with.find("<a id=\"contrast\"").unwrap()]
            .rfind('\n')
            .unwrap()
            + 1;
        assert_eq!(&without[..line], &with[..line]);
        assert!(without.contains("<span id=\"host\"></span>\n</header>"));
        assert!(without.ends_with(&with[with.find("</header>").unwrap()..]));
    }

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        pairs
            .iter()
            .map(|&(name, value)| {
                (
                    HeaderName::from_static(name),
                    HeaderValue::from_static(value),
                )
            })
            .collect()
    }

    /// The status of the refusal of a request, or `None` when it goes on to the password.
    fn refused(
        allowed: &AllowedHosts,
        method: Method,
        pairs: &[(&'static str, &'static str)],
    ) -> Option<StatusCode> {
        refusal(allowed, &method, &headers(pairs)).map(|response| response.status())
    }

    #[test]
    fn hosts_that_a_rebinding_cannot_reach_are_allowed() {
        let none = AllowedHosts::default();
        for host in [
            "127.0.0.1",
            "127.0.0.1:15080",
            "10.1.2.3:80",
            "[::1]",
            "[::1]:15080",
            "[2001:db8::1]:15080",
            "localhost",
            "LocalHost:15080",
            "localhost.:15080",
            "127.0.0.1.",
        ] {
            assert!(none.admits(Some(host)), "{host}");
        }
        for host in [
            "evil.example",
            "evil.example:15080",
            "localhost.evil.example",
            "::1",
            "[::1",
            "[not-ip]:15080",
            "127.0.0.1:port",
            ":15080",
            "",
        ] {
            assert!(!none.admits(Some(host)), "{host}");
        }
        assert!(!none.admits(None));

        let allowed = AllowedHosts::new(["Lakeserve.Example.".to_string(), "db:15080".to_string()]);
        assert!(allowed.admits(Some("lakeserve.example:15080")));
        assert!(allowed.admits(Some("LAKESERVE.example.")));
        assert!(allowed.admits(Some("db")));
        assert!(!allowed.admits(Some("evil.example")));
        let any = AllowedHosts::new(["*".to_string()]);
        assert!(any.admits(Some("evil.example:15080")));
        assert!(any.admits(None));
    }

    #[test]
    fn allowed_hosts_are_names_or_addresses() {
        for (value, host) in [
            ("lakeserve.example.com", "lakeserve.example.com"),
            ("Lakeserve.Example.COM.", "lakeserve.example.com"),
            ("db:15080", "db"),
            ("lakeserve-0.lakeserve.svc", "lakeserve-0.lakeserve.svc"),
            ("lake_serve", "lake_serve"),
            ("xn--bcher-kva.example", "xn--bcher-kva.example"),
            ("10.1.2.3", "10.1.2.3"),
            ("[::1]:15080", "[::1]"),
            ("*", "*"),
        ] {
            assert_eq!(allowed_host(value).unwrap(), host, "{value}");
        }
        for value in [
            "http://lakeserve.example.com",
            "lakeserve.example.com/",
            "lakeserve.example.com:http",
            "*.example.com",
            "bücher.example",
            " lakeserve",
            "-lakeserve",
            "lakeserve..example",
            "::1",
            "",
        ] {
            let error = allowed_host(value).unwrap_err();
            assert!(
                error.starts_with(&format!("{value} is not a host name"))
                    && error.contains("lakeserve.example.com"),
                "{value}: {error}"
            );
        }
    }

    async fn ok(_: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
        Ok(response(StatusCode::OK, "text/plain", "done"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_does_not_send_its_headers_in_time_is_disconnected() {
        let (mut client, server) = tokio::io::duplex(4096);
        client
            .write_all(b"GET / HTTP/1.1\r\nhost: 127.0.0.1\r\n")
            .await
            .unwrap();
        let started = Instant::now();
        let served = http1_builder()
            .serve_connection(TokioIo::new(server), service_fn(ok))
            .await;
        assert!(served.is_err());
        assert!(started.elapsed() >= HEADER_READ_TIMEOUT);
    }

    /// A request that runs for longer than a client may take to send its headers, as a long query
    /// does, gets its response; the connection is closed once it has been idle that long after.
    #[tokio::test(start_paused = true)]
    async fn a_long_request_is_answered_and_an_idle_connection_closed() {
        let (mut client, server) = tokio::io::duplex(4096);
        let serving = tokio::spawn(http1_builder().serve_connection(
            TokioIo::new(server),
            service_fn(|request: Request<Incoming>| async move {
                tokio::time::sleep(HEADER_READ_TIMEOUT * 4).await;
                ok(request).await
            }),
        ));
        let started = Instant::now();
        client
            .write_all(b"GET / HTTP/1.1\r\nhost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let mut received = Vec::new();
        while !String::from_utf8_lossy(&received).ends_with("done") {
            let mut buffer = [0; 1024];
            let read = client.read(&mut buffer).await.unwrap();
            assert!(read > 0, "{}", String::from_utf8_lossy(&received));
            received.extend_from_slice(&buffer[..read]);
        }
        assert!(String::from_utf8_lossy(&received).starts_with("HTTP/1.1 200"));
        let answered = Instant::now();
        assert!(answered - started >= HEADER_READ_TIMEOUT * 4);
        let _ = serving.await.unwrap();
        assert!(answered.elapsed() >= HEADER_READ_TIMEOUT);
        assert_eq!(client.read(&mut [0; 16]).await.unwrap(), 0);
    }

    #[test]
    fn a_foreign_host_is_refused_before_the_password() {
        let none = AllowedHosts::default();
        let response = refusal(
            &none,
            &Method::GET,
            &headers(&[("host", "evil.example:15080")]),
        );
        let response = response.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(
            body(response)["error"]
                .as_str()
                .unwrap()
                .contains("--http-allowed-host")
        );
        assert_eq!(
            refused(&none, Method::POST, &[]),
            Some(StatusCode::FORBIDDEN)
        );
        // A DNS rebinding makes the attacker's page same-origin: only the host refuses it.
        assert_eq!(
            refused(
                &none,
                Method::POST,
                &[
                    ("host", "evil.example:15080"),
                    ("origin", "http://evil.example:15080"),
                    ("sec-fetch-site", "same-origin"),
                ],
            ),
            Some(StatusCode::FORBIDDEN)
        );
        // A second Host, which no browser sends, matches nothing.
        assert_eq!(
            refused(
                &none,
                Method::GET,
                &[("host", "127.0.0.1:15080"), ("host", "evil.example")],
            ),
            Some(StatusCode::FORBIDDEN)
        );
    }

    #[test]
    fn a_post_from_another_site_is_refused() {
        let none = AllowedHosts::default();
        let host = ("host", "127.0.0.1:15080");
        for pairs in [
            // A form posted as text/plain from another site, where Fetch Metadata is not sent.
            [
                host,
                ("origin", "https://evil.example"),
                ("content-type", "text/plain"),
            ],
            // A no-cors fetch or a beacon.
            [
                host,
                ("sec-fetch-site", "cross-site"),
                ("origin", "https://evil.example"),
            ],
            // The same site on another port.
            [
                host,
                ("sec-fetch-site", "same-site"),
                ("origin", "http://127.0.0.1:8080"),
            ],
            [host, ("origin", "http://127.0.0.1:8080"), ("accept", "*/*")],
            [host, ("origin", "null"), ("accept", "*/*")],
            [host, ("origin", "http://127.0.0.1"), ("accept", "*/*")],
            [
                host,
                ("origin", "http://127.0.0.1:15080/"),
                ("accept", "*/*"),
            ],
            [
                host,
                ("origin", "file://127.0.0.1:15080"),
                ("accept", "*/*"),
            ],
            [
                host,
                ("origin", "http://127.0.0.1:15080"),
                ("origin", "https://evil.example"),
            ],
        ] {
            assert_eq!(
                refused(&none, Method::POST, &pairs),
                Some(StatusCode::FORBIDDEN),
                "{pairs:?}"
            );
        }
    }

    #[test]
    fn requests_from_the_page_and_from_other_clients_go_on() {
        let none = AllowedHosts::default();
        let host = ("host", "127.0.0.1:15080");
        // curl, `lakeserve client` and other clients that are not browsers send neither header.
        assert_eq!(refused(&none, Method::POST, &[host]), None);
        // The web UI's own request.
        assert_eq!(
            refused(
                &none,
                Method::POST,
                &[
                    host,
                    ("origin", "http://127.0.0.1:15080"),
                    ("sec-fetch-site", "same-origin")
                ],
            ),
            None
        );
        assert_eq!(
            refused(
                &none,
                Method::POST,
                &[("host", "[::1]:15080"), ("origin", "http://[::1]:15080")]
            ),
            None
        );
        // The page, opened from the address bar or from a link on another site.
        assert_eq!(
            refused(&none, Method::GET, &[host, ("sec-fetch-site", "none")]),
            None
        );
        assert_eq!(
            refused(
                &none,
                Method::GET,
                &[
                    host,
                    ("sec-fetch-site", "cross-site"),
                    ("origin", "https://evil.example")
                ],
            ),
            None
        );
        // A CORS preflight goes on to the 404 of an unknown path.
        assert_eq!(
            refused(
                &none,
                Method::OPTIONS,
                &[
                    host,
                    ("origin", "https://evil.example"),
                    ("sec-fetch-site", "cross-site")
                ],
            ),
            None
        );
    }

    #[test]
    fn a_refusal_says_when_to_retry() {
        let refused = DataFusionError::External(Box::new(UnavailableError::with_retry_after(
            "the server is at capacity",
            Duration::from_millis(1500),
        )));
        let response = failed(&Status::from(SparkError::DataFusionError(refused)), "s");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[RETRY_AFTER], "2");
        let json = body(response);
        assert_eq!(json["retry_after_ms"], 1500);
        assert_eq!(json["session"], "s");
        // One that names no delay, and any other failure, say nothing of retrying.
        let busy = DataFusionError::External(Box::new(UnavailableError::new("busy")));
        let response = failed(&Status::from(SparkError::DataFusionError(busy)), "s");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().get(RETRY_AFTER).is_none());
        let response = failed(&Status::invalid_argument("bad"), "s");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(body(response).get("retry_after_ms").is_none());
    }

    #[test]
    fn a_write_that_may_have_committed_says_so() {
        let unknown = DataFusionError::External(Box::new(
            lakeserve_common_datafusion::error::CommitStateUnknownError(
                "the catalog did not answer".to_string(),
            ),
        ));
        let response = failed(&Status::from(SparkError::DataFusionError(unknown)), "s");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let json = body(response);
        assert_eq!(json["commit_state_unknown"], true);
        assert!(
            json["error"]
                .as_str()
                .unwrap()
                .contains("the catalog did not answer")
        );
        let response = failed(&Status::invalid_argument("bad"), "s");
        assert!(body(response).get("commit_state_unknown").is_none());
    }
}
