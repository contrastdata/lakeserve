use std::convert::Infallible;
use std::future::Future;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use datafusion::common::Result;
use futures::future::BoxFuture;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::{AppConfig, GRPC_MAX_MESSAGE_LENGTH_DEFAULT, ResponseCompression};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_maintenance_service::MaintenanceService;
use lakeserve_session::runtime::ServerResources;
use lakeserve_session::session_factory::SessionJobRunnerFactory;
use lakeserve_session::session_manager::SessionManager;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tonic::body::Body;
use tonic::codec::CompressionEncoding;
use tonic::codegen::Service;
use tonic::codegen::http::{Request, Response};
use tonic::server::NamedService;
use tonic::transport::server::TcpConnectInfo;

use crate::auth::{Authenticator, Password, Verdict, presented, too_many_attempts};
use crate::grpc::{ServerBuilder, ServerBuilderOptions};
use crate::http::{HttpEndpoint, serve_http};
use crate::insert::AsyncInserts;
use crate::query_events::QueryCounters;
use crate::server::SparkConnectServer;
use crate::session::SparkSession;
use crate::session_manager::create_spark_session_manager;
use crate::spark::connect::spark_connect_service_server::SparkConnectServiceServer;

/// Admits a request to execute a plan before the server parses it: waits for room for it, until
/// the request's deadline at the latest, or refuses it with an `UnavailableError`. The request's
/// execution holds what it returns until it ends.
pub type AdmissionControl = Arc<
    dyn Fn(Option<tokio::time::Instant>) -> BoxFuture<'static, Result<Box<dyn Send + Sync>>>
        + Send
        + Sync,
>;

/// What the server's sessions and requests share with the rest of the process.
pub struct ServerServices {
    pub runtime: RuntimeHandle,
    pub resources: ServerResources,
    /// Creates the job runner of each session.
    pub job_runners: Box<dyn SessionJobRunnerFactory>,
    pub admission: AdmissionControl,
    pub queries: Arc<QueryCounters>,
    /// The password clients must present, if any.
    pub password: Option<Password>,
    /// The buffer of the inserts that the server commits together, if it buffers them.
    pub inserts: Option<Arc<AsyncInserts>>,
    /// Where the server puts its table maintenance once it starts it, which it does when
    /// `maintenance.enabled` is set, for the metrics.
    pub maintenance: Arc<OnceLock<Arc<MaintenanceService>>>,
}

/// An endpoint served beside Spark Connect, such as the PostgreSQL endpoint: given the server
/// that runs its statements, the password's authenticator if there is one, and what tells it that
/// the server stops, it serves until it fails, or until it has closed its connections as
/// [`EndpointShutdown`] tells it to.
pub type Endpoint = Box<
    dyn FnOnce(
            Arc<SparkConnectServer>,
            Option<Arc<Authenticator>>,
            EndpointShutdown,
        ) -> BoxFuture<'static, ()>
        + Send,
>;

/// How a stopping server tells its endpoints to stop, in two steps.
#[derive(Clone, Debug, Default)]
pub struct EndpointShutdown {
    /// Cancelled when the server is told to stop: an endpoint takes no more connections, and
    /// lets those it has run their statements for the server's grace period
    /// (`spark.shutdown_grace_secs`).
    pub stopping: CancellationToken,
    /// Cancelled once the executions have ended or the grace period is over and they were
    /// interrupted: an endpoint closes its connections, and returns.
    pub closing: CancellationToken,
}

/// Serves Spark Connect on `listener`, and HTTP on `http` if given, until `signal` completes.
pub async fn serve<F>(
    listener: TcpListener,
    http: Option<HttpEndpoint>,
    signal: F,
    config: Arc<AppConfig>,
    services: ServerServices,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: Future<Output = ()>,
{
    serve_with(listener, http, vec![], signal, config, services).await
}

/// Serves Spark Connect on `listener`, HTTP on `http` if given, and each of `endpoints`, with the
/// same sessions, admission and password, until `signal` completes.
pub async fn serve_with<F>(
    listener: TcpListener,
    http: Option<HttpEndpoint>,
    endpoints: Vec<Endpoint>,
    signal: F,
    config: Arc<AppConfig>,
    services: ServerServices,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: Future<Output = ()>,
{
    let ServerServices {
        runtime,
        resources,
        job_runners,
        admission,
        queries,
        password,
        inserts,
        maintenance: maintenance_slot,
    } = services;
    // Both endpoints share one authenticator, so that they share its accepted password and its
    // count of attempts.
    let authenticator = password.map(Authenticator::new).transpose()?.map(Arc::new);
    let grace = Duration::from_secs(config.spark.shutdown_grace_secs);
    let shutdown = EndpointShutdown::default();
    let mut system = ActorSystem::new();
    let session_manager = create_spark_session_manager(
        Arc::clone(&config),
        runtime,
        resources,
        job_runners,
        inserts.clone(),
        &mut system,
    )?;
    let server = Arc::new(SparkConnectServer::new(
        session_manager.clone(),
        admission,
        queries,
    ));
    let maintenance = crate::maintenance::start(
        &config,
        session_manager.clone(),
        Arc::clone(server.file_counts()),
    );
    // Told to stop, the server takes no more inserted rows, and commits those it buffers: the
    // statements waiting for them are answered within the grace period.
    let inserts_stopped = inserts.map(|inserts| {
        inserts.start(
            session_manager.clone(),
            Arc::clone(server.file_counts()),
            maintenance.as_ref().map(Arc::downgrade).unwrap_or_default(),
        );
        let stopping = shutdown.stopping.clone();
        tokio::spawn(async move {
            stopping.cancelled().await;
            inserts.close().await;
        })
    });
    // Table maintenance works through a session of the server's own, and stops with the
    // server's signal, its running actions getting their grace from then.
    let maintenance_stopped = maintenance.clone().map(|service| {
        server.set_maintenance(Arc::clone(&service));
        let _ = maintenance_slot.set(Arc::clone(&service));
        let stopping = shutdown.stopping.clone();
        tokio::spawn(async move {
            stopping.cancelled().await;
            service.shutdown().await;
        })
    });
    // The executions that run while the server stops, whatever endpoint started them.
    let executions = server.executions().clone();
    // Told to stop, the HTTP endpoint closes its listener; the requests it is serving go on, and
    // its connections close as the other endpoints' do.
    let http = http.map(|endpoint| {
        let server = Arc::clone(&server);
        let authenticator = authenticator.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(serve_http(endpoint, server, authenticator, shutdown))
    });
    let mut endpoints = endpoints
        .into_iter()
        .map(|endpoint| {
            tokio::spawn(endpoint(
                Arc::clone(&server),
                authenticator.clone(),
                shutdown.clone(),
            ))
        })
        .chain(http)
        .collect::<Vec<_>>();
    let result = {
        let service = SparkConnectServiceServer::from_arc(server)
            // The original Spark Connect server seems to have configuration for inbound (decoding) message size only.
            // .max_encoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
            .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Zstd);
        let service = ResponseEncoding {
            inner: service,
            compression: config.spark.response_compression,
        };
        let descriptors = Some(crate::spark::connect::FILE_DESCRIPTOR_SET);
        // gRPC health stays open to load balancers; reflection, which lists the services to any
        // client, is served only by a server without a password.
        let builder = ServerBuilder::new(ServerBuilderOptions {
            reflection: authenticator.is_none(),
            ..Default::default()
        });
        let builder = match authenticator {
            Some(authenticator) => {
                let service = Authenticated {
                    inner: service,
                    authenticator,
                };
                builder.add_service(service, descriptors).await
            }
            None => builder.add_service(service, descriptors).await,
        };
        let stopping = shutdown.stopping.clone();
        let signal = {
            let stopping = stopping.clone();
            async move {
                signal.await;
                stopping.cancel();
            }
        };
        let serving = builder.serve(listener, signal);
        tokio::pin!(serving);
        // Told to stop, the server takes no more connections on any endpoint and lets running
        // executions go on for its grace period: those of Spark Connect calls, which the gRPC
        // server waits for, and those of the other endpoints, which `executions` counts.
        let deadline = async {
            stopping.cancelled().await;
            tokio::time::sleep(grace).await;
        };
        tokio::pin!(deadline);
        let mut served = None;
        loop {
            tokio::select! {
                result = &mut serving, if served.is_none() => {
                    let failed = result.is_err();
                    served = Some(result);
                    stopping.cancel();
                    executions.close();
                    if failed {
                        break;
                    }
                }
                () = executions.wait(), if served.is_some() => break,
                () = &mut deadline => break,
            }
        }
        // What still runs then, and what runs on without its client, is interrupted, so that
        // failed writes clean up before the process exits.
        let interrupted = interrupt_executions(&session_manager).await;
        if interrupted > 0 {
            log::info!("interrupted {interrupted} executions as the server stops");
        }
        let result = match served {
            Some(result) => result,
            // Their clients are told, and their connections close.
            None => tokio::time::timeout(CONNECTIONS_CLOSE_WAIT, serving)
                .await
                .unwrap_or(Ok(())),
        };
        result.map_err(|e| std::io::Error::other(e.to_string()))
    };
    // The other endpoints close their connections, and are waited for.
    shutdown.closing.cancel();
    let joined = tokio::time::timeout(
        CONNECTIONS_CLOSE_WAIT,
        futures::future::join_all(endpoints.iter_mut()),
    )
    .await;
    if joined.is_err() {
        for endpoint in &endpoints {
            endpoint.abort();
        }
        futures::future::join_all(endpoints).await;
    }
    // Join the task that started draining at the signal. A second close can
    // finish before that task even runs, leaving it holding the buffer and
    // sessions after the server has returned.
    let flushed = match inserts_stopped {
        Some(stopped) => stopped.await,
        None => Ok(()),
    };
    if let Some(stopped) = maintenance_stopped {
        let _ = stopped.await;
    }
    session_manager.shutdown().await?;
    system.join().await;
    flushed?;
    result.map_err(Into::into)
}

/// A gRPC service that compresses its responses only for the clients that `compression` names.
///
/// The gRPC library compresses a call's responses if the call says that it accepts that, as gRPC
/// clients do whatever the network, and does so message by message on one thread.
#[derive(Clone)]
struct ResponseEncoding<S> {
    inner: S,
    compression: ResponseCompression,
}

impl<S: NamedService> NamedService for ResponseEncoding<S> {
    const NAME: &'static str = S::NAME;
}

impl<S: Service<Request<Body>>> Service<Request<Body>> for ResponseEncoding<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        let compresses = match self.compression {
            ResponseCompression::Always => true,
            ResponseCompression::Never => false,
            ResponseCompression::Auto => !is_near(&request),
        };
        if !compresses {
            request.headers_mut().remove("grpc-accept-encoding");
        }
        self.inner.call(request)
    }
}

/// Whether the client that sent `request` is on this machine or a private network, which takes
/// bytes faster than one thread compresses them. The address of a proxy says nothing of its
/// clients.
fn is_near(request: &Request<Body>) -> bool {
    let forwarded = ["forwarded", "x-forwarded-for"]
        .iter()
        .any(|header| request.headers().contains_key(*header));
    !forwarded && source(request).is_some_and(is_near_address)
}

fn is_near_address(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(address) => {
            address.is_loopback() || address.is_private() || address.is_link_local()
        }
        IpAddr::V6(address) => {
            address.is_loopback() || address.is_unique_local() || address.is_unicast_link_local()
        }
    }
}

/// The address that `request` came from.
fn source(request: &Request<Body>) -> Option<IpAddr> {
    let connection = request.extensions().get::<TcpConnectInfo>()?;
    Some(connection.remote_addr()?.ip())
}

/// A gRPC service for clients that present the password, which is checked before the request's
/// body is read: a call without it fails with `UNAUTHENTICATED`, and one whose password is not
/// checked, as too many have been tried, with `UNAVAILABLE`, which Spark Connect clients retry
/// with backoff.
#[derive(Clone)]
struct Authenticated<S> {
    inner: S,
    authenticator: Arc<Authenticator>,
}

impl<S: NamedService> NamedService for Authenticated<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<Request<Body>> for Authenticated<S>
where
    S: Service<Request<Body>, Response = Response<Body>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        // The service that was polled ready serves this request, and a clone the next one.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let authenticator = Arc::clone(&self.authenticator);
        let plain = {
            let headers = request.headers();
            let entry = |key: &str| headers.get(key).and_then(|value| value.to_str().ok());
            presented(entry("authorization"), entry("password"))
        };
        let source = source(&request);
        Box::pin(async move {
            match authenticator.check(plain, source).await {
                Verdict::Admitted => inner.call(request).await,
                Verdict::Refused => Ok(Status::unauthenticated(
                    "a password is required: connect with sc://host:port/;password=...",
                )
                .into_http()),
                Verdict::Throttled { seconds } => {
                    Ok(Status::unavailable(too_many_attempts(seconds)).into_http())
                }
            }
        })
    }
}

/// How long a stopping server waits for the connections of interrupted executions to close.
const CONNECTIONS_CLOSE_WAIT: Duration = Duration::from_secs(2);

/// How long a stopping server waits for an execution to stop once interrupted.
const INTERRUPT_WAIT: Duration = Duration::from_secs(5);

/// Interrupts the executions of every running session that have not ended; returns how many.
async fn interrupt_executions(sessions: &SessionManager) -> usize {
    let contexts = match sessions.running_contexts() {
        Ok(contexts) => contexts,
        Err(error) => {
            log::warn!("cannot interrupt the executions of a stopping server: {error}");
            return 0;
        }
    };
    let executors = contexts
        .iter()
        .filter_map(|context| context.extension::<SparkSession>().ok())
        .filter_map(|spark| spark.executors().ok())
        .flatten()
        .collect::<Vec<_>>();
    let interrupts = executors.iter().map(|executor| async move {
        let interrupted = tokio::time::timeout(INTERRUPT_WAIT, executor.interrupt()).await;
        matches!(interrupted, Ok(Ok(true)))
    });
    futures::future::join_all(interrupts)
        .await
        .into_iter()
        .filter(|interrupted| *interrupted)
        .count()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::future::{Ready, ready};
    use std::net::SocketAddr;

    use super::*;

    /// Answers whether the request still accepts compressed responses.
    #[derive(Clone)]
    struct Accepts;

    impl Service<Request<Body>> for Accepts {
        type Response = bool;
        type Error = Infallible;
        type Future = Ready<Result<bool, Infallible>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            ready(Ok(request.headers().contains_key("grpc-accept-encoding")))
        }
    }

    async fn compresses(
        compression: ResponseCompression,
        client: Option<&str>,
        header: Option<&'static str>,
    ) -> bool {
        let mut request = Request::new(Body::empty());
        let headers = request.headers_mut();
        headers.insert("grpc-accept-encoding", "gzip".parse().unwrap());
        if let Some(header) = header {
            headers.insert(header, "for=10.0.0.1".parse().unwrap());
        }
        if let Some(client) = client {
            request.extensions_mut().insert(TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(SocketAddr::new(client.parse().unwrap(), 50051)),
            });
        }
        let inner = Accepts;
        let mut service = ResponseEncoding { inner, compression };
        service.call(request).await.unwrap()
    }

    #[tokio::test]
    async fn responses_are_compressed_for_distant_clients() {
        use ResponseCompression::{Always, Auto, Never};

        for near in [
            "127.0.0.1",
            "::1",
            "::ffff:127.0.0.1",
            "10.1.2.3",
            "172.16.0.9",
            "192.168.1.5",
            "::ffff:10.1.2.3",
            "169.254.0.7",
            "fd00::12",
            "fe80::1",
        ] {
            assert!(!compresses(Auto, Some(near), None).await, "{near}");
            assert!(compresses(Always, Some(near), None).await, "{near}");
            // A proxy near the server, which can serve clients anywhere.
            for header in ["forwarded", "x-forwarded-for"] {
                assert!(compresses(Auto, Some(near), Some(header)).await, "{near}");
            }
        }
        for distant in ["8.8.8.8", "172.32.0.1", "::ffff:8.8.8.8", "2001:db8::1"] {
            assert!(compresses(Auto, Some(distant), None).await, "{distant}");
            assert!(!compresses(Never, Some(distant), None).await, "{distant}");
        }
        assert!(compresses(Auto, None, None).await);
    }
}
