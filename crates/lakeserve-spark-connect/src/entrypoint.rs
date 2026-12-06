use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use datafusion::common::Result;
use futures::future::BoxFuture;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::{AppConfig, GRPC_MAX_MESSAGE_LENGTH_DEFAULT};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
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
use crate::ingest::{IngestHooks, IngestService};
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
    /// Where table maintenance is found once the server has started it, which it does when
    /// `maintenance.enabled` is set.
    pub maintenance: crate::maintenance::MaintenanceHooks,
    pub admission: AdmissionControl,
    pub queries: Arc<QueryCounters>,
    /// The password clients must present, if any.
    pub password: Option<Password>,
    /// What buffered ingest takes from the rest of the server, when `ingest.enabled` is set.
    pub ingest: IngestHooks,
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
        maintenance,
        admission,
        queries,
        password,
        ingest,
    } = services;
    // Both endpoints share one authenticator, so that they share its accepted password and its
    // count of attempts.
    let authenticator = password.map(Authenticator::new).transpose()?.map(Arc::new);
    // What table maintenance takes from the configuration and the resources, which the
    // sessions are given whole.
    let settings = Arc::clone(&config);
    let commit_observers = Arc::clone(&resources.commit_observers);
    let grace = Duration::from_secs(config.spark.shutdown_grace_secs);
    let shutdown = EndpointShutdown::default();
    let mut system = ActorSystem::new();
    let session_manager = create_spark_session_manager(
        Arc::clone(&config),
        runtime,
        resources,
        job_runners,
        &mut system,
    )?;
    let server = Arc::new(SparkConnectServer::new(
        session_manager.clone(),
        admission,
        queries,
    ));
    // Ingest starts before the endpoints: the rows that the journals hold from an earlier run
    // are published whether or not a client comes.
    let ingest = if config.ingest.enabled {
        Some(IngestService::start(&config.ingest, session_manager.clone(), ingest).await?)
    } else {
        None
    };
    // The executions that run while the server stops, whatever endpoint started them.
    let executions = server.executions().clone();
    // Told to stop, the HTTP endpoint closes its listener; the requests it is serving go on, and
    // its connections close as the other endpoints' do.
    let http = http.map(|endpoint| {
        let server = Arc::clone(&server);
        let authenticator = authenticator.clone();
        let ingest = ingest.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(serve_http(
            endpoint,
            server,
            authenticator,
            ingest,
            shutdown,
        ))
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
    // Table maintenance works through the sessions, and the HTTP endpoint finds it in the
    // server.
    let maintenance = if settings.maintenance.enabled {
        let service = crate::maintenance::MaintenanceService::start(
            &settings.maintenance,
            &settings.catalog,
            session_manager.clone(),
            &commit_observers,
            &maintenance,
        )?;
        server.set_maintenance(Arc::clone(&service));
        Some(service)
    } else {
        None
    };
    let stopping = shutdown.stopping.clone();
    // A running maintenance action gets its grace from the moment the server is told to stop,
    // beside the sessions' grace, so that the two waits do not add up.
    let maintenance_stopped = {
        let stopping = stopping.clone();
        let maintenance = maintenance.clone();
        async move {
            stopping.cancelled().await;
            if let Some(maintenance) = maintenance {
                maintenance.shutdown().await;
            }
        }
    };
    let serving = Box::pin(async {
        let service = SparkConnectServiceServer::from_arc(server)
            // The original Spark Connect server seems to have configuration for inbound (decoding) message size only.
            // .max_encoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
            .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Zstd);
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
        stopping.cancel();
        result.map_err(|e| std::io::Error::other(e.to_string()))
    });
    let (result, ()) = tokio::join!(serving, maintenance_stopped);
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
    // What the journals hold is published while the sessions still run.
    if let Some(ingest) = ingest {
        ingest.shutdown().await;
    }
    session_manager.shutdown().await?;
    system.join().await;
    result.map_err(Into::into)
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
        let source = request
            .extensions()
            .get::<TcpConnectInfo>()
            .and_then(TcpConnectInfo::remote_addr)
            .map(|address| address.ip());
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
