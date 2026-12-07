//! The worker role: registers with the coordinators and runs the tasks they send.

mod routing;
mod stage;
pub(crate) use stage::SharedBinding;
mod task;

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion::common::DataFusionError;
use datafusion::execution::{SessionState, TaskContext};
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::ProcessResources;
use lakeserve_execution::memory_pool::query_memory;
use lakeserve_memory::Tracked;
use lakeserve_mesh::proto::{
    ClearCaches, EndQuery, ErrorMessage, RuntimeFilterPart, ShuffleRead, StartTask, WarmFiles,
};
use lakeserve_mesh::{
    Connection, ControlFrame, FrameKind, MeshCompression, MeshError, MeshResult, Mux, Registration,
    Secret, WorkerInfo, accept_connections, bind_listener, register,
};
use lakeserve_storage::BlockCache;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

use self::task::run_task;
use crate::caches::{ClearNodeCaches, clear_caches};
use crate::error::fail_stream;
use crate::fingerprint::build_fingerprint;
use crate::ipc::BatchEncoder;
use crate::load::WorkerLoad;
use crate::peers::Peers;
use crate::runtime_filter::RuntimeFilterRegistry;
use crate::shared_build::SharedBuildStore;
use crate::shuffle::{ExchangeKey, ExchangeRegistry};
use crate::warm::warm;

/// How long a worker waits before it registers again with a coordinator it lost or cannot reach.
const REGISTER_RETRY_DELAY: Duration = Duration::from_secs(1);

pub struct WorkerOptions {
    /// The worker's name, unique in the cluster.
    pub id: String,
    /// The mesh addresses of the coordinators, each of which the worker serves.
    pub coordinators: Vec<String>,
    pub secret: Secret,
    /// Where other workers connect to read the exchanges this worker writes. With an unspecified
    /// IP, the worker listens on every interface and is reached at its address towards the
    /// first coordinator.
    pub mesh_address: SocketAddr,
    pub compression: MeshCompression,
    /// The connections the worker keeps to each other worker.
    pub connections_per_peer: usize,
    /// The runtime of the mesh's connections.
    pub mesh: Handle,
    /// Where the tasks of background queries run, at a lower priority than the others.
    pub background: Handle,
    /// Empties the worker's caches when a coordinator asks; without it, the worker answers that
    /// it cannot.
    pub clear_caches: Option<ClearNodeCaches>,
}

struct Worker {
    state: Arc<SessionState>,
    exchanges: Arc<ExchangeRegistry>,
    runtime_filters: Arc<RuntimeFilterRegistry>,
    peers: Arc<Peers>,
    encoder: BatchEncoder,
    background: Handle,
    /// The queries with a task or stage running here.
    queries: Mutex<HashMap<String, RunningQuery>>,
    /// The cores tasks run on.
    cores: usize,
    /// The rows of the build sides that coordinators sent beside the tasks of their queries.
    shared_builds: SharedBuildStore,
    active: Arc<WorkerLoad>,
    shared: bool,
    clear_caches: Option<ClearNodeCaches>,
}

/// A query on this worker.
struct RunningQuery {
    context: Weak<TaskContext>,
    /// Cancelled when the coordinator ends the query.
    ended: CancellationToken,
}

/// Serves the coordinators, registering again whenever a connection is lost; returns only if
/// the worker cannot start.
pub async fn run_worker(state: SessionState, options: WorkerOptions) -> MeshResult<()> {
    run_worker_until(state, options, std::future::pending()).await
}

/// Serves the coordinators as [`run_worker`] does until `stop` completes; then ends every query
/// running here, as their coordinators would, so that their failed writes clean up, and returns.
#[expect(clippy::disallowed_methods, reason = "a worker reports its own cores")]
pub async fn run_worker_until(
    state: SessionState,
    options: WorkerOptions,
    stop: impl Future<Output = ()>,
) -> MeshResult<()> {
    let listener = bind_listener(options.mesh_address, &options.mesh).await?;
    let host = match options.mesh_address.ip() {
        ip if ip.is_unspecified() => {
            let towards = &options.coordinators[0];
            local_ip_towards(towards).ok_or_else(|| {
                MeshError::Io(std::io::Error::other(format!(
                    "cannot find this host's address towards {towards}"
                )))
            })?
        }
        ip => ip,
    };
    // What this worker has, as planning on its coordinators sees it.
    // scope: a worker describes the process it runs in.
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let resources = ProcessResources {
        disk_cache_bytes: state
            .config()
            .get_extension::<BlockCache>()
            .and_then(|cache| cache.disk_capacity()),
        coordinators: options.coordinators.len().max(1) as u32,
        ..ProcessResources::of_runtime(state.runtime_env(), cores)
    };
    let info = WorkerInfo {
        id: options.id,
        address: SocketAddr::new(host, listener.local_addr()?.port()).to_string(),
        cores: resources.cores as u32,
        build_fingerprint: build_fingerprint(),
        coordinators: resources.coordinators,
        memory_limit: resources.query_memory,
        spill_bytes: resources.spill_bytes,
        disk_cache_bytes: resources.disk_cache_bytes,
    };
    log::info!("peers reach this worker at {}", info.address);
    let exchanges = Arc::new(ExchangeRegistry::default());
    let runtime_filters = Arc::new(RuntimeFilterRegistry::default());
    // On the mesh runtime, peers' connections live on while tasks hold this runtime's threads.
    options.mesh.spawn(serve_peers(
        listener,
        options.secret.clone(),
        options.mesh.clone(),
        Arc::clone(&exchanges),
        Arc::clone(&runtime_filters),
    ));
    let worker = Arc::new(Worker {
        state: Arc::new(state),
        exchanges,
        runtime_filters,
        peers: Arc::new(
            Peers::new(options.secret.clone(), options.mesh.clone())
                .with_connections_per_peer(options.connections_per_peer),
        ),
        encoder: BatchEncoder::new(options.compression),
        background: options.background,
        queries: Mutex::default(),
        cores: info.cores as usize,
        shared_builds: SharedBuildStore::default(),
        active: Arc::default(),
        shared: info.coordinators > 1,
        clear_caches: options.clear_caches,
    });
    // Coordinators share nothing but their workers: each places the work of its own queries.
    let coordinators = options.coordinators.iter().map(|coordinator| {
        serve_coordinator(
            coordinator,
            &options.secret,
            info.clone(),
            &options.mesh,
            &worker,
        )
    });
    tokio::select! {
        _ = futures::future::join_all(coordinators) => {}
        () = stop => worker.end_all_queries(),
    }
    Ok(())
}

/// The address of this host on the route to `remote`, found without sending anything.
fn local_ip_towards(remote: &str) -> Option<IpAddr> {
    let remote = remote.to_socket_addrs().ok()?.next()?;
    let unspecified: IpAddr = if remote.is_ipv4() {
        Ipv4Addr::UNSPECIFIED.into()
    } else {
        Ipv6Addr::UNSPECIFIED.into()
    };
    let socket = UdpSocket::bind(SocketAddr::new(unspecified, 0)).ok()?;
    socket.connect(remote).ok()?;
    Some(socket.local_addr().ok()?.ip())
}

/// Serves one coordinator, registering again whenever the connection is lost.
async fn serve_coordinator(
    coordinator: &str,
    secret: &Secret,
    info: WorkerInfo,
    mesh: &Handle,
    worker: &Arc<Worker>,
) {
    loop {
        match register(coordinator, secret, info.clone(), mesh).await {
            Ok(registration) => {
                log::info!(
                    "worker {} at {} registered with the coordinator at {coordinator} (membership version {})",
                    info.id,
                    info.address,
                    registration.membership_version
                );
                let mux = registration.mux.clone();
                let reporter = Arc::clone(worker);
                let address = coordinator.to_owned();
                let feedback = tokio_util::task::AbortOnDropHandle::new(
                    mesh.spawn(async move { routing::report(&reporter, &address, &mux).await }),
                );
                tokio::select! {
                    () = serve(registration, worker, coordinator) => {}
                    _ = feedback => {}
                }
                log::warn!("lost the coordinator at {coordinator}");
                // Its queries end with it here: none will end them.
                worker.shared_builds.end_coordinator(coordinator);
            }
            Err(e) => log::warn!("cannot register with the coordinator at {coordinator}: {e}"),
        }
        tokio::time::sleep(REGISTER_RETRY_DELAY).await;
    }
}

/// Accepts the connections of other workers, which read the exchanges this worker writes and send
/// runtime filters to its writers.
async fn serve_peers(
    listener: TcpListener,
    secret: Secret,
    mesh: Handle,
    exchanges: Arc<ExchangeRegistry>,
    runtime_filters: Arc<RuntimeFilterRegistry>,
) {
    let serve = move |connection: MeshResult<Connection>, peer: SocketAddr| {
        let (exchanges, runtime_filters) = (Arc::clone(&exchanges), Arc::clone(&runtime_filters));
        async move {
            match connection {
                Ok(connection) => serve_peer(connection, peer, &exchanges, &runtime_filters).await,
                Err(e) => log::warn!("refused a peer connection from {peer}: {e}"),
            }
        }
    };
    accept_connections(listener, secret, mesh, serve).await;
}

async fn serve_peer(
    connection: Connection,
    peer: SocketAddr,
    exchanges: &ExchangeRegistry,
    runtime_filters: &RuntimeFilterRegistry,
) {
    let (_mux, mut control) = Mux::new(connection);
    // Never wait in this loop: the connection's router, and every stream on it, waits for it.
    while let Some(ControlFrame { frame, stream }) = control.recv().await {
        match (frame.kind, stream) {
            (FrameKind::RuntimeFilter, _) => {
                let delivered = frame
                    .decode_message::<RuntimeFilterPart>()
                    .map_err(|e| e.to_string())
                    .and_then(|part| runtime_filters.deliver(&part).map_err(|e| e.to_string()));
                if let Err(e) = delivered {
                    log::warn!("ignoring a runtime filter from {peer}: {e}");
                }
            }
            (FrameKind::ShuffleRead, Some(stream)) => match frame.decode_message::<ShuffleRead>() {
                Ok(read) => exchanges.attach(
                    ExchangeKey {
                        query: read.query_id,
                        attempt: read.attempt,
                        exchange: read.exchange,
                    },
                    read.partition_count as usize,
                    read.partition as usize,
                    stream,
                ),
                Err(e) => {
                    tokio::spawn(stream.fail(ErrorMessage {
                        message: e.to_string(),
                        ..Default::default()
                    }));
                }
            },
            _ => {}
        }
    }
}

async fn serve(mut registration: Registration, worker: &Arc<Worker>, coordinator: &str) {
    while let Some(ControlFrame { frame, stream }) = registration.control.recv().await {
        let sender = match (frame.kind, stream) {
            (FrameKind::StartTask, Some(sender)) => sender,
            (FrameKind::EndQuery, None) => {
                match frame.decode_message::<EndQuery>() {
                    Ok(end) => worker.end_query(&end.query_id),
                    Err(e) => log::warn!("ignoring the end of a query: {e}"),
                }
                continue;
            }
            (FrameKind::ClearCaches, Some(answer)) => {
                let request = frame
                    .decode_message::<ClearCaches>()
                    .map_err(|e| e.to_string());
                tokio::spawn(clear_caches(worker.clear_caches.clone(), request, answer));
                continue;
            }
            (FrameKind::WarmFiles, None) => {
                match frame.decode_message::<WarmFiles>() {
                    Ok(files) => {
                        worker
                            .background
                            .spawn(warm(Arc::clone(&worker.state), files));
                    }
                    Err(e) => log::warn!("ignoring files to warm: {e}"),
                }
                continue;
            }
            (kind, _) => {
                log::debug!("ignoring a {kind:?} frame from the coordinator");
                continue;
            }
        };
        // The query is registered before the next frame, which may end it, is read.
        let started = frame
            .decode_message::<StartTask>()
            .map_err(|e| DataFusionError::External(Box::new(e)))
            .and_then(|request| Ok((worker.query(&request, coordinator)?, request)));
        let ((ctx, ended), request) = match started {
            Ok(started) => started,
            Err(e) => {
                tokio::spawn(async move { fail_stream(sender, &e).await });
                continue;
            }
        };
        // A background query's task, and the tokio tasks it spawns, run on the background
        // runtime, so that the OS runs short queries' tasks first.
        let background = QueryPolicy::of(ctx.session_config()).background;
        // What the task allocates counts toward its query, on whichever thread runs it.
        let memory = query_memory(&ctx);
        let task = Tracked::new(
            run_task(
                Arc::clone(worker),
                request,
                sender,
                ctx,
                ended,
                registration.mux.clone(),
                coordinator.to_string(),
            ),
            memory,
        );
        if background {
            worker.background.spawn(task);
        } else {
            tokio::spawn(task);
        }
    }
}
