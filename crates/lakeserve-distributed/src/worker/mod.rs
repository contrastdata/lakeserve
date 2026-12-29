//! The worker role: registers with the coordinators and runs the tasks they send.

mod cpu;
mod grants;
mod routing;
mod sessions;
mod stage;
pub(crate) use stage::SharedBinding;
mod task;

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion::common::DataFusionError;
use datafusion::execution::{SessionState, TaskContext};
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::ProcessResources;
use lakeserve_execution::memory_pool::{ServerMemoryPool, query_memory};
use lakeserve_memory::Tracked;
use lakeserve_mesh::proto::{
    BlockRead, EndQuery, ErrorMessage, RuntimeFilterPart, ShuffleRead, StartTask, WarmFiles,
    WorkRelease,
};
use lakeserve_mesh::{
    Connection, ControlFrame, FrameKind, MeshCompression, MeshError, MeshResult, Mux, Registration,
    Secret, WorkerInfo, accept_connections, bind_listener, register,
};
use lakeserve_storage::BlockCache;
use prost::Message;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

use self::cpu::CpuWatch;
use self::grants::WorkerGrants;
use self::sessions::SessionStates;
use self::task::run_task;
use crate::ExecutionCodecs;
use crate::error::fail_stream;
use crate::ipc::BatchEncoder;
use crate::load::WorkerLoad;
use crate::peer_blocks::{BlockServer, PeerBlocks};
use crate::peers::Peers;
use crate::runtime_filter::RuntimeFilterRegistry;
use crate::shared_build::SharedBuildStore;
use crate::shuffle::{ExchangeKey, ExchangeRegistry};
use crate::steer::SteeredQueues;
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
}

struct Worker {
    state: Arc<SessionState>,
    /// `state` with the options of the queries that ran here last.
    sessions: SessionStates,
    exchanges: Arc<ExchangeRegistry>,
    runtime_filters: Arc<RuntimeFilterRegistry>,
    peers: Arc<Peers>,
    /// The owners of the ranges this worker's tasks read and do not own, whose caches its own
    /// reads blocks of those ranges from; none if it has no block cache.
    blocks: Option<Arc<PeerBlocks>>,
    encoder: BatchEncoder,
    background: Handle,
    /// The queries with a task or stage running here, and the last that ended.
    queries: Mutex<Queries>,
    /// The cores tasks run on.
    cores: usize,
    /// The rows of the build sides that coordinators sent beside the tasks of their queries.
    shared_builds: SharedBuildStore,
    active: Arc<WorkerLoad>,
    shared: bool,
    /// The memory grants of the coordinators' queries.
    grants: WorkerGrants,
    /// How busy the CPU is, which every coordinator's reports read.
    cpu: CpuWatch,
    /// The queues of the steered scans that run here, which coordinators ask to give up pieces.
    steered: Arc<SteeredQueues>,
}

/// How many ended queries a worker remembers. A task that comes after its query's end was sent
/// while the coordinator dropped the query, so it follows within moments.
const KEPT_ENDED_QUERIES: usize = 1024;

/// The queries of this worker's coordinators.
#[derive(Default)]
struct Queries {
    running: HashMap<String, RunningQuery>,
    /// The last queries that ended, the oldest first. A task of one must not start: no second end
    /// comes that would let go of what it holds.
    ended: VecDeque<String>,
}

impl Queries {
    /// Forgets `query`, which has ended, and returns what runs of it.
    fn end(&mut self, query: &str) -> Option<RunningQuery> {
        if self.ended.len() >= KEPT_ENDED_QUERIES {
            self.ended.pop_front();
        }
        self.ended.push_back(query.to_string());
        self.running.remove(query)
    }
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
        build_fingerprint: state
            .config()
            .get_extension::<ExecutionCodecs>()
            .unwrap_or_default()
            .fingerprint(),
        coordinators: resources.coordinators,
        memory_limit: resources.query_memory,
        spill_bytes: resources.spill_bytes,
        disk_cache_bytes: resources.disk_cache_bytes,
    };
    log::info!("peers reach this worker at {}", info.address);
    let exchanges = Arc::new(ExchangeRegistry::default());
    let runtime_filters = Arc::new(RuntimeFilterRegistry::default());
    let cache = state.config().get_extension::<BlockCache>();
    let peers = Arc::new(
        Peers::new(options.secret.clone(), options.mesh.clone())
            .with_connections_per_peer(options.connections_per_peer),
    );
    // Blocks of ranges other workers own are read from their caches.
    let blocks = cache.as_ref().map(|cache| {
        let blocks = Arc::new(PeerBlocks::new(info.id.clone(), Arc::clone(&peers)));
        cache.read_peers_through(Arc::clone(&blocks) as _);
        blocks
    });
    // On the mesh runtime, peers' connections live on while tasks hold this runtime's threads.
    options.mesh.spawn(serve_peers(
        listener,
        options.secret.clone(),
        options.mesh.clone(),
        PeerServices {
            exchanges: Arc::clone(&exchanges),
            runtime_filters: Arc::clone(&runtime_filters),
            blocks: cache.map(|cache| BlockServer::new(cache, Arc::clone(state.runtime_env()))),
        },
    ));
    let grants = WorkerGrants::new(ServerMemoryPool::of(&state.runtime_env().memory_pool));
    let state = Arc::new(state);
    let worker = Arc::new(Worker {
        sessions: SessionStates::new(Arc::clone(&state)),
        state,
        exchanges,
        runtime_filters,
        peers,
        blocks,
        encoder: BatchEncoder::new(options.compression),
        background: options.background,
        queries: Mutex::default(),
        cores: info.cores as usize,
        shared_builds: SharedBuildStore::default(),
        active: Arc::default(),
        shared: info.coordinators > 1,
        grants,
        cpu: CpuWatch::start(),
        steered: Arc::default(),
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

/// What this worker serves other workers: the exchanges it writes, the runtime filters its writers
/// apply, and the blocks of the ranges it owns, from its block cache if it has one.
#[derive(Clone)]
struct PeerServices {
    exchanges: Arc<ExchangeRegistry>,
    runtime_filters: Arc<RuntimeFilterRegistry>,
    blocks: Option<BlockServer>,
}

/// Accepts the connections of other workers, which read the exchanges this worker writes and the
/// blocks it owns, and send runtime filters to its writers.
async fn serve_peers(listener: TcpListener, secret: Secret, mesh: Handle, services: PeerServices) {
    let serve = move |connection: MeshResult<Connection>, peer: SocketAddr| {
        let services = services.clone();
        async move {
            match connection {
                Ok(connection) => serve_peer(connection, peer, &services).await,
                Err(e) => log::warn!("refused a peer connection from {peer}: {e}"),
            }
        }
    };
    accept_connections(listener, secret, mesh, serve).await;
}

async fn serve_peer(connection: Connection, peer: SocketAddr, services: &PeerServices) {
    let PeerServices {
        exchanges,
        runtime_filters,
        blocks,
    } = services;
    // Block reads start from the connection's router itself, which spawns their serving: a read
    // is answered sooner than through this loop, a hop that waits for a thread under load.
    let inline_blocks = blocks.clone();
    let (_mux, mut control) = Mux::with_inline(connection, move |control: ControlFrame| {
        let (Some(blocks), FrameKind::BlockRead) = (&inline_blocks, control.frame.kind) else {
            return Some(control);
        };
        match (control.frame.decode_message::<BlockRead>(), control.stream) {
            (Ok(read), Some(stream)) => {
                blocks.serve(read, stream);
                None
            }
            // This loop fails the reads it cannot serve.
            (_, stream) => Some(ControlFrame {
                frame: control.frame,
                stream,
            }),
        }
    });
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
            (FrameKind::BlockRead, Some(stream)) => {
                match (frame.decode_message::<BlockRead>(), blocks) {
                    (Ok(read), Some(blocks)) => blocks.serve(read, stream),
                    (read, _) => {
                        let message = match read {
                            Ok(_) => "this worker has no block cache".to_string(),
                            Err(e) => e.to_string(),
                        };
                        tokio::spawn(stream.fail(ErrorMessage {
                            message,
                            ..Default::default()
                        }));
                    }
                }
            }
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
            (FrameKind::WorkRelease, Some(sender)) => {
                // Deciding what to give up reads the queue: off this loop.
                let (queues, coordinator) = (Arc::clone(&worker.steered), coordinator.to_string());
                tokio::spawn(async move {
                    let answered = match frame.decode_message::<WorkRelease>() {
                        Ok(release) => {
                            let released = queues.release(&coordinator, &release);
                            let mut sender = sender;
                            match sender.send(released.encode_to_vec().into()).await {
                                Ok(()) => sender.finish().await,
                                Err(e) => Err(e),
                            }
                        }
                        Err(e) => {
                            sender
                                .fail(ErrorMessage {
                                    message: e.to_string(),
                                    ..Default::default()
                                })
                                .await
                        }
                    };
                    if let Err(e) = answered {
                        log::debug!("cannot answer a release: {e}");
                    }
                });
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
            Ok(started) => {
                if let Some(blocks) = &worker.blocks {
                    blocks.learn(&started.1.peers, &started.1.owned_ranges);
                }
                started
            }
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

// The benchmark pins and schedules threads with Linux's calls.
#[cfg(all(test, target_os = "linux"))]
#[expect(clippy::unwrap_used)]
mod peer_read_bench;

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod block_read_tests {
    use lakeserve_mesh::proto::{OwnedRange, Peer};
    use lakeserve_storage::{BlockCacheConfig, BlockCacheDiskConfig, PeerRead, PeerReads};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};

    use super::*;

    /// A worker's peer server over a block cache of `objects`, on disk in `dir` or else in memory
    /// only, and where it is reached.
    async fn owner(
        objects: Arc<InMemory>,
        dir: Option<&tempfile::TempDir>,
    ) -> (String, Arc<BlockCache>) {
        let config = BlockCacheConfig {
            disk: BlockCacheDiskConfig {
                path: dir.map(|dir| dir.path().display().to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let cache = Arc::new(BlockCache::try_new(&config, None, Handle::current()).unwrap());
        let url = url::Url::parse("memory://bucket").unwrap();
        // The store a scan would read through, which the cache serves.
        let store = cache.serve(objects, &url);
        std::mem::forget(store);
        let listener = bind_listener("127.0.0.1:0".parse().unwrap(), &Handle::current())
            .await
            .unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(serve_peers(
            listener,
            Secret::new(&[7; 32]),
            Handle::current(),
            PeerServices {
                exchanges: Arc::default(),
                runtime_filters: Arc::default(),
                blocks: Some(BlockServer::new(Arc::clone(&cache), Arc::default())),
            },
        ));
        (address, cache)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_worker_reads_the_blocks_another_owns_through_its_cache() {
        let objects = Arc::new(InMemory::new());
        let data: Vec<u8> = (0..5 << 20).map(|i| (i % 253) as u8).collect();
        let path = Path::from("t/0.parquet");
        objects
            .put(&path, PutPayload::from(data.clone()))
            .await
            .unwrap();
        let meta = objects.head(&path).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (address, cache) = owner(Arc::clone(&objects), Some(&dir)).await;
        let peers = Arc::new(Peers::new(Secret::new(&[7; 32]), Handle::current()));
        let blocks = PeerBlocks::new("a".into(), peers);
        blocks.learn(
            &[
                Peer {
                    worker_id: "a".into(),
                    address: "127.0.0.1:1".into(),
                },
                Peer {
                    worker_id: "b".into(),
                    address,
                },
            ],
            &[OwnedRange {
                store: "memory://bucket/".into(),
                location: path.to_string(),
                start: 0,
                end: meta.size,
                owner: "b".into(),
                placement: 0,
                held_only: false,
                keep: false,
            }],
        );
        let read = |e_tag: Option<&str>, range: std::ops::Range<u64>| PeerRead {
            scope: Arc::from("memory://bucket"),
            location: path.clone(),
            size: meta.size,
            e_tag: e_tag.map(str::to_owned),
            range,
            budget: None,
        };
        let e_tag = meta.e_tag.as_deref();
        assert!(e_tag.is_some());
        let range = (1 << 20) + 3..(4 << 20) + 9;
        let answer = blocks
            .read(read(e_tag, range.clone()))
            .unwrap()
            .answer
            .await
            .unwrap();
        // Nothing was cached yet: the owner fetches the bytes first.
        assert!(!answer.held);
        let bytes = answer.bytes.await.unwrap();
        assert_eq!(&bytes[..], &data[range.start as usize..range.end as usize]);
        let stats = cache.peer_read_stats();
        assert_eq!(
            (stats.served, stats.served_bytes),
            (1, range.end - range.start)
        );
        let again = blocks
            .read(read(e_tag, range.clone()))
            .unwrap()
            .answer
            .await
            .unwrap();
        assert!(again.held);
        assert_eq!(again.bytes.await.unwrap(), bytes);
        // A reader that knows only the planned size can use the same cached bytes.
        let planned = blocks
            .read(read(None, range))
            .unwrap()
            .answer
            .await
            .unwrap();
        assert!(planned.held);
        assert_eq!(planned.bytes.await.unwrap(), bytes);
        // Another version of the object is refused, and the owner left alone for a while.
        let refused = blocks
            .read(read(Some("other"), 0..10))
            .unwrap()
            .answer
            .await
            .unwrap();
        assert!(refused.bytes.await.is_err());
        assert!(blocks.read(read(e_tag, 0..10)).is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_worker_asked_only_for_what_it_holds_serves_that_and_fetches_nothing() {
        let objects = Arc::new(InMemory::new());
        let data: Vec<u8> = (0..3 << 20).map(|i| (i % 251) as u8).collect();
        let path = Path::from("t/0.parquet");
        objects
            .put(&path, PutPayload::from(data.clone()))
            .await
            .unwrap();
        let meta = objects.head(&path).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (address, cache) = owner(Arc::clone(&objects), Some(&dir)).await;
        let directory = |held_only: bool, keep: bool| {
            let peers = Arc::new(Peers::new(Secret::new(&[7; 32]), Handle::current()));
            let blocks = PeerBlocks::new("a".into(), peers);
            blocks.learn(
                &[
                    Peer {
                        worker_id: "a".into(),
                        address: "127.0.0.1:1".into(),
                    },
                    Peer {
                        worker_id: "b".into(),
                        address: address.clone(),
                    },
                ],
                &[OwnedRange {
                    store: "memory://bucket/".into(),
                    location: path.to_string(),
                    start: 0,
                    end: meta.size,
                    owner: "b".into(),
                    placement: 0,
                    held_only,
                    keep,
                }],
            );
            blocks
        };
        let range = 5..(2 << 20) + 7;
        let read = || PeerRead {
            scope: Arc::from("memory://bucket"),
            location: path.clone(),
            size: meta.size,
            e_tag: meta.e_tag.clone(),
            range: range.clone(),
            budget: None,
        };
        // A piece steering may move to `a`: `b`, its owner, which holds nothing yet, declines
        // rather than fetch, and is asked again next time.
        let moved = directory(true, false);
        let reply = moved.read(read()).unwrap();
        assert!(!reply.keep);
        let declined = reply.answer.await;
        assert!(declined.is_err_and(|e| e.is::<lakeserve_storage::PeerNotHeld>()));
        assert!(moved.read(read()).is_some());
        // `a` owns the range now, and `b` held it: `a` keeps what it takes, and `b`, which holds
        // nothing yet, declines rather than fetch.
        let held_only = directory(true, true);
        // Only a previous reader can serve metadata. A miss on a
        // footer must not discard the hint about the data columns.
        assert!(moved.read_slice(read()).is_none());
        let slice = held_only.read_slice(read()).unwrap();
        assert!(slice.keep);
        assert!(
            slice
                .answer
                .await
                .is_err_and(|e| e.is::<lakeserve_storage::PeerNotHeld>())
        );
        let reply = held_only.read(read()).unwrap();
        assert!(reply.keep);
        let declined = reply.answer.await;
        assert!(declined.is_err_and(|e| e.is::<lakeserve_storage::PeerNotHeld>()));
        assert_eq!(cache.peer_read_stats().served_bytes, 0);
        // Having declined, `b` is not asked again: `a` fetches the range itself.
        assert!(held_only.read(read()).is_none());
        // Once `b` holds the bytes, as the range's owner before, it serves them.
        let fetched = directory(false, false)
            .read(read())
            .unwrap()
            .answer
            .await
            .unwrap();
        assert!(!fetched.held);
        fetched.bytes.await.unwrap();
        let answer = directory(true, true)
            .read(read())
            .unwrap()
            .answer
            .await
            .unwrap();
        assert!(answer.held);
        let expected = &data[range.start as usize..range.end as usize];
        assert_eq!(&answer.bytes.await.unwrap()[..], expected);
        let slice = directory(true, true)
            .read_slice(PeerRead {
                range: 128..512,
                ..read()
            })
            .unwrap()
            .answer
            .await
            .unwrap();
        assert!(slice.held);
        assert_eq!(&slice.bytes.await.unwrap()[..], &data[128..512]);
        let answer = moved.read(read()).unwrap().answer.await.unwrap();
        assert!(answer.held);
        assert_eq!(&answer.bytes.await.unwrap()[..], expected);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_owner_without_a_disk_cache_fails_reads_and_is_left_alone() {
        let objects = Arc::new(InMemory::new());
        let path = Path::from("t/0.parquet");
        objects
            .put(&path, PutPayload::from(vec![7u8; 3 << 20]))
            .await
            .unwrap();
        let meta = objects.head(&path).await.unwrap();
        // Without a disk cache, the owner has no blocks to serve.
        let (address, _cache) = owner(Arc::clone(&objects), None).await;
        let peers = Arc::new(Peers::new(Secret::new(&[7; 32]), Handle::current()));
        let blocks = PeerBlocks::new("a".into(), peers);
        let worker = |id: &str, address: &str| Peer {
            worker_id: id.into(),
            address: address.into(),
        };
        blocks.learn(
            &[worker("a", "127.0.0.1:1"), worker("b", &address)],
            &[OwnedRange {
                store: "memory://bucket/".into(),
                location: path.to_string(),
                start: 0,
                end: meta.size,
                owner: "b".into(),
                placement: 0,
                held_only: false,
                keep: false,
            }],
        );
        let read = || PeerRead {
            scope: Arc::from("memory://bucket"),
            location: path.clone(),
            size: meta.size,
            e_tag: meta.e_tag.clone(),
            range: 0..(2 << 20),
            budget: None,
        };
        let failed = blocks.read(read()).unwrap().answer.await;
        assert!(failed.is_err_and(|e| !e.is::<lakeserve_storage::PeerDeclined>()));
        assert!(blocks.read(read()).is_none());
    }
}
