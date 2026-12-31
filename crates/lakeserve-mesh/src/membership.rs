//! Worker membership: workers register with the coordinator and send heartbeats, and the
//! coordinator publishes the live workers as a versioned snapshot.
//!
//! A worker leaves when its connection closes or after [`HEARTBEAT_TIMEOUT`] of silence. Queries
//! notice lost workers sooner through connection errors; membership only decides where new work
//! goes.
//!
//! A worker may also open connections that only read the coordinator's block cache, if it serves it
//! ([`BlockReadSink`]): they register no worker.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, ToSocketAddrs};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::connection::{Connection, Secret, accept_connections};
use crate::error::{MeshError, MeshResult};
use crate::frame::{Frame, FrameKind};
use crate::proto::{EndedGrant, Heartbeat, Register, Registered, WorkerRouting};
use crate::runtime::on_runtime;
use crate::stream::{ControlFrame, Mux, StreamSender};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
/// Rides out a node whose threads query operators hold for seconds; a dead worker is noticed at
/// once through its connection.
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(15);
/// The ended grants that workers reported and the coordinator kept for whoever takes them; the
/// oldest are forgotten first.
const KEPT_ENDED: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerInfo {
    pub id: String,
    /// Where other nodes reach the worker's mesh port.
    pub address: String,
    /// At least one.
    pub cores: u32,
    /// See `Register::build_fingerprint`.
    pub build_fingerprint: u64,
    /// How many coordinators the worker serves, at least one; each places a share of its work.
    pub coordinators: u32,
    /// The bytes of the worker's query memory pool, if it has a limit.
    pub memory_limit: Option<u64>,
    /// The bytes its queries may spill, if they spill.
    pub spill_bytes: Option<u64>,
    /// The bytes of its disk block cache, if it has one.
    pub disk_cache_bytes: Option<u64>,
}

impl From<Register> for WorkerInfo {
    fn from(r: Register) -> Self {
        Self {
            id: r.worker_id,
            address: r.address,
            cores: r.cores.max(1),
            build_fingerprint: r.build_fingerprint,
            coordinators: r.coordinators.max(1),
            memory_limit: (r.memory_limit > 0).then_some(r.memory_limit),
            spill_bytes: (r.spill_bytes > 0).then_some(r.spill_bytes),
            disk_cache_bytes: (r.disk_cache_bytes > 0).then_some(r.disk_cache_bytes),
        }
    }
}

/// A worker's latest placement hints, and when they arrived.
#[derive(Debug, Clone)]
pub struct RoutingReport {
    /// Distinguishes this report from the worker's earlier ones.
    pub received: Instant,
    pub routing: Arc<WorkerRouting>,
}

/// The live workers at one version, sorted by id.
#[derive(Debug, Clone, Default)]
pub struct Membership {
    pub version: u64,
    pub workers: Arc<[WorkerInfo]>,
}

struct Registry {
    version: u64,
    workers: HashMap<String, (WorkerInfo, Mux)>,
    routing: HashMap<String, (Instant, Arc<WorkerRouting>)>,
    /// The grants that ended on the workers, with the worker of each, oldest first.
    ended: VecDeque<(String, EndedGrant)>,
}

impl Registry {
    fn snapshot(&self) -> Membership {
        let mut workers: Vec<WorkerInfo> = self.workers.values().map(|(w, _)| w.clone()).collect();
        workers.sort_by(|a, b| a.id.cmp(&b.id));
        Membership {
            version: self.version,
            workers: workers.into(),
        }
    }
}

/// What the coordinator does with the reports workers send it, such as what their stages observed:
/// the frame, and the id of the worker that sent it.
pub type ReportSink = Arc<dyn Fn(&str, Frame) + Send + Sync>;

/// What the coordinator does with the requests workers send it on a stream they open, such as a
/// request for more files of a scan: the frame, the stream to answer on, and the id of the
/// worker that sent it. The sink must not block; it answers from a task of its own.
pub type RequestSink = Arc<dyn Fn(&str, Frame, StreamSender) + Send + Sync>;

/// What the coordinator does with the reads of its block cache that workers send on connections
/// of their own, frames of kind [`FrameKind::BlockRead`]: the frame and the stream to answer on.
/// The sink must not block; it answers from a task of its own.
pub type BlockReadSink = Arc<dyn Fn(Frame, StreamSender) + Send + Sync>;

/// The coordinator's side of the mesh.
#[derive(Clone)]
pub struct Coordinator {
    /// How this node compresses outbound Arrow batches.
    pub compression: crate::MeshCompression,
    registry: Arc<Mutex<Registry>>,
    membership: watch::Sender<Membership>,
    reports: Arc<Mutex<Option<ReportSink>>>,
    requests: Arc<Mutex<Option<RequestSink>>>,
    /// Set before the first worker registers, which is told of it.
    block_reads: Option<BlockReadSink>,
}

impl Coordinator {
    /// Listens for workers on the mesh `runtime`.
    pub async fn bind(
        address: impl ToSocketAddrs,
        secret: Secret,
        runtime: Handle,
    ) -> MeshResult<(Self, SocketAddr)> {
        Self::bind_serving(address, secret, runtime, None).await
    }

    /// Listens for workers on the mesh `runtime`, and hands the reads of its block cache that they
    /// send to `block_reads`, if given.
    pub async fn bind_serving(
        address: impl ToSocketAddrs,
        secret: Secret,
        runtime: Handle,
        block_reads: Option<BlockReadSink>,
    ) -> MeshResult<(Self, SocketAddr)> {
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host(address).await?.collect();
        let listener = on_runtime(&runtime, async move {
            Ok(TcpListener::bind(&addresses[..]).await?)
        })
        .await?;
        let local = listener.local_addr()?;
        let coordinator = Self {
            compression: crate::MeshCompression::default(),
            registry: Arc::new(Mutex::new(Registry {
                version: 0,
                workers: HashMap::new(),
                routing: HashMap::new(),
                ended: VecDeque::new(),
            })),
            membership: watch::channel(Membership::default()).0,
            reports: Arc::default(),
            requests: Arc::default(),
            block_reads,
        };
        let this = coordinator.clone();
        let serve = move |connection: MeshResult<Connection>, peer: SocketAddr| {
            let this = this.clone();
            async move {
                if let Err(e) = this.serve_worker(connection).await {
                    log::info!("mesh worker at {peer} left: {e}");
                }
            }
        };
        runtime
            .clone()
            .spawn(accept_connections(listener, secret, runtime, serve));
        Ok((coordinator, local))
    }

    /// Hands the reports workers send, frames of kinds [`FrameKind::Observations`] and
    /// [`FrameKind::StageMetrics`], to `sink`.
    pub fn on_reports(&self, sink: ReportSink) {
        if let Ok(mut reports) = self.reports.lock() {
            *reports = Some(sink);
        }
    }

    /// Hands the requests workers send on streams they open, frames of kind
    /// [`FrameKind::WorkRequest`], to `sink`; without one, their streams are dropped, which the
    /// workers read as the coordinator lost.
    pub fn on_requests(&self, sink: RequestSink) {
        if let Ok(mut requests) = self.requests.lock() {
            *requests = Some(sink);
        }
    }

    pub fn membership(&self) -> watch::Receiver<Membership> {
        self.membership.subscribe()
    }

    /// The connection to a live worker.
    pub fn worker(&self, worker: &str) -> Option<Mux> {
        let registry = self.registry();
        registry.workers.get(worker).map(|(_, mux)| mux.clone())
    }

    /// Look up the connection and its build under one lock. A rolling upgrade may
    /// have reused a worker ID since its task was planned.
    pub fn compatible_worker(&self, worker: &str, fingerprint: u64) -> Option<Mux> {
        self.registry()
            .workers
            .get(worker)
            .filter(|(info, _)| info.build_fingerprint == fingerprint)
            .map(|(_, mux)| mux.clone())
    }

    /// Recent placement hints. Their expiry and publication are independent of membership.
    pub fn routing(&self) -> HashMap<String, RoutingReport> {
        self.registry()
            .routing
            .iter()
            .filter(|(_, (at, _))| at.elapsed() < 3 * HEARTBEAT_INTERVAL)
            .map(|(id, (at, report))| {
                let report = RoutingReport {
                    received: *at,
                    routing: Arc::clone(report),
                };
                (id.clone(), report)
            })
            .collect()
    }

    /// The grants of this coordinator's queries that ended on the workers since this was last
    /// asked, oldest first, with the id of the worker of each. A worker's report says only what
    /// ended since its last one, so the reports' ended grants are kept here until taken.
    pub fn take_ended_grants(&self) -> Vec<(String, EndedGrant)> {
        self.registry().ended.drain(..).collect()
    }

    fn registry(&self) -> MutexGuard<'_, Registry> {
        // No update of the registry can panic halfway.
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Applies `change`, publishing a new version if it changed the workers.
    fn update(&self, change: impl FnOnce(&mut Registry) -> bool) {
        let mut registry = self.registry();
        if change(&mut registry) {
            registry.version += 1;
            self.membership.send_replace(registry.snapshot());
        }
    }

    async fn serve_worker(&self, connection: MeshResult<Connection>) -> MeshResult<()> {
        let (mux, mut control) = Mux::new(connection?);
        let outcome = match first_frame(&mut control, FrameKind::Register).await {
            Ok(first) => match &self.block_reads {
                Some(sink) if first.frame.kind == FrameKind::BlockRead => {
                    serve_block_reads(first, &mut control, sink).await;
                    Ok(())
                }
                _ => self.serve_registered(first, &mux, &mut control).await,
            },
            Err(e) => Err(e),
        };
        mux.close();
        outcome
    }

    async fn serve_registered(
        &self,
        first: ControlFrame,
        mux: &Mux,
        control: &mut mpsc::Receiver<ControlFrame>,
    ) -> MeshResult<()> {
        let info =
            WorkerInfo::from(of_kind(first, FrameKind::Register)?.decode_message::<Register>()?);
        let id = info.id.clone();
        self.update(|r| {
            r.routing.remove(&id);
            // A worker that reconnected leaves a stale connection behind.
            if let Some((_, previous)) = r.workers.insert(id.clone(), (info, mux.clone())) {
                previous.close();
            }
            true
        });
        let version = self.membership.borrow().version;
        let registered = Registered {
            membership_version: version,
            serves_slices: self.block_reads.is_some(),
        };
        mux.send(Frame::control(FrameKind::Registered, &registered))
            .await?;
        log::info!("mesh worker {id} registered (membership version {version})");
        let outcome = loop {
            match tokio::time::timeout(HEARTBEAT_TIMEOUT, control.recv()).await {
                Err(_) => break Err(MeshError::Timeout("heartbeat".into())),
                Ok(None) => break Err(MeshError::Closed),
                Ok(Some(frame)) if frame.frame.kind == FrameKind::Heartbeat => {
                    let heartbeat = match frame.frame.decode_message::<Heartbeat>() {
                        Ok(heartbeat) => heartbeat,
                        Err(err) => break Err(err),
                    };
                    if let Some(mut report) = heartbeat.routing {
                        let ended = report
                            .memory
                            .as_mut()
                            .map(|memory| std::mem::take(&mut memory.ended))
                            .unwrap_or_default();
                        let mut registry = self.registry();
                        for grant in ended {
                            if registry.ended.len() >= KEPT_ENDED {
                                registry.ended.pop_front();
                            }
                            registry.ended.push_back((id.clone(), grant));
                        }
                        if registry
                            .workers
                            .get(&id)
                            .is_some_and(|(_, current)| current.same_connection(mux))
                        {
                            registry
                                .routing
                                .insert(id.clone(), (Instant::now(), Arc::new(report)));
                        }
                    }
                }
                Ok(Some(frame))
                    if matches!(
                        frame.frame.kind,
                        FrameKind::Observations | FrameKind::StageMetrics
                    ) =>
                {
                    let sink = self.reports.lock().ok().and_then(|sink| sink.clone());
                    if let Some(sink) = sink {
                        sink(&id, frame.frame);
                    }
                }
                Ok(Some(ControlFrame {
                    frame,
                    stream: Some(stream),
                })) if frame.kind == FrameKind::WorkRequest => {
                    let sink = self.requests.lock().ok().and_then(|sink| sink.clone());
                    if let Some(sink) = sink {
                        sink(&id, frame, stream);
                    }
                }
                Ok(Some(frame)) => {
                    log::debug!("ignoring a {:?} frame from worker {id}", frame.frame.kind);
                }
            }
        };
        // Only while this connection is still the one registered for the worker.
        self.update(|r| match r.workers.get(&id) {
            Some((_, current)) if current.same_connection(mux) => {
                r.routing.remove(&id);
                r.workers.remove(&id).is_some()
            }
            _ => false,
        });
        outcome
    }
}

/// Hands `first` and the block reads that follow it on `control` to `sink`, until the worker
/// closes the connection: one that reads blocks alone, so that their bytes never queue ahead of
/// tasks and heartbeats, and that registers no worker.
async fn serve_block_reads(
    first: ControlFrame,
    control: &mut mpsc::Receiver<ControlFrame>,
    sink: &BlockReadSink,
) {
    let mut next = Some(first);
    while let Some(ControlFrame { frame, stream }) = next {
        match (frame.kind, stream) {
            (FrameKind::BlockRead, Some(stream)) => sink(frame, stream),
            (kind, _) => log::debug!("ignoring a {kind:?} frame among block reads"),
        }
        next = control.recv().await;
    }
}

/// The first frame on `control`, by which `expected` is due.
async fn first_frame(
    control: &mut mpsc::Receiver<ControlFrame>,
    expected: FrameKind,
) -> MeshResult<ControlFrame> {
    tokio::time::timeout(HEARTBEAT_TIMEOUT, control.recv())
        .await
        .map_err(|_| MeshError::Timeout(format!("waiting for {expected:?}")))?
        .ok_or(MeshError::Closed)
}

/// The frame of `first`, which must be of kind `expected`.
fn of_kind(first: ControlFrame, expected: FrameKind) -> MeshResult<Frame> {
    let frame = first.frame;
    if frame.kind != expected {
        return Err(MeshError::Protocol(format!(
            "expected {expected:?}, got {:?}",
            frame.kind
        )));
    }
    Ok(frame)
}

/// A worker's registration, kept alive by heartbeats until it is dropped. The coordinator's
/// requests arrive on `control`.
#[derive(Debug)]
pub struct Registration {
    pub mux: Mux,
    pub control: mpsc::Receiver<ControlFrame>,
    pub membership_version: u64,
    /// Whether the coordinator serves the slices of small reads that its block cache holds.
    pub serves_slices: bool,
    heartbeats: JoinHandle<()>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.heartbeats.abort();
        self.mux.close();
    }
}

/// Registers a worker with the coordinator, over a connection that the mesh `runtime` drives, and
/// keeps it registered with heartbeats.
pub async fn register(
    coordinator: impl ToSocketAddrs,
    secret: &Secret,
    info: WorkerInfo,
    runtime: &Handle,
) -> MeshResult<Registration> {
    let (mux, mut control) = Mux::new(Connection::connect(coordinator, secret, runtime).await?);
    let register = Register {
        worker_id: info.id,
        address: info.address,
        cores: info.cores,
        build_fingerprint: info.build_fingerprint,
        coordinators: info.coordinators,
        memory_limit: info.memory_limit.unwrap_or(0),
        spill_bytes: info.spill_bytes.unwrap_or(0),
        disk_cache_bytes: info.disk_cache_bytes.unwrap_or(0),
    };
    mux.send(Frame::control(FrameKind::Register, &register))
        .await?;
    let first = first_frame(&mut control, FrameKind::Registered).await?;
    let registered = of_kind(first, FrameKind::Registered)?.decode_message::<Registered>()?;
    let heartbeats = runtime.spawn(send_heartbeats(mux.clone()));
    Ok(Registration {
        mux,
        control,
        membership_version: registered.membership_version,
        serves_slices: registered.serves_slices,
        heartbeats,
    })
}

async fn send_heartbeats(mux: Mux) {
    let mut tick = tokio::time::interval(HEARTBEAT_INTERVAL);
    loop {
        tick.tick().await;
        if mux
            .send(Frame::control(FrameKind::Heartbeat, &Heartbeat::default()))
            .await
            .is_err()
        {
            break;
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use prost::Message as _;

    use super::*;
    use crate::proto::WorkerMemory;

    fn worker(id: &str) -> WorkerInfo {
        WorkerInfo {
            id: id.to_string(),
            address: format!("{id}:7000"),
            cores: 4,
            build_fingerprint: 0,
            coordinators: 1,
            memory_limit: Some(1 << 30),
            spill_bytes: Some(1 << 32),
            disk_cache_bytes: None,
        }
    }

    async fn wait_for(membership: &mut watch::Receiver<Membership>, count: usize) -> Membership {
        membership
            .wait_for(|current| current.workers.len() == count)
            .await
            .unwrap()
            .clone()
    }

    #[tokio::test]
    async fn a_reconnected_worker_drops_old_load_and_cache_hints() {
        let secret = Secret::new(b"mesh-hints");
        let runtime = Handle::current();
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
                .await
                .unwrap();
        let registration = register(address, &secret, worker("a"), &runtime)
            .await
            .unwrap();
        let version = coordinator.membership().borrow().version;
        let ended = EndedGrant {
            id: 7,
            peak: 1 << 20,
            clean: true,
        };
        let report = WorkerRouting {
            other_running: 3,
            builds: vec![],
            memory: Some(WorkerMemory {
                free: 1 << 30,
                grants: vec![8],
                ended: vec![ended],
                ..WorkerMemory::default()
            }),
            ..Default::default()
        };
        let frame = Heartbeat {
            routing: Some(report),
        };
        registration
            .mux
            .send(Frame::control(FrameKind::Heartbeat, &frame))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !coordinator.routing().contains_key("a") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(coordinator.routing()["a"].routing.other_running, 3);
        // What ended since the worker's last report is kept until taken, once.
        let memory = coordinator.routing()["a"].routing.memory.clone().unwrap();
        assert_eq!((memory.grants, memory.ended), (vec![8], vec![]));
        assert_eq!(coordinator.take_ended_grants(), [("a".to_string(), ended)]);
        assert!(coordinator.take_ended_grants().is_empty());
        assert_eq!(coordinator.membership().borrow().version, version);
        {
            let mut registry = coordinator.registry();
            registry.routing.get_mut("a").unwrap().0 -= 3 * HEARTBEAT_INTERVAL;
        }
        assert!(coordinator.routing().is_empty());
        assert!(coordinator.worker("a").is_some());
        // Even a fresh report from the old connection must disappear on replacement.
        coordinator.registry().routing.get_mut("a").unwrap().0 = Instant::now();
        let mut upgraded = worker("a");
        upgraded.build_fingerprint = 1;
        let _replacement = register(address, &secret, upgraded, &runtime)
            .await
            .unwrap();
        assert!(coordinator.routing().is_empty());
        assert!(coordinator.compatible_worker("a", 0).is_none());
        assert!(coordinator.compatible_worker("a", 1).is_some());
    }

    #[tokio::test]
    async fn a_connection_that_reads_blocks_registers_no_worker() {
        use crate::proto::BlockRead;
        let secret = Secret::new(b"mesh-slices");
        let runtime = Handle::current();
        let sink: BlockReadSink = Arc::new(|frame, mut stream| {
            let read = frame.decode_message::<BlockRead>().unwrap();
            tokio::spawn(async move {
                stream
                    .send(read.location.into_bytes().into())
                    .await
                    .unwrap();
                stream.finish().await.unwrap();
            });
        });
        let bound =
            Coordinator::bind_serving("127.0.0.1:0", secret.clone(), runtime.clone(), Some(sink));
        let (coordinator, address) = bound.await.unwrap();
        let version = coordinator.membership().borrow().version;
        let connect = |secret: Secret| {
            let runtime = runtime.clone();
            async move { Connection::connect(address, &secret, &runtime).await }
        };
        let (mux, _control) = Mux::new(connect(secret.clone()).await.unwrap());
        for location in ["a", "b"] {
            let mut stream = mux.open();
            let read = BlockRead {
                location: location.into(),
                ..Default::default()
            };
            let frame = Frame::new(FrameKind::BlockRead, stream.id(), read.encode_to_vec());
            mux.send(frame).await.unwrap();
            let answer = stream.next().await.unwrap().unwrap();
            assert_eq!(&answer[..], location.as_bytes());
        }
        // Read by another secret, the coordinator does not answer.
        assert!(connect(Secret::new(b"other")).await.is_err());
        assert_eq!(coordinator.membership().borrow().version, version);
        assert!(coordinator.membership().borrow().workers.is_empty());
        // A worker that registers is told, and joins beside it.
        let worker = register(address, &secret, worker("a"), &runtime)
            .await
            .unwrap();
        assert!(worker.serves_slices);
        assert_eq!(coordinator.membership().borrow().workers.len(), 1);
    }

    #[tokio::test]
    async fn a_coordinator_that_serves_no_slices_says_so_and_ends_reads_of_them() {
        let secret = Secret::new(b"mesh-no-slices");
        let runtime = Handle::current();
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
                .await
                .unwrap();
        let worker = register(address, &secret, worker("a"), &runtime)
            .await
            .unwrap();
        assert!(!worker.serves_slices);
        // As from a coordinator of before, which knows no such field.
        let old = Registered {
            membership_version: 3,
            serves_slices: false,
        };
        assert_eq!(old.encode_to_vec(), [8, 3]);
        let connection = Connection::connect(address, &secret, &runtime)
            .await
            .unwrap();
        let (mux, _control) = Mux::new(connection);
        let mut stream = mux.open();
        let frame = Frame::new(FrameKind::BlockRead, stream.id(), vec![]);
        mux.send(frame).await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        assert!(!matches!(answer.unwrap(), Some(Ok(_))));
        assert_eq!(coordinator.membership().borrow().workers.len(), 1);
    }

    #[tokio::test]
    async fn workers_join_and_leave_the_membership() {
        let secret = Secret::new(b"mesh");
        let runtime = Handle::current();
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), runtime.clone())
                .await
                .unwrap();
        let mut membership = coordinator.membership();
        let a = register(address, &secret, worker("a"), &runtime)
            .await
            .unwrap();
        let unbounded = WorkerInfo {
            memory_limit: None,
            ..worker("b")
        };
        let _b = register(address, &secret, unbounded, &runtime)
            .await
            .unwrap();
        let both = wait_for(&mut membership, 2).await;
        assert_eq!(
            both.workers
                .iter()
                .map(|w| (w.id.as_str(), w.memory_limit))
                .collect::<Vec<_>>(),
            [("a", Some(1 << 30)), ("b", None)]
        );
        assert!(coordinator.worker("a").is_some());
        // Closing a worker's connection removes it.
        drop(a);
        let one = wait_for(&mut membership, 1).await;
        assert_eq!(one.workers[0].id, "b");
        assert!(one.version > both.version);
    }
}
