//! Persistent mesh connections, whose ends authenticate each other when they connect.
//!
//! Both ends prove knowledge of the mesh's shared secret with HMAC-SHA256 over fresh nonces of
//! both sides before any other frame is accepted. Until then a peer may declare frames of at most
//! 1 KiB, and a listener authenticates at most 1024 connections at once. The frames that follow
//! are neither encrypted nor authenticated. A writer task sends queued frames, control frames
//! ahead of data frames, writing each payload from where it lies rather than copying it into a
//! buffer first; whoever takes the connection reads its incoming frames ([`Incoming`]),
//! in the task that routes them, so that a frame reaches its stream without passing through
//! another task first.

use std::future::Future;
use std::io::IoSlice;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, mpsc};
use tokio_util::codec::{Framed, FramedParts};
use tokio_util::sync::CancellationToken;

use crate::error::{MeshError, MeshResult};
use crate::frame::{Frame, FrameCodec, FrameKind, HEADER_LEN, MAX_FRAME_PAYLOAD};
use crate::proto::{Hello, HelloAck};
use crate::runtime::on_runtime;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// The connections a listener authenticates at once; more wait in the listen backlog until one
/// finishes. A handshake takes a round trip on a healthy network, so bursts of reconnecting peers
/// pass quickly, while peers that never prove the secret hold at most this many tasks and small
/// buffers, each for at most [`HANDSHAKE_TIMEOUT`]. The first exchange between every pair of a
/// large cluster's workers opens a worker's share of connections at once, which this and the
/// listen backlog must hold.
const MAX_HANDSHAKES: usize = 1024;
/// How long a listener pauses after a failed accept, such as one for want of file descriptors,
/// so that a lasting failure neither spins a core nor floods the log; hyper pauses as long.
const ACCEPT_ERROR_DELAY: Duration = Duration::from_secs(1);
/// The OS would retry the SYN to a peer that is gone for minutes.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// A peer that vanishes without closing its connections is noticed after this much silence and
/// `KEEPALIVE_PROBES` unanswered probes, `KEEPALIVE_INTERVAL` apart.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(5);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
const KEEPALIVE_PROBES: u32 = 3;
/// How long sent data may stay unacknowledged; keepalive probes only run on idle connections.
#[cfg(target_os = "linux")]
const UNACKNOWLEDGED_TIMEOUT: Duration = Duration::from_secs(10);
const NONCE_LEN: usize = 32;
/// Frames queued per connection and direction before senders wait.
pub(crate) const QUEUE_FRAMES: usize = 1024;
/// The most frames, and bytes, that one write of the writer task sends: many small frames go in
/// one system call, while a control frame queued during a write waits for a few data frames at
/// most.
const WRITE_FRAMES: usize = 64;
const WRITE_BYTES: usize = 512 << 10;

/// The mesh's shared secret.
#[derive(Clone)]
pub struct Secret(Arc<hmac::Key>);

impl Secret {
    pub fn new(secret: &[u8]) -> Self {
        Self(Arc::new(hmac::Key::new(hmac::HMAC_SHA256, secret)))
    }

    fn proof(&self, role: &[u8], first: &[u8], second: &[u8]) -> Vec<u8> {
        let mut context = hmac::Context::with_key(&self.0);
        context.update(role);
        context.update(first);
        context.update(second);
        context.sign().as_ref().to_vec()
    }

    fn verify(&self, role: &[u8], first: &[u8], second: &[u8], proof: &[u8]) -> MeshResult<()> {
        let mut message = Vec::with_capacity(role.len() + first.len() + second.len());
        message.extend_from_slice(role);
        message.extend_from_slice(first);
        message.extend_from_slice(second);
        hmac::verify(&self.0, &message, proof)
            .map_err(|_| MeshError::Authentication("the peer does not know the mesh secret".into()))
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(..)")
    }
}

fn nonce() -> MeshResult<Vec<u8>> {
    let mut nonce = vec![0u8; NONCE_LEN];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| MeshError::Authentication("no system randomness".into()))?;
    Ok(nonce)
}

type Transport = Framed<TcpStream, FrameCodec>;

/// A connection's incoming frames, read by the task that takes them.
pub(crate) struct Incoming {
    stream: Framed<OwnedReadHalf, FrameCodec>,
    shutdown: CancellationToken,
    peer: SocketAddr,
}

impl std::fmt::Debug for Incoming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Incoming")
            .field("peer", &self.peer)
            .finish()
    }
}

impl Incoming {
    /// The next frame; `None` once either side ended the connection or it failed. Ending
    /// the connection, it cancels the connection's writer too.
    pub(crate) async fn next(&mut self) -> Option<Frame> {
        let frame = tokio::select! {
            _ = self.shutdown.cancelled() => None,
            frame = self.stream.next() => frame,
        };
        match frame {
            Some(Ok(frame)) => return Some(frame),
            Some(Err(e)) => log::warn!("mesh connection with {} failed: {e}", self.peer),
            None => {}
        }
        self.shutdown.cancel();
        None
    }
}

/// Which end of the handshake a connection takes.
#[derive(Debug, Clone, Copy)]
enum Role {
    Client,
    Server,
}

fn detect_lost_peers(stream: &TcpStream) -> MeshResult<()> {
    let socket = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE_IDLE)
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_PROBES);
    socket.set_tcp_keepalive(&keepalive)?;
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(UNACKNOWLEDGED_TIMEOUT))?;
    Ok(())
}

async fn next_frame(transport: &mut Transport, expected: FrameKind) -> MeshResult<Frame> {
    let frame = transport.next().await.ok_or(MeshError::Closed)??;
    if frame.kind != expected {
        return Err(MeshError::Protocol(format!(
            "expected {expected:?} during the handshake, got {:?}",
            frame.kind
        )));
    }
    Ok(frame)
}

async fn client_handshake(transport: &mut Transport, secret: &Secret) -> MeshResult<()> {
    let client_nonce = nonce()?;
    transport
        .send(Frame::control(
            FrameKind::Hello,
            &Hello {
                nonce: client_nonce.clone(),
                proof: vec![],
            },
        ))
        .await?;
    let hello: Hello = next_frame(transport, FrameKind::Hello)
        .await?
        .decode_message()?;
    secret.verify(b"server", &client_nonce, &hello.nonce, &hello.proof)?;
    let proof = secret.proof(b"client", &hello.nonce, &client_nonce);
    transport
        .send(Frame::control(FrameKind::HelloAck, &HelloAck { proof }))
        .await
}

async fn server_handshake(transport: &mut Transport, secret: &Secret) -> MeshResult<()> {
    let hello: Hello = next_frame(transport, FrameKind::Hello)
        .await?
        .decode_message()?;
    let server_nonce = nonce()?;
    let proof = secret.proof(b"server", &hello.nonce, &server_nonce);
    transport
        .send(Frame::control(
            FrameKind::Hello,
            &Hello {
                nonce: server_nonce.clone(),
                proof,
            },
        ))
        .await?;
    let ack: HelloAck = next_frame(transport, FrameKind::HelloAck)
        .await?
        .decode_message()?;
    secret.verify(b"client", &server_nonce, &hello.nonce, &ack.proof)
}

/// Sends frames on a connection; cheap to clone.
#[derive(Clone, Debug)]
pub(crate) struct Sender {
    control: mpsc::Sender<Frame>,
    data: mpsc::Sender<Frame>,
    shutdown: CancellationToken,
}

impl Sender {
    fn queue(&self, frame: &Frame) -> &mpsc::Sender<Frame> {
        if frame.kind.is_control() {
            &self.control
        } else {
            &self.data
        }
    }

    /// Sends a frame of stream data ahead of the data queued before it, as a control frame is.
    pub(crate) async fn send_ahead(&self, frame: Frame) -> MeshResult<()> {
        if self.shutdown.is_cancelled() {
            return Err(MeshError::Closed);
        }
        (self.control.send(frame).await).map_err(|_| MeshError::Closed)
    }

    pub(crate) async fn send(&self, frame: Frame) -> MeshResult<()> {
        if self.shutdown.is_cancelled() {
            return Err(MeshError::Closed);
        }
        // A frame too large to write would end the connection, and every stream on it, once the
        // writer reached it; refuse it here, so only its sender fails.
        frame.header()?;
        self.queue(&frame)
            .send(frame)
            .await
            .map_err(|_| MeshError::Closed)
    }

    /// Queues a frame without waiting; gives the frame back if the queue is full.
    pub(crate) fn try_send(&self, frame: Frame) -> Result<(), Frame> {
        match self.queue(&frame).try_send(frame) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(frame)) => Err(frame),
            Err(mpsc::error::TrySendError::Closed(_)) => Ok(()),
        }
    }

    /// Closes the connection, dropping the frames still queued.
    pub(crate) fn close(&self) {
        self.shutdown.cancel();
    }
}

/// An authenticated connection to a peer.
#[derive(Debug)]
pub struct Connection {
    pub(crate) peer: SocketAddr,
    pub(crate) sender: Sender,
    pub(crate) incoming: Incoming,
    /// The mesh runtime, which drives the connection.
    pub(crate) runtime: Handle,
}

impl Connection {
    /// Connects to a peer and authenticates both ends; the mesh `runtime` drives the connection.
    pub async fn connect(
        address: impl ToSocketAddrs,
        secret: &Secret,
        runtime: &Handle,
    ) -> MeshResult<Self> {
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host(address).await?.collect();
        let (secret, driver) = (secret.clone(), runtime.clone());
        on_runtime(runtime, async move {
            let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addresses[..]))
                .await
                .map_err(|_| {
                    MeshError::Timeout(format!("connecting after {CONNECT_TIMEOUT:?}"))
                })??;
            Self::establish(stream, &secret, Role::Client, driver).await
        })
        .await
    }

    /// Authenticates a connection that a listener driven by the mesh `runtime` accepted.
    pub async fn accept(stream: TcpStream, secret: &Secret, runtime: &Handle) -> MeshResult<Self> {
        Self::establish(stream, secret, Role::Server, runtime.clone()).await
    }

    async fn establish(
        stream: TcpStream,
        secret: &Secret,
        role: Role,
        runtime: Handle,
    ) -> MeshResult<Self> {
        // Small control and result frames must not wait for Nagle's algorithm.
        stream.set_nodelay(true)?;
        detect_lost_peers(&stream)?;
        let peer = stream.peer_addr()?;
        let mut transport = Framed::new(stream, FrameCodec::handshake());
        let handshake = async {
            match role {
                Role::Client => client_handshake(&mut transport, secret).await,
                Role::Server => server_handshake(&mut transport, secret).await,
            }
        };
        tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake)
            .await
            .map_err(|_| MeshError::Timeout(format!("handshake with {peer}")))??;
        transport.codec_mut().max_payload = MAX_FRAME_PAYLOAD;

        // The handshake sent all it wrote; what it read past its last frame begins the next, and
        // may hold whole frames: the reader must decode them before it waits for the socket.
        let parts = transport.into_parts();
        let (read, write) = parts.io.into_split();
        let mut read = FramedParts::new::<Frame>(read, parts.codec);
        read.read_buf = parts.read_buf;
        let stream = Framed::from_parts(read);
        let (control, control_rx) = mpsc::channel::<Frame>(QUEUE_FRAMES);
        let (data, data_rx) = mpsc::channel::<Frame>(QUEUE_FRAMES);
        let shutdown = CancellationToken::new();
        runtime.spawn(write_frames(write, control_rx, data_rx, shutdown.clone()));
        let incoming = Incoming {
            stream,
            shutdown: shutdown.clone(),
            peer,
        };
        Ok(Self {
            peer,
            sender: Sender {
                control,
                data,
                shutdown,
            },
            incoming,
            runtime,
        })
    }
}

/// Accepts connections on `listener` forever, authenticating at most 1024 at once on the mesh
/// `runtime`, and runs `serve` with the outcome of each handshake and the peer's address.
pub async fn accept_connections<S, F>(
    listener: TcpListener,
    secret: Secret,
    runtime: Handle,
    serve: S,
) where
    S: Fn(MeshResult<Connection>, SocketAddr) -> F + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    accept_limited(listener, secret, runtime, MAX_HANDSHAKES, serve).await;
}

async fn accept_limited<S, F>(
    listener: TcpListener,
    secret: Secret,
    runtime: Handle,
    handshakes: usize,
    serve: S,
) where
    S: Fn(MeshResult<Connection>, SocketAddr) -> F + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let slots = Arc::new(Semaphore::new(handshakes));
    let serve = Arc::new(serve);
    loop {
        // Taken before accepting, so that connections beyond the limit wait in the backlog.
        // The semaphore is never closed.
        let Ok(slot) = Arc::clone(&slots).acquire_owned().await else {
            return;
        };
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                log::warn!("mesh accept failed: {e}");
                // A connection its peer reset before it was accepted says nothing of the listener.
                if !is_connection_error(&e) {
                    tokio::time::sleep(ACCEPT_ERROR_DELAY).await;
                }
                continue;
            }
        };
        let (secret, driver, serve) = (secret.clone(), runtime.clone(), Arc::clone(&serve));
        runtime.spawn(async move {
            let connection = Connection::accept(stream, &secret, &driver).await;
            drop(slot);
            serve(connection, peer).await;
        });
    }
}

/// Whether a failed accept concerns only the connection being accepted, as hyper judges it.
fn is_connection_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
    )
}

/// Writes queued frames, control frames first, flushing once per batch of ready frames.
async fn write_frames(
    mut socket: OwnedWriteHalf,
    mut control: mpsc::Receiver<Frame>,
    mut data: mpsc::Receiver<Frame>,
    shutdown: CancellationToken,
) {
    let mut frames = Vec::with_capacity(WRITE_FRAMES);
    // Whether the connection carried metered bytes yet.
    let mut metered = false;
    loop {
        let frame = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            Some(frame) = control.recv() => frame,
            Some(frame) = data.recv() => frame,
            else => break,
        };
        // What else is queued goes in the same write, control frames first.
        let mut bytes = frame.payload.len();
        frames.push(frame);
        while frames.len() < WRITE_FRAMES && bytes < WRITE_BYTES {
            match control.try_recv().or_else(|_| data.try_recv()) {
                Ok(frame) => {
                    bytes += frame.payload.len();
                    frames.push(frame);
                }
                Err(_) => break,
            }
        }
        if let Err(e) = write_all(&mut socket, &frames).await {
            log::debug!("mesh write failed: {e}");
            break;
        }
        let now = Instant::now();
        for frame in &mut frames {
            if frame.charge.is_some() {
                if !metered {
                    metered = true;
                    keep_few_unsent(&socket);
                }
                frame.charge.written(now);
            }
        }
        frames.clear();
    }
    shutdown.cancel();
    let _ = socket.shutdown().await;
}

/// The unsent bytes a socket that carries metered streams keeps: few, so that written is close to
/// sent, and what is queued after waits in the connection's queues, where a meter counts it and a
/// control frame overtakes it, rather than in the socket. Enough to keep a link of tens of
/// gigabits busy between two writes.
#[cfg(any(target_os = "linux", target_os = "android"))]
const METERED_UNSENT: u32 = 512 << 10;

/// Keeps the socket's unsent bytes to [`METERED_UNSENT`], where the system can.
fn keep_few_unsent(socket: &OwnedWriteHalf) {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let stream: &TcpStream = socket.as_ref();
        if let Err(e) = socket2::SockRef::from(stream).set_tcp_notsent_lowat(METERED_UNSENT) {
            log::debug!("cannot keep a mesh socket's unsent bytes low: {e}");
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let _ = socket;
}

/// Writes `frames` with as few system calls as the socket takes, each payload from where it lies.
async fn write_all(socket: &mut OwnedWriteHalf, frames: &[Frame]) -> MeshResult<()> {
    let headers = frames
        .iter()
        .map(Frame::header)
        .collect::<MeshResult<Vec<[u8; HEADER_LEN]>>>()?;
    let mut slices = Vec::with_capacity(2 * frames.len());
    for (header, frame) in headers.iter().zip(frames) {
        slices.push(IoSlice::new(header));
        if !frame.payload.is_empty() {
            slices.push(IoSlice::new(&frame.payload));
        }
    }
    let mut rest = &mut slices[..];
    while !rest.is_empty() {
        let written = socket.write_vectored(rest).await?;
        if written == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into());
        }
        IoSlice::advance_slices(&mut rest, written);
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::frame::HEADER_LEN;
    use crate::meter::{Charge, SendMeter};

    async fn pair(
        client_secret: &[u8],
        server_secret: &[u8],
    ) -> (MeshResult<Connection>, MeshResult<Connection>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_secret = Secret::new(server_secret);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            Connection::accept(stream, &server_secret, &Handle::current()).await
        });
        let client =
            Connection::connect(address, &Secret::new(client_secret), &Handle::current()).await;
        (client, server.await.unwrap())
    }

    #[tokio::test]
    async fn a_stream_ends_after_its_data() {
        let (client, server) = pair(b"secret", b"secret").await;
        let (client, mut server) = (client.unwrap(), server.unwrap());
        client
            .sender
            .send(Frame::new(FrameKind::Data, 1, vec![1u8]))
            .await
            .unwrap();
        client
            .sender
            .send(Frame::new(FrameKind::End, 1, vec![]))
            .await
            .unwrap();
        assert_eq!(server.incoming.next().await.unwrap().kind, FrameKind::Data);
        assert_eq!(server.incoming.next().await.unwrap().kind, FrameKind::End);
    }

    #[tokio::test]
    async fn a_frame_too_large_fails_its_sender_and_leaves_the_connection_up() {
        let (client, server) = pair(b"secret", b"secret").await;
        let (client, mut server) = (client.unwrap(), server.unwrap());
        let error = client
            .sender
            .send(Frame::new(
                FrameKind::StartTask,
                1,
                vec![0u8; MAX_FRAME_PAYLOAD + 1],
            ))
            .await
            .unwrap_err();
        assert!(matches!(error, MeshError::Protocol(_)), "{error:?}");
        assert!(!error.is_retryable());
        client
            .sender
            .send(Frame::new(FrameKind::Data, 2, vec![1u8]))
            .await
            .unwrap();
        let frame = server.incoming.next().await.unwrap();
        assert_eq!((frame.kind, frame.stream), (FrameKind::Data, 2));
    }

    #[tokio::test]
    async fn frames_written_in_batches_arrive_whole_and_in_order() {
        let (client, server) = pair(b"secret", b"secret").await;
        let (client, mut server) = (client.unwrap(), server.unwrap());
        // Far more than a socket buffer holds, so that writes are partial and batches large.
        let frames = 300u64;
        let sender = client.sender.clone();
        let writer = tokio::spawn(async move {
            for i in 0..frames {
                let payload = vec![i as u8; (i as usize * 7919) % (256 << 10)];
                sender
                    .send(Frame::new(FrameKind::Data, i, payload))
                    .await
                    .unwrap();
                if i % 50 == 0 {
                    sender
                        .send(Frame::new(
                            FrameKind::Credit,
                            i,
                            7u64.to_le_bytes().to_vec(),
                        ))
                        .await
                        .unwrap();
                }
            }
        });
        let mut data = 0;
        while data < frames {
            let frame = server.incoming.next().await.unwrap();
            if frame.kind == FrameKind::Credit {
                assert_eq!(&frame.payload[..], &7u64.to_le_bytes());
                continue;
            }
            assert_eq!(frame.stream, data);
            assert_eq!(frame.payload.len(), (data as usize * 7919) % (256 << 10));
            assert!(frame.payload.iter().all(|&b| b == data as u8));
            data += 1;
        }
        writer.await.unwrap();
    }

    /// Queues `frames` data frames of 256 KiB on stream 1 of `connection`, counted by `meter`.
    async fn queue_metered(connection: &Connection, meter: &Arc<SendMeter>, frames: usize) {
        for _ in 0..frames {
            let mut frame = Frame::new(FrameKind::Data, 1, vec![0u8; 256 << 10]);
            frame.charge = Charge::new(meter, 256 << 10);
            connection.sender.send(frame).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_frame_sent_ahead_overtakes_queued_data_and_a_meter_counts_it_until_written() {
        let (client, server) = pair(b"secret", b"secret").await;
        let (client, mut server) = (client.unwrap(), server.unwrap());
        let meter = Arc::new(SendMeter::new());
        // 64 MiB, more than the sockets hold while the server reads nothing.
        queue_metered(&client, &meter, 256).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let waiting = meter.backlog();
        assert!(waiting > 16 << 20, "{waiting}");
        let ahead = Frame::new(FrameKind::Data, 3, vec![7u8]);
        client.sender.send_ahead(ahead).await.unwrap();
        let mut before = 0;
        loop {
            let frame = server.incoming.next().await.unwrap();
            if frame.stream == 3 {
                break;
            }
            before += 1;
        }
        // It went out after what had left the queue, not after what waited in it.
        assert!(
            before < 256 - waiting as usize / (256 << 10) + 8,
            "{before}"
        );
        for _ in before..256 {
            server.incoming.next().await.unwrap();
        }
        assert_eq!(meter.backlog(), 0);
    }

    #[tokio::test]
    async fn a_frame_read_with_the_handshake_is_delivered() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let secret = Secret::new(b"secret");
        let accepting = secret.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            Connection::accept(stream, &accepting, &Handle::current()).await
        });
        // A client that sends its first frame in the same write as its last of the handshake, so
        // that the server reads both at once.
        let mut client = Framed::new(
            TcpStream::connect(address).await.unwrap(),
            FrameCodec::handshake(),
        );
        let client_nonce = nonce().unwrap();
        let hello = Hello {
            nonce: client_nonce.clone(),
            proof: vec![],
        };
        client
            .send(Frame::control(FrameKind::Hello, &hello))
            .await
            .unwrap();
        let hello: Hello = next_frame(&mut client, FrameKind::Hello)
            .await
            .unwrap()
            .decode_message()
            .unwrap();
        let proof = secret.proof(b"client", &hello.nonce, &client_nonce);
        client
            .feed(Frame::control(FrameKind::HelloAck, &HelloAck { proof }))
            .await
            .unwrap();
        client
            .feed(Frame::new(FrameKind::Data, 3, vec![9u8]))
            .await
            .unwrap();
        client.flush().await.unwrap();
        let mut server = server.await.unwrap().unwrap();
        // Without the frame decoded at once, the server waits for bytes that never come.
        let frame = tokio::time::timeout(Duration::from_secs(5), server.incoming.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((frame.kind, frame.stream), (FrameKind::Data, 3));
    }

    #[tokio::test]
    async fn a_wrong_secret_is_refused_on_both_ends() {
        let (client, server) = pair(b"secret", b"other").await;
        assert!(matches!(client, Err(MeshError::Authentication(_))));
        assert!(server.is_err());
    }

    #[tokio::test]
    async fn frames_above_the_handshake_limit_pass_once_authenticated() {
        let (client, server) = pair(b"secret", b"secret").await;
        let (client, mut server) = (client.unwrap(), server.unwrap());
        let payload = vec![1u8; 64 << 10];
        client
            .sender
            .send(Frame::new(FrameKind::Data, 1, payload.clone()))
            .await
            .unwrap();
        assert_eq!(server.incoming.next().await.unwrap().payload, payload);
    }

    #[tokio::test]
    async fn a_peer_declaring_an_oversized_handshake_frame_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let server = tokio::spawn(async move {
            Connection::accept(stream, &Secret::new(b"secret"), &Handle::current()).await
        });
        // The header alone, declaring the largest payload a frame may have after the handshake.
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(&(MAX_FRAME_PAYLOAD as u32).to_le_bytes());
        header.push(FrameKind::Hello as u8);
        header.resize(HEADER_LEN, 0);
        client.write_all(&header).await.unwrap();
        let error = server.await.unwrap().unwrap_err();
        assert!(
            matches!(&error, MeshError::Protocol(message) if message.contains("exceeds 1024")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_listener_authenticates_a_limited_number_of_connections_at_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let secret = Secret::new(b"secret");
        let (served, mut outcomes) = mpsc::unbounded_channel();
        let serve = move |connection: MeshResult<Connection>, _: SocketAddr| {
            let served = served.clone();
            async move {
                let _ = served.send(connection.is_ok());
            }
        };
        tokio::spawn(accept_limited(
            listener,
            secret.clone(),
            Handle::current(),
            1,
            serve,
        ));
        // A peer that never says hello holds the only handshake slot.
        let silent = TcpStream::connect(address).await.unwrap();
        let client =
            tokio::spawn(
                async move { Connection::connect(address, &secret, &Handle::current()).await },
            );
        let waited = tokio::time::timeout(Duration::from_millis(200), outcomes.recv()).await;
        assert!(waited.is_err());
        assert!(!client.is_finished());
        // Its handshake fails once it leaves, and the waiting peer's goes ahead.
        drop(silent);
        assert_eq!(outcomes.recv().await, Some(false));
        assert_eq!(outcomes.recv().await, Some(true));
        assert!(client.await.unwrap().is_ok());
    }
}
