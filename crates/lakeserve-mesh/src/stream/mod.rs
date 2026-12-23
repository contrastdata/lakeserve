//! Streams multiplexed on one connection, with per-stream byte credits.
//!
//! The consumer opens a stream and names it in the frame that asks the peer to produce on it. The
//! producer may send [`INITIAL_WINDOW`] bytes before its first credit; the consumer grants what it
//! consumed once half its window is consumed. Readers that run dry can grow their window from a
//! shared budget, and readers with sustained backlog return excess credit to it. A slow consumer
//! stalls only its own producer, and a connection buffers at most the windows it granted.

mod receiver;
mod sender;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

pub use receiver::StreamReceiver;
pub use sender::StreamSender;
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::connection::{Connection, Incoming, QUEUE_FRAMES, Sender};
use crate::error::{MeshError, MeshResult};
use crate::frame::{Frame, FrameKind};

/// Bytes a producer may send on a new stream before its first credit.
const INITIAL_WINDOW: u64 = 256 << 10;
/// The largest window a stream grows to.
const MAX_WINDOW: u64 = 8 << 20;
/// Window growth beyond [`INITIAL_WINDOW`] that the streams of one connection hold together.
const CONNECTION_BUDGET: u64 = 64 << 20;
/// On a data frame: the message continues in the stream's next frame.
const FLAG_MORE: u8 = 1;

/// A frame that is not stream data. A frame that opens a stream comes with the stream's sender,
/// registered before the frame is delivered so that a cancellation following it is never lost.
#[derive(Debug)]
pub struct ControlFrame {
    pub frame: Frame,
    pub stream: Option<StreamSender>,
}

struct IncomingStream {
    /// If this task has input, only the peer producing this attempt's output can
    /// ask for it, once. Dropping the output closes the offer.
    input: Option<oneshot::Sender<StreamSender>>,
    frames: mpsc::UnboundedSender<MeshResult<Frame>>,
    /// Bytes the peer may still send on the stream.
    allowance: Arc<AtomicI64>,
}

/// A producer's credit, and its cancellation by the consumer or by the connection closing.
struct Outgoing {
    credits: Arc<Semaphore>,
    cancelled: CancellationToken,
}

impl Outgoing {
    fn cancel(&self) {
        self.credits.close();
        self.cancelled.cancel();
    }
}

#[derive(Default)]
struct Streams {
    closed: bool,
    incoming: HashMap<u64, IncomingStream>,
    outgoing: HashMap<u64, Outgoing>,
}

struct Inner {
    sender: Sender,
    peer: SocketAddr,
    runtime: Handle,
    next_stream: AtomicU64,
    streams: Mutex<Streams>,
    /// Window growth still available to this connection's incoming streams.
    budget: AtomicU64,
}

impl Inner {
    fn streams(&self) -> MutexGuard<'_, Streams> {
        // No update of the streams can panic halfway.
        self.streams.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes up to `wanted` bytes of window growth from the connection's budget.
    fn reserve(&self, wanted: u64) -> u64 {
        let mut available = self.budget.load(Ordering::Acquire);
        loop {
            let taken = wanted.min(available);
            match self.budget.compare_exchange_weak(
                available,
                available - taken,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return taken,
                Err(current) => available = current,
            }
        }
    }

    fn release(&self, bytes: u64) {
        self.budget.fetch_add(bytes, Ordering::AcqRel);
    }

    fn deliver(&self, frame: Frame) {
        let mut streams = self.streams();
        let id = frame.stream;
        // A stream the consumer dropped has had its producer cancelled.
        let Some(stream) = streams.incoming.get(&id) else {
            return;
        };
        let length = frame.payload.len() as i64;
        let over_credit = frame.kind == FrameKind::Data
            && stream.allowance.fetch_sub(length, Ordering::AcqRel) < length;
        if over_credit {
            // A peer that ignores credits is broken: fail the stream and drop the connection.
            let _ = stream.frames.send(Err(MeshError::Protocol(format!(
                "{} sent beyond its credit on stream {id}",
                self.peer
            ))));
            streams.incoming.remove(&id);
            self.sender.close();
        } else if stream.frames.send(Ok(frame)).is_err() {
            streams.incoming.remove(&id);
        }
    }

    fn credit(&self, frame: &Frame) {
        let credit = <[u8; 8]>::try_from(frame.payload.as_ref())
            .map(u64::from_le_bytes)
            .unwrap_or(u64::MAX);
        let mut streams = self.streams();
        if let Some(outgoing) = streams.outgoing.get(&frame.stream) {
            if credit <= MAX_WINDOW {
                outgoing.credits.add_permits(credit as usize);
            } else {
                log::warn!("{} granted an invalid credit of {credit} bytes", self.peer);
                outgoing.cancel();
                streams.outgoing.remove(&frame.stream);
            }
        }
    }

    fn cancel(&self, stream: u64) {
        if let Some(outgoing) = self.streams().outgoing.remove(&stream) {
            outgoing.cancel();
        }
    }

    fn close_all(&self) {
        let mut streams = self.streams();
        streams.closed = true;
        for (_, stream) in streams.incoming.drain() {
            let _ = stream.frames.send(Err(MeshError::Closed));
        }
        for (_, outgoing) in streams.outgoing.drain() {
            outgoing.cancel();
        }
    }

    /// Sends a frame from a destructor: without waiting, or from a task if the queue is full.
    fn send_detached(&self, frame: Frame) {
        if let Err(frame) = self.sender.try_send(frame) {
            let sender = self.sender.clone();
            self.runtime.spawn(async move { sender.send(frame).await });
        }
    }
}

/// Streams over one authenticated connection; cheap to clone.
#[derive(Clone)]
pub struct Mux {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Mux {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mux")
            .field("peer", &self.inner.peer)
            .finish()
    }
}

impl Mux {
    /// Takes over a connection: data frames go to their streams, other frames to the returned
    /// receiver. The connection closes when the peer closes it or on [`Mux::close`].
    pub fn new(connection: Connection) -> (Self, mpsc::Receiver<ControlFrame>) {
        Self::with_inline(connection, Some)
    }

    /// As [`Mux::new`], but `inline` first sees each frame bound for the receiver, in the task
    /// that reads the connection, and passes on those it returns: a frame it takes reaches it
    /// without waiting for another task to run. It must never wait, as the connection's every
    /// stream waits for it.
    pub fn with_inline(
        connection: Connection,
        inline: impl Fn(ControlFrame) -> Option<ControlFrame> + Send + 'static,
    ) -> (Self, mpsc::Receiver<ControlFrame>) {
        let Connection {
            peer,
            sender,
            incoming,
            runtime,
        } = connection;
        let inner = Arc::new(Inner {
            sender,
            peer,
            runtime: runtime.clone(),
            next_stream: AtomicU64::new(1),
            streams: Mutex::new(Streams::default()),
            budget: AtomicU64::new(CONNECTION_BUDGET),
        });
        let (control, control_rx) = mpsc::channel(QUEUE_FRAMES);
        runtime.spawn(route(Arc::clone(&inner), incoming, control, inline));
        (Self { inner }, control_rx)
    }

    /// Sends a frame that is not stream data.
    pub async fn send(&self, frame: Frame) -> MeshResult<()> {
        self.inner.sender.send(frame).await
    }

    /// Opens a stream for the peer to produce on; name its id in the frame that starts it.
    pub fn open(&self) -> StreamReceiver {
        let id = self.inner.next_stream.fetch_add(1, Ordering::Relaxed);
        let (frames, frames_rx) = mpsc::unbounded_channel();
        let allowance = Arc::new(AtomicI64::new(INITIAL_WINDOW as i64));
        let mut streams = self.inner.streams();
        if streams.closed {
            let _ = frames.send(Err(MeshError::Closed));
        } else {
            let incoming = IncomingStream {
                input: None,
                frames,
                allowance: Arc::clone(&allowance),
            };
            streams.incoming.insert(id, incoming);
        }
        drop(streams);
        StreamReceiver::new(id, Arc::clone(&self.inner), frames_rx, allowance)
    }

    /// Closes the connection; open streams fail with [`MeshError::Closed`].
    pub fn close(&self) {
        self.inner.sender.close();
    }

    pub fn is_closed(&self) -> bool {
        self.inner.streams().closed
    }

    pub fn same_connection(&self, other: &Mux) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

/// Reads and routes a connection's incoming frames: data to its stream, credits and cancellations
/// to the producers, and the rest through `inline` to the layer above.
async fn route(
    inner: Arc<Inner>,
    mut frames: Incoming,
    control: mpsc::Sender<ControlFrame>,
    inline: impl Fn(ControlFrame) -> Option<ControlFrame>,
) {
    while let Some(frame) = frames.next().await {
        match frame.kind {
            FrameKind::Data | FrameKind::End | FrameKind::Error if frame.stream != 0 => {
                inner.deliver(frame)
            }
            FrameKind::TaskInput => {
                let sender = StreamSender::register(&inner, frame.stream);
                // Send or drop outside the lock. Dropping a sender unregisters it.
                let offer = <[u8; 8]>::try_from(frame.payload.as_ref())
                    .ok()
                    .and_then(|id| {
                        inner
                            .streams()
                            .incoming
                            .get_mut(&u64::from_le_bytes(id))?
                            .input
                            .take()
                    });
                if let Some(offer) = offer {
                    let _ = offer.send(sender);
                }
            }
            FrameKind::Credit => inner.credit(&frame),
            FrameKind::Cancel => inner.cancel(frame.stream),
            kind => {
                let stream = (kind.opens_stream() && frame.stream != 0)
                    .then(|| StreamSender::register(&inner, frame.stream));
                // A consumer that is gone drops the frame, and with it the stream.
                if let Some(frame) = inline(ControlFrame { frame, stream }) {
                    let _ = control.send(frame).await;
                }
            }
        }
    }
    inner.close_all();
    inner.sender.close();
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use futures::FutureExt;
    use tokio::net::TcpListener;

    use super::*;
    use crate::connection::Secret;
    use crate::proto::{ErrorKind, ErrorMessage};

    async fn connections() -> (Connection, Connection) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let secret = Secret::new(b"mesh");
        let server_secret = secret.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            Connection::accept(stream, &server_secret, &Handle::current())
                .await
                .unwrap()
        });
        let client = Connection::connect(address, &secret, &Handle::current())
            .await
            .unwrap();
        (client, server.await.unwrap())
    }

    type Side = (Mux, mpsc::Receiver<ControlFrame>);

    async fn pair() -> (Side, Side) {
        let (client, server) = connections().await;
        (Mux::new(client), Mux::new(server))
    }

    /// Opens a stream on `consumer` and asks the producer to start it.
    async fn start(
        consumer: &Mux,
        producer: &mut mpsc::Receiver<ControlFrame>,
    ) -> (StreamReceiver, StreamSender) {
        let receiver = consumer.open();
        let request = Frame::new(FrameKind::StartTask, receiver.id(), Bytes::new());
        consumer.send(request).await.unwrap();
        let request = producer.recv().await.unwrap();
        assert_eq!(request.frame.kind, FrameKind::StartTask);
        (receiver, request.stream.unwrap())
    }

    #[tokio::test]
    async fn task_input_is_scoped_to_one_attempt_and_has_independent_credit() {
        let ((consumer, _), (_worker, mut control)) = pair().await;
        let (mut output, mut task) = start(&consumer, &mut control).await;
        let offer = output.offer_input().unwrap();
        let mut input = task.request_input().await.unwrap();
        let mut upload = offer.await.unwrap();
        let mut duplicate = task.request_input().await.unwrap();
        assert!(duplicate.next().await.unwrap().is_err());
        let full = Bytes::from(vec![7; INITIAL_WINDOW as usize]);
        upload.send(full.clone()).await.unwrap();
        assert!(
            upload
                .send(Bytes::from_static(b"blocked"))
                .now_or_never()
                .is_none()
        );
        task.send(Bytes::from_static(b"result")).await.unwrap();
        assert_eq!(output.next().await.unwrap().unwrap(), &b"result"[..]);
        assert_eq!(input.next().await.unwrap().unwrap(), full);
        drop(input);
        upload.cancellation().cancelled().await;
        task.finish().await.unwrap();
        assert!(output.next().await.is_none());

        let (output, task) = start(&consumer, &mut control).await;
        let offer = output.offer_input().unwrap();
        drop(output);
        assert!(offer.await.is_err());
        let mut late = task.request_input().await.unwrap();
        assert!(late.next().await.unwrap().is_err());
    }

    #[tokio::test]
    async fn frames_taken_inline_skip_the_receiver_and_their_streams_still_work() {
        let (client, server) = connections().await;
        let (consumer, _) = Mux::new(client);
        let (taken, mut senders) = mpsc::unbounded_channel();
        let (_producer, mut control) =
            Mux::with_inline(server, move |frame: ControlFrame| match frame.frame.kind {
                FrameKind::BlockRead => {
                    let _ = taken.send(frame.stream);
                    None
                }
                _ => Some(frame),
            });
        let mut read = consumer.open();
        let request = Frame::new(FrameKind::BlockRead, read.id(), Bytes::new());
        consumer.send(request).await.unwrap();
        let task = consumer.open();
        let request = Frame::new(FrameKind::StartTask, task.id(), Bytes::new());
        consumer.send(request).await.unwrap();
        // Only the frame not taken reaches the receiver.
        let passed = control.recv().await.unwrap();
        assert_eq!(passed.frame.kind, FrameKind::StartTask);
        let mut sender = senders.recv().await.unwrap().unwrap();
        sender.send(Bytes::from_static(b"block")).await.unwrap();
        sender.finish().await.unwrap();
        assert_eq!(read.next().await.unwrap().unwrap(), &b"block"[..]);
        assert!(read.next().await.is_none());
    }

    #[tokio::test]
    async fn only_a_streams_first_short_message_goes_ahead_and_metered_data_is_counted() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut receiver, mut sender) = start(&consumer, &mut control).await;
        let meter = Arc::new(crate::SendMeter::new());
        sender.meter(&meter);
        let body = Bytes::from(vec![5u8; 3 << 20]);
        receiver.expect(2 + body.len() as u64).await.unwrap();
        sender.send_ahead(Bytes::from_static(&[1])).await.unwrap();
        // Not the first message: sent in turn, after the body.
        sender.send(body.clone()).await.unwrap();
        sender.send_ahead(Bytes::from_static(&[2])).await.unwrap();
        sender.finish().await.unwrap();
        assert_eq!(receiver.next().await.unwrap().unwrap(), &[1u8][..]);
        assert_eq!(receiver.next().await.unwrap().unwrap(), body);
        assert_eq!(receiver.next().await.unwrap().unwrap(), &[2u8][..]);
        assert!(receiver.next().await.is_none());
        // Received, so written.
        assert_eq!(meter.backlog(), 0);
    }

    #[tokio::test]
    async fn only_a_clean_end_delivers_a_trailer() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut receiver, mut sender) = start(&consumer, &mut control).await;
        sender.send(Bytes::from_static(b"data")).await.unwrap();
        sender
            .finish_with(Bytes::from_static(b"cost"))
            .await
            .unwrap();
        assert_eq!(receiver.next().await.unwrap().unwrap(), &b"data"[..]);
        assert!(receiver.trailer().is_empty());
        assert!(receiver.next().await.is_none());
        assert_eq!(receiver.trailer(), b"cost");

        let (mut receiver, sender) = start(&consumer, &mut control).await;
        sender.finish().await.unwrap();
        assert!(receiver.next().await.is_none());
        assert!(receiver.trailer().is_empty());
    }

    #[tokio::test]
    async fn parts_share_credit_and_arrive_as_one_message() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut receiver, mut sender) = start(&consumer, &mut control).await;
        let head = Bytes::from_static(b"header");
        let body = Bytes::from(vec![42; INITIAL_WINDOW as usize * 2]);
        let parts = vec![head, Bytes::new(), body, Bytes::new()];
        let expected = parts.concat();
        let producer = tokio::spawn(async move {
            sender.send_parts(parts).await.unwrap();
            sender.send_parts(vec![]).await.unwrap();
            sender.send(Bytes::from_static(b"next")).await.unwrap();
            sender.finish().await.unwrap();
        });
        assert_eq!(receiver.next().await.unwrap().unwrap(), expected);
        assert!(receiver.next().await.unwrap().unwrap().is_empty());
        assert_eq!(receiver.next().await.unwrap().unwrap(), &b"next"[..]);
        assert!(receiver.next().await.is_none());
        producer.await.unwrap();
    }

    #[tokio::test]
    async fn long_messages_arrive_whole_and_in_order_before_the_end() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut receiver, mut sender) = start(&consumer, &mut control).await;
        let messages: Vec<Bytes> = (0..20u8)
            .map(|i| Bytes::from(vec![i; usize::from(i) * 100_000 + 1]))
            .collect();
        let sent = messages.clone();
        let producer = tokio::spawn(async move {
            for message in sent {
                sender.send(message).await.unwrap();
            }
            sender.finish().await.unwrap();
        });
        let mut received = vec![];
        while let Some(message) = receiver.next().await {
            received.push(message.unwrap());
        }
        producer.await.unwrap();
        assert_eq!(received, messages);
        assert!(receiver.window > INITIAL_WINDOW);
    }

    #[tokio::test]
    async fn a_consumer_that_expects_a_message_lets_it_be_sent_without_waiting_for_credit() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut receiver, mut sender) = start(&consumer, &mut control).await;
        let message = Bytes::from(vec![3u8; 3 * INITIAL_WINDOW as usize + 5]);
        receiver.expect(message.len() as u64).await.unwrap();
        let expected = receiver.window;
        // All of it goes out before the consumer reads any of it.
        tokio::time::timeout(Duration::from_secs(10), sender.send(message.clone()))
            .await
            .unwrap()
            .unwrap();
        sender.finish().await.unwrap();
        assert_eq!(receiver.next().await.unwrap().unwrap(), message);
        assert!(receiver.next().await.is_none());
        // Its window grew no further than it asked.
        assert_eq!(receiver.window, expected);
        // The window grows no further than the largest, and returns its growth when dropped.
        let (mut large, _) = start(&consumer, &mut control).await;
        large.expect(4 * MAX_WINDOW).await.unwrap();
        assert_eq!(large.window, MAX_WINDOW);
        drop((large, receiver));
        assert_eq!(
            consumer.inner.budget.load(Ordering::Acquire),
            CONNECTION_BUDGET
        );
    }

    #[tokio::test]
    async fn a_producer_waits_for_credit_without_stalling_other_streams() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut slow, mut slow_sender) = start(&consumer, &mut control).await;
        let (mut fast, mut fast_sender) = start(&consumer, &mut control).await;
        let window = Bytes::from(vec![7u8; INITIAL_WINDOW as usize]);
        slow_sender.send(window.clone()).await.unwrap();
        assert!(
            slow_sender
                .send(Bytes::from_static(b"x"))
                .now_or_never()
                .is_none(),
            "the slow producer must wait for credit"
        );

        let reader = tokio::spawn(async move {
            let mut count = 0;
            while let Some(message) = fast.next().await {
                assert_eq!(message.unwrap().len(), INITIAL_WINDOW as usize);
                count += 1;
            }
            count
        });
        for _ in 0..16 {
            fast_sender.send(window.clone()).await.unwrap();
        }
        fast_sender.finish().await.unwrap();
        assert_eq!(reader.await.unwrap(), 16);

        // Consuming the slow stream grants credit again.
        assert_eq!(slow.next().await.unwrap().unwrap(), window);
        slow_sender.send(Bytes::from_static(b"x")).await.unwrap();
        assert_eq!(
            slow.next().await.unwrap().unwrap(),
            Bytes::from_static(b"x")
        );
    }

    #[tokio::test]
    async fn a_backlogged_reader_returns_growth_while_its_stream_is_open() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (mut reader, mut writer) = start(&consumer, &mut control).await;
        let message = Bytes::from(vec![1; 4 * MAX_WINDOW as usize]);
        let (sent, received) = tokio::join!(writer.send(message.clone()), reader.next());
        sent.unwrap();
        assert_eq!(received.unwrap().unwrap(), message);
        assert!(reader.window > INITIAL_WINDOW);

        let part = Bytes::from(vec![2; INITIAL_WINDOW as usize / 2]);
        let allowance = Arc::clone(&consumer.inner.streams().incoming[&reader.id()].allowance);
        let data = part.clone();
        let caught_up = CancellationToken::new();
        let stop = caught_up.clone();
        let producer = tokio::spawn(async move {
            while !stop.is_cancelled() {
                writer.send(data.clone()).await.unwrap();
            }
            writer.send(Bytes::from_static(b"drained")).await.unwrap();
            writer
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            for _ in 0..512 {
                // Read only after the sender filled its outstanding window.
                while allowance.load(Ordering::Acquire) != 0 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(reader.next().await.unwrap().unwrap(), part);
                if reader.window == INITIAL_WINDOW {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(reader.window, INITIAL_WINDOW);
        assert_eq!(
            consumer.inner.budget.load(Ordering::Acquire),
            CONNECTION_BUDGET
        );
        caught_up.cancel();
        while reader.next().await.unwrap().unwrap() != Bytes::from_static(b"drained") {}
        let mut writer = producer.await.unwrap();
        let (received, sent) = tokio::join!(biased; reader.next(), writer.send(message.clone()));
        sent.unwrap();
        assert_eq!(received.unwrap().unwrap(), message);
        assert!(reader.window > INITIAL_WINDOW);
        drop(reader);
        assert_eq!(
            consumer.inner.budget.load(Ordering::Acquire),
            CONNECTION_BUDGET
        );
    }

    #[tokio::test]
    async fn dropping_the_receiver_cancels_the_producer() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (receiver, mut sender) = start(&consumer, &mut control).await;
        drop(receiver);
        let error = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Err(e) = sender.send(Bytes::from(vec![0u8; 64 << 10])).await {
                    return e;
                }
            }
        })
        .await
        .unwrap();
        assert!(matches!(error, MeshError::Cancelled));
        assert!(sender.is_cancelled());
    }

    #[tokio::test]
    async fn a_producer_without_output_learns_of_cancellation() {
        let ((consumer, _), (_producer, mut control)) = pair().await;
        let (receiver, sender) = start(&consumer, &mut control).await;
        drop(receiver);
        tokio::time::timeout(Duration::from_secs(5), sender.cancellation().cancelled())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn producer_errors_and_lost_connections_fail_streams() {
        let ((consumer, _), (producer, mut control)) = pair().await;
        let (mut failed, sender) = start(&consumer, &mut control).await;
        let error = ErrorMessage {
            retryable: false,
            message: "out of memory".to_string(),
            kind: ErrorKind::ResourcesExhausted.into(),
        };
        sender.fail(error).await.unwrap();
        let error = failed.next().await.unwrap().unwrap_err();
        assert!(error.is_resources_exhausted() && !error.is_retryable());
        assert!(failed.next().await.is_none());

        let (mut dropped, sender) = start(&consumer, &mut control).await;
        drop(sender);
        let error = dropped.next().await.unwrap().unwrap_err();
        assert!(error.is_retryable() && !error.is_resources_exhausted());

        let (mut lost, _sender) = start(&consumer, &mut control).await;
        producer.close();
        assert!(matches!(lost.next().await, Some(Err(MeshError::Closed))));
        assert!(consumer.is_closed());
        assert!(matches!(
            consumer.open().next().await,
            Some(Err(MeshError::Closed))
        ));
    }

    #[tokio::test]
    async fn a_peer_that_ignores_credit_is_disconnected() {
        let (client, raw) = connections().await;
        let (consumer, _control) = Mux::new(client);
        let mut receiver = consumer.open();
        let flood = Frame::new(
            FrameKind::Data,
            receiver.id(),
            vec![0u8; INITIAL_WINDOW as usize + 1],
        );
        raw.sender.send(flood).await.unwrap();
        assert!(matches!(
            receiver.next().await,
            Some(Err(MeshError::Protocol(_)))
        ));
    }
}
