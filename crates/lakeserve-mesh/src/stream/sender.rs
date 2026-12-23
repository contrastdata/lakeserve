use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{FLAG_MORE, INITIAL_WINDOW, Inner, Outgoing};
use crate::error::{MeshError, MeshResult};
use crate::frame::{Frame, FrameKind, MAX_DATA_FRAME};
use crate::meter::{Charge, SendMeter};
use crate::proto::ErrorMessage;

/// The longest message [`StreamSender::send_ahead`] sends ahead of queued data.
const MAX_AHEAD: usize = 4 << 10;

/// The producing end of a stream. Dropping it without [`StreamSender::finish`] fails the stream.
pub struct StreamSender {
    id: u64,
    inner: Arc<Inner>,
    credits: Arc<Semaphore>,
    cancelled: CancellationToken,
    finished: bool,
    /// Whether a message was sent yet: only a stream's first may go ahead of queued data.
    sent: bool,
    /// What counts the stream's data until its connection writes it.
    meter: Option<Arc<SendMeter>>,
}

impl std::fmt::Debug for StreamSender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamSender")
            .field("id", &self.id)
            .field("peer", &self.inner.peer)
            .finish()
    }
}

impl StreamSender {
    pub(super) fn register(inner: &Arc<Inner>, id: u64) -> Self {
        let outgoing = Outgoing {
            credits: Arc::new(Semaphore::new(INITIAL_WINDOW as usize)),
            cancelled: CancellationToken::new(),
        };
        let (credits, cancelled) = (Arc::clone(&outgoing.credits), outgoing.cancelled.clone());
        let mut streams = inner.streams();
        if streams.closed {
            outgoing.cancel();
        } else {
            streams.outgoing.insert(id, outgoing);
        }
        drop(streams);
        Self {
            id,
            inner: Arc::clone(inner),
            credits,
            cancelled,
            finished: false,
            sent: false,
            meter: None,
        }
    }

    /// The address of the peer the stream goes to.
    pub fn peer(&self) -> std::net::SocketAddr {
        self.inner.peer
    }

    /// Counts the stream's data on `meter` from its connection's queues until written.
    pub fn meter(&mut self, meter: &Arc<SendMeter>) {
        self.meter = Some(Arc::clone(meter));
    }

    /// Sends a short message of no more than [`MAX_AHEAD`] bytes as the stream's first, ahead of
    /// the data of other streams queued on the connection before it, as an answer that the reader
    /// waits on to decide what to do next should be. Sends it in turn otherwise.
    pub async fn send_ahead(&mut self, message: Bytes) -> MeshResult<()> {
        if self.sent || message.is_empty() || message.len() > MAX_AHEAD {
            return self.send(message).await;
        }
        self.sent = true;
        let length = self.take_credit(message.len()).await?;
        if length < message.len() {
            // Less credit than so short a message takes: the rest follows in turn.
            let mut rest = message;
            let first = rest.split_to(length);
            let mut frame = Frame::new(FrameKind::Data, self.id, first);
            frame.flags = FLAG_MORE;
            self.inner.sender.send_ahead(frame).await?;
            return self.send_rest(rest, false).await;
        }
        let frame = Frame::new(FrameKind::Data, self.id, message);
        self.inner.sender.send_ahead(frame).await
    }

    /// Pull this task's input over the same connection, with its own credits and cancellation.
    pub async fn request_input(&self) -> MeshResult<super::StreamReceiver> {
        let mux = super::Mux {
            inner: Arc::clone(&self.inner),
        };
        let receiver = mux.open();
        mux.send(Frame::new(
            FrameKind::TaskInput,
            receiver.id(),
            self.id.to_le_bytes().to_vec(),
        ))
        .await?;
        Ok(receiver)
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Whether the consumer cancelled the stream or the connection closed.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.is_cancelled()
    }

    /// Cancelled with the stream, for producers that may go a long time without sending.
    pub fn cancellation(&self) -> CancellationToken {
        self.cancelled.clone()
    }

    /// Sends one message, waiting for credit as needed; long messages span several frames.
    pub async fn send(&mut self, message: Bytes) -> MeshResult<()> {
        self.sent = true;
        self.send_rest(message, false).await
    }

    /// Sends the buffers as one message. Large Arrow buffers need not be
    /// copied into a contiguous message before splitting into frames.
    pub async fn send_parts(&mut self, parts: Vec<Bytes>) -> MeshResult<()> {
        let mut parts = parts.into_iter().filter(|b| !b.is_empty()).peekable();
        while let Some(part) = parts.next() {
            if parts.peek().is_none() {
                return self.send(part).await;
            }
            self.sent = true;
            self.send_rest(part, true).await?;
        }
        self.send(Bytes::new()).await
    }

    async fn send_rest(&mut self, message: Bytes, continues: bool) -> MeshResult<()> {
        let mut rest = message;
        loop {
            let length = self.take_credit(rest.len().min(MAX_DATA_FRAME)).await?;
            let chunk = rest.split_to(length);
            let more = !rest.is_empty();
            let mut frame = Frame::new(FrameKind::Data, self.id, chunk);
            if more || continues {
                frame.flags = FLAG_MORE;
            }
            if let Some(meter) = &self.meter {
                frame.charge = Charge::new(meter, frame.payload.len() as u64);
            }
            self.inner.sender.send(frame).await?;
            if !more {
                return Ok(());
            }
        }
    }

    /// Takes up to `wanted` bytes of credit, waiting only while there is none, so that a producer
    /// waits only once its window is used up.
    async fn take_credit(&self, wanted: usize) -> MeshResult<usize> {
        if wanted == 0 {
            return Ok(0);
        }
        let cancelled = |_| MeshError::Cancelled;
        self.credits.acquire().await.map_err(cancelled)?.forget();
        // This sender alone takes the stream's credit, so what is available stays.
        let extra = self.credits.available_permits().min(wanted - 1);
        if extra > 0 {
            self.credits
                .try_acquire_many(extra as u32)
                .map_err(|_| MeshError::Cancelled)?
                .forget();
        }
        Ok(1 + extra)
    }

    /// Ends the stream.
    pub async fn finish(self) -> MeshResult<()> {
        self.finish_with(Bytes::new()).await
    }

    /// Ends the stream with a small trailer on the end frame, outside the data window.
    pub async fn finish_with(mut self, trailer: Bytes) -> MeshResult<()> {
        self.finished = true;
        self.close(FrameKind::End, trailer).await
    }

    /// Fails the stream with `error`.
    pub async fn fail(mut self, error: ErrorMessage) -> MeshResult<()> {
        self.finished = true;
        self.close(FrameKind::Error, error.encode_to_vec().into())
            .await
    }

    async fn close(&self, kind: FrameKind, payload: Bytes) -> MeshResult<()> {
        self.inner.streams().outgoing.remove(&self.id);
        if self.is_cancelled() {
            return Err(MeshError::Cancelled);
        }
        self.inner
            .sender
            .send(Frame::new(kind, self.id, payload))
            .await
    }
}

impl Drop for StreamSender {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.inner.streams().outgoing.remove(&self.id);
        if !self.is_cancelled() {
            let error = ErrorMessage {
                retryable: true,
                message: "the producer stopped without ending the stream".to_string(),
                ..Default::default()
            };
            self.inner
                .send_detached(Frame::new(FrameKind::Error, self.id, error.encode_to_vec()));
        }
    }
}
