use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use bytes::{Bytes, BytesMut};
use tokio::sync::mpsc;

use super::{FLAG_MORE, INITIAL_WINDOW, Inner, MAX_WINDOW};
use crate::error::{MeshError, MeshResult};
use crate::frame::{Frame, FrameKind};
use crate::proto::ErrorMessage;

/// The consuming end of a stream. Dropping it before the end cancels the producer.
pub struct StreamReceiver {
    id: u64,
    inner: Arc<Inner>,
    frames: mpsc::UnboundedReceiver<MeshResult<Frame>>,
    allowance: Arc<AtomicI64>,
    pub(super) window: u64,
    unacknowledged: u64,
    waited_for_data: bool,
    was_backlogged: bool,
    /// Whether the consumer said how much it takes ([`StreamReceiver::expect`]): its window then
    /// grows no further.
    expected: bool,
    /// The frames of a message so far, while it continues; joined, in one copy, once it ends.
    pending: Option<Vec<Bytes>>,
    trailer: Bytes,
    finished: bool,
}

impl std::fmt::Debug for StreamReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamReceiver")
            .field("id", &self.id)
            .field("peer", &self.inner.peer)
            .field("window", &self.window)
            .finish()
    }
}

impl StreamReceiver {
    pub(super) fn new(
        id: u64,
        inner: Arc<Inner>,
        frames: mpsc::UnboundedReceiver<MeshResult<Frame>>,
        allowance: Arc<AtomicI64>,
    ) -> Self {
        Self {
            id,
            inner,
            frames,
            allowance,
            window: INITIAL_WINDOW,
            unacknowledged: 0,
            waited_for_data: false,
            was_backlogged: false,
            expected: false,
            pending: None,
            trailer: Bytes::new(),
            finished: false,
        }
    }

    /// Before starting a task with input, arrange to serve its one request.
    pub fn offer_input(&self) -> MeshResult<tokio::sync::oneshot::Receiver<super::StreamSender>> {
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut streams = self.inner.streams();
        let stream = streams
            .incoming
            .get_mut(&self.id)
            .ok_or(MeshError::Closed)?;
        stream.input = Some(send);
        Ok(receive)
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Lets the producer send `bytes` without waiting for credit, for a consumer that knows how
    /// much it asked for: grows the window to them, as far as [`MAX_WINDOW`] and the connection's
    /// budget allow, and grants the growth at once (as an HTTP/2 or QUIC receiver raises a
    /// stream's window up front). Send it after the frame that starts the stream.
    pub async fn expect(&mut self, bytes: u64) -> MeshResult<()> {
        self.expected = true;
        let wanted = bytes.min(MAX_WINDOW).saturating_sub(self.window);
        let growth = self.inner.reserve(wanted);
        if growth == 0 {
            return Ok(());
        }
        self.window += growth;
        self.allowance.fetch_add(growth as i64, Ordering::AcqRel);
        self.inner
            .sender
            .send(Frame::new(
                FrameKind::Credit,
                self.id,
                growth.to_le_bytes().to_vec(),
            ))
            .await
    }

    /// The payload of a clean end frame, empty until then.
    pub fn trailer(&self) -> &[u8] {
        &self.trailer
    }

    /// The next message, `None` at the end of the stream.
    pub async fn next(&mut self) -> Option<MeshResult<Bytes>> {
        if self.finished {
            return None;
        }
        let outcome = self.receive().await;
        if !matches!(outcome, Some(Ok(_))) {
            self.finished = true;
        }
        outcome
    }

    async fn receive(&mut self) -> Option<MeshResult<Bytes>> {
        loop {
            let frame = poll_fn(|cx| {
                let next = self.frames.poll_recv(cx);
                // A cooperative yield with frames queued is not a wait for data.
                if next.is_pending() && self.frames.is_empty() {
                    self.waited_for_data = true;
                }
                next
            })
            .await;
            let frame = match frame {
                Some(Ok(frame)) => frame,
                Some(Err(e)) => return Some(Err(e)),
                None => return Some(Err(MeshError::Closed)),
            };
            match frame.kind {
                FrameKind::Data => {
                    if let Err(e) = self.consumed(frame.payload.len() as u64).await {
                        return Some(Err(e));
                    }
                    if frame.flags & FLAG_MORE != 0 {
                        self.pending
                            .get_or_insert_with(Vec::new)
                            .push(frame.payload);
                        continue;
                    }
                    return Some(Ok(match self.pending.take() {
                        Some(mut parts) => {
                            parts.push(frame.payload);
                            join(&parts)
                        }
                        None => frame.payload,
                    }));
                }
                FrameKind::End if self.pending.is_none() => {
                    self.trailer = frame.payload;
                    return None;
                }
                FrameKind::End => {
                    return Some(Err(MeshError::Protocol(format!(
                        "stream {} ended inside a message",
                        self.id
                    ))));
                }
                _ => {
                    return Some(Err(match frame.decode_message::<ErrorMessage>() {
                        Ok(error) => MeshError::Remote(error),
                        Err(e) => e,
                    }));
                }
            }
        }
    }

    /// Grants credit once half the window has been consumed. A reader that ran dry grows its
    /// window. One backlogged for two intervals in a row retires credit, without retracting bytes
    /// that the producer may have sent.
    async fn consumed(&mut self, bytes: u64) -> MeshResult<()> {
        self.unacknowledged += bytes;
        if self.unacknowledged < self.window / 2 {
            return Ok(());
        }
        let mut credit = std::mem::take(&mut self.unacknowledged);
        let waited = std::mem::take(&mut self.waited_for_data);
        let backlogged = !waited && !self.frames.is_empty();
        if waited && !self.expected {
            let growth = self
                .inner
                .reserve(self.window.min(MAX_WINDOW - self.window));
            self.window += growth;
            credit += growth;
        } else if backlogged && self.was_backlogged && self.window > INITIAL_WINDOW {
            let retired = (self.window / 2).min(self.window - INITIAL_WINDOW);
            self.window -= retired;
            self.inner.release(retired);
            credit -= retired;
        }
        self.was_backlogged = backlogged;
        if credit == 0 {
            return Ok(());
        }
        // Allowed before the peer can learn of it.
        self.allowance.fetch_add(credit as i64, Ordering::AcqRel);
        self.inner
            .sender
            .send(Frame::new(
                FrameKind::Credit,
                self.id,
                credit.to_le_bytes().to_vec(),
            ))
            .await
    }
}

impl Drop for StreamReceiver {
    fn drop(&mut self) {
        self.inner.streams().incoming.remove(&self.id);
        self.inner.release(self.window - INITIAL_WINDOW);
        if !self.finished {
            self.inner
                .send_detached(Frame::new(FrameKind::Cancel, self.id, Bytes::new()));
        }
    }
}

/// `parts` in one buffer, copied once.
fn join(parts: &[Bytes]) -> Bytes {
    let mut message = BytesMut::with_capacity(parts.iter().map(Bytes::len).sum());
    for part in parts {
        message.extend_from_slice(part);
    }
    message.freeze()
}
