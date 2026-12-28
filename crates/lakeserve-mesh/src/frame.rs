//! The mesh wire format: a 16-byte little-endian header followed by the payload.
//!
//! ```text
//! u32 payload length | u8 kind | u8 flags | u16 reserved | u64 stream | payload
//! ```
//! Stream 0 carries connection-level messages.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::{MeshError, MeshResult};
use crate::meter::Charge;

pub(crate) const HEADER_LEN: usize = 16;

/// The largest payload of any frame; control frames such as stage plans may be large.
pub(crate) const MAX_FRAME_PAYLOAD: usize = 64 << 20;

/// The largest payload a peer may declare before it has proved that it knows the mesh's secret.
/// A `Hello` carries two 32-byte values and a `HelloAck` one, under 70 bytes encoded; 1 KiB leaves
/// room for added fields while an unauthenticated peer can make a node buffer no more than that.
pub(crate) const MAX_HANDSHAKE_PAYLOAD: usize = 1 << 10;

/// The largest data payload, so that a small result never waits long behind a large one.
pub(crate) const MAX_DATA_FRAME: usize = 256 << 10;

/// What a frame carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    Hello = 1,
    HelloAck = 2,
    Register = 3,
    Registered = 4,
    Heartbeat = 5,
    StartTask = 6,
    Data = 7,
    End = 8,
    Credit = 9,
    Cancel = 10,
    Error = 11,
    ShuffleRead = 12,
    RuntimeFilter = 13,
    EndQuery = 14,
    WarmFiles = 15,
    Observations = 16,
    StageMetrics = 17,
    BlockRead = 18,
    /// A worker asks its coordinator for files of a steered scan.
    WorkRequest = 19,
    /// The coordinator asks a worker to give up files of a steered scan.
    WorkRelease = 20,
    /// A task requests its input on a new stream, naming its output stream.
    TaskInput = 21,
}

impl TryFrom<u8> for FrameKind {
    type Error = MeshError;

    fn try_from(value: u8) -> MeshResult<Self> {
        use FrameKind::*;
        Ok(match value {
            1 => Hello,
            2 => HelloAck,
            3 => Register,
            4 => Registered,
            5 => Heartbeat,
            6 => StartTask,
            7 => Data,
            8 => End,
            9 => Credit,
            10 => Cancel,
            11 => Error,
            12 => ShuffleRead,
            13 => RuntimeFilter,
            14 => EndQuery,
            15 => WarmFiles,
            16 => Observations,
            17 => StageMetrics,
            18 => BlockRead,
            19 => WorkRequest,
            20 => WorkRelease,
            21 => TaskInput,
            other => return Err(MeshError::Protocol(format!("unknown frame kind {other}"))),
        })
    }
}

impl FrameKind {
    /// Whether the frame is written ahead of queued data; a stream's end and error queue behind
    /// its data so that they cannot overtake it.
    pub(crate) fn is_control(self) -> bool {
        !matches!(self, FrameKind::Data | FrameKind::End | FrameKind::Error)
    }

    /// Whether the frame asks the peer to produce on the stream it names.
    pub(crate) fn opens_stream(self) -> bool {
        matches!(
            self,
            FrameKind::StartTask
                | FrameKind::ShuffleRead
                | FrameKind::BlockRead
                | FrameKind::WorkRequest
                | FrameKind::WorkRelease
                | FrameKind::TaskInput
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: FrameKind,
    pub(crate) flags: u8,
    pub(crate) stream: u64,
    pub(crate) payload: Bytes,
    /// The meter that counts the payload until it is written; local, not sent.
    pub(crate) charge: Charge,
}

impl Frame {
    pub fn new(kind: FrameKind, stream: u64, payload: impl Into<Bytes>) -> Self {
        Self {
            kind,
            flags: 0,
            stream,
            payload: payload.into(),
            charge: Charge::default(),
        }
    }

    /// A connection-level frame carrying `message`.
    pub fn control(kind: FrameKind, message: &impl prost::Message) -> Self {
        Self::new(kind, 0, message.encode_to_vec())
    }

    pub fn decode_message<M: prost::Message + Default>(&self) -> MeshResult<M> {
        M::decode(self.payload.clone())
            .map_err(|e| MeshError::Protocol(format!("invalid {:?} payload: {e}", self.kind)))
    }

    /// The header that goes before the frame's payload on the wire.
    pub(crate) fn header(&self) -> MeshResult<[u8; HEADER_LEN]> {
        let length = self.payload.len();
        if length > MAX_FRAME_PAYLOAD {
            return Err(MeshError::Protocol(format!(
                "frame payload of {length} bytes exceeds {MAX_FRAME_PAYLOAD}"
            )));
        }
        let mut header = [0u8; HEADER_LEN];
        header[..4].copy_from_slice(&(length as u32).to_le_bytes());
        header[4] = self.kind as u8;
        header[5] = self.flags;
        header[8..].copy_from_slice(&self.stream.to_le_bytes());
        Ok(header)
    }
}

/// Encodes frames, and decodes those whose declared payload is at most `max_payload` bytes,
/// failing on a larger one before reserving room for it.
#[derive(Debug)]
pub(crate) struct FrameCodec {
    pub(crate) max_payload: usize,
}

impl FrameCodec {
    /// A codec for the handshake, which decodes only frames of up to [`MAX_HANDSHAKE_PAYLOAD`].
    pub(crate) fn handshake() -> Self {
        Self {
            max_payload: MAX_HANDSHAKE_PAYLOAD,
        }
    }
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self {
            max_payload: MAX_FRAME_PAYLOAD,
        }
    }
}

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = MeshError;

    fn decode(&mut self, src: &mut BytesMut) -> MeshResult<Option<Frame>> {
        if src.len() < HEADER_LEN {
            return Ok(None);
        }
        let length = u32::from_le_bytes([src[0], src[1], src[2], src[3]]) as usize;
        if length > self.max_payload {
            return Err(MeshError::Protocol(format!(
                "frame payload of {length} bytes exceeds {}",
                self.max_payload
            )));
        }
        if src.len() < HEADER_LEN + length {
            src.reserve(HEADER_LEN + length - src.len());
            return Ok(None);
        }
        let mut header = src.split_to(HEADER_LEN);
        header.advance(4);
        let kind = FrameKind::try_from(header.get_u8())?;
        let flags = header.get_u8();
        header.advance(2);
        let stream = header.get_u64_le();
        let payload = src.split_to(length).freeze();
        Ok(Some(Frame {
            kind,
            flags,
            stream,
            payload,
            charge: Charge::default(),
        }))
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = MeshError;

    fn encode(&mut self, frame: Frame, dst: &mut BytesMut) -> MeshResult<()> {
        let header = frame.header()?;
        dst.reserve(HEADER_LEN + frame.payload.len());
        dst.put_slice(&header);
        dst.put_slice(&frame.payload);
        Ok(())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip_and_split_reads_wait_for_the_rest() {
        let mut codec = FrameCodec::default();
        let mut buf = BytesMut::new();
        let frames = [
            Frame::new(FrameKind::Data, 7, vec![1u8, 2, 3]),
            Frame::new(FrameKind::End, 7, Bytes::new()),
            Frame::new(FrameKind::Heartbeat, 0, vec![9u8; 1000]),
        ];
        for frame in frames.clone() {
            codec.encode(frame, &mut buf).unwrap();
        }
        // Fed one byte at a time, every frame decodes exactly once, in order.
        let all = buf.split().freeze();
        let mut decoded = vec![];
        let mut input = BytesMut::new();
        for byte in all.iter() {
            input.put_u8(*byte);
            while let Some(frame) = codec.decode(&mut input).unwrap() {
                decoded.push(frame);
            }
        }
        assert_eq!(decoded, frames);
    }

    #[test]
    fn oversized_and_unknown_frames_are_rejected() {
        let mut codec = FrameCodec::default();
        let mut buf = BytesMut::new();
        buf.put_u32_le(u32::MAX);
        buf.put_bytes(0, HEADER_LEN - 4);
        assert!(codec.decode(&mut buf).is_err());
        let mut buf = BytesMut::new();
        buf.put_u32_le(0);
        buf.put_u8(200);
        buf.put_bytes(0, HEADER_LEN - 5);
        assert!(codec.decode(&mut buf).is_err());
    }

    #[test]
    fn a_handshake_frame_above_its_limit_fails_on_its_header_alone() {
        let mut codec = FrameCodec::handshake();
        let mut buf = BytesMut::new();
        buf.put_u32_le(MAX_FRAME_PAYLOAD as u32);
        buf.put_u8(FrameKind::Hello as u8);
        buf.put_bytes(0, HEADER_LEN - 5);
        let error = codec.decode(&mut buf).unwrap_err();
        assert!(
            matches!(&error, MeshError::Protocol(message) if message.contains("exceeds 1024")),
            "{error}"
        );
        // No room was reserved for the declared payload.
        assert!(buf.capacity() < MAX_HANDSHAKE_PAYLOAD);
    }

    #[test]
    fn a_handshake_frame_within_its_limit_decodes() {
        let mut codec = FrameCodec::handshake();
        let mut buf = BytesMut::new();
        let frame = Frame::new(FrameKind::Hello, 0, vec![7u8; MAX_HANDSHAKE_PAYLOAD]);
        codec.encode(frame.clone(), &mut buf).unwrap();
        assert_eq!(codec.decode(&mut buf).unwrap(), Some(frame));
    }
}
