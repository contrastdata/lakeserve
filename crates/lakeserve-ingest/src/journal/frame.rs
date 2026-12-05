//! The frame of a journal: a fixed header, then the payload.
//!
//! | bytes | field |
//! |---|---|
//! | 0..4 | magic `LSJ1` |
//! | 4..6 | format version |
//! | 6 | payload kind |
//! | 7 | reserved, zero |
//! | 8..12 | payload length |
//! | 12..16 | rows in the payload |
//! | 16..24 | sequence |
//! | 24..32 | highest sequence that a sync had covered when the frame was written |
//! | 32..36 | CRC-32 of bytes 0..32 and the payload |
//!
//! Integers are little-endian.

pub(crate) const MAGIC: [u8; 4] = *b"LSJ1";
pub(crate) const VERSION: u16 = 1;
/// The bytes of a frame header.
pub const HEADER_LEN: usize = 36;
/// A payload that is one Arrow IPC stream: a schema and its record batches.
pub(crate) const KIND_ARROW_IPC: u8 = 1;

const CHECKED: usize = HEADER_LEN - 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FrameHeader {
    pub(crate) kind: u8,
    pub(crate) payload_len: u32,
    pub(crate) rows: u32,
    pub(crate) sequence: u64,
    pub(crate) synced_through: u64,
}

impl FrameHeader {
    pub(crate) fn frame_len(&self) -> usize {
        HEADER_LEN + self.payload_len as usize
    }
}

pub(crate) fn encode_header(header: &FrameHeader, payload: &[u8]) -> [u8; HEADER_LEN] {
    let mut bytes = [0u8; HEADER_LEN];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4..6].copy_from_slice(&VERSION.to_le_bytes());
    bytes[6] = header.kind;
    bytes[8..12].copy_from_slice(&header.payload_len.to_le_bytes());
    bytes[12..16].copy_from_slice(&header.rows.to_le_bytes());
    bytes[16..24].copy_from_slice(&header.sequence.to_le_bytes());
    bytes[24..32].copy_from_slice(&header.synced_through.to_le_bytes());
    let crc = checksum(&bytes[..CHECKED], payload);
    bytes[CHECKED..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn checksum(header: &[u8], payload: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(header);
    crc.update(payload);
    crc.finalize()
}

/// What the bytes at a frame boundary hold.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decoded<'a> {
    Frame {
        header: FrameHeader,
        payload: &'a [u8],
    },
    /// The bytes are not a whole frame with a matching checksum: a torn write or corruption.
    Damaged(&'static str),
    /// A whole frame with a matching checksum that this version cannot read.
    Unsupported(String),
}

/// Decodes the frame that starts `bytes`, which run to the end of the segment.
pub(crate) fn decode(bytes: &[u8]) -> Decoded<'_> {
    let Some((header, rest)) = bytes.split_first_chunk::<HEADER_LEN>() else {
        return Decoded::Damaged("incomplete frame header");
    };
    if header[..4] != MAGIC {
        return Decoded::Damaged("no frame magic");
    }
    let payload_len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    let Some(payload) = rest.get(..payload_len as usize) else {
        return Decoded::Damaged("incomplete frame payload");
    };
    let crc = u32::from_le_bytes([header[32], header[33], header[34], header[35]]);
    if checksum(&header[..CHECKED], payload) != crc {
        return Decoded::Damaged("frame checksum mismatch");
    }
    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != VERSION {
        return Decoded::Unsupported(format!("frame format version {version}"));
    }
    if header[6] != KIND_ARROW_IPC || header[7] != 0 {
        return Decoded::Unsupported(format!("frame kind {} with flags {}", header[6], header[7]));
    }
    let u64_at = |at: usize| {
        let mut value = [0u8; 8];
        value.copy_from_slice(&header[at..at + 8]);
        u64::from_le_bytes(value)
    };
    Decoded::Frame {
        header: FrameHeader {
            kind: header[6],
            payload_len,
            rows: u32::from_le_bytes([header[12], header[13], header[14], header[15]]),
            sequence: u64_at(16),
            synced_through: u64_at(24),
        },
        payload,
    }
}

/// The headers of the whole frames found anywhere in `bytes`, which need not start at a frame
/// boundary.
pub(crate) fn find_frames(bytes: &[u8]) -> Vec<FrameHeader> {
    let mut found = Vec::new();
    let mut at = 0;
    while let Some(position) = bytes[at..].windows(MAGIC.len()).position(|w| w == MAGIC) {
        let start = at + position;
        match decode(&bytes[start..]) {
            Decoded::Frame { header, .. } => {
                found.push(header);
                at = start + header.frame_len();
            }
            Decoded::Damaged(_) | Decoded::Unsupported(_) => at = start + 1,
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(sequence: u64, payload: &[u8]) -> Vec<u8> {
        let header = FrameHeader {
            kind: KIND_ARROW_IPC,
            payload_len: payload.len() as u32,
            rows: 3,
            sequence,
            synced_through: sequence.saturating_sub(1),
        };
        let mut bytes = encode_header(&header, payload).to_vec();
        bytes.extend_from_slice(payload);
        bytes
    }

    #[test]
    fn a_frame_decodes_to_what_was_encoded() {
        let bytes = frame(7, b"payload");
        let mut longer = bytes.clone();
        longer.extend_from_slice(b"what follows");
        for bytes in [&bytes, &longer] {
            assert_eq!(
                decode(bytes),
                Decoded::Frame {
                    header: FrameHeader {
                        kind: KIND_ARROW_IPC,
                        payload_len: 7,
                        rows: 3,
                        sequence: 7,
                        synced_through: 6,
                    },
                    payload: b"payload",
                }
            );
        }
        assert!(matches!(
            decode(&frame(1, b"")),
            Decoded::Frame { payload: b"", .. }
        ));
    }

    #[test]
    fn every_flipped_bit_and_every_cut_is_damage() {
        let bytes = frame(7, b"some payload bytes");
        for at in 0..bytes.len() {
            for bit in 0..8 {
                let mut flipped = bytes.clone();
                flipped[at] ^= 1 << bit;
                assert!(
                    matches!(decode(&flipped), Decoded::Damaged(_)),
                    "bit {bit} of byte {at}"
                );
            }
            assert!(
                matches!(decode(&bytes[..at]), Decoded::Damaged(_)),
                "cut at {at}"
            );
        }
    }

    #[test]
    fn a_whole_frame_of_another_version_or_kind_is_unsupported() {
        let rewrite = |at: usize, value: u8| {
            let mut bytes = frame(7, b"payload");
            bytes[at] = value;
            let crc = checksum(&bytes[..CHECKED], &bytes[HEADER_LEN..]);
            bytes[CHECKED..HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
            bytes
        };
        for (at, value) in [(4, 2), (6, 9), (7, 1)] {
            assert!(
                matches!(decode(&rewrite(at, value)), Decoded::Unsupported(_)),
                "byte {at}"
            );
        }
    }

    #[test]
    fn frames_are_found_past_damage() {
        let mut bytes = frame(1, b"one");
        let second = bytes.len();
        bytes.extend(frame(2, b"two"));
        bytes.extend(frame(3, b"three"));
        bytes[second + 3] ^= 0xff;
        let sequences = |bytes: &[u8]| {
            find_frames(bytes)
                .iter()
                .map(|h| h.sequence)
                .collect::<Vec<_>>()
        };
        assert_eq!(sequences(&bytes), [1, 3]);
        assert_eq!(sequences(&bytes[second..]), [3]);
        assert_eq!(sequences(&bytes[..bytes.len() - 1]), [1]);
        assert_eq!(sequences(&[]), Vec::<u64>::new());
    }
}
