//! Shared codecs for ordered on-disk system store keys and serialized values.
//!
//! All disk KV backends use these codecs so that durable key layouts remain independent of the
//! backend implementation. Memory storage keeps typed values directly and does not need them.

use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::model::{OptionPrimaryKey, SessionPrimaryKey};

#[derive(Debug, Error)]
#[error("{message}")]
pub struct CodecError {
    message: String,
}

impl CodecError {
    fn invalid_key() -> Self {
        Self {
            message: "invalid system store key".to_string(),
        }
    }

    fn invalid_value(message: String) -> Self {
        Self {
            message: format!("invalid system store value: {message}"),
        }
    }
}

pub type CodecResult<T> = Result<T, CodecError>;

/// Codec for keys whose byte ordering must preserve their Rust ordering.
pub trait OrderedKeyCodec: Sized {
    fn encode_key(&self, output: &mut Vec<u8>);
    fn decode_key(input: &[u8]) -> CodecResult<Self>;
}

/// Convenience methods for [`OrderedKeyCodec`].
pub trait OrderedKeyCodecExt: OrderedKeyCodec {
    fn encoded_key(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.encode_key(&mut output);
        output
    }
}

impl<T: OrderedKeyCodec> OrderedKeyCodecExt for T {}

/// Codec for values stored in on-disk KV backends.
pub trait ValueCodec: Sized {
    fn encode_value(&self) -> CodecResult<Vec<u8>>;
    fn decode_value(input: &[u8]) -> CodecResult<Self>;
}

impl<T> ValueCodec for T
where
    T: DeserializeOwned + serde::Serialize,
{
    fn encode_value(&self) -> CodecResult<Vec<u8>> {
        postcard::to_stdvec(self).map_err(|error| {
            CodecError::invalid_value(format!("failed to encode system store value: {error}"))
        })
    }

    fn decode_value(input: &[u8]) -> CodecResult<Self> {
        postcard::from_bytes(input).map_err(|error| {
            CodecError::invalid_value(format!("failed to decode system store value: {error}"))
        })
    }
}

impl OrderedKeyCodec for String {
    fn encode_key(&self, output: &mut Vec<u8>) {
        for byte in self.bytes() {
            if byte == 0 {
                output.extend_from_slice(&[0, 0xff]);
            } else {
                output.push(byte);
            }
        }
        output.extend_from_slice(&[0, 0]);
    }

    fn decode_key(input: &[u8]) -> CodecResult<Self> {
        let mut decoder = KeyDecoder::new(input);
        let value = decoder.string()?;
        decoder.finish()?;
        Ok(value)
    }
}

macro_rules! ordered_key {
    ($type:ty, $encode:expr, $decode:expr) => {
        impl OrderedKeyCodec for $type {
            fn encode_key(&self, output: &mut Vec<u8>) {
                $encode(self, output)
            }

            fn decode_key(input: &[u8]) -> CodecResult<Self> {
                let mut decoder = KeyDecoder::new(input);
                let decode: fn(&mut KeyDecoder<'_>) -> CodecResult<$type> = $decode;
                let value = decode(&mut decoder)?;
                decoder.finish()?;
                Ok(value)
            }
        }
    };
}

ordered_key!(
    OptionPrimaryKey,
    |key: &OptionPrimaryKey, output: &mut Vec<u8>| key.key.encode_key(output),
    |decoder: &mut KeyDecoder<'_>| Ok(OptionPrimaryKey {
        key: decoder.string()?
    })
);
ordered_key!(
    SessionPrimaryKey,
    |key: &SessionPrimaryKey, output: &mut Vec<u8>| key.session_id.encode_key(output),
    |decoder: &mut KeyDecoder<'_>| Ok(SessionPrimaryKey {
        session_id: decoder.string()?
    })
);
struct KeyDecoder<'a> {
    input: &'a [u8],
    position: usize,
}

impl<'a> KeyDecoder<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, position: 0 }
    }

    fn string(&mut self) -> CodecResult<String> {
        let mut output = Vec::new();
        loop {
            let byte = *self.take(1)?.first().ok_or_else(CodecError::invalid_key)?;
            if byte != 0 {
                output.push(byte);
                continue;
            }
            match *self.take(1)?.first().ok_or_else(CodecError::invalid_key)? {
                0 => break,
                0xff => output.push(0),
                _ => return Err(CodecError::invalid_key()),
            }
        }
        String::from_utf8(output).map_err(|_| CodecError::invalid_key())
    }

    fn take(&mut self, length: usize) -> CodecResult<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(CodecError::invalid_key)?;
        let bytes = self
            .input
            .get(self.position..end)
            .ok_or_else(CodecError::invalid_key)?;
        self.position = end;
        Ok(bytes)
    }

    fn finish(&self) -> CodecResult<()> {
        if self.position == self.input.len() {
            Ok(())
        } else {
            Err(CodecError::invalid_key())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use super::{CodecResult, OrderedKeyCodec, OrderedKeyCodecExt, ValueCodec};
    use crate::catalog::OptionRow;
    use crate::model::{OptionPrimaryKey, SessionPrimaryKey};

    fn assert_round_trip<T>(value: T) -> CodecResult<()>
    where
        T: Debug + Eq + OrderedKeyCodec,
    {
        assert_eq!(T::decode_key(&value.encoded_key())?, value);
        Ok(())
    }

    #[test]
    fn ordered_keys_round_trip_and_preserve_component_order() -> CodecResult<()> {
        let option = OptionPrimaryKey {
            key: "key\0value".to_string(),
        };
        assert_eq!(option.encoded_key(), b"key\0\xffvalue\0\0");
        assert_round_trip(option)?;
        assert_round_trip(SessionPrimaryKey {
            session_id: "session".to_string(),
        })?;
        let first = OptionPrimaryKey {
            key: "a".to_string(),
        }
        .encoded_key();
        let second = OptionPrimaryKey {
            key: "ab".to_string(),
        }
        .encoded_key();
        assert!(first < second);
        Ok(())
    }

    #[test]
    fn serialized_values_round_trip() -> CodecResult<()> {
        let value = OptionRow {
            key: "key".to_string(),
            value: "value".to_string(),
        };
        let decoded = OptionRow::decode_value(&value.encode_value()?)?;
        assert_eq!(decoded.key, value.key);
        assert_eq!(decoded.value, value.value);
        Ok(())
    }
}
