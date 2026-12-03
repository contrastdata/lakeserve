//! Objects as the block cache knows them, and their metadata as it keeps it in a file beside the
//! blocks.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use chrono::DateTime;
use object_store::ObjectMeta;
use object_store::path::Path;

/// An object at one version: the key of its location in the cache, its metadata as the store
/// gave it, and the key of its blocks, of that location, size and entity tag.
#[derive(Debug)]
pub(super) struct Object {
    pub(super) location: String,
    pub(super) meta: ObjectMeta,
    pub(super) key: String,
}

impl Object {
    /// The object under the location key `location` at the version of `meta`.
    pub(super) fn new(location: String, meta: ObjectMeta) -> Self {
        let e_tag = meta.e_tag.as_deref().unwrap_or_default();
        let key = format!("{location}#{}#{e_tag}", meta.size);
        Self {
            location,
            meta,
            key,
        }
    }

    /// Whether `meta` is of this version: of its size, and of its entity tag if both have one.
    pub(super) fn is_version_of(&self, meta: &ObjectMeta) -> bool {
        self.meta.size == meta.size
            && match (&self.meta.e_tag, &meta.e_tag) {
                (Some(known), Some(e_tag)) => known == e_tag,
                _ => true,
            }
    }
}

/// An object's metadata as its file keeps it: a format version, the size, the modification
/// time, then the entity tag and the version, each a length and UTF-8 bytes, or `u32::MAX` if
/// absent. The location is the key's.
pub(super) fn encode_meta(meta: &ObjectMeta) -> Bytes {
    let mut out = BytesMut::with_capacity(64);
    out.put_u8(1);
    out.put_u64_le(meta.size);
    out.put_i64_le(meta.last_modified.timestamp());
    out.put_u32_le(meta.last_modified.timestamp_subsec_nanos());
    for field in [&meta.e_tag, &meta.version] {
        match field {
            Some(value) => {
                out.put_u32_le(value.len() as u32);
                out.put_slice(value.as_bytes());
            }
            None => out.put_u32_le(u32::MAX),
        }
    }
    out.freeze()
}

/// The metadata [`encode_meta`] wrote, or `None` for anything else.
pub(super) fn decode_meta(location: &Path, mut bytes: &[u8]) -> Option<ObjectMeta> {
    if bytes.try_get_u8().ok()? != 1 {
        return None;
    }
    let size = bytes.try_get_u64_le().ok()?;
    let seconds = bytes.try_get_i64_le().ok()?;
    let nanos = bytes.try_get_u32_le().ok()?;
    let mut field = || -> Option<Option<String>> {
        let len = bytes.try_get_u32_le().ok()?;
        if len == u32::MAX {
            return Some(None);
        }
        let value = bytes.get(..len as usize)?;
        let value = String::from_utf8(value.to_vec()).ok()?;
        bytes.advance(len as usize);
        Some(Some(value))
    };
    let (e_tag, version) = (field()?, field()?);
    Some(ObjectMeta {
        location: location.clone(),
        last_modified: DateTime::from_timestamp(seconds, nanos)?,
        size,
        e_tag,
        version,
    })
}
