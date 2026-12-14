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
    /// Whether `key` names the entity tag of `meta`: not for an object first known without one,
    /// as from a planner's metadata, whose tag the store gave later.
    keyed: bool,
}

impl Object {
    /// The object under the location key `location` at the version of `meta`.
    pub(super) fn new(location: String, meta: ObjectMeta) -> Self {
        let e_tag = meta.e_tag.as_deref().unwrap_or_default();
        let key = format!("{location}#{}#{e_tag}", meta.size);
        Self {
            location,
            keyed: meta.e_tag.is_some(),
            meta,
            key,
        }
    }

    /// This object with the entity tag of `meta`, which the store gave of it at its size, if it
    /// knew none: its blocks keep their key. `None` if it knew one, or `meta` has none or is of
    /// another version.
    pub(super) fn with_e_tag_of(&self, meta: &ObjectMeta) -> Option<Self> {
        if self.meta.e_tag.is_some() || meta.e_tag.is_none() || !self.is_version_of(meta) {
            return None;
        }
        Some(Self {
            location: self.location.clone(),
            meta: ObjectMeta {
                e_tag: meta.e_tag.clone(),
                ..self.meta.clone()
            },
            key: self.key.clone(),
            keyed: false,
        })
    }

    /// The metadata to keep beside its blocks, from which a later process derives their key: its
    /// entity tag only if the key names it.
    pub(super) fn kept_meta(&self) -> ObjectMeta {
        match self.keyed {
            true => self.meta.clone(),
            false => ObjectMeta {
                e_tag: None,
                ..self.meta.clone()
            },
        }
    }

    /// Whether `meta` is of this version: of its size, and of its entity tag if both have one.
    pub(super) fn is_version_of(&self, meta: &ObjectMeta) -> bool {
        self.matches_version(meta.size, meta.e_tag.as_deref())
    }

    /// Local and peer reads require the same size and compare tags when both are known.
    pub(super) fn matches_version(&self, size: u64, e_tag: Option<&str>) -> bool {
        self.meta.size == size
            && match (self.meta.e_tag.as_deref(), e_tag) {
                (Some(known), Some(tag)) => known == tag,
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
