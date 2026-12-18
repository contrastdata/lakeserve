//! Identity of an immutable data file. Single-field companions also bind
//! their field ID here. A multi-field companion uses zero and binds all
//! field IDs in its checksummed directory.

use twox_hash::XxHash64;

pub(crate) const MAX_ROWS: usize = 1 << 24;
pub(super) const FOOTER_ALLOWANCE: usize = 512;

#[derive(Clone, Copy)]
pub(super) struct Layout {
    pub(super) identity: u64,
    pub(super) data_size: u64,
    pub(super) rows: usize,
    pub(super) field: i32,
    /// Optional read hint learned from the footer at write time or during backfill.
    /// Neither the file identity nor the index format depends on it.
    pub(super) parquet_suffix: Option<std::num::NonZeroU32>,
}

impl Layout {
    pub(super) fn new(path: &object_store::path::Path, size: u64, rows: u64) -> Option<Self> {
        let field = match super::marked_field(path.filename()?)? {
            super::Marker::Single(id) => id,
            super::Marker::Multiple => 0,
            _ => return None,
        };
        Self::for_field(path, size, rows, field)
    }

    pub(super) fn for_field(
        path: &object_store::path::Path,
        size: u64,
        rows: u64,
        field: i32,
    ) -> Option<Self> {
        let rows = usize::try_from(rows)
            .ok()
            .filter(|n| (1..=MAX_ROWS).contains(n))?;
        // The identity always describes the data object, including for an index built later.
        let seed = XxHash64::oneshot(size, path.as_ref().as_bytes());
        let identity = XxHash64::oneshot(
            seed,
            &((u64::from(field as u32) << 32) | rows as u64).to_le_bytes(),
        );
        Some(Self {
            identity,
            data_size: size,
            rows,
            field,
            parquet_suffix: None,
        })
    }
}
