//! The table version a scan reads: planning attaches it to each file of a scan of an Iceberg
//! snapshot, so that what the optimizer learns of a scan is kept for the table and checked
//! against the snapshot that a later scan reads.

use std::sync::Arc;

use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};

/// The table and snapshot that a file of a scan belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScanTable {
    /// The table's identity: its UUID, or else its location.
    pub table: Arc<str>,
    /// The snapshot the scan reads.
    pub snapshot: i64,
    /// The rows of the snapshot, as its summary counts them.
    pub rows: Option<u64>,
}

/// The table version every file of `scan` belongs to; `None` if a file has none, the files
/// belong to different versions, or the scan has no files.
pub fn scan_table(scan: &FileScanConfig) -> Option<&ScanTable> {
    let mut files = scan.file_groups.iter().flat_map(FileGroup::iter);
    let first = files.next()?.extensions.get::<ScanTable>()?;
    files
        .all(|file| file.extensions.get::<ScanTable>() == Some(first))
        .then_some(first)
}
