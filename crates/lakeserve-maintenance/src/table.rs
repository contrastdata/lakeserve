//! What the policy reads about a table. A [`crate::MaintenanceBackend`] fills these from the
//! table's metadata; nothing here knows how.

use std::collections::BTreeMap;
use std::fmt;

use crate::error::{MaintenanceError, Result};

/// A table under maintenance.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableId {
    pub catalog: String,
    pub namespace: Vec<String>,
    pub table: String,
}

impl TableId {
    pub fn new(
        catalog: impl Into<String>,
        namespace: impl IntoIterator<Item = impl Into<String>>,
        table: impl Into<String>,
    ) -> Self {
        Self {
            catalog: catalog.into(),
            namespace: namespace.into_iter().map(Into::into).collect(),
            table: table.into(),
        }
    }
}

/// The dotted name, unquoted. For logs and status, not for SQL.
impl fmt::Display for TableId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.catalog)?;
        for part in &self.namespace {
            write!(f, ".{part}")?;
        }
        write!(f, ".{}", self.table)
    }
}

/// An Iceberg partition transform.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Transform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
    Void,
    /// A transform this crate does not know, as the table spells it.
    Other(String),
}

impl Transform {
    /// Reads a transform as table metadata spells it: `identity`, `day`, `bucket[16]`.
    pub fn parse(text: &str) -> Self {
        let width = |prefix: &str| {
            text.strip_prefix(prefix)
                .and_then(|rest| rest.strip_suffix(']'))
                .and_then(|digits| digits.parse::<u32>().ok())
        };
        match text {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            "void" => Self::Void,
            _ => {
                if let Some(buckets) = width("bucket[") {
                    Self::Bucket(buckets)
                } else if let Some(width) = width("truncate[") {
                    Self::Truncate(width)
                } else {
                    Self::Other(text.to_string())
                }
            }
        }
    }
}

/// One field of a partition spec.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartitionField {
    /// The partition field's own name, such as `ts_day`.
    pub name: String,
    /// The table column the transform reads, as the backend names it in a predicate.
    pub source_column: String,
    pub transform: Transform,
}

/// The fields of one partition spec, in the order of a file's partition values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionSpec {
    pub fields: Vec<PartitionField>,
}

/// One value of a file's partition tuple.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PartitionValue {
    Null,
    Boolean(bool),
    /// An int or long, and the ordinal of `year`, `month`, `hour` and `bucket`: years and
    /// months since 1970, hours since the epoch.
    Int(i64),
    String(String),
    /// Days since 1970-01-01. The result of `day`, and an identity date.
    Date(i32),
    /// Microseconds since the epoch, UTC.
    Timestamp(i64),
    /// Any other type, as text the backend can cast back: `type_name` and `text` are the
    /// backend's own spelling and this crate only compares them.
    Other {
        type_name: String,
        text: String,
    },
}

/// The partition a data file belongs to: its spec and its values under that spec.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartitionKey {
    pub spec_id: i32,
    pub values: Vec<PartitionValue>,
}

impl PartitionKey {
    pub fn unpartitioned() -> Self {
        Self::default()
    }
}

/// A live data file of the current snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFile {
    pub partition: PartitionKey,
    pub size_bytes: u64,
    pub record_count: u64,
    /// Rows that position deletes and deletion vectors remove from this file, as far as the
    /// backend can tell cheaply. Zero when unknown.
    pub deleted_rows: u64,
    /// Delete files that apply to this file. Zero when unknown.
    pub delete_files: u32,
    /// When the snapshot that added the file was committed, in milliseconds since the epoch.
    /// For a file whose snapshot has expired, the time of the oldest retained snapshot is a
    /// safe answer. `None` when unknown: such a file never counts as settled.
    pub added_at_ms: Option<i64>,
}

/// A snapshot the table retains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotInfo {
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
    /// Whether a branch or tag points at this snapshot, the current snapshot included.
    pub referenced: bool,
}

/// The manifests of the current snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ManifestStats {
    pub count: u64,
    pub bytes: u64,
}

/// The table properties the policy reads. An absent property is `None` and the policy's
/// configuration decides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProperties {
    /// `write.target-file-size-bytes`
    pub target_file_size_bytes: Option<u64>,
    /// `history.expire.max-snapshot-age-ms`
    pub max_snapshot_age_ms: Option<u64>,
    /// `history.expire.min-snapshots-to-keep`
    pub min_snapshots_to_keep: Option<u32>,
    /// `gc.enabled`. When false, snapshots are never expired.
    pub gc_enabled: bool,
    /// `commit.manifest.target-size-bytes`
    pub manifest_target_size_bytes: Option<u64>,
}

impl Default for TableProperties {
    fn default() -> Self {
        Self {
            target_file_size_bytes: None,
            max_snapshot_age_ms: None,
            min_snapshots_to_keep: None,
            gc_enabled: true,
            manifest_target_size_bytes: None,
        }
    }
}

impl TableProperties {
    pub const TARGET_FILE_SIZE: &'static str = "write.target-file-size-bytes";
    pub const MAX_SNAPSHOT_AGE: &'static str = "history.expire.max-snapshot-age-ms";
    pub const MIN_SNAPSHOTS_TO_KEEP: &'static str = "history.expire.min-snapshots-to-keep";
    pub const GC_ENABLED: &'static str = "gc.enabled";
    pub const MANIFEST_TARGET_SIZE: &'static str = "commit.manifest.target-size-bytes";

    /// Reads the properties from a table's property map. A value that does not parse is an
    /// error, not a silent default: a mistyped retention must not expire history early.
    pub fn from_properties<'a>(
        properties: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self> {
        fn parse<T: std::str::FromStr>(key: &str, value: &str) -> Result<T> {
            value
                .trim()
                .parse()
                .map_err(|_| MaintenanceError::InvalidProperty {
                    key: key.to_string(),
                    value: value.to_string(),
                })
        }
        let mut out = Self::default();
        for (key, value) in properties {
            match key {
                Self::TARGET_FILE_SIZE => {
                    let bytes: u64 = parse(key, value)?;
                    if bytes == 0 {
                        return Err(MaintenanceError::InvalidProperty {
                            key: key.to_string(),
                            value: value.to_string(),
                        });
                    }
                    out.target_file_size_bytes = Some(bytes);
                }
                Self::MAX_SNAPSHOT_AGE => out.max_snapshot_age_ms = Some(parse(key, value)?),
                Self::MIN_SNAPSHOTS_TO_KEEP => {
                    out.min_snapshots_to_keep = Some(parse(key, value)?);
                }
                Self::GC_ENABLED => out.gc_enabled = parse(key, &value.to_ascii_lowercase())?,
                Self::MANIFEST_TARGET_SIZE => {
                    out.manifest_target_size_bytes = Some(parse(key, value)?);
                }
                _ => {}
            }
        }
        Ok(out)
    }
}

/// A table at its current snapshot, as far as maintenance cares.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableState {
    /// Every partition spec a live file uses, by spec id. A file whose spec is missing here
    /// is still compacted, but its partition cannot be named in a filter.
    pub specs: BTreeMap<i32, PartitionSpec>,
    pub data_files: Vec<DataFile>,
    /// Position delete files, equality delete files and deletion vectors of the snapshot.
    pub delete_file_count: u64,
    pub snapshots: Vec<SnapshotInfo>,
    pub manifests: ManifestStats,
    pub properties: TableProperties,
    /// Whether the table declares a sort order. Rewrites of such a table sort.
    pub sorted: bool,
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn transforms_parse_as_metadata_spells_them() {
        assert_eq!(Transform::parse("identity"), Transform::Identity);
        assert_eq!(Transform::parse("day"), Transform::Day);
        assert_eq!(Transform::parse("bucket[16]"), Transform::Bucket(16));
        assert_eq!(Transform::parse("truncate[4]"), Transform::Truncate(4));
        assert_eq!(
            Transform::parse("zorder"),
            Transform::Other("zorder".to_string())
        );
        assert_eq!(
            Transform::parse("bucket[x]"),
            Transform::Other("bucket[x]".to_string())
        );
    }

    #[test]
    fn properties_are_read_and_bad_values_are_errors() {
        let properties = TableProperties::from_properties([
            ("write.target-file-size-bytes", "1048576"),
            ("history.expire.max-snapshot-age-ms", "60000"),
            ("history.expire.min-snapshots-to-keep", "3"),
            ("gc.enabled", "FALSE"),
            ("commit.manifest.target-size-bytes", "4096"),
            ("write.format.default", "parquet"),
        ])
        .unwrap();
        assert_eq!(properties.target_file_size_bytes, Some(1 << 20));
        assert_eq!(properties.max_snapshot_age_ms, Some(60_000));
        assert_eq!(properties.min_snapshots_to_keep, Some(3));
        assert!(!properties.gc_enabled);
        assert_eq!(properties.manifest_target_size_bytes, Some(4096));

        assert_eq!(
            TableProperties::from_properties([]).unwrap(),
            TableProperties::default()
        );
        for (key, value) in [
            ("history.expire.max-snapshot-age-ms", "5 days"),
            ("write.target-file-size-bytes", "0"),
            ("gc.enabled", "maybe"),
        ] {
            let error = TableProperties::from_properties([(key, value)]).unwrap_err();
            assert!(
                matches!(error, MaintenanceError::InvalidProperty { .. }),
                "{error}"
            );
        }
    }

    #[test]
    fn table_id_displays_dotted() {
        let table = TableId::new("lake", ["a", "b"], "t");
        assert_eq!(table.to_string(), "lake.a.b.t");
    }
}
