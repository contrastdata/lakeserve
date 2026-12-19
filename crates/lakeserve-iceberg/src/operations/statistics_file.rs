//! Statistics files: the Puffin files that hold the sketches of a snapshot's columns, a theta
//! sketch of each column's distinct values (`apache-datasketches-theta-v1`, which the table's
//! metadata lists with its `ndv`) and a frequent items sketch of its values
//! (`lakeserve-frequent-items-v1`, which only the file's footer lists, with the `stride` of the
//! values it counted). `compute_table_stats` writes them, and so do commits of writes that keep
//! the statistics of their snapshot current.
//!
//! They may also hold a theta sketch of the distinct combinations of the values of each of some
//! groups of columns (`lakeserve-column-group-theta-v1`, which only the footer lists), as
//! PostgreSQL's extended statistics count them. The table's metadata lists only the blob types
//! that the Puffin specification defines, so the first theta blob of a file names the file's
//! groups and their counts in a property ([`COLUMN_GROUPS`]), which planning and writes read
//! without reading the file.

use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use datafusion::common::{DataFusionError, Result};
use lakeserve_function::aggregate::iceberg_column_statistics::ColumnSketch;
use object_store::ObjectStoreExt;
use serde::Deserialize;

use crate::cache::IcebergMetadataCache;
use crate::io::StoreContext;
use crate::spec::{BlobMetadata, Operation, Snapshot, StatisticsFile, TableMetadata};
use crate::utils::external_error;

/// The blob type of a theta sketch of a column's values.
pub const THETA_SKETCH_BLOB: &str = "apache-datasketches-theta-v1";
/// The blob type of a frequent items sketch of a column's values, with the `stride` of the
/// values it counted as a property.
pub const FREQUENT_ITEMS_BLOB: &str = "lakeserve-frequent-items-v1";
/// The blob type of a theta sketch of the distinct combinations of the values of a group of
/// columns, nulls counted as values (`iceberg_theta_sketch` of several columns), with its estimate
/// (`ndv`) as a property; `fields` are the group's field IDs, ascending.
pub(crate) const COLUMN_GROUP_BLOB: &str = "lakeserve-column-group-theta-v1";
pub(crate) const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";
/// The property of a theta sketch blob that tells the stride of its column's frequent items
/// sketch, which only the file's footer lists.
pub const FREQUENT_ITEMS_STRIDE: &str = "lakeserve.frequent-items-stride";
/// The property of a statistics file's theta blobs that tells how many row changes before the
/// file's snapshot its sketches don't reflect: those of row-level writes and of commits without
/// statistics between an earlier file and an append that merged its rows into that file's
/// sketches. The changes of the snapshots after the file's add to it, as PostgreSQL counts the
/// rows a table changed since it was last analyzed.
pub(crate) const UNREFLECTED_ROWS: &str = "lakeserve.unreflected-rows";
/// The property of a statistics file's theta blobs that names the snapshot whose rows its
/// sketches were last computed of in full: the file's own for `compute_table_stats` and for a
/// write of all the snapshot's rows, and that of the statistics an append merged into.
pub const BASE_SNAPSHOT_ID: &str = "lakeserve.base-snapshot-id";
/// The property of the first theta blob of a statistics file that lists the groups of columns
/// whose combinations the file's [`COLUMN_GROUP_BLOB`] blobs count, with their estimates, as
/// `1,2:1200;3,4,5:400`: the table's metadata tells them, so that planning and writes read no file.
pub const COLUMN_GROUPS: &str = "lakeserve.column-groups";
/// The fewest values a frequent items sketch counts for its counts to stand for its column: a
/// stride from an estimate of rows that the write did not reach leaves fewer.
const MIN_FREQUENT_ITEMS_COUNTED: u64 = WRITE_FREQUENT_ITEMS_SAMPLE / 16;
/// About how many of a column's values a frequent items sketch counts, as PostgreSQL's `ANALYZE`
/// counts the values of a sample of the rows.
pub(crate) const FREQUENT_ITEMS_SAMPLE: u64 = 1 << 20;
/// About how many of a column's values a write's frequent items sketch counts: a smaller sample,
/// near the 30,000 rows of PostgreSQL's `ANALYZE`, so that counting costs a write little. Values
/// that stand out of it are still the frequent ones.
pub(crate) const WRITE_FREQUENT_ITEMS_SAMPLE: u64 = 1 << 16;

/// Every how many of `rows` values a frequent items sketch counts one, to count about `sample`.
pub(crate) fn frequent_items_stride(rows: u64, sample: u64) -> u64 {
    (rows / sample).max(1)
}

/// The sketches of the columns of a snapshot, by field ID, and of the combinations of groups of
/// its columns, by their field IDs ascending, with the stride of the frequencies that the columns'
/// frequent items sketches counted, if they counted them, and the row changes before the snapshot
/// that they don't reflect ([`UNREFLECTED_ROWS`]).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SnapshotSketches {
    pub columns: Vec<(i32, ColumnSketch)>,
    /// The theta sketches of groups of columns; they count no frequencies.
    pub groups: Vec<(Vec<i32>, ColumnSketch)>,
    pub stride: Option<u64>,
    pub unreflected_rows: u64,
    /// The snapshot whose rows the sketches were last computed of in full
    /// ([`BASE_SNAPSHOT_ID`]), if not the one they are the statistics of.
    pub base_snapshot_id: Option<i64>,
}

impl SnapshotSketches {
    /// The bytes the sketches hold.
    pub fn size(&self) -> usize {
        self.columns
            .iter()
            .map(|(_, sketch)| sketch.theta.len() + sketch.frequent.as_ref().map_or(0, Vec::len))
            .chain(self.groups.iter().map(|(_, sketch)| sketch.theta.len()))
            .sum()
    }

    /// Adds the values that `other` sketched to the columns and groups both sketched; the others'
    /// sketches would not hold the values of both. Frequencies stay counted if both counted them
    /// with the same stride.
    pub fn merge(&mut self, other: &SnapshotSketches) -> Result<()> {
        self.merge_groups(other, false)
    }

    /// Adds the rows that an append sketched, `appended`, to these statistics of the rows it
    /// appends to, as [`Self::merge`] does, except that a group that only these hold keeps its
    /// sketch: `compute_table_stats` counted it after the append's planning chose the groups to
    /// sketch. Its count then lags by the appended rows until maintenance refreshes it;
    /// [`snapshot_statistics`] counts those rows in the file's shared [`UNREFLECTED_ROWS`].
    /// A group that only the append sketched still goes: its sketch would miss the rows appended to.
    pub fn merge_appended(&mut self, appended: &SnapshotSketches) -> Result<()> {
        self.merge_groups(appended, true)
    }

    fn merge_groups(&mut self, other: &SnapshotSketches, keep_own_groups: bool) -> Result<()> {
        let same_stride = self.stride.is_some() && self.stride == other.stride;
        let mut columns = Vec::with_capacity(self.columns.len());
        for (field_id, mut sketch) in std::mem::take(&mut self.columns) {
            let Some((_, theirs)) = other.columns.iter().find(|(id, _)| *id == field_id) else {
                continue;
            };
            if !same_stride {
                sketch.frequent = None;
            }
            sketch.merge(theirs)?;
            columns.push((field_id, sketch));
        }
        self.columns = columns;
        let mut groups = Vec::with_capacity(self.groups.len());
        for (fields, mut sketch) in std::mem::take(&mut self.groups) {
            match other.groups.iter().find(|(other, _)| *other == fields) {
                Some((_, theirs)) => sketch.merge(theirs)?,
                None if keep_own_groups => {}
                None => continue,
            }
            groups.push((fields, sketch));
        }
        self.groups = groups;
        if !same_stride {
            self.stride = None;
        }
        Ok(())
    }
}

/// The statistics that the writers of a write send its commit: the sketches of the rows they
/// wrote, and whether those are all the rows of the snapshot the write commits (an overwrite or
/// a new table) or rows added to those of its parent. A writer that could not sketch its rows
/// leaves the write without statistics.
#[derive(Debug, Clone, PartialEq)]
pub struct WrittenStatistics {
    pub replace: bool,
    pub sketches: Option<SnapshotSketches>,
}

// The writer action carries only the sketches for the new rows. Parent
// identity and staleness belong to the snapshot selected at commit.
#[derive(serde::Serialize, Deserialize)]
struct WireColumn {
    #[serde(rename = "field-id")]
    field_id: i32,
    theta: String,
    frequent: Option<String>,
}

#[derive(serde::Serialize, Deserialize)]
struct WireGroup {
    fields: Vec<i32>,
    theta: String,
}

#[derive(serde::Serialize, Deserialize)]
struct WireSketches {
    stride: Option<u64>,
    columns: Vec<WireColumn>,
    #[serde(default)]
    groups: Vec<WireGroup>,
}

#[derive(serde::Serialize, Deserialize)]
struct WireStatistics {
    replace: bool,
    sketches: Option<WireSketches>,
}

impl WrittenStatistics {
    /// Adds the rows another writer partition of the same write sketched.
    pub fn merge(&mut self, other: &WrittenStatistics) -> Result<()> {
        self.sketches = match (self.sketches.take(), &other.sketches) {
            (Some(mut ours), Some(theirs)) => {
                ours.merge(theirs)?;
                Some(ours)
            }
            _ => None,
        };
        Ok(())
    }

    /// The JSON that carries these statistics from a writer to the commit.
    pub fn to_json(&self) -> Result<String> {
        let sketches = self.sketches.as_ref().map(|sketches| WireSketches {
            stride: sketches.stride,
            columns: sketches
                .columns
                .iter()
                .map(|(id, sketch)| WireColumn {
                    field_id: *id,
                    theta: BASE64.encode(&sketch.theta),
                    frequent: sketch.frequent.as_ref().map(|bytes| BASE64.encode(bytes)),
                })
                .collect(),
            groups: sketches
                .groups
                .iter()
                .map(|(ids, sketch)| WireGroup {
                    fields: ids.clone(),
                    theta: BASE64.encode(&sketch.theta),
                })
                .collect(),
        });
        serde_json::to_string(&WireStatistics {
            replace: self.replace,
            sketches,
        })
        .map_err(external_error)
    }

    /// The statistics of `json`, or none of a write whose writer sent statistics that can't be
    /// read: statistics never fail a write.
    pub fn from_json_or_none(json: &str) -> Self {
        Self::from_json(json).unwrap_or_else(|error| {
            log::warn!("a write keeps no statistics: {error}");
            Self {
                replace: false,
                sketches: None,
            }
        })
    }

    pub fn from_json(json: &str) -> Result<Self> {
        let invalid = |error: &dyn std::fmt::Display| {
            DataFusionError::Internal(format!("invalid written statistics: {error}"))
        };
        let written: WireStatistics = serde_json::from_str(json).map_err(|e| invalid(&e))?;
        let sketches = written
            .sketches
            .map(|sketches| {
                let columns = sketches
                    .columns
                    .into_iter()
                    .map(|column| {
                        let theta = BASE64.decode(column.theta).map_err(|e| invalid(&e))?;
                        let frequent = column
                            .frequent
                            .map(|bytes| BASE64.decode(bytes).map_err(|e| invalid(&e)))
                            .transpose()?;
                        Ok((column.field_id, ColumnSketch { theta, frequent }))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let groups = sketches
                    .groups
                    .into_iter()
                    .map(|group| {
                        let theta = BASE64.decode(group.theta).map_err(|e| invalid(&e))?;
                        Ok((
                            group.fields,
                            ColumnSketch {
                                theta,
                                frequent: None,
                            },
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok::<_, DataFusionError>(SnapshotSketches {
                    unreflected_rows: 0,
                    base_snapshot_id: None,
                    columns,
                    groups,
                    stride: sketches.stride,
                })
            })
            .transpose()?;
        Ok(Self {
            replace: written.replace,
            sketches,
        })
    }
}

/// The blobs of the statistics file of snapshot `snapshot_id` at `sequence_number`. The theta
/// blobs of columns and of groups carry the staleness of the sketches alike, as all of them
/// reflect the same rows.
pub(crate) fn statistics_blobs(
    snapshot_id: i64,
    sequence_number: i64,
    sketches: &SnapshotSketches,
) -> Result<Vec<(BlobMetadata, Vec<u8>)>> {
    let blob = |r#type: &str, fields: Vec<i32>, properties| BlobMetadata {
        r#type: r#type.to_string(),
        snapshot_id,
        sequence_number,
        fields,
        properties,
    };
    let staleness = |properties: &mut HashMap<String, String>| {
        if sketches.unreflected_rows > 0 {
            properties.insert(
                UNREFLECTED_ROWS.to_string(),
                sketches.unreflected_rows.to_string(),
            );
        }
        properties.insert(
            BASE_SNAPSHOT_ID.to_string(),
            sketches.base_snapshot_id.unwrap_or(snapshot_id).to_string(),
        );
    };
    let mut blobs = Vec::with_capacity(2 * sketches.columns.len() + sketches.groups.len());
    for (field_id, sketch) in &sketches.columns {
        let (theta, ndv) = sketch.theta_blob()?;
        let mut properties = HashMap::from([("ndv".to_string(), ndv.to_string())]);
        // The table's metadata tells the stride that the footer's frequent items sketch counted
        // with, so that a write can count with it without reading the file.
        if let (Some(_), Some(stride)) = (&sketch.frequent, sketches.stride) {
            properties.insert(FREQUENT_ITEMS_STRIDE.to_string(), stride.to_string());
        }
        staleness(&mut properties);
        blobs.push((blob(THETA_SKETCH_BLOB, vec![*field_id], properties), theta));
        if let (Some(frequent), Some(stride)) = (&sketch.frequent, sketches.stride) {
            blobs.push((
                blob(
                    FREQUENT_ITEMS_BLOB,
                    vec![*field_id],
                    HashMap::from([("stride".to_string(), stride.to_string())]),
                ),
                frequent.clone(),
            ));
        }
    }
    let mut listed = vec![];
    for (fields, sketch) in &sketches.groups {
        let (theta, ndv) = sketch.theta_blob()?;
        let mut properties = HashMap::from([("ndv".to_string(), ndv.to_string())]);
        staleness(&mut properties);
        listed.push(format!("{}:{ndv}", join_fields(fields)));
        blobs.push((blob(COLUMN_GROUP_BLOB, fields.clone(), properties), theta));
    }
    if !listed.is_empty()
        && let Some((first, _)) = blobs
            .iter_mut()
            .find(|(blob, _)| blob.r#type == THETA_SKETCH_BLOB)
    {
        first
            .properties
            .insert(COLUMN_GROUPS.to_string(), listed.join(";"));
    }
    Ok(blobs)
}

fn join_fields(fields: &[i32]) -> String {
    fields
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// The groups of columns, by their field IDs ascending, whose combinations the statistics file of
/// `file` counts, with their estimates, as its first theta blob lists them ([`COLUMN_GROUPS`]).
pub(crate) fn listed_column_groups(file: &StatisticsFile) -> Vec<(Vec<i32>, u64)> {
    let Some(listed) = file
        .blob_metadata
        .iter()
        .filter(|blob| blob.r#type == THETA_SKETCH_BLOB)
        .find_map(|blob| blob.properties.get(COLUMN_GROUPS))
    else {
        return vec![];
    };
    listed
        .split(';')
        .filter_map(|group| {
            let (fields, ndv) = group.split_once(':')?;
            let fields = fields
                .split(',')
                .map(|field| field.trim().parse().ok())
                .collect::<Option<Vec<i32>>>()?;
            (fields.len() > 1).then_some((fields, ndv.trim().parse().ok()?))
        })
        .collect()
}

/// The Puffin file of `blobs`, uncompressed, and the size of its footer.
pub fn encode_puffin(blobs: &[(BlobMetadata, Vec<u8>)]) -> Result<(Vec<u8>, i64)> {
    // Include room for the per-blob footer entries. Otherwise the first
    // footer byte can force a reallocation of the entire sketch payload.
    let mut bytes = Vec::with_capacity(
        PUFFIN_MAGIC.len()
            + blobs.iter().map(|(_, data)| data.len()).sum::<usize>()
            + 256 * blobs.len(),
    );
    bytes.extend_from_slice(PUFFIN_MAGIC);
    for (_, payload) in blobs {
        bytes.extend_from_slice(payload);
    }
    finish_puffin(
        bytes,
        blobs.iter().map(|(blob, payload)| (blob, payload.len())),
    )
}

/// Append the standard footer to blobs already laid out after the magic. Large
/// per-file indexes can encode directly into the output buffer without a second copy.
pub(crate) fn finish_puffin<'a>(
    mut bytes: Vec<u8>,
    blobs: impl IntoIterator<Item = (&'a BlobMetadata, usize)>,
) -> Result<(Vec<u8>, i64)> {
    #[derive(serde::Serialize)]
    #[serde(rename_all = "kebab-case")]
    struct Entry<'a> {
        r#type: &'a str,
        fields: &'a [i32],
        snapshot_id: i64,
        sequence_number: i64,
        offset: usize,
        length: usize,
        properties: &'a HashMap<String, String>,
    }
    #[derive(serde::Serialize)]
    struct Footer<'a> {
        blobs: Vec<Entry<'a>>,
        properties: HashMap<&'static str, &'static str>,
    }
    let mut offset = PUFFIN_MAGIC.len();
    let blobs = blobs
        .into_iter()
        .map(|(blob, length)| {
            let result = Entry {
                r#type: &blob.r#type,
                fields: &blob.fields,
                snapshot_id: blob.snapshot_id,
                sequence_number: blob.sequence_number,
                offset,
                length,
                properties: &blob.properties,
            };
            offset += length;
            result
        })
        .collect();
    debug_assert_eq!(bytes.len(), offset);
    let footer_start = bytes.len();
    bytes.extend_from_slice(PUFFIN_MAGIC);
    let footer = Footer {
        blobs,
        properties: HashMap::from([("created-by", "Lakeserve")]),
    };
    serde_json::to_writer(&mut bytes, &footer).map_err(external_error)?;
    let payload_size = i32::try_from(bytes.len() - footer_start - PUFFIN_MAGIC.len())
        .map_err(|_| DataFusionError::Execution("the Puffin footer is too large".into()))?;

    bytes.extend_from_slice(&payload_size.to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(PUFFIN_MAGIC);
    let footer_size = (bytes.len() - footer_start) as i64;
    Ok((bytes, footer_size))
}

/// The table metadata's entry for a statistics file at `location` of `blobs`: it lists the
/// blob types that the Puffin specification defines, so that readers that accept only those
/// still read the table.
pub fn statistics_file(
    snapshot_id: i64,
    location: String,
    file_size: usize,
    footer_size: i64,
    blobs: Vec<(BlobMetadata, Vec<u8>)>,
) -> StatisticsFile {
    StatisticsFile {
        snapshot_id,
        statistics_path: location,
        file_size_in_bytes: file_size as i64,
        file_footer_size_in_bytes: footer_size,
        key_metadata: None,
        blob_metadata: blobs
            .into_iter()
            .map(|(blob, _)| blob)
            .filter(|blob| blob.r#type == THETA_SKETCH_BLOB)
            .collect(),
    }
}

/// The statistics file of the snapshot `snapshot_id`, or of its nearest ancestor that has one.
pub(crate) fn snapshot_statistics_file(
    metadata: &TableMetadata,
    snapshot_id: i64,
) -> Option<&StatisticsFile> {
    statistics_entry(metadata, snapshot_id).map(|(file, _)| file)
}

/// The statistics file of the snapshot `snapshot_id` or of its nearest ancestor that has one, and
/// the rows that the snapshots after that one, up to `snapshot_id`, changed. An overwrite of all
/// rows without statistics of its own counts every row it deleted and added, which leaves the
/// statistics stale until they are computed again.
pub(crate) fn statistics_entry(
    metadata: &TableMetadata,
    snapshot_id: i64,
) -> Option<(&StatisticsFile, u64)> {
    let snapshots: HashMap<i64, &Snapshot> = metadata
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id(), snapshot))
        .collect();
    let mut changed = 0_u64;
    let mut id = Some(snapshot_id);
    // A snapshot's ancestors, guarded against a cycle in damaged metadata.
    for _ in 0..=snapshots.len() {
        let current = id?;
        if let Some(file) = metadata
            .statistics
            .iter()
            .find(|file| file.snapshot_id == current)
        {
            return Some((file, changed));
        }
        let snapshot = snapshots.get(&current)?;
        changed = changed.saturating_add(changed_rows(snapshot));
        id = snapshot.parent_snapshot_id();
    }
    None
}

/// The row changes since the statistics of the snapshot `snapshot_id` were computed that they
/// don't reflect, or `None` if it has none, which leaves all its rows unreflected.
pub(crate) fn unreflected_rows(metadata: &TableMetadata, snapshot_id: i64) -> Option<u64> {
    let (file, changed) = statistics_entry(metadata, snapshot_id)?;
    Some(file_unreflected_rows(file).saturating_add(changed))
}

/// The row changes before its snapshot that the sketches of `file` don't reflect.
pub(crate) fn file_unreflected_rows(file: &StatisticsFile) -> u64 {
    file.blob_metadata
        .iter()
        .find_map(|blob| blob.properties.get(UNREFLECTED_ROWS)?.parse().ok())
        .unwrap_or(0)
}

/// The snapshot whose rows the sketches of `file` were last computed of in full.
pub(crate) fn file_base_snapshot_id(file: &StatisticsFile) -> i64 {
    file.blob_metadata
        .iter()
        .find_map(|blob| blob.properties.get(BASE_SNAPSHOT_ID)?.parse().ok())
        .unwrap_or(file.snapshot_id)
}

fn summary_count(snapshot: &Snapshot, key: &str) -> Option<u64> {
    snapshot
        .summary()
        .additional_properties
        .get(key)?
        .parse()
        .ok()
}

/// The summary properties of the rows that a row-level write changed, which Spark and Lakeserve
/// record: a copy-on-write commit's added and deleted records also count the rows it copied.
const ROW_LEVEL_CHANGES: [&str; 6] = [
    "spark.delete.num-deleted-rows",
    "spark.update.num-updated-rows",
    "spark.merge-into.num-target-rows-deleted",
    "spark.merge-into.num-target-rows-updated",
    "spark.merge-into.num-target-rows-inserted",
    "spark.insert.num-inserted-rows",
];

/// The rows that `snapshot` changed. A compaction (`replace`) changes none, an append the rows it
/// adds, and a row-level write those it deletes, updates and inserts. Without a count of those,
/// every row it added or deleted and each row that its delete files delete counts.
pub(crate) fn changed_rows(snapshot: &Snapshot) -> u64 {
    let counts = |keys: &[&str]| {
        keys.iter()
            .filter_map(|key| summary_count(snapshot, key))
            .reduce(u64::saturating_add)
    };
    match snapshot.summary().operation {
        Operation::Replace => 0,
        Operation::Append => counts(&["added-records"]).unwrap_or(0),
        _ => counts(&ROW_LEVEL_CHANGES)
            .or_else(|| {
                counts(&[
                    "added-records",
                    "deleted-records",
                    "added-position-deletes",
                    "added-equality-deletes",
                ])
            })
            .unwrap_or(0),
    }
}

/// The statistics of a snapshot that holds only the rows that a write of `sketches` wrote,
/// `rows` of them. A stride from an estimate of more rows than were written counted too few of
/// them to stand for the snapshot's, and its frequencies are dropped.
pub(crate) fn replacing_sketches(mut sketches: SnapshotSketches, rows: u64) -> SnapshotSketches {
    if sketches
        .stride
        .is_some_and(|stride| stride > 1 && rows / stride < MIN_FREQUENT_ITEMS_COUNTED)
    {
        sketches.stride = None;
        for (_, sketch) in &mut sketches.columns {
            sketch.frequent = None;
        }
    }
    sketches
}

/// The statistics of the snapshot that a write of `written`, which wrote `rows` rows, commits onto
/// `metadata`'s current snapshot: the written rows' sketches for an overwrite or onto an empty
/// table, and otherwise those merged with the statistics of the nearest ancestor that has them,
/// as Trino's Iceberg connector merges an INSERT's sketches with the table's, for the columns
/// whose type did not change since, and for the columns added since, whose earlier rows are null.
/// A sketch of only the written rows would misstate a column of the other rows. Frequencies stay
/// counted only if the write's sample of them was large enough.
pub(crate) async fn snapshot_statistics(
    written: &WrittenStatistics,
    rows: u64,
    metadata: &TableMetadata,
    store_ctx: &StoreContext,
    cache: Option<&IcebergMetadataCache>,
) -> Result<Option<SnapshotSketches>> {
    let Some(sketches) = &written.sketches else {
        return Ok(None);
    };
    let parent = metadata.current_snapshot();
    let empty = parent.is_none_or(|parent| {
        parent
            .summary()
            .additional_properties
            .get("total-records")
            .map(String::as_str)
            == Some("0")
    });
    if written.replace || empty {
        return Ok(Some(replacing_sketches(sketches.clone(), rows)));
    }
    let Some(parent) = parent else {
        return Ok(None);
    };
    let Some((file, changed)) = statistics_entry(metadata, parent.snapshot_id()) else {
        return Ok(None);
    };
    let base = match cache.and_then(|cache| cache.snapshot_sketches(&file.statistics_path)) {
        Some(base) => base,
        None => {
            let base =
                std::sync::Arc::new(read_snapshot_sketches(store_ctx, file, None, None).await?);
            if let Some(cache) = cache {
                cache.insert_snapshot_sketches(
                    file.statistics_path.clone(),
                    std::sync::Arc::clone(&base),
                );
            }
            base
        }
    };
    let mut base = SnapshotSketches::clone(&base);
    // The sketches as the table's entry lists them, which an entry that took the file of an
    // expired snapshot narrows: the cache holds them by file.
    let listed = listed_fields(file);
    base.columns.retain(|(id, _)| listed.contains(id));
    base.base_snapshot_id = Some(file_base_snapshot_id(file));
    // The rows that the commits between the file's snapshot and the parent changed without
    // sketching them; the rows this write appends, it sketched.
    base.unreflected_rows = file_unreflected_rows(file).saturating_add(changed);
    let then = metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id() == file.snapshot_id)
        .and_then(|snapshot| snapshot.schema_id())
        .and_then(|id| {
            metadata
                .schemas
                .iter()
                .find(|schema| schema.schema_id() == id)
        });
    let now = metadata.current_schema();
    let (Some(then), Some(now)) = (then, now) else {
        return Ok(None);
    };
    // The values of a column whose type was promoted since serialize otherwise, and a group
    // goes with any of its columns.
    let unchanged = |id: &i32| match (then.field_by_id(*id), now.field_by_id(*id)) {
        (Some(a), Some(b)) => a.field_type == b.field_type,
        _ => false,
    };
    base.columns.retain(|(id, _)| unchanged(id));
    base.groups
        .retain(|(fields, _)| fields.iter().all(&unchanged));
    let added = sketches
        .columns
        .iter()
        .filter(|(id, _)| then.field_by_id(*id).is_none())
        .cloned()
        .collect::<Vec<_>>();
    let same_stride = base.stride.is_some() && base.stride == sketches.stride;
    if base
        .groups
        .iter()
        .any(|(fields, _)| !sketches.groups.iter().any(|(added, _)| added == fields))
    {
        base.unreflected_rows = base.unreflected_rows.saturating_add(rows);
    }
    base.merge_appended(sketches)?;
    for (id, mut sketch) in added {
        if !same_stride {
            sketch.frequent = None;
        }
        base.columns.push((id, sketch));
    }
    Ok((!base.columns.is_empty()).then_some(base))
}

/// A blob of a Puffin footer.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PuffinBlob {
    pub r#type: String,
    pub fields: Vec<i32>,
    pub offset: u64,
    pub length: u64,
    #[serde(rename = "compression-codec")]
    pub compression_codec: Option<String>,
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

#[derive(Deserialize)]
struct PuffinFooter {
    blobs: Vec<PuffinBlob>,
}

/// Reads the uncompressed blobs of the statistics file at `path` that `wanted` accepts: its
/// footer, at its end, locates them.
pub(crate) async fn read_statistics_blobs(
    store_ctx: &StoreContext,
    path: &str,
    file_size: u64,
    footer_size: u64,
    wanted: impl Fn(&PuffinBlob) -> bool,
) -> Result<Vec<(PuffinBlob, Bytes)>> {
    let blobs = read_puffin_footer(store_ctx, path, file_size, footer_size)
        .await?
        .into_iter()
        .filter(|blob| !blob.fields.is_empty() && blob.compression_codec.is_none() && wanted(blob))
        .collect::<Vec<_>>();
    let ranges = blobs
        .iter()
        .map(|blob| blob.offset..blob.offset + blob.length)
        .collect::<Vec<_>>();
    let (store, path) = store_ctx.resolve(path)?;
    let payloads = store
        .get_ranges(&path, &ranges)
        .await
        .map_err(external_error)?;
    Ok(blobs.into_iter().zip(payloads).collect())
}

/// The blobs that the footer of the Puffin file at `path` lists.
pub(crate) async fn read_puffin_footer(
    store_ctx: &StoreContext,
    path: &str,
    file_size: u64,
    footer_size: u64,
) -> Result<Vec<PuffinBlob>> {
    let (store, path) = store_ctx.resolve(path)?;
    let footer = store
        .get_range(&path, file_size.saturating_sub(footer_size)..file_size)
        .await
        .map_err(external_error)?;
    puffin_blobs(&footer)
}

/// The blobs that a Puffin footer, magic to magic, lists. A compressed footer lists none that
/// are read.
pub(crate) fn puffin_blobs(footer: &[u8]) -> Result<Vec<PuffinBlob>> {
    let invalid = || DataFusionError::Execution("invalid Puffin footer".to_string());
    let length = footer.len();
    if length < 16 || &footer[..4] != PUFFIN_MAGIC || &footer[length - 4..] != PUFFIN_MAGIC {
        return Err(invalid());
    }
    let payload_size = u32::from_le_bytes(
        footer[length - 12..length - 8]
            .try_into()
            .map_err(|_| invalid())?,
    ) as usize;
    // The first flag tells a compressed footer.
    if footer[length - 8] & 1 != 0 {
        return Ok(vec![]);
    }
    let payload = footer.get(4..4 + payload_size).ok_or_else(invalid)?;
    let footer: PuffinFooter = serde_json::from_slice(payload).map_err(external_error)?;
    Ok(footer.blobs)
}

/// The fields whose sketches the table's metadata lists for `file`: an entry that took the file of
/// an expired snapshot leaves out the columns whose type changed since.
fn listed_fields(file: &StatisticsFile) -> std::collections::HashSet<i32> {
    file.blob_metadata
        .iter()
        .filter(|blob| blob.r#type == THETA_SKETCH_BLOB)
        .flat_map(|blob| blob.fields.iter().copied())
        .collect()
}

/// The sketches of the statistics file of `file` for the fields `wanted` and the groups
/// `wanted_groups`, or all: a field's theta sketch, and its frequent items sketch if the file
/// holds one with `stride`, and a group's theta sketch.
pub(crate) async fn read_snapshot_sketches(
    store_ctx: &StoreContext,
    file: &StatisticsFile,
    wanted: Option<&[i32]>,
    wanted_groups: Option<&[Vec<i32>]>,
) -> Result<SnapshotSketches> {
    let listed = listed_fields(file);
    let blobs = read_statistics_blobs(
        store_ctx,
        &file.statistics_path,
        u64::try_from(file.file_size_in_bytes).unwrap_or(0),
        u64::try_from(file.file_footer_size_in_bytes).unwrap_or(0),
        |blob| match blob.r#type.as_str() {
            THETA_SKETCH_BLOB | FREQUENT_ITEMS_BLOB => {
                blob.fields.len() == 1
                    && listed.contains(&blob.fields[0])
                    && wanted.is_none_or(|wanted| wanted.contains(&blob.fields[0]))
            }
            COLUMN_GROUP_BLOB => {
                blob.fields.len() > 1
                    && wanted_groups.is_none_or(|wanted| wanted.contains(&blob.fields))
            }
            _ => false,
        },
    )
    .await?;
    let stride = blobs
        .iter()
        .find(|(blob, _)| blob.r#type == FREQUENT_ITEMS_BLOB)
        .and_then(|(blob, _)| blob.properties.get("stride")?.parse().ok());
    let mut columns: Vec<(i32, ColumnSketch)> = vec![];
    let mut groups: Vec<(Vec<i32>, ColumnSketch)> = vec![];
    for (blob, payload) in &blobs {
        let sketch = ColumnSketch {
            theta: payload.to_vec(),
            frequent: None,
        };
        match blob.r#type.as_str() {
            THETA_SKETCH_BLOB => columns.push((blob.fields[0], sketch)),
            COLUMN_GROUP_BLOB => groups.push((blob.fields.clone(), sketch)),
            _ => {}
        }
    }
    for (blob, payload) in blobs {
        let same_stride = blob.properties.get("stride").and_then(|s| s.parse().ok()) == stride;
        if blob.r#type == FREQUENT_ITEMS_BLOB
            && same_stride
            && let Some((_, sketch)) = columns.iter_mut().find(|(id, _)| *id == blob.fields[0])
        {
            sketch.frequent = Some(payload.to_vec());
        }
    }
    Ok(SnapshotSketches {
        columns,
        groups,
        stride,
        unreflected_rows: file_unreflected_rows(file),
        base_snapshot_id: Some(file_base_snapshot_id(file)),
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Snapshots 1 <- 2 <- 3 <- 4 <- 5 <- 6, with statistics of snapshot 1: 2 deletes 10 rows by
    /// copy-on-write, 3 deletes 7 with delete files and promotes column `a` to `long`, 4 compacts,
    /// 5 overwrites all rows and 6 appends.
    fn history() -> TableMetadata {
        let snapshot = |id: i64, operation: &str, schema: i32, summary: serde_json::Value| {
            let mut snapshot = serde_json::json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": 0,
                "manifest-list": "metadata/snap.avro",
                "schema-id": schema,
                "summary": summary
            });
            snapshot["summary"]["operation"] = operation.into();
            if id > 1 {
                snapshot["parent-snapshot-id"] = (id - 1).into();
            }
            snapshot
        };
        let field = |id: i32, name: &str, r#type: &str| serde_json::json!({"id": id, "name": name, "required": false, "type": r#type});
        let blob = |field: i32| {
            serde_json::json!({
                "type": THETA_SKETCH_BLOB,
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": [field],
                "properties": {"ndv": "10", "lakeserve.unreflected-rows": "5"}
            })
        };
        let metadata = serde_json::json!({
            "format-version": 2,
            "location": "file:///tmp/table",
            "last-sequence-number": 6,
            "last-updated-ms": 0,
            "last-column-id": 2,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [field(1, "a", "int"), field(2, "b", "int")]},
                {"type": "struct", "schema-id": 1, "fields": [field(1, "a", "long"), field(2, "b", "int")]}
            ],
            "current-schema-id": 1,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "last-partition-id": 0,
            "properties": {},
            "current-snapshot-id": 6,
            "snapshots": [
                snapshot(1, "append", 0, serde_json::json!({"added-records": "100", "total-records": "100"})),
                snapshot(2, "overwrite", 0, serde_json::json!({
                    "added-records": "990", "deleted-records": "1000", "total-records": "90",
                    "spark.delete.num-deleted-rows": "10"
                })),
                snapshot(3, "delete", 1, serde_json::json!({"added-position-deletes": "7", "total-records": "83"})),
                snapshot(4, "replace", 1, serde_json::json!({
                    "added-records": "83", "deleted-records": "83", "total-records": "83"
                })),
                snapshot(5, "overwrite", 1, serde_json::json!({
                    "added-records": "50", "deleted-records": "83", "total-records": "50"
                })),
                snapshot(6, "append", 1, serde_json::json!({"added-records": "1", "total-records": "51"}))
            ],
            "statistics": [{
                "snapshot-id": 1,
                "statistics-path": "metadata/1.stats",
                "file-size-in-bytes": 100,
                "file-footer-size-in-bytes": 10,
                "blob-metadata": [blob(1), blob(2)]
            }],
            "snapshot-log": [],
            "metadata-log": []
        });
        TableMetadata::from_json(&serde_json::to_vec(&metadata).unwrap()).unwrap()
    }

    #[test]
    fn statistics_count_the_changes_since_they_were_computed() {
        let metadata = history();
        let (file, changed) = statistics_entry(&metadata, 4).unwrap();
        assert_eq!(file.snapshot_id, 1);
        // The rows deleted, not those a copy-on-write delete copied; a compaction changes none.
        assert_eq!(changed, 17);
        assert_eq!(unreflected_rows(&metadata, 4), Some(22));
        assert_eq!(unreflected_rows(&metadata, 1), Some(5));
    }

    #[test]
    fn a_row_level_write_counts_the_rows_it_changed() {
        let metadata = history();
        let mut snapshots = metadata.snapshots.clone();
        let deleted = snapshots.iter_mut().find(|s| s.snapshot_id() == 5).unwrap();
        deleted.summary.additional_properties.insert(
            "spark.delete.num-deleted-rows".to_string(),
            "33".to_string(),
        );
        let metadata = TableMetadata {
            snapshots,
            ..metadata
        };
        let (file, changed) = statistics_entry(&metadata, 6).unwrap();
        assert_eq!((file.snapshot_id, changed), (1, 1 + 33 + 17));
    }

    #[test]
    fn an_overwrite_without_its_statistics_counts_every_row_it_changed() {
        let metadata = history();
        // The 83 rows it deleted and the 50 it added, which leave the statistics stale.
        assert_eq!(statistics_entry(&metadata, 5).unwrap().1, 17 + 83 + 50);
        assert_eq!(unreflected_rows(&metadata, 6), Some(5 + 17 + 133 + 1));
    }

    #[test]
    fn writes_of_fewer_rows_than_their_stride_expected_keep_no_frequencies() {
        let sketches = |stride| SnapshotSketches {
            unreflected_rows: 0,
            base_snapshot_id: None,
            groups: vec![],
            columns: vec![(
                1,
                ColumnSketch {
                    theta: vec![1],
                    frequent: Some(vec![2]),
                },
            )],
            stride,
        };
        // A stride for 10^9 rows, of which a write wrote 10^5.
        let thin = replacing_sketches(sketches(Some(15_258)), 100_000);
        assert_eq!(thin.stride, None);
        assert_eq!(thin.columns[0].1.frequent, None);
        let counted = replacing_sketches(sketches(Some(15_258)), 1_000_000_000);
        assert_eq!(counted, sketches(Some(15_258)));
    }

    /// The sketch of the values `values`, as a writer sketches them.
    fn theta(values: std::ops::Range<i64>) -> ColumnSketch {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use lakeserve_function::aggregate::iceberg_column_statistics::ColumnGroupSketcher;

        let mut sketcher = ColumnGroupSketcher::new().unwrap();
        let values: ArrayRef = std::sync::Arc::new(Int64Array::from_iter_values(values));
        sketcher.update(&[values.clone(), values]).unwrap();
        sketcher.finish().unwrap()
    }

    #[test]
    fn groups_merge_travel_and_are_listed_with_the_staleness_of_columns() {
        let column = |values| (1, theta(values));
        let mut ours = SnapshotSketches {
            columns: vec![column(0..10)],
            groups: vec![(vec![1, 2], theta(0..100)), (vec![1, 3], theta(0..5))],
            stride: None,
            unreflected_rows: 7,
            base_snapshot_id: Some(3),
        };
        let theirs = SnapshotSketches {
            columns: vec![column(5..20)],
            groups: vec![(vec![1, 2], theta(50..150))],
            ..Default::default()
        };
        // Only the groups both sketched hold the rows of both.
        ours.merge(&theirs).unwrap();
        assert_eq!(
            ours.groups
                .iter()
                .map(|(f, _)| f.clone())
                .collect::<Vec<_>>(),
            vec![vec![1, 2]]
        );
        let written = WrittenStatistics {
            replace: false,
            sketches: Some(SnapshotSketches {
                unreflected_rows: 0,
                base_snapshot_id: None,
                ..ours.clone()
            }),
        };
        assert_eq!(
            WrittenStatistics::from_json(&written.to_json().unwrap()).unwrap(),
            written
        );

        let blobs = statistics_blobs(9, 4, &ours).unwrap();
        let (group, _) = blobs
            .iter()
            .find(|(blob, _)| blob.r#type == COLUMN_GROUP_BLOB)
            .unwrap();
        assert_eq!(group.fields, vec![1, 2]);
        assert_eq!(group.properties["ndv"], "150");
        assert_eq!(group.properties[UNREFLECTED_ROWS], "7");
        assert_eq!(group.properties[BASE_SNAPSHOT_ID], "3");
        let file = statistics_file(9, "metadata/9.stats".to_string(), 100, 10, blobs);
        // The table's metadata lists the theta blobs of columns, and the first names the groups.
        assert!(
            file.blob_metadata
                .iter()
                .all(|blob| blob.r#type == THETA_SKETCH_BLOB)
        );
        assert_eq!(file.blob_metadata[0].properties[COLUMN_GROUPS], "1,2:150");
        assert_eq!(listed_column_groups(&file), vec![(vec![1, 2], 150)]);
    }

    #[test]
    fn an_append_keeps_the_groups_counted_after_its_planning_and_drops_its_own() {
        let ndv = |sketches: &SnapshotSketches| {
            sketches
                .groups
                .iter()
                .map(|(fields, sketch)| (fields.clone(), sketch.theta_blob().unwrap().1))
                .collect::<Vec<_>>()
        };
        // The base holds a group, 1,3, that `compute_table_stats` committed while the append ran.
        let mut base = SnapshotSketches {
            columns: vec![(1, theta(0..10))],
            groups: vec![(vec![1, 2], theta(0..100)), (vec![1, 3], theta(0..5))],
            stride: None,
            unreflected_rows: 7,
            base_snapshot_id: Some(3),
        };
        // The append sketched 1,2 and a group, 2,3, that the base doesn't hold.
        let appended = SnapshotSketches {
            columns: vec![(1, theta(5..20))],
            groups: vec![(vec![1, 2], theta(50..150)), (vec![2, 3], theta(0..1000))],
            ..Default::default()
        };
        base.merge_appended(&appended).unwrap();
        // 1,2 holds the rows of both; 1,3 keeps its base count; 2,3 would miss the base's rows.
        assert_eq!(ndv(&base), vec![(vec![1, 2], 150), (vec![1, 3], 5)]);
        assert_eq!(base.columns.len(), 1);
        assert_eq!(base.columns[0].1.theta_blob().unwrap().1, 20);
        // The columns' staleness stays that of the base.
        assert_eq!(base.unreflected_rows, 7);
        let blobs = statistics_blobs(9, 4, &base).unwrap();
        let file = statistics_file(9, "metadata/9.stats".to_string(), 100, 10, blobs);
        assert_eq!(
            listed_column_groups(&file),
            vec![(vec![1, 2], 150), (vec![1, 3], 5)]
        );
        assert_eq!(file_unreflected_rows(&file), 7);

        // Writer partitions of one write merge only the groups both sketched.
        let mut partition = SnapshotSketches {
            groups: vec![(vec![1, 2], theta(0..100)), (vec![1, 3], theta(0..5))],
            ..Default::default()
        };
        partition.merge(&appended).unwrap();
        assert_eq!(ndv(&partition), vec![(vec![1, 2], 150)]);
    }

    #[test]
    fn puffin_files_frame_their_blobs_and_footer() {
        let blob = |field: i32| BlobMetadata {
            r#type: THETA_SKETCH_BLOB.to_string(),
            snapshot_id: 7,
            sequence_number: 3,
            fields: vec![field],
            properties: HashMap::from([("ndv".to_string(), "42".to_string())]),
        };
        let (bytes, footer_size) =
            encode_puffin(&[(blob(1), vec![1, 2, 3]), (blob(2), vec![4, 5])]).unwrap();
        let footer = &bytes[bytes.len() - footer_size as usize..];
        let blobs = puffin_blobs(footer).unwrap();
        for (blob, expected) in blobs.iter().zip([&[1_u8, 2, 3][..], &[4, 5]]) {
            let range = blob.offset as usize..(blob.offset + blob.length) as usize;
            assert_eq!(&bytes[range], expected);
            assert_eq!(blob.r#type, THETA_SKETCH_BLOB);
            assert_eq!(blob.properties["ndv"], "42");
        }
        assert_eq!(blobs[1].fields, vec![2]);
    }
}
