//! The `partitions` metadata table: what the live files of a snapshot amount to in each partition.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{Result, ScalarValue};
use futures::{StreamExt, TryStreamExt, stream};

use super::files::{partition_field, u64_to_i64, unified_partition, unified_partition_type};
use super::time::{timestamp_field, timestamp_micros};
use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::files_relation::partition_concurrency;
use crate::spec::types::values::Literal;
use crate::spec::{DataContentType, DataFile, TableMetadata, Type};
use crate::table::Table;
use crate::table::files::{
    EntrySelection, ManifestScope, SnapshotScope, manifest_entries, scan_manifests,
};
use crate::utils::conversions::to_scalar;

pub(super) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let mut fields = vec![];
    if let Some(partition) = partition_field(unified_partition_type(metadata)?)? {
        fields.extend([partition, Field::new("spec_id", DataType::Int32, false)]);
    }
    fields.extend([
        Field::new("record_count", DataType::Int64, false),
        Field::new("file_count", DataType::Int32, false),
        Field::new("total_data_file_size_in_bytes", DataType::Int64, false),
        Field::new("position_delete_record_count", DataType::Int64, false),
        Field::new("position_delete_file_count", DataType::Int32, false),
        Field::new("equality_delete_record_count", DataType::Int64, false),
        Field::new("equality_delete_file_count", DataType::Int32, false),
        timestamp_field("last_updated_at").with_nullable(true),
        Field::new("last_updated_snapshot_id", DataType::Int64, true),
    ]);
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// The files of one kind in a partition.
#[derive(Default)]
struct Files {
    records: u64,
    files: i32,
    bytes: u64,
}

/// The live files of a partition.
struct Partition {
    /// The spec of the files that the last snapshot known to change the partition added.
    spec_id: i32,
    data: Files,
    position_deletes: Files,
    equality_deletes: Files,
    /// The commit time and id of that snapshot, unless every one has expired.
    updated: Option<(i64, i64)>,
}

impl Partition {
    fn new(spec_id: i32) -> Self {
        Self {
            spec_id,
            data: Files::default(),
            position_deletes: Files::default(),
            equality_deletes: Files::default(),
            updated: None,
        }
    }

    /// Counts `file`, which the snapshot `added`, a commit time and an id, added.
    fn add(&mut self, file: &DataFile, added: Option<(i64, i64)>) {
        if let Some(added) = added
            && self.updated.is_none_or(|updated| added.0 > updated.0)
        {
            self.updated = Some(added);
            self.spec_id = file.partition_spec_id;
        }
        let files = match file.content {
            DataContentType::Data => &mut self.data,
            DataContentType::PositionDeletes => &mut self.position_deletes,
            DataContentType::EqualityDeletes => &mut self.equality_deletes,
        };
        files.records += file.record_count;
        files.files += 1;
        files.bytes += file.file_size_in_bytes;
    }
}

/// The partitions with live files in the snapshot in `scope`, in the order their files are listed.
pub(super) async fn batch(
    table: &Table,
    cache: &IcebergMetadataCache,
    scope: SnapshotScope,
) -> Result<RecordBatch> {
    let metadata = table.metadata();
    let store = table.store_context();
    let manifests = scan_manifests(
        store,
        metadata,
        &ManifestScope {
            snapshots: scope,
            content: None,
        },
        Some((cache, table.table_url())),
    )
    .await?;
    let committed = metadata
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id(), snapshot.timestamp_ms()))
        .collect::<HashMap<_, _>>();
    let partition_type = unified_partition_type(metadata)?;
    let selection = EntrySelection::live();
    let mut indexes = HashMap::<Literal, usize>::new();
    let mut partitions = Vec::<(Literal, Partition)>::new();
    let mut entries = std::pin::pin!(
        stream::iter(manifests)
            .map(|manifest| async move { manifest_entries(store, &manifest).await })
            .buffered(partition_concurrency(1))
    );
    while let Some(entries) = entries.try_next().await? {
        for entry in entries.iter().filter(|entry| selection.matches(entry)) {
            let file = &entry.data_file;
            let key = unified_partition(&metadata.partition_specs, file, &partition_type)?;
            let index = match indexes.entry(key) {
                Entry::Occupied(index) => *index.get(),
                Entry::Vacant(index) => {
                    let partition = Partition::new(file.partition_spec_id);
                    partitions.push((index.key().clone(), partition));
                    *index.insert(partitions.len() - 1)
                }
            };
            let added = entry
                .snapshot_id
                .and_then(|id| Some((*committed.get(&id)?, id)));
            partitions[index].1.add(file, added);
        }
    }

    let counts = |files: fn(&Partition) -> &Files| -> Result<[ArrayRef; 2]> {
        let records = partitions
            .iter()
            .map(|(_, partition)| u64_to_i64(files(partition).records, "record count"))
            .collect::<Result<Vec<_>>>()?;
        let files = partitions
            .iter()
            .map(|(_, partition)| files(partition).files);
        Ok([
            Arc::new(Int64Array::from(records)),
            Arc::new(Int32Array::from_iter_values(files)),
        ])
    };
    let schema = schema(metadata)?;
    if partitions.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let mut columns = Vec::<ArrayRef>::with_capacity(schema.fields().len());
    if !partition_type.fields().is_empty() {
        let partition_type = Type::Struct(partition_type);
        columns.push(ScalarValue::iter_to_array(
            partitions
                .iter()
                .map(|(values, _)| to_scalar(values, &partition_type))
                .collect::<Result<Vec<_>>>()?,
        )?);
        columns.push(Arc::new(Int32Array::from_iter_values(
            partitions.iter().map(|(_, partition)| partition.spec_id),
        )));
    }
    let bytes = partitions
        .iter()
        .map(|(_, partition)| u64_to_i64(partition.data.bytes, "file size"))
        .collect::<Result<Vec<_>>>()?;
    let updated_at = partitions
        .iter()
        .map(|(_, partition)| partition.updated.map(|(at, _)| timestamp_micros(at)))
        .map(Option::transpose)
        .collect::<Result<Vec<_>>>()?;
    columns.extend(counts(|partition| &partition.data)?);
    columns.push(Arc::new(Int64Array::from(bytes)));
    columns.extend(counts(|partition| &partition.position_deletes)?);
    columns.extend(counts(|partition| &partition.equality_deletes)?);
    columns.push(Arc::new(
        TimestampMicrosecondArray::from(updated_at).with_timezone("UTC"),
    ));
    columns.push(Arc::new(Int64Array::from_iter(
        partitions
            .iter()
            .map(|(_, partition)| partition.updated.map(|(_, id)| id)),
    )));
    RecordBatch::try_new(schema, columns).map_err(Into::into)
}
