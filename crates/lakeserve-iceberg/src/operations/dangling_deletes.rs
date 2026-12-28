//! The delete files that a rewrite of data files leaves applying to no data file, which the
//! `remove-dangling-deletes` option of `rewrite_data_files` removes with the rewrite, as
//! Iceberg's `RemoveDanglingDeleteFiles` action does after one.

use std::collections::{HashMap, HashSet};

use datafusion_common::Result;
use futures::{StreamExt, TryStreamExt, stream};

use crate::io::StoreContext;
use crate::spec::delete_index::referenced_path;
use crate::spec::{
    DataContentType, DataFile, ManifestContentType, PartitionKey, PartitionKeys, PartitionSpec,
    TableMetadata,
};
use crate::table::files::{
    EntrySelection, ManifestScope, SnapshotScope, manifest_entries, scan_manifests,
};

/// How many manifests are read at once.
const MANIFEST_CONCURRENCY: usize = 8;

/// A live file of a snapshot with its data sequence number.
struct LiveFile {
    file: DataFile,
    sequence_number: i64,
}

/// The delete files of the current snapshot of `metadata` that apply to no data file once the
/// data files at `removed` are replaced by `added`, which take the data sequence number
/// `added_sequence_number`.
pub(crate) async fn dangling_delete_files(
    store: &StoreContext,
    metadata: &TableMetadata,
    removed: &[String],
    added: &[DataFile],
    added_sequence_number: i64,
) -> Result<Vec<DataFile>> {
    let manifests = scan_manifests(
        store,
        metadata,
        &ManifestScope {
            snapshots: SnapshotScope::Current,
            content: None,
        },
        None,
    )
    .await?;
    if !manifests
        .iter()
        .any(|manifest| manifest.content == ManifestContentType::Deletes)
    {
        return Ok(vec![]);
    }
    let selection = EntrySelection::live();
    let entries = stream::iter(manifests)
        .map(|manifest| async move { manifest_entries(store, &manifest).await })
        .buffered(MANIFEST_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    let removed = removed.iter().map(String::as_str).collect::<HashSet<_>>();
    let (mut data, mut deletes) = (vec![], vec![]);
    for entry in entries.into_iter().flatten() {
        if !selection.matches(&entry) {
            continue;
        }
        let live = LiveFile {
            sequence_number: entry.sequence_number.unwrap_or(0),
            file: entry.data_file,
        };
        match live.file.content {
            DataContentType::Data if removed.contains(live.file.file_path.as_str()) => {}
            DataContentType::Data => data.push(live),
            _ => deletes.push(live),
        }
    }
    data.extend(added.iter().map(|file| LiveFile {
        file: file.clone(),
        sequence_number: added_sequence_number,
    }));
    let keys = PartitionKeys::new(&metadata.partition_specs, &metadata.schemas);
    Ok(dangling(&data, deletes, &metadata.partition_specs, &keys))
}

/// The files of `deletes` that delete no row of `data`: a deletion vector or a delete file
/// of one data file whose data file is gone; a position delete file of a partition that has no
/// data file as old as it; an equality delete file whose partition, or the table if its spec
/// is unpartitioned, has no data file older than it.
fn dangling(
    data: &[LiveFile],
    deletes: Vec<LiveFile>,
    specs: &[PartitionSpec],
    keys: &PartitionKeys,
) -> Vec<DataFile> {
    let paths = data
        .iter()
        .map(|live| live.file.file_path.as_str())
        .collect::<HashSet<_>>();
    // By partition, and for files that a promotion of a date left in other buckets than newer
    // ones, by that in any bucket.
    let mut oldest_in_partition = HashMap::<PartitionKey, i64>::new();
    for live in data {
        for key in std::iter::once(keys.of(&live.file)).chain(keys.data_in_any_bucket(&live.file)) {
            oldest_in_partition
                .entry(key)
                .and_modify(|oldest| *oldest = (*oldest).min(live.sequence_number))
                .or_insert(live.sequence_number);
        }
    }
    let oldest = data.iter().map(|live| live.sequence_number).min();
    let unpartitioned = |file: &DataFile| {
        specs
            .iter()
            .find(|spec| spec.spec_id() == file.partition_spec_id)
            .is_none_or(PartitionSpec::is_unpartitioned)
    };
    deletes
        .into_iter()
        .filter(|delete| {
            let file = &delete.file;
            if let Some(path) = referenced_path(file) {
                return !paths.contains(path.as_str());
            }
            let equality = file.content == DataContentType::EqualityDeletes;
            let oldest = if equality && unpartitioned(file) {
                oldest
            } else {
                std::iter::once(keys.of(file))
                    .chain(keys.deletes_in_any_bucket(file))
                    .filter_map(|key| oldest_in_partition.get(&key).copied())
                    .min()
            };
            match oldest {
                None => true,
                // An equality delete applies to data files older than it, a position delete
                // to those as old as it too.
                Some(oldest) if equality => oldest >= delete.sequence_number,
                Some(oldest) => oldest > delete.sequence_number,
            }
        })
        .map(|delete| delete.file)
        .collect()
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::spec::{Literal, PrimitiveLiteral, Transform};

    const DATA: DataContentType = DataContentType::Data;
    const POSITION_DELETES: DataContentType = DataContentType::PositionDeletes;
    const EQUALITY_DELETES: DataContentType = DataContentType::EqualityDeletes;

    fn file(
        content: DataContentType,
        path: &str,
        spec_id: i32,
        partition: Option<i32>,
    ) -> DataFile {
        let mut file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": path, "file_format": "PARQUET",
            "partition": [], "record_count": 10, "file_size_in_bytes": 100,
            "partition_spec_id": spec_id
        }))
        .expect("file");
        file.content = content;
        file.partition = partition
            .map(|value| Some(Literal::Primitive(PrimitiveLiteral::Int(value))))
            .into_iter()
            .collect();
        file
    }

    fn live(file: DataFile, sequence_number: i64) -> LiveFile {
        LiveFile {
            file,
            sequence_number,
        }
    }

    fn specs() -> Vec<PartitionSpec> {
        vec![
            PartitionSpec::unpartitioned_spec(),
            PartitionSpec::builder()
                .with_spec_id(1)
                .add_field(1, "part", Transform::Identity)
                .build(),
        ]
    }

    fn dangling_paths(data: &[LiveFile], deletes: Vec<LiveFile>) -> Vec<String> {
        let mut paths = dangling(data, deletes, &specs(), &PartitionKeys::default())
            .into_iter()
            .map(|file| file.file_path)
            .collect::<Vec<_>>();
        paths.sort();
        paths
    }

    #[test]
    fn deletes_of_one_file_dangle_once_the_file_is_gone() {
        let data = [live(file(DATA, "d/kept", 1, Some(1)), 3)];
        let mut of_kept = file(POSITION_DELETES, "p/kept", 1, Some(1));
        of_kept.referenced_data_file = Some("d/kept".to_string());
        let mut of_gone = file(POSITION_DELETES, "p/gone", 1, Some(1));
        of_gone.referenced_data_file = Some("d/gone".to_string());
        assert_eq!(
            dangling_paths(&data, vec![live(of_kept, 4), live(of_gone, 4)]),
            ["p/gone"]
        );
    }

    #[test]
    fn partition_deletes_dangle_by_the_oldest_data_file_of_their_partition() {
        let data = [
            live(file(DATA, "d/1", 1, Some(1)), 5),
            live(file(DATA, "d/2", 1, Some(2)), 2),
        ];
        let deletes = vec![
            // Partition 1 has no data file as old as 4, and one as old as 5.
            live(file(POSITION_DELETES, "p/1-4", 1, Some(1)), 4),
            live(file(POSITION_DELETES, "p/1-5", 1, Some(1)), 5),
            // An equality delete applies only to older data files.
            live(file(EQUALITY_DELETES, "e/1-5", 1, Some(1)), 5),
            live(file(EQUALITY_DELETES, "e/1-6", 1, Some(1)), 6),
            live(file(EQUALITY_DELETES, "e/2-2", 1, Some(2)), 2),
            live(file(EQUALITY_DELETES, "e/2-3", 1, Some(2)), 3),
            // Partition 3 has no data file.
            live(file(EQUALITY_DELETES, "e/3-9", 1, Some(3)), 9),
        ];
        assert_eq!(
            dangling_paths(&data, deletes),
            ["e/1-5", "e/2-2", "e/3-9", "p/1-4"]
        );
    }

    /// The data files hold the DATE that their partition was before its promotion, and the deletes
    /// the TIMESTAMP that it is since.
    #[test]
    fn deletes_of_a_promoted_date_partition_do_not_dangle() {
        use crate::spec::{NestedField, PrimitiveType, Schema, Type};
        let schema = Schema::builder()
            .with_fields([NestedField::optional(
                1,
                "part",
                Type::Primitive(PrimitiveType::Timestamp),
            )
            .into()])
            .build()
            .expect("schema");
        let keys = PartitionKeys::new(&specs(), [&schema]);
        let delete = |path, content, value| {
            let mut delete = file(content, path, 1, None);
            delete.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Long(value)))];
            live(delete, 4)
        };
        let midnight = 19723 * 86_400_000_000;
        let dangling = dangling(
            &[live(file(DATA, "d/1", 1, Some(19723)), 1)],
            vec![
                delete("p/1", POSITION_DELETES, midnight),
                delete("e/1", EQUALITY_DELETES, midnight),
                delete("e/2", EQUALITY_DELETES, midnight + 1),
            ],
            &specs(),
            &keys,
        );
        let paths = dangling.iter().map(|file| file.file_path.as_str());
        assert_eq!(paths.collect::<Vec<_>>(), ["e/2"]);
    }

    /// The promotion of a bucketed date moves its values to other buckets, where the equality
    /// deletes that name them still apply to the files of the date.
    #[test]
    fn deletes_of_a_promoted_date_in_another_bucket_do_not_dangle() {
        use crate::spec::{NestedField, PrimitiveType, Schema, Type};
        let schema = |id, primitive| {
            Schema::builder()
                .with_schema_id(id)
                .with_fields([NestedField::optional(1, "d", Type::Primitive(primitive)).into()])
                .build()
                .expect("schema")
        };
        let specs = [PartitionSpec::builder()
            .with_spec_id(1)
            .add_field(1, "d_bucket", Transform::Bucket(16))
            .build()];
        let timestamps = schema(1, PrimitiveType::Timestamp);
        let promoted = [schema(0, PrimitiveType::Date), timestamps.clone()];
        for (schemas, expected) in [
            (&promoted[..], vec!["e/no-key", "e/older", "p/1"]),
            (
                std::slice::from_ref(&timestamps),
                vec!["e/1", "e/no-key", "e/older", "p/1"],
            ),
        ] {
            let delete = |path, content, equality_ids, sequence| {
                let mut delete = file(content, path, 1, Some(9));
                delete.equality_ids = equality_ids;
                live(delete, sequence)
            };
            let mut paths = dangling(
                &[live(file(DATA, "d/1", 1, Some(3)), 2)],
                vec![
                    delete("p/1", POSITION_DELETES, vec![], 4),
                    delete("e/1", EQUALITY_DELETES, vec![1], 4),
                    delete("e/older", EQUALITY_DELETES, vec![1], 2),
                    delete("e/no-key", EQUALITY_DELETES, vec![2], 4),
                ],
                &specs,
                &PartitionKeys::new(&specs, schemas),
            )
            .into_iter()
            .map(|file| file.file_path)
            .collect::<Vec<_>>();
            paths.sort();
            assert_eq!(paths, expected);
        }
    }

    #[test]
    fn unpartitioned_equality_deletes_apply_to_every_partition() {
        let data = [
            live(file(DATA, "d/1", 1, Some(1)), 5),
            live(file(DATA, "d/2", 1, Some(2)), 2),
        ];
        let deletes = vec![
            live(file(EQUALITY_DELETES, "e/2", 0, None), 2),
            live(file(EQUALITY_DELETES, "e/3", 0, None), 3),
            // A position delete of the unpartitioned spec applies to its files alone.
            live(file(POSITION_DELETES, "p/9", 0, None), 9),
        ];
        assert_eq!(dangling_paths(&data, deletes), ["e/2", "p/9"]);
        assert_eq!(
            dangling_paths(&[], vec![live(file(EQUALITY_DELETES, "e/1", 0, None), 1)]),
            ["e/1"]
        );
    }
}
