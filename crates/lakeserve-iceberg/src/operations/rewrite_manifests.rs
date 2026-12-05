//! `rewrite_manifests`: replaces the manifests of one partition spec with manifests of the
//! target size whose entries are ordered by partition, as Iceberg's action does, so that a scan
//! reads only the manifests of the partitions it selects. The snapshot it commits holds the
//! same files as its parent.

use std::cmp::Ordering;

use datafusion_common::{DataFusionError, Result, plan_err};

use super::SnapshotProducer;
use super::summary::SnapshotMetrics;
use crate::io::{StoreContext, load_manifest, load_manifest_list_with_version};
use crate::spec::manifest::{ManifestEntry, ManifestMetadata, ManifestWriterBuilder};
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::{
    FormatVersion, Literal, MAIN_BRANCH, ManifestContentType, ManifestFile, ManifestStatus,
    Operation, SnapshotBuilder, SnapshotReference, SnapshotRetention, TableMetadata,
    TableRequirement, TableUpdate,
};
use crate::utils::{WritePathMode, join_table_uri};

const TARGET_SIZE_PROPERTY: &str = "commit.manifest.target-size-bytes";
const DEFAULT_TARGET_SIZE: u64 = 8 * 1024 * 1024;

/// The snapshot that replaces manifests of a table, and the objects it needs written.
pub(crate) struct ManifestRewrite {
    pub requirements: Vec<TableRequirement>,
    pub updates: Vec<TableUpdate>,
    /// The manifests and the manifest list to write, by their paths in the table.
    pub objects: Vec<(String, Vec<u8>)>,
    pub rewritten_manifests: usize,
    pub added_manifests: usize,
}

/// The manifests of one content, read with what they inherit from the manifest list.
struct Rewritten {
    metadata: ManifestMetadata,
    entries: Vec<ManifestEntry>,
    bytes: u64,
}

/// Prepares the rewrite of the manifests of `spec_id`, the table's current partition spec if
/// not given, in the current snapshot of `metadata`. `None` if there is nothing to rewrite:
/// no snapshot, no manifest of the spec, or one manifest that fits the target size already.
pub(crate) async fn prepare_manifest_rewrite(
    store: &StoreContext,
    table_uri: &str,
    mut metadata: TableMetadata,
    spec_id: Option<i32>,
) -> Result<Option<ManifestRewrite>> {
    let spec_id = spec_id.unwrap_or(metadata.default_spec_id);
    if !metadata
        .partition_specs
        .iter()
        .any(|spec| spec.spec_id() == spec_id)
    {
        return plan_err!("Iceberg table has no partition spec {spec_id}");
    }
    let Some(parent) = metadata.current_snapshot().cloned() else {
        return Ok(None);
    };
    let target_size = match metadata.properties.get(TARGET_SIZE_PROPERTY) {
        Some(value) => value
            .parse::<u64>()
            .ok()
            .filter(|size| *size > 0)
            .ok_or_else(|| {
                DataFusionError::Plan(format!("Invalid {TARGET_SIZE_PROPERTY}: {value}"))
            })?,
        None => DEFAULT_TARGET_SIZE,
    };
    let format_version = metadata.format_version;
    let list = load_manifest_list_with_version(store, parent.manifest_list(), format_version)
        .await?
        .into_entries();
    let snapshot_id = crate::utils::snapshot_id::generate_snapshot_id();
    let sequence_number = match format_version {
        FormatVersion::V1 => 0,
        _ => metadata
            .last_sequence_number
            .checked_add(1)
            .ok_or_else(|| {
                DataFusionError::Execution("the table's sequence numbers are exhausted".to_string())
            })?,
    };

    let mut objects = vec![];
    let mut manifests = vec![];
    let (mut rewritten_manifests, mut added_manifests, mut entries_processed) = (0, 0, 0);
    for content in [ManifestContentType::Data, ManifestContentType::Deletes] {
        let (selected, kept): (Vec<_>, Vec<_>) = list
            .iter()
            .filter(|manifest| manifest.content == content)
            .cloned()
            .partition(|manifest| manifest.partition_spec_id == spec_id);
        manifests.extend(kept);
        let Some(mut rewritten) = read(store, &selected, format_version).await? else {
            continue;
        };
        let outputs = usize::try_from(rewritten.bytes.div_ceil(target_size))
            .unwrap_or(usize::MAX)
            .max(1);
        if outputs == 1 && selected.len() == 1 {
            manifests.extend(selected);
            continue;
        }
        rewritten_manifests += selected.len();
        entries_processed += rewritten.entries.len();
        rewritten
            .entries
            .sort_by(|left, right| compare(&left.data_file.partition, &right.data_file.partition));
        let per_manifest = rewritten.entries.len().div_ceil(outputs).max(1);
        let mut entries = rewritten.entries.into_iter().peekable();
        while entries.peek().is_some() {
            let mut writer =
                ManifestWriterBuilder::new(Some(snapshot_id), None, rewritten.metadata.clone())
                    .build();
            for entry in entries.by_ref().take(per_manifest) {
                writer
                    .add_existing_entry(entry)
                    .map_err(DataFusionError::Execution)?;
            }
            let bytes = writer
                .to_avro_bytes_v2()
                .map_err(DataFusionError::Execution)?;
            let path = format!("metadata/manifest-{}.avro", uuid::Uuid::new_v4());
            let mut manifest = writer
                .into_manifest_file(
                    join_table_uri(table_uri, &path, &WritePathMode::Absolute),
                    sequence_number,
                    snapshot_id,
                )
                .map_err(DataFusionError::Execution)?;
            manifest.manifest_length = i64::try_from(bytes.len()).map_err(|_| {
                DataFusionError::Execution("Iceberg manifest length exceeds i64".to_string())
            })?;
            objects.push((path, bytes));
            manifests.push(manifest);
            added_manifests += 1;
        }
    }
    if rewritten_manifests == 0 {
        return Ok(None);
    }

    // As in every snapshot, a data manifest without a first row ID reserves the IDs of the
    // rows it lists; its entries keep the IDs they had.
    let first_row_id = metadata.row_lineage_start_row_id();
    let mut added_rows = 0;
    if let Some(first_row_id) = first_row_id {
        for manifest in &mut manifests {
            if manifest.content == ManifestContentType::Data && manifest.first_row_id.is_none() {
                manifest.first_row_id = Some(first_row_id + added_rows);
                added_rows += manifest.added_rows_count.unwrap_or(0)
                    + manifest.existing_rows_count.unwrap_or(0);
            }
        }
    }
    let kept_manifests = manifests.len() - added_manifests;
    let summary = SnapshotMetrics::default()
        .summary(Operation::Replace, Some(parent.summary()))
        .with_property("manifests-created", added_manifests)
        .with_property("manifests-replaced", rewritten_manifests)
        .with_property("manifests-kept", kept_manifests)
        .with_property("entries-processed", entries_processed);
    let mut list_writer = ManifestListWriter::new();
    for manifest in manifests {
        list_writer.append(manifest);
    }
    let list = list_writer
        .to_bytes_with_context(ManifestListWriteContext {
            version: format_version,
            snapshot_id,
            parent_snapshot_id: Some(parent.snapshot_id()),
            sequence_number,
            first_row_id,
        })
        .map_err(DataFusionError::Execution)?;
    let list_path = format!(
        "metadata/snap-{snapshot_id}-1-{}.avro",
        uuid::Uuid::new_v4()
    );
    let mut snapshot = SnapshotBuilder::new()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent.snapshot_id())
        .with_sequence_number(sequence_number)
        .with_timestamp_ms(crate::utils::timestamp::monotonic_timestamp_ms())
        .with_manifest_list(join_table_uri(
            table_uri,
            &list_path,
            &WritePathMode::Absolute,
        ))
        .with_summary(summary)
        .with_schema_id(parent.schema_id().unwrap_or(metadata.current_schema_id));
    if let Some(first_row_id) = first_row_id {
        snapshot = snapshot
            .with_first_row_id(first_row_id)
            .with_added_rows(added_rows);
    }
    let snapshot = snapshot.build().map_err(DataFusionError::Execution)?;
    objects.push((list_path, list));
    let retention = match metadata.refs.get(MAIN_BRANCH) {
        Some(reference) => reference.retention.clone(),
        None => SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
        },
    };
    Ok(Some(ManifestRewrite {
        requirements: vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(parent.snapshot_id()),
        }],
        updates: vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference {
                    snapshot_id,
                    retention,
                },
            },
        ],
        objects,
        rewritten_manifests,
        added_manifests,
    }))
}

/// The live entries of `manifests`, each with the snapshot, the sequence numbers and the first
/// row ID it inherits from its manifest, and the metadata of the first. `None` for none.
async fn read(
    store: &StoreContext,
    manifests: &[ManifestFile],
    format_version: FormatVersion,
) -> Result<Option<Rewritten>> {
    let mut rewritten: Option<Rewritten> = None;
    for descriptor in manifests {
        let (entries, mut metadata) = load_manifest(store, &descriptor.manifest_path)
            .await?
            .into_parts();
        metadata.format_version = format_version;
        metadata.content = descriptor.content.clone();
        let rewritten = rewritten.get_or_insert(Rewritten {
            metadata,
            entries: vec![],
            bytes: 0,
        });
        rewritten.bytes += u64::try_from(descriptor.manifest_length).unwrap_or(0);
        let mut next_row_id = match descriptor.content {
            ManifestContentType::Data => descriptor.first_row_id,
            ManifestContentType::Deletes => None,
        };
        for entry in entries {
            if entry.status == ManifestStatus::Deleted {
                continue;
            }
            let mut entry = SnapshotProducer::materialize_inherited_entry(
                entry.as_ref().clone(),
                descriptor,
                &mut next_row_id,
            )
            .map_err(DataFusionError::Execution)?;
            entry.data_file.partition_spec_id = descriptor.partition_spec_id;
            rewritten.entries.push(entry);
        }
    }
    Ok(rewritten)
}

/// The order of two partitions of one spec: by their values in turn, nulls first.
fn compare(left: &[Option<Literal>], right: &[Option<Literal>]) -> Ordering {
    left.iter()
        .zip(right)
        .map(|pair| match pair {
            (Some(Literal::Primitive(left)), Some(Literal::Primitive(right))) => left.cmp(right),
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            _ => Ordering::Equal,
        })
        .find(|order| order.is_ne())
        .unwrap_or(Ordering::Equal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::PrimitiveLiteral;

    #[test]
    fn partitions_are_ordered_by_their_values_in_turn_with_nulls_first() {
        let int = |value: i32| Some(Literal::Primitive(PrimitiveLiteral::Int(value)));
        let mut partitions = vec![
            vec![int(2), int(1)],
            vec![None, int(5)],
            vec![int(1), int(9)],
            vec![int(1), None],
        ];
        partitions.sort_by(|left, right| compare(left, right));
        assert_eq!(
            partitions,
            [
                vec![None, int(5)],
                vec![int(1), None],
                vec![int(1), int(9)],
                vec![int(2), int(1)],
            ]
        );
    }
}
