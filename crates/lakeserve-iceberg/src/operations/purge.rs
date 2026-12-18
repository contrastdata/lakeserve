// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The files that `DROP TABLE ... PURGE` deletes: everything the table's metadata versions
//! reach, as Iceberg's `DeleteReachableFiles` finds them.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use datafusion_common::{DataFusionError, Result, plan_err};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use url::Url;

use crate::io::{StoreContext, absolute_location, load_manifest, load_manifest_list};
use crate::spec::TableMetadata;
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_location_to_object_path_string,
};
use crate::utils::external_error;

const GC_ENABLED_KEY: &str = "gc.enabled";
const VERSION_HINT_FILE: &str = "metadata/version-hint.text";
/// How many manifests and manifest lists are read at once.
const READ_CONCURRENCY: usize = 16;

/// Lists the files the table at `metadata_location` reaches, data files first and metadata
/// files last. It fails if the table's `gc.enabled` property is false, as Spark does.
///
/// Everything the snapshots of the current metadata reach must be readable, so that a table
/// that cannot be fully listed is not purged at all. Snapshots that only earlier metadata
/// versions name are listed as far as their files still exist: after `expire_snapshots`, the
/// earlier versions name manifest lists and manifests that are gone.
pub async fn reachable_files(
    table_url: &Url,
    object_store: &Arc<dyn ObjectStore>,
    metadata_location: &str,
) -> Result<Vec<String>> {
    let current = load_metadata(object_store, metadata_location).await?;
    if current
        .properties
        .get(GC_ENABLED_KEY)
        .is_some_and(|value| !value.trim().eq_ignore_ascii_case("true"))
    {
        return plan_err!(
            "Cannot purge table: GC is disabled (deleting files may corrupt other tables)"
        );
    }
    let mut metadata_files = vec![metadata_location.to_string()];
    metadata_files.extend(current.metadata_log.iter().map(|m| m.metadata_file.clone()));
    // Earlier versions may have been removed already; their snapshots are then unreachable.
    let earlier = futures::stream::iter(metadata_files[1..].iter().cloned())
        .map(|file| async move {
            match load_metadata(object_store, &file).await {
                Ok(metadata) => Some(metadata),
                Err(e) => {
                    log::debug!("skipping unreadable Iceberg metadata file {file}: {e}");
                    None
                }
            }
        })
        .buffer_unordered(READ_CONCURRENCY)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();

    let current_lists = manifest_lists(&current).collect::<BTreeSet<_>>();
    let earlier_lists = earlier
        .iter()
        .flat_map(manifest_lists)
        .filter(|path| !current_lists.contains(path))
        .collect::<BTreeSet<_>>();
    let mut statistics = BTreeSet::new();
    for metadata in std::iter::once(&current).chain(&earlier) {
        statistics.extend(
            metadata
                .statistics
                .iter()
                .map(|s| s.statistics_path.clone()),
        );
        statistics.extend(
            metadata
                .partition_statistics
                .iter()
                .map(|s| s.statistics_path.clone()),
        );
    }

    let store_ctx = StoreContext::new(Arc::clone(object_store), table_url)?;
    let read_list = |path: String| {
        let store_ctx = store_ctx.clone();
        async move { load_manifest_list(&store_ctx, &path).await }
    };
    let read_manifest = |path: String| {
        let store_ctx = store_ctx.clone();
        async move { load_manifest(&store_ctx, &path).await }
    };
    // What only earlier versions reach is read as far as it still exists. Skipping what is gone
    // can only leave files out of the listing, never add one: every file listed is one that a
    // version of this table reached. A table whose `gc.enabled` is true owns those files, so no
    // live table needs them; a table that shares files with another must set it to false.
    let current_lists = read_each(current_lists, Required::Yes, read_list).await?;
    let earlier_lists = read_each(earlier_lists, Required::No, read_list).await?;
    let manifest_paths = |lists: &[(String, crate::spec::ManifestList)]| {
        lists
            .iter()
            .flat_map(|(_, list)| list.entries().iter())
            .map(|manifest| manifest.manifest_path.clone())
            .collect::<BTreeSet<_>>()
    };
    let current_manifests = manifest_paths(&current_lists);
    let earlier_manifests = manifest_paths(&earlier_lists)
        .into_iter()
        .filter(|path| !current_manifests.contains(path))
        .collect::<BTreeSet<_>>();
    let mut manifests = read_each(current_manifests, Required::Yes, read_manifest).await?;
    manifests.extend(read_each(earlier_manifests, Required::No, read_manifest).await?);
    let content_files = manifests
        .iter()
        .flat_map(|(_, manifest)| manifest.entries().iter())
        .flat_map(|entry| {
            let path = entry.data_file.file_path();
            let companion = (entry.data_file.content == crate::spec::DataContentType::Data)
                .then(|| entry.data_file.index_location())
                .flatten();
            std::iter::once(path.to_string()).chain(companion)
        })
        .collect::<BTreeSet<_>>();

    Ok(content_files
        .into_iter()
        .chain(manifests.into_iter().map(|(path, _)| path))
        .chain(current_lists.into_iter().map(|(path, _)| path))
        .chain(earlier_lists.into_iter().map(|(path, _)| path))
        .chain(statistics)
        .chain(metadata_files)
        // The hint that path-based readers use to find the current metadata file.
        .chain(std::iter::once(VERSION_HINT_FILE.to_string()))
        .filter(|path| !path.is_empty())
        .map(|path| absolute_location(table_url, &path))
        .collect())
}

/// The manifest lists of the snapshots that `metadata` names.
fn manifest_lists(metadata: &TableMetadata) -> impl Iterator<Item = String> + '_ {
    metadata
        .snapshots
        .iter()
        .map(|snapshot| snapshot.manifest_list().to_string())
        .filter(|path| !path.is_empty())
}

/// Whether a file that cannot be read fails the listing.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Required {
    /// Any error fails the listing.
    Yes,
    /// A file that is gone is left out of the listing; other errors fail it.
    No,
}

/// Reads each of `paths` with `read`, paired with its path.
async fn read_each<T, F, Fut>(
    paths: BTreeSet<String>,
    required: Required,
    read: F,
) -> Result<Vec<(String, T)>>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    futures::stream::iter(paths)
        .map(|path| {
            let reading = read(path.clone());
            async move { (path, reading.await) }
        })
        .buffer_unordered(READ_CONCURRENCY)
        .filter_map(|(path, read)| {
            futures::future::ready(match read {
                Ok(value) => Some(Ok((path, value))),
                Err(e) if required == Required::No && is_not_found(&e) => {
                    log::debug!("skipping {path}, which an earlier Iceberg metadata version names and which is gone");
                    None
                }
                Err(e) => Some(Err(e)),
            })
        })
        .try_collect()
        .await
}

/// Whether `error` says that an object does not exist.
pub fn is_not_found(error: &DataFusionError) -> bool {
    match error {
        DataFusionError::ObjectStore(e) => matches!(**e, object_store::Error::NotFound { .. }),
        DataFusionError::External(e) => e
            .downcast_ref::<object_store::Error>()
            .is_some_and(|e| matches!(e, object_store::Error::NotFound { .. })),
        DataFusionError::Context(_, e) => is_not_found(e),
        _ => false,
    }
}

async fn load_metadata(
    object_store: &Arc<dyn ObjectStore>,
    location: &str,
) -> Result<TableMetadata> {
    let path = metadata_location_to_object_path_string(location)?;
    let bytes = load_metadata_file_bytes(object_store, &path).await?;
    TableMetadata::from_json(&bytes).map_err(external_error)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;

    use super::reachable_files;
    use crate::spec::manifest::{ManifestMetadata, ManifestWriterBuilder};
    use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
    use crate::spec::{
        DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType,
        PartitionSpec, Schema,
    };
    use crate::utils::url_to_object_path;

    const TABLE: &str = "s3://bucket/t";

    fn data_file(snapshot: i64) -> String {
        format!(
            "{TABLE}/data/part-446df321-fefb-4aa1-8058-c62923d23b73-{snapshot:020}.ls-eq-3.parquet"
        )
    }

    fn manifest(snapshot: i64) -> String {
        format!("{TABLE}/metadata/manifest-{snapshot}.avro")
    }

    fn manifest_list(snapshot: i64) -> String {
        format!("{TABLE}/metadata/snap-{snapshot}.avro")
    }

    fn metadata_file(version: i64) -> String {
        format!("{TABLE}/metadata/v{version}.metadata.json")
    }

    async fn put(store: &InMemory, location: &str, bytes: Vec<u8>) {
        let path = url_to_object_path(&Url::parse(location).expect("location")).expect("path");
        store.put(&path, bytes.into()).await.expect("put");
    }

    async fn delete(store: &InMemory, location: &str) {
        let path = url_to_object_path(&Url::parse(location).expect("location")).expect("path");
        store.delete(&path).await.expect("delete");
    }

    /// Writes the snapshot `snapshot`: a manifest list naming one manifest of one data file.
    async fn write_snapshot(store: &InMemory, snapshot: i64) {
        let metadata = ManifestMetadata::new(
            Arc::new(Schema::builder().build().expect("schema")),
            0,
            PartitionSpec::unpartitioned_spec(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let mut writer = ManifestWriterBuilder::new(Some(snapshot), None, metadata).build();
        writer.add(DataFile {
            content: DataContentType::Data,
            file_path: data_file(snapshot),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        });
        let bytes = writer.to_avro_bytes_v2().expect("manifest");
        let mut entry = writer
            .into_manifest_file(manifest(snapshot), snapshot, snapshot)
            .expect("manifest entry");
        entry.manifest_length = bytes.len() as i64;
        put(store, &manifest(snapshot), bytes).await;
        let mut list = ManifestListWriter::new();
        list.append(entry);
        let bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: snapshot,
                parent_snapshot_id: None,
                sequence_number: snapshot,
                first_row_id: None,
            })
            .expect("manifest list");
        put(store, &manifest_list(snapshot), bytes).await;
    }

    /// Writes metadata version `version`, which names `snapshots` and lists the versions before
    /// it in its metadata log.
    async fn write_metadata(
        store: &InMemory,
        version: i64,
        snapshots: &[i64],
        properties: serde_json::Value,
    ) {
        let snapshot_entries = snapshots
            .iter()
            .map(|id| {
                serde_json::json!({
                    "snapshot-id": id,
                    "sequence-number": id,
                    "timestamp-ms": id,
                    "manifest-list": manifest_list(*id),
                    "summary": {"operation": "append"},
                    "schema-id": 0,
                })
            })
            .collect::<Vec<_>>();
        let metadata_log = (1..version)
            .map(|earlier| {
                serde_json::json!({"metadata-file": metadata_file(earlier), "timestamp-ms": earlier})
            })
            .collect::<Vec<_>>();
        let metadata = serde_json::json!({
            "format-version": 2,
            "table-uuid": "2b974367-972e-436e-a89b-f0cb8f03ebce",
            "location": TABLE,
            "last-sequence-number": snapshots.last().copied().unwrap_or(0),
            "last-updated-ms": version,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": properties,
            "current-snapshot-id": snapshots.last().copied().unwrap_or(-1),
            "snapshots": snapshot_entries,
            "snapshot-log": [],
            "metadata-log": metadata_log,
        });
        put(
            store,
            &metadata_file(version),
            serde_json::to_vec(&metadata).expect("metadata"),
        )
        .await;
    }

    /// A table with two snapshots: version 1 names the first, version 2 both, and version 3,
    /// written after the first expired, only the second.
    async fn table() -> Arc<InMemory> {
        let store = Arc::new(InMemory::new());
        write_snapshot(&store, 1).await;
        write_metadata(&store, 1, &[1], serde_json::json!({})).await;
        write_snapshot(&store, 2).await;
        write_metadata(&store, 2, &[1, 2], serde_json::json!({})).await;
        write_metadata(&store, 3, &[2], serde_json::json!({})).await;
        store
    }

    async fn list(store: Arc<InMemory>, version: i64) -> datafusion_common::Result<Vec<String>> {
        let table_url = Url::parse(TABLE).expect("table URL");
        let store: Arc<dyn ObjectStore> = store;
        reachable_files(&table_url, &store, &metadata_file(version)).await
    }

    #[tokio::test]
    async fn a_purge_lists_the_files_of_every_snapshot() {
        let store = table().await;
        let files = list(store, 2).await.expect("listing");
        for snapshot in [1, 2] {
            for file in [
                data_file(snapshot),
                data_file(snapshot).replace(".parquet", ".puffin"),
                manifest(snapshot),
                manifest_list(snapshot),
            ] {
                assert!(files.contains(&file), "{file} in {files:?}");
            }
        }
        for file in [
            metadata_file(1),
            metadata_file(2),
            format!("{TABLE}/metadata/version-hint.text"),
        ] {
            assert!(files.contains(&file), "{file} in {files:?}");
        }
    }

    #[tokio::test]
    async fn a_purge_skips_what_only_earlier_versions_name_and_is_gone() {
        let store = table().await;
        // `expire_snapshots` deleted the first snapshot's manifest list, which versions 1 and
        // 2 still name.
        delete(&store, &manifest_list(1)).await;
        let files = list(store, 3).await.expect("listing");
        for file in [data_file(2), manifest(2), manifest_list(2)] {
            assert!(files.contains(&file), "{file} in {files:?}");
        }
        for file in [data_file(1), manifest(1), manifest_list(1)] {
            assert!(!files.contains(&file), "{file} in {files:?}");
        }
        for version in [1, 2, 3] {
            assert!(files.contains(&metadata_file(version)), "{files:?}");
        }
    }

    #[tokio::test]
    async fn a_purge_fails_when_a_current_manifest_list_is_gone() {
        let store = table().await;
        delete(&store, &manifest_list(2)).await;
        assert!(list(store, 3).await.is_err());
    }

    #[tokio::test]
    async fn a_purge_fails_when_an_earlier_manifest_list_is_there_but_unreadable() {
        let store = table().await;
        // Only a file that is gone is skipped; one that cannot be read fails the listing.
        put(&store, &manifest_list(1), b"not a manifest list".to_vec()).await;
        assert!(list(store, 3).await.is_err());
    }

    #[tokio::test]
    async fn a_purge_fails_when_gc_is_disabled() {
        let store = table().await;
        write_metadata(&store, 4, &[2], serde_json::json!({"gc.enabled": "false"})).await;
        let error = list(store, 4)
            .await
            .expect_err("purge of a table with gc disabled");
        assert!(error.to_string().contains("GC is disabled"), "{error}");
    }
}
