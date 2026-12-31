// SPDX-License-Identifier: Apache-2.0

//! The selection tests follow the ones of Sail's `expire_snapshots`
//! (https://github.com/lakehq/sail at 7fa0aa0,
//! `crates/sail-iceberg/src/procedure/expire_snapshots/tests.rs`).

use super::*;

#[derive(Debug, Default)]
struct ReachabilityPause {
    reached: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

pub(super) async fn pause_after_reachability(ctx: &TaskContext) {
    if let Some(pause) = ctx.session_config().get_extension::<ReachabilityPause>() {
        pause.reached.notify_one();
        pause.resume.notified().await;
    }
}

#[derive(Debug, Default)]
struct DeletionPause {
    reached: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

pub(super) async fn pause_before_delete(ctx: &TaskContext) {
    if let Some(pause) = ctx.session_config().get_extension::<DeletionPause>() {
        pause.reached.notify_one();
        pause.resume.notified().await;
    }
}

/// A call at time 1000 that expires what is older than time 500.
fn call() -> ExpireSnapshots {
    ExpireSnapshots {
        now_ms: 1000,
        older_than_ms: Some(500),
        retain_last: None,
        snapshot_ids: BTreeSet::new(),
        clean_expired_metadata: false,
        delete_concurrency: 2,
    }
}

/// A call at time 1000 that leaves retention to the table's properties.
fn call_with_table_defaults() -> ExpireSnapshots {
    ExpireSnapshots {
        older_than_ms: None,
        ..call()
    }
}

/// Table metadata with the snapshots `(id, parent, timestamp)`, the last of which is current.
fn metadata(snapshots: &[(i64, Option<i64>, i64)]) -> TableMetadata {
    let entries = snapshots
        .iter()
        .map(|(id, parent, timestamp)| {
            let mut snapshot = serde_json::json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": timestamp,
                "manifest-list": format!("s3://bucket/t/metadata/snap-{id}.avro"),
                "summary": {"operation": "append"},
                "schema-id": 0,
            });
            if let Some(parent) = parent {
                snapshot["parent-snapshot-id"] = serde_json::json!(parent);
            }
            snapshot
        })
        .collect::<Vec<_>>();
    let json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "2b974367-972e-436e-a89b-f0cb8f03ebce",
        "location": "s3://bucket/t",
        "last-sequence-number": 100,
        "last-updated-ms": 1000,
        "last-column-id": 0,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": snapshots.last().map_or(-1, |snapshot| snapshot.0),
        "snapshots": entries,
        "snapshot-log": [],
        "metadata-log": [],
    });
    let bytes = serde_json::to_vec(&json).unwrap_or_default();
    TableMetadata::from_json(&bytes).expect("metadata")
}

/// Snapshot 10 at time 100 and its child 20, the current snapshot, at time 500.
fn two_snapshots() -> TableMetadata {
    metadata(&[(10, None, 100), (20, Some(10), 500)])
}

#[tokio::test]
async fn expiry_racing_a_new_tag_reports_the_lost_ref_and_refuses_deletion() -> Result<()> {
    use crate::catalog_support::commit::catalog_requirements;
    use crate::operations::metadata_commit::{apply_table_updates, check_requirements};

    let table = files::Table::new();
    let base = two_snapshots();
    let prepared = call().prepare(&table.ctx, &table.url, &base).await?;
    let requirements = catalog_requirements(&base, &prepared.requirements, &[]);
    let mut current = base;
    current.refs.insert("new".into(), tag(10, None));
    check_requirements(Some(&current), &requirements)?;
    let previous = "s3a://bucket/t/metadata/tagged.metadata.json";
    table
        .put(previous, serde_json::to_vec(&current).expect("metadata"))
        .await;
    let (after, _) = apply_table_updates(Some((&current, previous)), &prepared.updates)?;
    assert!(!after.refs.contains_key("new"));
    let response = serde_json::json!({"metadata": after});
    let error = verify_expiry_predecessor(
        &table.ctx,
        &table.url,
        Some("s3://bucket/t/metadata/base.metadata.json"),
        Some(&response),
        &prepared.updates,
    )
    .await
    .expect_err("cannot delete");
    assert!(
        error
            .to_string()
            .contains("new (snapshot 10); no files deleted"),
        "{error}"
    );
    verify_expiry_predecessor(
        &table.ctx,
        &table.url,
        Some(previous),
        Some(&response),
        &prepared.updates,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn expiry_accepts_a_scheme_alias_only_for_the_selected_metadata_object() -> Result<()> {
    let table = files::Table::new();
    let base = "s3://bucket/t/metadata/v2%3At.json";
    let foreign = "s3://other/t/metadata/v2%3At.json";
    let versioned = "s3://bucket/t/metadata/v2%3At.json?versionId=other";
    for (base, previous, same) in [
        (base, "s3a://bucket/t/metadata/v2%3At.json", true),
        (
            "s3+scoped-01://bucket/t/metadata/v2%3At.json",
            "s3+scoped-02://bucket/t/metadata/v2%3At.json",
            false,
        ),
        ("s3+scoped-01://bucket/t/metadata/v2%3At.json", base, false),
        (base, foreign, false),
        (foreign, foreign, false),
        (base, "gs://bucket/t/metadata/v2%3At.json", false),
        (base, "s3a://bucket/t/metadata/v2%253At.json", false),
        (versioned, versioned, false),
    ] {
        let response =
            serde_json::json!({"metadata":{"metadata-log":[{"metadata-file":previous}]}});
        let result =
            verify_expiry_predecessor(&table.ctx, &table.url, Some(base), Some(&response), &[])
                .await;
        assert_eq!(result.is_ok(), same, "{previous}: {result:?}");
        if previous == versioned {
            assert!(
                !result
                    .expect_err("unproven object")
                    .to_string()
                    .contains("versionId=")
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_unverifiable_expiry_commit_never_starts_garbage_collection() -> Result<()> {
    let table = files::Table::new();
    let base = "s3://bucket/t/metadata/base.metadata.json";
    let unreadable = serde_json::json!({"metadata":{"metadata-log":[
        {"metadata-file":base}, {"metadata-file":"s3://bucket/t/metadata/gone.metadata.json"}
    ]}});
    let absent = serde_json::json!({"metadata":{"metadata-log":[]}});
    for response in [Some(&unreadable), Some(&absent), None] {
        let error = verify_expiry_predecessor(&table.ctx, &table.url, Some(base), response, &[])
            .await
            .expect_err("cannot delete");
        assert!(error.to_string().contains("no files deleted"), "{error}");
    }
    Ok(())
}

fn branch(
    snapshot_id: i64,
    min: Option<i32>,
    max_age: Option<i64>,
    ref_age: Option<i64>,
) -> SnapshotReference {
    SnapshotReference {
        snapshot_id,
        retention: SnapshotRetention::Branch {
            min_snapshots_to_keep: min,
            max_snapshot_age_ms: max_age,
            max_ref_age_ms: ref_age,
        },
    }
}

fn tag(snapshot_id: i64, ref_age: Option<i64>) -> SnapshotReference {
    SnapshotReference {
        snapshot_id,
        retention: SnapshotRetention::Tag {
            max_ref_age_ms: ref_age,
        },
    }
}

fn expired(call: &ExpireSnapshots, metadata: &TableMetadata) -> Result<Vec<i64>> {
    Ok(call.select(metadata)?.snapshot_ids.into_iter().collect())
}

#[test]
fn snapshots_older_than_the_cutoff_expire_except_the_ones_retain_last_keeps() -> Result<()> {
    let mut metadata = two_snapshots();
    let mut call = call();
    assert_eq!(expired(&call, &metadata)?, [10]);
    call.retain_last = Some(2);
    assert_eq!(expired(&call, &metadata)?, [0i64; 0]);
    // A snapshot named in `snapshot_ids` goes whatever the retention; one that is unknown is
    // ignored, and one that a reference names is refused.
    call.snapshot_ids = BTreeSet::from([10, 999]);
    assert_eq!(expired(&call, &metadata)?, [10]);
    call.snapshot_ids.insert(20);
    let error = call.select(&metadata).err().map(|e| e.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("Cannot expire 20")),
        "{error:?}"
    );

    // A snapshot that no reference reaches stays while it is not older than the cutoff.
    let call = self::call();
    let mut staged = metadata.snapshots[1].clone();
    staged.snapshot_id = 30;
    staged.parent_snapshot_id = None;
    metadata.snapshots.push(staged);
    assert_eq!(expired(&call, &metadata)?, [10]);
    metadata.snapshots[2].timestamp_ms = 499;
    assert_eq!(expired(&call, &metadata)?, [10, 30]);
    Ok(())
}

#[test]
fn a_table_whose_gc_is_disabled_refuses() {
    let mut metadata = two_snapshots();
    metadata
        .properties
        .insert("gc.enabled".into(), "false".into());
    let error = call().select(&metadata).err().map(|e| e.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("GC is disabled")),
        "{error:?}"
    );
    metadata
        .properties
        .insert("gc.enabled".into(), "TRUE".into());
    assert!(call().select(&metadata).is_ok());
}

#[test]
fn references_go_when_their_snapshot_is_older_than_their_age_limit() -> Result<()> {
    let mut metadata = two_snapshots();
    // The tag's snapshot is 900 old at time 1000: within a limit of 1000, and of 900.
    metadata.refs.insert("tag".into(), tag(10, Some(900)));
    assert_eq!(call().select(&metadata)?, Selection::default());
    let mut call = call();
    call.now_ms += 1;
    assert_eq!(
        call.select(&metadata)?,
        Selection {
            snapshot_ids: BTreeSet::from([10]),
            refs: vec!["tag".to_string()],
        }
    );
    // A branch keeps as many of its ancestors as it asks for itself.
    metadata
        .refs
        .insert("branch".into(), branch(20, Some(2), None, None));
    assert_eq!(expired(&call, &metadata)?, [0i64; 0]);
    call.snapshot_ids.insert(10);
    assert_eq!(expired(&call, &metadata)?, [10]);
    call.snapshot_ids.insert(20);
    assert!(call.select(&metadata).is_err());
    Ok(())
}

/// Commits within a millisecond of each other are stamped ahead of the system's clock. A call
/// after them must not take them for snapshots of the future.
#[test]
fn a_call_is_later_than_the_snapshots_before_it() -> Result<()> {
    let newest = (0..1000).map(|_| monotonic_timestamp_ms()).max();
    let invocation = LakeProcedureInvocation {
        procedure: crate::procedure::descriptor::IcebergProcedureType::ExpireSnapshots
            .descriptor()
            .ok_or_else(|| DataFusionError::Internal("missing descriptor".into()))?,
        arguments: vec![LakeProcedureValue::Utf8("t".into())],
    };
    let call = ExpireSnapshots::from_invocation(&invocation)?;
    assert!(Some(call.now_ms) > newest);
    Ok(())
}

#[test]
fn the_table_properties_set_the_retention_that_the_arguments_leave_open() -> Result<()> {
    let mut metadata = metadata(&[
        (10, None, 100),
        (20, Some(10), 300),
        (30, Some(20), 600),
        (40, Some(30), 900),
    ]);
    let call = call_with_table_defaults();
    // Five days by default: nothing here is that old.
    assert_eq!(expired(&call, &metadata)?, [0i64; 0]);
    metadata
        .properties
        .insert(MAX_SNAPSHOT_AGE_MS.into(), "500".into());
    assert_eq!(expired(&call, &metadata)?, [10, 20]);
    metadata
        .properties
        .insert(MIN_SNAPSHOTS_TO_KEEP.into(), "3".into());
    assert_eq!(expired(&call, &metadata)?, [10]);
    // The arguments replace the properties.
    let explicit = ExpireSnapshots {
        older_than_ms: Some(1000),
        retain_last: Some(1),
        ..self::call()
    };
    assert_eq!(expired(&explicit, &metadata)?, [10, 20, 30]);

    // References age by the table's limit unless they set their own.
    metadata.refs.insert("old".into(), tag(10, None));
    metadata.refs.insert("kept".into(), tag(20, Some(5000)));
    assert_eq!(call.select(&metadata)?, Selection::default());
    metadata
        .properties
        .insert(MAX_REF_AGE_MS.into(), "800".into());
    assert_eq!(
        call.select(&metadata)?,
        Selection {
            snapshot_ids: BTreeSet::from([10]),
            refs: vec!["old".to_string()],
        }
    );

    metadata
        .properties
        .insert(MAX_SNAPSHOT_AGE_MS.into(), "soon".into());
    assert!(call.select(&metadata).is_err());
    Ok(())
}

#[test]
fn a_branch_keeps_its_ancestors_by_its_own_limits() -> Result<()> {
    // main: 10 <- 20 <- 40. A branch at 30 forks from 10.
    let mut metadata = metadata(&[
        (10, None, 100),
        (20, Some(10), 200),
        (30, Some(10), 300),
        (40, Some(20), 900),
    ]);
    let call = ExpireSnapshots {
        older_than_ms: Some(950),
        ..self::call()
    };
    // Without the branch, 30 is reached by nothing and too old; main keeps only its head.
    assert_eq!(expired(&call, &metadata)?, [10, 20, 30]);
    metadata
        .refs
        .insert("fork".into(), branch(30, None, None, None));
    assert_eq!(expired(&call, &metadata)?, [10, 20]);
    // Its own count keeps its parent, which main shares.
    metadata
        .refs
        .insert("fork".into(), branch(30, Some(2), None, None));
    assert_eq!(expired(&call, &metadata)?, [20]);
    // Its own age limit of 850 keeps what is not older than time 150, and stops at the first
    // snapshot that is.
    metadata
        .refs
        .insert("fork".into(), branch(30, None, Some(850), None));
    assert_eq!(expired(&call, &metadata)?, [10, 20]);
    metadata
        .refs
        .insert("fork".into(), branch(30, None, Some(950), None));
    assert_eq!(expired(&call, &metadata)?, [20]);
    // A branch whose head is older than its reference age goes, and its snapshots with it.
    metadata
        .refs
        .insert("fork".into(), branch(30, Some(2), None, Some(600)));
    assert_eq!(
        call.select(&metadata)?,
        Selection {
            snapshot_ids: BTreeSet::from([10, 20, 30]),
            refs: vec!["fork".to_string()],
        }
    );
    // The main branch never goes, whatever its age.
    metadata
        .refs
        .insert("main".into(), branch(40, None, None, Some(1)));
    assert!(!call.select(&metadata)?.refs.contains(&"main".to_string()));
    Ok(())
}

#[test]
fn a_tagged_snapshot_stays_without_its_ancestors() -> Result<()> {
    let mut metadata = metadata(&[(10, None, 100), (20, Some(10), 200), (30, Some(20), 900)]);
    metadata.refs.insert("release".into(), tag(20, None));
    let call = ExpireSnapshots {
        older_than_ms: Some(950),
        ..self::call()
    };
    assert_eq!(expired(&call, &metadata)?, [10]);
    Ok(())
}

pub(in crate::procedure) mod files {
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::sync::Arc;

    use datafusion::execution::TaskContext;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;

    use super::super::unreachable_files;
    use super::metadata;
    use crate::operations::write::uncommitted::UncommittedFiles;
    use crate::procedure::reachable::FileKind;
    use crate::spec::manifest::{ManifestMetadata, ManifestWriterBuilder};
    use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
    use crate::spec::{
        DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType,
        ManifestFile, PartitionSpec, PartitionStatisticsFile, Schema, StatisticsFile,
        TableMetadata,
    };
    use crate::utils::url_to_object_path;

    pub(in crate::procedure) const TABLE: &str = "s3://bucket/t";

    pub(in crate::procedure) fn data(name: &str) -> String {
        format!("{TABLE}/data/{name}.parquet")
    }

    fn manifest(name: &str) -> String {
        format!("{TABLE}/metadata/{name}.avro")
    }

    fn manifest_list(snapshot: i64) -> String {
        format!("{TABLE}/metadata/snap-{snapshot}.avro")
    }

    fn statistics(name: &str) -> String {
        format!("{TABLE}/metadata/{name}.stats")
    }

    /// A table in a store in memory, which the context of its procedures finds at its URL.
    pub(in crate::procedure) struct Table {
        pub(in crate::procedure) store: Arc<InMemory>,
        pub(in crate::procedure) ctx: TaskContext,
        pub(in crate::procedure) url: Url,
    }

    impl Table {
        pub(in crate::procedure) fn new() -> Self {
            let store = Arc::new(InMemory::new());
            let ctx = TaskContext::default();
            let url = Url::parse(TABLE).expect("table URL");
            ctx.runtime_env()
                .register_object_store(&url, Arc::clone(&store) as Arc<dyn ObjectStore>);
            Self { store, ctx, url }
        }

        pub(in crate::procedure) async fn put(&self, location: &str, bytes: Vec<u8>) {
            let path = url_to_object_path(&Url::parse(location).expect("location")).expect("path");
            self.store.put(&path, bytes.into()).await.expect("put");
        }

        async fn delete(&self, location: &str) {
            let path = url_to_object_path(&Url::parse(location).expect("location")).expect("path");
            self.store.delete(&path).await.expect("delete");
        }

        /// Writes the manifest `name` whose live entries are the `files`, by location.
        pub(in crate::procedure) async fn manifest(
            &self,
            name: &str,
            files: &[(DataContentType, String)],
        ) -> ManifestFile {
            let content = match files.first() {
                Some((DataContentType::Data, _)) | None => ManifestContentType::Data,
                Some(_) => ManifestContentType::Deletes,
            };
            let metadata = ManifestMetadata::new(
                Arc::new(Schema::builder().build().expect("schema")),
                0,
                PartitionSpec::unpartitioned_spec(),
                FormatVersion::V2,
                content,
            );
            let mut writer = ManifestWriterBuilder::new(Some(1), None, metadata).build();
            for (content, location) in files {
                writer.add(DataFile {
                    content: *content,
                    file_path: location.clone(),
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
            }
            let bytes = writer.to_avro_bytes_v2().expect("manifest");
            let mut entry = writer
                .into_manifest_file(manifest(name), 1, 1)
                .expect("manifest entry");
            entry.manifest_length = bytes.len() as i64;
            self.put(&manifest(name), bytes).await;
            entry
        }

        /// Writes the manifest list of `snapshot`, naming the `manifests`.
        pub(in crate::procedure) async fn snapshot(
            &self,
            snapshot: i64,
            manifests: &[&ManifestFile],
        ) {
            let mut list = ManifestListWriter::new();
            for manifest in manifests {
                list.append((*manifest).clone());
            }
            let bytes = list
                .to_bytes_with_context(ManifestListWriteContext {
                    version: FormatVersion::V2,
                    snapshot_id: snapshot,
                    parent_snapshot_id: None,
                    sequence_number: snapshot,
                    first_row_id: None,
                })
                .expect("manifest list");
            self.put(&manifest_list(snapshot), bytes).await;
        }

        /// What an expiry of `expired` that left `current` of `base` may delete, by location.
        async fn unreachable(
            &self,
            base: &TableMetadata,
            current: &TableMetadata,
            expired: &[i64],
        ) -> datafusion::common::Result<BTreeMap<String, FileKind>> {
            let expired = expired.iter().copied().collect::<BTreeSet<_>>();
            let files = unreachable_files(&self.ctx, &self.url, base, current, &expired).await?;
            Ok(files
                .into_iter()
                .map(|(path, kind)| (format!("s3://{path}"), kind))
                .collect())
        }
    }

    pub(in crate::procedure) fn with_snapshots(snapshots: &[i64]) -> TableMetadata {
        let snapshots = snapshots
            .iter()
            .map(|id| (*id, None, *id))
            .collect::<Vec<_>>();
        metadata(&snapshots)
    }

    fn statistics_file(snapshot_id: i64, name: &str) -> StatisticsFile {
        StatisticsFile {
            snapshot_id,
            statistics_path: statistics(name),
            file_size_in_bytes: 1,
            file_footer_size_in_bytes: 1,
            key_metadata: None,
            blob_metadata: vec![],
        }
    }

    #[tokio::test]
    async fn refreshing_stats_cannot_delete_the_puffin_a_concurrent_expiry_carries()
    -> datafusion::common::Result<()> {
        use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};

        use crate::catalog_support::commit::catalog_requirements;
        use crate::operations::metadata_commit::{apply_table_updates, check_requirements};
        use crate::procedure::compute_table_stats::commit_table_stats;
        use crate::procedure::table::{ProcedureTable, load_current_metadata};

        let table = Table::new();
        let mut base = metadata(&[(1, None, 100), (2, Some(1), 200), (3, Some(2), 900)]);
        let mut old = statistics_file(2, "merged");
        old.blob_metadata.push(serde_json::from_value(serde_json::json!({
            "type": super::THETA_SKETCH_BLOB, "fields": [1], "snapshot-id": 2, "sequence-number": 2,
            "properties":{"lakeserve.base-snapshot-id":"1"}
        })).expect("merged sketch"));
        let path = old.statistics_path.clone();
        base.statistics.push(old);
        table.put(&path, vec![1]).await;
        table
            .put(
                &format!("{TABLE}/metadata/v1.metadata.json"),
                serde_json::to_vec(&base).expect("base"),
            )
            .await;
        let expiry = super::ExpireSnapshots {
            older_than_ms: Some(0),
            snapshot_ids: [2].into(),
            ..super::call()
        }
        .prepare(&table.ctx, &table.url, &base)
        .await?;
        let plan = serde_json::from_value(serde_json::json!({"snapshot":{
            "table_uuid": base.table_uuid, "snapshot_id":1, "sequence_number":1, "field_ids":[], "stride":1
        }})).expect("statistics plan");
        let row = RecordBatch::try_from_iter([(
            "statistics_file",
            Arc::new(StringArray::from(vec![""])) as ArrayRef,
        )])?;
        let output = row.schema();
        commit_table_stats(
            &table.ctx,
            &ProcedureTable {
                table_location: TABLE.into(),
                table_properties: vec![],
                lakehouse_table: None,
            },
            &plan,
            vec![row],
            output,
        )
        .await?;
        let current = load_current_metadata(&table.ctx, &table.url, &[], None).await?;
        assert!(
            !current
                .statistics
                .iter()
                .any(|file| file.statistics_path == path)
        );
        check_requirements(
            Some(&current),
            &catalog_requirements(&base, &expiry.requirements, &[]),
        )?;
        let (after, _) =
            apply_table_updates(Some((&current, "v2.metadata.json")), &expiry.updates)?;
        let carried = after
            .statistics
            .iter()
            .find(|file| file.snapshot_id == 3)
            .expect("carried stats");
        assert_eq!(carried.statistics_path, path);
        let object = url_to_object_path(&Url::parse(&carried.statistics_path).expect("location"))?;
        assert!(
            table.store.head(&object).await.is_ok(),
            "snapshot 3 references a deleted statistics file"
        );
        Ok(())
    }

    #[tokio::test]
    async fn expiry_keeps_expired_statistics_files_used_by_retained_deletes() {
        let table = Table::new();
        let stats = statistics_file(1, "shared");
        let deletes = table
            .manifest(
                "dv",
                &[(
                    DataContentType::PositionDeletes,
                    stats.statistics_path.clone(),
                )],
            )
            .await;
        table.snapshot(1, &[]).await;
        table.snapshot(2, &[&deletes]).await;
        let mut base = with_snapshots(&[1, 2]);
        base.statistics.push(stats.clone());
        let unreachable = table
            .unreachable(&base, &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert!(!unreachable.contains_key(&bucket(&stats.statistics_path)));
    }

    #[test]
    fn expiry_bridging_a_gap_keeps_statistics_from_a_tagged_ancestor() {
        let mut base = metadata(&[(1, None, 100), (2, Some(1), 200), (3, Some(2), 900)]);
        base.refs.insert("tag".into(), super::tag(1, None));
        base.statistics.push(statistics_file(1, "source"));
        let expired = super::call().select(&base).expect("selection").snapshot_ids;
        assert_eq!(expired, BTreeSet::from([2]));
        let kept = super::kept_statistics(&base, &expired);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].snapshot_id, 3);
    }

    /// Snapshot 1 names the manifests `one` and `both`, and snapshot 2 the manifests `two`,
    /// `both` and `carried`. The data file `moved` is in `one` and in `carried`.
    async fn two_snapshots() -> (Table, TableMetadata) {
        let table = Table::new();
        let file = |name: &str| (DataContentType::Data, data(name));
        let one = table.manifest("one", &[file("first"), file("moved")]).await;
        let both = table.manifest("both", &[file("kept")]).await;
        let two = table.manifest("two", &[file("second")]).await;
        let carried = table.manifest("carried", &[file("moved")]).await;
        table.snapshot(1, &[&one, &both]).await;
        table.snapshot(2, &[&two, &both, &carried]).await;
        (table, with_snapshots(&[1, 2]))
    }

    fn bucket(location: &str) -> String {
        location.replacen("s3://bucket/", "s3://", 1)
    }

    #[tokio::test]
    async fn equality_companions_follow_data_across_manifest_rewrites() {
        let table = Table::new();
        let path = |number| {
            data(&format!(
                "part-446df321-fefb-4aa1-8058-c62923d23b73-{number:020}.ls-eq-3"
            ))
        };
        let old = table
            .manifest(
                "one",
                &[
                    (DataContentType::Data, path(1)),
                    (DataContentType::Data, path(2)),
                ],
            )
            .await;
        let kept = table
            .manifest("two", &[(DataContentType::Data, path(2))])
            .await;
        table.snapshot(1, &[&old]).await;
        table.snapshot(2, &[&kept]).await;

        let unreachable = table
            .unreachable(&with_snapshots(&[1, 2]), &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert_eq!(
            unreachable.get(&bucket(&path(1).replace(".parquet", ".puffin"))),
            Some(&FileKind::Statistics)
        );
        assert!(!unreachable.contains_key(&bucket(&path(2).replace(".parquet", ".puffin"))));
    }

    #[tokio::test]
    async fn only_what_no_retained_snapshot_names_may_go() {
        let (table, mut base) = two_snapshots().await;
        let mut kept = statistics_file(2, "two%3Asketch");
        base.statistics = vec![statistics_file(1, "one"), kept.clone()];
        // The partition statistics of the expired snapshot are the file of the other's.
        base.partition_statistics = vec![PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: kept.statistics_path.clone(),
            file_size_in_bytes: 1,
        }];
        let mut current = with_snapshots(&[2]);
        kept.statistics_path = "metadata/two%3Asketch.stats".into();
        current.statistics = vec![kept];
        let unreachable = table
            .unreachable(&base, &current, &[1])
            .await
            .expect("files");
        assert_eq!(
            unreachable,
            BTreeMap::from([
                (bucket(&data("first")), FileKind::Data),
                (bucket(&manifest("one")), FileKind::Manifest),
                (bucket(&manifest_list(1)), FileKind::ManifestList),
                (bucket(&statistics("one")), FileKind::Statistics),
            ])
        );
    }

    #[tokio::test]
    async fn expiry_cannot_delete_a_file_reintroduced_after_the_reachability_read() {
        use futures::FutureExt;

        use crate::operations::commit_retry::{CommitTurns, commit_turn};

        let (table, base) = two_snapshots().await;
        let path = data("first");
        table.put(&path, vec![1]).await;
        let version = |n| format!("{TABLE}/metadata/v{n}.metadata.json");
        table
            .put(&version(1), serde_json::to_vec(&base).expect("base"))
            .await;
        let again = table
            .manifest("again", &[(DataContentType::Data, path.clone())])
            .await;
        table.snapshot(3, &[&again]).await;
        let reach_pause = Arc::new(super::ReachabilityPause::default());
        let delete_pause = Arc::new(super::DeletionPause::default());
        let config = table
            .ctx
            .session_config()
            .clone()
            .with_extension(Arc::new(CommitTurns::default()))
            .with_extension(Arc::clone(&reach_pause))
            .with_extension(Arc::clone(&delete_pause));
        let ctx = TaskContext::default()
            .with_runtime(table.ctx.runtime_env())
            .with_session_config(config);
        let call = super::call();
        let expire = super::execute_expire(&ctx, &table.url, &[], None, &call);
        let writer = async {
            // While expiry is between reachability read and brief version recheck, `commit_turn`
            // is NOT held, so the writer acquires it immediately and publishes snapshot 3.
            reach_pause.reached.notified().await;
            let turn = commit_turn(ctx.session_config(), table.url.as_str());
            tokio::pin!(turn);
            let _turn = turn
                .as_mut()
                .now_or_never()
                .expect("commit_turn must not be held during reachability scan")
                .expect("writer's commit turn");
            table
                .put(
                    &version(3),
                    serde_json::to_vec(&with_snapshots(&[2, 3])).expect("reintroduced"),
                )
                .await;
            drop(_turn);
            reach_pause.resume.notify_one();

            // During the delete phase, `commit_turn` is also NOT held.
            delete_pause.reached.notified().await;
            let turn = commit_turn(ctx.session_config(), table.url.as_str());
            tokio::pin!(turn);
            assert!(
                turn.as_mut().now_or_never().is_some(),
                "commit_turn must not be held during file deletion"
            );
            delete_pause.resume.notify_one();
            true
        };
        let (expired, published) = tokio::join!(expire, writer);
        assert_eq!(expired.expect("expiry").0, 1);
        assert!(published);
        assert!(
            table
                .store
                .head(&"t/data/first.parquet".into())
                .await
                .is_ok(),
            "expiry deleted data from snapshot 3 despite brief version recheck"
        );
    }

    #[tokio::test]
    async fn the_metadata_read_after_the_commit_decides() {
        let (table, base) = two_snapshots().await;
        // A commit since the expiry was prepared names a file of the expired snapshot again.
        let again = table
            .manifest("again", &[(DataContentType::Data, data("first"))])
            .await;
        table.snapshot(3, &[&again]).await;
        let unreachable = table
            .unreachable(&base, &with_snapshots(&[2, 3]), &[1])
            .await
            .expect("files");
        assert_eq!(
            unreachable.keys().collect::<Vec<_>>(),
            [&bucket(&manifest("one")), &bucket(&manifest_list(1))]
        );

        // Metadata that still holds the snapshot keeps everything it reaches.
        let unreachable = table.unreachable(&base, &base, &[1]).await.expect("files");
        assert_eq!(unreachable, BTreeMap::new());

        // Another table at the location, or one that turned its GC off, loses nothing.
        let mut replaced = with_snapshots(&[2]);
        replaced.table_uuid = Some(uuid::Uuid::new_v4());
        assert!(table.unreachable(&base, &replaced, &[1]).await.is_err());
        let mut disabled = with_snapshots(&[2]);
        disabled
            .properties
            .insert("gc.enabled".into(), "false".into());
        assert!(table.unreachable(&base, &disabled, &[1]).await.is_err());
    }

    #[tokio::test]
    async fn nothing_may_go_unless_everything_retained_can_be_read() {
        for missing in [manifest_list(2), manifest("two"), manifest("carried")] {
            let (table, base) = two_snapshots().await;
            table.delete(&missing).await;
            let unreachable = table.unreachable(&base, &with_snapshots(&[2]), &[1]).await;
            assert!(unreachable.is_err(), "{missing}");
        }
        let (table, base) = two_snapshots().await;
        table
            .put(&manifest("both"), b"not a manifest".to_vec())
            .await;
        let unreachable = table.unreachable(&base, &with_snapshots(&[2]), &[1]).await;
        assert!(unreachable.is_err());
    }

    #[tokio::test]
    async fn what_an_expired_snapshot_named_is_found_as_far_as_it_can_be_read() {
        // A manifest that is gone: the files it named are left where they are.
        let (table, base) = two_snapshots().await;
        table.delete(&manifest("one")).await;
        let unreachable = table
            .unreachable(&base, &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert_eq!(
            unreachable.keys().collect::<Vec<_>>(),
            [&bucket(&manifest("one")), &bucket(&manifest_list(1))]
        );
        // A manifest list that is gone, or that cannot be read and so is kept.
        let (table, base) = two_snapshots().await;
        table.delete(&manifest_list(1)).await;
        let unreachable = table
            .unreachable(&base, &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert_eq!(unreachable, BTreeMap::new());
        table
            .put(&manifest_list(1), b"not a manifest list".to_vec())
            .await;
        let unreachable = table
            .unreachable(&base, &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert_eq!(unreachable, BTreeMap::new());
    }

    #[tokio::test]
    async fn files_of_other_stores_and_files_named_in_other_words_stay() {
        let table = Table::new();
        let one = table
            .manifest(
                "one",
                &[
                    (DataContentType::Data, data("first")),
                    (
                        DataContentType::Data,
                        data("aliased").replacen("s3:", "s3a:", 1),
                    ),
                    (DataContentType::Data, "data/relative.parquet".to_string()),
                    (
                        DataContentType::Data,
                        "s3://elsewhere/t/data/first.parquet".to_string(),
                    ),
                    (
                        DataContentType::Data,
                        "gs://bucket/t/data/other.parquet".to_string(),
                    ),
                ],
            )
            .await;
        let deletes = table
            .manifest(
                "deletes",
                &[
                    (DataContentType::PositionDeletes, data("positions")),
                    (DataContentType::EqualityDeletes, data("equalities")),
                    (DataContentType::PositionDeletes, data("vectors")),
                ],
            )
            .await;
        let two = table
            .manifest(
                "two",
                &[
                    (DataContentType::Data, data("aliased")),
                    (DataContentType::Data, data("relative")),
                ],
            )
            .await;
        let kept_deletes = table
            .manifest(
                "kept-deletes",
                &[(DataContentType::PositionDeletes, data("vectors"))],
            )
            .await;
        table.snapshot(1, &[&one, &deletes]).await;
        table.snapshot(2, &[&two, &kept_deletes]).await;
        let unreachable = table
            .unreachable(&with_snapshots(&[1, 2]), &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert_eq!(
            unreachable,
            BTreeMap::from([
                (bucket(&data("first")), FileKind::Data),
                (bucket(&data("positions")), FileKind::PositionDeletes),
                (bucket(&data("equalities")), FileKind::EqualityDeletes),
                (bucket(&manifest("one")), FileKind::Manifest),
                (bucket(&manifest("deletes")), FileKind::Manifest),
                (bucket(&manifest_list(1)), FileKind::ManifestList),
            ])
        );
    }

    #[tokio::test]
    async fn expiry_does_not_take_a_manifest_list_from_another_buckets_cache() {
        let (mut table, base) = two_snapshots().await;
        let cache = Arc::new(crate::cache::IcebergMetadataCache::new(&Default::default()));
        let other = Url::parse("s3://other/t").expect("URL");
        let store = crate::io::StoreContext::new(Arc::new(InMemory::new()), &other)
            .expect("store")
            .with_metadata_cache(Some(Arc::clone(&cache)));
        table.snapshot(99, &[]).await;
        let bytes = table
            .store
            .get(&"t/metadata/snap-99.avro".into())
            .await
            .expect("list")
            .bytes()
            .await
            .expect("bytes");
        crate::io::remember_written(&store, &"metadata/snap-2.avro".into(), &bytes);
        let config = table.ctx.session_config().clone().with_extension(cache);
        table.ctx = table.ctx.with_session_config(config);
        let unreachable = table
            .unreachable(&base, &with_snapshots(&[2]), &[1])
            .await
            .expect("files");
        assert!(!unreachable.contains_key(&bucket(&data("moved"))));
    }

    #[tokio::test]
    async fn expiry_never_reads_a_foreign_list_from_the_table_store() {
        let (table, base) = two_snapshots().await;
        let mut current = with_snapshots(&[2]);
        current.snapshots[0].manifest_list =
            manifest_list(2).replace("s3://bucket/", "s3://other/");
        assert!(table.unreachable(&base, &current, &[1]).await.is_err());
    }

    #[test]
    fn expiry_does_not_relabel_a_sketch_of_a_promoted_column() {
        let mut base = metadata(&[(1, None, 100), (2, Some(1), 900)]);
        base.schemas = ["int", "long"]
            .into_iter()
            .enumerate()
            .map(|(id, ty)| {
                serde_json::from_value(serde_json::json!({
                    "type": "struct", "schema-id": id,
                    "fields": [{"id": 1, "name": "n", "required": true, "type": ty}]
                }))
                .expect("schema")
            })
            .collect();
        base.snapshots[1].schema_id = Some(1);
        base.current_schema_id = 1;
        let mut file = statistics_file(1, "int");
        file.blob_metadata.push(serde_json::from_value(serde_json::json!({
            "type": super::THETA_SKETCH_BLOB, "fields": [1], "snapshot-id": 1, "sequence-number": 1
        })).expect("blob"));
        base.statistics.push(file);
        let kept = super::kept_statistics(&base, &BTreeSet::from([1]));
        assert!(
            !kept
                .iter()
                .flat_map(|f| &f.blob_metadata)
                .any(|b| b.fields == [1])
        );
    }

    #[tokio::test]
    async fn a_retried_expiry_discards_only_its_private_statistics_copy()
    -> datafusion::common::Result<()> {
        let table = Table::new();
        let original = statistics_file(1, "old%3Asketch");
        table.put(&original.statistics_path, vec![42]).await;
        table.put(&statistics("old%253Asketch"), vec![99]).await;
        let mut updates = [crate::spec::TableUpdate::SetStatistics {
            statistics: StatisticsFile {
                statistics_path: "metadata/old%3Asketch.stats".into(),
                ..original.clone()
            },
        }];
        let store: Arc<dyn ObjectStore> = table.store.clone();
        let files = crate::io::StoreContext::new(store.clone(), &table.url)?;
        let mut uploads = super::UncommittedFiles::default();
        let checkpoint = uploads.checkpoint();
        super::copy_carried_statistics(&files, &table.url, &mut updates, &mut uploads).await?;
        let [crate::spec::TableUpdate::SetStatistics { statistics }] = &updates else {
            unreachable!()
        };
        let copy = files.resolve_to_absolute_path(&statistics.statistics_path)?;
        assert_eq!(store.get(&copy).await?.bytes().await?[..], [42]);
        uploads.discard_after(checkpoint).await;
        assert!(matches!(
            store.head(&copy).await,
            Err(object_store::Error::NotFound { .. })
        ));
        store
            .head(&files.resolve_to_absolute_path(&original.statistics_path)?)
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn one_rest_expiry_cannot_collect_statistics_another_expiry_can_still_attach()
    -> datafusion::common::Result<()> {
        use crate::catalog_support::commit::catalog_requirements;
        use crate::operations::metadata_commit::{apply_table_updates, check_requirements};
        use crate::procedure::reachable::delete_objects;

        let table = Table::new();
        let mut base = metadata(&[
            (1, None, 100),
            (2, Some(1), 200),
            (3, Some(2), 300),
            (4, Some(3), 900),
        ]);
        base.schemas = ["int","long"].into_iter().enumerate().map(|(id, ty)| serde_json::from_value(serde_json::json!({"type":"struct","schema-id":id,"fields":[{"id":1,"name":"n","required":true,"type":ty}]})).expect("schema")).collect();
        base.current_schema_id = 1;
        base.snapshots[3].schema_id = Some(1);
        let mut stats = statistics_file(1, "int");
        stats.blob_metadata.push(
            serde_json::from_value(serde_json::json!({
                "type": super::THETA_SKETCH_BLOB, "fields":[1],"snapshot-id":1,"sequence-number":1
            }))
            .expect("sketch"),
        );
        let path = stats.statistics_path.clone();
        let (puffin, footer_size) = crate::operations::statistics_file::encode_puffin(&[(
            stats.blob_metadata[0].clone(),
            vec![1],
        )])?;
        stats.file_size_in_bytes = puffin.len() as i64;
        stats.file_footer_size_in_bytes = footer_size;
        base.statistics = vec![stats];
        table.put(&path, puffin.clone()).await;
        for id in 1..=4 {
            table.snapshot(id, &[]).await;
        }
        let call = |ids: BTreeSet<_>| super::ExpireSnapshots {
            older_than_ms: Some(0),
            snapshot_ids: ids,
            ..super::call()
        };
        let a = call([1, 3].into())
            .prepare(&table.ctx, &table.url, &base)
            .await?;
        let mut b = call([1].into())
            .prepare(&table.ctx, &table.url, &base)
            .await?;
        let store: Arc<dyn ObjectStore> = table.store.clone();
        let files = crate::io::StoreContext::new(store.clone(), &table.url)?;
        let mut uploads = UncommittedFiles::default();
        super::copy_carried_statistics(&files, &table.url, &mut b.updates, &mut uploads).await?;
        uploads.hand_on();
        let (first, _) = apply_table_updates(Some((&base, "base")), &a.updates)?;
        assert!(first.statistics.is_empty());
        let queued = unreachable_files(&table.ctx, &table.url, &base, &first, &a.output).await?;
        delete_objects(&store, queued, 2).await;
        assert!(
            store
                .head(&url_to_object_path(
                    &Url::parse(&path).expect("old location")
                )?)
                .await
                .is_err()
        );
        check_requirements(
            Some(&first),
            &catalog_requirements(&base, &b.requirements, &[]),
        )?;
        let (second, _) = apply_table_updates(Some((&first, "first")), &b.updates)?;
        let kept = second
            .statistics
            .iter()
            .find(|f| f.snapshot_id == 2)
            .expect("kept statistics");
        assert_ne!(kept.statistics_path, path);
        assert_eq!(
            &store
                .get(&url_to_object_path(
                    &Url::parse(&kept.statistics_path).expect("kept location")
                )?)
                .await?
                .bytes()
                .await?[..],
            &puffin[..]
        );
        Ok(())
    }
}
