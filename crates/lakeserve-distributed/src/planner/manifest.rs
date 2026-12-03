//! Place streaming Iceberg scans before their Parquet file paths are known.
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use lakeserve_common_datafusion::session::topology::Role;
use lakeserve_iceberg::physical_plan::{
    IcebergDiscoveryExec, IcebergManifestScanExec, IcebergScanByDataFilesExec,
};

use super::{Reason, StagePlanner, WhyNot, encode_stage, uses_scalar_subquery};
use crate::gather::{GatherExec, GatherMode, Placement, StageTask};

// The optimizer can add round-robin fan-out when fewer manifests survive than the session's
// target partition count. The worker's assigned manifest groups already supply its parallelism.
fn round_robin_input(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    plan.downcast_ref::<RepartitionExec>()
        .filter(|r| {
            matches!(r.partitioning(), Partitioning::RoundRobinBatch(_)) && !r.preserve_order()
        })
        .map(RepartitionExec::input)
}

fn scan_input(mut plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    while let Some(input) = plan
        .downcast_ref::<CooperativeExec>()
        .map(CooperativeExec::input)
        .or_else(|| round_robin_input(plan))
    {
        plan = input;
    }
    plan
}

impl StagePlanner<'_> {
    pub(super) fn manifest_gather(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(scan) = plan.downcast_ref::<IcebergScanByDataFilesExec>() else {
            return Ok(None);
        };
        // Session-scoped and process-local stores cannot be opened by another process.
        if scan.limit().is_some()
            || !matches!(scan.table_url().split_once(':'), Some(("s3" | "s3a", _)))
        {
            return Ok(None);
        }
        let discovery_plan = scan_input(scan.input());
        let Some(discovery) = discovery_plan.downcast_ref::<IcebergDiscoveryExec>() else {
            return Ok(None);
        };
        let Some(manifests) =
            scan_input(discovery.input()).downcast_ref::<IcebergManifestScanExec>()
        else {
            return Ok(None);
        };
        // A small snapshot that fits in a couple of local read batches finishes before
        // a cold mesh stage pays for dispatch. Unknown sizes keep the distributed path.
        let summary = &manifests.snapshot().summary.additional_properties;
        let total = |key: &str| summary.get(key).and_then(|value| value.parse::<u64>().ok());
        let local_partitions = manifests
            .properties()
            .output_partitioning()
            .partition_count() as u64;
        if matches!((total("total-data-files"), total("total-files-size")), (Some(files), Some(bytes))
            if files <= local_partitions.saturating_mul(2) && bytes < self.options.single_worker_threshold)
        {
            return Ok(None);
        }
        if uses_scalar_subquery(plan)? {
            return Ok(None);
        }
        let gather = GatherMode::Union { fetch: None };
        let mut tasks = vec![];
        let workers: Vec<_> = self
            .workers
            .iter()
            .map(|w| (w.id.as_str(), w.cores as usize))
            .collect();
        for (index, assigned) in manifests.worker_scans(&workers) {
            let assigned: Arc<dyn ExecutionPlan> = Arc::new(assigned);
            let stage = Arc::clone(plan)
                .transform_up(|node| {
                    if node.is::<IcebergManifestScanExec>() {
                        Ok(Transformed::yes(Arc::clone(&assigned)))
                    } else if let Some(input) = round_robin_input(&node) {
                        Ok(Transformed::yes(Arc::clone(input)))
                    } else {
                        Ok(Transformed::no(node))
                    }
                })?
                .data;
            let Some(encoded) = encode_stage(gather.on_worker(stage), None)? else {
                self.refuse(WhyNot::of(Reason::Unencodable));
                return Ok(None);
            };
            let placement = Placement::Fixed {
                worker: self.workers[index].id.clone(),
                fallbacks: self
                    .workers
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i != index)
                    .map(|(_, worker)| worker.id.clone())
                    .collect(),
            };
            tasks.push(StageTask {
                shared_builds: encoded.builds,
                ..StageTask::new(Role::WorkerStage, placement, encoded.plan)
            });
        }
        if tasks.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(GatherExec::try_new(
            Arc::clone(&self.query),
            Arc::clone(plan),
            gather,
            tasks,
        )?)))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::object_store::ObjectStoreExt;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use lakeserve_execution::options::DistributedOptions;
    use lakeserve_iceberg::spec::{
        FormatVersion, ManifestContentType, ManifestMetadata, ManifestWriterBuilder, Operation,
        PartitionSpec, Schema as IcebergSchema, Snapshot, Summary,
    };
    use serde_json::json;

    use super::*;
    use crate::codec::StageCodec;
    use crate::planner::write_tests::planner;
    use crate::proto::decode_remote_physical_plan;
    use crate::test::worker;

    #[test]
    #[expect(clippy::unwrap_used)]
    fn overlapping_predicates_keep_their_manifest_owners() {
        use std::collections::BTreeMap;
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list("list.avro".to_string())
            .with_summary(Summary::new(Operation::Append))
            .build()
            .unwrap();
        let placement_with = |first: usize, workers: &[&str], slots: usize, cores: usize| {
            let groups: Vec<Vec<_>> = (0..slots)
                .map(|slot| {
                    (first..48)
                        .skip(slot)
                        .step_by(slots)
                        .map(|i| json!([format!("data/{i}.avro"), i, 4096, 0]))
                        .collect()
                })
                .collect();
            let scan = IcebergManifestScanExec::new(
                "s3://bucket/t".into(),
                snapshot.clone(),
                serde_json::from_value(
                    json!({"schemas":[],"predicate":"Unknown","specs":[],"limit":null,"groups":groups}),
                )
                .unwrap(),
            );
            let mut owners = BTreeMap::new();
            let workers_with_cores: Vec<_> = workers.iter().map(|&id| (id, cores)).collect();
            for (w, scan) in scan.worker_scans(&workers_with_cores) {
                let assigned = serde_json::to_value(scan.pruning()).unwrap();
                for group in assigned["groups"].as_array().unwrap() {
                    // A worker may spread slices of a manifest over its cores, but one worker
                    // owns each manifest.
                    for manifest in group.as_array().unwrap() {
                        let id = manifest["spec_id"].as_u64().unwrap();
                        if let Some(owner) = owners.insert(id, workers[w].to_string()) {
                            assert_eq!(owner, workers[w]);
                        }
                    }
                }
            }
            assert_eq!(owners.len(), 48 - first);
            owners
        };
        let placement = |first: usize, workers: &[&str]| placement_with(first, workers, 8, 4);
        let full = placement(0, &["a", "b"]);
        let filtered = placement(1, &["a", "b"]);
        let moved = filtered
            .iter()
            .filter(|(id, w)| full.get(id) != Some(*w))
            .count();
        assert!(moved <= 2, "{moved} of 47 surviving manifests moved");
        assert_eq!(filtered, placement(1, &["b", "a"]));
        let grown = placement(0, &["a", "b", "c"]);
        assert!(
            grown
                .iter()
                .filter(|(id, w)| w.as_str() != "c" && full.get(id) != Some(*w))
                .count()
                <= 5
        );
        // Coordinators whose sessions run different partition counts agree on every owner.
        assert_eq!(
            placement_with(0, &["a", "b", "c"], 8, 16),
            placement_with(0, &["a", "b", "c"], 16, 16)
        );
    }

    /// Whether the locations, slices of one manifest, read each entry once: each of the first
    /// `entries` hash values falls in exactly one of them.
    fn covers_each_entry_once(locations: &[serde_json::Value], entries: u64) -> bool {
        let slice = |location: &serde_json::Value| match location.get("slice") {
            Some(slice) => (
                slice[0].as_u64().unwrap_or(0),
                slice[1].as_u64().unwrap_or(1),
            ),
            None => (0, 1),
        };
        (0..entries).all(|entry| {
            locations
                .iter()
                .map(slice)
                .filter(|&(index, count)| entry % count == index)
                .count()
                == 1
        })
    }

    #[expect(clippy::unwrap_used)]
    fn one_manifest_scan() -> IcebergManifestScanExec {
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list("list.avro".to_string())
            .with_summary(Summary::new(Operation::Append))
            .build()
            .unwrap();
        // As a coordinator with one partition plans it: one whole manifest.
        let pruning = json!({
            "schemas": [], "predicate": "Unknown", "specs": [], "limit": null,
            "groups": [[["m.avro", 0, 8 << 20, 0]]]
        });
        IcebergManifestScanExec::new(
            "s3://bucket/t/".into(),
            snapshot,
            serde_json::from_value(pruning).unwrap(),
        )
    }

    /// A table of one manifest, as after `rewrite_manifests`, is read by every worker and
    /// every core of each.
    #[test]
    #[expect(clippy::unwrap_used)]
    fn one_manifest_is_split_across_workers() {
        let scans = one_manifest_scan().worker_scans(&[("a", 4), ("b", 4)]);
        assert_eq!(scans.len(), 2);
        let mut locations = vec![];
        for (_, scan) in &scans {
            let groups = serde_json::to_value(scan.pruning()).unwrap()["groups"].clone();
            let groups = groups.as_array().unwrap();
            assert_eq!(groups.len(), 4);
            for group in groups {
                locations.extend(group.as_array().unwrap().iter().cloned());
            }
        }
        assert!(covers_each_entry_once(&locations, 1000), "{locations:?}");
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn workers_read_each_file_of_one_manifest_once() {
        let workers = [worker("a", 2), worker("b", 2)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let url = "s3://bucket/t/";
        let discovery =
            IcebergDiscoveryExec::new(Arc::new(one_manifest_scan()), url.into(), 1, false).unwrap();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(
            IcebergScanByDataFilesExec::new(
                Arc::new(discovery),
                url.into(),
                Arc::new(Schema::empty()),
                None,
                None,
                None,
            )
            .unwrap(),
        );
        let placed = planner.manifest_gather(&scan).unwrap().unwrap();
        let gather = placed.downcast_ref::<GatherExec>().unwrap();
        assert_eq!(gather.tasks().len(), 2);
        // File `i` holds `i + 1` rows: a file read twice or not at all changes the sum.
        let metadata = ManifestMetadata::new(
            Arc::new(IcebergSchema::builder().build().unwrap()),
            0,
            PartitionSpec::unpartitioned_spec(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let mut writer = ManifestWriterBuilder::new(Some(1), None, metadata).build();
        for i in 0..40 {
            writer.add(
                serde_json::from_value(json!({
                    "content":"DATA", "file_path":format!("data-{i}.parquet"), "file_format":"PARQUET",
                    "partition":[], "partition_spec_id":0, "record_count":i + 1, "file_size_in_bytes":100
                }))
                .unwrap(),
            );
        }
        let manifest = writer.to_avro_bytes_v2().unwrap();
        let mut total_rows = 0;
        for task in gather.tasks() {
            let worker = SessionContext::new();
            let store = Arc::new(InMemory::new());
            worker.register_object_store(&url.parse().unwrap(), store.clone());
            store
                .put(&Path::from("t/m.avro"), manifest.clone().into())
                .await
                .unwrap();
            let decoded =
                decode_remote_physical_plan(&worker.task_ctx(), &StageCodec, &task.plan).unwrap();
            let rows = collect(decoded, worker.task_ctx())
                .await
                .unwrap()
                .iter()
                .map(|b| b.num_rows())
                .sum::<usize>();
            assert!(rows > 0);
            total_rows += rows;
        }
        assert_eq!(total_rows, 40 * 41 / 2);
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn worker_plans_cover_each_manifest_once() {
        let workers = [worker("a", 2), worker("b", 2), worker("c", 1)];
        let options = DistributedOptions::default();
        let planner = planner(&workers, &options).await;
        let url = "s3://bucket/t/";
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list("list.avro".to_string())
            .with_summary(Summary::new(Operation::Append))
            .build()
            .unwrap();
        let locations: Vec<_> = (0..5)
            .map(|i| json!([format!("{i}.avro"), i, 100, 0]))
            .collect();
        let groups: Vec<Vec<_>> = (0..2)
            .map(|i| locations.iter().skip(i).step_by(2).collect())
            .collect();
        let scan =
            |snapshot: &Snapshot, url: &str, limit, repartition: bool| -> Arc<dyn ExecutionPlan> {
                let leaf = IcebergManifestScanExec::new(
                    url.into(),
                    snapshot.clone(),
                    serde_json::from_value(json!({
                        "schemas":[], "predicate":"Unknown", "specs":[], "floating_field_ids":null,
                        "limit":limit,"groups":groups
                    }))
                    .unwrap(),
                );
                let leaf: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(Arc::new(leaf)));
                let leaf = if repartition {
                    Arc::new(
                        RepartitionExec::try_new(leaf, Partitioning::RoundRobinBatch(8)).unwrap(),
                    )
                } else {
                    leaf
                };
                let discovery = IcebergDiscoveryExec::new(leaf, url.into(), 1, false).unwrap();
                Arc::new(
                    IcebergScanByDataFilesExec::new(
                        Arc::new(discovery),
                        url.into(),
                        Arc::new(Schema::empty()),
                        None,
                        None,
                        limit,
                    )
                    .unwrap(),
                )
            };
        assert!(
            planner
                .manifest_gather(&scan(&snapshot, url, None, false))
                .unwrap()
                .is_some()
        );
        let placed = planner
            .manifest_gather(&scan(&snapshot, url, None, true))
            .unwrap()
            .unwrap();
        let gather = placed.downcast_ref::<GatherExec>().unwrap();
        assert_eq!(gather.tasks().len(), workers.len());
        let mut seen = vec![];
        let mut total_rows = 0;
        for (task, expected) in gather.tasks().iter().zip(&workers) {
            assert!(
                matches!(&task.placement, Placement::Fixed { worker, .. } if worker == &expected.id)
            );
            let worker = SessionContext::new();
            let store = Arc::new(InMemory::new());
            worker.register_object_store(&url.parse().unwrap(), store.clone());
            let decoded =
                decode_remote_physical_plan(&worker.task_ctx(), &StageCodec, &task.plan).unwrap();
            let first = seen.len();
            decoded
                .apply(|node| {
                    if let Some(leaf) = node.downcast_ref::<IcebergManifestScanExec>() {
                        let json = serde_json::to_value(leaf.pruning()).unwrap();
                        for group in json["groups"].as_array().unwrap() {
                            seen.extend(group.as_array().unwrap().iter().cloned());
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            // This worker has only its assigned manifests. Reading the full list would fail.
            for location in &seen[first..] {
                let i = location["spec_id"].as_u64().unwrap();
                let metadata = ManifestMetadata::new(
                    Arc::new(
                        IcebergSchema::builder()
                            .with_schema_id(i as i32)
                            .build()
                            .unwrap(),
                    ),
                    i as i32,
                    PartitionSpec::unpartitioned_spec(),
                    FormatVersion::V2,
                    ManifestContentType::Data,
                );
                let mut writer = ManifestWriterBuilder::new(Some(1), None, metadata).build();
                writer.add(
                    serde_json::from_value(json!({
                        "content":"DATA", "file_path":"data.parquet", "file_format":"PARQUET",
                        "partition":[], "partition_spec_id":0, "record_count":1u64 << i, "file_size_in_bytes":100
                    }))
                    .unwrap(),
                );
                store
                    .put(
                        &Path::from(format!("t/{i}.avro")),
                        writer.to_avro_bytes_v2().unwrap().into(),
                    )
                    .await
                    .unwrap();
            }
            total_rows += collect(decoded, worker.task_ctx())
                .await
                .unwrap()
                .iter()
                .map(|b| b.num_rows())
                .sum::<usize>();
        }
        assert_eq!(total_rows, 31);
        for i in 0..5 {
            let of_manifest: Vec<_> = seen
                .iter()
                .filter(|location| location["spec_id"] == i)
                .cloned()
                .collect();
            assert!(covers_each_entry_once(&of_manifest, 64), "{of_manifest:?}");
        }
        let mut small = snapshot.clone();
        small
            .summary
            .additional_properties
            .insert("total-data-files".into(), "2".into());
        small
            .summary
            .additional_properties
            .insert("total-files-size".into(), "3000".into());
        assert!(
            planner
                .manifest_gather(&scan(&small, url, None, true))
                .unwrap()
                .is_none()
        );
        small
            .summary
            .additional_properties
            .insert("total-files-size".into(), u64::MAX.to_string());
        assert!(
            planner
                .manifest_gather(&scan(&small, url, None, true))
                .unwrap()
                .is_some()
        );
        assert!(
            planner
                .manifest_gather(&scan(&snapshot, url, Some(1), true))
                .unwrap()
                .is_none()
        );
        assert!(
            planner
                .manifest_gather(&scan(&snapshot, "file:///tmp/t/", None, true))
                .unwrap()
                .is_none()
        );
    }
}
