//! A stage's plan as a worker runs it.

use std::sync::Arc;

use bytes::Bytes;
use chrono::DateTime;
use datafusion::common::Result;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::execution::TaskContext;
use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::ObjectMeta;
use datafusion::object_store::path::Path;
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::{PlannedReads, file_metadata_cache_for};
use lakeserve_common_datafusion::session::topology::{ProcessResources, Role, Site};
use lakeserve_mesh::proto::PlannedFile;
use lakeserve_storage::BlockCache;
use tokio_util::sync::CancellationToken;

use crate::ExecutionCodecs;
use crate::prepare::{PrepareEnv, StageBinding, prepare};
use crate::proto::decode_remote_physical_plan;
use crate::proto::subquery_values::{self, SubqueryValues};
use crate::shared_build::SharedBuildStore;

/// Where a task's stages find the shared builds of its query.
pub(crate) struct SharedBinding<'a> {
    pub(crate) store: &'a SharedBuildStore,
    pub(crate) query: String,
    pub(crate) coordinator: String,
    /// Cancelled when the query ends.
    pub(crate) ended: CancellationToken,
}

/// The encoded `plan` of the task's stage (`stage` 0) or of the stage producing exchange `stage`,
/// ready to run on `cores` cores in `role`, beside the other of the worker's `running` queries:
/// decoded, then prepared as every piece of a plan is (see [`crate::prepare`]); with the values of
/// scalar subqueries that it reads.
pub(super) async fn prepare_stage(
    plan: &[u8],
    role: Role,
    cores: usize,
    running: usize,
    binding: StageBinding<'_>,
    input: Option<lakeserve_mesh::StreamReceiver>,
) -> Result<(Arc<dyn ExecutionPlan>, SubqueryValues)> {
    let ctx = binding.ctx;
    let codecs = ctx.session_config().get_extension::<ExecutionCodecs>();
    let codecs = codecs.as_deref().unwrap_or(&crate::extension::BUILTINS);
    let (plan, subqueries) =
        subquery_values::collecting(|| decode_remote_physical_plan(ctx, codecs, plan));
    let plan = match input {
        Some(input) => crate::write_input::bind(plan?, input)?,
        None => plan?,
    };
    let runtime = ctx.runtime_env();
    let env = PrepareEnv {
        site: Site {
            role,
            process: ProcessResources::of_runtime(&runtime, cores),
            processes: 1,
            concurrent: 1,
        },
        running,
        config: ctx.session_config(),
        runtime: &runtime,
        stage: Some(binding),
    };
    Ok((prepare(plan, &env).await?, subqueries))
}

/// Puts what planning read of the files a task scans where its scans look first: the
/// metadata in the footer cache, and the probed Bloom filter blocks among the block cache's tiny
/// reads. A file whose metadata cannot be read back is left to the scan.
pub(super) fn install_planned_files(ctx: &TaskContext, files: Vec<PlannedFile>) {
    let runtime = ctx.runtime_env();
    let block_cache = ctx.session_config().get_extension::<BlockCache>();
    for file in files {
        let (Ok(location), Ok(url)) = (
            Path::parse(&file.location),
            ObjectStoreUrl::parse(&file.url),
        ) else {
            continue;
        };
        let cache = file_metadata_cache_for(&runtime.cache_manager, &url);
        let meta = ObjectMeta {
            location,
            last_modified: DateTime::from_timestamp_nanos(file.last_modified_nanos),
            size: file.size,
            e_tag: file.e_tag,
            version: None,
        };
        let metadata = match PlannedReads::decode_metadata(Bytes::from(file.metadata)) {
            Ok(metadata) => metadata,
            Err(e) => {
                log::debug!("cannot read the planned metadata of {}: {e}", meta.location);
                continue;
            }
        };
        cache.put(
            &meta.location,
            CachedFileMetadataEntry::new(
                meta.clone(),
                Arc::new(CachedParquetMetaData::new(Arc::new(metadata))),
            ),
        );
        if let Some(block_cache) = &block_cache {
            block_cache.preload_tiny_reads(
                &file.url,
                &meta,
                file.reads.into_iter().map(|read| {
                    let data = Bytes::from(read.data);
                    (read.start..read.start + data.len() as u64, data)
                }),
            );
        }
    }
}
