//! `rewrite_manifests`: commits the snapshot that replaces the manifests of a partition spec,
//! prepared again from the table a concurrent commit leaves.

use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::TaskContext;
use lakeserve_common_datafusion::catalog::LakehouseExecutionContext;
use lakeserve_source::lakeprocedure::LakeProcedureInvocation;

use super::arguments::{optional_bool, optional_i32};
use super::snapshot::{PreparedSnapshotOperation, commit_prepared_operation};
use crate::io::StoreContext;
use crate::operations::rewrite_manifests::prepare_manifest_rewrite;
use crate::utils::external_error;

pub(super) async fn rewrite_manifests(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    // Spark's caching of the entries it sorts has no counterpart here: the argument is
    // accepted, and changes nothing.
    optional_bool(invocation, "use_caching")?;
    let spec_id = optional_i32(invocation, "spec_id")?;
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let store = StoreContext::new(object_store, table_url)?
        .with_metadata_cache(crate::cache::IcebergMetadataCache::of(ctx.session_config()).ok());
    let table_uri = table_url.to_string();
    let committed = commit_prepared_operation(
        ctx,
        table_url,
        table_properties,
        lakehouse_table,
        |metadata| {
            let (store, table_uri) = (&store, table_uri.as_str());
            async move {
                let rewrite = prepare_manifest_rewrite(store, table_uri, metadata, spec_id).await?;
                Ok(match rewrite {
                    Some(rewrite) => PreparedSnapshotOperation {
                        requirements: rewrite.requirements,
                        updates: rewrite.updates,
                        manifests: rewrite.objects,
                        output: (rewrite.rewritten_manifests, rewrite.added_manifests),
                        changed: true,
                    },
                    None => PreparedSnapshotOperation {
                        requirements: vec![],
                        updates: vec![],
                        manifests: vec![],
                        output: (0, 0),
                        changed: false,
                    },
                })
            }
        },
    )
    .await?;
    let count = |count: usize| {
        i32::try_from(count)
            .map_err(|error| plan_datafusion_err!("rewrite_manifests count overflow: {error}"))
    };
    let (rewritten, added) = committed.output;
    Ok(RecordBatch::try_new(
        invocation.procedure.schema(),
        vec![
            Arc::new(Int32Array::from(vec![count(rewritten)?])),
            Arc::new(Int32Array::from(vec![count(added)?])),
        ],
    )?)
}
