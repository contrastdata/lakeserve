//! `rewrite_manifests`: lists the files of the current snapshot in manifests of the target size,
//! each of which covers few partitions.

use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, PublishDeadline};
use lakeserve_source::lakeprocedure::LakeProcedureInvocation;

use super::super::arguments::{optional_bool, optional_i32, optional_string_list};
use super::commit::commit_prepared_operation;
use super::operation::{PreparedSnapshotOperation, main_snapshot_id, snapshot};
use super::producer::{NextSnapshot, prepare_snapshot};
use crate::io::{StoreContext, load_manifest_list_with_version};
use crate::operations::manifest_merge::ManifestMergeConfig;
use crate::operations::manifest_rewrite::{ManifestRewrite, RewrittenManifests};
use crate::operations::{CommitBranch, SnapshotUpdateKind};
use crate::spec::TableMetadata;
use crate::utils::external_error;

/// What the call asks for.
struct Options {
    /// The partition spec whose manifests to rewrite, by default the table's current one.
    spec_id: Option<i32>,
    /// The partition fields to order files by first.
    sort_by: Vec<String>,
}

pub(crate) async fn rewrite_manifests(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    // Whether Spark caches the manifest entries; there is nothing to cache here.
    optional_bool(invocation, "use_caching")?;
    let options = Options {
        spec_id: optional_i32(invocation, "spec_id")?,
        sort_by: optional_string_list(invocation, "sort_by")?.unwrap_or_default(),
    };
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let store = StoreContext::new(object_store, table_url)?;
    let committed = commit_prepared_operation(
        ctx,
        table_url,
        table_properties,
        lakehouse_table,
        false,
        None,
        (PublishDeadline::start(), Default::default()),
        |metadata| {
            let schema = invocation.procedure.schema();
            async {
                let metadata = metadata;
                options.prepare(&store, table_url, &metadata, schema).await
            }
        },
    )
    .await?;
    Ok(committed.output)
}

impl Options {
    fn rewrite(&self, metadata: &TableMetadata) -> Result<ManifestRewrite> {
        let spec_id = self.spec_id.unwrap_or(metadata.default_spec_id);
        let Some(spec) = (metadata.partition_specs.iter()).find(|spec| spec.spec_id() == spec_id)
        else {
            return plan_err!("Invalid spec id {spec_id}");
        };
        let place = |name: &String| spec.fields().iter().position(|field| field.name == *name);
        let unknown = (self.sort_by.iter())
            .filter(|name| place(name).is_none())
            .map(String::as_str)
            .collect::<Vec<_>>();
        if !unknown.is_empty() {
            let fields = (spec.fields().iter())
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>();
            return plan_err!(
                "Cannot set manifest sorting because specified field(s) [{}] were not found in \
                 current partition spec [{}]",
                unknown.join(", "),
                fields.join(", ")
            );
        }
        Ok(ManifestRewrite {
            spec_id,
            order: self.sort_by.iter().filter_map(place).collect(),
        })
    }

    async fn prepare(
        &self,
        store: &StoreContext,
        table_url: &url::Url,
        metadata: &TableMetadata,
        schema: SchemaRef,
    ) -> Result<PreparedSnapshotOperation> {
        let rewrite = self.rewrite(metadata)?;
        let config = ManifestMergeConfig::from_properties(&metadata.properties)
            .map_err(DataFusionError::Plan)?;
        let needed = match main_snapshot_id(metadata) {
            None => false,
            Some(id) => {
                let list = snapshot(metadata, id)?.manifest_list();
                let list =
                    load_manifest_list_with_version(store, list, metadata.format_version).await?;
                !rewrite.plan(list.entries(), &config).is_empty()
            }
        };
        if !needed {
            return Ok(PreparedSnapshotOperation {
                requirements: vec![],
                updates: vec![],
                staged: Default::default(),
                manifests: vec![],
                output: output(schema, RewrittenManifests::default())?,
                changed: false,
            });
        }
        let next = NextSnapshot::new(store, table_url, metadata, CommitBranch::default())?;
        let producer = next.producer(vec![])?.with_manifest_rewrite(rewrite);
        prepare_snapshot(
            producer,
            SnapshotUpdateKind::RewriteManifests,
            |_, commit| output(schema, commit.rewritten_manifests().unwrap_or_default()),
        )
        .await
    }
}

fn output(schema: SchemaRef, manifests: RewrittenManifests) -> Result<RecordBatch> {
    let columns = [manifests.rewritten, manifests.added]
        .into_iter()
        .map(|count| {
            let count = i32::try_from(count).unwrap_or(i32::MAX);
            Arc::new(Int32Array::from(vec![count])) as _
        })
        .collect();
    Ok(RecordBatch::try_new(schema, columns)?)
}
