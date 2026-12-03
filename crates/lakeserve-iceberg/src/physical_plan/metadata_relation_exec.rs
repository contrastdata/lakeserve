use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, exec_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::files_relation::partition_concurrency;
use crate::datasource::scan::snapshot_files::live_data_files;
use crate::io::StoreContext;
use crate::metadata_relation::{IcebergMetadataRelationType, files};
use crate::spec::{DataFile, ManifestContentType, ManifestFile};
use crate::table::Table;
use crate::table::files::{EntrySelection, manifest_entries};
use crate::utils::{external_error, parse_table_uri};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum MetadataScanSource {
    TableMetadata,
    ManifestEntries {
        groups: Vec<Vec<ManifestFile>>,
        selection: EntrySelection,
    },
}

impl MetadataScanSource {
    fn partition_count(&self) -> usize {
        match self {
            Self::TableMetadata => 1,
            Self::ManifestEntries { groups, .. } => groups.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MetadataRelationScan {
    pub table_url: String,
    pub metadata_location: String,
    pub relation: IcebergMetadataRelationType,
    pub source: MetadataScanSource,
    pub projection: Vec<usize>,
    pub limit: Option<usize>,
}

/// Reads immutable metadata on the executing worker; the plan contains no result rows.
#[derive(Debug, Clone)]
pub struct IcebergMetadataRelationExec {
    scan: Arc<MetadataRelationScan>,
    table_url: Url,
    original_schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl IcebergMetadataRelationExec {
    /// The URL of the table whose metadata the plan reads.
    pub fn table_url(&self) -> &str {
        self.table_url.as_str()
    }

    pub(crate) fn try_new(original_schema: SchemaRef, scan: MetadataRelationScan) -> Result<Self> {
        if !scan.relation.is_supported()
            || scan.metadata_location.is_empty()
            || scan.source.partition_count() == 0
        {
            return plan_err!("Invalid Iceberg metadata relation scan");
        }
        if matches!(scan.source, MetadataScanSource::ManifestEntries { .. })
            != (scan.relation == IcebergMetadataRelationType::Files)
        {
            return plan_err!("Iceberg metadata relation does not match its scan source");
        }
        let table_url = parse_table_uri(&scan.table_url)?;
        let schema = Arc::new(original_schema.project(&scan.projection)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(scan.source.partition_count()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            scan: Arc::new(scan),
            table_url,
            original_schema,
            properties,
        })
    }

    pub fn original_schema(&self) -> &SchemaRef {
        &self.original_schema
    }

    pub fn serialized_scan(&self) -> Result<String> {
        serde_json::to_string(self.scan.as_ref()).map_err(external_error)
    }

    pub fn try_from_serialized(schema: SchemaRef, scan: &str) -> Result<Self> {
        let scan = serde_json::from_str(scan).map_err(external_error)?;
        Self::try_new(schema, scan)
    }
}

impl DisplayAs for IcebergMetadataRelationExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergMetadataRelationExec: relation={}, partitions={}, projection={:?}",
            self.scan.relation.name(),
            self.scan.source.partition_count(),
            self.scan.projection
        )
    }
}

/// The files of `manifest` that `selection` selects. A data manifest's live files come from the
/// manifest cache that scans share, and a miss leaves them there for scans.
async fn live_files(
    cache: &IcebergMetadataCache,
    table_url: &Url,
    store: &StoreContext,
    selection: &EntrySelection,
    manifest: ManifestFile,
) -> Result<Vec<Arc<DataFile>>> {
    if selection.selects_live_data() && manifest.content == ManifestContentType::Data {
        let files = live_data_files(&cache.manifests, table_url, store, &manifest).await?;
        return Ok(files
            .iter()
            .map(|file| Arc::clone(&file.data_file))
            .collect());
    }
    Ok(manifest_entries(store, &manifest)
        .await?
        .into_iter()
        .filter(|entry| selection.matches(entry))
        .map(|entry| Arc::new(entry.data_file))
        .collect())
}

impl ExecutionPlan for IcebergMetadataRelationExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return plan_err!("Iceberg metadata scan cannot have children");
        }
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.scan.source.partition_count() {
            return exec_err!("Invalid Iceberg metadata scan partition {partition}");
        }
        let scan = Arc::clone(&self.scan);
        let table_url = self.table_url.clone();
        let schema = self.schema();
        let batch_size = context.session_config().batch_size().max(1);
        let stream = async_stream::try_stream! {
            if scan.limit != Some(0) {
                let cache = IcebergMetadataCache::of(context.session_config())?;
                let table = Table::load_with_metadata_location(context.runtime_env().as_ref(),
                    &cache, table_url,
                    Some(scan.metadata_location.clone())).await?;
                let mut remaining = scan.limit.unwrap_or(usize::MAX);
                if let MetadataScanSource::ManifestEntries { groups, selection } = &scan.source {
                    let projection = files::FilesProjection::try_new(table.metadata(), &scan.projection)?;
                    // Decode as scans do, with the table's schemas, so that what this puts in the
                    // shared manifest cache is what a scan would.
                    let store = table.store_context().clone()
                        .with_metadata_cache(Some(Arc::clone(&cache)))
                        .with_manifest_schemas(table.metadata().schemas.clone().into());
                    let (store, cache, table_url) = (&store, &cache, table.table_url());
                    // Fetch and decode manifests ahead while earlier ones are emitted, in order.
                    let mut manifests = std::pin::pin!(stream::iter(groups[partition].clone())
                        .map(|manifest| live_files(cache, table_url, store, selection, manifest))
                        .buffered(partition_concurrency(groups.len())));
                    'manifests: while let Some(files) = manifests.try_next().await? {
                        for chunk in files.chunks(batch_size) {
                            let count = chunk.len().min(remaining);
                            let batch = projection.batch(&chunk[..count])?;
                            yield batch;
                            remaining -= count;
                            if remaining == 0 { break 'manifests; }
                        }
                    }
                } else {
                    let batch = scan.relation.record_batch(&table, &cache, &scan.projection).await?;
                    let count = batch.num_rows().min(remaining);
                    for offset in (0..count).step_by(batch_size) {
                        yield batch.slice(offset, batch_size.min(count - offset));
                    }
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
