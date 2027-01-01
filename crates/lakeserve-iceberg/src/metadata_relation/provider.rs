use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_source::lakerelation::LakeRelationTimeTravel;
use url::Url;

use super::IcebergMetadataRelationType;
use crate::cache::IcebergMetadataCache;
use crate::options::r#gen::IcebergReadOptions;
use crate::physical_plan::metadata_relation_exec::{
    IcebergMetadataRelationExec, MetadataRelationScan, MetadataScanSource,
};
use crate::table::Table;
use crate::table::files::{balance_by_size, scan_manifests};

pub(crate) async fn metadata_relation_provider(
    session: &dyn Session,
    table_url: Url,
    metadata_location: Option<String>,
    relation_type: IcebergMetadataRelationType,
    options: &IcebergReadOptions,
) -> Result<Arc<dyn TableProvider>> {
    let table = Arc::new(
        Table::load_with_metadata_location(
            session.runtime_env().as_ref(),
            IcebergMetadataCache::of(session.config())?.as_ref(),
            table_url,
            metadata_location,
        )
        .await?,
    );
    let snapshot_id = table.named_snapshot(options)?;
    if snapshot_id.is_some() && relation_type.time_travel() == LakeRelationTimeTravel::Unsupported {
        return plan_err!(
            "Cannot select snapshot in table: {}",
            relation_type.name().to_ascii_uppercase()
        );
    }
    let schema = relation_type.schema(table.metadata())?;
    Ok(Arc::new(IcebergMetadataRelationProvider {
        table,
        relation_type,
        snapshot_id,
        schema,
    }))
}

struct IcebergMetadataRelationProvider {
    table: Arc<Table>,
    relation_type: IcebergMetadataRelationType,
    /// The snapshot that the read names, rather than the current one.
    snapshot_id: Option<i64>,
    schema: Arc<ArrowSchema>,
}

impl std::fmt::Debug for IcebergMetadataRelationProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergMetadataRelationProvider")
            .field("table_url", self.table.table_url())
            .field("metadata_location", &self.table.metadata_location())
            .field("relation_type", &self.relation_type)
            .field("snapshot_id", &self.snapshot_id)
            .finish()
    }
}

#[async_trait]
impl TableProvider for IcebergMetadataRelationProvider {
    fn schema(&self) -> Arc<ArrowSchema> {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let entries = self.relation_type.entries(self.snapshot_id);
        let source = if let Some((scope, selection)) = entries {
            MetadataScanSource::ManifestEntries {
                groups: balance_by_size(
                    scan_manifests(
                        self.table.store_context(),
                        self.table.metadata(),
                        &scope,
                        Some((
                            IcebergMetadataCache::of(session.config())?.as_ref(),
                            self.table.table_url(),
                        )),
                    )
                    .await?,
                    session.config().target_partitions(),
                    |manifest| manifest.manifest_length.max(0) as u64,
                ),
                selection,
            }
        } else {
            MetadataScanSource::TableMetadata
        };
        // Filters remain residual expressions above this scan.
        let limit = if filters.is_empty() { limit } else { None };
        Ok(Arc::new(IcebergMetadataRelationExec::try_new(
            self.schema.clone(),
            MetadataRelationScan {
                table_url: self.table.table_url().to_string(),
                metadata_location: self.table.metadata_location().to_string(),
                relation: self.relation_type,
                snapshot_id: self.snapshot_id,
                source,
                projection: projection
                    .map(<[usize]>::to_vec)
                    .unwrap_or_else(|| (0..self.schema.fields().len()).collect()),
                limit,
            },
        )?))
    }
}
