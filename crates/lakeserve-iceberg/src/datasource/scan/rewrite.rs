//! The scan that `rewrite_data_files` reads its file groups with: each group's rows, with the
//! deletes of the snapshot applied and, in format version 3, their row lineage.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::catalog::Session;
use datafusion::common::{Result, plan_err};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use lakeserve_source::datasource::MERGE_FILE_COLUMN;

use super::planning::IcebergFileScanTask;
use super::{IcebergScan, iceberg_schema_evolution_adapter};
use crate::datasource::partition_defaults::create_data_scan;
use crate::datasource::predicate::Predicate;
use crate::io::StoreContext;
use crate::physical_plan::IcebergMergeMetadataExec;
use crate::utils::{get_object_store_from_session, parse_table_uri};

impl IcebergScan {
    /// The data files of the snapshot that may hold rows matching `filters`, by their
    /// partitions and metrics, each with the delete files that apply to it.
    pub(crate) async fn rewrite_candidates(
        &self,
        session: &dyn Session,
        filters: &[Expr],
    ) -> Result<Vec<IcebergFileScanTask>> {
        if let Some(filter) = filters
            .iter()
            .find(|filter| !Predicate::new(&self.schema, filter).supported())
        {
            return plan_err!(
                "rewrite_data_files cannot translate where expression to an Iceberg predicate: {filter}"
            );
        }
        Ok(self.plan_files(session, filters, None).await?.tasks)
    }

    /// The schema of the rows a rewrite reads and writes: the table's columns and, in format
    /// version 3, the row lineage columns.
    pub(crate) fn rewrite_schema(&self) -> Result<Arc<ArrowSchema>> {
        Ok(if self.has_row_lineage() {
            Arc::new(crate::row_lineage::append_lineage_fields(
                &self.arrow_schema,
            )?)
        } else {
            Arc::clone(&self.arrow_schema)
        })
    }

    /// The scan of `groups`, one partition for each group that reads the group's files one
    /// after another, their deletes applied as they are opened.
    pub(crate) async fn scan_rewrite(
        &self,
        session: &dyn Session,
        groups: Vec<Vec<IcebergFileScanTask>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let target = self.rewrite_schema()?;
        let scan = self.clone().with_file_column(MERGE_FILE_COLUMN)?;
        let table_url = parse_table_uri(&scan.table_uri)?;
        let store = get_object_store_from_session(session, &table_url)?;
        let store_ctx = StoreContext::new(store, &table_url)?;
        let object_store_url = scan.object_store_url()?;
        let reader_factory = scan.reader_factory(session, &object_store_url)?;

        let mut file_groups = Vec::with_capacity(groups.len());
        let mut file_lineage = HashMap::new();
        for group in &groups {
            let tasks: Vec<_> = group.iter().collect();
            if tasks.is_empty() {
                continue;
            }
            let files = scan.create_merge_partitioned_files(session, &store_ctx, &tasks)?;
            file_lineage.extend(scan.file_lineage(&tasks));
            file_groups.push(FileGroup::from(files));
        }
        if file_groups.is_empty() {
            return Ok(Arc::new(EmptyExec::new(target)));
        }

        let mut source_scan = scan.clone();
        source_scan.arrow_schema = Arc::clone(&target);
        let source =
            source_scan.build_merge_parquet_source(session, MERGE_FILE_COLUMN, reader_factory);
        let partitions = file_groups.len();
        // The files are read whole and in order.
        let config = FileScanConfigBuilder::new(object_store_url, source)
            .with_file_groups(file_groups)
            .with_output_partitioning(Some(Partitioning::UnknownPartitioning(partitions)))
            .with_preserve_order(true)
            .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
            .build();
        let data_scan = create_data_scan(session, config, None, vec![], None, false)
            .await?
            .0;
        let with_metadata = Arc::new(IcebergMergeMetadataExec::try_new_partitioned_files(
            data_scan,
            MERGE_FILE_COLUMN.to_string(),
            None,
            file_lineage,
        )?);
        scan.project_scan_schema(with_metadata, &target)
    }
}
