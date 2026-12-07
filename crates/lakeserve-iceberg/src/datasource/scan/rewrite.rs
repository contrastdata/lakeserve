//! The scan that `rewrite_data_files` reads its file groups with: each group's rows, with the
//! deletes of the snapshot applied and, in format version 3, their row lineage.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::union::UnionExec;
use lakeserve_physical_plan::coalesce::CoalesceExec;
use lakeserve_source::datasource::MERGE_FILE_COLUMN;

use super::planning::IcebergFileScanTask;
use super::snapshot_files::SnapshotFiles;
use super::statistics::StatisticsColumns;
use super::{IcebergScan, iceberg_schema_evolution_adapter};
use crate::datasource::partition_defaults::create_data_scan;
use crate::datasource::position_deletes::{PositionDeleteReader, PositionDeletes};
use crate::io::StoreContext;
use crate::physical_plan::{IcebergDeleteApplyExec, IcebergMergeMetadataExec};
use crate::row_level_metadata::RowLevelFileMetadata;
use crate::row_lineage::RowLineage;
use crate::spec::ManifestList;
use crate::spec::delete_index::PositionDeleteFile;
use crate::utils::{get_object_store_from_session, parse_table_uri};

impl IcebergScan {
    /// The data files of the snapshot that may hold rows matching `filters`, by their
    /// partitions and metrics, each with the delete files that apply to it.
    pub(crate) async fn rewrite_candidates(
        &self,
        session: &dyn Session,
        filters: &[Expr],
    ) -> Result<Vec<IcebergFileScanTask>> {
        Ok(self.plan_files(session, filters, None).await?.tasks)
    }

    /// The manifest list of the scan's snapshot, from the cache that planning its files fills.
    pub(crate) async fn manifest_list(
        &self,
        session: &dyn Session,
    ) -> Result<Option<Arc<ManifestList>>> {
        let Some(snapshot) = self.snapshot.as_ref() else {
            return Ok(None);
        };
        let table_url = parse_table_uri(&self.table_uri)?;
        let store = get_object_store_from_session(session, &table_url)?;
        let cache = self.metadata_cache(session)?;
        let store_ctx = StoreContext::new(store, &table_url)?
            .with_metadata_cache(Some(Arc::clone(&cache)))
            .with_manifest_schemas(Arc::clone(&self.schema_history));
        let files = SnapshotFiles::load(
            &cache,
            &table_url,
            &store_ctx,
            snapshot.manifest_list(),
            self.format_version,
        )
        .await?;
        Ok(Some(Arc::clone(files.manifest_list())))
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
    /// after another, their position deletes applied as they are opened. A file with equality
    /// deletes is read on its own, as in every scan, which applies its deletes to the whole
    /// file read in order: the partition of its group reads such files one after another.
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
        let deletes = PositionDeleteReader::try_new(
            session.runtime_env().as_ref(),
            session.config(),
            &scan.table_uri,
        )?;
        let lineage = |task: &IcebergFileScanTask| RowLineage {
            first_row_id: task.data_file.first_row_id,
            data_sequence_number: task.data_sequence_number,
        };

        // The scan of file groups, a partition for each, whose files are read whole and in order.
        let scan_groups = async |file_groups: Vec<FileGroup>,
                                 file_lineage: HashMap<String, RowLineage>|
               -> Result<Arc<dyn ExecutionPlan>> {
            let mut source_scan = scan.clone();
            source_scan.arrow_schema = Arc::clone(&target);
            let source = source_scan.build_merge_parquet_source(
                session,
                MERGE_FILE_COLUMN,
                Arc::clone(&reader_factory),
            );
            let partitions = file_groups.len();
            let config = FileScanConfigBuilder::new(object_store_url.clone(), source)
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
        };

        let mut file_groups = vec![];
        let mut file_lineage = HashMap::new();
        let mut branches: Vec<Arc<dyn ExecutionPlan>> = vec![];
        for group in groups {
            let (with_equality, plain): (Vec<_>, Vec<_>) = group
                .into_iter()
                .partition(|task| !task.deletes.equality.is_empty());
            // What the writer of this group reads besides a partition of the scan of groups.
            let mut own: Vec<Arc<dyn ExecutionPlan>> = vec![];
            if !plain.is_empty() {
                let mut group_lineage = HashMap::new();
                let mut files = scan.create_merge_partitioned_files(
                    &store_ctx,
                    plain
                        .iter()
                        .map(|task| Arc::clone(&task.data_file))
                        .collect(),
                )?;
                for (file, task) in files.iter_mut().zip(&plain) {
                    if scan.has_row_lineage() {
                        group_lineage.insert(task.data_file.file_path.clone(), lineage(task));
                    }
                    if task.deletes.positional.is_empty() {
                        continue;
                    }
                    let delete_files = task
                        .deletes
                        .positional
                        .iter()
                        .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                        .collect::<Result<Vec<_>>>()?;
                    file.statistics = None;
                    file.extensions.insert(
                        PositionDeletes::new(
                            deletes.clone(),
                            task.data_file.file_path.clone(),
                            delete_files,
                        )
                        .into_extension(),
                    );
                }
                if with_equality.is_empty() {
                    file_groups.push(FileGroup::from(files));
                    file_lineage.extend(group_lineage);
                } else {
                    own.push(scan_groups(vec![FileGroup::from(files)], group_lineage).await?);
                }
            }
            for task in with_equality {
                let mut delete_scan = scan.equality_scan(&task.deletes.equality)?;
                let row_lineage = scan.has_row_lineage().then(|| lineage(&task));
                if row_lineage.is_some() {
                    delete_scan.arrow_schema = Arc::new(crate::row_lineage::append_lineage_fields(
                        &delete_scan.arrow_schema,
                    )?);
                }
                let file = &task.data_file;
                let files = delete_scan.create_partitioned_files(
                    &store_ctx,
                    vec![Arc::clone(file)],
                    &StatisticsColumns::All,
                )?;
                let source =
                    delete_scan.build_parquet_source(session, false, Arc::clone(&reader_factory));
                let config = FileScanConfigBuilder::new(object_store_url.clone(), source)
                    .with_file_groups(vec![FileGroup::from(files)])
                    // Position deletes need the file's rows in order, at their positions.
                    .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)))
                    .with_preserve_order(true)
                    .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                    .build();
                let data_scan = create_data_scan(session, config, None, vec![], None, false)
                    .await?
                    .0;
                let with_metadata = Arc::new(IcebergMergeMetadataExec::try_new(
                    data_scan,
                    file.file_path.clone(),
                    file.partition_spec_id,
                    RowLevelFileMetadata::encode(file, None, &[])?,
                    scan.file_column_name.clone(),
                    None,
                    row_lineage,
                )?);
                let apply: Arc<dyn ExecutionPlan> = Arc::new(IcebergDeleteApplyExec::new(
                    with_metadata,
                    file.file_path.clone(),
                    task.deletes.positional.clone(),
                    task.deletes.equality.clone(),
                    scan.table_uri.clone(),
                    delete_scan.schema.clone(),
                ));
                own.push(scan.project_scan_schema(apply, &target)?);
            }
            match own.len() {
                0 => {}
                1 => branches.extend(own),
                _ => branches.push(Arc::new(CoalesceExec::new(UnionExec::try_new(own)?, 1))),
            }
        }

        if !file_groups.is_empty() {
            branches.insert(0, scan_groups(file_groups, file_lineage).await?);
        }
        match branches.len() {
            0 => Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                target,
            ))),
            1 => Ok(branches.swap_remove(0)),
            _ => UnionExec::try_new(branches),
        }
    }
}
