//! The physical plan of `rewrite_data_files`: the scan of its file groups under the table's
//! writer, and the commit that replaces the files the scan read.

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use lakeserve_data_source::options::ResolveOptions;
use lakeserve_physical_plan::repartition::ExplicitRepartitionExec;
use lakeserve_source::datasource::PhysicalSinkMode;

use crate::cache::IcebergMetadataCache;
use crate::lake_source::{IcebergLakeSource, split_iceberg_write_options_and_table_properties};
use crate::operations::SnapshotUpdateKind;
use crate::options::r#gen::IcebergWriteOptions;
use crate::physical_plan::commit::validation::{CommitValidation, ConflictFilter};
use crate::physical_plan::write_distribution::project_write_input;
use crate::physical_plan::write_requirements::{
    WriteCommand, WriteDistribution, partition_value_column, table_write_requirements,
};
use crate::physical_plan::{
    IcebergCommitExec, IcebergWriteContext, IcebergWriterExec, IcebergWriterExecOptions,
    prepare_iceberg_write_context,
};
use crate::procedure::RewriteDataFilesNode;
use crate::spec::{FormatVersion, SortOrder, Transform};
use crate::table::Table;
use crate::table::metadata_loader::metadata_location_to_object_path_string;

pub(crate) async fn plan_rewrite_data_files(
    session: &dyn Session,
    node: &RewriteDataFilesNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let write = node.write();
    let table_url = IcebergLakeSource::parse_table_url(vec![write.path.clone()]).await?;
    let table = Table::load_with_metadata_location(
        session.runtime_env().as_ref(),
        IcebergMetadataCache::of(session.config())?.as_ref(),
        table_url.clone(),
        Some(metadata_location_to_object_path_string(
            &write.metadata_location,
        )?),
    )
    .await?;
    let metadata = table.metadata();
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let (clean_options, table_properties) =
        split_iceberg_write_options_and_table_properties(write.options.clone())?;
    let variant_presence =
        IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
    let mut options =
        IcebergWriterExecOptions::from(IcebergWriteOptions::resolve(session, clean_options)?);
    options.apply_variant_shredding_option_presence(variant_presence);
    options.table_properties = table_properties;
    options.lakehouse_table = write.lakehouse_table.clone();
    options.target_file_size_bytes = Some(write.target_file_size);
    options.rewrite_lineage = metadata.format_version == FormatVersion::V3;
    options.max_rows = Some(
        node.groups()
            .iter()
            .flatten()
            .map(|task| task.data_file.record_count)
            .sum(),
    );

    let scan = node.scan();
    let input = scan.scan_rewrite(session, node.groups().to_vec()).await?;
    let mut write_context = prepare_iceberg_write_context(
        &table_url,
        Some(metadata),
        &options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        scan.schema().as_ref(),
    )?;
    options.requirements = match &write.sort_order {
        Some(order) => {
            // An order the table does not have still sorts the rows; the files then name no
            // sort order.
            let mut layout = write_context.clone();
            layout.sort_order = SortOrder {
                order_id: if order.order_id == 0 {
                    i64::MAX
                } else {
                    order.order_id
                },
                fields: order.fields.clone(),
            };
            write_context.sort_order = if order.order_id == 0 {
                SortOrder::unsorted_order()
            } else {
                order.clone()
            };
            table_write_requirements(WriteCommand::Insert, &layout, &options)?
        }
        None => table_write_requirements(WriteCommand::Insert, &write_context, &options)?,
    };
    // Each writer writes the groups its partition of the scan reads.
    options.requirements.distribution = WriteDistribution::Unspecified;
    let input = project_write_input(input, &write_context, &options.requirements)?;
    let input = on_writers(input, node.groups().len(), &write_context)?;
    let writer = IcebergWriterExec::new(
        input,
        table_url.clone(),
        partition_columns,
        PhysicalSinkMode::Append,
        true,
        options,
        write_context,
    )?;
    Ok(Arc::new(
        IcebergCommitExec::new(
            Arc::new(writer),
            table_url,
            write.lakehouse_table.clone(),
            SnapshotUpdateKind::RewriteDataFiles,
        )
        .with_snapshot_id(write.snapshot_id)
        .with_expected_snapshot_id(Some(Some(write.starting_snapshot_id)))
        .with_validation(Some(CommitValidation {
            starting_snapshot_id: Some(write.starting_snapshot_id),
            isolation_level: None,
            filter: ConflictFilter::always_true(),
            removes_matching_files: false,
        }))
        .with_removed_data_file_paths(write.removed_data_file_paths.clone())
        .with_remove_dangling_deletes(write.remove_dangling_deletes),
    ))
}

/// `input`, the scan of the file groups with the partition values of its rows, on `writers`
/// writers. The optimizer may spread the rows of a scan partition over every core, as it does to
/// compute a partition transform such as `days(at)`, and each core would then write a file of
/// every table partition it saw: the small files of a partition would be written again rather
/// than merged. So the rows of each table partition are sent to one writer, and the rows of an
/// unpartitioned table are gathered back onto the writers.
fn on_writers(
    input: Arc<dyn ExecutionPlan>,
    writers: usize,
    context: &IcebergWriteContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let writers = writers.max(1);
    let schema = input.schema();
    let values = context
        .writer_partition_spec
        .iter()
        .flat_map(|spec| spec.fields())
        .enumerate()
        .filter(|(_, field)| field.transform != Transform::Void)
        .map(|(index, _)| {
            let column = Column::new_with_schema(&partition_value_column(index), &schema)?;
            Ok(Arc::new(column) as Arc<dyn PhysicalExpr>)
        })
        .collect::<Result<Vec<_>>>()?;
    let partitioning = if writers > 1 && !values.is_empty() {
        Partitioning::Hash(values, writers)
    } else {
        Partitioning::UnknownPartitioning(writers)
    };
    Ok(Arc::new(ExplicitRepartitionExec::new(input, partitioning)))
}
