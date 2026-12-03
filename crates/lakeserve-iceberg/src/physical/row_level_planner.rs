use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::logical_expr::utils::conjunction;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::PhysicalPlanner;
use lakeserve_common_datafusion::logical_expr::ExprWithSource;
use lakeserve_data_source::options::ResolveOptions;
use lakeserve_logical_plan::row_level::{RowLevelWriteNode, rewrite_row_level_target_condition};
use lakeserve_source::datasource::{PhysicalSinkMode, RowLevelCommand, RowLevelWriteMode};

use crate::cache::IcebergMetadataCache;
use crate::lake_source::{
    IcebergLakeSource, catalog_managed_iceberg_from_options, metadata_location_from_options,
    resolve_iceberg_metadata_location, split_iceberg_write_options_and_table_properties,
};
use crate::operations::SnapshotUpdateKind;
use crate::options::r#gen::IcebergWriteOptions;
use crate::physical_plan::action_schema::{CommitMeta, encode_commit_meta};
use crate::physical_plan::commit::validation::{CommitValidation, ConflictFilter};
use crate::physical_plan::merge_row_projection::IcebergMergeRowProjection;
use crate::physical_plan::write_distribution::{plan_write_exchange, project_write_input};
use crate::physical_plan::write_requirements::{WriteCommand, table_write_requirements};
use crate::physical_plan::{
    IcebergCommitExec, IcebergWriterExec, IcebergWriterExecOptions, prepare_iceberg_write_context,
};
use crate::table::Table;

pub(crate) async fn plan_iceberg_row_level_write(
    session: &dyn Session,
    _planner: &dyn PhysicalPlanner,
    node: &RowLevelWriteNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    crate::scoped::reject_storage_option_layers(node.target_options(), "Iceberg row-level writes")?;
    if node.command() == RowLevelCommand::Truncate {
        let table_url =
            IcebergLakeSource::parse_table_url(vec![node.target_location().to_string()]).await?;
        let metadata_location = resolve_iceberg_metadata_location(
            node.target_lakehouse_table(),
            metadata_location_from_options(node.target_options()),
            catalog_managed_iceberg_from_options(node.target_options()),
        )?;
        let table = Table::load_with_metadata_location(
            session.runtime_env().as_ref(),
            IcebergMetadataCache::of(session.config())?.as_ref(),
            table_url.clone(),
            metadata_location,
        )
        .await?;
        return plan_metadata_delete(session, node, &table, &table_url)
            .await?
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "TRUNCATE requires a full-table metadata delete"
                )
            });
    }
    match node.mode() {
        RowLevelWriteMode::MergeOnRead => {
            plan_iceberg_merge_on_read(session, node, physical_inputs).await
        }
        RowLevelWriteMode::CopyOnWrite => {
            plan_iceberg_copy_on_write(session, node, physical_inputs).await
        }
    }
}

async fn plan_iceberg_merge_on_read(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    let [write_plan] = physical_inputs else {
        return plan_err!("Iceberg merge-on-read requires exactly one write-plan input");
    };
    let table_url =
        IcebergLakeSource::parse_table_url(vec![node.target_location().to_string()]).await?;
    let metadata_location = metadata_location_from_options(node.target_options());
    let catalog_managed_table = catalog_managed_iceberg_from_options(node.target_options());
    let metadata_location_for_load = resolve_iceberg_metadata_location(
        node.target_lakehouse_table(),
        metadata_location,
        catalog_managed_table,
    )?;
    let table = Table::load_with_metadata_location(
        session.runtime_env().as_ref(),
        IcebergMetadataCache::of(session.config())?.as_ref(),
        table_url.clone(),
        metadata_location_for_load,
    )
    .await?;
    ensure_current_row_level_mode(&table, node)?;
    if node.command() == RowLevelCommand::Delete
        && let Some(plan) = plan_metadata_delete(session, node, &table, &table_url).await?
    {
        return Ok(plan);
    }
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let writer_options = resolve_row_level_writer_options(session, node)?;

    let table_schema = crate::datasource::type_converter::iceberg_schema_to_arrow(
        table.metadata().current_schema().ok_or_else(|| {
            datafusion_common::plan_datafusion_err!("missing current Iceberg schema")
        })?,
    )?;
    let write_plan = crate::physical_plan::write_distribution::normalize_uuid_input(
        Arc::clone(write_plan),
        &table_schema,
    )?;
    let merge_projection = IcebergMergeRowProjection::try_new(write_plan.schema())?;
    let data_rows_schema = merge_projection.data_schema();
    let mut write_context = prepare_iceberg_write_context(
        &table_url,
        Some(table.metadata()),
        &writer_options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        data_rows_schema.as_ref(),
    )?;
    write_context.operation =
        crate::operation_metrics::IcebergOperation::from_row_level(node.command());
    let mut writer_options = writer_options;
    writer_options.requirements = table_write_requirements(
        WriteCommand::PositionDelta(node.command()),
        &write_context,
        &writer_options,
    )?;
    let writer = IcebergWriterExec::new_merge(
        project_write_input(
            Arc::clone(&write_plan),
            &write_context,
            &writer_options.requirements,
        )?,
        table_url.clone(),
        partition_columns,
        PhysicalSinkMode::Append,
        true,
        writer_options.clone(),
        write_context,
    )?;
    let writer = plan_write_exchange(session, writer).await?;

    Ok(Arc::new(
        IcebergCommitExec::new(
            writer,
            table_url,
            writer_options.lakehouse_table.clone(),
            row_level_snapshot_update_kind(node),
        )
        .with_output(node.output())
        .with_expected_snapshot_id(node.expected_snapshot_id())
        .with_validation(Some(row_level_validation(node, &table)?)),
    ))
}

async fn plan_iceberg_copy_on_write(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    let table_url =
        IcebergLakeSource::parse_table_url(vec![node.target_location().to_string()]).await?;
    let metadata_location = resolve_iceberg_metadata_location(
        node.target_lakehouse_table(),
        metadata_location_from_options(node.target_options()),
        catalog_managed_iceberg_from_options(node.target_options()),
    )?;
    let table = Table::load_with_metadata_location(
        session.runtime_env().as_ref(),
        IcebergMetadataCache::of(session.config())?.as_ref(),
        table_url.clone(),
        metadata_location,
    )
    .await?;
    ensure_current_row_level_mode(&table, node)?;
    let [input] = physical_inputs else {
        return plan_err!("Iceberg copy-on-write requires exactly one write-plan input");
    };
    if node.command() == RowLevelCommand::Delete
        && let Some(plan) = plan_metadata_delete(session, node, &table, &table_url).await?
    {
        return Ok(plan);
    }
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let writer_options = resolve_row_level_writer_options(session, node)?;
    let table_schema = crate::datasource::type_converter::iceberg_schema_to_arrow(
        table.metadata().current_schema().ok_or_else(|| {
            datafusion_common::plan_datafusion_err!("missing current Iceberg schema")
        })?,
    )?;
    let input = crate::physical_plan::write_distribution::normalize_uuid_input(
        Arc::clone(input),
        &table_schema,
    )?;
    let data_schema = IcebergMergeRowProjection::try_new(input.schema())?.data_schema();
    let mut write_context = prepare_iceberg_write_context(
        &table_url,
        Some(table.metadata()),
        &writer_options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        data_schema.as_ref(),
    )?;
    write_context.operation =
        crate::operation_metrics::IcebergOperation::from_row_level(node.command());
    let mut writer_options = writer_options;
    writer_options.requirements = table_write_requirements(
        WriteCommand::CopyOnWrite(node.command()),
        &write_context,
        &writer_options,
    )?;
    let writer = IcebergWriterExec::new_copy_on_write(
        project_write_input(
            Arc::clone(&input),
            &write_context,
            &writer_options.requirements,
        )?,
        table_url.clone(),
        partition_columns,
        writer_options.clone(),
        write_context,
    )?;
    let writer = plan_write_exchange(session, writer).await?;
    Ok(Arc::new(
        IcebergCommitExec::new(
            writer,
            table_url,
            writer_options.lakehouse_table.clone(),
            row_level_snapshot_update_kind(node),
        )
        .with_output(node.output())
        .with_expected_snapshot_id(node.expected_snapshot_id())
        .with_validation(Some(row_level_validation(node, &table)?)),
    ))
}

/// The validation Spark's row-level writes ask Iceberg for: conflicts of the isolation level
/// the table sets for the command, within the rows the command reads.
fn row_level_validation(node: &RowLevelWriteNode, table: &Table) -> Result<CommitValidation> {
    let scan = crate::logical::row_level::target_scan(node.raw_target())?;
    let filter = match conflict_predicate(node, scan.copy_on_write_predicate())? {
        Some(predicate) => ConflictFilter::new(scan.iceberg_schema(), &predicate),
        None => ConflictFilter::always_true(),
    };
    Ok(CommitValidation {
        starting_snapshot_id: node.expected_snapshot_id().flatten(),
        isolation_level: Some(
            crate::logical::row_level::IcebergRowLevelOptions::from(table.metadata())
                .isolation_level(node.command())?,
        ),
        filter,
        removes_matching_files: false,
    })
}

/// The predicate on the target rows that a row-level write reads.
fn conflict_predicate(node: &RowLevelWriteNode, candidates: Option<&Expr>) -> Result<Option<Expr>> {
    if let Some(predicate) = candidates {
        return Ok(Some(predicate.clone()));
    }
    match node.command() {
        RowLevelCommand::Delete | RowLevelCommand::Update => {
            Ok(node.condition().map(|condition| condition.expr.clone()))
        }
        RowLevelCommand::Merge => {
            let Some(options) = node.merge_options() else {
                return Ok(None);
            };
            if !options.not_matched_by_source_clauses.is_empty() {
                return Ok(None);
            }
            let Some(predicate) = conjunction(options.target_only_predicates.clone()) else {
                return Ok(None);
            };
            Ok(rewrite_row_level_target_condition(
                Some(ExprWithSource::new(predicate, None)),
                &options.resolved_target_schema,
                node.raw_target().schema(),
                &options.resolved_target_field_names,
            )?
            .map(|condition| condition.expr))
        }
        RowLevelCommand::Truncate => Ok(None),
    }
}

fn row_level_snapshot_update_kind(node: &RowLevelWriteNode) -> SnapshotUpdateKind {
    // Insert-only MERGE appends even when no source rows are inserted.
    if node.merge_options().is_some_and(|options| {
        options.matched_clauses.is_empty() && options.not_matched_by_source_clauses.is_empty()
    }) {
        SnapshotUpdateKind::FastAppend
    } else {
        match node.mode() {
            RowLevelWriteMode::MergeOnRead => SnapshotUpdateKind::RowDelta,
            RowLevelWriteMode::CopyOnWrite => SnapshotUpdateKind::RowLevelRewrite,
        }
    }
}

async fn plan_metadata_delete(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    table: &Table,
    table_url: &url::Url,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let predicate = node
        .condition()
        .map(|condition| condition.expr.clone())
        .unwrap_or_else(|| datafusion_expr::lit(true));
    let schema = node.raw_target().schema();
    let context = SimplifyContextBuilder::default()
        .with_schema(Arc::clone(schema))
        .with_config_options(Arc::new(session.config_options().clone()))
        .with_query_execution_start_time(session.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
    let simplified = simplifier.simplify(simplifier.coerce(predicate.clone(), schema)?)?;
    let skip_empty_commit = matches!(
        simplified,
        Expr::Literal(
            ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null,
            _
        )
    );
    let scan = crate::logical::row_level::target_scan(node.raw_target())?;
    let paths = if skip_empty_commit {
        Vec::new()
    } else {
        let Some(paths) = scan.metadata_delete_paths(session, &predicate).await? else {
            return Ok(None);
        };
        paths
    };
    // `DeleteFiles` by a row filter: a commit after concurrent ones removes the files the
    // filter selects then.
    let filter = ConflictFilter::new(scan.iceberg_schema(), &predicate);
    let writer_options = resolve_row_level_writer_options(session, node)?;
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(table)?;
    let schema = table.metadata().current_schema().ok_or_else(|| {
        datafusion_common::plan_datafusion_err!("Iceberg table metadata is missing current schema")
    })?;
    let schema = crate::datasource::type_converter::iceberg_schema_to_arrow(schema)?;
    let write_context = prepare_iceberg_write_context(
        table_url,
        Some(table.metadata()),
        &writer_options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        &schema,
    )?;
    let batch = encode_commit_meta(CommitMeta {
        table_uri: table_url.to_string(),
        removed_data_file_paths: paths,
        // Only a provably false or NULL predicate skips the commit, not an
        // ordinary metadata DELETE whose original predicate prunes all files.
        skip_empty_commit,
        requirements: write_context.requirements,
        table_properties: writer_options.table_properties.clone(),
        lakehouse_table: writer_options.lakehouse_table.clone(),
        ..Default::default()
    })?;
    let input = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
    Ok(Some(Arc::new(
        IcebergCommitExec::new(
            input,
            table_url.clone(),
            writer_options.lakehouse_table,
            if node.command() == RowLevelCommand::Truncate {
                SnapshotUpdateKind::Truncate
            } else {
                SnapshotUpdateKind::RowLevelRewrite
            },
        )
        .with_output(node.output())
        .with_expected_snapshot_id(node.expected_snapshot_id())
        .with_validation(Some(CommitValidation {
            starting_snapshot_id: node.expected_snapshot_id().flatten(),
            isolation_level: None,
            filter,
            removes_matching_files: true,
        })),
    )))
}

fn ensure_current_row_level_mode(table: &Table, node: &RowLevelWriteNode) -> Result<()> {
    let mode = crate::logical::row_level::IcebergRowLevelOptions::from(table.metadata())
        .mode(node.command())?;
    if mode != node.mode() {
        return plan_err!(
            "Iceberg row-level write mode changed after planning; retry the operation"
        );
    }
    Ok(())
}

fn resolve_row_level_writer_options(
    session: &dyn Session,
    node: &RowLevelWriteNode,
) -> Result<IcebergWriterExecOptions> {
    let (clean_options, table_properties) =
        split_iceberg_write_options_and_table_properties(node.target_options().to_vec())?;
    let variant_presence =
        IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
    let iceberg_options = IcebergWriteOptions::resolve(session, clean_options)?;
    let mut writer_options = IcebergWriterExecOptions::from(iceberg_options);
    writer_options.apply_variant_shredding_option_presence(variant_presence);
    writer_options.table_properties = table_properties;
    writer_options.lakehouse_table = node.target_lakehouse_table().cloned();
    writer_options.evolve_schema = node.with_schema_evolution();
    Ok(writer_options)
}
