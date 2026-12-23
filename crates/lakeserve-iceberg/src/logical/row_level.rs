use std::sync::Arc;

use datafusion::functions_aggregate::min_max::max_udaf;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchemaRef, NullEquality, Result, plan_err};
use datafusion_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion_expr::{
    Expr, JoinType, LogicalPlan, LogicalPlanBuilder, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition, col, lit,
};
use lakeserve_logical_plan::row_level::row_level_expr_contains_subquery;
use lakeserve_source::datasource::{
    MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN,
    RowLevelCommand, RowLevelOperationType, RowLevelWriteMode,
};

use crate::datasource::scan::IcebergScan;
use crate::logical::IcebergTableSource;
use crate::physical_plan::commit::validation::IsolationLevel;
use crate::spec::TableMetadata;

#[derive(Clone, Debug, Default)]
pub(crate) struct IcebergRowLevelOptions {
    properties: std::collections::HashMap<String, String>,
}

impl From<&TableMetadata> for IcebergRowLevelOptions {
    fn from(metadata: &TableMetadata) -> Self {
        Self {
            properties: metadata.properties.clone(),
        }
    }
}

impl IcebergRowLevelOptions {
    /// The isolation level of a row-level command; serializable unless the table sets one.
    pub(crate) fn isolation_level(&self, command: RowLevelCommand) -> Result<IsolationLevel> {
        let property = match command {
            RowLevelCommand::Truncate | RowLevelCommand::Delete => "write.delete.isolation-level",
            RowLevelCommand::Update => "write.update.isolation-level",
            RowLevelCommand::Merge => "write.merge.isolation-level",
        };
        match self.properties.get(property) {
            Some(value) => IsolationLevel::parse(value),
            None => Ok(IsolationLevel::Serializable),
        }
    }

    pub(crate) fn mode(&self, command: RowLevelCommand) -> Result<RowLevelWriteMode> {
        crate::properties::validate_write_properties(&self.properties)?;
        self.isolation_level(command)?;
        let property = match command {
            RowLevelCommand::Truncate | RowLevelCommand::Delete => "write.delete.mode",
            RowLevelCommand::Update => "write.update.mode",
            RowLevelCommand::Merge => "write.merge.mode",
        };
        let value = self
            .properties
            .get(property)
            .map(String::as_str)
            .unwrap_or("copy-on-write");
        if value.eq_ignore_ascii_case("copy-on-write") {
            Ok(RowLevelWriteMode::CopyOnWrite)
        } else if value.eq_ignore_ascii_case("merge-on-read") {
            Ok(RowLevelWriteMode::MergeOnRead)
        } else {
            plan_err!(
                "Unknown Iceberg row-level operation mode for `{property}`: {value}; expected `copy-on-write` or `merge-on-read`"
            )
        }
    }
}

pub(crate) fn validate_row_level_columns(
    input_schema: &DFSchemaRef,
    resolved_names: &[String],
    case_sensitive: bool,
) -> Result<()> {
    for column in [
        crate::row_lineage::ROW_ID_COLUMN,
        crate::row_lineage::LAST_UPDATED_SEQUENCE_COLUMN,
        MERGE_FILE_COLUMN,
        MERGE_ROW_INDEX_COLUMN,
        MERGE_SOURCE_METRIC_COLUMN,
        crate::row_level_metadata::MERGE_FILE_METADATA_COLUMN,
        crate::row_level_metadata::MERGE_PARTITION_SPEC_ID_COLUMN,
    ] {
        lakeserve_logical_plan::row_level::validate_row_level_internal_columns(
            input_schema,
            resolved_names,
            column,
            None,
            case_sensitive,
        )?;
    }
    Ok(())
}

pub(crate) fn target_write_state(
    plan: &LogicalPlan,
    command: RowLevelCommand,
) -> Result<(RowLevelWriteMode, Option<i64>)> {
    let read_scan = target_scan(plan)?;
    Ok((
        read_scan.row_level_options.mode(command)?,
        read_scan
            .current_snapshot()
            .map(|snapshot| snapshot.snapshot_id()),
    ))
}

pub(crate) fn target_scan(plan: &LogicalPlan) -> Result<Arc<IcebergScan>> {
    let mut read_scan = None;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(source) = scan.source.downcast_ref::<IcebergTableSource>()
        {
            read_scan = Some(Arc::clone(source.scan()));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    read_scan.ok_or_else(|| {
        datafusion_common::plan_datafusion_err!("Missing Iceberg row-level target scan")
    })
}

pub(crate) fn select_copy_on_write_candidates(
    plan: LogicalPlan,
    predicate: Expr,
) -> Result<LogicalPlan> {
    plan.transform_up(|plan| {
        if let LogicalPlan::TableScan(mut scan) = plan {
            if let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() {
                let read_scan = source
                    .scan()
                    .as_ref()
                    .clone()
                    .select_copy_on_write_candidates(predicate.clone());
                scan.source = Arc::new(IcebergTableSource::new(Arc::new(read_scan)));
                return Ok(Transformed::yes(LogicalPlan::TableScan(scan)));
            }
            return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
        }
        Ok(Transformed::no(plan))
    })
    .map(|transformed| transformed.data)
}

/// Retain every row of a touched file, including delete intents, and new inserts.
pub(crate) fn select_copy_on_write_rows(plan: LogicalPlan) -> Result<LogicalPlan> {
    if reads_target_rows_only(&plan)? {
        join_touched_files(plan)
    } else {
        mark_touched_files(plan)
    }
}

/// Whether `plan` only computes expressions over the target's rows, the same ones each time, so
/// that reading it a second time for a few of its columns costs little.
fn reads_target_rows_only(plan: &LogicalPlan) -> Result<bool> {
    let mut target_only = true;
    plan.apply(|node| {
        target_only &= matches!(
            node,
            LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::TableScan(_)
        );
        node.apply_expressions(|expr| {
            target_only &= !expr.is_volatile() && !row_level_expr_contains_subquery(expr)?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(if target_only {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(target_only)
}

/// Finds the touched files from the changed rows alone, which reads only the columns that tell
/// them, and then the rows of those files. Unlike with [`mark_touched_files`], the rows are not
/// sorted and stay in the order of their file.
fn join_touched_files(plan: LogicalPlan) -> Result<LogicalPlan> {
    const TOUCHED_FILES: &str = "__touched_files";
    let touched = LogicalPlanBuilder::from(plan.clone())
        .filter(col(OPERATION_COLUMN).not_eq(lit(RowLevelOperationType::Copy.as_i32())))?
        .project([col(MERGE_FILE_COLUMN)])?
        .distinct()?
        .alias(TOUCHED_FILES)?
        .build()?;
    // Inserted rows have a null file path, which both sides then have.
    LogicalPlanBuilder::from(plan)
        .join_detailed(
            touched,
            JoinType::LeftSemi,
            (
                vec![Column::from_name(MERGE_FILE_COLUMN)],
                vec![Column::new(Some(TOUCHED_FILES), MERGE_FILE_COLUMN)],
            ),
            None,
            NullEquality::NullEqualsNull,
        )?
        .build()
}

/// Marks the rows of touched files in one pass over `plan`. Changed rows sort before copies, so a
/// running maximum selects whole files without buffering every row in the execution partition.
fn mark_touched_files(plan: LogicalPlan) -> Result<LogicalPlan> {
    let columns = plan
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    let touched = Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(max_udaf()),
        params: WindowFunctionParams {
            args: vec![col(OPERATION_COLUMN)],
            partition_by: vec![col(MERGE_FILE_COLUMN)],
            order_by: vec![col(OPERATION_COLUMN).sort(false, false)],
            window_frame: WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(datafusion_common::ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            ),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }));
    // All target intents other than Copy change a row. Metric/no-op rows are
    // absent from Iceberg's expansion; insert rows have a null file path.
    let window = LogicalPlanBuilder::from(plan)
        .window(vec![touched])?
        .build()?;
    let touched_column = window.schema().columns().pop().ok_or_else(|| {
        datafusion_common::internal_datafusion_err!("Missing Iceberg touched-file window column")
    })?;
    LogicalPlanBuilder::from(window)
        .filter(Expr::Column(touched_column).not_eq(lit(RowLevelOperationType::Copy.as_i32())))?
        .project(columns)?
        .build()
}

pub(crate) fn write_effects(
    plan: LogicalPlan,
) -> lakeserve_logical_plan::row_level::RowLevelEffectPlans {
    lakeserve_logical_plan::row_level::RowLevelEffectPlans::new(
        Some(Arc::new(plan)),
        None,
        None,
        None,
    )
}

pub(crate) fn lineage_columns(plan: &LogicalPlan) -> Result<&'static [&'static str]> {
    Ok(if target_scan(plan)?.has_row_lineage() {
        &crate::row_lineage::LINEAGE_COLUMNS
    } else {
        &[]
    })
}
