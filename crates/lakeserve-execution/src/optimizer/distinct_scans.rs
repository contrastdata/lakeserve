//! Scans whose duplicate rows nothing above them counts, which may read the dictionaries of a
//! column in place of its rows.
//!
//! An aggregation whose aggregates ignore duplicates, as `SELECT DISTINCT url` or a
//! `COUNT(DISTINCT url)` planned as one is, needs each value of its input once. Where its input is
//! a Parquet scan of one column, seen through operators that take each row on its own, this rule
//! says so to the scan (`ParquetSource::with_distinct_values`). The scan then reads a row group
//! whose data pages all refer to the column's dictionary as the values of the dictionary: it
//! reads and decodes none of the data pages, and the aggregation hashes each value of the row
//! group once instead of once per row.
//!
//! A scan with a filter, a limit or an order of its own reads its rows, as does one that reads
//! several columns. Runs after the rules that estimate rows, since the marked scan may return
//! fewer than its statistics count.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use lakeserve_common_datafusion::input_file::is_volatile;
use lakeserve_common_datafusion::scan::parquet_scan;

use super::duplicate_insensitive::ignores_duplicates;
use crate::options::LakeserveOptions;

/// The rewrite described in the module documentation.
#[derive(Debug, Default)]
pub struct DistinctScans;

impl PhysicalOptimizerRule for DistinctScans {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !LakeserveOptions::of(config)?.optimizer.distinct_scans {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            if !ignores_duplicates(aggregate) {
                return Ok(Transformed::no(node));
            }
            Ok(match marked(aggregate.input())? {
                Some(input) => Transformed::yes(node.replace_children(vec![input], recompute())?),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "DistinctScans"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan` with its scans of one column marked, whose duplicate rows nothing above counts; `None`
/// if it has none.
fn marked(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if plan.is::<DataSourceExec>() {
        return Ok(marked_scan(plan));
    }
    if !takes_rows_alone(plan.as_ref()) {
        return Ok(None);
    }
    let mut changed = false;
    let children = plan
        .children()
        .into_iter()
        .map(|child| {
            let marked = marked(child)?;
            changed |= marked.is_some();
            Ok(marked.unwrap_or_else(|| Arc::clone(child)))
        })
        .collect::<Result<Vec<_>>>()?;
    match changed {
        true => Arc::clone(plan)
            .replace_children(children, recompute())
            .map(Some),
        false => Ok(None),
    }
}

/// Whether the distinct rows that `plan` returns follow from the distinct rows of its inputs.
fn takes_rows_alone(plan: &dyn ExecutionPlan) -> bool {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return !projection.expr().iter().any(|expr| is_volatile(&expr.expr));
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        return filter.fetch().is_none() && !is_volatile(filter.predicate());
    }
    if let Some(exchange) = plan.downcast_ref::<RepartitionExec>() {
        return !exchange.preserve_order()
            && match exchange.partitioning() {
                Partitioning::Hash(keys, _) => !keys.iter().any(is_volatile),
                Partitioning::RoundRobinBatch(_) => true,
                _ => false,
            };
    }
    plan.fetch().is_none() && (plan.is::<CoalescePartitionsExec>() || plan.is::<UnionExec>())
}

/// `plan` marked, if it is a Parquet scan that reads every row of one column of its files.
fn marked_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = parquet_scan(plan)?;
    let table = source.table_schema();
    if source.distinct_values()
        || source.filter().is_some()
        || config.limit.is_some()
        || config.preserve_order
        || !config.output_ordering.is_empty()
        || !table.virtual_columns().is_empty()
    {
        return None;
    }
    // The values of partition columns are the same in every row of a file.
    let of_file = table.file_schema().fields().len();
    let mut read = None;
    for projected in source.projection()?.iter() {
        if is_volatile(&projected.expr) {
            return None;
        }
        for column in collect_columns(&projected.expr) {
            if column.index() < of_file && *read.get_or_insert(column.index()) != column.index() {
                return None;
            }
        }
    }
    read?;
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source.clone().with_distinct_values(true)))
        .build();
    Some(DataSourceExec::from_data_source(config))
}

fn recompute() -> ReplaceChildrenOptions {
    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute)
}
