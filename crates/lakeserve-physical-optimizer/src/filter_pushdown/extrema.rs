//! Estimate the work a disjunction of running MIN/MAX bounds can save. Only
//! DataFusion's dynamic filter, built from qualifying rows, ever prunes data.

use std::cmp::{Ordering, Reverse};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, ScalarValue, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::parquet::{
    DeferredParquetRowSelection, ParquetAccessPlan, ParquetRowSelection,
};
use datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use datafusion::execution::cache::condition_cache::{ConditionKey, PART_ROWS};
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_datasource::file_groups::FileGroup;
use lakeserve_common_datafusion::scan::{RowGroupStatistics, ScanPart, Steered, parquet_scan};

use crate::statistics::base_column;

/// Restore the dynamic filter for a scalar aggregate when its scan
/// has enough queued work to repay maintaining all the bounds. By now the
/// result lookup missed and the scan has its final partition count.
pub fn prune_extrema(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    if !config.optimizer.enable_aggregate_dynamic_filter_pushdown
        || !config.execution.enable_file_stream_work_stealing
    {
        return Ok(plan);
    }
    plan.transform_down(|node| {
        let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(node));
        };
        if *aggregate.mode() != AggregateMode::Partial
            || aggregate.aggr_expr().len() < 2
            || !aggregate.dynamic_expressions_produced().is_empty()
            || aggregate.limit_options().is_some()
            || worth_pushing(aggregate, config) != Some(true)
        {
            return Ok(Transformed::no(node));
        }

        // The normal post pass cleared the producer. Rebuild this partial
        // aggregate alone so DataFusion creates and wires a fresh filter
        // only within this branch, leaving sibling scans untouched.
        let producer = AggregateExec::try_new(
            *aggregate.mode(),
            aggregate.group_expr().clone(),
            aggregate.aggr_expr().to_vec(),
            aggregate.filter_expr().to_vec(),
            Arc::clone(aggregate.input()),
            aggregate.input_schema(),
        )?
        .with_keeps_aggregating(aggregate.keeps_aggregating());
        if producer.schema() != node.schema() {
            return Ok(Transformed::no(node));
        }
        let pushed =
            FilterPushdown::new_post_optimization().optimize(Arc::new(producer), config)?;
        Ok(if pushed.dynamic_expressions_produced().is_empty() {
            Transformed::no(node)
        } else {
            Transformed::yes(pushed)
        })
    })
    .data()
}

struct Extremum<'a> {
    column: usize,
    better: Ordering,
    bound: Option<&'a ScalarValue>,
}

impl<'a> Extremum<'a> {
    /// Best and worst possible value for this extremum, in that order.
    fn endpoints(&self, stats: &'a Statistics) -> Option<(&'a ScalarValue, &'a ScalarValue)> {
        let column = stats.column_statistics.get(self.column)?;
        let low = column.min_value.get_value()?;
        let high = column.max_value.get_value()?;
        if low.is_null() || high.is_null() || low.partial_cmp(high)?.is_gt() {
            return None;
        }
        Some(if self.better == Ordering::Greater {
            (high, low)
        } else {
            (low, high)
        })
    }

    /// If an earlier unit contributes even one non-null value, its upper
    /// endpoint bounds the running MIN from above, and conversely for MAX.
    fn may_improve(&mut self, earlier: &'a Statistics, next: &'a Statistics) -> Option<bool> {
        let (_, worst) = self.endpoints(earlier)?;
        let (best, _) = self.endpoints(next)?;
        let bound = match self.bound {
            Some(old) if worst.partial_cmp(old)? != self.better => old,
            _ => worst,
        };
        self.bound = Some(bound);
        Some(best.partial_cmp(bound)? == self.better)
    }
}

/// A computed or compound predicate can pick just a handful of rows (or
/// none) even when every file has promising bounds. Limit this estimate to
/// a direct comparison with a constant on a separate column.
fn comparison(predicate: &dyn PhysicalExpr) -> Option<(usize, Operator)> {
    let cmp = predicate.downcast_ref::<BinaryExpr>()?;
    if !matches!(
        cmp.op(),
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
    ) {
        return None;
    }
    let (column, value) = if cmp.left().is::<Column>() {
        (cmp.left(), cmp.right())
    } else {
        (cmp.right(), cmp.left())
    };
    value.downcast_ref::<Literal>()?;
    Some((column.downcast_ref::<Column>()?.index(), *cmp.op()))
}

/// If the static filter already skips granules there is less work left for
/// the running bounds to save. Sample one row group, without opening a file
/// or walking the cache. No observation is distinct from no skipped rows.
fn observed_skips(
    scan: &FileScanConfig,
    source: &ParquetSource,
    predicate: &Arc<dyn PhysicalExpr>,
    column: usize,
) -> Option<bool> {
    if !source.table_parquet_options().global.condition_cache || !source.adaptive_row_filters() {
        return None;
    }
    let cache = source.parquet_file_reader_factory()?.condition_cache()?;
    if cache.is_empty() {
        return None;
    }
    // The single column/literal case of DataFusion's condition_hashes.
    // A schema adaptation or a change to the reader's key can only lose
    // this hint. Never insert an entry or use it to discard rows here.
    let mut conjunct = DefaultHasher::new();
    predicate.hash(&mut conjunct);
    predicate.to_string().hash(&mut conjunct);
    let schema = scan.file_source.table_schema().file_schema();
    schema.fields().get(column)?.data_type().hash(&mut conjunct);
    let mut fixed = DefaultHasher::new();
    PART_ROWS.hash(&mut fixed);
    [conjunct.finish()].hash(&mut fixed);

    let file = scan.file_groups.iter().flat_map(FileGroup::iter).next()?;
    let entry = cache.get(&ConditionKey::new(&file.object_meta, fixed.finish()))?;
    entry.recorded(0).then(|| entry.skippable(0).is_some())
}

fn worth_pushing(aggregate: &AggregateExec, config: &ConfigOptions) -> Option<bool> {
    if !aggregate.group_expr().is_true_no_grouping()
        || aggregate.filter_expr().iter().any(Option::is_some)
    {
        return None;
    }
    let mut residual_column = None;
    let mut input = aggregate.input();
    while input.is::<FilterExec>() || input.is::<ProjectionExec>() || input.is::<CooperativeExec>()
    {
        if input.fetch().is_some() {
            return None;
        }
        if let Some(filter) = input.downcast_ref::<FilterExec>() {
            let (index, op) = comparison(filter.predicate().as_ref())?;
            if op == Operator::Eq {
                return None;
            }
            let (_, index) = base_column(filter.input(), index)?;
            if residual_column.replace(index).is_some() {
                return None;
            }
        }
        input = *input.children().first()?;
    }
    let (scan, source) = parquet_scan(input)?;
    if !source.table_parquet_options().global.pruning
        || scan.limit.is_some()
        || scan.preserves_file_order()
        || scan.output_partitioning.is_some()
    {
        return None;
    }
    // Splitting may leave fewer groups than the parallelism being planned.
    // Budget one open and a lookahead per reader, as FileStream starts with.
    // If that already covers over half the queue, skip costing it.
    let width = config
        .execution
        .target_partitions
        .max(scan.file_groups.len())
        .max(1);
    let units: usize = scan.file_groups.iter().map(FileGroup::len).sum();
    let ahead = width.saturating_mul(2);
    if units / 2 < ahead {
        return None;
    }
    let scan_column = match scan.file_source.filter() {
        Some(predicate) => {
            let (column, op) = comparison(predicate.as_ref())?;
            // A point inside every file's range can still be absent from
            // every file. For equality, wait for a reader to have actually
            // evaluated the condition without ruling out granules.
            if observed_skips(scan, source, &predicate, column).unwrap_or(op == Operator::Eq) {
                return None;
            }
            Some(column)
        }
        None => None,
    };
    let schema = scan.file_source.table_schema().file_schema();
    let mut extrema = Vec::with_capacity(aggregate.aggr_expr().len());
    for expr in aggregate.aggr_expr() {
        let fun = expr.fun().inner();
        let field = expr.field();
        if !(fun.is::<Min>() || fun.is::<Max>())
            || expr.is_distinct()
            || !expr.order_bys().is_empty()
            || !field.data_type().is_primitive()
            || field.data_type().is_floating()
        {
            return None;
        }
        let index = expr
            .expressions()
            .first()?
            .downcast_ref::<Column>()?
            .index();
        let (_, index) = base_column(aggregate.input(), index)?;
        // As in FileScanConfig::with_preferred_extremum, follow direct
        // projections only. A cast can change the ordering of the bounds.
        let column = match scan.file_source.projection() {
            Some(p) => p
                .as_ref()
                .get(index)?
                .expr
                .downcast_ref::<Column>()?
                .index(),
            None => index,
        };
        // A predicate on an extremum can exclude exactly the ranges that
        // would establish its bound. A residual uses projected scan indices,
        // while a predicate inside the scan uses table indices.
        if schema.fields().get(column)?.data_type() != field.data_type()
            || residual_column == Some(index)
            || scan_column == Some(column)
        {
            return None;
        }
        extrema.push(Extremum {
            column,
            better: if fun.is::<Max>() {
                Ordering::Greater
            } else {
                Ordering::Less
            },
            bound: None,
        });
    }

    // Model the shared scan queue's costliest-first order, borrowing the units
    // instead of cloning files, extensions or statistics.
    let mut files = Vec::with_capacity(units);
    let mut total = 0_u128;
    for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
        // A steered scan can give away the very files that would establish
        // the bounds. A part or a selection may read few of the file's rows.
        if file.extensions.contains::<Steered>()
            || file.extensions.contains::<ScanPart>()
            || file.extensions.contains::<ParquetAccessPlan>()
            || file.extensions.contains::<ParquetRowSelection>()
            || file.extensions.contains::<DeferredParquetRowSelection>()
        {
            return None;
        }
        // Placement gives even a whole file an explicit range. Its statistics
        // travel with it, but the estimates of individual row groups do not.
        // Never charge a partial range for the rows of its entire file.
        let stats = match file.extensions.get::<RowGroupStatistics>() {
            Some(group) => group.0.as_ref(),
            None if file.range() == (0, file.object_meta.size) => file.statistics.as_deref()?,
            None => return None,
        };
        let cost = file.scan_cost();
        total += u128::from(cost);
        files.push((cost, stats));
    }
    files.sort_by_key(|(cost, _)| Reverse(*cost));

    // A bound discovered now cannot save reads already in flight. Advance
    // all bounds even if one already requires the next unit to be read.
    let mut saved = 0_u128;
    let mut rows = 0_u128;
    for ((_, earlier), (cost, next)) in files.iter().zip(&files[ahead..]) {
        let mut read = false;
        for extremum in &mut extrema {
            read |= extremum.may_improve(earlier, next)?;
        }
        if !read {
            saved += u128::from(*cost);
            rows += *next.num_rows.get_value()? as u128;
        }
    }
    // A residual predicate may reject the promising rows. Require a wide
    // margin on projected bytes, and enough batches saved per bound per
    // reader to amortize updating and testing the shared disjunction.
    let batch_size = scan
        .batch_size
        .unwrap_or_else(|| config.execution.batch_size.get())
        .max(1);
    let batches = rows / batch_size as u128 / width as u128;
    Some(saved > 0 && saved >= total.div_ceil(2) && batches >= 4 * extrema.len() as u128)
}
