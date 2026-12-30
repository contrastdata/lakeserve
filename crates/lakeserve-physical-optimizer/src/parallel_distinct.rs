//! Spread large exact counts over (group, value) pairs. A distinct accumulator
//! sends all the values of a hot group to one task. The ordinary hash aggregate
//! can split their merge across tasks, then count the surviving non-null values.
//! The other aggregates of few groups are computed beside the pairs, from a scan
//! of their own; those of many groups travel with the pairs.
//! A listing scan first has its Parquet statistics here, after logical planning.
//! Run before distribution enforcement so both aggregates get their exchanges.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, NullEquality, Result};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::{Count, count_udaf};
use datafusion::functions_aggregate::sum::{Sum, sum_udaf};
use datafusion::logical_expr::{AggregateUDF, Operator};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, Literal, cast, is_not_null, lit,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::execution_plan::renewed_plan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::options::AutoDistinctRewrite;
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, parquet_scan};
use lakeserve_common_datafusion::session::parallelism::session_topology;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_function::aggregate::avg::SparkAvg;

use crate::statistics::column_groups::{table_column, table_index};

#[derive(Debug)]
/// Choose a parallel distinct merge for local Parquet scans in automatic mode.
pub struct ParallelDistinct {
    scope: Arc<AutoDistinctRewrite>,
    query_memory: Option<u64>,
}

impl ParallelDistinct {
    pub fn for_session(config: &SessionConfig) -> Option<Self> {
        let scope = config.get_extension::<AutoDistinctRewrite>()?;
        let topology = session_topology(config)?;
        (topology.deployment() == Deployment::SingleProcess).then_some(Self {
            scope,
            query_memory: topology.here.query_memory,
        })
    }
}

impl PhysicalOptimizerRule for ParallelDistinct {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The planning state turns the option off under load and on small pools.
        if !self.scope.is_automatic()
            || self.scope.deployment != Deployment::SingleProcess
            || !config.optimizer.enable_single_distinct_to_group_by
            || !config.execution.fused_aggregation
            || config.execution.target_partitions < 2
        {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            if let Some(last) = node.downcast_ref::<AggregateExec>()
                && let Some(rewritten) = rewrite(last, config, self.query_memory)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })
        .data()
    }

    fn name(&self) -> &str {
        "ParallelDistinct"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn aggregate(
    input: Arc<dyn ExecutionPlan>,
    groups: PhysicalGroupBy,
    exprs: Vec<Arc<AggregateFunctionExpr>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let filters = vec![None; exprs.len()];
    let partial = AggregateExec::try_new(
        AggregateMode::Partial,
        groups.clone(),
        exprs.clone(),
        filters.clone(),
        input,
        Arc::clone(&schema),
    )?;
    Ok(Arc::new(AggregateExec::try_new(
        AggregateMode::FinalPartitioned,
        groups.as_final(),
        exprs,
        filters,
        Arc::new(partial),
        schema,
    )?))
}

fn column(schema: &Schema, index: usize) -> PhysicalExprRef {
    Arc::new(Column::new(schema.field(index).name(), index))
}

fn rewrite(
    last: &AggregateExec,
    config: &ConfigOptions,
    query_memory: Option<u64>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if *last.mode() != AggregateMode::FinalPartitioned
        || last.limit_options().is_some()
        || !last.aggr_expr().iter().any(|a| a.is_distinct())
    {
        return Ok(None);
    }
    let Some(partial) = last.input().downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    let groups = partial.group_expr();
    if *partial.mode() != AggregateMode::Partial
        || !groups.is_single()
        || &groups.as_final() != last.group_expr()
        || partial.aggr_expr() != last.aggr_expr()
        || partial
            .filter_expr()
            .iter()
            .chain(last.filter_expr())
            .any(Option::is_some)
        || partial.limit_options().is_some()
    {
        return Ok(None);
    }
    let input = partial.input();
    let projection = input.downcast_ref::<ProjectionExec>();
    let scan = projection.map_or(input, ProjectionExec::input);
    let Some((files, _)) = parquet_scan(scan) else {
        return Ok(None);
    };
    if files.object_store_url != ObjectStoreUrl::local_filesystem()
        || files.limit.is_some()
        || files.output_partitioning.is_some()
        || scan.output_ordering().is_some()
        || files.preserves_file_order()
        || projection.is_some_and(|p| p.expr().iter().any(|e| !e.expr.is::<Column>()))
    {
        return Ok(None);
    }
    let stats = StatisticsContext::new().compute(input.as_ref(), &StatisticsArgs::new())?;
    // A filter keeps at most the rows the footers count, which bound every
    // exactness check below. Statistics may already have scaled them down.
    let rows = match stats.num_rows {
        Precision::Exact(rows) => rows,
        _ if files.file_source.filter().is_some() => match footer_rows(files) {
            Some(rows) => rows,
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    let domain = |col: &Column| {
        let stat = stats.column_statistics.get(col.index())?;
        stat.distinct_count.get_value().copied().or_else(|| {
            stat.max_value
                .get_value()?
                .distance(stat.min_value.get_value()?)
                .map(|d| d.saturating_add(1))
        })
    };
    let schema = input.schema();
    let Some(keys) = groups
        .expr()
        .iter()
        .map(|(key, _)| key.downcast_ref::<Column>())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    if keys.is_empty() {
        return Ok(None);
    }
    let mut distinct = partial.aggr_expr().iter().filter(|a| a.is_distinct());
    let Some(count) = distinct.next() else {
        return Ok(None);
    };
    let args = count.expressions();
    let [value] = args.as_slice() else {
        return Ok(None);
    };
    let Some(col) = value.downcast_ref::<Column>() else {
        return Ok(None);
    };
    let width = match value.data_type(&schema)? {
        DataType::Int32 | DataType::UInt32 => 4,
        DataType::Int64 | DataType::UInt64 => 8,
        _ => return Ok(None),
    };
    let mixed = partial.aggr_expr().len() > 1;
    if distinct.next().is_some()
        || !count.fun().inner().is::<Count>()
        || domain(col).is_none_or(|n| n < MIN_DOMAIN)
        || rows < if mixed { MIN_MIXED_ROWS } else { MIN_ROWS }
    {
        return Ok(None);
    }

    let scan_index = |column: &Column| match projection {
        Some(p) => Some(
            p.expr()
                .get(column.index())?
                .expr
                .downcast_ref::<Column>()?
                .index(),
        ),
        None => Some(column.index()),
    };
    let bytes = |column: &Column| encoded_size(files, scan_index(column)?);
    // A wide min/max range alone also admits a handful of widely spaced IDs.
    // Keep their small accumulators when the values compress by more than 4x.
    // These are cost hints only. Neither the encoding nor the estimated domains
    // are used to compute any aggregate result.
    if bytes(col).is_none_or(|size| u128::from(size) * 4 < rows as u128 * width) {
        return Ok(None);
    }
    // Evidence of a concentrated grouping key: fewer encoded bits per row
    // than it takes to name a partition. Compression cannot store the keys
    // in fewer bits than their entropy, so such keys leave most partitions
    // of an exchange on them without values to merge.
    let key_bytes = keys
        .iter()
        .try_fold(0u128, |sum, key| Some(sum + u128::from(bytes(key)?)));
    let concentrated = key_bytes.is_some_and(|size| {
        size * 8 < rows as u128 * u128::from(config.execution.target_partitions.ilog2())
    });
    // Keys that encode in at most a word a row, as the value does. A long
    // string key with many values made pairs that lost time; keys of a few
    // dozen bytes, such as search phrases, still gained.
    let narrow = key_bytes.is_some_and(|size| size <= rows as u128 * WORD_BYTES);
    // The fused path packs one fixed-width key and the value into two words.
    // Other keys make wider pairs, which cost more to group.
    let small_integer_key = match keys.as_slice() {
        [group] => {
            schema.field(group.index()).data_type().is_integer()
                && domain(group).is_some_and(|n| n <= rows / MIN_ROWS_PER_GROUP)
        }
        _ => false,
    };
    // Carrying companion states or processing validity bits on the pair
    // keys can cost more than the merge saves for balanced groups. Those
    // cases need a concentrated key too.
    // A filter keeps no nulls of a column whose files hold none, though it
    // leaves the count inexact.
    let unfiltered_null_free = |column: &Column| {
        files.file_source.filter().is_some()
            && scan_index(column)
                .and_then(|index| table_index(files, index))
                .is_some_and(|index| {
                    files.file_groups.iter().all(|group| {
                        group.statistics().is_some_and(|statistics| {
                            statistics
                                .column_statistics
                                .get(index)
                                .is_some_and(|c| c.null_count == Precision::Exact(0))
                        })
                    })
                })
    };
    // Beside few groups, the other aggregates cost less over a scan of their own, with a state
    // for each group, than as states of each of the many pairs. A scan that filters is not
    // repeated: it may cost more than the pairs do.
    let apart = mixed && small_integer_key && files.file_source.filter().is_none();
    let null_free = keys.iter().chain([&col]).all(|key| {
        stats.column_statistics[key.index()].null_count == Precision::Exact(0)
            || unfiltered_null_free(key)
    });
    let carries = mixed && !apart;
    if !concentrated && (!(small_integer_key || narrow) || carries || !null_free) {
        return Ok(None);
    }
    if apart {
        return count_apart(last, partial, Arc::clone(value), rows, query_memory);
    }
    combine(last, partial, Arc::clone(value), rows, query_memory)
}

// The extra hash aggregation needs large inputs and many values per group
// to pay for itself, especially when it carries other aggregates.
const MIN_ROWS: usize = 1 << 23;
const MIN_MIXED_ROWS: usize = 2 * MIN_ROWS;
const MIN_ROWS_PER_GROUP: usize = 64;
const MIN_DOMAIN: usize = 1 << 20;
/// The encoded bytes a row of narrow grouping keys takes at most: a word.
const WORD_BYTES: u128 = 8;

/// The rows the scan's footers count, before any filter.
fn footer_rows(files: &FileScanConfig) -> Option<usize> {
    files
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .try_fold(0usize, |rows, file| {
            let meta = file.extensions.get::<ParquetScanMetadata>()?;
            meta.row_groups.iter().try_fold(rows, |sum, group| {
                sum.checked_add(usize::try_from(group.num_rows).ok()?)
            })
        })
}

fn encoded_size(files: &FileScanConfig, index: usize) -> Option<u64> {
    let name = table_column(files, index)?;
    files
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .try_fold(0u64, |bytes, file| {
            let meta = file.extensions.get::<ParquetScanMetadata>()?;
            let i = meta.columns.iter().position(|column| *column == name)?;
            meta.row_groups.iter().try_fold(bytes, |sum, group| {
                sum.checked_add(*group.column_sizes.get(i)?)
            })
        })
}

// Even a different order of addition must be exact. Use the full source
// type range, including its most negative value, and the exact scan row
// count. The absolute sum bounds every partial sum in either plan.
fn exact_sum(arg: &PhysicalExprRef, schema: &Schema, rows: usize, limit: u128) -> Result<bool> {
    let Some(cast) = arg.downcast_ref::<CastExpr>() else {
        return Ok(false);
    };
    let col = cast.expr();
    if !col.is::<Column>() {
        return Ok(false);
    }
    let magnitude = match col.data_type(schema)? {
        DataType::Int8 => 128,
        DataType::UInt8 => 255,
        DataType::Int16 => 32768,
        DataType::UInt16 => 65535,
        DataType::Int32 => 1_u128 << 31,
        DataType::UInt32 => u32::MAX.into(),
        _ => return Ok(false),
    };
    Ok(magnitude * rows as u128 <= limit)
}

fn add(
    exprs: &mut Vec<Arc<AggregateFunctionExpr>>,
    input: &Arc<dyn ExecutionPlan>,
    fun: Arc<AggregateUDF>,
    arg: PhysicalExprRef,
) -> Result<usize> {
    let index = exprs.len();
    let name = format!("__combine_{index}");
    exprs.push(Arc::new(
        AggregateExprBuilder::new(fun, vec![arg])
            .schema(input.schema())
            .alias(name)
            .build()?,
    ));
    Ok(index)
}

/// The bytes that a partition of the aggregates beside a distinct count buffers of its groups
/// while the pairs are counted.
const BUFFERED_GROUPS: usize = 1 << 20;

/// `input` with only the columns of `exprs`, and each of `exprs` over it.
fn narrowed(
    input: &Arc<dyn ExecutionPlan>,
    exprs: Vec<PhysicalExprRef>,
) -> Result<(Arc<dyn ExecutionPlan>, Vec<PhysicalExprRef>)> {
    let used: BTreeSet<usize> = exprs
        .iter()
        .flat_map(collect_columns)
        .map(|column| column.index())
        .collect();
    let schema = input.schema();
    let columns = used
        .iter()
        .map(|&i| ProjectionExpr::new(column(&schema, i), schema.field(i).name().clone()));
    let input = Arc::new(ProjectionExec::try_new(columns, Arc::clone(input))?);
    let exprs = exprs
        .into_iter()
        .map(|expr| {
            expr.transform(|node| {
                Ok(match node.downcast_ref::<Column>() {
                    Some(column) => {
                        let index = used.range(..column.index()).count();
                        Transformed::yes(Arc::new(Column::new(column.name(), index)) as _)
                    }
                    None => Transformed::no(node),
                })
            })
            .data()
        })
        .collect::<Result<_>>()?;
    Ok((input, exprs))
}

/// `last` as the join of two aggregations, each over a scan of its own: one counts the distinct
/// `value`s from their pairs with the groups, as in [`combine`], and one computes the other
/// aggregates. Each has one row for each group.
fn count_apart(
    last: &AggregateExec,
    partial: &AggregateExec,
    value: PhysicalExprRef,
    rows: usize,
    query_memory: Option<u64>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let groups = partial.group_expr().expr();
    let n = groups.len();
    // As in `combine`, but the pairs hold no states.
    let pair_bytes = (n + 1) * size_of::<u64>();
    if query_memory.is_some_and(|limit| rows.saturating_mul(pair_bytes) as u64 > limit) {
        return Ok(None);
    }
    let named = |exprs: &[PhysicalExprRef]| -> Vec<_> {
        let names = groups.iter().map(|(_, name)| name.clone());
        exprs.iter().cloned().zip(names).collect()
    };
    let keys = || groups.iter().map(|(key, _)| Arc::clone(key));

    let (input, mut exprs) = narrowed(partial.input(), keys().chain([value]).collect())?;
    let mut pair = named(&exprs);
    pair.extend(
        exprs
            .pop()
            .map(|value| (value, "__distinct_key".to_string())),
    );
    let pairs = aggregate(input, PhysicalGroupBy::new_single(pair), vec![])?;
    let mut count = vec![];
    add(&mut count, &pairs, count_udaf(), column(&pairs.schema(), n))?;
    let counted = aggregate(pairs, partial.group_expr().as_final(), count)?;

    let others: Vec<_> = partial
        .aggr_expr()
        .iter()
        .filter(|expr| !expr.is_distinct())
        .collect();
    if others.iter().any(|expr| !expr.order_bys().is_empty()) {
        return Ok(None);
    }
    let args = others.iter().map(|expr| expr.expressions());
    let used = keys().chain(args.flatten()).collect();
    // Two copies of a scan that share its metrics would each report the rows of both, and as they
    // read other columns, each would replace what the other keeps to open its files.
    let variant = std::env::var("LS_APART").unwrap_or_default();
    let own = if variant.contains("shared") {
        Arc::clone(partial.input())
    } else {
        renewed_plan(partial.input())?.unwrap_or_else(|| Arc::clone(partial.input()))
    };
    let (input, exprs) = narrowed(&own, used)?;
    let (keys, mut args) = exprs.split_at(n);
    let mut aggregates = vec![];
    for expr in others {
        let (own, rest) = args.split_at(expr.expressions().len());
        args = rest;
        let Some(expr) = expr.with_new_expressions(own.to_vec(), vec![]) else {
            return Ok(None);
        };
        aggregates.push(Arc::new(expr));
    }
    let rest = aggregate(input, PhysicalGroupBy::new_single(named(keys)), aggregates)?;
    // Both sides start at once.
    let rest: Arc<dyn ExecutionPlan> = if variant.contains("nobuf") {
        rest
    } else {
        Arc::new(BufferExec::new(rest, BUFFERED_GROUPS))
    };

    let on = (0..n)
        .map(|i| (column(&counted.schema(), i), column(&rest.schema(), i)))
        .collect();
    // Both sides have every group. Joining for each of `rest` rather than for those of both keeps
    // the join from filtering a scan by the groups of the other, which are all of its groups.
    let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
        counted,
        rest,
        on,
        None,
        &JoinType::Right,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNull,
        false,
    )?);
    let schema = join.schema();
    let out = last.schema();
    // The join has the groups and the count, then the groups again and the other aggregates.
    let count = column(&schema, n);
    let mut projected: Vec<_> = (0..n)
        .map(|i| ProjectionExpr::new(column(&schema, n + 1 + i), out.field(i).name().clone()))
        .collect();
    let mut next = 2 * n + 1;
    for expr in partial.aggr_expr() {
        let result = if expr.is_distinct() {
            counted_or_zero(Arc::clone(&count))?
        } else {
            next += 1;
            column(&schema, next - 1)
        };
        projected.push(ProjectionExpr::new(result, expr.name().to_owned()));
    }
    let projected = ProjectionExec::try_new(projected, join)?;
    if projected.schema() != out {
        return Ok(None);
    }
    Ok(Some(Arc::new(projected)))
}

/// `count`, which every group has though its field is nullable. This is a native expression: a
/// scalar UDF under a top-k would make automatic parallelism keep the full exchange width.
fn counted_or_zero(count: PhysicalExprRef) -> Result<PhysicalExprRef> {
    Ok(Arc::new(CaseExpr::try_new(
        None,
        vec![(is_not_null(Arc::clone(&count))?, count)],
        Some(lit(0i64)),
    )?))
}

fn combine(
    last: &AggregateExec,
    partial: &AggregateExec,
    value: PhysicalExprRef,
    rows: usize,
    query_memory: Option<u64>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let input = partial.input();
    let schema = input.schema();
    let mut keys = partial.group_expr().expr().to_vec();
    let n = keys.len();
    keys.push((value, "__distinct_key".to_string()));
    let mut inner = vec![];
    // Each result is made from one pair column, except AVG which needs two.
    // Keep the null pair for the other aggregates. COUNT(value) drops it only
    // from the distinct count, including when every value in the group is null.
    let mut positions = vec![];
    for expr in partial.aggr_expr() {
        let args = expr.expressions();
        let [arg] = args.as_slice() else {
            return Ok(None);
        };
        if !expr.order_bys().is_empty() {
            return Ok(None);
        }
        let fun = expr.fun().inner();
        if expr.is_distinct() {
            positions.push(n);
            continue;
        }
        positions.push(n + 1 + inner.len());
        if fun.is::<Count>() && (arg.is::<Column>() || arg.is::<Literal>())
            || fun.is::<Sum>()
                && arg.data_type(&schema)? == DataType::Int64
                && exact_sum(arg, &schema, rows, i64::MAX as u128)?
        {
            inner.push(Arc::clone(expr));
        } else if (fun.is::<SparkAvg>() || fun.is::<Avg>())
            && arg.data_type(&schema)? == DataType::Float64
            && exact_sum(arg, &schema, rows, 1 << 53)?
        {
            add(&mut inner, input, sum_udaf(), Arc::clone(arg))?;
            add(&mut inner, input, count_udaf(), Arc::clone(arg))?;
        } else {
            return Ok(None);
        }
    }

    // Budget one word per key and per state for every input row. The number
    // of pairs is unknown. This cost guard supplements the per-partition
    // minimum, and the aggregate still reserves memory and can spill.
    let bytes_per_row = (keys.len() + inner.len()) * size_of::<u64>();
    if query_memory.is_some_and(|limit| rows.saturating_mul(bytes_per_row) as u64 > limit) {
        return Ok(None);
    }
    let pairs = aggregate(Arc::clone(input), PhysicalGroupBy::new_single(keys), inner)?;
    let mut outer = vec![];
    let mut outputs = vec![];
    for (expr, index) in partial.aggr_expr().iter().zip(positions) {
        let fun = if expr.is_distinct() {
            count_udaf()
        } else {
            sum_udaf()
        };
        outputs.push(n + add(&mut outer, &pairs, fun, column(&pairs.schema(), index))?);
        if expr.fun().inner().is::<Avg>() || expr.fun().inner().is::<SparkAvg>() {
            add(
                &mut outer,
                &pairs,
                sum_udaf(),
                column(&pairs.schema(), index + 1),
            )?;
        }
    }
    let merged = aggregate(pairs, partial.group_expr().as_final(), outer)?;
    let schema = merged.schema();
    let out = last.schema();
    let mut projected: Vec<_> = (0..n)
        .map(|i| ProjectionExpr::new(column(&schema, i), out.field(i).name().clone()))
        .collect();
    for (expr, index) in partial.aggr_expr().iter().zip(outputs) {
        let mut result = column(&schema, index);
        if !expr.is_distinct() && expr.fun().inner().is::<Count>() {
            // A sum of counts.
            result = counted_or_zero(result)?;
        } else if expr.fun().inner().is::<Avg>() || expr.fun().inner().is::<SparkAvg>() {
            let count = column(&schema, index + 1);
            let valid = Arc::new(BinaryExpr::new(Arc::clone(&count), Operator::Gt, lit(0i64)));
            let mean = Arc::new(BinaryExpr::new(
                result,
                Operator::Divide,
                cast(count, &schema, DataType::Float64)?,
            ));
            result = Arc::new(CaseExpr::try_new(None, vec![(valid, mean)], None)?);
        }
        projected.push(ProjectionExpr::new(result, expr.name().to_owned()));
    }
    let projected = ProjectionExec::try_new(projected, merged)?;
    if projected.schema() != out {
        return Ok(None);
    }
    Ok(Some(Arc::new(projected)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int16Array, Int32Array, Int64Array};
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{ScalarValue, Statistics, assert_batches_sorted_eq, internal_err};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::{
        FileGroup, FileScanConfigBuilder, FileSource, ParquetSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::metrics::MetricBuilder;
    use lakeserve_common_datafusion::scan::ParquetRowGroup;
    use lakeserve_function::aggregate::avg::spark_avg_udaf;

    use super::*;

    fn grouped(input: Arc<dyn ExecutionPlan>, mixed: bool) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let groups = PhysicalGroupBy::new_single(vec![(column(&schema, 0), "g".into())]);
        let mut exprs = vec![];
        let mut append = |name: &str, fun, arg, distinct| -> Result<()> {
            exprs.push(Arc::new(
                AggregateExprBuilder::new(fun, vec![arg])
                    .schema(Arc::clone(&schema))
                    .alias(name)
                    .with_distinct(distinct)
                    .build()?,
            ));
            Ok(())
        };
        if mixed {
            append("rows", count_udaf(), lit(1i64), false)?;
            append(
                "mean",
                spark_avg_udaf(),
                cast(column(&schema, 2), &schema, DataType::Float64)?,
                false,
            )?;
        }
        append("ids", count_udaf(), column(&schema, 1), true)?;
        if mixed {
            append(
                "total",
                sum_udaf(),
                cast(column(&schema, 2), &schema, DataType::Int64)?,
                false,
            )?;
            append("present", count_udaf(), column(&schema, 2), false)?;
        }
        aggregate(input, groups, exprs)
    }

    fn config() -> ConfigOptions {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        config.execution.fused_aggregation = true;
        config.optimizer.enable_single_distinct_to_group_by = true;
        config
    }

    #[tokio::test]
    async fn null_values_leave_the_group_and_all_its_other_rows() -> Result<()> {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "g",
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(1),
                    None,
                    Some(2),
                ])) as _,
            ),
            (
                "id",
                Arc::new(Int64Array::from(vec![
                    Some(7),
                    Some(7),
                    None,
                    Some(7),
                    None,
                ])) as _,
            ),
            (
                "x",
                Arc::new(Int16Array::from(vec![
                    Some(-1),
                    None,
                    Some(6),
                    Some(1),
                    None,
                ])) as _,
            ),
        ])?;
        let source = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch.clone()]],
            batch.schema(),
            None,
        )?;
        let plan = grouped(source, true)?;
        let last = plan.downcast_ref::<AggregateExec>().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("expected final aggregate")
        })?;
        let partial = last
            .input()
            .downcast_ref::<AggregateExec>()
            .ok_or_else(|| {
                datafusion::common::internal_datafusion_err!("expected partial aggregate")
            })?;
        type Rewrite = fn(
            &AggregateExec,
            &AggregateExec,
            PhysicalExprRef,
            usize,
            Option<u64>,
        ) -> Result<Option<Arc<dyn ExecutionPlan>>>;
        for rewrite in [combine as Rewrite, count_apart as Rewrite] {
            let result =
                rewrite(last, partial, column(&batch.schema(), 1), 10, None)?.ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!("expected mixed rewrite")
                })?;
            assert_eq!(result.schema(), plan.schema());
            let result = EnsureRequirements::new().optimize(result, &config())?;
            let rows = collect(result, Arc::new(TaskContext::default())).await?;
            assert_batches_sorted_eq!(
                [
                    "+---+------+------+-----+-------+---------+",
                    "| g | rows | mean | ids | total | present |",
                    "+---+------+------+-----+-------+---------+",
                    "|   | 2    | 1.0  | 1   | 2     | 2       |",
                    "| 1 | 6    | 2.5  | 1   | 10    | 4       |",
                    "| 2 | 2    |      | 0   |       | 0       |",
                    "+---+------+------+-----+-------+---------+",
                ],
                &rows
            );
        }
        Ok(())
    }

    fn scan(
        rows: Precision<usize>,
        bytes: u64,
        key_bytes: u64,
        mixed: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        scan_with_nulls(rows, bytes, key_bytes, mixed, [Precision::Exact(0); 2])
    }

    fn scan_with_nulls(
        rows: Precision<usize>,
        bytes: u64,
        key_bytes: u64,
        mixed: bool,
        nulls: [Precision<usize>; 2],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("group", DataType::Int32, true),
            Field::new("x", DataType::Int16, true),
        ]));
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = rows;
        for (column, count) in stats.column_statistics.iter_mut().zip(nulls) {
            column.null_count = count;
        }
        stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::from(i64::MIN));
        stats.column_statistics[0].max_value = Precision::Exact(ScalarValue::from(i64::MAX));
        stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::from(0i32));
        stats.column_statistics[1].max_value = Precision::Exact(ScalarValue::from(99i32));
        let file = PartitionedFile::new("part.parquet", bytes + key_bytes + 10000).with_extension(
            ParquetScanMetadata {
                row_groups: vec![ParquetRowGroup {
                    offset: 0,
                    compressed_size: bytes + key_bytes + 10000,
                    num_rows: rows.get_value().copied().unwrap_or(0) as u64,
                    column_sizes: vec![bytes, key_bytes, 10000],
                }],
                pages: None,
                columns: vec!["id".to_owned(), "group".to_owned(), "x".to_owned()].into(),
            },
        );
        let input = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_statistics(stats)
            .with_file_groups(vec![FileGroup::new(vec![file])])
            .build(),
        );
        grouped(
            Arc::new(ProjectionExec::try_new(
                [
                    ProjectionExpr::new(column(&schema, 1), "k"),
                    ProjectionExpr::new(column(&schema, 0), "v"),
                    ProjectionExpr::new(column(&schema, 2), "x"),
                ],
                input,
            )?),
            mixed,
        )
    }

    #[test]
    fn keeps_session_choices_and_the_local_load_guard() -> Result<()> {
        let scope = Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess));
        let rule = ParallelDistinct {
            scope: Arc::clone(&scope),
            query_memory: None,
        };
        let plan = scan(Precision::Exact(8 << 20), 24 << 20, 1 << 20, false)?;
        let changed = |config: &ConfigOptions| -> Result<bool> {
            let new = rule.optimize(Arc::clone(&plan), config)?;
            assert_eq!(new.schema(), plan.schema());
            Ok(!Arc::ptr_eq(&plan, &new))
        };
        assert!(changed(&config())?);
        scope.record_set(true);
        assert!(!changed(&config())?);
        scope.record_set(false);
        assert!(changed(&config())?);
        let mut disabled = config();
        disabled.optimizer.enable_single_distinct_to_group_by = false;
        assert!(!changed(&disabled)?);
        let mut serial = config();
        serial.execution.target_partitions = 1;
        assert!(!changed(&serial)?);
        let cluster = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::Mesh)),
            query_memory: None,
        };
        assert!(Arc::ptr_eq(
            &plan,
            &cluster.optimize(Arc::clone(&plan), &config())?
        ));
        Ok(())
    }

    #[test]
    fn uses_projected_column_sizes_and_exact_rows_to_price_the_exchange() -> Result<()> {
        let mut rule = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)),
            query_memory: None,
        };
        let rows = Precision::Exact(32 << 20);
        let large = scan(rows, 96 << 20, 1 << 20, true)?;
        let plan = rule.optimize(Arc::clone(&large), &config())?;
        assert!(!Arc::ptr_eq(&large, &plan));
        assert_eq!(large.schema(), plan.schema());
        for original in [
            scan(Precision::Inexact(32 << 20), 96 << 20, 1 << 20, false)?,
            scan(Precision::Exact(1 << 20), 4 << 20, 1 << 20, false)?,
            scan(rows, 1 << 20, 1 << 20, false)?,
        ] {
            let optimized = rule.optimize(Arc::clone(&original), &config())?;
            assert!(Arc::ptr_eq(&original, &optimized));
        }
        rule.query_memory = Some(1 << 28);
        assert!(Arc::ptr_eq(
            &large,
            &rule.optimize(Arc::clone(&large), &config())?
        ));
        Ok(())
    }

    #[test]
    fn aggregates_beside_a_count_of_few_groups_have_a_scan_of_their_own() -> Result<()> {
        let rule = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)),
            query_memory: None,
        };
        // Whether or not the grouping key is concentrated.
        for key_bytes in [1 << 20, 32 << 20] {
            let input = scan(Precision::Exact(32 << 20), 96 << 20, key_bytes, true)?;
            let plan = rule.optimize(Arc::clone(&input), &config())?;
            assert_eq!(plan.schema(), input.schema());
            let mut joins = vec![];
            let mut scanned = vec![];
            let mut metrics = vec![];
            plan.apply(|node| {
                if let Some((_, parquet)) = node
                    .downcast_ref::<DataSourceExec>()
                    .and_then(|scan| scan.downcast_to_file_source::<ParquetSource>())
                {
                    metrics.push(parquet.metrics().clone());
                }
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    joins.push((*join.join_type(), join.right().is::<BufferExec>()));
                }
                // The columns that each side takes of the scan.
                if let Some(projection) = node.downcast_ref::<ProjectionExec>()
                    && projection.input().is::<ProjectionExec>()
                {
                    let names = projection.expr().iter().map(|expr| expr.alias.clone());
                    scanned.push(names.collect::<Vec<_>>());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(joins, [(JoinType::Right, true)]);
            assert_eq!(scanned, [["k", "v"], ["k", "x"]]);
            // Neither scan counts the rows of the other.
            let [one, other] = metrics.as_slice() else {
                return internal_err!("{} scans", metrics.len());
            };
            MetricBuilder::new(one).global_counter("rows").add(1);
            assert!(one.clone_inner().sum_by_name("rows").is_some());
            assert!(other.clone_inner().sum_by_name("rows").is_none());
        }
        Ok(())
    }

    #[test]
    fn nullable_pairs_need_a_concentrated_grouping_key() -> Result<()> {
        let rule = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)),
            query_memory: None,
        };
        let rows = Precision::Exact(32 << 20);
        let zero = Precision::Exact(0);
        let some = Precision::Exact(1 << 20);
        for nulls in [[zero, some], [some, zero], [Precision::Absent, zero]] {
            for (key_bytes, rewrite) in [(32 << 20, false), (1 << 20, true)] {
                let input = scan_with_nulls(rows, 96 << 20, key_bytes, false, nulls)?;
                let plan = rule.optimize(Arc::clone(&input), &config())?;
                assert_eq!(!Arc::ptr_eq(&input, &plan), rewrite);
            }
        }
        Ok(())
    }

    /// A count of distinct `id` grouped by `keys`, each a type and its encoded
    /// bytes, over 32 Mi rows of one file, optionally filtered.
    fn keyed(keys: &[(DataType, u64)], filtered: bool) -> Result<Arc<dyn ExecutionPlan>> {
        keyed_with(keys, filtered, true)
    }

    /// With `group_statistics`, the file group keeps the footers' exact null
    /// counts, which a filter leaves inexact on the scan.
    fn keyed_with(
        keys: &[(DataType, u64)],
        filtered: bool,
        group_statistics: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let rows = 32usize << 20;
        let mut fields = vec![Field::new("id", DataType::Int64, false)];
        for (i, (data_type, _)) in keys.iter().enumerate() {
            fields.push(Field::new(format!("k{i}"), data_type.clone(), false));
        }
        let schema = Arc::new(Schema::new(fields));
        let mut stats = Statistics::new_unknown(&schema);
        // A filter leaves an estimate below the rows the footers count.
        stats.num_rows = if filtered {
            Precision::Inexact(rows / 5)
        } else {
            Precision::Exact(rows)
        };
        for column in &mut stats.column_statistics {
            column.null_count = Precision::Exact(0);
        }
        stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::from(i64::MIN));
        stats.column_statistics[0].max_value = Precision::Exact(ScalarValue::from(i64::MAX));
        let mut group = FileGroup::new(vec![]);
        if group_statistics {
            let mut unfiltered = stats.clone();
            unfiltered.num_rows = Precision::Exact(rows);
            group = group.with_statistics(Arc::new(unfiltered));
        }
        if filtered {
            for column in &mut stats.column_statistics {
                column.null_count = Precision::Inexact(0);
            }
        }
        let sizes: Vec<u64> = [96 << 20]
            .into_iter()
            .chain(keys.iter().map(|k| k.1))
            .collect();
        let total = sizes.iter().sum();
        let file =
            PartitionedFile::new("part.parquet", total).with_extension(ParquetScanMetadata {
                row_groups: vec![ParquetRowGroup {
                    offset: 0,
                    compressed_size: total,
                    num_rows: rows as u64,
                    column_sizes: sizes,
                }],
                pages: None,
                columns: schema.fields().iter().map(|f| f.name().clone()).collect(),
            });
        let mut source = ParquetSource::new(Arc::clone(&schema));
        if filtered {
            source = source.with_predicate(is_not_null(column(&schema, 1))?);
        }
        let input = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_statistics(stats)
                .with_file_groups(vec![{
                    group.push(file);
                    group
                }])
                .build(),
        );
        let groups = PhysicalGroupBy::new_single(
            (1..=keys.len())
                .map(|i| (column(&schema, i), format!("g{i}")))
                .collect(),
        );
        let count = AggregateExprBuilder::new(count_udaf(), vec![column(&schema, 0)])
            .schema(Arc::clone(&schema))
            .alias("ids")
            .with_distinct(true)
            .build()?;
        aggregate(input, groups, vec![Arc::new(count)])
    }

    #[test]
    fn filtered_scans_and_other_keys_need_their_footers_and_narrow_keys() -> Result<()> {
        let rule = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)),
            query_memory: None,
        };
        let changed = |plan: Arc<dyn ExecutionPlan>| -> Result<bool> {
            let new = rule.optimize(Arc::clone(&plan), &config())?;
            assert_eq!(new.schema(), plan.schema());
            Ok(!Arc::ptr_eq(&plan, &new))
        };
        // Four partitions take two bits to name: 32 Mi rows below 8 MiB of keys.
        let concentrated = 1 << 20;
        // A word a row is 256 MiB.
        let narrow = 16 << 20;
        let wide = 512 << 20;
        let string = DataType::Utf8View;
        for filtered in [false, true] {
            for (bytes, rewrites) in [(concentrated, true), (narrow, true), (wide, false)] {
                let single = keyed(&[(string.clone(), bytes)], filtered)?;
                assert_eq!(changed(single)?, rewrites);
                let pair = [(DataType::Int16, concentrated), (string.clone(), bytes)];
                assert_eq!(changed(keyed(&pair, filtered)?)?, rewrites);
            }
        }
        // An integer key without a known domain also needs narrow keys.
        assert!(changed(keyed(&[(DataType::Int32, narrow)], true)?)?);
        assert!(!changed(keyed(&[(DataType::Int32, wide)], true)?)?);
        // Without the footers' null counts, a filtered narrow key may carry nulls.
        assert!(!changed(keyed_with(&[(string, narrow)], true, false)?)?);
        Ok(())
    }

    #[test]
    fn restoring_counts_under_a_top_k_keeps_the_local_exchange_budget() -> Result<()> {
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::sorts::sort::SortExec;

        use crate::parallelism::scan_target;

        let rule = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)),
            query_memory: None,
        };
        let mut config = config();
        config.execution.target_partitions = 192;
        let input = scan(Precision::Exact(32 << 20), 96 << 20, 1 << 20, true)?;
        let order =
            LexOrdering::new([PhysicalSortExpr::new_default(column(&input.schema(), 1))])
                .ok_or_else(|| datafusion::common::internal_datafusion_err!("missing ordering"))?;
        let top: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(order, input).with_fetch(Some(10)));
        let plan = rule.optimize(Arc::clone(&top), &config)?;
        assert!(!Arc::ptr_eq(&plan, &top));
        assert_eq!(scan_target(&plan, &config, false), Some(64));
        Ok(())
    }

    #[test]
    fn changing_the_addition_order_must_be_exact() -> Result<()> {
        let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
        let sum = cast(column(&schema, 0), &schema, DataType::Int64)?;
        let avg = cast(column(&schema, 0), &schema, DataType::Float64)?;
        assert!(exact_sum(&avg, &schema, 1 << 22, 1 << 53)?);
        assert!(!exact_sum(&avg, &schema, (1 << 22) + 1, 1 << 53)?);
        assert!(exact_sum(
            &sum,
            &schema,
            u32::MAX as usize,
            i64::MAX as u128
        )?);
        assert!(!exact_sum(&sum, &schema, 1 << 32, i64::MAX as u128)?);
        assert!(!exact_sum(&lit(1.0), &schema, 1, 1 << 53)?);
        Ok(())
    }
}
