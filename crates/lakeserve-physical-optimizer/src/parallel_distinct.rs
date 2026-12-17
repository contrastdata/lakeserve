//! Spread large exact counts over (group, value) pairs. A distinct accumulator
//! sends all the values of a hot group to one task. The ordinary hash aggregate
//! can split their merge across tasks, then count the surviving non-null values.
//! A listing scan first has its Parquet statistics here, after logical planning.
//! Run before distribution enforcement so both aggregates get their exchanges.

use std::sync::Arc;

use datafusion::arrow::array::MAX_INLINE_VIEW_LEN;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, Statistics};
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
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::options::AutoDistinctRewrite;
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, parquet_scan};
use lakeserve_common_datafusion::session::parallelism::session_topology;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_function::aggregate::avg::SparkAvg;

use crate::statistics::column_groups::table_column;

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
    let filtered = files.file_source.filter().is_some();
    let mixed = partial.aggr_expr().len() > 1;
    if filtered && (mixed || groups.expr().is_empty() || groups.expr().len() > 2) {
        return Ok(None);
    }
    let stats = StatisticsContext::new().compute(input.as_ref(), &StatisticsArgs::new())?;
    // The filter estimate cannot bound arithmetic in a companion aggregate.
    // For a lone count the pre-filter row count is only a cost hint.
    let rows = if filtered {
        let Some(rows) = files.statistics().num_rows.get_value().copied() else {
            return Ok(None);
        };
        rows
    } else if let Precision::Exact(rows) = stats.num_rows {
        rows
    } else {
        return Ok(None);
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
    let minimum = if mixed || filtered {
        2 * MIN_ROWS
    } else {
        MIN_ROWS
    };
    if distinct.next().is_some()
        || !count.fun().inner().is::<Count>()
        || domain(col).is_none_or(|n| n < MIN_DOMAIN)
        || rows < minimum
    {
        return Ok(None);
    }

    let bytes = |column: &Column| {
        let index = match projection {
            Some(p) => p
                .expr()
                .get(column.index())?
                .expr
                .downcast_ref::<Column>()?
                .index(),
            None => column.index(),
        };
        encoded_size(files, index)
    };
    if filtered {
        if !compact_groups(groups, &schema, &stats, rows, &bytes)? {
            return Ok(None);
        }
    } else {
        // The fused path packs fixed-width keys into at most two words.
        let [(key, _)] = groups.expr() else {
            return Ok(None);
        };
        let Some(group) = key.downcast_ref::<Column>() else {
            return Ok(None);
        };
        if !key.data_type(&schema)?.is_integer()
            || domain(group).is_none_or(|n| n > rows / MIN_ROWS_PER_GROUP)
        {
            return Ok(None);
        }
        // Carrying companion states or processing validity bits on the pair
        // keys can cost more than the merge saves for balanced groups. In those
        // cases require evidence of a concentrated grouping key: fewer encoded
        // bits per row than it takes to name a partition.
        let null_free = [group, col]
            .iter()
            .all(|key| stats.column_statistics[key.index()].null_count == Precision::Exact(0));
        if (mixed || !null_free)
            && bytes(group).is_none_or(|size| {
                u128::from(size) * 8
                    >= rows as u128 * u128::from(config.execution.target_partitions.ilog2())
            })
        {
            return Ok(None);
        }
    }
    // A wide min/max range alone also admits a handful of widely spaced IDs.
    // Keep their small accumulators when the values compress by more than 4x.
    // These are cost hints only. Neither the encoding nor the estimated domains
    // are used to compute any aggregate result.
    if bytes(col).is_none_or(|size| u128::from(size) * 4 < rows as u128 * width) {
        return Ok(None);
    }
    combine(last, partial, Arc::clone(value), rows, query_memory)
}

// The fused pair can have one string and two fixed-width words including
// the ID. Long strings add out-of-line copies to the exchange. The lexical
// bounds are two observations of length, not a bound on every string.
fn compact_groups(
    groups: &PhysicalGroupBy,
    schema: &Schema,
    stats: &Statistics,
    rows: usize,
    bytes: &impl Fn(&Column) -> Option<u64>,
) -> Result<bool> {
    let mut fixed = false;
    let mut string = false;
    let mut encoded = 0u64;
    for (key, _) in groups.expr() {
        let Some(group) = key.downcast_ref::<Column>() else {
            return Ok(false);
        };
        match key.data_type(schema)? {
            DataType::Utf8View if !string => {
                let Some(column) = stats.column_statistics.get(group.index()) else {
                    return Ok(false);
                };
                for bound in [&column.min_value, &column.max_value] {
                    let text = bound.get_value().and_then(|v| v.try_as_str().flatten());
                    if text.is_none_or(|s| s.len() > MAX_INLINE_VIEW_LEN as usize) {
                        return Ok(false);
                    }
                }
                string = true;
            }
            ty if ty.is_integer() && !fixed => fixed = true,
            _ => return Ok(false),
        }
        let Some(size) = bytes(group) else {
            return Ok(false);
        };
        encoded = encoded.saturating_add(size);
    }
    // Price density, not the total bytes across all files. Below one bit
    // per four rows, very long runs or rare matches can mimic skew even on
    // large scans. Above two bits per row the keys may be widely spread.
    let bits = u128::from(encoded) * 8;
    Ok(bits * 4 >= rows as u128 && bits <= 2 * rows as u128)
}

// The extra hash aggregation needs large inputs and many values per group
// to pay for itself, especially when it carries other aggregates.
const MIN_ROWS: usize = 1 << 23;
const MIN_ROWS_PER_GROUP: usize = 64;
const MIN_DOMAIN: usize = 1 << 20;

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
    // The fused table stores a view in two words plus a hash.
    let mut words = keys.len() + inner.len();
    for (key, _) in &keys {
        if key.data_type(&schema)? == DataType::Utf8View {
            words += 2;
        }
    }
    let bytes_per_row = words * size_of::<u64>();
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
            // Every group has a count, but SUM's field is nullable. Use
            // a native expression here. A scalar UDF under a top-k would
            // make automatic parallelism keep the full exchange width.
            result = Arc::new(CaseExpr::try_new(
                None,
                vec![(is_not_null(Arc::clone(&result))?, result)],
                Some(lit(0i64)),
            )?);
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
    use datafusion::common::{ScalarValue, assert_batches_sorted_eq};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
    use datafusion::physical_plan::collect;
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
        let result =
            combine(last, partial, column(&batch.schema(), 1), 10, None)?.ok_or_else(|| {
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
                dictionaries: None,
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

    fn filtered_scan(
        rows: usize,
        label_bytes: u64,
        extra: Option<u64>,
        id_bytes: u64,
        mixed: bool,
        max_label: &str,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("label", DataType::Utf8View, true),
            Field::new("uid", DataType::Int64, true),
            Field::new("zone", DataType::Int16, true),
        ]));
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Exact(rows);
        stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Utf8View(Some("a".to_owned())));
        stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Utf8View(Some(max_label.to_owned())));
        stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::from(i64::MIN));
        stats.column_statistics[1].max_value = Precision::Exact(ScalarValue::from(i64::MAX));
        let predicate = Arc::new(BinaryExpr::new(
            column(&schema, 0),
            Operator::NotEq,
            lit(ScalarValue::Utf8View(Some("inactive".to_string()))),
        ));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(predicate);
        let size = label_bytes + id_bytes + extra.unwrap_or_default();
        let file =
            PartitionedFile::new("events.parquet", size).with_extension(ParquetScanMetadata {
                row_groups: vec![ParquetRowGroup {
                    offset: 0,
                    compressed_size: size,
                    num_rows: rows as u64,
                    column_sizes: vec![label_bytes, id_bytes, extra.unwrap_or_default()],
                }],
                dictionaries: None,
                columns: vec!["label".to_owned(), "uid".to_owned(), "zone".to_owned()].into(),
            });
        let input = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_statistics(stats)
                .with_file_groups(vec![FileGroup::new(vec![file])])
                .build(),
        );
        if extra.is_none() {
            return grouped(input, mixed);
        }
        by_zone(input)
    }

    fn by_zone(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let groups = PhysicalGroupBy::new_single(vec![
            (column(&schema, 2), "zone".to_string()),
            (column(&schema, 0), "label".to_string()),
        ]);
        let count = AggregateExprBuilder::new(count_udaf(), vec![column(&schema, 1)])
            .schema(schema)
            .alias("accounts")
            .with_distinct(true)
            .build()?;
        aggregate(input, groups, vec![Arc::new(count)])
    }

    #[test]
    fn filtered_counts_price_all_group_keys_and_the_unfiltered_input() -> Result<()> {
        let rule = ParallelDistinct {
            scope: Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)),
            query_memory: None,
        };
        let rows = 64 << 20;
        let eligible = |plan: Arc<dyn ExecutionPlan>| -> Result<bool> {
            let optimized = rule.optimize(Arc::clone(&plan), &config())?;
            assert_eq!(plan.schema(), optimized.schema());
            Ok(!Arc::ptr_eq(&plan, &optimized))
        };
        let compact = filtered_scan(rows, 1 << 20, Some(1 << 20), 200 << 20, false, "zone")?;
        assert!(eligible(Arc::clone(&compact))?);
        let simple = |size, id_size, label| filtered_scan(rows, size, None, id_size, false, label);
        assert!(eligible(simple(2 << 20, 200 << 20, "abcdefghijkl")?)?);
        for plan in [
            simple(2 << 20, 200 << 20, "abcdefghijklm")?,
            simple(64 << 20, 200 << 20, "zone")?,
            simple(2 << 20, 1 << 20, "zone")?,
            simple(1 << 20, 200 << 20, "zone")?,
            filtered_scan(rows, 2 << 20, Some(64 << 20), 200 << 20, false, "zone")?,
            filtered_scan(1 << 20, 1 << 16, None, 4 << 20, false, "zone")?,
            filtered_scan(rows, 2 << 20, None, 200 << 20, true, "zone")?,
        ] {
            assert!(!eligible(plan)?);
        }
        let small_pool = ParallelDistinct {
            query_memory: Some(1 << 30),
            ..rule
        };
        let kept = small_pool.optimize(Arc::clone(&compact), &config())?;
        assert!(Arc::ptr_eq(&compact, &kept));
        Ok(())
    }

    #[tokio::test]
    async fn deduplicate_across_partitions_with_nullable_composite_keys() -> Result<()> {
        use datafusion::arrow::array::StringViewArray;

        let batch = RecordBatch::try_from_iter(vec![
            (
                "label",
                Arc::new(StringViewArray::from(vec![
                    None,
                    Some("north"),
                    Some("north"),
                    Some("north"),
                    None,
                ])) as _,
            ),
            (
                "uid",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(2),
                    None,
                    None,
                ])) as _,
            ),
            (
                "zone",
                Arc::new(Int16Array::from(vec![
                    Some(3),
                    Some(3),
                    Some(3),
                    None,
                    None,
                ])) as _,
            ),
        ])?;
        let input = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch.clone()]],
            batch.schema(),
            None,
        )?;
        let original = by_zone(input)?;
        let last = original.downcast_ref::<AggregateExec>().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("expected final aggregate")
        })?;
        let partial = last
            .input()
            .downcast_ref::<AggregateExec>()
            .ok_or_else(|| {
                datafusion::common::internal_datafusion_err!("expected partial aggregate")
            })?;
        let combined =
            combine(last, partial, column(&batch.schema(), 1), 10, None)?.ok_or_else(|| {
                datafusion::common::internal_datafusion_err!("expected pair aggregation")
            })?;
        assert_eq!(combined.schema(), original.schema());
        let plan = EnsureRequirements::new().optimize(combined, &config())?;
        let rows = collect(plan, Arc::new(TaskContext::default())).await?;
        assert_batches_sorted_eq!(
            [
                "+------+-------+----------+",
                "| zone | label | accounts |",
                "+------+-------+----------+",
                "|      |       | 0        |",
                "|      | north | 0        |",
                "| 3    |       | 1        |",
                "| 3    | north | 2        |",
                "+------+-------+----------+",
            ],
            &rows
        );
        Ok(())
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
            scan(rows, 96 << 20, 32 << 20, true)?,
        ] {
            let optimized = rule.optimize(Arc::clone(&original), &config())?;
            assert!(Arc::ptr_eq(&original, &optimized));
        }
        rule.query_memory = Some(1 << 30);
        assert!(Arc::ptr_eq(
            &large,
            &rule.optimize(Arc::clone(&large), &config())?
        ));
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
