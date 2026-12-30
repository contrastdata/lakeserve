//! Exact distinct counts of several columns that may not fit in memory together.
//!
//! A query such as `SELECT COUNT(DISTINCT a), COUNT(DISTINCT b) FROM t` keeps the distinct
//! values of every column in memory at once, in accumulators that cannot spill. When the bounds
//! that the input's statistics give for those values exceed the memory the query can have, the
//! query counts each column on its own instead: a grouped aggregate of the column, which spills,
//! counted in a scalar subquery, the subqueries evaluated one after another over the same planned
//! input. The plan stays as it is where the bounds are unknown or fit.
//!
//! Where workers run the query, each keeps the partial sets of the rows it reads and the
//! coordinator merges them into the final sets: the query splits if either may not fit, the
//! workers' share against the least memory a worker reports and the final sets against the
//! coordinator's. Its subqueries then run one after another as queries of their own, as the
//! cluster's job runner evaluates scalar subqueries, each grouping its column across the workers.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::Statistics;
use datafusion::common::stats::ColumnStatistics;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::physical_expr::expressions::Column as ColumnExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion_common::{Column, Result, internal_err};
use datafusion_expr::expr_fn::scalar_subquery;
use datafusion_expr::logical_plan::{Aggregate, Projection};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use lakeserve_common_datafusion::metadata_aggregate::distinct_count_column;
use lakeserve_common_datafusion::session::parallelism::session_topology;
use lakeserve_common_datafusion::session::topology::PlacementClass;
use lakeserve_common_datafusion::statistics::Estimates;
use lakeserve_physical_plan::serial_subqueries::SerialScalarSubqueryExec;

/// Bytes a distinct value's hash table entry takes beside the value itself.
const ENTRY_BYTES: usize = 16;

/// The plan of `plan` that counts its distinct columns one at a time, if `plan`, planned as
/// `physical`, counts the distinct values of several columns of a scan whose statistics bound
/// those values above the memory of a process that would keep them.
#[expect(
    clippy::disallowed_methods,
    reason = "the coordinator keeps the final sets of the counts, in this process"
)]
pub(super) fn serial_counts(
    state: &SessionState,
    plan: &LogicalPlan,
    physical: &Arc<dyn ExecutionPlan>,
) -> Result<Option<Split>> {
    let Some(aggregate) = counted(plan) else {
        return Ok(None);
    };
    let config = state.config();
    if !config
        .options()
        .optimizer
        .enable_physical_uncorrelated_scalar_subquery
    {
        return Ok(None);
    }
    let Some(sets) = DistinctSets::of(
        physical,
        aggregate.aggr_expr.len(),
        &Estimates::of_state(state),
    )?
    else {
        return Ok(None);
    };
    // This process keeps the final sets, and here also the partial ones, of at most as many
    // values: twice the sets at most.
    let pool = &state.runtime_env().memory_pool;
    let here = match pool.memory_limit() {
        MemoryLimit::Finite(limit) => Some(limit.saturating_sub(pool.reserved())),
        MemoryLimit::Infinite | MemoryLimit::Unknown => None,
    };
    let mut exceeds = here.is_some_and(|free| sets.bytes(1.0).saturating_mul(2) > free);
    if let Some(topology) = session_topology(config).filter(|topology| topology.has_mesh) {
        let class = topology.default_class();
        if !matches!(class, PlacementClass::Local) {
            // The worker with the most cores reads the largest share of the rows.
            let share =
                topology.plan_partitions(class) as f64 / topology.spread_partitions(class) as f64;
            exceeds |= topology
                .least_memory(class)
                .is_some_and(|memory| sets.bytes(share) as u64 > memory);
        }
    }
    if !exceeds {
        return Ok(None);
    }
    Ok(Some(Split {
        plan: split_counts(plan.clone())?.data,
        sets,
    }))
}

/// A plan that counts its distinct columns one at a time, and the sets it counts.
pub(super) struct Split {
    pub(super) plan: LogicalPlan,
    sets: DistinctSets,
}

/// `physical`, the plan of `split`, run with its subqueries one after another, if it evaluates
/// them as planned. Where workers run it, the cluster's job runner evaluates its subqueries one
/// after another itself, each as a query of its own, in the plan's order.
///
/// The subqueries run in the order of their columns' bounds, the largest first: while the
/// processes that run them hold the least of what earlier subqueries freed. A process returns freed
/// memory to the OS only after a while, which a subquery that starts at once does not wait for.
pub(super) fn serial_plan(
    state: &SessionState,
    split: &Split,
    physical: Arc<dyn ExecutionPlan>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let exec = physical.downcast_ref::<ScalarSubqueryExec>()?;
    let mut subqueries = exec.subqueries().to_vec();
    subqueries.sort_by_cached_key(|subquery| {
        std::cmp::Reverse(
            grouped_column(&subquery.plan)
                .and_then(|name| split.sets.column_bytes(&name))
                .unwrap_or(0),
        )
    });
    let ordered = Arc::new(ScalarSubqueryExec::new(
        Arc::clone(exec.input()),
        subqueries,
        exec.results().clone(),
    ));
    // With a mesh, the job runner evaluates scalar subqueries itself, one after another, in the
    // plan's order.
    if has_mesh(state) {
        return Some(ordered);
    }
    Some(Arc::new(SerialScalarSubqueryExec::new(ordered)))
}

/// The name of the column that a subquery of a split plan groups by.
fn grouped_column(plan: &Arc<dyn ExecutionPlan>) -> Option<String> {
    let mut found = None;
    plan.apply(|node| {
        if let Some(aggregate) = node.downcast_ref::<AggregateExec>()
            && let [(expr, _)] = aggregate.group_expr().expr()
            && let Some(column) = expr.downcast_ref::<ColumnExpr>()
        {
            found = Some(column.name().to_string());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    found
}

/// Whether `state`'s queries are placed by a runner with a mesh of workers.
fn has_mesh(state: &SessionState) -> bool {
    session_topology(state.config()).is_some_and(|topology| topology.has_mesh)
}

/// The aggregate whose result `plan` returns, if it counts the distinct values of at least two
/// columns, and nothing else, over a deterministic scan.
fn counted(plan: &LogicalPlan) -> Option<&Aggregate> {
    match plan {
        LogicalPlan::Projection(projection) => counted(&projection.input),
        LogicalPlan::SubqueryAlias(alias) => counted(&alias.input),
        LogicalPlan::Aggregate(aggregate) => {
            let columns = aggregate
                .aggr_expr
                .iter()
                .map(counted_column)
                .collect::<Option<Vec<_>>>()?;
            let mut distinct = columns.clone();
            distinct.sort();
            distinct.dedup();
            (aggregate.group_expr.is_empty() && distinct.len() >= 2 && scan(&aggregate.input))
                .then_some(aggregate)
        }
        _ => None,
    }
}

/// Whether `plan` reads the same rows each time it runs.
fn scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => {
            scan.fetch.is_none() && !scan.filters.iter().any(Expr::is_volatile)
        }
        LogicalPlan::Projection(projection) => {
            !projection.expr.iter().any(Expr::is_volatile) && scan(&projection.input)
        }
        LogicalPlan::Filter(filter) => !filter.predicate.is_volatile() && scan(&filter.input),
        LogicalPlan::SubqueryAlias(alias) => scan(&alias.input),
        _ => false,
    }
}

/// The statistics of the columns whose distinct values a plan's counts keep, for bounds of the
/// memory of those values.
struct DistinctSets {
    rows: usize,
    row_bytes: Option<usize>,
    /// Each column's name in the aggregate's input, statistics and type.
    columns: Vec<(String, ColumnStatistics, DataType)>,
}

impl DistinctSets {
    /// The sets of `physical`'s distinct counts, `count` of them over the input of one aggregate,
    /// if the input's statistics bound them.
    fn of(
        physical: &Arc<dyn ExecutionPlan>,
        count: usize,
        estimates: &Estimates<'_>,
    ) -> Result<Option<Self>> {
        let mut found = None;
        physical.apply(|node| {
            if let Some(aggregate) = node.downcast_ref::<AggregateExec>()
                && matches!(
                    aggregate.mode(),
                    AggregateMode::Partial | AggregateMode::Single
                )
                && aggregate.group_expr().is_empty()
                && aggregate.aggr_expr().len() == count
                && aggregate.aggr_expr().iter().all(|expr| expr.is_distinct())
            {
                found = Some(aggregate);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let Some(aggregate) = found else {
            return Ok(None);
        };
        let input = aggregate.input();
        let Some(statistics) = unfiltered_statistics(input)
            .or_else(|| estimates.statistics(input).ok().map(Arc::unwrap_or_clone))
        else {
            return Ok(None);
        };
        let Some(&rows) = statistics.num_rows.get_value() else {
            return Ok(None);
        };
        let schema = input.schema();
        let mut indexes = vec![];
        for expr in aggregate.aggr_expr() {
            let arguments = expr.expressions();
            let Some(column) = (match arguments.as_slice() {
                [argument] => argument.downcast_ref::<ColumnExpr>(),
                _ => None,
            }) else {
                return Ok(None);
            };
            indexes.push((column.index(), column.name().to_string()));
        }
        indexes.sort_unstable();
        indexes.dedup();
        let row_bytes = statistics.total_byte_size.get_value().copied();
        let mut columns = vec![];
        for (index, name) in indexes {
            let (Some(field), Some(column)) = (
                schema.fields().get(index),
                statistics.column_statistics.get(index),
            ) else {
                return Ok(None);
            };
            // A column without a bound leaves the plan as it is.
            if set_bytes(rows, column, row_bytes, field.data_type(), 1.0).is_none() {
                return Ok(None);
            }
            columns.push((name, column.clone(), field.data_type().clone()));
        }
        Ok(Some(Self {
            rows,
            row_bytes,
            columns,
        }))
    }

    /// An upper bound of the bytes of the sets of the values of `share` of the rows.
    fn bytes(&self, share: f64) -> usize {
        self.columns
            .iter()
            .filter_map(|(_, column, data_type)| {
                set_bytes(self.rows, column, self.row_bytes, data_type, share)
            })
            .fold(0, usize::saturating_add)
    }

    /// The bound of the set of the column of the aggregate's input named `name`, if counted.
    fn column_bytes(&self, name: &str) -> Option<usize> {
        let (_, column, data_type) = self.columns.iter().find(|(known, ..)| known == name)?;
        set_bytes(self.rows, column, self.row_bytes, data_type, 1.0)
    }
}

/// The statistics of the rows that `plan`'s file scan reads before its filters, for `plan`'s
/// columns, if `plan` only filters or moves those rows. A filter's estimate of the rows it keeps
/// is no bound of them.
fn unfiltered_statistics(plan: &Arc<dyn ExecutionPlan>) -> Option<Statistics> {
    if let Some(source) = plan.downcast_ref::<DataSourceExec>() {
        let config = source.data_source().downcast_ref::<FileScanConfig>()?;
        let statistics = config.statistics();
        return match config.file_source().projection() {
            Some(projection) => projection
                .project_statistics(statistics, config.projected_schema().ok()?.as_ref())
                .ok(),
            None => Some(statistics),
        };
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let mut statistics = unfiltered_statistics(filter.input())?;
        if let Some(projection) = filter.projection() {
            let columns = projection
                .iter()
                .map(|&index| statistics.column_statistics.get(index).cloned())
                .collect::<Option<Vec<_>>>()?;
            statistics.column_statistics = columns;
            statistics.total_byte_size = statistics.total_byte_size.to_inexact();
        }
        return Some(statistics);
    }
    if plan.downcast_ref::<RepartitionExec>().is_some() {
        return unfiltered_statistics(plan.children().first()?);
    }
    None
}

/// An upper bound of the bytes of a set of a column's distinct values in `share` of `rows` rows of
/// `row_bytes` bytes, from the column's statistics: at most its non-null values, and at most the
/// values of its range.
fn set_bytes(
    rows: usize,
    column: &ColumnStatistics,
    row_bytes: Option<usize>,
    data_type: &DataType,
    share: f64,
) -> Option<usize> {
    let part = |bytes: usize| (bytes as f64 * share.clamp(0.0, 1.0)).ceil() as usize;
    let values = part(rows.saturating_sub(column.null_count.get_value().copied().unwrap_or(0)));
    let range = column
        .min_value
        .get_value()
        .zip(column.max_value.get_value())
        .and_then(|(min, max)| min.distance(max))
        .and_then(|distance| distance.checked_add(1));
    let distinct = range.map_or(values, |range| range.min(values));
    let value_bytes = match data_type.primitive_width() {
        Some(width) => distinct.saturating_mul(width),
        // Variable-width values take at most what the column's values take together, which is
        // at most what the rows take.
        None => part(column.byte_size.get_value().copied().or(row_bytes)?),
    };
    Some(
        distinct
            .saturating_mul(ENTRY_BYTES)
            .saturating_add(value_bytes),
    )
}

/// `plan` with the aggregate that [`counted`] found replaced by one scalar subquery per distinct
/// column.
fn split_counts(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Aggregate(aggregate) => split(&aggregate).map(Transformed::yes),
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) => {
            plan.map_children(split_counts)
        }
        _ => internal_err!("no distinct counts to split in {}", plan.display()),
    }
}

/// One row of `aggregate`'s counts, each column's count taken by a scalar subquery that groups the
/// aggregate's input by the column and counts the groups other than NULL's.
fn split(aggregate: &Aggregate) -> Result<LogicalPlan> {
    // The position of each count's column among the distinct columns, which are counted once.
    let mut keys: Vec<&Column> = vec![];
    let mut positions = vec![];
    for expr in &aggregate.aggr_expr {
        let Some(key) = counted_column(expr) else {
            return internal_err!("{expr} counts no distinct column");
        };
        positions.push(match keys.iter().position(|known| *known == key) {
            Some(position) => position,
            None => {
                keys.push(key);
                keys.len() - 1
            }
        });
    }
    let counts = keys
        .iter()
        .enumerate()
        .map(|(position, key)| {
            let column = Expr::Column((*key).clone());
            let branch = LogicalPlanBuilder::from(aggregate.input.as_ref().clone())
                .aggregate([column.clone()], Vec::<Expr>::new())?
                .aggregate(Vec::<Expr>::new(), [count(column)])?
                .build()?;
            Ok(scalar_subquery(Arc::new(branch)).alias(name(position)))
        })
        .collect::<Result<Vec<_>>>()?;
    let row = LogicalPlanBuilder::empty(true).project(counts)?.build()?;
    // The aggregate's names, which name the plan's output columns.
    let values = positions
        .into_iter()
        .zip(aggregate.schema.iter())
        .map(|(position, (qualifier, field))| {
            Expr::Column(Column::from_name(name(position)))
                .alias_qualified(qualifier.cloned(), field.name())
        })
        .collect();
    Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
        values,
        Arc::new(row),
        Arc::clone(&aggregate.schema),
    )?))
}

/// The column whose distinct values `expr` counts, under any alias.
fn counted_column(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Alias(alias) => counted_column(&alias.expr),
        expr => distinct_count_column(expr),
    }
}

fn name(index: usize) -> String {
    format!("__distinct_count_{index}")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::TreeNode;
    use datafusion::dataframe::DataFrame;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::functions::math::expr_fn::random;
    use datafusion::functions_aggregate::expr_fn::{count, count_distinct, sum};
    use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
    use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
    use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
    use datafusion_common::Result;
    use datafusion_expr::{Expr, ExprFunctionExt, LogicalPlanBuilder, TableSource};
    use lakeserve_common_datafusion::history::PlanMode;
    use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
    use lakeserve_common_datafusion::session::topology::{
        Classification, ProcessResources, Topology,
    };
    use lakeserve_common_datafusion::statistics::Estimates;
    use lakeserve_physical_plan::serial_subqueries::SerialScalarSubqueryExec;

    /// A session of `limit` bytes of query memory with table `t` of 4,000 rows: `a` with 1,000
    /// distinct values and NULLs, `b` with 2,000 distinct strings and NULLs, and `c` with 7
    /// values.
    fn session(limit: usize) -> Result<Session> {
        session_with(limit, None)
    }

    /// `workers` workers of 4 cores each, with `memory` bytes of query memory if reported, that run
    /// the queries of a coordinator of `limit` bytes.
    fn cluster(limit: usize, memory: Option<usize>, workers: usize) -> Result<Session> {
        session_with(limit, Some(Workers { memory, workers }))
    }

    struct Workers {
        memory: Option<usize>,
        workers: usize,
    }

    #[tonic::async_trait]
    impl JobRunner for Workers {
        async fn execute(
            &self,
            _: &SessionContext,
            _: Arc<dyn ExecutionPlan>,
        ) -> Result<SendableRecordBatchStream> {
            datafusion_common::not_impl_err!("the workers only size plans")
        }

        fn explain(&self, _: &SessionContext, _: Arc<dyn ExecutionPlan>) -> Result<Option<String>> {
            Ok(None)
        }

        async fn stop(&self) {}

        fn topology(&self) -> Arc<Topology> {
            let worker = ProcessResources {
                query_memory: self.memory.map(|memory| memory as u64),
                ..ProcessResources::with_cores(4)
            };
            Arc::new(Topology::with_workers(
                ProcessResources::with_cores(4),
                vec![worker; self.workers],
            ))
        }

        fn classify(
            &self,
            _: &Arc<dyn ExecutionPlan>,
            _: &SessionConfig,
        ) -> Result<Classification> {
            Ok(self.topology().default_classification())
        }
    }

    fn session_with(limit: usize, workers: Option<Workers>) -> Result<Session> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
            .build_arc()?;
        let mut config = SessionConfig::new().with_target_partitions(4);
        if let Some(workers) = workers {
            config = config.with_extension(Arc::new(JobService::new(Box::new(workers))));
        }
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        let rows = 0..4000;
        let a: Int64Array = rows
            .clone()
            .map(|row| (row % 9 != 0).then_some(row % 1000))
            .collect();
        let b: StringArray = rows
            .clone()
            .map(|row| (row % 13 != 0).then(|| format!("value {}", row % 2000)))
            .collect();
        let c: Int32Array = rows.map(|row| Some((row % 7) as i32)).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(a), Arc::new(b), Arc::new(c)],
        )?;
        let table = provider_as_source(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?));
        Ok(Session { ctx, table })
    }

    struct Session {
        ctx: SessionContext,
        table: Arc<dyn TableSource>,
    }

    type Query = fn(DataFrame) -> Result<DataFrame>;

    fn counts(df: DataFrame, aggregates: Vec<Expr>) -> Result<DataFrame> {
        df.aggregate(vec![], aggregates)
    }

    async fn plan(session: &Session, query: Query) -> Result<Arc<dyn ExecutionPlan>> {
        let state = session.ctx.state();
        let table = LogicalPlanBuilder::scan("t", Arc::clone(&session.table), None)?.build()?;
        let df = DataFrame::new(state.clone(), table);
        let logical = state.optimize(query(df)?.logical_plan())?;
        crate::sized_plan(&state, &logical, PlanMode::WithHistory, None, || Ok(())).await
    }

    async fn rows(session: &Session, plan: Arc<dyn ExecutionPlan>) -> Result<Vec<String>> {
        let batches = collect(plan, session.ctx.task_ctx()).await?;
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
        Ok(text.lines().map(str::to_string).collect())
    }

    fn serial(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
        plan.exists(|node| Ok(node.downcast_ref::<SerialScalarSubqueryExec>().is_some()))
    }

    fn split_queries() -> Vec<Query> {
        vec![
            |df| {
                counts(
                    df,
                    vec![
                        count_distinct(col("a")),
                        count_distinct(col("b")),
                        count_distinct(col("c")),
                    ],
                )
            },
            // A column counted twice, and aliases.
            |df| {
                counts(
                    df,
                    vec![
                        count_distinct(col("b")).alias("bs"),
                        count_distinct(col("a")).alias("a_count"),
                        count_distinct(col("b")),
                    ],
                )
            },
            |df| {
                counts(
                    df.filter(col("c").lt(lit(3)))?,
                    vec![count_distinct(col("a")), count_distinct(col("b"))],
                )
            },
            // No rows: the counts are 0.
            |df| {
                counts(
                    df.filter(col("c").gt(lit(7)))?,
                    vec![count_distinct(col("a")), count_distinct(col("b"))],
                )
            },
            // Arithmetic on the counts above them.
            |df| {
                counts(
                    df,
                    vec![
                        count_distinct(col("a")).alias("x"),
                        count_distinct(col("b")).alias("y"),
                    ],
                )?
                .select(vec![(col("x") + col("y") + lit(1)).alias("z")])
            },
        ]
    }

    #[tokio::test]
    async fn counts_that_may_not_fit_are_taken_one_at_a_time_with_the_same_answers() -> Result<()> {
        let room = session(1 << 30)?;
        // The bounds of the three columns come to about 430 KiB.
        let tight = session(256 << 10)?;
        for (index, query) in split_queries().into_iter().enumerate() {
            let planned = plan(&room, query).await?;
            assert!(!serial(&planned)?, "query {index}");
            let split = plan(&tight, query).await?;
            assert!(
                serial(&split)?,
                "query {index}\n{}",
                displayable(split.as_ref()).indent(true)
            );
            assert_eq!(split.schema(), planned.schema(), "query {index}");
            let expected = rows(&room, planned).await?;
            assert_eq!(
                rows(&room, Arc::clone(&split)).await?,
                expected,
                "query {index}"
            );
            assert_eq!(rows(&tight, split).await?, expected, "query {index}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn other_aggregates_keep_their_plans_in_any_memory() -> Result<()> {
        let tight = session(256 << 10)?;
        let queries: Vec<Query> = vec![
            |df| counts(df, vec![count_distinct(col("a"))]),
            |df| {
                counts(
                    df,
                    vec![
                        count_distinct(col("a")).alias("x"),
                        count_distinct(col("a")).alias("y"),
                    ],
                )
            },
            |df| counts(df, vec![count_distinct(col("a")), count(col("b"))]),
            |df| {
                counts(
                    df,
                    vec![count_distinct(col("a")), sum(col("c")).distinct().build()?],
                )
            },
            |df| {
                df.aggregate(
                    vec![col("c")],
                    vec![count_distinct(col("a")), count_distinct(col("b"))],
                )
            },
            |df| {
                counts(
                    df,
                    vec![
                        count_distinct(col("a")),
                        count_distinct(col("b"))
                            .filter(col("c").eq(lit(1)))
                            .build()?,
                    ],
                )
            },
            |df| {
                counts(
                    df,
                    vec![count_distinct(col("a") + lit(1)), count_distinct(col("b"))],
                )
            },
            |df| {
                counts(
                    df.filter(random().lt(lit(0.5)))?,
                    vec![count_distinct(col("a")), count_distinct(col("b"))],
                )
            },
            |df| {
                counts(
                    df.limit(0, Some(10))?,
                    vec![count_distinct(col("a")), count_distinct(col("b"))],
                )
            },
        ];
        for (index, query) in queries.into_iter().enumerate() {
            assert!(!serial(&plan(&tight, query).await?)?, "query {index}");
        }
        Ok(())
    }

    /// Two workers of 4 cores: each reads half of the rows.
    const HALF: usize = 2;

    /// The bounds of query 0's sets in all the rows and in a worker's half of them.
    async fn bounds() -> Result<(usize, usize)> {
        let room = session(1 << 30)?;
        let planned = plan(&room, split_queries()[0]).await?;
        let Some(sets) = super::DistinctSets::of(&planned, 3, &Estimates::unregistered())? else {
            return datafusion_common::internal_err!("query 0 has bounded sets");
        };
        Ok((sets.bytes(1.0), sets.bytes(0.5)))
    }

    #[tokio::test]
    async fn workers_split_the_counts_that_may_not_fit_a_worker_or_the_coordinator() -> Result<()> {
        let room = session(1 << 30)?;
        let (all, half) = bounds().await?;
        assert!(half < all);
        let cases = [
            // A worker has too little memory for the sets of its share of the rows.
            (1 << 30, Some(half - 1), HALF, true),
            // A worker reads half the rows, whose sets fit.
            (1 << 30, Some(half + 1), HALF, false),
            // One worker reads all the rows.
            (1 << 30, Some(half + 1), 1, true),
            // The coordinator merges every set.
            (all * 2 - 1, Some(1 << 30), HALF, true),
            (all * 2 + 1, Some(1 << 30), HALF, false),
            // Workers that report no limit size the plan only by the coordinator's.
            (1 << 30, None, HALF, false),
        ];
        for (index, (limit, memory, cores, splits)) in cases.into_iter().enumerate() {
            let workers = cluster(limit, memory, cores)?;
            let planned = plan(&workers, split_queries()[0]).await?;
            assert!(!serial(&planned)?, "case {index}");
            assert_eq!(
                planned.downcast_ref::<ScalarSubqueryExec>().is_some(),
                splits,
                "case {index}\n{}",
                displayable(planned.as_ref()).indent(true)
            );
        }
        // The cluster's runner evaluates the subqueries; here they run as planned, together.
        let workers = cluster(1 << 30, Some(half - 1), HALF)?;
        for (index, query) in split_queries().into_iter().enumerate() {
            let split = plan(&workers, query).await?;
            let expected = plan(&room, query).await?;
            assert_eq!(split.schema(), expected.schema(), "query {index}");
            assert_eq!(
                rows(&room, split).await?,
                rows(&room, expected).await?,
                "query {index}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn the_column_with_the_largest_bound_is_counted_first() -> Result<()> {
        // Bounds: `b`'s strings, then `a`'s 1,000-value range, then `c`'s seven values.
        let workers = cluster(1 << 30, Some(1), HALF)?;
        let planned = plan(&workers, split_queries()[0]).await?;
        let Some(subqueries) = planned.downcast_ref::<ScalarSubqueryExec>() else {
            return datafusion_common::internal_err!("query 0 splits");
        };
        let counted = subqueries
            .subqueries()
            .iter()
            .map(|subquery| {
                let text = displayable(subquery.plan.as_ref())
                    .indent(false)
                    .to_string();
                ["a", "b", "c"]
                    .into_iter()
                    .find(|column| text.contains(&format!("count(t.{column})")))
            })
            .collect::<Vec<_>>();
        assert_eq!(counted, [Some("b"), Some("a"), Some("c")]);
        // Locally too, where the plan's own node evaluates them in this order.
        let tight = session(256 << 10)?;
        let local = plan(&tight, split_queries()[0]).await?;
        let Some(subqueries) = local
            .downcast_ref::<SerialScalarSubqueryExec>()
            .and_then(|serial| serial.input().downcast_ref::<ScalarSubqueryExec>())
        else {
            return datafusion_common::internal_err!("query 0 splits locally");
        };
        let text = displayable(subqueries.subqueries()[0].plan.as_ref())
            .indent(false)
            .to_string();
        assert!(text.contains("count(t.b)"), "{text}");
        Ok(())
    }

    #[test]
    fn bounds_use_ranges_nulls_and_value_sizes() {
        use datafusion::common::stats::{ColumnStatistics, Precision};
        use datafusion_common::ScalarValue;

        let ints = ColumnStatistics {
            null_count: Precision::Exact(10),
            min_value: Precision::Inexact(ScalarValue::Int64(Some(5))),
            max_value: Precision::Inexact(ScalarValue::Int64(Some(54))),
            ..ColumnStatistics::new_unknown()
        };
        // 50 values in the range, fewer than the 90 that are not NULL.
        assert_eq!(
            super::set_bytes(100, &ints, None, &DataType::Int64, 1.0),
            Some(50 * 24)
        );
        let unbounded = ColumnStatistics {
            null_count: Precision::Exact(10),
            ..ColumnStatistics::new_unknown()
        };
        assert_eq!(
            super::set_bytes(100, &unbounded, None, &DataType::Int64, 1.0),
            Some(90 * 24)
        );
        let strings = ColumnStatistics {
            byte_size: Precision::Inexact(1000),
            ..ColumnStatistics::new_unknown()
        };
        assert_eq!(
            super::set_bytes(100, &strings, Some(5000), &DataType::Utf8, 1.0),
            Some(100 * 16 + 1000)
        );
        // Strings without a size of their own take at most what the rows take.
        assert_eq!(
            super::set_bytes(100, &unbounded, Some(5000), &DataType::Utf8, 1.0),
            Some(90 * 16 + 5000)
        );
        assert_eq!(
            super::set_bytes(100, &unbounded, None, &DataType::Utf8, 1.0),
            None
        );
    }
}
