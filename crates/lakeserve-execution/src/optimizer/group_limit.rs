//! Aggregating only the groups that a limit without an ordering returns.
//!
//! Under `LIMIT n` without `ORDER BY`, a grouped aggregation may return any `n` groups, but each
//! with its aggregates over all of its rows. This rule puts a [`GroupLimitExec`] below the
//! aggregation, which passes on the rows of the first `n` groups any partition sees, so that
//! the aggregation builds and exchanges those groups only. Aggregations without aggregate
//! functions are DataFusion's `LimitedDistinctAggregation`'s.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use lakeserve_common_datafusion::input_file::is_volatile;

use crate::group_limit::GroupLimitExec;
use crate::options::LakeserveOptions;

/// Aggregates only the first groups of a grouped aggregation under a limit without an ordering.
///
/// The groups are admitted in one process. On a coordinator with workers, a plan that runs on
/// several has the groups of a query of their keys admitted instead, or the limit taken out
/// (see `lakeserve-distributed`'s runner).
#[derive(Debug, Default)]
pub struct GroupLimit;

impl PhysicalOptimizerRule for GroupLimit {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let max_groups = LakeserveOptions::of(config)?
            .optimizer
            .group_limit_max_groups;
        if max_groups == 0 {
            return Ok(plan);
        }
        plan.transform_down(|node| {
            let limited = limit_of(&node)
                .filter(|&limit| limit <= max_groups)
                .and_then(|limit| {
                    let [child] = node.children()[..] else {
                        return None;
                    };
                    Some((Arc::clone(child), limit))
                })
                .map(|(child, limit)| limited_aggregation(child, limit))
                .transpose()?
                .flatten();
            Ok(match limited {
                // The aggregation below takes no other limit.
                Some(child) => Transformed::new(
                    replace_children(node, vec![child])?,
                    true,
                    TreeNodeRecursion::Jump,
                ),
                None => Transformed::no(node),
            })
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "GroupLimit"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The rows that `plan` keeps of its input, counting those it skips, if it is a limit.
fn limit_of(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
        return limit
            .fetch()
            .map(|fetch| limit.skip().saturating_add(fetch));
    }
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return coalesce.fetch();
    }
    plan.downcast_ref::<LocalLimitExec>()
        .map(LocalLimitExec::fetch)
}

/// `plan` with the first `limit` groups of its grouped aggregation admitted below it, if it is
/// such an aggregation under operators that keep each of its rows whole and unordered.
fn limited_aggregation(
    plan: Arc<dyn ExecutionPlan>,
    limit: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if passes_rows(&plan) {
        let [child] = plan.children()[..] else {
            return Ok(None);
        };
        return limited_aggregation(Arc::clone(child), limit)?
            .map(|child| replace_children(Arc::clone(&plan), vec![child]))
            .transpose();
    }
    let Some(aggregate) = plan
        .downcast_ref::<AggregateExec>()
        .filter(|aggregate| limitable(aggregate))
    else {
        return Ok(None);
    };
    match aggregate.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => {
            admitted_input(aggregate, limit)?
                .map(|admitted| replace_children(plan, vec![admitted]))
                .transpose()
        }
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            let Some(partial) = partial_input(aggregate.input(), limit)? else {
                return Ok(None);
            };
            Ok(Some(replace_children(plan, vec![partial])?))
        }
        AggregateMode::Partial | AggregateMode::PartialReduce => Ok(None),
    }
}

/// Whether `plan` passes on each row of its single input as it is, in any order.
fn passes_rows(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || plan
            .downcast_ref::<CoalescePartitionsExec>()
            .is_some_and(|coalesce| coalesce.fetch().is_none())
}

/// Whether the groups of `aggregate` can be limited: a plain grouping, with aggregate functions
/// and no limit of its own.
fn limitable(aggregate: &AggregateExec) -> bool {
    let groups = aggregate.group_expr();
    !groups.is_empty()
        && groups.is_single()
        && !aggregate.aggr_expr().is_empty()
        && aggregate.limit_options().is_none()
}

/// The partial aggregation below a final one with the first `limit` groups admitted below it,
/// if the final one reads it through exchanges of whole rows.
fn partial_input(
    plan: &Arc<dyn ExecutionPlan>,
    limit: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if plan.is::<RepartitionExec>() || passes_rows(plan) {
        let [child] = plan.children()[..] else {
            return Ok(None);
        };
        return partial_input(child, limit)?
            .map(|child| replace_children(Arc::clone(plan), vec![child]))
            .transpose();
    }
    let Some(partial) = plan
        .downcast_ref::<AggregateExec>()
        .filter(|partial| *partial.mode() == AggregateMode::Partial && limitable(partial))
    else {
        return Ok(None);
    };
    admitted_input(partial, limit)?
        .map(|admitted| replace_children(Arc::clone(plan), vec![admitted]))
        .transpose()
}

fn replace_children(
    plan: Arc<dyn ExecutionPlan>,
    children: Vec<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// The input of `aggregate` with the rows of its first `limit` groups, if its input yields the
/// same rows each time it is evaluated: the groups would differ between the admission and the
/// aggregation, or between the scan's filter and both, if they were drawn again. An input that
/// keeps some of its rows only (a limit, a top-N, a scan with a limit) has no scan filter
/// handed below that: it would change which rows are kept.
fn admitted_input(
    aggregate: &AggregateExec,
    limit: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let groups = aggregate.group_expr().input_exprs();
    let input = Arc::clone(aggregate.input());
    if groups.iter().any(is_volatile) || has_volatile_expressions(&input)? {
        return Ok(None);
    }
    let admitted = if input.exists(|node| Ok(node.fetch().is_some()))? {
        GroupLimitExec::without_scan_filters(input, groups, limit)
    } else {
        GroupLimitExec::new(input, groups, limit)?
    };
    Ok(Some(Arc::new(admitted)))
}

/// Whether any operator of `plan` evaluates a volatile expression.
fn has_volatile_expressions(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut volatile = false;
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            volatile = is_volatile(expr);
            Ok(if volatile {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(volatile)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{
        Array, AsArray, Float64Array, Int64Array, RecordBatch, StringArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions::expr_fn::uuid;
    use datafusion::functions_aggregate::expr_fn::{count, min, sum};
    use datafusion::logical_expr::{Expr, GroupingSet, col, lit};
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};

    use super::*;
    use crate::options::default_session_options;

    const PARTITIONS: i64 = 4;
    const ROWS: i64 = 1_000;

    /// A session and a table of `k1`, `k2` and `v` in four partitions: 40 groups of `(k1, k2)`,
    /// each with rows in every partition, and `k2` null in some.
    struct Fixture {
        session: SessionContext,
        table: Arc<MemTable>,
    }

    impl Fixture {
        fn table(&self) -> DataFrame {
            self.session
                .read_table(Arc::clone(&self.table) as _)
                .unwrap()
        }
    }

    async fn session_of(max_groups: usize) -> Fixture {
        let mut options = default_session_options();
        options
            .set(
                "lakeserve.optimizer.group_limit_max_groups",
                &max_groups.to_string(),
            )
            .unwrap();
        let config = SessionConfig::from(options).with_target_partitions(PARTITIONS as usize);
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(GroupLimit))
            .build();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int64, false),
            Field::new("k2", DataType::Utf8, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let partitions = (0..PARTITIONS)
            .map(|partition| {
                let rows = (0..ROWS).map(|row| partition * ROWS + row);
                let k1 = Int64Array::from_iter_values(rows.clone().map(|row| row % 8));
                let k2 = StringArray::from_iter(
                    rows.clone()
                        .map(|row| (row % 5 != 0).then(|| format!("s{}", row % 5))),
                );
                let v = Int64Array::from_iter_values(rows);
                vec![
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![Arc::new(k1), Arc::new(k2), Arc::new(v)],
                    )
                    .unwrap(),
                ]
            })
            .collect();
        Fixture {
            session: SessionContext::new_with_state(state),
            table: Arc::new(MemTable::try_new(schema, partitions).unwrap()),
        }
    }

    /// The table's groups by `k1` and `k2`, with `aggregates` of each.
    async fn grouped(fixture: &Fixture, aggregates: Vec<Expr>) -> DataFrame {
        fixture
            .table()
            .aggregate(vec![col("k1"), col("k2")], aggregates)
            .unwrap()
    }

    fn aggregates() -> Vec<Expr> {
        vec![
            count(lit(1)).alias("c"),
            sum(col("v")).alias("s"),
            min(col("v")).alias("m"),
        ]
    }

    /// The groups of a result by `(k1, k2)`, with its other columns.
    type Groups = HashMap<(i64, Option<String>), Vec<i64>>;

    /// The result of `frame` by group, its rows, and its physical plan.
    async fn run(frame: DataFrame) -> (Groups, usize, String) {
        let plan = frame.clone().create_physical_plan().await.unwrap();
        let plan = displayable(plan.as_ref()).indent(true).to_string();
        let (groups, rows) = groups_of(&frame.collect().await.unwrap());
        (groups, rows, plan)
    }

    /// Rows of `(k1, k2, aggregates...)` by group, and their number.
    fn groups_of(batches: &[RecordBatch]) -> (Groups, usize) {
        let mut groups = Groups::new();
        let mut rows = 0;
        for batch in batches {
            rows += batch.num_rows();
            let k1 = batch.column(0).as_primitive::<Int64Type>();
            let k2 = batch.column(1).as_string::<i32>();
            for row in 0..batch.num_rows() {
                let key = (
                    k1.value(row),
                    (!k2.is_null(row)).then(|| k2.value(row).to_string()),
                );
                let values = (2..batch.num_columns())
                    .map(|column| batch.column(column).as_primitive::<Int64Type>().value(row))
                    .collect();
                groups.insert(key, values);
            }
        }
        (groups, rows)
    }

    /// Asserts that every group of `limited` has the aggregates of its whole group in `all`.
    fn assert_whole(limited: &Groups, all: &Groups) {
        for (key, values) in limited {
            assert_eq!(Some(values), all.get(key), "group {key:?}");
        }
    }

    #[tokio::test]
    async fn a_limit_without_an_ordering_aggregates_whole_groups_of_as_many() {
        let session = session_of(1000).await;
        let (all, _, plan) = run(grouped(&session, aggregates()).await).await;
        assert_eq!(all.len(), 40);
        assert!(!plan.contains("GroupLimitExec"), "{plan}");
        let limited = grouped(&session, aggregates())
            .await
            .limit(0, Some(5))
            .unwrap();
        let (limited, rows, plan) = run(limited).await;
        assert_eq!((limited.len(), rows), (5, 5));
        assert!(plan.contains("GroupLimitExec: limit=5"), "{plan}");
        assert_whole(&limited, &all);
        // An offset admits the groups it skips too.
        let offset = grouped(&session, aggregates())
            .await
            .limit(2, Some(3))
            .unwrap();
        let (limited, rows, plan) = run(offset).await;
        assert_eq!((limited.len(), rows), (3, 3));
        assert!(plan.contains("GroupLimitExec: limit=5"), "{plan}");
        assert_whole(&limited, &all);
        // Fewer groups than the limit: all of them.
        let wide = grouped(&session, aggregates())
            .await
            .limit(0, Some(100))
            .unwrap();
        let (limited, rows, _) = run(wide).await;
        assert_eq!(rows, 40);
        assert_eq!(limited, all);
    }

    #[tokio::test]
    async fn a_coalesce_that_fetches_limits_the_groups_below_it() {
        let fixture = session_of(1000).await;
        let (all, _, _) = run(grouped(&fixture, aggregates()).await).await;
        let aggregation = grouped(&fixture, aggregates())
            .await
            .create_physical_plan()
            .await
            .unwrap();
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(aggregation).with_fetch(Some(6)));
        let state = fixture.session.state();
        let plan = GroupLimit.optimize(plan, state.config_options()).unwrap();
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("GroupLimitExec: limit=6"), "{shown}");
        let batches = datafusion::physical_plan::collect(plan, fixture.session.task_ctx())
            .await
            .unwrap();
        let (limited, _) = groups_of(&batches);
        assert_eq!(limited.len(), 6);
        assert_whole(&limited, &all);
    }

    #[tokio::test]
    async fn other_limits_and_aggregations_aggregate_every_group() {
        let session = session_of(1000).await;
        let counted = || async { grouped(&session, vec![count(lit(1)).alias("c")]).await };
        let frames = [
            // An ordering takes the first groups by it.
            counted()
                .await
                .sort(vec![col("c").sort(false, true)])
                .unwrap()
                .limit(0, Some(5))
                .unwrap(),
            // A filter of the groups would leave fewer.
            counted()
                .await
                .filter(col("c").gt(lit(100)))
                .unwrap()
                .limit(0, Some(5))
                .unwrap(),
            // DataFusion limits the groups of an aggregation without aggregate functions.
            grouped(&session, vec![]).await.limit(0, Some(5)).unwrap(),
            // Grouping sets aggregate each row in several groups.
            session
                .table()
                .aggregate(
                    vec![Expr::GroupingSet(GroupingSet::Rollup(vec![
                        col("k1"),
                        col("k2"),
                    ]))],
                    vec![count(lit(1)).alias("c")],
                )
                .unwrap()
                .limit(0, Some(5))
                .unwrap(),
            counted().await,
            // A volatile group would be drawn again by the scan's filter.
            session
                .table()
                .select(vec![col("k1"), uuid().alias("u")])
                .unwrap()
                .aggregate(vec![col("u")], vec![count(lit(1)).alias("c")])
                .unwrap()
                .limit(0, Some(5))
                .unwrap(),
        ];
        for frame in frames {
            let plan = frame.create_physical_plan().await.unwrap();
            let plan = displayable(plan.as_ref()).indent(true).to_string();
            assert!(!plan.contains("GroupLimitExec"), "{plan}");
        }
        for (max_groups, fetch) in [(3, 5), (0, 1)] {
            let session = session_of(max_groups).await;
            let frame = grouped(&session, aggregates())
                .await
                .limit(0, Some(fetch))
                .unwrap();
            let (_, _, plan) = run(frame).await;
            assert!(!plan.contains("GroupLimitExec"), "{plan}");
        }
    }

    /// A session that runs the rule before the filter pushdown of the dynamic filters, as a
    /// server does, over Parquet files of `k1`, `k2`, `f` (with NaN) and `v` in row groups of
    /// 100 rows.
    async fn parquet_session(files: usize) -> (SessionContext, DataFrame) {
        let mut options = default_session_options();
        options.execution.parquet.pushdown_filters = true;
        let mut rules = PhysicalOptimizer::new().rules;
        let post = rules
            .iter()
            .position(|rule| rule.name() == "FilterPushdown(Post)")
            .unwrap();
        rules.insert(post, Arc::new(GroupLimit));
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::from(options).with_target_partitions(files.max(4)))
            .with_default_features()
            .with_physical_optimizer_rules(rules)
            .build();
        let session = SessionContext::new_with_state(state);
        let rows = 0..10_000_i64;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int64, false),
            Field::new("k2", DataType::Utf8, true),
            Field::new("f", DataType::Float64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    rows.clone().map(|row| row % 50),
                )),
                Arc::new(StringArray::from_iter(
                    rows.clone()
                        .map(|row| (row % 7 != 0).then(|| format!("s{}", row % 3))),
                )),
                Arc::new(Float64Array::from_iter_values(rows.clone().map(|row| {
                    if row % 9 == 0 {
                        f64::NAN
                    } else {
                        (row % 4) as f64
                    }
                }))),
                Arc::new(Int64Array::from_iter_values(rows)),
            ],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .build();
        let mut bytes = vec![];
        let mut writer =
            ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store = InMemory::new();
        let payload = datafusion::object_store::PutPayload::from(bytes);
        for file in 0..files {
            store
                .put(&Path::from(format!("t/{file}.parquet")), payload.clone())
                .await
                .unwrap();
        }
        let url = ObjectStoreUrl::parse("memory://").unwrap();
        session
            .runtime_env()
            .register_object_store(url.as_ref(), Arc::new(store) as Arc<dyn ObjectStore>);
        let config = ListingTableConfig::new(ListingTableUrl::parse("memory:///t/").unwrap())
            .with_listing_options(ListingOptions::new(Arc::new(ParquetFormat::default())))
            .with_schema(schema);
        let table = Arc::new(ListingTable::try_new(config).unwrap());
        let frame = session.read_table(table).unwrap();
        (session, frame)
    }

    /// The plan of `frame` after it ran, and its rows.
    async fn executed(session: &SessionContext, frame: DataFrame) -> (String, Vec<RecordBatch>) {
        let plan = frame.create_physical_plan().await.unwrap();
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), session.task_ctx())
            .await
            .unwrap();
        (displayable(plan.as_ref()).indent(true).to_string(), batches)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 10)]
    async fn the_scan_skips_other_groups_by_their_values_but_not_by_float_columns() {
        // Every group spans both the readers that find the groups and the readers that wait.
        let (session, table) = parquet_session(32).await;
        let by = |groups: Vec<Expr>, fetch: Option<usize>| {
            let frame = table
                .clone()
                .aggregate(
                    groups,
                    vec![count(lit(1)).alias("c"), sum(col("v")).alias("s")],
                )
                .unwrap();
            match fetch {
                Some(fetch) => frame.limit(0, Some(fetch)).unwrap(),
                None => frame,
            }
        };
        let (_, all) = executed(&session, by(vec![col("k1"), col("k2")], None)).await;
        let (all, _) = groups_of(&all);
        let (plan, limited) = executed(&session, by(vec![col("k1"), col("k2")], Some(5))).await;
        let (limited, rows) = groups_of(&limited);
        assert_eq!(rows, 5);
        assert_whole(&limited, &all);
        assert!(plan.contains("file_groups={32 groups"), "{plan}");
        // Once full, the scan's filter holds the admitted values.
        assert!(plan.contains("GroupLimitExec: limit=5"), "{plan}");
        assert!(plan.contains("DynamicFilter [ k1@0 IN (SET)"), "{plan}");
        assert!(plan.contains("DynamicFilter [ k2@"), "{plan}");
        // A float group with NaN keeps its rows: the filter leaves float columns out.
        let counts = |frame: DataFrame| async {
            let (_, batches) = executed(&session, frame).await;
            let mut groups = HashMap::new();
            for batch in batches {
                let f = batch.column(0).as_primitive::<Float64Type>();
                let k1 = batch.column(1).as_primitive::<Int64Type>();
                let c = batch.column(2).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    groups.insert((f.value(row).to_bits(), k1.value(row)), c.value(row));
                }
            }
            groups
        };
        let all = counts(by(vec![col("f"), col("k1")], None)).await;
        let limited = counts(by(vec![col("f"), col("k1")], Some(20))).await;
        assert_eq!(limited.len(), 20);
        assert!(limited.keys().any(|(f, _)| f64::from_bits(*f).is_nan()));
        for (key, count) in &limited {
            assert_eq!(Some(count), all.get(key), "group {key:?}");
        }
        let (plan, _) = executed(&session, by(vec![col("f")], Some(2))).await;
        assert!(plan.contains("GroupLimitExec"), "{plan}");
        assert!(!plan.contains("DynamicFilter"), "{plan}");
    }

    #[tokio::test]
    async fn a_limit_below_the_grouping_has_no_scan_filter_below_it() {
        let (session, table) = parquet_session(1).await;
        let first = table.limit(0, Some(300)).unwrap();
        let grouped = |frame: DataFrame| {
            frame
                .aggregate(
                    vec![col("k1"), col("k2")],
                    vec![count(lit(1)).alias("c"), sum(col("v")).alias("s")],
                )
                .unwrap()
        };
        let (plan, batches) =
            executed(&session, grouped(first.clone()).limit(0, Some(5)).unwrap()).await;
        // The groups are admitted above the limit; a filter of them in the scan below it would
        // let the scan skip row groups and keep later rows of the admitted groups instead.
        assert!(plan.contains("GroupLimitExec: limit=5"), "{plan}");
        assert!(plan.contains("limit=300"), "{plan}");
        assert!(!plan.contains("DynamicFilter"), "{plan}");
        let (limited, rows) = groups_of(&batches);
        assert_eq!(rows, 5);
        assert!(limited.values().map(|values| values[0]).sum::<i64>() <= 300);
    }
}
