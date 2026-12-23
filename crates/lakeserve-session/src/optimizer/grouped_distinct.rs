//! When to rewrite a grouped distinct count into two aggregations (single distinct to group by,
//! as DataFusion's `SingleDistinctToGroupBy` and Spark's `RewriteDistinctAggregates` do):
//!
//! ```sql
//! SELECT g, COUNT(DISTINCT v) FROM t GROUP BY g
//! -- becomes
//! SELECT g, COUNT(v) FROM (SELECT g, v FROM t GROUP BY g, v) GROUP BY g
//! ```
//!
//! The rewrite is DataFusion's rule and is exact: the inner aggregation keeps each `(g, v)`
//! pair once, and the outer count counts its non-null values. Which form is faster depends on
//! the data, so this module decides from the Iceberg statistics of the scanned columns (rows
//! and distinct counts). In one process, `eligible` takes large, sparse domains, whose distinct
//! state is mostly single pairs, and `has_few_groups` few groups, whose accumulators would
//! leave most partitions idle; `counts_distinct_bytes` takes distinct strings, whose
//! accumulators cannot spill. On a cluster, `has_many_groups` keeps the accumulators of groups
//! that already spread over the partitions. `AutoDistinctCount` in the parent module applies
//! these gates.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::alias::AliasGenerator;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::logical_expr::registry::FunctionRegistry;
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{
    Aggregate, Expr, ExprSchemable, GroupingSet, JoinType, LogicalPlan, Operator, TableScan,
};
use datafusion::optimizer::OptimizerConfig;
use lakeserve_iceberg::logical::IcebergTableSource;

/// A sparse grouping with large domains for both columns spends most of its
/// distinct state on individual (group, value) pairs. Grouping those pairs
/// first lets the ordinary hash aggregate spill and merge them by partition.
pub(super) fn eligible(aggregate: &Aggregate, value: &Expr) -> bool {
    let ([Expr::Column(group)], Expr::Column(value)) = (aggregate.group_expr.as_slice(), value)
    else {
        return false;
    };
    let Some((scan, group, value)) = scan_columns(&aggregate.input, group, value) else {
        return false;
    };
    let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() else {
        return false;
    };
    let schema = scan.source.schema();
    let Some(group_width) = integer_width(schema.field(group).data_type()) else {
        return false;
    };
    let value_type = schema.field(value).data_type();
    let value_width = match value_type {
        DataType::Utf8 => 4,
        DataType::LargeUtf8 => 8,
        DataType::Utf8View => 16,
        _ => match integer_width(value_type) {
            Some(n) => n,
            None => return false,
        },
    };
    let stats = source.statistics();
    let ndv = |index: usize| {
        stats
            .column_statistics
            .get(index)?
            .distinct_count
            .get_value()
            .copied()
    };
    large_sparse_domains(
        stats.num_rows.get_value().copied(),
        ndv(group),
        group_width,
        ndv(value),
        value_width,
    )
}

/// Whether an aggregate counts distinct strings or binary values: a `count(DISTINCT)` of one
/// argument of such a type, or of a dictionary of one.
pub(super) fn counts_distinct_bytes(aggregate: &Aggregate) -> bool {
    let schema = aggregate.input.schema();
    aggregate.aggr_expr.iter().any(|expr| {
        let Expr::AggregateFunction(function) = expr else {
            return false;
        };
        let [arg] = function.params.args.as_slice() else {
            return false;
        };
        function.params.distinct
            && function
                .func
                .inner()
                .is::<datafusion::functions_aggregate::count::Count>()
            && arg
                .get_type(schema)
                .is_ok_and(|data_type| is_bytes(&data_type))
    })
}

fn is_bytes(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value) => is_bytes(value),
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        _ => false,
    }
}

/// Groups that a grouping column has a million or more distinct values for are many. A cost
/// threshold.
const MANY_GROUPS: usize = 1 << 20;
/// The most rows per group, on average, of a sparse grouping. A cost threshold.
const MAX_ROWS_PER_GROUP: usize = 8;

/// A cluster keeps the distinct accumulators of an aggregate whose groups are already many: the
/// groups spread over every partition, and grouping (group, value) pairs first only adds rows.
/// The groups are many when the Iceberg statistics of the table that a grouping column is read
/// from count at least a million distinct values of the column.
pub(super) fn has_many_groups(aggregate: &Aggregate) -> bool {
    let distinct = aggregate.aggr_expr.iter().find_map(|mut expr| {
        while let Expr::Alias(alias) = expr {
            expr = &alias.expr;
        }
        match expr {
            Expr::AggregateFunction(function) if function.params.distinct => {
                function.params.args.first()
            }
            _ => None,
        }
    });
    groups_are_many(&aggregate.group_expr, distinct, |column| {
        column_distinct_count(&aggregate.input, column).is_some_and(|ndv| ndv >= MANY_GROUPS)
    })
}

/// Whether the groups of `group_expr` are many, a column of `many_values` among them giving many
/// groups. Over grouping sets, a set without one has few groups, such as the empty set of `ROLLUP`
/// and `CUBE`: their groups are not many where the `distinct` argument has many values, which
/// they merge in a few partitions.
fn groups_are_many(
    group_expr: &[Expr],
    distinct: Option<&Expr>,
    many_values: impl Fn(&Column) -> bool,
) -> bool {
    let many = |expr: &Expr| matches!(expr, Expr::Column(column) if many_values(column));
    let every_set_many = match group_expr {
        [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => {
            sets.iter().all(|set| set.iter().any(many))
        }
        [Expr::GroupingSet(GroupingSet::Rollup(_) | GroupingSet::Cube(_))] => false,
        exprs => return exprs.iter().any(many),
    };
    let Ok(exprs) = grouping_set_to_exprlist(group_expr) else {
        return false;
    };
    exprs.into_iter().any(many) && (every_set_many || !distinct.is_some_and(many))
}

/// The groups of an aggregate are few when the Iceberg statistics count fewer than a million
/// distinct values of each of its grouping columns. With few groups, the distinct accumulators
/// meet the values of a group in its one partition, so a few large or skewed groups leave most
/// partitions idle, while deduplicating (group, value) pairs first spreads that work.
pub(super) fn has_few_groups(aggregate: &Aggregate) -> bool {
    few_groups(&grouping_distinct_counts(aggregate))
}

fn few_groups(counts: &[Option<usize>]) -> bool {
    !counts.is_empty()
        && counts
            .iter()
            .all(|ndv| ndv.is_some_and(|ndv| ndv < MANY_GROUPS))
}

/// The distinct values that the Iceberg statistics count of each grouping column of an
/// aggregate, where the column is read from an Iceberg table that records them.
fn grouping_distinct_counts(aggregate: &Aggregate) -> Vec<Option<usize>> {
    let Ok(exprs) = grouping_set_to_exprlist(&aggregate.group_expr) else {
        return vec![None];
    };
    exprs
        .into_iter()
        .map(|expr| match expr {
            Expr::Column(column) => column_distinct_count(&aggregate.input, column),
            _ => None,
        })
        .collect()
}

/// The distinct values that the Iceberg statistics count of a column of `plan`, where the column
/// is read from an Iceberg table that records them.
pub(super) fn column_distinct_count(plan: &LogicalPlan, column: &Column) -> Option<usize> {
    let (scan, index) = scan_column(plan, column)?;
    let source = scan.source.downcast_ref::<IcebergTableSource>()?;
    source
        .statistics()
        .column_statistics
        .get(index)?
        .distinct_count
        .get_value()
        .copied()
}

/// The scan that a column is read from and its index in the scanned table, through projections
/// that pass it on, aliases, filters and either side of a join.
fn scan_column<'a>(mut plan: &'a LogicalPlan, column: &Column) -> Option<(&'a TableScan, usize)> {
    let mut index = plan.schema().index_of_column(column).ok()?;
    loop {
        match plan {
            LogicalPlan::Projection(projection) => {
                let mut expr: &Expr = projection.expr.get(index)?;
                while let Expr::Alias(alias) = expr {
                    expr = &alias.expr;
                }
                let Expr::Column(column) = expr else {
                    return None;
                };
                index = projection.input.schema().index_of_column(column).ok()?;
                plan = &projection.input;
            }
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Filter(filter) => plan = &filter.input,
            LogicalPlan::Join(join) => {
                let left = join.left.schema().fields().len();
                (plan, index) = match join.join_type {
                    JoinType::RightSemi | JoinType::RightAnti => (&join.right, index),
                    JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
                        if index >= left =>
                    {
                        (&join.right, index - left)
                    }
                    _ if index < left => (&join.left, index),
                    _ => return None,
                };
            }
            LogicalPlan::TableScan(scan) => {
                let index = scan
                    .projection
                    .as_ref()
                    .map_or(Some(index), |p| p.get(index).copied())?;
                return Some((scan, index));
            }
            _ => return None,
        }
    }
}

fn integer_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::Int64 | DataType::UInt64 => Some(8),
        DataType::Int32 | DataType::UInt32 => Some(4),
        _ => None,
    }
}

fn large_sparse_domains(
    rows: Option<usize>,
    groups: Option<usize>,
    group_width: usize,
    values: Option<usize>,
    value_width: usize,
) -> bool {
    let (Some(rows), Some(groups), Some(values)) = (rows, groups, values) else {
        return false;
    };
    // Keep small domains in their accumulators. Estimate only the fixed-width
    // slots for distinct keys, without relying on string lengths or the load
    // factor of the hash tables. Both domains must account for at least 96 MiB.
    const LARGE_DOMAIN: usize = 96 * 1024 * 1024;
    groups.min(rows).saturating_mul(group_width) >= LARGE_DOMAIN
        && values.min(rows).saturating_mul(value_width) >= LARGE_DOMAIN
        && rows <= groups.saturating_mul(MAX_ROWS_PER_GROUP)
}

pub(super) fn scan_columns<'a>(
    mut plan: &'a LogicalPlan,
    group: &Column,
    value: &Column,
) -> Option<(&'a TableScan, usize, usize)> {
    let mut group_index = plan.schema().index_of_column(group).ok()?;
    let mut value_index = plan.schema().index_of_column(value).ok()?;
    let mut excluded = None;
    loop {
        match plan {
            LogicalPlan::Projection(projection) => {
                let column = |index| {
                    let mut expr: &Expr = projection.expr.get(index)?;
                    while let Expr::Alias(alias) = expr {
                        expr = &alias.expr;
                    }
                    let Expr::Column(column) = expr else {
                        return None;
                    };
                    projection.input.schema().index_of_column(column).ok()
                };
                group_index = column(group_index)?;
                value_index = column(value_index)?;
                plan = &projection.input;
            }
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Filter(filter)
                if keeps_value_domain(
                    &filter.predicate,
                    filter.input.schema(),
                    value_index,
                    &mut excluded,
                ) =>
            {
                plan = &filter.input;
            }
            LogicalPlan::TableScan(scan) => {
                if scan.fetch.is_some()
                    || !scan.filters.iter().all(|expr| {
                        keeps_value_domain(expr, &scan.projected_schema, value_index, &mut excluded)
                    })
                {
                    return None;
                }
                let source_index = |i: usize| {
                    scan.projection
                        .as_ref()
                        .map_or(Some(i), |p| p.get(i).copied())
                };
                let group_index = source_index(group_index)?;
                let value_index = source_index(value_index)?;
                return (group_index != value_index).then_some((scan, group_index, value_index));
            }
            _ => return None,
        }
    }
}

// Snapshot NDVs say little about a selective predicate on another column.
// A null test and exclusion of one value leave the distinct value domain intact
// except for that value; duplicate pushed-down predicates are harmless.
fn keeps_value_domain(
    expr: &Expr,
    schema: &DFSchema,
    value: usize,
    excluded: &mut Option<ScalarValue>,
) -> bool {
    let is_value = |arg: &Expr| matches!(arg, Expr::Column(c) if schema.index_of_column(c).ok() == Some(value));
    match expr {
        Expr::IsNotNull(arg) => is_value(arg),
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            keeps_value_domain(&binary.left, schema, value, excluded)
                && keeps_value_domain(&binary.right, schema, value, excluded)
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::NotEq => {
            let arg = if is_value(&binary.left) {
                &binary.right
            } else if is_value(&binary.right) {
                &binary.left
            } else {
                return false;
            };
            let Expr::Literal(literal, _) = arg.as_ref() else {
                return false;
            };
            if literal.is_null() || excluded.as_ref().is_some_and(|old| old != literal) {
                return false;
            }
            *excluded = Some(literal.clone());
            true
        }
        _ => false,
    }
}

/// For this grouped plan alone, enable the native rule even when the planning
/// state disabled the global distinct merge because another query is running.
pub(super) struct GroupedConfig<'a> {
    original: &'a dyn OptimizerConfig,
    options: Arc<ConfigOptions>,
}
impl<'a> GroupedConfig<'a> {
    pub(super) fn new(original: &'a dyn OptimizerConfig) -> Self {
        let mut options = original.options();
        if !options.optimizer.enable_single_distinct_to_group_by {
            Arc::make_mut(&mut options)
                .optimizer
                .enable_single_distinct_to_group_by = true;
        }
        Self { original, options }
    }
}
impl OptimizerConfig for GroupedConfig<'_> {
    fn query_execution_start_time(&self) -> Option<DateTime<Utc>> {
        self.original.query_execution_start_time()
    }
    fn alias_generator(&self) -> &Arc<AliasGenerator> {
        self.original.alias_generator()
    }
    fn options(&self) -> Arc<ConfigOptions> {
        Arc::clone(&self.options)
    }
    fn function_registry(&self) -> Option<&dyn FunctionRegistry> {
        self.original.function_registry()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tracks_columns_through_aliases_but_rejects_selective_filters()
    -> datafusion::common::Result<()> {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::datasource::provider_as_source;
        use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};

        let schema = Arc::new(Schema::new(vec![
            Field::new("other", DataType::Int32, false),
            Field::new("phrase", DataType::Utf8, true),
            Field::new("user", DataType::Int64, true),
        ]));
        let input = LogicalPlanBuilder::scan(
            "probe",
            provider_as_source(Arc::new(EmptyTable::new(schema))),
            Some(vec![2, 1]),
        )?
        .project(vec![col("phrase").alias("v"), col("user").alias("g")])?
        .alias("source")?;
        let value = col("source.v");
        for (filter, expected) in [
            (value.clone().not_eq(lit("")), true),
            (
                value
                    .clone()
                    .is_not_null()
                    .and(value.clone().not_eq(lit(""))),
                true,
            ),
            (
                value
                    .clone()
                    .not_eq(lit("a"))
                    .and(value.clone().not_eq(lit("b"))),
                false,
            ),
            (value.clone().eq(lit("term")), false),
            (col("source.g").gt(lit(10_i64)), false),
        ] {
            let plan = input.clone().filter(filter)?.build()?;
            let pair = scan_columns(&plan, &Column::from_name("g"), &Column::from_name("v"))
                .map(|(_, g, v)| (g, v));
            assert_eq!(pair, expected.then_some((2, 1)));
        }
        Ok(())
    }

    #[test]
    fn grouping_columns_are_traced_through_joins_to_their_scans() -> datafusion::common::Result<()>
    {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::datasource::provider_as_source;
        use datafusion::logical_expr::{LogicalPlanBuilder, col};

        let scan = |name: &str, fields: Vec<Field>| {
            LogicalPlanBuilder::scan(
                name,
                provider_as_source(Arc::new(EmptyTable::new(Arc::new(Schema::new(fields))))),
                None,
            )
        };
        let facts = scan(
            "facts",
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("kind", DataType::Utf8, true),
            ],
        )?
        .build()?;
        let dims = scan(
            "dims",
            vec![
                Field::new("other", DataType::Int32, false),
                Field::new("id", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
            ],
        )?
        .alias("d")?
        .build()?;
        let joined = |join_type| -> datafusion::common::Result<LogicalPlan> {
            LogicalPlanBuilder::from(facts.clone())
                .join(
                    dims.clone(),
                    join_type,
                    (vec!["facts.id"], vec!["d.id"]),
                    None,
                )?
                .project(vec![col("d.label").alias("l"), col("facts.kind")])?
                .build()
        };
        let source = |plan: &LogicalPlan, name: &str| {
            scan_column(plan, &Column::from_name(name))
                .map(|(scan, index)| (scan.table_name.table().to_string(), index))
        };
        let inner = joined(JoinType::Inner)?;
        assert_eq!(source(&inner, "l"), Some(("dims".to_string(), 2)));
        assert_eq!(source(&inner, "kind"), Some(("facts".to_string(), 1)));
        let semi = LogicalPlanBuilder::from(facts.clone())
            .join(
                dims,
                JoinType::LeftSemi,
                (vec!["facts.id"], vec!["d.id"]),
                None,
            )?
            .build()?;
        assert_eq!(source(&semi, "kind"), Some(("facts".to_string(), 1)));
        Ok(())
    }

    #[test]
    fn enabling_the_grouped_rule_preserves_the_busy_global_count_setting() {
        use datafusion::optimizer::OptimizerContext;

        let mut options = ConfigOptions::default();
        options.optimizer.enable_single_distinct_to_group_by = false;
        let original = OptimizerContext::new_with_config_options(Arc::new(options));
        let grouped = GroupedConfig::new(&original);
        assert!(
            grouped
                .options()
                .optimizer
                .enable_single_distinct_to_group_by
        );
        assert!(
            !original
                .options()
                .optimizer
                .enable_single_distinct_to_group_by
        );
        assert!(Arc::ptr_eq(
            grouped.alias_generator(),
            original.alias_generator()
        ));
    }

    #[test]
    fn grouping_sets_have_few_groups_of_many_distinct_values_in_a_set_without_many_groups() {
        use datafusion::logical_expr::col;

        let many = |column: &Column| matches!(column.name.as_str(), "id" | "other_id");
        let few_values = Some(col("kind"));
        let many_values = Some(col("other_id"));
        let sets = |sets: Vec<Vec<Expr>>| vec![Expr::GroupingSet(GroupingSet::GroupingSets(sets))];
        let rollup = vec![Expr::GroupingSet(GroupingSet::Rollup(vec![
            col("id"),
            col("kind"),
        ]))];
        assert!(groups_are_many(
            &[col("id"), col("kind")],
            many_values.as_ref(),
            many
        ));
        assert!(!groups_are_many(&[col("kind")], many_values.as_ref(), many));
        // The empty set of `ROLLUP` is one group of every distinct value.
        assert!(groups_are_many(&rollup, few_values.as_ref(), many));
        assert!(!groups_are_many(&rollup, many_values.as_ref(), many));
        assert!(groups_are_many(
            &sets(vec![vec![col("id")], vec![col("id"), col("kind")]]),
            many_values.as_ref(),
            many
        ));
        assert!(!groups_are_many(
            &sets(vec![vec![col("id")], vec![col("kind")]]),
            many_values.as_ref(),
            many
        ));
        let few_groups = vec![Expr::GroupingSet(GroupingSet::Cube(vec![col("kind")]))];
        assert!(!groups_are_many(&few_groups, few_values.as_ref(), many));
    }

    #[test]
    fn groups_are_few_only_when_every_grouping_column_counts_under_a_million() {
        assert!(few_groups(&[Some(9_000)]));
        assert!(few_groups(&[Some(165), Some(1_000)]));
        assert!(!few_groups(&[Some(165), Some(MANY_GROUPS)]));
        assert!(!few_groups(&[Some(165), None]));
        assert!(!few_groups(&[]));
    }

    #[test]
    fn both_domains_must_be_large_and_the_group_counts_sparse() {
        let qualify = |r, g, v| large_sparse_domains(r, g, 8, v, 4);
        let rows = Some(1_000_000_000);
        assert!(qualify(rows, Some(175_000_000), Some(97_000_000)));
        assert!(!qualify(rows, Some(56_810), Some(97_000_000)));
        assert!(!qualify(rows, Some(175_000_000), Some(4_161)));
        assert!(!qualify(rows, Some(15_000_000), Some(97_000_000)));
        assert!(!qualify(rows, None, Some(97_000_000)));
        assert!(!qualify(None, Some(175_000_000), Some(97_000_000)));
        assert!(!qualify(rows, Some(175_000_000), None));
    }
}
