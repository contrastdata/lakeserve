use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, JoinSide, JoinType, NullEquality, Result, ScalarValue, Statistics,
};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::test::exec::StatisticsExec;
use lakeserve_common_datafusion::scan::{ColumnGroupCount, ColumnGroupStatistics};

use crate::statistics::statistics_registry;
use crate::statistics::tests::table;

fn column(plan: &Arc<dyn ExecutionPlan>, index: usize) -> PhysicalExprRef {
    Arc::new(Column::new(plan.schema().field(index).name(), index))
}

/// `plan` filtered to the rows where its column `index` is 1.
fn equals_one(plan: Arc<dyn ExecutionPlan>, index: usize) -> Result<Arc<dyn ExecutionPlan>> {
    let predicate = Arc::new(BinaryExpr::new(
        column(&plan, index),
        Operator::Eq,
        lit(1i64),
    ));
    Ok(Arc::new(FilterExec::try_new(predicate, plan)?))
}

fn join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    keys: &[(usize, usize)],
    join_type: JoinType,
) -> Result<Arc<dyn ExecutionPlan>> {
    let on = keys
        .iter()
        .map(|&(l, r)| (column(&left, l), column(&right, r)))
        .collect();
    Ok(Arc::new(HashJoinExec::try_new(
        left,
        right,
        on,
        None,
        &join_type,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )?))
}

fn estimated_rows(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
    let statistics = StatisticsContext::new_with_registry(statistics_registry())
        .compute_extended(plan.as_ref(), &StatisticsArgs::new())?;
    Ok(statistics.base().num_rows.get_value().copied())
}

fn own_estimated_rows(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
    let statistics = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
    Ok(statistics.num_rows.get_value().copied())
}

#[test]
fn joins_of_filtered_inputs_divide_by_the_key_domain() -> Result<()> {
    // 1000 orders with 3 statuses; 4000 line items of 50 suppliers.
    let orders = equals_one(table("o", 1000, &[1000, 3]), 1)?;
    let lineitem = equals_one(table("l", 4000, &[1000, 50]), 1)?;
    let plan = join(lineitem, orders, &[(0, 0)], JoinType::Inner)?;
    // 80 line items match a third of the orders. The filtered orders' keys hold 333 values,
    // but the line items' keys are drawn from all 1000 orders.
    assert_eq!(estimated_rows(&plan)?, Some(26));
    assert_eq!(own_estimated_rows(&plan)?, Some(80));
    Ok(())
}

#[test]
fn joins_that_can_match_keep_at_least_a_row() -> Result<()> {
    // A hundred of 100,000 orders, and a hundred of their 100,000 line items, each filtered
    // by a column of its own: the domain of the key spreads them so that a tenth of a row
    // matches, which keeps a row rather than none.
    let orders = equals_one(table("o", 100_000, &[100_000, 1000]), 1)?;
    let lineitem = equals_one(table("l", 100_000, &[100_000, 1000]), 1)?;
    let plan = join(lineitem, orders, &[(0, 0)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(1));
    Ok(())
}

#[test]
fn composite_keys_hold_at_most_their_table_rows() -> Result<()> {
    // 80 part suppliers of 20 parts and 10 suppliers, filtered to one supplier; 600 line
    // items of the same parts and suppliers.
    let partsupp = equals_one(table("ps", 80, &[20, 10]), 1)?;
    let lineitem = table("l", 600, &[20, 10]);
    let plan = join(lineitem, partsupp, &[(0, 0), (1, 1)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(60));
    Ok(())
}

#[test]
fn keys_of_a_side_holding_more_values_match_its_combinations() -> Result<()> {
    // 1000 sales lines of 200 tickets and 50 items; 100 returns of lines of 80 of the tickets.
    let sales = table("ss", 1000, &[200, 50]);
    let returns = table("sr", 100, &[80, 50]);
    let plan = join(returns, sales, &[(0, 0), (1, 1)], JoinType::Inner)?;
    // Each return matches the line it returns.
    assert_eq!(estimated_rows(&plan)?, Some(100));
    Ok(())
}

#[test]
fn keys_of_tables_counting_nearly_as_many_values_match_the_fewer_combinations() -> Result<()> {
    // 800 part suppliers of 200 parts and 100 suppliers; 6000 line items of the same parts and
    // suppliers, whose sketch counts the parts a few percent high.
    let partsupp = table("ps", 800, &[200, 100]);
    let lineitem = table("l", 6000, &[204, 100]);
    let plan = join(partsupp, lineitem, &[(0, 0), (1, 1)], JoinType::Inner)?;
    // Each line item matches its part supplier.
    assert_eq!(estimated_rows(&plan)?, Some(6000));
    Ok(())
}

#[test]
fn keys_from_different_relations_are_independent() -> Result<()> {
    // 100 suppliers in 25 nations; 2000 line items of the suppliers, each with a customer
    // of 500 in the same 25 nations.
    let supplier = table("s", 100, &[100, 25]);
    let lineitem = table("l", 2000, &[100, 500]);
    let customer = table("c", 500, &[500, 25]);
    let sold = join(lineitem, customer, &[(1, 0)], JoinType::Inner)?;
    // A line item's supplier is one of 100, and in its customer's nation one time in 25.
    let plan = join(supplier, sold, &[(0, 0), (1, 3)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(2000 / 25));
    Ok(())
}

/// An inner join of `left` and `right` on `keys` that outputs only the columns `projection`.
fn projected_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    keys: &[(usize, usize)],
    projection: Vec<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let on = keys
        .iter()
        .map(|&(l, r)| (column(&left, l), column(&right, r)))
        .collect();
    Ok(Arc::new(HashJoinExec::try_new(
        left,
        right,
        on,
        None,
        &JoinType::Inner,
        Some(projection),
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )?))
}

#[test]
fn keys_of_one_relation_through_a_join_are_correlated() -> Result<()> {
    // 20 parts; 80 part suppliers, each part with 4 of 10 suppliers; 600 line items of the
    // part suppliers' pairs. Above part JOIN partsupp on the part key, keeping the part's
    // key and the supplier's, the part's key holds partsupp's values: both keys of the
    // join with the line items take partsupp's pairs.
    let part = table("p", 20, &[20]);
    let partsupp = table("ps", 80, &[20, 10]);
    let lineitem = table("l", 600, &[20, 10]);
    let parts = projected_join(part, partsupp, &[(0, 0)], vec![0, 2])?;
    let plan = join(parts, lineitem, &[(0, 0), (1, 1)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(600));
    Ok(())
}

#[test]
fn keys_correlated_through_a_relation_hold_its_rows() -> Result<()> {
    // As above, with the supplier's key read from the suppliers joined to partsupp: both keys
    // still take partsupp's 80 pairs, more than either the parts or the suppliers hold.
    let part = table("p", 20, &[20]);
    let partsupp = table("ps", 80, &[20, 10]);
    let supplier = table("s", 10, &[10]);
    let lineitem = table("l", 600, &[20, 10]);
    let parts = projected_join(part, partsupp, &[(0, 0)], vec![0, 2])?;
    let parts = projected_join(parts, supplier, &[(1, 0)], vec![0, 2])?;
    let plan = join(parts, lineitem, &[(0, 0), (1, 1)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(600));
    Ok(())
}

#[test]
fn independent_domains_can_exceed_usize_without_ruling_out_matches() -> Result<()> {
    let rows = 1usize << (usize::BITS / 2);
    let side = |a, b| {
        join(
            table(a, rows, &[rows, rows]),
            table(b, rows, &[rows, rows]),
            &[(0, 0)],
            JoinType::Inner,
        )
    };
    // Each pair of columns comes from a separate table. The odds of a match are
    // 1 / (rows * rows), and there are that many pairs of input rows.
    let joined = join(
        side("a", "b")?,
        side("c", "d")?,
        &[(1, 1), (3, 3)],
        JoinType::Inner,
    )?;
    assert_eq!(estimated_rows(&joined)?, Some(1));
    Ok(())
}

#[test]
fn keys_sharing_a_column_count_it_once() -> Result<()> {
    // As above, with the customers' nations joined: the supplier's nation equals both the
    // customer's and the nation's, which are already equal.
    let supplier = table("s", 100, &[100, 25]);
    let lineitem = table("l", 2000, &[100, 500]);
    let customer = table("c", 500, &[500, 25]);
    let nation = table("n", 25, &[25]);
    let sold = join(lineitem, customer, &[(1, 0)], JoinType::Inner)?;
    let sold = join(sold, nation, &[(3, 0)], JoinType::Inner)?;
    let plan = join(supplier, sold, &[(0, 0), (1, 3), (1, 4)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(2000 / 25));
    Ok(())
}

#[test]
fn semi_joins_keep_the_keys_the_other_side_covers() -> Result<()> {
    // 150 customers; 1000 orders of 100 of them.
    let customer = table("c", 150, &[150]);
    let orders = table("o", 1000, &[100]);
    let semi = join(
        Arc::clone(&customer),
        Arc::clone(&orders),
        &[(0, 0)],
        JoinType::LeftSemi,
    )?;
    assert_eq!(estimated_rows(&semi)?, Some(100));
    let anti = join(customer, orders, &[(0, 0)], JoinType::LeftAnti)?;
    assert_eq!(estimated_rows(&anti)?, Some(50));
    Ok(())
}

#[test]
fn anti_joins_without_key_domains_keep_at_least_half_their_rows() -> Result<()> {
    let orders = table("o", 1000, &[1000]);
    let lineitem = table("l", 4000, &[1000]);
    // Every order has line items.
    let anti = join(orders, lineitem, &[(0, 0)], JoinType::LeftAnti)?;
    assert_eq!(estimated_rows(&anti)?, Some(0));
    // Orders whose keys have no distinct count.
    let schema = Schema::new(vec![Field::new("o0", DataType::Int64, false)]);
    let orders: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(
        Statistics {
            num_rows: Precision::Exact(1000),
            ..Statistics::new_unknown(&schema)
        },
        schema,
    ));
    let anti = join(
        orders,
        table("l", 4000, &[1000]),
        &[(0, 0)],
        JoinType::LeftAnti,
    )?;
    assert_eq!(estimated_rows(&anti)?, Some(500));
    Ok(())
}

#[test]
fn joined_keys_lie_in_the_range_both_sides_hold() -> Result<()> {
    // Keys from 1 to 1000 joined with keys from 1 to 100 lie from 1 to 100 on both sides.
    let statistics = |plan: &Arc<dyn ExecutionPlan>| {
        StatisticsContext::new_with_registry(statistics_registry())
            .compute(plan.as_ref(), &StatisticsArgs::new())
    };
    let hundred = Precision::Inexact(ScalarValue::Int64(Some(100)));
    let inner = join(
        table("a", 5000, &[1000]),
        table("b", 300, &[100]),
        &[(0, 0)],
        JoinType::Inner,
    )?;
    let inner = statistics(&inner)?;
    let columns = &inner.column_statistics;
    assert_eq!(columns[0].max_value, hundred);
    assert_eq!(columns[1].max_value, hundred);
    assert_eq!(columns[0].distinct_count, Precision::Inexact(100));
    let semi = join(
        table("a", 5000, &[1000]),
        table("b", 300, &[100]),
        &[(0, 0)],
        JoinType::LeftSemi,
    )?;
    assert_eq!(statistics(&semi)?.column_statistics[0].max_value, hundred);
    let anti = join(
        table("a", 5000, &[1000]),
        table("b", 300, &[100]),
        &[(0, 0)],
        JoinType::LeftAnti,
    )?;
    assert_eq!(
        statistics(&anti)?.column_statistics[0].max_value,
        Precision::Inexact(ScalarValue::Int64(Some(1000)))
    );
    Ok(())
}

#[test]
fn keys_narrowed_on_both_sides_join_in_the_range_they_hold() -> Result<()> {
    // Two tables of 5000 rows of keys from 1 to 1000, each semi joined with keys from 1 to 100:
    // a tenth of each table's rows remain, of the hundred keys both sides now hold.
    let narrowed = |name| {
        join(
            table(name, 5000, &[1000]),
            table("b", 300, &[100]),
            &[(0, 0)],
            JoinType::LeftSemi,
        )
    };
    let plan = join(narrowed("a")?, narrowed("c")?, &[(0, 0)], JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(500 * 500 / 100));
    Ok(())
}

#[test]
fn join_output_columns_follow_the_estimated_rows() -> Result<()> {
    let orders = equals_one(table("o", 1000, &[1000, 3]), 1)?;
    let lineitem = equals_one(table("l", 4000, &[1000, 50]), 1)?;
    let plan = join(lineitem, orders, &[(0, 0)], JoinType::Inner)?;
    let statistics = StatisticsContext::new_with_registry(statistics_registry())
        .compute(plan.as_ref(), &StatisticsArgs::new())?;
    // 26 rows of four 8-byte columns.
    assert_eq!(statistics.total_byte_size, Precision::Inexact(26 * 8 * 4));
    assert_eq!(
        statistics.column_statistics[0].distinct_count,
        Precision::Inexact(26)
    );
    Ok(())
}

/// A scan of `rows` rows of table `name`, whose string columns `{name}0`, `{name}1`... have no
/// statistics but their null count, as columns of a table without sketches of their values.
fn uncounted(name: &str, rows: usize, columns: usize) -> Arc<dyn ExecutionPlan> {
    let statistics = Statistics {
        num_rows: Precision::Inexact(rows),
        total_byte_size: Precision::Absent,
        column_statistics: (0..columns)
            .map(|_| ColumnStatistics {
                null_count: Precision::Inexact(0),
                ..ColumnStatistics::new_unknown()
            })
            .collect(),
    };
    scan(name, statistics, vec![])
}

/// A scan with a table identity and optional counts of groups of columns.
fn scan(
    name: &str,
    statistics: Statistics,
    groups: Vec<ColumnGroupCount>,
) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(
        (0..statistics.column_statistics.len())
            .map(|index| Field::new(format!("{name}{index}"), DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ));
    let mut file = PartitionedFile::new(format!("{name}.parquet"), 100);
    file.extensions
        .insert_arc(Arc::new(ColumnGroupStatistics::new(
            name.to_string(),
            groups,
            false,
        )));
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(schema)),
    )
    .with_statistics(statistics)
    .with_file(file)
    .build();
    DataSourceExec::from_data_source(config)
}

/// Two columns with a million possible pairs, the first with `nulls` null values.
fn pairs(
    name: &str,
    rows: usize,
    nulls: Option<usize>,
    counted: Option<u64>,
) -> Arc<dyn ExecutionPlan> {
    let statistics = Statistics {
        num_rows: Precision::Inexact(rows),
        total_byte_size: Precision::Absent,
        column_statistics: [nulls, Some(0)]
            .map(|count| ColumnStatistics {
                distinct_count: Precision::Inexact(1_000),
                null_count: count.map_or(Precision::Absent, Precision::Inexact),
                ..ColumnStatistics::new_unknown()
            })
            .to_vec(),
    };
    let groups = counted
        .into_iter()
        .map(|distinct| ColumnGroupCount {
            columns: vec![format!("{name}0"), format!("{name}1")],
            distinct,
        })
        .collect();
    scan(name, statistics, groups)
}

#[test]
fn sparse_pairs_can_share_their_single_values_without_sharing_every_pair() -> Result<()> {
    let left = pairs("views", 10_000, Some(100), None);
    let right = pairs("clicks", 40_000, Some(200), None);
    let on = [(0, 0), (1, 1)];
    for (l, r) in [(left.clone(), right.clone()), (right.clone(), left.clone())] {
        let plan = join(l, r, &on, JoinType::Inner)?;
        // sqrt(40,000 * 1,000,000) = 200,000. The count is symmetric.
        assert_eq!(estimated_rows(&plan)?, Some(2_000));
    }
    // The same column compared twice supplies no new evidence of independent values.
    let repeated = join(
        left.clone(),
        right.clone(),
        &[(0, 0), (1, 1), (1, 1)],
        JoinType::Inner,
    )?;
    assert_eq!(estimated_rows(&repeated)?, Some(40_000));

    // Nulls can match in null-safe equality, so shared values can include nulls.
    let plan = join(left, right, &on, JoinType::Inner)?;
    let Some(hash) = plan.downcast_ref::<HashJoinExec>() else {
        return datafusion::common::internal_err!("expected a hash join");
    };
    let safe = hash
        .builder()
        .with_null_equality(NullEquality::NullEqualsNull)
        .build()?;
    assert_eq!(
        estimated_rows(&(Arc::new(safe) as Arc<dyn ExecutionPlan>))?,
        Some(40_000)
    );
    Ok(())
}

#[test]
fn evidence_for_shared_combinations_keeps_the_containment_estimate() -> Result<()> {
    let left = pairs("views", 10_000, Some(100), None);
    let estimate = |right| {
        estimated_rows(&join(
            left.clone(),
            right,
            &[(0, 0), (1, 1)],
            JoinType::Inner,
        )?)
    };
    // A potential primary key or missing counts on either side.
    for nulls in [Some(0), None] {
        assert_eq!(
            estimate(pairs("clicks", 40_000, nulls, None))?,
            Some(40_000)
        );
    }
    // A self join, even between separate scans of the table.
    assert_eq!(
        estimate(pairs("views", 10_000, Some(100), None))?,
        Some(10_000)
    );
    // A measured group on just one side takes precedence over the single counts.
    assert_eq!(
        estimate(pairs("clicks", 40_000, Some(200), Some(5_000)))?,
        Some(80_000)
    );
    // The larger table can hold all possible pairs.
    assert_eq!(
        estimate(pairs("clicks", 2_000_000, Some(200), None))?,
        Some(2_000_000)
    );
    Ok(())
}

#[test]
fn a_table_joined_with_itself_on_uncounted_columns_is_not_taken_to_join_on_a_key() -> Result<()> {
    // 10,000 customer demographics joined with themselves on their marital status: taken to
    // hold 200 values, not one a row.
    let plan = join(
        uncounted("cd", 10_000, 2),
        uncounted("cd", 10_000, 2),
        &[(0, 0)],
        JoinType::Inner,
    )?;
    assert_eq!(estimated_rows(&plan)?, Some(10_000 * 10_000 / 200));
    // On marital status and education: as many combinations as their values make.
    let plan = join(
        uncounted("cd", 1_000_000, 2),
        uncounted("cd", 100_000, 2),
        &[(0, 0), (1, 1)],
        JoinType::Inner,
    )?;
    assert_eq!(
        estimated_rows(&plan)?,
        Some(1_000_000 * 100_000 / (200 * 200))
    );
    // Grouped by the key on one side, as totals by customer joined with the customers' totals of
    // another year, or on both: as before.
    for (left, right) in [
        (
            group_by_first(uncounted("cd", 10_000, 2))?,
            uncounted("cd", 10_000, 2),
        ),
        (
            group_by_first(uncounted("cd", 10_000, 2))?,
            group_by_first(uncounted("cd", 10_000, 2))?,
        ),
    ] {
        let plan = join(left, right, &[(0, 0)], JoinType::Inner)?;
        assert_eq!(estimated_rows(&plan)?, Some(10_000));
    }
    // Different columns of the table, or columns of different tables, join as before: as if
    // the side with more rows held a value a row.
    for (right, keys) in [
        (uncounted("cd", 10_000, 2), [(0, 1)]),
        (uncounted("c", 10_000, 2), [(0, 0)]),
    ] {
        let plan = join(uncounted("cd", 10_000, 2), right, &keys, JoinType::Inner)?;
        assert_eq!(estimated_rows(&plan)?, Some(10_000));
    }
    Ok(())
}

/// `SELECT {first} FROM input GROUP BY {first}`, of the first column of `input`.
fn group_by_first(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let name = input.schema().field(0).name().clone();
    let group = PhysicalGroupBy::new_single(vec![(column(&input, 0), name)]);
    let schema = input.schema();
    Ok(Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        group,
        vec![],
        vec![],
        input,
        schema,
    )?))
}

/// A join of `left` and `right` on their columns 0, keeping the pairs whose column 1 of `left`
/// compares by `op` with column 1 of `right` plus `offset`.
fn filtered_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    op: Operator,
    offset: i64,
    join_type: JoinType,
) -> Result<Arc<dyn ExecutionPlan>> {
    let filter = |left: PhysicalExprRef, right: PhysicalExprRef| -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(
            left,
            op,
            Arc::new(BinaryExpr::new(right, Operator::Plus, lit(offset))),
        ))
    };
    join_on_filter(left, right, filter, join_type)
}

/// A join of `left` and `right` on their columns 0, keeping the pairs that `filter` of column 1
/// of `left` and column 1 of `right` keeps.
fn join_on_filter(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    filter: impl Fn(PhysicalExprRef, PhysicalExprRef) -> PhysicalExprRef,
    join_type: JoinType,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = Arc::new(Schema::new(vec![
        left.schema().field(1).clone(),
        right.schema().field(1).clone(),
    ]));
    let expression = filter(
        Arc::new(Column::new(schema.field(0).name(), 0)),
        Arc::new(Column::new(schema.field(1).name(), 1)),
    );
    let filter = JoinFilter::new(
        expression,
        vec![
            ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 1,
                side: JoinSide::Right,
            },
        ],
        schema,
    );
    let on = vec![(column(&left, 0), column(&right, 0))];
    Ok(Arc::new(HashJoinExec::try_new(
        left,
        right,
        on,
        Some(filter),
        &join_type,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )?))
}

#[test]
fn join_filters_keep_the_pairs_they_estimate() -> Result<()> {
    // 1000 items of 10 categories priced from 1 to 100, and one average price per category.
    let item = || table("i", 1000, &[10, 100]);
    let average = || table("a", 10, &[10, 100]);
    let rows = |op: Operator, offset: i64, join_type: JoinType| -> Result<Option<usize>> {
        estimated_rows(&filtered_join(item(), average(), op, offset, join_type)?)
    };
    // No price exceeds an average by 200: the join keeps no pair but at least a row.
    assert_eq!(rows(Operator::Gt, 200, JoinType::Inner)?, Some(1));
    assert_eq!(rows(Operator::Lt, 200, JoinType::Inner)?, Some(1000));
    assert_eq!(rows(Operator::Gt, 200, JoinType::LeftSemi)?, Some(1));
    // An outer join keeps the items no pair matches, and an anti join keeps them all, or none
    // when every pair is kept.
    assert_eq!(rows(Operator::Gt, 200, JoinType::Left)?, Some(1000));
    assert_eq!(rows(Operator::Gt, 200, JoinType::LeftAnti)?, Some(1000));
    assert_eq!(rows(Operator::Lt, 200, JoinType::LeftAnti)?, Some(0));
    assert_eq!(rows(Operator::Gt, 200, JoinType::LeftMark)?, Some(1000));
    // About half the prices exceed their category's average.
    let half = rows(Operator::Gt, 0, JoinType::LeftSemi)?.unwrap_or_default();
    assert!((400..=600).contains(&half), "{half}");
    Ok(())
}

#[test]
fn disjunctions_keep_what_their_relations_have_not_kept_already() -> Result<()> {
    let equals = |column: PhysicalExprRef, value: i64| -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(column, Operator::Eq, lit(value)))
    };
    let either = |a: PhysicalExprRef, b: PhysicalExprRef| -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(a, Operator::Or, b))
    };
    let both = |a: PhysicalExprRef, b: PhysicalExprRef| -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(a, Operator::And, b))
    };
    // Items and offers of 10 categories and 100 grades, each filtered to grades 1 and 2, as
    // the planner derives from the join's condition that pairs them by grade.
    let filtered = |plan: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
        let grade = column(&plan, 1);
        let predicate = either(equals(Arc::clone(&grade), 1), equals(grade, 2));
        Ok(Arc::new(FilterExec::try_new(predicate, plan)?))
    };
    let item = filtered(table("i", 100_000, &[10, 100]))?;
    let offer = filtered(table("o", 10_000, &[10, 100]))?;
    let left_rows = estimated_rows(&item)?.unwrap_or_default();
    let right_rows = estimated_rows(&offer)?.unwrap_or_default();
    let pairs = left_rows * right_rows / 10;
    let filter = |i: PhysicalExprRef, o: PhysicalExprRef| {
        either(
            both(equals(Arc::clone(&i), 1), equals(Arc::clone(&o), 1)),
            both(equals(i, 2), equals(o, 2)),
        )
    };
    let inner = join_on_filter(item, offer, filter, JoinType::Inner)?;
    // Of the pairs of the grades both sides kept, about half have equal grades.
    let rows = estimated_rows(&inner)?.unwrap_or_default();
    assert!(
        pairs * 2 / 5 <= rows && rows <= pairs * 3 / 5,
        "{rows} of {pairs}"
    );
    Ok(())
}

#[test]
fn join_filters_that_cannot_be_estimated_keep_most_pairs() -> Result<()> {
    let item = table("i", 1000, &[10, 100]);
    let average = table("a", 10, &[10, 100]);
    // A comparison of a value that no estimate can take, such as a function of a column.
    let filter = |i: PhysicalExprRef, a: PhysicalExprRef| -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(i, Operator::Modulo, lit(7i64))),
            Operator::Gt,
            Arc::new(BinaryExpr::new(a, Operator::Modulo, lit(7i64))),
        ))
    };
    let plan = join_on_filter(item, average, filter, JoinType::Inner)?;
    assert_eq!(estimated_rows(&plan)?, Some(900));
    Ok(())
}
