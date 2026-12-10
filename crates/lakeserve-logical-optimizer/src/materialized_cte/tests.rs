#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::functions_aggregate::sum::sum;
use datafusion::logical_expr::{
    JoinType, LogicalPlanBuilder, MaterializedCteScan, col, lit, table_scan,
};

use super::*;

fn sales() -> LogicalPlanBuilder {
    let schema = Schema::new(vec![
        Field::new("year", DataType::Int32, false),
        Field::new("channel", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]);
    table_scan(Some("sales"), &schema, None).unwrap()
}

/// The totals of each year and channel, as a CTE `totals` has them.
fn totals() -> Arc<LogicalPlan> {
    Arc::new(
        sales()
            .aggregate(
                vec![col("year"), col("channel")],
                vec![sum(col("amount")).alias("total")],
            )
            .unwrap()
            .alias("totals")
            .unwrap()
            .build()
            .unwrap(),
    )
}

fn scan(id: MaterializedCteId, body: &LogicalPlan) -> LogicalPlanBuilder {
    LogicalPlanBuilder::from(LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
        MaterializedCteScan::new(id, "totals", Arc::clone(body.schema())),
    )))
}

/// A query that reads `totals` twice, each reference renamed, filtered by `filters`.
fn self_join(id: MaterializedCteId, body: &LogicalPlan, filters: [Option<Expr>; 2]) -> LogicalPlan {
    let [left, right] = filters.map(|filter| {
        let reference = scan(id, body);
        match filter {
            Some(filter) => reference.filter(filter).unwrap(),
            None => reference,
        }
    });
    let left = left.alias("a").unwrap();
    let right = right.alias("b").unwrap();
    left.join(
        right.build().unwrap(),
        JoinType::Inner,
        (vec!["a.channel"], vec!["b.channel"]),
        None,
    )
    .unwrap()
    .build()
    .unwrap()
}

fn year(value: i32) -> Expr {
    col("totals.year").eq(lit(value))
}

fn channel(value: &str) -> Expr {
    col("totals.channel").eq(lit(value))
}

#[test]
fn an_aggregation_under_projections_and_windows_or_a_union_of_them_is_worth_materializing() {
    assert!(worth_materializing(&totals()));
    let union = LogicalPlanBuilder::from(totals().as_ref().clone())
        .union(totals().as_ref().clone())
        .unwrap()
        .project(vec![col("year")])
        .unwrap()
        .build()
        .unwrap();
    assert!(worth_materializing(&union));
    let scan = sales()
        .filter(col("year").gt(lit(2000)))
        .unwrap()
        .build()
        .unwrap();
    assert!(!worth_materializing(&scan));
    let join = sales()
        .alias("s")
        .unwrap()
        .join(
            sales().alias("t").unwrap().build().unwrap(),
            JoinType::Inner,
            (vec!["s.year"], vec!["t.year"]),
            None,
        )
        .unwrap()
        .aggregate(vec![col("s.year")], Vec::<Expr>::new())
        .unwrap()
        .project(vec![col("s.year")])
        .unwrap()
        .build()
        .unwrap();
    assert!(worth_materializing(&join));
    let union_with_scan = LogicalPlanBuilder::from(totals().as_ref().clone())
        .project(vec![col("year")])
        .unwrap()
        .union(sales().project(vec![col("year")]).unwrap().build().unwrap())
        .unwrap()
        .build()
        .unwrap();
    assert!(!worth_materializing(&union_with_scan));
}

#[test]
fn a_cte_is_materialized_for_two_scans_and_put_in_place_of_one() -> Result<()> {
    let body = totals();
    let id = MaterializedCteId::next();
    let twice = self_join(id, &body, [None, None]);
    let declared = declare(twice, id, "totals", Arc::clone(&body))?;
    assert!(matches!(
        declared,
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
    ));
    let once = scan(id, &body).filter(year(2001))?.build()?;
    let declared = declare(once, id, "totals", Arc::clone(&body))?;
    assert_eq!(count_scans(&declared, id)?, 0);
    assert_eq!(declared.inputs()[0], body.as_ref());
    Ok(())
}

#[test]
fn the_body_reads_within_the_filters_of_its_references() -> Result<()> {
    let body = totals();
    let id = MaterializedCteId::next();
    let plan = self_join(
        id,
        &body,
        [
            Some(year(2001).and(channel("store"))),
            Some(year(2002).and(channel("store"))),
        ],
    );
    let declared = declare(plan, id, "totals", Arc::clone(&body))?;
    // The plan is its own optimization: the filters are above the scans already.
    let revised = revise(&declared, &declared)?.expect("revised");
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = &revised else {
        panic!("not materialized: {revised}");
    };
    let LogicalPlan::Filter(filter) = cte.cte.as_ref() else {
        panic!("the body has no filter: {}", cte.cte);
    };
    let expected = conjunction([
        year(2001).or(year(2002)),
        channel("store"),
        year(2001)
            .and(channel("store"))
            .or(year(2002).and(channel("store"))),
    ])
    .expect("a conjunction");
    assert_eq!(filter.predicate, expected);
    Ok(())
}

#[test]
fn a_reference_reads_through_projections_of_the_columns_of_the_cte() -> Result<()> {
    let body = totals();
    let id = MaterializedCteId::next();
    // SELECT year AS y, total FROM totals WHERE y = ..., as the optimizer leaves a reference.
    let reference = |value: i32| {
        scan(id, &body)
            .project(vec![col("totals.year").alias("y"), col("totals.total")])
            .unwrap()
            .filter(col("y").eq(lit(value)))
            .unwrap()
            .build()
            .unwrap()
    };
    let plan = LogicalPlanBuilder::from(reference(2001))
        .alias("a")?
        .cross_join(
            LogicalPlanBuilder::from(reference(2002))
                .alias("b")?
                .build()?,
        )?
        .build()?;
    let declared = declare(plan, id, "totals", Arc::clone(&body))?;
    let revised = revise(&declared, &declared)?.expect("revised");
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = &revised else {
        panic!("not materialized: {revised}");
    };
    let LogicalPlan::Filter(filter) = cte.cte.as_ref() else {
        panic!("the body has no filter: {}", cte.cte);
    };
    assert_eq!(filter.predicate, year(2001).or(year(2002)));
    Ok(())
}

#[test]
fn a_reference_without_a_filter_leaves_the_body_whole() -> Result<()> {
    let body = totals();
    let id = MaterializedCteId::next();
    let plan = self_join(id, &body, [Some(year(2001)), None]);
    let declared = declare(plan, id, "totals", Arc::clone(&body))?;
    assert!(revise(&declared, &declared)?.is_none());
    Ok(())
}

#[test]
fn references_that_read_the_same_rows_or_one_reference_read_copies() -> Result<()> {
    let body = totals();
    for filters in [[Some(year(2001)), Some(year(2001))], [None, None]] {
        let id = MaterializedCteId::next();
        let declared = declare(
            self_join(id, &body, filters),
            id,
            "totals",
            Arc::clone(&body),
        )?;
        let revised = revise(&declared, &declared)?.expect("revised");
        assert_eq!(count_scans(&revised, id)?, 0, "{revised}");
        assert!(!revised.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?);
    }
    // The optimizer removed a reference.
    let id = MaterializedCteId::next();
    let declared = declare(
        self_join(id, &body, [Some(year(2001)), Some(year(2002))]),
        id,
        "totals",
        Arc::clone(&body),
    )?;
    let optimized = scan(id, &body).filter(year(2001))?.build()?;
    let revised = revise(&declared, &optimized)?.expect("revised");
    assert_eq!(count_scans(&revised, id)?, 0, "{revised}");
    Ok(())
}

#[test]
fn a_cte_in_the_scope_of_one_put_back_is_revised_too() -> Result<()> {
    let body = totals();
    let (outer, inner) = (MaterializedCteId::next(), MaterializedCteId::next());
    // The inner CTE's references read the same rows; the outer CTE's, the inner one's body.
    let inner_body = Arc::new(self_join(
        outer,
        &body,
        [Some(year(2001)), Some(year(2001))],
    ));
    let plan = LogicalPlanBuilder::from(scan(inner, &inner_body).build()?)
        .alias("x")?
        .cross_join(scan(inner, &inner_body).alias("y")?.build()?)?
        .build()?;
    let declared = declare(plan, inner, "inner", Arc::clone(&inner_body))?;
    let declared = declare(declared, outer, "totals", Arc::clone(&body))?;
    let revised = revise(&declared, &declared)?.expect("revised");
    assert!(
        !revised.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{revised}"
    );
    Ok(())
}

#[test]
fn volatile_and_subquery_conjuncts_do_not_filter_the_body() {
    let volatile = Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
        datafusion::functions::math::random(),
        vec![],
    ))
    .gt(lit(0.5));
    assert!(!usable(&volatile));
    assert_eq!(within(&[vec![volatile.clone()], vec![year(2001)]]), None);
    assert_eq!(
        within(&[vec![volatile, year(2002)], vec![year(2001)]]),
        Some(year(2002).or(year(2001)))
    );
}

#[test]
fn a_reference_that_filters_on_a_computed_value_reads_a_copy() -> Result<()> {
    let body = totals();
    let id = MaterializedCteId::next();
    let positive = col("totals.total").gt(lit(0i64));
    let plan = self_join(
        id,
        &body,
        [Some(year(2001).and(positive)), Some(year(2002))],
    );
    let declared = declare(plan, id, "totals", Arc::clone(&body))?;
    let revised = revise(&declared, &declared)?.expect("revised");
    assert_eq!(count_scans(&revised, id)?, 0, "{revised}");
    Ok(())
}

#[test]
fn the_columns_a_body_groups_by_pass_projections_unions_and_constants() {
    let grouped = |plan: &LogicalPlan| {
        let mut names = group_columns(plan)
            .into_iter()
            .map(|column| column.name)
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    assert_eq!(grouped(&totals()), ["channel", "year"]);
    let branch = |channel: &str| {
        LogicalPlanBuilder::from(totals().as_ref().clone())
            .project(vec![
                col("year"),
                (col("year") + lit(1)).alias("next"),
                col("total"),
                lit(channel.to_string()).alias("kind"),
            ])
            .unwrap()
            .build()
            .unwrap()
    };
    let union = LogicalPlanBuilder::from(branch("s"))
        .union(branch("c"))
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(grouped(&union), ["kind", "next", "year"]);
}

#[test]
fn the_analyzer_revises_a_cte_by_the_filters_pushed_down_to_its_references() -> Result<()> {
    let rule = ReviseMaterializedCtes::new(crate::default_analyzer_rules());
    let config = ConfigOptions::default();
    let body = totals();
    // The filters of the query above the join of the references, which the probe of the rule
    // takes to their scans.
    let filtered = |predicate: Expr| -> Result<LogicalPlan> {
        let id = MaterializedCteId::next();
        let plan = LogicalPlanBuilder::from(self_join(id, &body, [None, None]))
            .filter(predicate)?
            .build()?;
        rule.analyze(declare(plan, id, "totals", Arc::clone(&body))?, &config)
    };
    let years = col("a.year").eq(lit(2001)).and(col("b.year").eq(lit(2002)));
    let revised = filtered(years)?;
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = &revised else {
        panic!("not materialized: {revised}");
    };
    let LogicalPlan::Filter(filter) = cte.cte.as_ref() else {
        panic!("the body has no filter: {}", cte.cte);
    };
    assert_eq!(filter.predicate, year(2001).or(year(2002)));
    // A filter on a total that the body computes leaves a copy of the body for each reference.
    let totals = col("a.total")
        .gt(lit(0i64))
        .and(col("b.year").eq(lit(2002)));
    let revised = filtered(totals)?;
    assert!(!declares_ctes(&revised)?, "materialized: {revised}");
    Ok(())
}
