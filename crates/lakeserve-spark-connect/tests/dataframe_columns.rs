//! The columns of a DataFrame, `df["a"]` and `df["*"]`, in other DataFrames made of it. The
//! expected answers are those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use std::sync::atomic::{AtomicI64, Ordering};

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::aggregate::GroupType;
use lakeserve_spark_connect::spark::connect::expression::ExprType;
use lakeserve_spark_connect::spark::connect::join::JoinType;
use lakeserve_spark_connect::spark::connect::relation::RelType;

const ROWS: &str = "SELECT * FROM VALUES (1, 2, 'x'), (3, 1, 'y'), (3, 5, 'z') AS t(a, b, c)";

/// A DataFrame, whose plan has an ID as in PySpark.
#[derive(Clone)]
struct DataFrame(sc::Relation);

fn expression(expr_type: ExprType) -> sc::Expression {
    sc::Expression {
        common: None,
        expr_type: Some(expr_type),
    }
}

/// An expression of SQL text, in which the names are of no DataFrame.
fn text(expression_text: &str) -> sc::Expression {
    expression(ExprType::ExpressionString(
        sc::expression::ExpressionString {
            expression: expression_text.to_string(),
        },
    ))
}

fn call(function: &str, arguments: Vec<sc::Expression>) -> sc::Expression {
    expression(ExprType::UnresolvedFunction(
        sc::expression::UnresolvedFunction {
            function_name: function.to_string(),
            arguments,
            ..Default::default()
        },
    ))
}

fn alias(value: sc::Expression, name: &str) -> sc::Expression {
    expression(ExprType::Alias(Box::new(sc::expression::Alias {
        expr: Some(Box::new(value)),
        name: vec![name.to_string()],
        metadata: None,
    })))
}

impl DataFrame {
    fn new(mut plan: sc::Relation) -> Self {
        static PLANS: AtomicI64 = AtomicI64::new(0);
        plan.common = Some(sc::RelationCommon {
            plan_id: Some(PLANS.fetch_add(1, Ordering::Relaxed)),
            ..Default::default()
        });
        Self(plan)
    }

    fn rows() -> Self {
        Self::new(sql(ROWS))
    }

    fn of(rel_type: RelType) -> Self {
        Self::new(relation(rel_type))
    }

    fn input(&self) -> Option<Box<sc::Relation>> {
        Some(Box::new(self.0.clone()))
    }

    fn plan_id(&self) -> Option<i64> {
        self.0.common.as_ref().and_then(|common| common.plan_id)
    }

    fn column(&self, name: &str) -> sc::Expression {
        expression(ExprType::UnresolvedAttribute(
            sc::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_string(),
                plan_id: self.plan_id(),
                is_metadata_column: None,
            },
        ))
    }

    fn star(&self) -> sc::Expression {
        expression(ExprType::UnresolvedStar(sc::expression::UnresolvedStar {
            unparsed_target: None,
            plan_id: self.plan_id(),
        }))
    }

    fn select(&self, expressions: Vec<sc::Expression>) -> Self {
        Self::of(RelType::Project(Box::new(sc::Project {
            input: self.input(),
            expressions,
        })))
    }

    fn filter(&self, condition: sc::Expression) -> Self {
        Self::of(RelType::Filter(Box::new(sc::Filter {
            input: self.input(),
            condition: Some(condition),
        })))
    }

    fn sort(&self, column: sc::Expression) -> Self {
        let order = sc::expression::SortOrder {
            child: Some(Box::new(column)),
            direction: 2,
            null_ordering: 2,
        };
        Self::of(RelType::Sort(Box::new(sc::Sort {
            input: self.input(),
            order: vec![order],
            is_global: Some(true),
        })))
    }

    fn group(&self, by: GroupType, key: sc::Expression, aggregate: sc::Expression) -> Self {
        let pivot = (by == GroupType::Pivot).then(|| sc::aggregate::Pivot {
            col: Some(text("c")),
            values: vec![],
        });
        Self::of(RelType::Aggregate(Box::new(sc::Aggregate {
            input: self.input(),
            group_type: by.into(),
            grouping_expressions: vec![key],
            aggregate_expressions: vec![aggregate],
            pivot,
            grouping_sets: vec![],
        })))
    }

    fn join(
        &self,
        other: &Self,
        join_type: JoinType,
        condition: Option<sc::Expression>,
        keys: &[&str],
    ) -> Self {
        Self::of(RelType::Join(Box::new(sc::Join {
            left: self.input(),
            right: other.input(),
            join_condition: condition,
            join_type: join_type.into(),
            using_columns: keys.iter().map(|key| key.to_string()).collect(),
            join_data_type: None,
        })))
    }

    fn join_on(&self, other: &Self, left: sc::Expression, right: sc::Expression) -> Self {
        self.join(other, JoinType::Inner, Some(equal(left, right)), &[])
    }

    fn union(&self, other: &Self) -> Self {
        Self::of(RelType::SetOp(Box::new(sc::SetOperation {
            left_input: self.input(),
            right_input: other.input(),
            set_op_type: sc::set_operation::SetOpType::Union.into(),
            is_all: Some(true),
            ..Default::default()
        })))
    }
}

fn equal(left: sc::Expression, right: sc::Expression) -> sc::Expression {
    call("==", vec![left, right])
}

const UNRESOLVED: &str = "[CANNOT_RESOLVE_DATAFRAME_COLUMN]";
const AMBIGUOUS: &str = "[AMBIGUOUS_COLUMN_REFERENCE]";

/// Asserts the rows of each DataFrame in any order, or the start of the error if it is the only
/// expected text and starts with `[`.
async fn assert_answers(client: &mut Client, cases: Vec<(&str, DataFrame, &[&str])>) {
    for (case, data, expected) in cases {
        match client.rows(data.0).await {
            Ok(mut rows) => {
                rows.sort();
                assert_eq!(rows, expected, "{case}");
            }
            Err(error) => assert!(
                expected.len() == 1 && expected[0].starts_with('[') && error.contains(expected[0]),
                "{case}: {error}"
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn columns_of_a_dataframe_are_found_in_those_made_of_it() {
    with_client(|mut client| async move {
        let d = DataFrame::rows();
        let sum = || alias(call("sum", vec![d.column("b")]), "b");
        let by = |by| d.group(by, text("a"), sum());
        let grouped = by(GroupType::Groupby);
        let bigger = |column| call(">", vec![column, text("2")]);
        let renamed = d.select(vec![alias(d.column("a"), "b"), d.column("c")]);
        let cases: Vec<(&str, DataFrame, &[&str])> = vec![
            (
                "key",
                grouped.select(vec![d.column("a"), text("b")]),
                &["1|2", "3|6"],
            ),
            (
                "aggregate",
                grouped.select(vec![d.column("b")]),
                &[UNRESOLVED],
            ),
            (
                "rollup",
                by(GroupType::Rollup).select(vec![d.column("a")]),
                &[UNRESOLVED],
            ),
            (
                "pivot",
                by(GroupType::Pivot).select(vec![d.column("a")]),
                &["1", "3"],
            ),
            (
                "computed key",
                d.group(GroupType::Groupby, alias(text("a + 1"), "a"), sum())
                    .select(vec![d.column("a")]),
                &[UNRESOLVED],
            ),
            ("alias", renamed.select(vec![d.column("b")]), &[UNRESOLVED]),
            (
                "kept",
                renamed.select(vec![d.column("c")]),
                &["x", "y", "z"],
            ),
            (
                "union",
                d.union(&d).select(vec![d.column("a")]),
                &[UNRESOLVED],
            ),
            (
                "other",
                d.select(vec![DataFrame::rows().column("a")]),
                &[UNRESOLVED],
            ),
            // Sorts and filters look for the DataFrame's column, and then for the name.
            (
                "filter of a sum",
                grouped.filter(bigger(d.column("b"))),
                &["3|6"],
            ),
            (
                "filter below",
                renamed.filter(bigger(d.column("b"))),
                &["3|z"],
            ),
            (
                "filter of a union",
                d.union(&d).filter(bigger(d.column("a"))),
                &[UNRESOLVED],
            ),
        ];
        assert_answers(&mut client, cases).await;
        let sorted = grouped.sort(d.column("b"));
        assert_eq!(client.rows(sorted.0).await.unwrap(), ["3|6", "1|2"]);
        // A grouping keeps its keys, and a sort can only name those and what an aggregate reads.
        let input = "FROM VALUES (1, 2), (3, 4) AS t(a, b) GROUP BY";
        let cases = [
            (
                "a + 1 ORDER BY (a + 1) * 2 DESC, max(b)",
                Ok(vec!["4", "2"]),
            ),
            ("a ORDER BY a DESC", Ok(vec!["4", "2"])),
            ("a + 1 ORDER BY a", Err("with name `a` cannot be resolved")),
            ("a ORDER BY b", Err("with name `b` cannot be resolved")),
        ];
        for (rest, expected) in cases {
            let rows = client
                .rows(sql(&format!("SELECT sum(b) AS x {input} {rest}")))
                .await;
            match (rows, expected) {
                (Ok(rows), Ok(expected)) => assert_eq!(rows, expected, "{rest}"),
                (Err(error), Err(expected)) => {
                    assert!(error.contains(expected), "{rest}: {error}")
                }
                (rows, _) => unreachable!("{rest}: {rows:?}"),
            }
        }

        client
            .run(&["SET spark.sql.analyzer.strictDataFrameColumnResolution = false"])
            .await;
        let cases: Vec<(&str, DataFrame, &[&str])> = vec![
            (
                "aggregate",
                grouped.select(vec![d.column("b")]),
                &["2", "6"],
            ),
            (
                "alias",
                renamed.select(vec![d.column("b")]),
                &["1", "3", "3"],
            ),
            (
                "union",
                d.union(&d).select(vec![d.column("a")]),
                &[UNRESOLVED],
            ),
        ];
        assert_answers(&mut client, cases).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_prefers_the_columns_of_its_own_inputs() {
    with_client(|mut client| async move {
        let d = DataFrame::rows();
        let part = d.filter(text("b > 1"));
        let sums = d.group(
            GroupType::Groupby,
            text("a"),
            alias(call("max", vec![text("b")]), "m"),
        );
        let with_part = d.join_on(&part, d.column("b"), part.column("b"));
        let with_sums = sums.join_on(&d, d.column("a"), sums.column("a"));
        let range = DataFrame::new(sql("SELECT * FROM range(3) AS r(a)"));
        let cases: Vec<(&str, DataFrame, &[&str])> = vec![
            ("left", with_part.clone(), &["1|2|x|1|2|x", "3|5|z|3|5|z"]),
            (
                "right",
                with_sums.select(vec![sums.column("m"), d.column("b"), sums.column("a")]),
                &["2|2|1", "5|1|3", "5|5|3"],
            ),
            ("both", with_part.select(vec![d.column("b")]), &[AMBIGUOUS]),
            (
                "nested",
                with_sums.select(vec![d.column("a")]),
                &[AMBIGUOUS],
            ),
            (
                "itself",
                d.join_on(&d, d.column("a"), d.column("a")),
                &[AMBIGUOUS],
            ),
            (
                "cross join by a key",
                d.join(&range, JoinType::Cross, None, &["a"])
                    .select(vec![d.column("a"), d.column("b")]),
                &["1|2"],
            ),
            (
                "cross join with a condition",
                d.join(
                    &range,
                    JoinType::Cross,
                    Some(equal(d.column("b"), range.column("a"))),
                    &[],
                ),
                &["1|2|x|2", "3|1|y|1"],
            ),
        ];
        assert_answers(&mut client, cases).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_star_of_a_dataframe_has_all_its_columns() {
    with_client(|mut client| async move {
        let d = DataFrame::rows();
        let other = DataFrame::new(sql("SELECT 1 AS a, 7 AS k"));
        let on = d.join_on(&other, d.column("a"), other.column("a"));
        let by_key = d.join(&other, JoinType::Inner, None, &["a"]);
        let twice = d.join_on(&d.filter(text("true")), d.column("a"), text("1"));
        let more = d.select(vec![alias(text("0"), "z"), text("*")]);
        let cases: Vec<(&str, DataFrame, &[&str])> = vec![
            (
                "more",
                more.select(vec![d.star()]),
                &["1|2|x", "3|1|y", "3|5|z"],
            ),
            (
                "right",
                on.select(vec![other.star(), d.column("b")]),
                &["1|7|2"],
            ),
            ("key", by_key.select(vec![d.star()]), &["1|2|x"]),
            ("hidden key", by_key.select(vec![other.star()]), &["1|7"]),
            (
                "arguments",
                on.select(vec![call("struct", vec![d.star()])]),
                &["{a: 1, b: 2, c: x}"],
            ),
            (
                "fewer",
                d.select(vec![text("a")]).select(vec![d.star()]),
                &[UNRESOLVED],
            ),
            ("another", d.select(vec![other.star()]), &[UNRESOLVED]),
            ("twice", twice.select(vec![d.star()]), &[AMBIGUOUS]),
        ];
        assert_answers(&mut client, cases).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_view_has_the_columns_of_its_dataframe() {
    with_client(|mut client| async move {
        let d = DataFrame::rows();
        let view = d.select(vec![d.column("a"), alias(text("b + 1"), "b")]);
        let command =
            sc::command::CommandType::CreateDataframeView(sc::CreateDataFrameViewCommand {
                input: Some(view.0),
                name: "of_dataframe".to_string(),
                is_global: false,
                replace: true,
            });
        let command = sc::Command {
            command_type: Some(command),
        };
        client
            .execute(sc::plan::OpType::Command(command))
            .await
            .unwrap();
        let view = DataFrame::new(sql("SELECT * FROM of_dataframe"));
        let cases: Vec<(&str, DataFrame, &[&str])> = vec![
            (
                "kept",
                view.select(vec![d.column("a"), text("b")]),
                &["1|3", "3|2", "3|6"],
            ),
            ("computed", view.select(vec![d.column("b")]), &[UNRESOLVED]),
        ];
        assert_answers(&mut client, cases).await;
    })
    .await;
}
