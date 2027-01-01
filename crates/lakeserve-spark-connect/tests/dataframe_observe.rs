//! `df.observe`. The expected answers are those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::expression::literal::LiteralType;
use lakeserve_spark_connect::spark::connect::expression::{ExprType, ExpressionString, Literal};
use lakeserve_spark_connect::spark::connect::relation::RelType;

const TEN: &str = "SELECT id, id * 2 AS v FROM range(10)";

fn observe(input: sc::Relation, name: &str, metrics: &[&str]) -> sc::Relation {
    let metrics = metrics.iter().map(|metric| sc::Expression {
        common: None,
        expr_type: Some(ExprType::ExpressionString(ExpressionString {
            expression: (*metric).to_string(),
        })),
    });
    let metrics = metrics.collect();
    sc::Relation {
        common: Some(sc::RelationCommon {
            plan_id: Some(7),
            ..Default::default()
        }),
        rel_type: Some(RelType::CollectMetrics(Box::new(sc::CollectMetrics {
            input: Some(Box::new(input)),
            name: name.to_string(),
            metrics,
        }))),
    }
}

fn filter(input: sc::Relation, condition: &str) -> sc::Relation {
    let condition = sc::Expression {
        common: None,
        expr_type: Some(ExprType::ExpressionString(ExpressionString {
            expression: condition.to_string(),
        })),
    };
    relation(RelType::Filter(Box::new(sc::Filter {
        input: Some(Box::new(input)),
        condition: Some(condition),
    })))
}

fn limit(input: sc::Relation, limit: i32) -> sc::Relation {
    relation(RelType::Limit(Box::new(sc::Limit {
        input: Some(Box::new(input)),
        limit,
    })))
}

/// Both inputs next to each other.
fn union(left: sc::Relation, right: sc::Relation) -> sc::Relation {
    relation(RelType::SetOp(Box::new(sc::SetOperation {
        left_input: Some(Box::new(left)),
        right_input: Some(Box::new(right)),
        set_op_type: sc::set_operation::SetOpType::Union.into(),
        is_all: Some(true),
        ..Default::default()
    })))
}

fn text(value: &Literal) -> String {
    let join = |values: &[Literal]| values.iter().map(text).collect::<Vec<_>>().join(",");
    match value.literal_type.as_ref().unwrap() {
        LiteralType::Null(_) => "null".to_string(),
        LiteralType::Long(x) => x.to_string(),
        LiteralType::Integer(x) => x.to_string(),
        LiteralType::Double(x) => format!("{x:?}"),
        LiteralType::String(x) => x.clone(),
        LiteralType::Decimal(x) => format!("{} of {:?}.{:?}", x.value, x.precision, x.scale),
        LiteralType::Array(x) => format!("[{}]", join(&x.elements)),
        LiteralType::Map(x) => format!("{{{}:{}}}", join(&x.keys), join(&x.values)),
        LiteralType::Struct(x) => format!("({})", join(&x.elements)),
        other => format!("{other:?}"),
    }
}

/// The metrics that come with the rows of `input`, or the message of the error.
async fn observed(client: &mut Client, input: sc::Relation) -> Result<Vec<String>, String> {
    let responses = client.responses(input).await?;
    let metrics = responses.iter().flat_map(|x| &x.observed_metrics);
    let metrics = metrics.map(|metrics| {
        assert_eq!(metrics.plan_id, 7);
        let values = metrics.keys.iter().zip(&metrics.values);
        let values = values.map(|(key, value)| format!(" {key}={}", text(value)));
        format!("{}:{}", metrics.name, values.collect::<String>())
    });
    Ok(metrics.collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_come_with_the_rows() {
    with_client(async |mut client| {
        let client = &mut client;
        let ten = || observe(sql(TEN), "o", &["count(1) AS n", "max(v) AS mx"]);
        assert_eq!(client.rows(ten()).await.unwrap().len(), 10);
        assert_eq!(observed(client, ten()).await.unwrap(), ["o: n=10 mx=18"]);

        // What follows does not change what was observed.
        let few = filter(ten(), "id > 5");
        assert_eq!(client.rows(few.clone()).await.unwrap().len(), 4);
        assert_eq!(observed(client, few).await.unwrap(), ["o: n=10 mx=18"]);
        // What comes before does.
        let few = observe(filter(sql(TEN), "id > 5"), "o", &["count(1) AS n"]);
        assert_eq!(observed(client, few).await.unwrap(), ["o: n=4"]);

        let none = observe(
            filter(sql(TEN), "id < 0"),
            "o",
            &["count(1) AS n", "max(v)"],
        );
        assert_eq!(
            observed(client, none).await.unwrap(),
            ["o: n=0 max(v)=null"]
        );

        client
            .run(&["CREATE TEMPORARY VIEW ten AS SELECT id, id * 2 AS v FROM range(10)"])
            .await;
        let view = observe(sql("SELECT * FROM ten"), "o", &["sum(v) AS s"]);
        assert_eq!(observed(client, view).await.unwrap(), ["o: s=90"]);

        // Two points of a query, and the same one twice.
        let two = observe(filter(ten(), "id > 3"), "p", &["count(1) AS n"]);
        let found = observed(client, two).await.unwrap();
        assert_eq!(found, ["p: n=6", "o: n=10 mx=18"]);
        let twice = observed(client, union(ten(), ten())).await.unwrap();
        assert_eq!(twice, ["o: n=10 mx=18"]);

        // A limit stops the rows early, and the metrics are over those read until then.
        let first = observed(client, limit(ten(), 1)).await.unwrap();
        assert_eq!(first.len(), 1, "{first:?}");
        // None are read for nothing.
        let nothing = observed(client, limit(ten(), 0)).await.unwrap();
        assert_eq!(nothing, [""; 0]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_are_any_expressions_of_aggregates() {
    with_client(async |mut client| {
        let client = &mut client;
        let metrics = [
            "max(v) - min(v) AS r",
            "7 AS c",
            "sum(if(v > 4, 1, 0)) AS e",
            "avg(v) + 1",
            "count(1)",
            "(SELECT 1) AS s",
            "sum(CAST(v AS DECIMAL(5, 1))) AS d",
        ];
        let found = observed(client, observe(sql(TEN), "o", &metrics)).await;
        let expected = "o: r=18 c=7 e=7 (avg(v) + 1)=10.0 count(1)=10 s=1 \
                        d=90.0 of Some(15).Some(1)";
        assert_eq!(found.unwrap(), [expected]);

        let nested = "SELECT * FROM VALUES (1, 'a') AS t(a, b)";
        let metrics = [
            "collect_list(a) AS l",
            "max(struct(a, b)) AS s",
            "first(map(b, a)) AS m",
            "first(array(named_struct('x', a))) AS x",
        ];
        let found = observed(client, observe(sql(nested), "o", &metrics)).await;
        assert_eq!(found.unwrap(), ["o: l=[1] s=(1,a) m={a:1} x=[(1)]"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn other_metrics_are_refused() {
    with_client(async |mut client| {
        let client = &mut client;
        for (metric, expected) in [
            (
                "v",
                "[INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE] Invalid observed \
                 metrics. Attribute \"v\" can only be used as an argument to an aggregate \
                 function.",
            ),
            ("v + max(v)", "NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE"),
            ("max(v) OVER ()", "WINDOW_EXPRESSIONS_UNSUPPORTED"),
            ("max(max(v))", "NESTED_AGGREGATES_UNSUPPORTED"),
            (
                "max(rand()) < 2",
                "NON_AGGREGATE_FUNC_ARG_IS_NON_DETERMINISTIC",
            ),
            ("max(zz)", "zz"),
            // The query fails with its metrics.
            ("max(1 / (v - 4))", "Division by zero"),
        ] {
            let error = observed(client, observe(sql(TEN), "o", &[metric])).await;
            let error = error.unwrap_err();
            assert!(error.contains(expected), "{metric}: {error}");
        }

        let other = observe(sql(TEN), "o", &["max(v)"]);
        let both = union(observe(sql(TEN), "o", &["count(1)"]), other);
        let error = observed(client, both).await.unwrap_err();
        assert!(error.contains("[DUPLICATED_METRICS_NAME]"), "{error}");
    })
    .await;
}
