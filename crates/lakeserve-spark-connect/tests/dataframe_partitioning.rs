//! `df.repartitionByRange`, `df.repartitionById` and `df.zipWithIndex`. The expected answers are
//! those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::expression::sort_order::{
    NullOrdering, SortDirection,
};
use lakeserve_spark_connect::spark::connect::expression::{
    DirectShufflePartitionId, ExprType, ExpressionString, SortOrder,
};
use lakeserve_spark_connect::spark::connect::relation::RelType;

fn wrapped(expr_type: ExprType) -> sc::Expression {
    sc::Expression {
        common: None,
        expr_type: Some(expr_type),
    }
}

fn expression(text: &str) -> sc::Expression {
    wrapped(ExprType::ExpressionString(ExpressionString {
        expression: text.to_string(),
    }))
}

fn order(text: &str, descending: bool) -> sc::Expression {
    let (direction, nulls) = if descending {
        (SortDirection::Descending, NullOrdering::SortNullsLast)
    } else {
        (SortDirection::Ascending, NullOrdering::SortNullsFirst)
    };
    wrapped(ExprType::SortOrder(Box::new(SortOrder {
        child: Some(Box::new(expression(text))),
        direction: direction.into(),
        null_ordering: nulls.into(),
    })))
}

fn id(text: &str) -> sc::Expression {
    wrapped(ExprType::DirectShufflePartitionId(Box::new(
        DirectShufflePartitionId {
            child: Some(Box::new(expression(text))),
        },
    )))
}

/// Each partition and its values of `value`, which are in order.
fn partitions(input: &str, count: i32, keys: Vec<sc::Expression>, value: &str) -> sc::Relation {
    let input = relation(RelType::RepartitionByExpression(Box::new(
        sc::RepartitionByExpression {
            input: Some(Box::new(sql(input))),
            partition_exprs: keys,
            num_partitions: Some(count),
        },
    )));
    let input = select(
        input,
        &["spark_partition_id() AS p", &format!("{value} AS v")],
    );
    let input = select(input, &["concat(p, ':', v) AS r"]);
    select(input, &["array_join(array_sort(collect_list(r)), ' ')"])
}

fn select(input: sc::Relation, expressions: &[&str]) -> sc::Relation {
    relation(RelType::Project(Box::new(sc::Project {
        input: Some(Box::new(input)),
        expressions: expressions.iter().map(|text| expression(text)).collect(),
    })))
}

async fn gives(client: &mut Client, input: sc::Relation, expected: &str) {
    assert_eq!(client.rows(input).await.unwrap(), [expected]);
}

const SIX: &str = "SELECT id FROM range(6)";

#[tokio::test]
async fn rows_are_in_partitions_by_range() {
    with_client(|mut client| async move {
        let client = &mut client;
        // The number of partitions that is given counts, and not that of the session.
        client.run(&["SET spark.sql.shuffle.partitions = 7"]).await;
        let ranges = partitions(SIX, 2, vec![order("id", false)], "id");
        gives(client, ranges, "0:0 0:1 0:2 1:3 1:4 1:5").await;
        let ranges = partitions(SIX, 2, vec![order("id", true)], "id");
        gives(client, ranges, "0:3 0:4 0:5 1:0 1:1 1:2").await;
        let ranges = partitions(SIX, 1, vec![order("id", true)], "id");
        gives(client, ranges, "0:0 0:1 0:2 0:3 0:4 0:5").await;

        // Equal keys are in one partition, and fewer keys than partitions leave some empty.
        let input = "SELECT * FROM VALUES ('a', 1), ('b', 2), ('a', 3) AS t(a, b)";
        let ranges = partitions(input, 5, vec![order("a", false)], "a");
        gives(client, ranges, "0:a 0:a 1:b").await;
        // NULLs are where the order has them.
        let input = "SELECT * FROM VALUES (NULL), (3), (1), (2) AS t(a)";
        let ranges = partitions(
            input,
            2,
            vec![order("a", false)],
            "coalesce(string(a), 'null')",
        );
        gives(client, ranges, "0:1 0:null 1:2 1:3").await;
        let ranges = partitions(
            input,
            2,
            vec![order("a", true)],
            "coalesce(string(a), 'null')",
        );
        gives(client, ranges, "0:2 0:3 1:1 1:null").await;
        // More than one key, and no rows.
        let input = "SELECT id % 2 AS a, id AS b FROM range(8)";
        let keys = vec![order("a", true), order("b", false)];
        let ranges = partitions(input, 4, keys, "b");
        gives(client, ranges, "0:1 0:3 1:5 1:7 2:0 2:2 3:4 3:6").await;
        let none = partitions("SELECT id FROM range(0)", 4, vec![order("id", true)], "id");
        gives(client, none, "").await;
    })
    .await;
}

#[tokio::test]
async fn a_query_can_give_the_partition_of_a_row() {
    with_client(|mut client| async move {
        let client = &mut client;
        let ids = partitions(SIX, 3, vec![id("CAST(id AS INT)")], "id");
        gives(client, ids, "0:0 0:3 1:1 1:4 2:2 2:5").await;
        // The number of partitions is added to a negative remainder.
        let ids = partitions(SIX, 3, vec![id("CAST(id - 2 AS INT)")], "id");
        gives(client, ids, "0:2 0:5 1:0 1:3 2:1 2:4").await;
        let ids = partitions(SIX, 3, vec![id("CAST(NULL AS INT)")], "id");
        gives(client, ids, "0:0 0:1 0:2 0:3 0:4 0:5").await;

        for (key, data_type) in [("'a'", "STRING"), ("id", "BIGINT")] {
            let error = client.rows(partitions(SIX, 3, vec![id(key)], "id")).await;
            let error = error.unwrap_err();
            assert!(
                error.contains("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]")
                    && error.contains(data_type),
                "{error}"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn rows_get_their_index() {
    with_client(|mut client| async move {
        let client = &mut client;
        let index = || {
            wrapped(ExprType::UnresolvedFunction(
                sc::expression::UnresolvedFunction {
                    function_name: "distributed_sequence_id".to_string(),
                    ..Default::default()
                },
            ))
        };
        // As the client sends `df.zipWithIndex()`.
        let input = relation(RelType::Project(Box::new(sc::Project {
            input: Some(Box::new(sql(
                "SELECT id FROM range(0, 8, 1, 4) WHERE id != 2",
            ))),
            expressions: vec![
                wrapped(ExprType::UnresolvedStar(Default::default())),
                wrapped(ExprType::Alias(Box::new(sc::expression::Alias {
                    expr: Some(Box::new(index())),
                    name: vec!["index".to_string()],
                    metadata: None,
                }))),
            ],
        })));
        let rows = select(input, &["concat(id, ':', index) AS r"]);
        let rows = select(rows, &["array_join(array_sort(collect_list(r)), ' ')"]);
        gives(client, rows, "0:0 1:1 3:2 4:3 5:4 6:5 7:6").await;
    })
    .await;
}
