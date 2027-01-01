//! `df._joinAsOf`, which pandas' `merge_asof` uses, and `df.nearestByJoin`. The expected answers are
//! those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::expression::{ExprType, ExpressionString};
use lakeserve_spark_connect::spark::connect::relation::RelType;

const LEFT: &str = "SELECT * FROM VALUES (1, 'a', 10), (5, 'a', 20), (5, 'b', 25), (9, 'b', 30), (NULL, 'a', 1) \
     AS l(t, k, v)";
const RIGHT: &str = "SELECT * FROM VALUES (1, 'a', 1.0D), (3, 'a', 3.0D), (6, 'a', 6.0D), (8, 'b', 8.0D), \
     (NULL, 'a', 0D) AS r(t, k, w)";

fn expression(text: &str) -> sc::Expression {
    sc::Expression {
        common: None,
        expr_type: Some(ExprType::ExpressionString(ExpressionString {
            expression: text.to_string(),
        })),
    }
}

/// An as-of join of `left` and `right` by their columns `t`, looking backward.
fn as_of(left: &str, right: &str, join_type: &str) -> sc::AsOfJoin {
    sc::AsOfJoin {
        left: Some(Box::new(sql(left))),
        right: Some(Box::new(sql(right))),
        left_as_of: Some(expression("t")),
        right_as_of: Some(expression("t")),
        join_expr: None,
        using_columns: vec![],
        join_type: join_type.to_string(),
        tolerance: None,
        allow_exact_matches: true,
        direction: "backward".to_string(),
    }
}

/// One with a match for each `k`, that keeps all rows of the left side.
fn as_of_by_key() -> sc::AsOfJoin {
    sc::AsOfJoin {
        using_columns: vec!["k".to_string()],
        ..as_of(LEFT, RIGHT, "left")
    }
}

async fn sorted(client: &mut Client, join: RelType) -> Result<Vec<String>, String> {
    let mut rows = client.rows(relation(join)).await?;
    rows.sort_unstable();
    Ok(rows)
}

async fn joins_as_of(client: &mut Client, join: sc::AsOfJoin, expected: &[&str]) {
    let text = format!("{} {} {:?}", join.direction, join.join_type, join.tolerance);
    let rows = sorted(client, RelType::AsOfJoin(Box::new(join))).await;
    assert_eq!(rows.unwrap(), expected, "{text}");
}

async fn refuses(client: &mut Client, join: RelType, expected: &str) {
    let error = client.rows(relation(join)).await.unwrap_err();
    assert!(error.contains(expected), "{expected}: {error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn as_of_joins_take_the_nearest_row_in_a_direction() {
    with_client(|mut client| async move {
        let client = &mut client;
        let without_match = "NULL|a|1|NULL|NULL|NULL";
        joins_as_of(
            client,
            as_of(LEFT, RIGHT, "left"),
            &[
                "1|a|10|1|a|1.0",
                "5|a|20|3|a|3.0",
                "5|b|25|3|a|3.0",
                "9|b|30|8|b|8.0",
                without_match,
            ],
        )
        .await;
        joins_as_of(
            client,
            as_of_by_key(),
            &[
                "1|a|10|1|a|1.0",
                "5|a|20|3|a|3.0",
                "5|b|25|NULL|NULL|NULL",
                "9|b|30|8|b|8.0",
                without_match,
            ],
        )
        .await;
        joins_as_of(
            client,
            sc::AsOfJoin {
                join_type: "inner".to_string(),
                ..as_of_by_key()
            },
            &["1|a|10|1|a|1.0", "5|a|20|3|a|3.0", "9|b|30|8|b|8.0"],
        )
        .await;
        joins_as_of(
            client,
            sc::AsOfJoin {
                direction: "forward".to_string(),
                ..as_of_by_key()
            },
            &[
                "1|a|10|1|a|1.0",
                "5|a|20|6|a|6.0",
                "5|b|25|8|b|8.0",
                "9|b|30|NULL|NULL|NULL",
                without_match,
            ],
        )
        .await;
        joins_as_of(
            client,
            sc::AsOfJoin {
                direction: "nearest".to_string(),
                ..as_of_by_key()
            },
            &[
                "1|a|10|1|a|1.0",
                "5|a|20|6|a|6.0",
                "5|b|25|8|b|8.0",
                "9|b|30|8|b|8.0",
                without_match,
            ],
        )
        .await;
        joins_as_of(
            client,
            sc::AsOfJoin {
                allow_exact_matches: false,
                ..as_of_by_key()
            },
            &[
                "1|a|10|NULL|NULL|NULL",
                "5|a|20|3|a|3.0",
                "5|b|25|NULL|NULL|NULL",
                "9|b|30|8|b|8.0",
                without_match,
            ],
        )
        .await;
        for direction in ["backward", "nearest"] {
            let near = match direction {
                "nearest" => "5|a|20|6|a|6.0",
                _ => "5|a|20|NULL|NULL|NULL",
            };
            joins_as_of(
                client,
                sc::AsOfJoin {
                    tolerance: Some(expression("1")),
                    direction: direction.to_string(),
                    ..as_of_by_key()
                },
                &[
                    "1|a|10|1|a|1.0",
                    near,
                    "5|b|25|NULL|NULL|NULL",
                    "9|b|30|8|b|8.0",
                    without_match,
                ],
            )
            .await;
        }
        // Of two rows as near, the later one.
        joins_as_of(
            client,
            sc::AsOfJoin {
                direction: "nearest".to_string(),
                ..as_of("SELECT 4 t", "SELECT * FROM VALUES (3), (5) AS r(t)", "")
            },
            &["4|5"],
        )
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn as_of_joins_have_other_conditions_and_types() {
    with_client(|mut client| async move {
        let client = &mut client;
        // The nearest row that fulfils the condition, which need not be the nearest of all.
        joins_as_of(
            client,
            sc::AsOfJoin {
                join_expr: Some(expression("l.k = r.k AND w < 2")),
                ..as_of(LEFT, RIGHT, "left")
            },
            &[
                "1|a|10|1|a|1.0",
                "5|a|20|1|a|1.0",
                "5|b|25|NULL|NULL|NULL",
                "9|b|30|NULL|NULL|NULL",
                "NULL|a|1|NULL|NULL|NULL",
            ],
        )
        .await;
        joins_as_of(
            client,
            as_of("SELECT 1.5BD t", "SELECT 1 t", ""),
            &["1.5|1"],
        )
        .await;
        joins_as_of(
            client,
            as_of(
                "SELECT DATE '2024-01-05' t",
                "SELECT TIMESTAMP_NTZ '2024-01-03 01:00:00' t",
                "left",
            ),
            &["2024-01-05|2024-01-03T01:00:00"],
        )
        .await;
        for (tolerance, expected) in [("3", "1|2"), ("1", "1|NULL")] {
            let join = sc::AsOfJoin {
                tolerance: Some(expression(&format!("INTERVAL '{tolerance}' SECOND"))),
                ..as_of(
                    "SELECT TIMESTAMP '2024-01-01 00:00:05' t, 1 x",
                    "SELECT TIMESTAMP '2024-01-01 00:00:03' t, 2 y",
                    "left",
                )
            };
            let columns = relation(RelType::Project(Box::new(sc::Project {
                input: Some(Box::new(relation(RelType::AsOfJoin(Box::new(join))))),
                expressions: vec![expression("x"), expression("y")],
            })));
            assert_eq!(client.rows(columns).await.unwrap(), [expected]);
        }

        let join = || as_of(LEFT, RIGHT, "left");
        for (join, expected) in [
            (
                sc::AsOfJoin {
                    direction: "up".to_string(),
                    ..join()
                },
                "[AS_OF_JOIN.UNSUPPORTED_DIRECTION] Invalid as-of join. Unsupported as-of join \
                 direction 'up'.",
            ),
            (
                sc::AsOfJoin {
                    tolerance: Some(expression("-1")),
                    ..join()
                },
                "[AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE]",
            ),
            (
                sc::AsOfJoin {
                    left_as_of: Some(expression("k")),
                    right_as_of: Some(expression("k")),
                    ..join()
                },
                "[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE]",
            ),
            (as_of(LEFT, RIGHT, "right"), "Unsupported as-of join type"),
        ] {
            refuses(client, RelType::AsOfJoin(Box::new(join)), expected).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nearest_by_joins_rank_the_rows_of_the_right_side() {
    with_client(|mut client| async move {
        let client = &mut client;
        let join = |ranking: &str, count: i32, direction: &str| sc::NearestByJoin {
            left: Some(Box::new(sql(
                "SELECT * FROM VALUES (1, 10.0D), (2, 20.0D), (3, NULL), (4, 30.0D) AS l(u, x)",
            ))),
            right: Some(Box::new(sql(
                "SELECT * FROM VALUES ('a', 11.0D), ('b', 22.0D), ('c', 5.0D), ('d', NULL) \
                 AS r(p, y)",
            ))),
            ranking_expression: Some(expression(ranking)),
            num_results: count,
            join_type: "inner".to_string(),
            mode: "exact".to_string(),
            direction: direction.to_string(),
        };
        let nearest = || join("abs(x - y)", 1, "distance");
        for (join, expected) in [
            (
                join("abs(x - y)", 2, "distance"),
                &[
                    "1|10.0|a|11.0",
                    "1|10.0|c|5.0",
                    "2|20.0|a|11.0",
                    "2|20.0|b|22.0",
                    "4|30.0|a|11.0",
                    "4|30.0|b|22.0",
                ] as &[_],
            ),
            (
                sc::NearestByJoin {
                    mode: "approx".to_string(),
                    ..join("x - y", 1, "similarity")
                },
                &["1|10.0|c|5.0", "2|20.0|c|5.0", "4|30.0|c|5.0"],
            ),
            (
                sc::NearestByJoin {
                    join_type: "left_outer".to_string(),
                    ..nearest()
                },
                &[
                    "1|10.0|a|11.0",
                    "2|20.0|b|22.0",
                    "3|NULL|NULL|NULL",
                    "4|30.0|b|22.0",
                ],
            ),
            // Rows that are the same each have their own.
            (
                sc::NearestByJoin {
                    left: Some(Box::new(sql("SELECT * FROM VALUES (1D), (1D) AS l(x)"))),
                    ..nearest()
                },
                &["1.0|c|5.0", "1.0|c|5.0"],
            ),
        ] {
            let rows = sorted(client, RelType::NearestByJoin(Box::new(join))).await;
            assert_eq!(rows.unwrap(), expected);
        }

        for (join, expected) in [
            (
                join("abs(x - y)", 0, "distance"),
                "[NEAREST_BY_JOIN.NUM_RESULTS_OUT_OF_RANGE] Invalid nearest-by join. The number of \
                 results 0 must be between 1 and 100000.",
            ),
            (
                join("x", 1, "near"),
                "[NEAREST_BY_JOIN.UNSUPPORTED_DIRECTION]",
            ),
            (
                sc::NearestByJoin {
                    mode: "fast".to_string(),
                    ..nearest()
                },
                "[NEAREST_BY_JOIN.UNSUPPORTED_MODE]",
            ),
            (
                sc::NearestByJoin {
                    join_type: "full".to_string(),
                    ..nearest()
                },
                "[NEAREST_BY_JOIN.UNSUPPORTED_JOIN_TYPE]",
            ),
            (
                join("map(p, p)", 1, "distance"),
                "[NEAREST_BY_JOIN.NON_ORDERABLE_RANKING_EXPRESSION]",
            ),
        ] {
            refuses(client, RelType::NearestByJoin(Box::new(join)), expected).await;
        }
        client.run(&["SELECT 1"]).await;
    })
    .await;
}
