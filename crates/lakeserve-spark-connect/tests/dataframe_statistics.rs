//! The statistics of a DataFrame: `summary`, `describe` and the methods of `stat`. The expected
//! answers are those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::relation::RelType;

const ROWS: &str = "SELECT * FROM VALUES (1, 'a', 1.5D, true), (2, 'b', NULL, false), \
                    (3, NULL, 2.5D, NULL), (3, 'a', -1.0D, true), (NULL, 'c', 0.0D, false) \
                    AS t(i, s, d, b)";

fn input(query: &str) -> Option<Box<sc::Relation>> {
    Some(Box::new(sql(query)))
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

fn summary(query: &str, statistics: &[&str]) -> sc::Relation {
    relation(RelType::Summary(Box::new(sc::StatSummary {
        input: input(query),
        statistics: names(statistics),
    })))
}

fn describe(query: &str, columns: &[&str]) -> sc::Relation {
    relation(RelType::Describe(Box::new(sc::StatDescribe {
        input: input(query),
        cols: names(columns),
    })))
}

fn cross_tab(query: &str, left: &str, right: &str) -> sc::Relation {
    relation(RelType::Crosstab(Box::new(sc::StatCrosstab {
        input: input(query),
        col1: left.to_string(),
        col2: right.to_string(),
    })))
}

fn covariance(query: &str, left: &str, right: &str) -> sc::Relation {
    relation(RelType::Cov(Box::new(sc::StatCov {
        input: input(query),
        col1: left.to_string(),
        col2: right.to_string(),
    })))
}

fn correlation(query: &str, left: &str, right: &str) -> sc::Relation {
    relation(RelType::Corr(Box::new(sc::StatCorr {
        input: input(query),
        col1: left.to_string(),
        col2: right.to_string(),
        method: None,
    })))
}

fn quantiles(query: &str, columns: &[&str], probabilities: &[f64], error: f64) -> sc::Relation {
    relation(RelType::ApproxQuantile(Box::new(sc::StatApproxQuantile {
        input: input(query),
        cols: names(columns),
        probabilities: probabilities.to_vec(),
        relative_error: error,
    })))
}

fn frequent(query: &str, columns: &[&str], support: Option<f64>) -> sc::Relation {
    relation(RelType::FreqItems(Box::new(sc::StatFreqItems {
        input: input(query),
        cols: names(columns),
        support,
    })))
}

async fn assert_error(client: &mut Client, relation: sc::Relation, expected: &str) {
    let error = client.rows(relation).await.unwrap_err();
    assert!(error.contains(expected), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summaries() {
    with_client(|mut client| async move {
        let client = &mut client;
        // The rows come in the order of the statistics, and the names are kept.
        let rows = client.rows(summary(ROWS, &[])).await.unwrap();
        let statistics = rows.iter().map(|row| row.split('|').next().unwrap());
        assert_eq!(
            statistics.collect::<Vec<_>>(),
            ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"]
        );
        let exact = [
            "max",
            "COUNT",
            "count_distinct",
            "mean",
            "min",
            "0%",
            "100%",
        ];
        assert_eq!(
            client.rows(summary(ROWS, &exact)).await.unwrap(),
            [
                "max|3|c|2.5",
                "COUNT|4|4|4",
                "count_distinct|3|3|4",
                "mean|2.25|NULL|0.75",
                "min|1|a|-1.0",
                "0%|1|NULL|-1.0",
                "100%|3|NULL|2.5",
            ]
        );
        // Strings that are numbers count as numbers.
        let texts = "SELECT * FROM VALUES ('10'), ('b'), (NULL), ('20') AS t(s)";
        assert_eq!(
            client
                .rows(summary(texts, &["mean", "stddev", "100%", "max"]))
                .await
                .unwrap(),
            [
                "mean|15.0",
                "stddev|7.0710678118654755",
                "100%|20.0",
                "max|b"
            ]
        );
        let decimals = "SELECT 1.50BD AS d, 2L AS l UNION ALL SELECT 3.25BD, 7L";
        assert_eq!(
            client
                .rows(summary(decimals, &["mean", "min", "100%"]))
                .await
                .unwrap(),
            ["mean|2.375000|4.5", "min|1.50|2", "100%|3.25|7"]
        );
        let empty = format!("{ROWS} WHERE i > 9");
        assert_eq!(
            client
                .rows(summary(&empty, &["count", "mean", "50%"]))
                .await
                .unwrap(),
            ["count|0|0|0", "mean|NULL|NULL|NULL", "50%|NULL|NULL|NULL"]
        );

        let described = [
            "count|4|4",
            "mean|2.25|NULL",
            "stddev|0.9574271077563381|NULL",
        ];
        let rows = client.rows(describe(ROWS, &["i", "`s`"])).await.unwrap();
        assert_eq!(rows[..3], described);
        assert_eq!(rows[3..], ["min|1|a", "max|3|c"]);
        // Columns of other types have no statistics.
        assert_eq!(
            client.rows(describe(ROWS, &["b"])).await.unwrap(),
            ["count", "mean", "stddev", "min", "max"]
        );

        for (statistic, error) in [
            ("foo", "[UNRECOGNIZED_STATISTIC]"),
            ("x%", "[UNRECOGNIZED_STATISTIC]"),
            ("101%", "Percentiles must be in the range [0, 1]"),
        ] {
            assert_error(client, summary(ROWS, &[statistic]), error).await;
        }
        assert_error(client, describe(ROWS, &["zz"]), "UNRESOLVED_COLUMN").await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_tabulations() {
    with_client(|mut client| async move {
        let client = &mut client;
        let mut rows = client.rows(cross_tab(ROWS, "i", "s")).await.unwrap();
        rows.sort();
        // The columns are i_s, a, b, c and null.
        assert_eq!(
            rows,
            ["1|1|0|0|0", "2|0|1|0|0", "3|1|0|0|1", "null|0|0|1|0"]
        );
        let mut rows = client.rows(cross_tab(ROWS, "b", "b")).await.unwrap();
        rows.sort();
        assert_eq!(rows, ["false|2|0|0", "null|0|1|0", "true|0|0|2"]);
        let quoted = "SELECT 'a`b' AS a, 'x`y' AS `b.c`";
        let rows = client.rows(cross_tab(quoted, "a", "`b.c`")).await.unwrap();
        assert_eq!(rows, ["a`b|1"]);
        let empty = format!("{ROWS} WHERE i > 9");
        let rows = client.rows(cross_tab(&empty, "i", "s")).await.unwrap();
        assert!(rows.is_empty(), "{rows:?}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn covariances_and_correlations() {
    with_client(|mut client| async move {
        let client = &mut client;
        // NULL counts as 0.
        for (relation, expected) in [
            (covariance(ROWS, "i", "d"), 0.15),
            (covariance(ROWS, "i", "i"), 1.7),
            (correlation(ROWS, "i", "d"), 0.08291849892341731),
            (
                covariance(
                    "SELECT 1.50BD AS a, 2 AS b UNION ALL SELECT 3.25BD, 7",
                    "a",
                    "b",
                ),
                4.375,
            ),
            (covariance("SELECT 1 AS a, 2 AS b", "a", "b"), 0.0),
            (correlation("SELECT 1 AS a, 2 AS b", "a", "b"), f64::NAN),
        ] {
            let rows = client.rows(relation).await.unwrap();
            assert_eq!(rows.len(), 1, "{rows:?}");
            let value = rows[0].parse::<f64>().unwrap();
            assert!(
                (value - expected).abs() < 1e-12 || value.is_nan() && expected.is_nan(),
                "{value} {expected}"
            );
        }
        let error = "covariance calculation for columns with dataType string not supported";
        assert_error(client, covariance(ROWS, "i", "s"), error).await;
        let error = "correlation calculation for columns with dataType string not supported";
        assert_error(client, correlation(ROWS, "s", "i"), error).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quantiles_of_columns() {
    with_client(|mut client| async move {
        let client = &mut client;
        let numbers = "SELECT id FROM range(101)";
        for (relation, expected) in [
            (
                quantiles(numbers, &["id"], &[1.0, 0.0, 0.25, 0.5], 0.0),
                "[[100.0, 0.0, 25.0, 50.0]]",
            ),
            (
                quantiles(ROWS, &["i", "d"], &[0.5, 0.9], 0.0),
                "[[2.0, 3.0], [0.0, 2.5]]",
            ),
            // NULL and NaN are left out.
            (
                quantiles(
                    "SELECT * FROM VALUES (1D), (double('NaN')), (NULL), (3D) AS t(x)",
                    &["x"],
                    &[0.0, 0.5, 1.0],
                    0.0,
                ),
                "[[1.0, 1.0, 3.0]]",
            ),
            (
                quantiles(
                    "SELECT CAST(NULL AS INT) AS a, 1 AS b",
                    &["a", "b"],
                    &[0.5],
                    0.0,
                ),
                "[[], [1.0]]",
            ),
            (
                quantiles(
                    "SELECT CAST(NULL AS INT) AS a, 1 AS b",
                    &["a", "b"],
                    &[0.5],
                    0.1,
                ),
                "[[], [1.0]]",
            ),
        ] {
            assert_eq!(client.rows(relation).await.unwrap(), [expected]);
        }
        // An approximate quantile is a value near it.
        let numbers = "SELECT id FROM range(1000)";
        let rows = client
            .rows(quantiles(numbers, &["id"], &[0.5], 0.1))
            .await
            .unwrap();
        let value = rows[0].trim_matches(['[', ']']).parse::<f64>().unwrap();
        assert!((400.0..=600.0).contains(&value), "{value}");

        let error = "Quantile calculation for column s with data type string is not supported";
        assert_error(client, quantiles(ROWS, &["s"], &[0.5], 0.0), error).await;
        let error = "in the range [0.0, 1.0]";
        assert_error(client, quantiles(ROWS, &["i"], &[1.5], 0.0), error).await;
        let error = "Relative Error must be non-negative";
        assert_error(client, quantiles(ROWS, &["i"], &[0.5], -1.0), error).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frequent_items() {
    with_client(|mut client| async move {
        let client = &mut client;
        let skewed = "SELECT if(id % 2 = 0, 7, id) AS a, if(id < 30, 'x', string(id)) AS b \
                      FROM range(100)";
        for (relation, expected) in [
            (frequent(skewed, &["a", "b"], Some(0.3)), "[7]|[x]"),
            (frequent(ROWS, &["i", "s"], Some(0.4)), "[3]|[a]"),
            (frequent("SELECT 1 AS a WHERE false", &["a"], None), "[]"),
            (
                frequent("SELECT id FROM range(4)", &["id"], Some(1.0)),
                "[]",
            ),
        ] {
            assert_eq!(client.rows(relation).await.unwrap(), [expected]);
        }
        // Every value is that frequent, NULL as well.
        let relation = frequent(ROWS, &["i"], None);
        let rows = client.rows(relation).await.unwrap();
        for item in ["1", "2", "3", "NULL"] {
            let items = rows[0].trim_matches(['[', ']']).split(", ");
            let found = items.filter(|x| *x == item || item == "NULL" && x.is_empty());
            assert_eq!(found.count(), 1, "{rows:?}");
        }
        let error = "Support must be in [1e-4, 1]";
        assert_error(client, frequent(ROWS, &["i"], Some(1e-5)), error).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn samples_by_the_value_of_a_column() {
    use sc::expression::literal::LiteralType;
    use sc::expression::{ExprType, Literal, UnresolvedAttribute, UnresolvedFunction};

    let expression = |expr_type| sc::Expression {
        common: None,
        expr_type: Some(expr_type),
    };
    let attribute = move |name: &str| {
        expression(ExprType::UnresolvedAttribute(UnresolvedAttribute {
            unparsed_identifier: name.to_string(),
            ..Default::default()
        }))
    };
    let literal = |value| Literal {
        literal_type: Some(LiteralType::Integer(value)),
        ..Default::default()
    };
    let sample = move |query: &str, column, fractions: &[(i32, f64)]| {
        let fractions = fractions
            .iter()
            .map(|(value, fraction)| sc::stat_sample_by::Fraction {
                stratum: Some(literal(*value)),
                fraction: *fraction,
            });
        relation(RelType::SampleBy(Box::new(sc::StatSampleBy {
            input: input(query),
            col: Some(column),
            fractions: fractions.collect(),
            seed: Some(5),
        })))
    };
    with_client(|mut client| async move {
        let client = &mut client;
        let five = "SELECT id FROM range(5)";
        let relation = sample(five, attribute("id"), &[(1, 1.0), (3, 1.0), (4, 0.0)]);
        assert_eq!(client.rows(relation).await.unwrap(), ["1", "3"]);
        // The column may be any expression.
        let even = expression(ExprType::UnresolvedFunction(UnresolvedFunction {
            function_name: "%".to_string(),
            arguments: vec![attribute("id"), expression(ExprType::Literal(literal(2)))],
            ..Default::default()
        }));
        let view = "CREATE TEMPORARY VIEW many AS SELECT id FROM range(10000)";
        client.run(&[view]).await;
        let relation = sample("TABLE many", even.clone(), &[(0, 0.1)]);
        let rows = client.rows(relation).await.unwrap();
        assert!((400..600).contains(&rows.len()), "{}", rows.len());
        assert!(rows.iter().all(|row| row.parse::<i64>().unwrap() % 2 == 0));
        let relation = sample(five, even, &[(1, 2.0)]);
        assert_error(client, relation, "Fractions must be in [0, 1]").await;
    })
    .await;
}
