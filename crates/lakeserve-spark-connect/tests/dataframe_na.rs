//! `DataFrame.replace` and `DataFrame.fillna`. The expected answers are those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::expression::Literal;
use lakeserve_spark_connect::spark::connect::expression::literal::LiteralType;
use lakeserve_spark_connect::spark::connect::relation::RelType;

const ROWS: &str = "SELECT * FROM VALUES (0L, 1, 1.5D, '0', true, 1.5BD), \
                    (1L, NULL, double('nan'), 'x', false, 2.0BD), \
                    (NULL, 2, -0.0D, NULL, NULL, 0BD) AS t(l, i, d, s, b, e)";

fn literal(value: LiteralType) -> Literal {
    Literal {
        literal_type: Some(value),
        ..Default::default()
    }
}

fn number(value: f64) -> LiteralType {
    LiteralType::Double(value)
}

fn replace(replacements: Vec<(LiteralType, LiteralType)>, columns: &[&str]) -> sc::Relation {
    let replacement = |(old, new)| sc::na_replace::Replacement {
        old_value: Some(literal(old)),
        new_value: Some(literal(new)),
    };
    relation(RelType::Replace(Box::new(sc::NaReplace {
        input: Some(Box::new(sql(ROWS))),
        cols: columns.iter().map(|name| name.to_string()).collect(),
        replacements: replacements.into_iter().map(replacement).collect(),
    })))
}

fn fill(value: LiteralType) -> sc::Relation {
    relation(RelType::FillNa(Box::new(sc::NaFill {
        input: Some(Box::new(sql(ROWS))),
        cols: vec![],
        values: vec![literal(value)],
    })))
}

/// The rows of an answer, in which a NULL has no text.
async fn rows(client: &mut Client, relation: sc::Relation) -> Vec<String> {
    let rows = client.rows(relation).await.unwrap();
    rows.iter().map(|row| row.replace("NULL", "")).collect()
}

const NULL: LiteralType = LiteralType::Null(sc::DataType { kind: None });

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numbers_are_replaced_in_columns_of_every_numeric_type() {
    with_client(|mut client| async move {
        let unchanged = ["0|1|1.5|0|true|1.5", "1||NaN|x|false|2.0", "|2|-0.0|||0.0"];
        for (replacements, columns, expected) in [
            (
                vec![(number(f64::NAN), NULL)],
                &[][..],
                [unchanged[0], "1|||x|false|2.0", unchanged[2]],
            ),
            // 1.5 is not the 1 of a column of integers.
            (
                vec![(number(1.5), number(9.0))],
                &[],
                ["0|1|9.0|0|true|9.0", unchanged[1], unchanged[2]],
            ),
            (vec![(number(1e30), number(1.0))], &[], unchanged),
            (
                vec![(number(1.0), number(2.0))],
                &[],
                ["0|2|1.5|0|true|1.5", "2||NaN|x|false|2.0", unchanged[2]],
            ),
            (
                vec![(number(0.0), NULL)],
                &[],
                ["|1|1.5|0|true|1.5", unchanged[1], "|2||||"],
            ),
            (
                vec![(number(1.0), number(5.0)), (number(2.0), number(6.5))],
                &[],
                ["0|5|1.5|0|true|1.5", "5||NaN|x|false|6.5", "|6|-0.0|||0.0"],
            ),
            (
                vec![(number(1.0), number(7.0))],
                &["i"],
                ["0|7|1.5|0|true|1.5", unchanged[1], unchanged[2]],
            ),
            (
                vec![(
                    LiteralType::String("0".to_string()),
                    LiteralType::String("z".to_string()),
                )],
                &[],
                ["0|1|1.5|z|true|1.5", unchanged[1], unchanged[2]],
            ),
            (
                vec![(LiteralType::Boolean(true), LiteralType::Boolean(false))],
                &[],
                ["0|1|1.5|0|false|1.5", unchanged[1], unchanged[2]],
            ),
        ] {
            let replaced = rows(&mut client, replace(replacements.clone(), columns)).await;
            assert_eq!(replaced, expected, "{replacements:?}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_values_are_cast_to_the_type_of_the_column() {
    with_client(|mut client| async move {
        let too_large = "[CAST_OVERFLOW]";
        for relation in [
            replace(vec![(number(1.0), number(1e30))], &[]),
            fill(number(f64::NAN)),
            fill(number(1e30)),
        ] {
            let error = client.rows(relation).await.unwrap_err();
            assert!(error.contains(too_large), "{error}");
        }
        for (value, expected) in [
            (
                number(1.5),
                [
                    "0|1|1.5|0|true|1.5",
                    "1|1|1.5|x|false|2.0",
                    "1|2|-0.0|||0.0",
                ],
            ),
            (
                LiteralType::Long(7),
                [
                    "0|1|1.5|0|true|1.5",
                    "1|7|7.0|x|false|2.0",
                    "7|2|-0.0|||0.0",
                ],
            ),
            (
                LiteralType::String("v".to_string()),
                ["0|1|1.5|0|true|1.5", "1||NaN|x|false|2.0", "|2|-0.0|v||0.0"],
            ),
        ] {
            assert_eq!(rows(&mut client, fill(value)).await, expected);
        }

        client.run(&["SET spark.sql.ansi.enabled = false"]).await;
        for (relation, expected) in [
            (
                replace(vec![(number(1.0), number(1e30))], &["l", "i"]),
                [
                    "0|2147483647|1.5|0|true|1.5",
                    "9223372036854775807||NaN|x|false|2.0",
                    "|2|-0.0|||0.0",
                ],
            ),
            // Ten is no value of a `DECIMAL(2, 1)`.
            (
                replace(
                    vec![(number(0.0), number(10.0)), (number(1.0), number(20.0))],
                    &[],
                ),
                ["10|20|1.5|0|true|1.5", "20||NaN|x|false|2.0", "|2|10.0|||"],
            ),
            (
                fill(number(f64::NAN)),
                [
                    "0|1|1.5|0|true|1.5",
                    "1|0|NaN|x|false|2.0",
                    "0|2|-0.0|||0.0",
                ],
            ),
        ] {
            assert_eq!(rows(&mut client, relation).await, expected);
        }
    })
    .await;
}
