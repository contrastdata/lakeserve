//! `df.transpose`. The expected answers are those of Spark 4.2.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, relation, sql, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::expression::{ExprType, ExpressionString};
use lakeserve_spark_connect::spark::connect::relation::RelType;

fn expression(text: &str) -> sc::Expression {
    sc::Expression {
        common: None,
        expr_type: Some(ExprType::ExpressionString(ExpressionString {
            expression: text.to_string(),
        })),
    }
}

fn transpose(input: sc::Relation, index: Option<&str>) -> sc::Relation {
    relation(RelType::Transpose(Box::new(sc::Transpose {
        input: Some(Box::new(input)),
        index_columns: index.map(expression).into_iter().collect(),
    })))
}

/// The rows as JSON, which has the names of the columns, and the type of these.
fn named(input: sc::Relation) -> sc::Relation {
    relation(RelType::Project(Box::new(sc::Project {
        input: Some(Box::new(input)),
        expressions: vec![expression(
            "concat(to_json(struct(*), map('ignoreNullFields', 'false')), ' ', typeof(struct(*)))",
        )],
    })))
}

async fn gives(client: &mut Client, input: &str, index: Option<&str>, expected: &[&str]) {
    let rows = client.rows(named(transpose(sql(input), index))).await;
    assert_eq!(rows.unwrap(), expected, "{input}");
}

async fn refuses(client: &mut Client, input: &str, index: Option<&str>, expected: &str) {
    let error = client.rows(transpose(sql(input), index)).await.unwrap_err();
    assert!(error.contains(expected), "{input}: {error}");
}

#[tokio::test]
async fn columns_become_rows() {
    with_client(|mut client| async move {
        let client = &mut client;
        let input =
            "SELECT * FROM VALUES ('B', 3, NULL), ('A', 1, 2.5D), (NULL, 5, 6.5D) AS t(id, v1, v2)";
        let rows = [
            r#"{"key":"v1","A":1.0,"B":3.0} struct<key:string,A:double,B:double>"#,
            r#"{"key":"v2","A":2.5,"B":null} struct<key:string,A:double,B:double>"#,
        ];
        gives(client, input, None, &rows).await;

        // The rows are in the order of the index, not of its text.
        let input = "SELECT * FROM VALUES (1, 10), (2, 2), (3, -1) AS t(y, k)";
        let rows = [r#"{"key":"y","-1":3,"2":2,"10":1} struct<key:string,-1:int,2:int,10:int>"#];
        gives(client, input, Some("k"), &rows).await;
        let input = "SELECT * FROM VALUES ('a', 1), ('a', 2) AS t(k, y)";
        let twice = transpose(sql(input), None);
        let twice = client.rows(twice).await.unwrap();
        // Rows with the same key have no order.
        assert!(twice == ["y|1|2"] || twice == ["y|2|1"], "{twice:?}");

        let input = "SELECT DATE'2024-01-02' k, INTERVAL '1' DAY y, INTERVAL '2' HOUR z";
        let hours = transpose(sql(input), None);
        let hours = relation(RelType::Project(Box::new(sc::Project {
            input: Some(Box::new(hours)),
            expressions: vec![expression("string(`2024-01-02`)")],
        })));
        assert_eq!(
            client.rows(hours).await.unwrap(),
            ["INTERVAL '1 00' DAY TO HOUR", "INTERVAL '0 02' DAY TO HOUR"]
        );

        // Without rows there are no columns, and without columns no rows.
        let input = "SELECT * FROM VALUES ('a', 1, 2) AS t(k, y, z) WHERE k = 'zz'";
        let rows = [
            r#"{"key":"y"} struct<key:string>"#,
            r#"{"key":"z"} struct<key:string>"#,
        ];
        gives(client, input, None, &rows).await;
        gives(client, "SELECT 'a' k", None, &[]).await;

        let input = "SELECT * FROM VALUES ('a', 1, 2), ('b', 3, 4) AS t(k, y, z)";
        let twice = transpose(transpose(sql(input), None), None);
        assert_eq!(client.rows(twice).await.unwrap(), ["a|1|2", "b|3|4"]);
    })
    .await;
}

#[tokio::test]
async fn what_has_no_transpose_is_refused() {
    with_client(|mut client| async move {
        let client = &mut client;
        let index = "[TRANSPOSE_INVALID_INDEX_COLUMN] Invalid index column for TRANSPOSE because: Index column must be";
        let input = "SELECT 'a' k, 1 y";
        refuses(client, input, Some("upper(k)"), &format!("{index} an atomic attribute")).await;
        let input = "SELECT array(1) k, 1 y";
        refuses(client, input, None, &format!("{index} of atomic type")).await;
        let input = "SELECT 'a' k, 1 y, 'x' z";
        let types = r#"[TRANSPOSE_NO_LEAST_COMMON_TYPE] Transpose requires non-index columns to share a least common type, but "INT" and "STRING" do not."#;
        refuses(client, input, None, types).await;
        let input = "SELECT 'a' k, 1.5BD y, 2 z";
        refuses(client, input, None, r#"but "DECIMAL(2,1)" and "INT" do not"#).await;

        let rows = "[TRANSPOSE_EXCEED_ROW_LIMIT] Number of rows exceeds the allowed limit of";
        let input = "SELECT id, id y FROM range(501)";
        refuses(client, input, None, &format!("{rows} 500")).await;
        client.run(&["SET spark.sql.transposeMaxValues = 2"]).await;
        let input = "SELECT id, id y FROM range(3)";
        refuses(client, input, None, &format!("{rows} 2")).await;
        gives(
            client,
            "SELECT id, id y FROM range(2)",
            None,
            &[r#"{"key":"y","0":0,"1":1} struct<key:string,0:bigint,1:bigint>"#],
        )
        .await;
    })
    .await;
}
