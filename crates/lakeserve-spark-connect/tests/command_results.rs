//! What `spark.sql` returns for a command. The expected answers are those of Spark 4.2.
#![expect(clippy::unwrap_used, clippy::panic)]

mod dataframe;

use dataframe::{Client, with_client};
use datafusion::arrow::ipc::reader::StreamReader;
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::command::CommandType;
use lakeserve_spark_connect::spark::connect::execute_plan_response::ResponseType;
use lakeserve_spark_connect::spark::connect::plan::OpType;
use lakeserve_spark_connect::spark::connect::relation::RelType;

/// The names of the result's columns, and its number of rows.
async fn result(client: &mut Client, query: &str) -> (Vec<String>, usize) {
    let input = dataframe::sql(query);
    let command = sc::Command {
        command_type: Some(CommandType::SqlCommand(sc::SqlCommand {
            input: Some(input),
            ..Default::default()
        })),
    };
    let responses = client.execute(OpType::Command(command)).await;
    for response in responses.unwrap_or_else(|error| panic!("{query}: {error}")) {
        if let Some(ResponseType::SqlCommandResult(result)) = response.response_type
            && let Some(RelType::LocalRelation(relation)) = result.relation.unwrap().rel_type
        {
            let data = relation.data.unwrap();
            let reader = StreamReader::try_new(data.as_slice(), None).unwrap();
            let schema = reader.schema();
            let names = schema.fields().iter().map(|field| field.name().clone());
            let names = names.collect();
            return (names, reader.map(|batch| batch.unwrap().num_rows()).sum());
        }
    }
    panic!("{query}: no result")
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_run_for_their_effect_return_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let location = directory.path().display();
    with_client(async |mut client| {
        let create = format!("CREATE DATABASE db LOCATION '{location}'");
        client.run(&[create.as_str(), "USE db"]).await;
        for statement in [
            "COMMENT ON DATABASE db IS 'x'",
            "CREATE TABLE t (i INT) USING parquet",
            "INSERT INTO t VALUES (1)",
            "INSERT OVERWRITE t SELECT 2",
            "EXECUTE IMMEDIATE 'INSERT INTO t VALUES (3)'",
            "CREATE TABLE u USING parquet AS SELECT 1 AS a",
            "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
            "ALTER TABLE u RENAME TO w",
            "COMMENT ON TABLE w IS 'x'",
            "CACHE TABLE t",
            "UNCACHE TABLE t",
            "CLEAR CACHE",
            "DROP TABLE w",
            "DROP VIEW v",
            "RESET",
        ] {
            let (columns, rows) = result(&mut client, statement).await;
            assert!(columns.is_empty() && rows == 0, "{statement}: {columns:?}");
        }
        assert_eq!(
            client
                .rows(dataframe::sql("SELECT i FROM t ORDER BY i"))
                .await,
            Ok(vec!["2".to_string(), "3".to_string()])
        );

        for (statement, expected) in [
            (
                "SHOW TABLES",
                &["namespace", "tableName", "isTemporary"] as &[_],
            ),
            (
                "SHOW TABLE EXTENDED LIKE 't'",
                &["namespace", "tableName", "isTemporary", "information"],
            ),
            ("SET x.y = 1", &["key", "value"]),
            ("EXPLAIN SELECT 1", &["plan"]),
        ] {
            let (columns, rows) = result(&mut client, statement).await;
            assert_eq!(
                (columns, rows),
                (expected.iter().map(|name| name.to_string()).collect(), 1)
            );
        }
    })
    .await;
}
