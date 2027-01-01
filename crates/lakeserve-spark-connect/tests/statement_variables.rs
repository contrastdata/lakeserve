//! The settings that `${name}` stands for in the text of a statement. The expected answers are those
//! of Spark 4.1.
#![expect(clippy::unwrap_used)]

mod dataframe;

use dataframe::{Client, with_client};
use lakeserve_spark_connect::spark::connect as sc;
use lakeserve_spark_connect::spark::connect::command::CommandType;
use lakeserve_spark_connect::spark::connect::execute_plan_response::ResponseType;
use lakeserve_spark_connect::spark::connect::plan::OpType;

/// What `spark.sql(query)` returns, which a client then uses as the DataFrame.
async fn dataframe(client: &mut Client, query: &str) -> Result<sc::Relation, String> {
    let command = CommandType::SqlCommand(sc::SqlCommand {
        input: Some(dataframe::sql(query)),
        ..Default::default()
    });
    let command = OpType::Command(sc::Command {
        command_type: Some(command),
    });
    let responses = client.execute(command).await?;
    let relation = responses.into_iter().find_map(|response| {
        if let Some(ResponseType::SqlCommandResult(result)) = response.response_type {
            result.relation
        } else {
            None
        }
    });
    Ok(relation.unwrap())
}

async fn rows(client: &mut Client, query: &str) -> Result<Vec<String>, String> {
    let dataframe = dataframe(client, query).await?;
    client.rows(dataframe).await
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_stand_in_the_text_of_a_statement() {
    with_client(async |mut client| {
        let client = &mut client;
        for (statement, expected) in [
            ("SET my.x=5", "my.x|5"),
            ("SELECT ${my.x} + 1", "6"),
            ("SELECT '${my.x}', ${hiveconf:my.x}", "5|5"),
            ("SELECT '${nope}x'", "x"),
            ("SET my.y=${my.x}0", "my.y|50"),
            ("SELECT ${my.y}", "50"),
            (
                "SELECT '${env:HOME}', '${system:user.dir}'",
                "${env:HOME}|${system:user.dir}",
            ),
            ("EXECUTE IMMEDIATE concat('SELECT $', '{my.x}')", "5"),
        ] {
            let rows = rows(client, statement).await;
            assert_eq!(rows, Ok(vec![expected.to_string()]), "{statement}");
        }

        // A DataFrame keeps the value that the setting had.
        let before = dataframe(client, "SELECT ${my.x}").await.unwrap();
        client.run(&["SET my.x=6"]).await;
        assert_eq!(client.rows(before).await, Ok(vec!["5".to_string()]));
        assert_eq!(
            rows(client, "SELECT ${my.x}").await,
            Ok(vec!["6".to_string()])
        );

        client
            .run(&["SET spark.sql.variable.substitute=false"])
            .await;
        assert_eq!(
            rows(client, "SELECT '${my.x}'").await,
            Ok(vec!["${my.x}".to_string()])
        );
    })
    .await;
}
