//! The errors of commands for schemas, tables and views that are not there, are there already or
//! are of another kind. The expected conditions are Spark 4.1.1's, and so are the texts but for
//! the name of the catalog.

use super::tables::{Result, Tables, on_server_stack};

#[test]
fn commands_say_what_is_wrong_with_their_object() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for statement in [
            "CREATE SCHEMA a",
            "CREATE TABLE a.t (x INT) USING parquet",
            "CREATE VIEW a.w AS SELECT 1 AS x",
            "CREATE TEMPORARY VIEW v AS SELECT 1 AS x",
        ] {
            tables.sql(statement).await?;
        }
        for (statement, expected) in [
            (
                "CREATE SCHEMA a",
                "[SCHEMA_ALREADY_EXISTS] Cannot create schema `a` because it already exists.",
            ),
            (
                "DROP SCHEMA a",
                "[SCHEMA_NOT_EMPTY] Cannot drop a schema `a` because it contains objects.",
            ),
            (
                "DROP SCHEMA nope",
                "[SCHEMA_NOT_FOUND] The schema `nope` cannot be found.",
            ),
            (
                "CREATE TABLE a.t (x INT) USING parquet",
                "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view",
            ),
            (
                "CREATE TEMPORARY VIEW v AS SELECT 1",
                "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `v` \
                 because it already exists.",
            ),
            ("DROP TABLE a.nope", "[TABLE_OR_VIEW_NOT_FOUND]"),
            ("DROP VIEW a.nope", "[TABLE_OR_VIEW_NOT_FOUND]"),
            (
                "DROP VIEW a.t",
                "[WRONG_COMMAND_FOR_OBJECT_TYPE] The operation DROP VIEW requires a VIEW. But \
                 a.t is a MANAGED. Use DROP TABLE instead.",
            ),
            (
                "DROP TABLE a.w",
                "[WRONG_COMMAND_FOR_OBJECT_TYPE] The operation DROP TABLE requires a EXTERNAL or \
                 MANAGED. But a.w is a VIEW. Use DROP VIEW instead.",
            ),
        ] {
            let error = match tables.sql(statement).await {
                Ok(_) => return Err(format!("{statement} works").into()),
                Err(error) => error.to_string(),
            };
            assert!(error.contains(expected), "{statement}: {error}");
        }
        // None of the commands changed anything.
        tables
            .sql("SELECT a.t.x AS t, w.x AS w, v.x AS v FROM a.t, a.w, v")
            .await?;
        Ok(())
    })
}
