//! Tables whose files are at a path that the options give, as in Spark.

use super::tables::{Result, Tables, on_server_stack, rows_of};

#[test]
fn the_path_in_options_is_the_location() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let root = tables.dir.path().join("data");
        let root = root.display();
        tables
            .sql(&format!(
                "INSERT OVERWRITE DIRECTORY '{root}/parquet' USING parquet SELECT 1 AS a UNION ALL SELECT 2"
            ))
            .await?;
        tables
            .sql(&format!(
                "INSERT OVERWRITE DIRECTORY '{root}/csv' USING csv OPTIONS (sep ';') SELECT 3 AS a, 'x' AS b"
            ))
            .await?;
        for (table, statement) in [
            (
                "inferred",
                format!("CREATE TABLE inferred USING parquet OPTIONS (path '{root}/parquet')"),
            ),
            (
                "declared",
                format!(
                    "CREATE TABLE declared (a INT) USING parquet OPTIONS (PATH = '{root}/parquet')"
                ),
            ),
        ] {
            tables.sql(&statement).await?;
            let rows = tables
                .sql(&format!("SELECT a FROM {table} ORDER BY a"))
                .await?;
            assert_eq!(rows_of(&rows)?, ["1", "2"], "{statement}");
        }
        tables
            .sql(&format!(
                "CREATE TABLE text (a INT, b STRING) USING csv OPTIONS (path '{root}/csv', sep ';')"
            ))
            .await?;
        assert_eq!(rows_of(&tables.sql("SELECT * FROM text").await?)?, ["3|x"]);

        // The files stay when the table is dropped.
        tables.sql("DROP TABLE declared").await?;
        assert_eq!(
            rows_of(&tables.sql("SELECT count(*) FROM inferred").await?)?,
            ["2"]
        );

        let statement = rows_of(&tables.sql("SHOW CREATE TABLE text").await?)?.join("\n");
        let expected = format!(
            "  a INT,\n  b STRING)\nUSING csv\nOPTIONS (\n  'sep' = ';')\nLOCATION '{root}/csv'\n"
        );
        assert!(statement.ends_with(&expected), "{statement}");

        let twice = format!(
            "CREATE TABLE twice (a INT) USING parquet OPTIONS (path '{root}/parquet') LOCATION '{root}/csv'"
        );
        let error = tables
            .sql(&twice)
            .await
            .err()
            .map(|error| error.to_string());
        assert!(
            error.is_some_and(|error| error.contains("Duplicated table paths found")),
            "{twice}"
        );
        Ok(())
    })
}
