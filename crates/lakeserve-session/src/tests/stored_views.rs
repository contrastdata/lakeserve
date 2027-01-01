//! What a stored view remembers of its creation, and the columns it has when those of its query
//! have changed. The expected answers are those of Spark 4.1.1.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

/// Runs each statement in turn.
async fn run(tables: &Tables, statements: &[&str]) -> Result<()> {
    for statement in statements {
        let outcome = tables.sql(statement).await;
        outcome.map_err(|error| format!("{statement}: {error}"))?;
    }
    Ok(())
}

/// Asserts the rows of each query, joined by a comma.
async fn assert_rows(tables: &Tables, cases: &[(&str, &str)]) -> Result<()> {
    for (query, expected) in cases {
        let rows = tables.sql(query).await;
        let rows = rows.map_err(|error| format!("{query}: {error}"))?;
        assert_eq!(rows_of(&rows)?.join(","), *expected, "{query}");
    }
    Ok(())
}

/// Asserts that each statement fails, and a part of its error.
async fn assert_refused(tables: &Tables, cases: &[(&str, &str)]) -> Result<()> {
    for (statement, expected) in cases {
        let error = tables.sql(statement).await.err();
        let error = error.ok_or_else(|| format!("accepted: {statement}"))?;
        assert!(error.to_string().contains(expected), "{statement}: {error}");
    }
    Ok(())
}

#[tokio::test]
async fn names_are_those_of_the_namespace_of_the_creation() -> Result<()> {
    let tables = Tables::new()?;
    run(
        &tables,
        &[
            "CREATE DATABASE d1",
            "CREATE DATABASE d2",
            "USE d1",
            "CREATE TABLE t USING parquet AS SELECT 1 AS a",
            "CREATE TABLE d2.t USING parquet AS SELECT 2 AS a",
            "CREATE VIEW v AS SELECT t.a FROM t",
            "CREATE VIEW d2.v2 AS SELECT * FROM t WHERE a IN (SELECT a FROM d1.t)",
            "CREATE VIEW vv AS SELECT x.a, y.a AS b, d2.t.a AS c FROM v x, t y, d2.t",
            "USE d2",
            "CREATE TEMPORARY VIEW v AS SELECT 9 AS a",
            "CREATE TEMPORARY VIEW t AS SELECT 8 AS a",
        ],
    )
    .await?;
    assert_rows(
        &tables,
        &[
            ("SELECT * FROM d1.v", "1"),
            ("SELECT * FROM v2", "1"),
            ("SELECT * FROM d1.vv", "1|1|2"),
            (
                "WITH t AS (SELECT 7 AS a) SELECT v.a, t.a + 1 FROM d1.v, t",
                "1|8",
            ),
            ("SELECT v.a AS b, t.a FROM v, t", "9|8"),
        ],
    )
    .await?;
    // Another query has the names of the session that gives it.
    run(
        &tables,
        &[
            "DROP VIEW t",
            "ALTER VIEW d1.v AS SELECT a + 10 AS a FROM t",
            "USE d1",
        ],
    )
    .await?;
    assert_rows(&tables, &[("SELECT * FROM d1.v", "12")]).await
}

#[tokio::test]
async fn columns_are_found_by_name_and_keep_their_type() -> Result<()> {
    let tables = Tables::new()?;
    run(
        &tables,
        &[
            "CREATE TABLE t (a INT, b STRING) USING parquet",
            "CREATE VIEW vd AS SELECT * FROM t",
            "CREATE VIEW vb WITH SCHEMA BINDING AS SELECT * FROM t",
            "CREATE VIEW vt WITH SCHEMA TYPE EVOLUTION AS SELECT * FROM t",
            "CREATE VIEW ve WITH SCHEMA EVOLUTION AS SELECT * FROM t",
            "CREATE VIEW vn (x, y) WITH SCHEMA EVOLUTION AS SELECT * FROM t",
            "CREATE VIEW va (x, y) AS SELECT a, b AS a FROM t",
            "DROP TABLE t",
            "CREATE TABLE t (a BIGINT, b INT) USING parquet",
            "INSERT INTO t VALUES (3000000000, 7)",
        ],
    )
    .await?;
    let cannot_up_cast = "CANNOT_UP_CAST_DATATYPE] Cannot up cast a from \"BIGINT\" to \"INT\"";
    let refused = [
        ("SELECT * FROM vd", "CAST_OVERFLOW"),
        ("SELECT * FROM vb", cannot_up_cast),
    ];
    assert_refused(&tables, &refused).await?;
    assert_rows(
        &tables,
        &[
            ("SELECT b, typeof(b) FROM vd", "7|string"),
            (
                "SELECT *, typeof(a), typeof(b) FROM vt",
                "3000000000|7|bigint|int",
            ),
            ("SELECT * FROM ve", "3000000000|7"),
            ("SELECT x, typeof(x) FROM vn", "3000000000|bigint"),
            ("SELECT y, typeof(y) FROM va", "7|string"),
        ],
    )
    .await?;
    run(
        &tables,
        &[
            "DROP TABLE t",
            "CREATE TABLE t (b INT, A SMALLINT, c STRING) USING parquet",
            "INSERT INTO t VALUES (7, 3, 'c')",
        ],
    )
    .await?;
    assert_rows(
        &tables,
        &[
            ("SELECT *, typeof(a) FROM vd", "3|7|int"),
            ("SELECT * FROM vd v WHERE v.b = '7'", "3|7"),
            ("SELECT *, typeof(a) FROM vb", "3|7|int"),
            ("SELECT * FROM vt", "3|7"),
            ("SELECT * FROM ve", "7|3|c"),
            ("SELECT x, y FROM vn", "3|7"),
        ],
    )
    .await?;
    run(
        &tables,
        &[
            "DROP TABLE t",
            "CREATE TABLE t (a INT, z INT) USING parquet",
        ],
    )
    .await?;
    assert_refused(
        &tables,
        &[
            (
                "SELECT * FROM vd",
                "[INCOMPATIBLE_VIEW_SCHEMA_CHANGE] The SQL query of view `spark_catalog`.`default`.`vd` has an incompatible schema change and column b cannot be resolved. Expected 1 columns named b but got []. Please try to re-create the view by running: CREATE OR REPLACE VIEW spark_catalog.default.vd AS SELECT * FROM t.",
            ),
            ("SELECT * FROM vt", "INCOMPATIBLE_VIEW_SCHEMA_CHANGE"),
        ],
    )
    .await?;
    assert_rows(&tables, &[("SELECT count(z) FROM ve", "0")]).await
}

#[tokio::test]
async fn settings_are_those_of_the_creation() -> Result<()> {
    let tables = Tables::new()?;
    let create = async |config: PlanConfig, statement: &str| {
        tables.sql_with_config(statement, config).await.map(|_| ())
    };
    let config = PlanConfig {
        ansi_mode: false,
        session_timezone: "Asia/Tokyo".into(),
        group_by_ordinal: false,
        ..Default::default()
    };
    let query = "SELECT CAST('x' AS INT) AS c, 1 / 0 AS z, hour(timestamp_seconds(0)) AS h, \
        CAST(timestamp_seconds(0) AS STRING) AS s, count(*) AS n FROM range(3) GROUP BY 1";
    create(config.clone(), &format!("CREATE VIEW legacy AS {query}")).await?;
    create(
        PlanConfig::default(),
        "CREATE VIEW strict AS SELECT CAST('x' AS INT) AS c",
    )
    .await?;
    let case_sensitive = PlanConfig {
        case_sensitive: true,
        ..Default::default()
    };
    create(case_sensitive, "CREATE VIEW cases AS SELECT 1 AS a, 2 AS A").await?;
    assert_rows(
        &tables,
        &[
            ("SELECT * FROM legacy", "||9|1970-01-01 09:00:00|3"),
            ("SELECT * FROM cases", "1|2"),
        ],
    )
    .await?;
    let read = tables.sql_with_config("SELECT * FROM strict", config).await;
    let error = read.err().map(|error| error.to_string());
    assert!(error.is_some_and(|error| error.contains("CAST_INVALID_INPUT")));
    Ok(())
}

#[tokio::test]
async fn the_record_is_shown_only_as_the_schema_mode() -> Result<()> {
    let tables = Tables::new()?;
    run(
        &tables,
        &[
            "CREATE VIEW v COMMENT 'c' TBLPROPERTIES ('k' = 'v') AS SELECT 1 AS a",
            "CREATE VIEW w (a) WITH SCHEMA EVOLUTION COMMENT 'c' AS SELECT 1 AS a",
        ],
    )
    .await?;
    let shown = async |view: &str| -> Result<String> {
        let statement = format!("SHOW CREATE TABLE {view}");
        Ok(rows_of(&tables.sql(&statement).await?)?.join(""))
    };
    assert_eq!(
        shown("v").await?,
        "CREATE VIEW default.v (\n  a)\nCOMMENT 'c'\nTBLPROPERTIES (\n  'k' = 'v')\nWITH SCHEMA COMPENSATION\nAS SELECT 1 AS a\n"
    );
    assert!(shown("w").await?.contains("WITH SCHEMA TYPE EVOLUTION\n"));
    assert_rows(&tables, &[("SHOW TBLPROPERTIES v", "k|v")]).await?;
    let described = rows_of(&tables.sql("DESCRIBE EXTENDED v").await?)?;
    assert!(described.iter().all(|row| !row.contains("sqlConfig")));

    // The mode stays with another query, and goes with another view.
    for (statement, mode) in [
        ("ALTER VIEW v WITH SCHEMA BINDING", "BINDING"),
        ("ALTER VIEW v AS SELECT 2 AS q", "BINDING"),
        ("ALTER VIEW v SET TBLPROPERTIES ('k' = 'w')", "BINDING"),
        ("CREATE OR REPLACE VIEW v AS SELECT 2 AS q", "COMPENSATION"),
        (
            "ALTER VIEW v AS WITH schema AS (SELECT 1 AS a) SELECT * FROM schema",
            "COMPENSATION",
        ),
    ] {
        run(&tables, &[statement]).await?;
        let shown = shown("v").await?;
        assert!(
            shown.contains(&format!("\nWITH SCHEMA {mode}\n")),
            "{statement}: {shown}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn what_a_view_cannot_remember_is_refused() -> Result<()> {
    let tables = Tables::new()?;
    run(
        &tables,
        &[
            "CREATE TEMPORARY VIEW tv AS SELECT 1 AS a",
            "CREATE GLOBAL TEMPORARY VIEW gv AS SELECT 1 AS a",
            "DECLARE VARIABLE x INT DEFAULT 3",
            "CREATE VIEW cte AS WITH tv AS (SELECT 2 AS a) SELECT * FROM tv",
        ],
    )
    .await?;
    let refused = "[INVALID_TEMP_OBJ_REFERENCE] Cannot create the persistent object `spark_catalog`.`default`.`v` of the type VIEW because it references to the temporary object ";
    let mode = "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE";
    assert_rows(&tables, &[("SELECT * FROM cte", "2")]).await?;
    assert_refused(
        &tables,
        &[
            (
                "CREATE VIEW v AS SELECT * FROM tv",
                &format!("{refused}`tv` of the type VIEW"),
            ),
            (
                "CREATE VIEW v AS SELECT (SELECT max(a) FROM tv) AS m",
                &format!("{refused}`tv`"),
            ),
            (
                "CREATE VIEW v AS SELECT * FROM global_temp.gv",
                &format!("{refused}`gv`"),
            ),
            (
                "CREATE VIEW v AS SELECT x AS a",
                &format!("{refused}`x` of the type VARIABLE"),
            ),
            (
                "CREATE TEMPORARY VIEW v WITH SCHEMA BINDING AS SELECT 1 AS a",
                mode,
            ),
            (
                "CREATE VIEW v WITH SCHEMA BINDING WITH SCHEMA EVOLUTION AS SELECT 1 AS a",
                "[DUPLICATE_CLAUSES] Found duplicate clauses: WITH SCHEMA.",
            ),
        ],
    )
    .await
}
