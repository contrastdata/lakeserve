//! `ALTER VIEW`, whose outcomes are Spark 4.1.1's.

use super::tables::{Result, Tables, rows_of};

/// Whether the statement fails for the reason.
async fn refused(tables: &Tables, statement: &str, reason: &str) -> Result<()> {
    let error = tables.sql(statement).await.err();
    let error = error.ok_or_else(|| format!("accepted: {statement}"))?;
    assert!(error.to_string().contains(reason), "{statement}: {error}");
    Ok(())
}

#[tokio::test]
async fn a_view_gets_another_query_name_or_property() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE VIEW v COMMENT 'vc' TBLPROPERTIES ('m' = 'n') AS SELECT 1 AS a, 2 AS b")
        .await?;
    tables.sql("ALTER VIEW v AS SELECT 3 AS q").await?;
    let shown = rows_of(&tables.sql("SHOW CREATE TABLE v").await?)?.join("\n");
    for part in ["  q)", "COMMENT 'vc'", "'m' = 'n'", "AS SELECT 3 AS q"] {
        assert!(shown.contains(part), "{part} is not in {shown}");
    }

    tables.sql("ALTER VIEW v RENAME TO w").await?;
    assert_eq!(rows_of(&tables.sql("SELECT q FROM w").await?)?, ["3"]);
    assert!(tables.sql("SELECT * FROM v").await.is_err());

    tables
        .sql("ALTER VIEW w SET TBLPROPERTIES ('m' = 'o', 'x' = 'y')")
        .await?;
    let properties = async || rows_of(&tables.sql("SHOW TBLPROPERTIES w").await?);
    assert_eq!(properties().await?, ["m|o", "x|y"]);
    for _ in 0..2 {
        tables.sql("ALTER VIEW w UNSET TBLPROPERTIES ('m')").await?;
        assert_eq!(properties().await?, ["x|y"]);
    }

    // The other view is as it was when a view cannot take its name.
    tables.sql("CREATE VIEW v AS SELECT 5 AS a").await?;
    assert!(tables.sql("ALTER VIEW w RENAME TO v").await.is_err());
    assert_eq!(rows_of(&tables.sql("SELECT * FROM v").await?)?, ["5"]);
    assert_eq!(rows_of(&tables.sql("SELECT * FROM w").await?)?, ["3"]);
    Ok(())
}

#[tokio::test]
async fn a_temporary_view_gets_another_query_or_name() -> Result<()> {
    let tables = Tables::new()?;
    for (create, name) in [
        ("CREATE TEMPORARY VIEW tv", "tv"),
        ("CREATE GLOBAL TEMPORARY VIEW gv", "global_temp.gv"),
    ] {
        tables.sql(&format!("{create} AS SELECT 1 AS a")).await?;
        tables
            .sql(&format!("ALTER VIEW {name} AS SELECT 7 AS b"))
            .await?;
        let renamed = name.replace('v', "w");
        tables
            .sql(&format!("ALTER VIEW {name} RENAME TO {renamed}"))
            .await?;
        let read = tables.sql(&format!("SELECT b FROM {renamed}")).await?;
        assert_eq!(rows_of(&read)?, ["7"]);
        assert!(tables.sql(&format!("SELECT * FROM {name}")).await.is_err());
        let set = format!("ALTER VIEW {renamed} SET TBLPROPERTIES ('a' = 'b')");
        refused(&tables, &set, "EXPECT_PERMANENT_VIEW_NOT_TEMP").await?;
    }
    Ok(())
}

#[tokio::test]
async fn only_views_are_altered() -> Result<()> {
    let tables = Tables::new()?;
    tables.create("t", "a INT", "parquet").await?;
    for (statement, reason) in [
        ("ALTER VIEW nope AS SELECT 1", "nope"),
        ("ALTER VIEW t AS SELECT 1", "EXPECT_VIEW_NOT_TABLE"),
        ("ALTER VIEW t RENAME TO u", "EXPECT_VIEW_NOT_TABLE"),
    ] {
        refused(&tables, statement, reason).await?;
    }
    Ok(())
}
