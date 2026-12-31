//! Names of temporary views, which differ in more than case, as in Spark.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn a_temporary_view_is_found_whatever_the_case_of_its_name() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE TEMPORARY VIEW Recent AS SELECT 1 AS a")
        .await?;
    for name in ["Recent", "recent", "RECENT", "`rEcent`"] {
        let sql = format!("SELECT a FROM {name}");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, ["1"], "{sql}");
    }
    assert!(
        tables
            .sql("CREATE TEMPORARY VIEW recent AS SELECT 2 AS a")
            .await
            .is_err()
    );
    tables
        .sql("CREATE OR REPLACE TEMPORARY VIEW recent AS SELECT 3 AS a")
        .await?;
    assert_eq!(rows_of(&tables.sql("SELECT a FROM Recent").await?)?, ["3"]);
    tables.sql("DROP VIEW RECENT").await?;
    assert!(tables.sql("SELECT a FROM Recent").await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_global_temporary_view_is_found_whatever_the_case_of_its_name() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE GLOBAL TEMPORARY VIEW Shared AS SELECT 1 AS a")
        .await?;
    for name in ["global_temp.Shared", "GLOBAL_TEMP.shared"] {
        let sql = format!("SELECT a FROM {name}");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, ["1"], "{sql}");
    }
    Ok(())
}
