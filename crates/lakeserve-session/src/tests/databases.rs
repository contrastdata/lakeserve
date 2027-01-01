//! Statements about databases. The expected rows are Spark 4.1.1's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn described(tables: &Tables) -> Result<Vec<String>> {
    rows_of(&tables.sql("DESCRIBE DATABASE EXTENDED d").await?)
}

#[test]
fn alter_database_changes_what_describe_shows() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables
            .sql("CREATE DATABASE d COMMENT 'first' WITH DBPROPERTIES ('a' = '1', 'b' = '2')")
            .await?;
        for (statement, name, expected) in [
            ("COMMENT ON DATABASE d IS 'second'", "Comment", "second"),
            ("COMMENT ON SCHEMA d IS NULL", "Comment", ""),
            (
                "ALTER DATABASE d SET DBPROPERTIES ('b' = '3', 'c' = '4')",
                "Properties",
                "((a,1),(b,3),(c,4))",
            ),
            (
                "ALTER NAMESPACE d UNSET PROPERTIES ('a', 'none')",
                "Properties",
                "((b,3),(c,4))",
            ),
            (
                "ALTER SCHEMA d UNSET DBPROPERTIES IF EXISTS ('b')",
                "Properties",
                "((c,4))",
            ),
            (
                "ALTER DATABASE d SET LOCATION '/tmp/elsewhere'",
                "Location",
                "/tmp/elsewhere",
            ),
        ] {
            tables.sql(statement).await?;
            let rows = described(&tables).await?;
            let row = format!("{name}|{expected}");
            assert!(rows.contains(&row), "{statement}: {rows:?}");
        }
        for statement in [
            "COMMENT ON DATABASE none IS 'x'",
            "ALTER DATABASE none SET DBPROPERTIES ('a' = '1')",
        ] {
            assert!(tables.sql(statement).await.is_err(), "{statement}");
        }
        Ok(())
    })
}

#[test]
fn show_current_namespace() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.sql("CREATE DATABASE d").await?;
        let before = rows_of(&tables.sql("SHOW CURRENT NAMESPACE").await?)?;
        tables.sql("USE d").await?;
        let after = rows_of(&tables.sql("SHOW CURRENT SCHEMA").await?)?;
        let namespace = |rows: &[String]| rows[0].split_once('|').map(|(_, n)| n.to_string());
        assert_eq!(namespace(&before).as_deref(), Some("default"));
        assert_eq!(namespace(&after).as_deref(), Some("d"));
        Ok(())
    })
}

#[test]
fn refresh_of_a_path_reads_its_new_files() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let path = tables.dir.path().join("files");
        std::fs::create_dir(&path)?;
        std::fs::write(path.join("a.csv"), "1\n")?;
        let path = path.display();
        let query = format!("SELECT count(*) FROM csv.`{path}`");
        assert_eq!(rows_of(&tables.sql(&query).await?)?, ["1"]);
        std::fs::write(format!("{path}/b.csv"), "2\n")?;
        tables.sql(&format!("REFRESH '{path}'")).await?;
        assert_eq!(rows_of(&tables.sql(&query).await?)?, ["2"]);
        Ok(())
    })
}
