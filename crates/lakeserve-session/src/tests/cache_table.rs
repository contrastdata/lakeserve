//! `CACHE TABLE` and its kin, which change what `spark.catalog.isCached` tells but no read.

use datafusion::arrow::array::AsArray;
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn is_cached(tables: &Tables, table: &str) -> Result<bool> {
    let command = CatalogCommand::IsCached {
        table: table.split('.').map(str::to_owned).collect(),
    };
    let manager = tables.session.extension::<CatalogManager>()?;
    let batch = command
        .execute(&tables.session.task_ctx(), &manager)
        .await?;
    Ok(batch.column(0).as_boolean().value(0))
}

#[test]
fn a_session_knows_the_tables_that_it_cached() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.set_text_indexes(false);
        tables.create("t", "a INT", "iceberg").await?;
        tables.sql("INSERT INTO t VALUES (1), (2)").await?;
        assert!(!is_cached(&tables, "t").await?);
        tables.sql("CACHE TABLE t").await?;
        assert!(is_cached(&tables, "t").await?);
        // Reads see what is written after.
        tables.sql("INSERT INTO t VALUES (3)").await?;
        let rows = rows_of(&tables.sql("SELECT count(*) FROM t").await?)?;
        assert_eq!(rows, ["3"]);
        for sql in ["UNCACHE TABLE t", "UNCACHE TABLE t"] {
            tables.sql(sql).await?;
            assert!(!is_cached(&tables, "t").await?);
        }
        tables.sql("CACHE LAZY TABLE t").await?;
        tables.sql("CLEAR CACHE").await?;
        assert!(!is_cached(&tables, "t").await?);

        tables.sql("CACHE TABLE t").await?;
        tables.sql("DROP TABLE t").await?;
        // At another location, as the files of an external table stay.
        let location = tables.dir.path().join("other");
        tables
            .sql(&format!(
                "CREATE TABLE t (a INT) USING iceberg LOCATION '{}'",
                location.display()
            ))
            .await?;
        assert!(!is_cached(&tables, "t").await?);
        Ok(())
    })
}

#[test]
fn a_cached_query_is_a_temporary_view() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.sql("CACHE LAZY TABLE v AS SELECT 1 AS a").await?;
        let options = "OPTIONS ('storageLevel' 'DISK_ONLY')";
        tables
            .sql(&format!("CACHE TABLE w {options} SELECT a + 1 AS b FROM v"))
            .await?;
        let rows = rows_of(&tables.sql("SELECT a, b FROM v, w").await?)?;
        assert_eq!(rows, ["1|2"]);
        assert!(is_cached(&tables, "v").await? && is_cached(&tables, "w").await?);
        tables.sql("UNCACHE TABLE v").await?;
        assert!(!is_cached(&tables, "v").await?);
        assert_eq!(rows_of(&tables.sql("SELECT a FROM v").await?)?, ["1"]);
        tables.sql("CACHE TABLE v").await?;
        tables.sql("DROP VIEW v").await?;
        tables
            .sql("CREATE TEMPORARY VIEW v AS SELECT 2 AS a")
            .await?;
        assert!(!is_cached(&tables, "v").await?);
        Ok(())
    })
}

#[test]
fn only_what_exists_can_be_cached() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.sql("CACHE TABLE v AS SELECT 1 AS a").await?;
        for refused in [
            "CACHE TABLE nope",
            "UNCACHE TABLE nope",
            "CACHE TABLE v AS SELECT 2 AS a",
            "CACHE TABLE d.x AS SELECT 2 AS a",
            "CACHE TABLE v OPTIONS ('storageLevel' 'NOPE')",
        ] {
            assert!(tables.sql(refused).await.is_err(), "{refused}");
        }
        tables.sql("UNCACHE TABLE IF EXISTS nope").await?;
        Ok(())
    })
}
