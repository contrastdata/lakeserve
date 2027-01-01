//! Hive's `FROM t INSERT INTO a SELECT ... INSERT INTO b SELECT ...`.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    for name in ["t", "u"] {
        tables.create(name, "a INT, s STRING", "iceberg").await?;
    }
    tables.create("v", "a INT", "iceberg").await?;
    tables
        .sql("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'x')")
        .await?;
    Ok(tables)
}

async fn rows(tables: &Tables, table: &str) -> Result<Vec<String>> {
    let sql = format!("SELECT * FROM {table} ORDER BY 1");
    rows_of(&tables.sql(&sql).await?)
}

#[test]
fn each_insert_selects_from_the_source() -> Result<()> {
    on_server_stack(|| async {
        let tables = tables().await?;
        let sql = "FROM t \
             INSERT INTO u SELECT a, s WHERE a > 1 \
             INSERT INTO TABLE v SELECT max(a) GROUP BY s HAVING count(*) > 1 \
             INSERT INTO v SELECT a ORDER BY a LIMIT 1";
        tables.sql(sql).await?;
        assert_eq!(rows(&tables, "u").await?, ["2|y", "3|x"]);
        assert_eq!(rows(&tables, "v").await?, ["1", "3"]);

        // A source with a join, a CTE and a list of columns.
        let sql = "WITH q AS (SELECT a + 10 AS b FROM t) \
             FROM q JOIN t ON q.b = t.a + 10 \
             INSERT OVERWRITE TABLE u (s, a) SELECT s, b WHERE a = 1 \
             INSERT OVERWRITE v SELECT DISTINCT 7";
        tables.sql(sql).await?;
        assert_eq!(rows(&tables, "u").await?, ["11|x"]);
        assert_eq!(rows(&tables, "v").await?, ["7"]);

        let sql = "FROM (SELECT 5 AS a, 'z' AS s) x INSERT INTO u BY NAME SELECT s, a";
        tables.sql(sql).await?;
        assert_eq!(rows(&tables, "u").await?, ["5|z", "11|x"]);
        let sql =
            "FROM t INSERT INTO v SELECT e LATERAL VIEW explode(array(a, a)) l AS e WHERE a = 2";
        tables.sql(sql).await?;
        assert_eq!(rows(&tables, "v").await?, ["2", "2", "7"]);
        Ok(())
    })
}

#[test]
fn the_source_is_read_as_it_was() -> Result<()> {
    on_server_stack(|| async {
        let tables = tables().await?;
        let sql = "FROM t INSERT INTO t SELECT a + 10, s INSERT INTO v SELECT count(*)";
        tables.sql(sql).await?;
        assert_eq!(rows(&tables, "v").await?, ["3"]);
        assert_eq!(rows(&tables, "t").await?.len(), 6);
        Ok(())
    })
}

#[test]
fn what_is_not_a_multi_insert_is_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = tables().await?;
        for refused in [
            "SELECT a FROM t INSERT INTO v SELECT a",
            "FROM t SELECT a INSERT INTO v SELECT a",
            "FROM t LIMIT 1 INSERT INTO v SELECT a",
            "FROM t INSERT INTO v",
            "FROM t INSERT INTO v SELECT a INSERT INTO nope SELECT a",
            "FROM t INSERT INTO v SELECT a SELECT a",
        ] {
            assert!(tables.sql(refused).await.is_err(), "{refused}");
        }
        assert_eq!(rows(&tables, "v").await?, Vec::<String>::new());
        // Without an insert, it is a query.
        assert_eq!(rows_of(&tables.sql("FROM t SELECT max(a)").await?)?, ["3"]);
        Ok(())
    })
}
