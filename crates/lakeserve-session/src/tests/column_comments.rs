//! Whose comment a column of a query, of a view and of a table made from a query has. The expected
//! ones are those of Spark 4.1.1.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    tables
        .sql(
            "CREATE TABLE t (id INT COMMENT 'the id', \
             s STRUCT<f: INT COMMENT 'field', g: ARRAY<STRUCT<h: INT COMMENT 'deep'>>> COMMENT 'a struct', \
             n STRING COMMENT 'it''s') USING parquet",
        )
        .await?;
    Ok(tables)
}

/// The comments in the rows of a DESCRIBE, where `-` stands for none.
async fn comments(tables: &Tables, statement: &str) -> Result<String> {
    let rows = rows_of(&tables.sql(statement).await?)?;
    let comment = |row: &String| match row.rsplit('|').next() {
        None | Some("") => "-".to_string(),
        Some(comment) => comment.to_string(),
    };
    Ok(rows.iter().map(comment).collect::<Vec<_>>().join(", "))
}

#[test]
fn what_a_query_computes_has_no_comment() -> Result<()> {
    on_server_stack(|| async {
        let tables = tables().await?;
        let queries = [
            (
                "SELECT id AS z, (id), s.f, s.g[0].h, n FROM t",
                "the id, the id, field, deep, it's",
            ),
            (
                "SELECT CAST(id AS INT), CAST(id AS BIGINT), nvl(id, 1), id + 1 FROM t",
                "-, -, -, -",
            ),
            (
                "SELECT id, max(id) OVER (), lag(id) OVER (ORDER BY id) FROM t",
                "the id, -, -",
            ),
            (
                "SELECT id, min(id), first(n) FROM t GROUP BY id",
                "the id, -, -",
            ),
            (
                "SELECT id, n FROM t GROUP BY ROLLUP (id, n)",
                "the id, it's",
            ),
            (
                "SELECT (SELECT max(id) FROM t), (SELECT id FROM t LIMIT 1)",
                "-, -",
            ),
            ("SELECT id + 1 AS x FROM t UNION ALL SELECT id FROM t", "-"),
            ("SELECT id FROM t UNION SELECT id + 1 FROM t", "the id"),
            ("SELECT id FROM t INTERSECT SELECT 1", "the id"),
            (
                "SELECT DISTINCT id FROM t WHERE id > 1 ORDER BY id LIMIT 1",
                "the id",
            ),
            (
                "SELECT a.id, b.n FROM t a LEFT JOIN t b USING (id)",
                "the id, it's",
            ),
            ("SELECT id FROM t a RIGHT JOIN t b USING (id)", "the id"),
            ("SELECT id FROM t a FULL JOIN t b USING (id)", "-"),
            (
                "SELECT * FROM (SELECT id, n FROM t) PIVOT (max(n) FOR id IN (1, 2))",
                "-, -",
            ),
            (
                "WITH c AS (SELECT id, id + 1 AS j FROM t) SELECT * FROM c",
                "the id, -",
            ),
        ];
        for (query, expected) in queries {
            let comments = comments(&tables, &format!("DESCRIBE QUERY {query}")).await?;
            assert_eq!(comments, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn views_and_tables_keep_the_comments_of_their_query() -> Result<()> {
    on_server_stack(|| async {
        let tables = tables().await?;
        for kind in ["VIEW", "TEMPORARY VIEW"] {
            let create =
                format!("CREATE {kind} v (a COMMENT 'mine', b, c) AS SELECT id, s, id + 1 FROM t");
            tables.sql(&create).await?;
            for describe in ["DESCRIBE v", "DESCRIBE QUERY SELECT * FROM v"] {
                let comments = comments(&tables, describe).await?;
                assert_eq!(comments, "mine, a struct, -", "{kind}: {describe}");
            }
            tables.sql("DROP VIEW v").await?;
        }
        tables.sql("CREATE VIEW v AS SELECT id, n FROM t").await?;
        tables
            .sql("ALTER VIEW v AS SELECT n AS k, id FROM t")
            .await?;
        assert_eq!(comments(&tables, "DESCRIBE v").await?, "it's, the id");

        tables
            .sql("CREATE TABLE c USING parquet AS SELECT id, s, n, id + 1 AS j FROM t")
            .await?;
        assert_eq!(
            comments(&tables, "DESCRIBE c").await?,
            "the id, a struct, it's, -"
        );
        let statement = rows_of(&tables.sql("SHOW CREATE TABLE c").await?)?.join("\n");
        let columns = "  id INT COMMENT 'the id',\n  \
             s STRUCT<f: INT COMMENT 'field', g: ARRAY<STRUCT<h: INT COMMENT 'deep'>>> \
             COMMENT 'a struct',\n  n STRING COMMENT 'it\\'s',\n  j INT)";
        assert!(statement.contains(columns), "{statement}");
        Ok(())
    })
}
