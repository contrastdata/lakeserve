//! `SHOW` and `DESCRIBE` statements have the columns of Spark's, by whose names tools read them.
//! The expected rows are those of Spark 4.1.1 and Iceberg 1.11.0, without the locations and who
//! made a table when.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// The rows of a statement after the names of its columns.
async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let batches = (tables.sql(sql).await).map_err(|error| format!("{sql}: {error}"))?;
    let mut rows = rows_of(&batches)?;
    if let Some(batch) = batches.first() {
        let schema = batch.schema();
        let names = schema.fields().iter().map(|field| field.name().as_str());
        rows.insert(0, names.collect::<Vec<_>>().join("|"));
    }
    Ok(rows)
}

async fn run(tables: &Tables, statements: &[&str]) -> Result<()> {
    for statement in statements {
        rows(tables, statement).await?;
    }
    Ok(())
}

#[test]
fn listings_have_the_columns_of_spark() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        run(
            &tables,
            &[
                "CREATE SCHEMA ana",
                "CREATE TABLE ana.t (id BIGINT COMMENT 'key', `a b` INT) USING parquet",
                "CREATE VIEW ana.v AS SELECT id FROM ana.t",
                "CREATE TEMPORARY VIEW tv AS SELECT 1 AS a",
            ],
        )
        .await?;
        for (statement, expected) in [
            ("SHOW DATABASES LIKE 'a*'", vec!["namespace", "ana"]),
            ("SHOW SCHEMAS 'nope'", vec!["namespace"]),
            (
                "SHOW VIEWS IN ana",
                vec!["namespace|viewName|isTemporary", "ana|v|false", "|tv|true"],
            ),
            (
                "SHOW VIEWS LIKE 't*'",
                vec!["namespace|viewName|isTemporary", "|tv|true"],
            ),
            ("SHOW COLUMNS IN ana.t", vec!["col_name", "id", "a b"]),
            ("SHOW COLUMNS IN tv", vec!["col_name", "a"]),
        ] {
            assert_eq!(rows(&tables, statement).await?, expected, "{statement}");
        }
        assert_eq!(rows(&tables, "SHOW CATALOGS").await?[0], "catalog");
        Ok(())
    })
}

#[test]
fn describe_tells_how_a_table_is_partitioned() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        run(
            &tables,
            &[
                "CREATE TABLE t (id BIGINT COMMENT 'key', d DATE, p STRING) USING parquet \
               PARTITIONED BY (d, p) COMMENT 'facts'",
            ],
        )
        .await?;
        let columns = [
            "col_name|data_type|comment",
            "id|bigint|key",
            "d|date|",
            "p|string|",
            "# Partition Information||",
            "# col_name|data_type|comment",
            "d|date|",
            "p|string|",
        ];
        assert_eq!(rows(&tables, "DESCRIBE t").await?, columns);
        let extended = rows(&tables, "DESCRIBE EXTENDED t").await?;
        assert_eq!(extended[..8], columns);
        assert_eq!(extended[8..10], ["||", "# Detailed Table Information||"]);
        for row in [
            "Database|default|",
            "Table|t|",
            "Provider|parquet|",
            "Comment|facts|",
        ] {
            assert!(extended.iter().any(|other| other == row), "{extended:?}");
        }

        let tables = local().await?;
        run(
            &tables,
            &[
                "CREATE TABLE h (id BIGINT, ts TIMESTAMP, p STRING, `a b` INT) USING iceberg \
               PARTITIONED BY (days(ts), bucket(4, id), truncate(3, p), `a b`)",
            ],
        )
        .await?;
        assert_eq!(
            rows(&tables, "DESCRIBE h").await?[5..],
            [
                "||",
                "# Partitioning||",
                "Part 0|days(ts)|",
                "Part 1|bucket(4, id)|",
                "Part 2|truncate(3, p)|",
                "Part 3|`a b`|",
            ]
        );
        Ok(())
    })
}

#[test]
fn extended_tables_have_their_schema_as_a_tree() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        run(
            &tables,
            &[
                "CREATE TABLE t (id BIGINT, s STRUCT<a: INT, b: ARRAY<STRING>>, \
                 m MAP<STRING, STRUCT<q: TINYINT>>, h SMALLINT, n DECIMAL(2, 1)) USING parquet \
                 COMMENT 'facts' TBLPROPERTIES ('k'='v')",
            ],
        )
        .await?;
        let rows = rows(&tables, "SHOW TABLE EXTENDED LIKE 't'").await?;
        assert_eq!(rows[0], "namespace|tableName|isTemporary|information");
        let (details, tree) = rows[1..].join("\n").split_once("Schema: ").map_or_else(
            || Err(format!("{rows:?} have no schema")),
            |(details, tree)| Ok((details.to_string(), tree.to_string())),
        )?;
        assert!(details.contains("\nComment: facts\n"), "{details}");
        assert!(details.contains("\nTable Properties: [k=v]\n"), "{details}");
        assert_eq!(
            tree.lines().map(str::trim_end).collect::<Vec<_>>(),
            [
                "root",
                " |-- id: long (nullable = true)",
                " |-- s: struct (nullable = true)",
                " |    |-- a: integer (nullable = true)",
                " |    |-- b: array (nullable = true)",
                " |    |    |-- element: string (containsNull = true)",
                " |-- m: map (nullable = true)",
                " |    |-- key: string",
                " |    |-- value: struct (valueContainsNull = true)",
                " |    |    |-- q: byte (nullable = true)",
                " |-- h: short (nullable = true)",
                " |-- n: decimal(2,1) (nullable = true)",
                "",
            ]
        );
        Ok(())
    })
}
