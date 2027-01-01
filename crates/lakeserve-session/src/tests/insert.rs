//! INSERT into tables of the memory catalog, checked against Spark's results.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::assert_batches_sorted_eq;
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn insert_by_position_takes_queries_with_duplicate_column_names() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create("t", "id BIGINT, extra INT", "parquet")
        .await?;
    tables
        .sql("INSERT INTO t SELECT id, CAST(id AS INT) FROM range(2)")
        .await?;
    tables
        .sql("INSERT INTO t (extra, id) SELECT *, CAST(id AS INT) FROM range(2, 3)")
        .await?;
    let rows = tables.sql("SELECT id, extra FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+-------+",
            "| id | extra |",
            "+----+-------+",
            "| 0  | 0     |",
            "| 1  | 1     |",
            "| 2  | 2     |",
            "+----+-------+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn insert_matches_struct_fields_by_position_or_by_name() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create("t", "id BIGINT, st STRUCT<aa: INT, b: STRING>", "parquet")
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, NAMED_STRUCT('a', 1, 'b', 'x'))")
        .await?;
    tables
        .sql("INSERT INTO t (st, id) VALUES (NAMED_STRUCT('b', 2, 'a', 'y'), 2)")
        .await?;
    tables
        .sql("INSERT INTO t BY NAME SELECT NAMED_STRUCT('b', 'z', 'aa', 3) AS st, 3L AS id")
        .await?;
    let rows = tables.sql("SELECT id, st.aa, st.b FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+----+---+",
            "| id | aa | b |",
            "+----+----+---+",
            "| 1  | 1  | x |",
            "| 2  | 2  | y |",
            "| 3  | 3  | z |",
            "+----+----+---+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn insert_raises_spark_errors() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create(
            "t",
            "id BIGINT NOT NULL, i INT, d DATE, s STRING, st STRUCT<a: INT, b: STRING>",
            "parquet",
        )
        .await?;
    for (sql, condition) in [
        (
            "INSERT INTO t VALUES (1, 2, '2024-01-01', 's', NULL)",
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]",
        ),
        (
            "INSERT INTO t VALUES ('1', 2, NULL, 's', NULL)",
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]",
        ),
        (
            "INSERT INTO t VALUES (1, 2, NULL, 's', NAMED_STRUCT('a', 'x', 'b', 'y'))",
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]",
        ),
        (
            "INSERT INTO t VALUES (1, 2, NULL, 's', NAMED_STRUCT('a', 1))",
            "[INCOMPATIBLE_DATA_FOR_TABLE.STRUCT_MISSING_FIELDS]",
        ),
        (
            "INSERT INTO t VALUES (1, 2, NULL, 's', NAMED_STRUCT('a', 1, 'b', 'y', 'c', 2))",
            "[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS]",
        ),
        (
            "INSERT INTO t VALUES (1, 2)",
            "[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]",
        ),
        (
            "INSERT INTO t VALUES (1, 2, NULL, 's', NULL, 3)",
            "[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]",
        ),
        (
            "INSERT INTO t (id, s) VALUES (1)",
            "[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]",
        ),
        (
            "INSERT INTO t BY NAME SELECT 1L AS id, 2 AS i, DATE '2024-01-01' AS d, 's' AS s, \
             NULL AS st, 3 AS nope",
            "[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS]",
        ),
        (
            "INSERT INTO t BY NAME SELECT 2 AS i, DATE '2024-01-01' AS d, 's' AS s, NULL AS st",
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA]",
        ),
        (
            "INSERT INTO t SELECT 1, 3000000000L, NULL, NULL, NULL",
            "[CAST_OVERFLOW_IN_TABLE_INSERT]",
        ),
        (
            "INSERT INTO t SELECT IF(id = 1, NULL, id), 1, NULL, NULL, NULL FROM range(2)",
            "[NOT_NULL_ASSERT_VIOLATION]",
        ),
    ] {
        let error = tables
            .sql(sql)
            .await
            .err()
            .ok_or_else(|| format!("{sql} succeeded"))?;
        assert!(error.to_string().contains(condition), "{sql}: {error}");
    }
    Ok(())
}

#[tokio::test]
async fn insert_converts_values_as_spark_casts_them() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create(
            "t",
            "id BIGINT, s STRING, i INT, d DECIMAL(4, 1)",
            "parquet",
        )
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 1.0E10, 2.9, 1.25), (2, CAST(0.5 AS FLOAT), -2, 7)")
        .await?;
    let rows = tables.sql("SELECT id, s, i, d FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+--------+----+-----+",
            "| id | s      | i  | d   |",
            "+----+--------+----+-----+",
            "| 1  | 1.0E10 | 2  | 1.3 |",
            "| 2  | 0.5    | -2 | 7.0 |",
            "+----+--------+----+-----+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn values_rows_take_the_nullability_of_every_row() -> Result<()> {
    let tables = Tables::new()?;
    let rows = tables
        .sql(
            "SELECT a, b[0][0] AS x FROM VALUES (1, MAP(0, ARRAY('a'), 2, ARRAY())), \
             (2, MAP(0, ARRAY(NULL, ''))) AS v(a, b)",
        )
        .await?;
    assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| a | x |",
            "+---+---+",
            "| 1 | a |",
            "| 2 |   |",
            "+---+---+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn sql_column_casts_keep_the_source_name() -> Result<()> {
    let tables = Tables::new()?;
    for expression in ["CAST(id AS INT)", "TRY_CAST(id AS STRING)", "id::INT"] {
        let rows = tables
            .sql(&format!("SELECT {expression} FROM range(1)"))
            .await?;
        assert_eq!(rows[0].schema().field(0).name(), "id");
    }
    Ok(())
}

#[tokio::test]
async fn insert_recursively_assigns_structs_arrays_and_maps() -> Result<()> {
    let tables = Tables::new()?;
    tables.create("nested", "id INT, st STRUCT<outer: STRUCT<a: INT, b: STRING>>, arr ARRAY<STRUCT<a: INT, b: STRING>>, m MAP<INT, STRUCT<a: INT, b: STRING>>", "parquet").await?;
    tables.sql("INSERT INTO nested VALUES (1, NAMED_STRUCT('outer', NAMED_STRUCT('b', 2L, 'a', 1.0E10)), ARRAY(NAMED_STRUCT('b', 3L, 'a', 1.0E10)), MAP(1L, NAMED_STRUCT('b', 4L, 'a', 1.0E10)))").await?;
    tables.sql("INSERT INTO nested BY NAME SELECT 2 AS id, NAMED_STRUCT('OUTER', NAMED_STRUCT('B', 1.0E10, 'A', 5L)) AS st, ARRAY(NAMED_STRUCT('B', 1.0E10, 'A', 6L)) AS arr, MAP(1L, NAMED_STRUCT('B', 1.0E10, 'A', 7L)) AS m").await?;
    let rows = tables.sql("SELECT id, st.outer.a AS sa, st.outer.b AS sb, arr[0].a AS aa, arr[0].b AS ab, m[1].a AS ma, m[1].b AS mb FROM nested").await?;
    assert_batches_sorted_eq!(
        [
            "+----+----+--------+----+--------+----+--------+",
            "| id | sa | sb     | aa | ab     | ma | mb     |",
            "+----+----+--------+----+--------+----+--------+",
            "| 1  | 2  | 1.0E10 | 3  | 1.0E10 | 4  | 1.0E10 |",
            "| 2  | 5  | 1.0E10 | 6  | 1.0E10 | 7  | 1.0E10 |",
            "+----+----+--------+----+--------+----+--------+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn insert_nested_overflow_is_not_silently_null() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create(
            "nested",
            "st STRUCT<a: INT>, arr ARRAY<INT>, m MAP<INT, INT>",
            "parquet",
        )
        .await?;
    for sql in [
        "INSERT INTO nested VALUES (NAMED_STRUCT('a', 3000000000L), NULL, NULL)",
        "INSERT INTO nested VALUES (NULL, ARRAY(3000000000L), NULL)",
        "INSERT INTO nested VALUES (NULL, NULL, MAP(1, 3000000000L))",
        "INSERT INTO nested VALUES (NULL, NULL, MAP(3000000000L, 1))",
    ] {
        let error = tables
            .sql(sql)
            .await
            .err()
            .ok_or_else(|| format!("{sql} succeeded"))?;
        assert!(
            error
                .to_string()
                .contains("[CAST_OVERFLOW_IN_TABLE_INSERT]"),
            "{sql}: {error}"
        );
    }
    tables
        .sql("INSERT INTO nested VALUES (NULL, ARRAY(NULL), MAP(1, NULL))")
        .await?;
    let rows = tables.sql("SELECT st IS NULL AS st_null, arr[0] IS NULL AS arr_null, m[1] IS NULL AS map_null FROM nested").await?;
    assert_batches_sorted_eq!(
        [
            "+---------+----------+----------+",
            "| st_null | arr_null | map_null |",
            "+---------+----------+----------+",
            "| true    | true     | true     |",
            "+---------+----------+----------+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn values_nested_nulls_do_not_discard_later_rows() -> Result<()> {
    let tables = Tables::new()?;
    for values in [
        "(NULL), (MAP(0, ARRAY('a')))",
        "(MAP(0, ARRAY(NULL))), (MAP(0, ARRAY('a')))",
        "(MAP(0, ARRAY('a'))), (MAP(0, ARRAY(NULL)))",
        "(ARRAY(NULL)), (ARRAY('a'))",
    ] {
        let access = if values.starts_with("(ARRAY") {
            "b[0]"
        } else {
            "b[0][0]"
        };
        let rows = tables
            .sql(&format!(
                "SELECT {access} AS x FROM VALUES {values} AS v(b)"
            ))
            .await?;
        assert_batches_sorted_eq!(
            ["+---+", "| x |", "+---+", "|   |", "| a |", "+---+"],
            &rows
        );
    }
    Ok(())
}

#[tokio::test]
async fn iceberg_uuid_sql_roundtrip_preserves_physical_identity() -> Result<()> {
    use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
    use lakeserve_iceberg::io::StoreContext;
    use lakeserve_iceberg::operations::bootstrap::{
        NewTableMetadataStyle, bootstrap_empty_table_metadata,
    };
    use lakeserve_iceberg::spec::{
        ListType, MapType, NestedField, PartitionSpec, PrimitiveType, StructType, Transform, Type,
    };
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    let uuid = || Type::Primitive(PrimitiveType::Uuid);
    let optional = |id, name, ty| Arc::new(NestedField::optional(id, name, ty));
    let schema = lakeserve_iceberg::spec::Schema::builder()
        .with_fields([
            optional(1, "id", Type::Primitive(PrimitiveType::Int)),
            optional(2, "u", uuid()),
            optional(3, "fixed", Type::Primitive(PrimitiveType::Fixed(16))),
            optional(
                4,
                "st",
                Type::Struct(StructType::new(vec![optional(5, "u", uuid())])),
            ),
            optional(
                6,
                "arr",
                Type::List(ListType::new(optional(7, "element", uuid()))),
            ),
            optional(
                8,
                "m",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(9, "key", uuid())),
                    optional(10, "value", uuid()),
                )),
            ),
        ])
        .build()
        .map_err(datafusion::common::DataFusionError::Plan)?;
    let text = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
    for (name, partition) in [
        ("uuids", PartitionSpec::unpartitioned_spec()),
        (
            "uuid_identity",
            PartitionSpec::builder()
                .add_field(2, "u", Transform::Identity)
                .build(),
        ),
        (
            "uuid_bucket",
            PartitionSpec::builder()
                .add_field(2, "u_bucket", Transform::Bucket(8))
                .build(),
        ),
    ] {
        let location = tables.dir.path().join(name);
        let table_url = format!("file://{}/", location.display()).parse()?;
        let store = tables
            .session
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)?;
        bootstrap_empty_table_metadata(
            &table_url,
            &StoreContext::new(store, &table_url)?,
            schema.clone(),
            partition,
            &[("format-version".to_string(), "2".to_string())],
            NewTableMetadataStyle::Hadoop,
        )
        .await?;
        tables
            .sql(&format!(
                "CREATE TABLE {name} USING iceberg LOCATION '{}'",
                location.display()
            ))
            .await?;
        tables.sql(&format!("INSERT INTO {name} VALUES (1, '{}', unhex('00112233445566778899aabbccddeeff'), named_struct('u', '{text}'), array('{text}', NULL), map('{text}', '{text}')), (2, NULL, NULL, NULL, NULL, NULL)", text.to_uppercase())).await?;
        let rows = tables.sql(&format!("SELECT u, st.u AS nested, arr[0] AS element, m['{text}'] AS mapped, hex(fixed) AS fixed_hex FROM {name} WHERE u = '{text}'")).await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let row = rows
            .iter()
            .find(|row| row.num_rows() > 0)
            .ok_or("missing UUID row")?;
        for column in 0..4 {
            assert_eq!(
                datafusion::common::ScalarValue::try_from_array(row.column(column), 0)?.to_string(),
                text
            );
        }
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(row.column(4), 0)?.to_string(),
            "00112233445566778899AABBCCDDEEFF"
        );
        let rows = tables
            .sql(&format!(
                "SELECT l.id FROM {name} l JOIN {name} r ON l.u = r.u"
            ))
            .await?;
        assert_batches_sorted_eq!(["+----+", "| id |", "+----+", "| 1  |", "+----+"], &rows);
        let rows = tables
            .sql(&format!(
                "SELECT id FROM {name} WHERE u <> '{}'",
                text.to_uppercase()
            ))
            .await?;
        assert_batches_sorted_eq!(["+----+", "| id |", "+----+", "| 1  |", "+----+"], &rows);
        let rows = tables
            .sql(&format!("SELECT id FROM {name} WHERE u IS NULL"))
            .await?;
        assert_batches_sorted_eq!(["+----+", "| id |", "+----+", "| 2  |", "+----+"], &rows);
        let rows = tables
            .sql(&format!(
                "SELECT id FROM {name} WHERE u = '00000000-0000-0000-0000-000000000000'"
            ))
            .await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        let mut files = vec![location.join("data")];
        let mut checked = 0;
        while let Some(path) = files.pop() {
            if path.is_dir() {
                files.extend(
                    std::fs::read_dir(path)?
                        .map(|entry| entry.map(|entry| entry.path()))
                        .collect::<std::io::Result<Vec<_>>>()?,
                );
            } else if path
                .extension()
                .is_some_and(|extension| extension == "parquet")
            {
                let reader = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path)?)?;
                let columns = reader.parquet_schema().columns();
                let uuid_column = columns
                    .iter()
                    .find(|column| column.name() == "u")
                    .ok_or("missing UUID Parquet column")?;
                assert_eq!(
                    uuid_column.logical_type_ref(),
                    Some(&datafusion::parquet::basic::LogicalType::Uuid)
                );
                assert_eq!(uuid_column.self_type().get_basic_info().id(), 2);
                let fixed = columns
                    .iter()
                    .find(|column| column.name() == "fixed")
                    .ok_or("missing fixed column")?;
                assert_ne!(
                    fixed.logical_type_ref(),
                    Some(&datafusion::parquet::basic::LogicalType::Uuid)
                );
                checked += 1;
            }
        }
        assert!(checked > 0);
    }
    Ok(())
}

#[tokio::test]
async fn insert_policy_is_independent_of_expression_ansi_mode() -> Result<()> {
    use lakeserve_plan::config::StoreAssignmentPolicy;
    let tables = Tables::new()?;
    tables.create("policy", "i INT", "parquet").await?;
    for sql in [
        "INSERT INTO policy VALUES ('1')",
        "INSERT INTO policy VALUES (3000000000L)",
    ] {
        let error = tables
            .sql_with_config(
                sql,
                PlanConfig {
                    ansi_mode: false,
                    ..Default::default()
                },
            )
            .await
            .err()
            .ok_or("unsafe insert succeeded")?;
        let condition = if sql.contains("'1'") {
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"
        } else {
            "CAST_OVERFLOW_IN_TABLE_INSERT"
        };
        assert!(error.to_string().contains(condition), "{error}");
    }
    let error = tables
        .sql_with_config(
            "INSERT INTO policy VALUES (1L)",
            PlanConfig {
                store_assignment_policy: StoreAssignmentPolicy::Strict,
                ..Default::default()
            },
        )
        .await
        .err()
        .ok_or("strict downcast succeeded")?;
    assert!(
        error
            .to_string()
            .contains("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
        "{error}"
    );
    tables.sql("INSERT INTO policy VALUES (1L)").await?;
    Ok(())
}

#[tokio::test]
async fn insert_by_name_respects_case_sensitive_configuration() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create("names", "i INT, st STRUCT<a: INT>", "parquet")
        .await?;
    for sql in [
        "INSERT INTO names BY NAME SELECT 1 AS I, named_struct('a', 2) AS st",
        "INSERT INTO names BY NAME SELECT 1 AS i, named_struct('A', 2) AS st",
    ] {
        assert!(
            tables
                .sql_with_config(
                    sql,
                    PlanConfig {
                        case_sensitive: true,
                        ..Default::default()
                    }
                )
                .await
                .is_err(),
            "{sql}"
        );
        tables.sql(sql).await?;
    }
    Ok(())
}

#[tokio::test]
async fn insert_nested_timestamps_use_session_wall_clock() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create(
            "times",
            "st STRUCT<t: TIMESTAMP_NTZ>, arr ARRAY<TIMESTAMP_NTZ>, m MAP<INT, TIMESTAMP_NTZ>",
            "parquet",
        )
        .await?;
    tables.sql_with_config("INSERT INTO times VALUES (named_struct('t', TIMESTAMP '2024-01-01 12:00:00'), array(TIMESTAMP '2024-01-01 12:00:00'), map(1, TIMESTAMP '2024-01-01 12:00:00'))", PlanConfig { session_timezone: "America/Los_Angeles".into(), ..Default::default() }).await?;
    let rows = tables.sql("SELECT CAST(st.t AS STRING) AS s, CAST(arr[0] AS STRING) AS a, CAST(m[1] AS STRING) AS m FROM times").await?;
    let row = rows
        .iter()
        .find(|row| row.num_rows() > 0)
        .ok_or("missing timestamp row")?;
    for column in 0..3 {
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(row.column(column), 0)?.to_string(),
            "2024-01-01 12:00:00"
        );
    }
    Ok(())
}

/// A nullable column that the statement leaves out is NULL, or its default. The rows and the errors
/// are Spark 4.1.1's.
#[tokio::test]
async fn insert_fills_the_columns_it_leaves_out() -> Result<()> {
    let tables = Tables::new()?;
    for (name, format) in [
        ("p", "parquet"),
        ("j", "json"),
        ("c", "csv"),
        ("i", "iceberg"),
    ] {
        tables
            .create(name, "a INT, b INT, n BIGINT", format)
            .await?;
        for insert in [
            format!("INSERT INTO {name} (b) VALUES (4)"),
            format!("INSERT INTO {name} (n, a) VALUES (DEFAULT, 5)"),
            format!("INSERT INTO {name} BY NAME SELECT 1 AS n, 2 AS b"),
        ] {
            tables.sql(&insert).await?;
        }
        let select = format!("SELECT a, b, n FROM {name}");
        let mut rows = rows_of(&tables.sql(&select).await?)?;
        rows.sort();
        assert_eq!(rows, ["5||", "|2|1", "|4|"], "{format}");
        let overwrite = format!("INSERT OVERWRITE {name} (b) VALUES (6)");
        tables.sql(&overwrite).await?;
        assert_eq!(rows_of(&tables.sql(&select).await?)?, ["|6|"], "{format}");
    }
    for statement in [
        "CREATE TABLE d (a INT DEFAULT 42, b INT, c INT NOT NULL) USING parquet",
        "INSERT INTO d BY NAME SELECT 1 AS b, 3 AS c",
        "CREATE TABLE q (a INT, b INT, p INT, q STRING) USING parquet PARTITIONED BY (p, q)",
        "INSERT INTO q PARTITION (p = 1, q) (a, q) SELECT 1, 'x'",
        "INSERT INTO q PARTITION (p = 1, q = 'y') (b) SELECT 2",
        "INSERT INTO q (a) SELECT 3",
        "INSERT INTO q (a, p) SELECT 4, 4",
    ] {
        tables.sql(statement).await?;
    }
    assert_eq!(rows_of(&tables.sql("SELECT * FROM d").await?)?, ["42|1|3"]);
    let mut rows = rows_of(&tables.sql("SELECT a, b, p, q FROM q").await?)?;
    rows.sort();
    assert_eq!(rows, ["1||1|x", "3|||", "4||4|", "|2|1|y"]);
    for (insert, expected) in [
        (
            "INSERT INTO p (z) SELECT 1",
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with \
             name `z` cannot be resolved. Did you mean one of the following? [`a`, `b`, `n`].",
        ),
        (
            "INSERT INTO p (a, A) SELECT 1, 2",
            "[COLUMN_ALREADY_EXISTS] The column `a` already exists.",
        ),
        (
            "INSERT INTO p BY NAME SELECT 1 AS a, 2 AS b, 3 AS n, 4 AS d",
            "[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]",
        ),
        (
            "INSERT INTO p BY NAME SELECT 1 AS a, 2 AS a",
            "[INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME]",
        ),
        (
            "INSERT INTO p BY NAME SELECT 1 AS a, 2 AS z",
            "[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS]",
        ),
        (
            "INSERT INTO d (a, b) SELECT 1, 2",
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA]",
        ),
        (
            "INSERT INTO p SELECT 1",
            "[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]",
        ),
    ] {
        let error =
            (tables.sql(insert).await.err()).ok_or_else(|| format!("{insert} succeeded"))?;
        assert!(error.to_string().contains(expected), "{insert}: {error}");
    }
    let config = PlanConfig {
        missing_columns_are_null: false,
        ..Default::default()
    };
    for insert in [
        "INSERT INTO p (a) VALUES (1)",
        "INSERT INTO i (a) VALUES (1)",
        "INSERT INTO p BY NAME SELECT 1 AS a",
    ] {
        let result = tables.sql_with_config(insert, config.clone()).await;
        let error = result.err().ok_or_else(|| format!("{insert} succeeded"))?;
        assert!(error.to_string().contains(".CANNOT_FIND_DATA]"), "{error}");
    }
    Ok(())
}
