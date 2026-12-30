//! `int(x)`, `string(x)` and the other functions that are another way to write a `CAST`. The
//! expected values are Spark 4.1.1's.

use lakeserve_plan::config::{PlanConfig, StoreAssignmentPolicy};

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn cast_functions_convert_as_cast_does() -> Result<()> {
    let tables = Tables::new()?;
    for (expressions, expected) in [
        (
            "bigint(TIMESTAMP '2024-02-29 10:11:12.5'), double(TIMESTAMP '1970-01-01 00:00:02.5'), \
             bigint(INTERVAL '26' HOUR), int(INTERVAL '-3' DAY), \
             int(INTERVAL '1 02:03:04.5' DAY TO SECOND)",
            "1709201472|2.5|26|-3|93784",
        ),
        (
            "typeof(timestamp(1)), string(timestamp(1)), string(timestamp(1.5D)), \
             typeof(timestamp(NULL)), string(timestamp(DATE '2024-02-29'))",
            "timestamp|1970-01-01 00:00:01|1970-01-01 00:00:01.5|timestamp|2024-02-29 00:00:00",
        ),
        (
            "string(1e10D), string(map('a', 1)), string(named_struct('a', 1, 'b', 'z')), \
             string(array(1, NULL, 3))",
            "1.0E10|{a -> 1}|{1, z}|[1, null, 3]",
        ),
        (
            "boolean(1.5), boolean(0.0), typeof(decimal(true)), decimal(true)",
            "true|false|decimal(10,0)|1",
        ),
        (
            "transform(array('1', '2'), x -> int(x))[1], sum(int('4'))",
            "2|4",
        ),
    ] {
        let sql = format!("SELECT {expressions}");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [expected], "{sql}");
    }
    for refused in [
        "date(1)",
        "int(DATE '2024-02-29')",
        "int('1.9')",
        "int(1, 2)",
    ] {
        let sql = format!("SELECT {refused}");
        assert!(tables.sql(&sql).await.is_err(), "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn cast_functions_follow_the_ansi_setting() -> Result<()> {
    let tables = Tables::new()?;
    let config = PlanConfig {
        ansi_mode: false,
        ..Default::default()
    };
    let sql = "SELECT int('x') AS a, int('1.9') AS b, int(2147483648) AS c, \
               tinyint(300) AS d, date('x') AS e, decimal('x') AS f";
    assert_eq!(
        rows_of(&tables.sql_with_config(sql, config).await?)?,
        ["|1|-2147483648|44||"]
    );
    Ok(())
}

#[tokio::test]
async fn a_string_that_does_not_convert_is_null_without_ansi() -> Result<()> {
    let tables = Tables::new()?;
    for (value, expected) in [
        // TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, BOOLEAN
        ("x", "||||||"),
        ("", "||||||"),
        (" 1 ", "1|1|1|1|1.0|1.0|true"),
        ("-1.9", "-1|-1|-1|-1|-1.9|-1.9|"),
        ("300", "|300|300|300|300.0|300.0|"),
        ("1e2", "||||100.0|100.0|"),
        ("4d", "||||4.0|4.0|"),
        // Arrow writes the infinities of these columns, as `inf`.
        ("-Infinity", "||||-inf|-inf|"),
        ("Yes", "||||||true"),
    ] {
        let casts = [
            "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "BOOLEAN",
        ]
        .map(|to| format!("CAST(s AS {to}) AS {to}_value"))
        .join(", ");
        for source in [
            format!("(SELECT '{value}' AS s)"),
            // A column, which the planner does not evaluate.
            format!("(SELECT concat('{value}', if(id = 0, '', 'z')) AS s FROM range(1))"),
        ] {
            let config = PlanConfig {
                ansi_mode: false,
                ..Default::default()
            };
            let sql = format!("SELECT {casts} FROM {source}");
            let rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
            assert_eq!(rows, [expected], "{sql}");
        }
        if value == "x" {
            let sql = format!("SELECT CAST('{value}' AS BIGINT)");
            assert!(tables.sql(&sql).await.is_err(), "ANSI mode refuses {sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn nested_values_convert_without_ansi_as_others_do() -> Result<()> {
    let tables = Tables::new()?;
    for (value, to, expected) in [
        (
            "array('1.9', 'x', NULL, '4d', ' 7 ')",
            "ARRAY<BIGINT>",
            "[1, null, null, null, 7]",
        ),
        (
            "array('1.9', 'x', NULL, '4d', ' 7 ')",
            "ARRAY<DOUBLE>",
            "[1.9, null, null, 4.0, 7.0]",
        ),
        (
            "array('t', 'no', 'on')",
            "ARRAY<BOOLEAN>",
            "[true, false, null]",
        ),
        ("array('1.9', 'x')", "ARRAY<DECIMAL(10,2)>", "[1.90, null]"),
        (
            "array('2024-02-29', 'x')",
            "ARRAY<DATE>",
            "[2024-02-29, null]",
        ),
        (
            "array('2024-02-29 10:11:12', 'x')",
            "ARRAY<TIMESTAMP>",
            "[2024-02-29 10:11:12, null]",
        ),
        ("array(300, 5)", "ARRAY<TINYINT>", "[44, 5]"),
        ("array(1.9D, 3e10D)", "ARRAY<INT>", "[1, 2147483647]"),
        (
            "array(array('1.9', 'x'), NULL, array())",
            "ARRAY<ARRAY<INT>>",
            "[[1, null], null, []]",
        ),
        (
            "named_struct('a', array('x', '1.5'), 'b', map('k', 'z'))",
            "STRUCT<m: ARRAY<BIGINT>, n: MAP<STRING, DOUBLE>>",
            "{[null, 1], {k -> null}}",
        ),
        (
            "map(1, 'x', 2, '8')",
            "MAP<BIGINT, INT>",
            "{1 -> null, 2 -> 8}",
        ),
    ] {
        for source in [
            format!("(SELECT {value} AS x)"),
            // A column, which the planner does not evaluate.
            format!("(SELECT if(id = 0, {value}, NULL) AS x FROM range(1))"),
        ] {
            let config = PlanConfig {
                ansi_mode: false,
                ..Default::default()
            };
            let sql = format!("SELECT string(CAST(x AS {to})) FROM {source}");
            let rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
            assert_eq!(rows, [expected], "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_legacy_insert_policy_writes_null_for_what_does_not_convert() -> Result<()> {
    let tables = Tables::new()?;
    let columns = "a INT, b DOUBLE, c BOOLEAN, d ARRAY<INT>";
    tables.create("legacy", columns, "parquet").await?;
    for values in [
        "'x', '4d', 'yes', array('1.9', 'x')",
        "'1.9', 'x', 'on', array('7')",
    ] {
        // The policy decides, also in ANSI mode.
        let config = PlanConfig {
            store_assignment_policy: StoreAssignmentPolicy::Legacy,
            ..Default::default()
        };
        let sql = format!("INSERT INTO legacy SELECT {values}");
        tables.sql_with_config(&sql, config).await?;
    }
    let rows = tables
        .sql("SELECT a, b, c, string(d) FROM legacy ORDER BY a")
        .await?;
    assert_eq!(rows_of(&rows)?, ["|4.0|true|[1, null]", "1|||[7]"]);
    Ok(())
}

#[tokio::test]
async fn a_string_takes_the_type_it_is_compared_with_without_ansi() -> Result<()> {
    let tables = Tables::new()?;
    for (value, predicates, expected) in [
        (
            "'1.9'",
            "x = 1, x > 1L, x <=> 1, x > 1.5",
            "true|false|true|true",
        ),
        ("'x'", "x = 1, x <> 1L, x <=> 1, x < 1.5D", "||false|"),
        (
            "'x'",
            "x = true, x = DATE '2024-01-01', x BETWEEN 1 AND 9",
            "||",
        ),
        ("'yes'", "x = true, false = x", "true|false"),
        // A list compares strings.
        (
            "'1.9'",
            "x IN (1, 2) AS a, x NOT IN (1, 2) AS b, 7 IN (x, '7') AS c",
            "false|true|true",
        ),
        ("' 7 '", "x IN (7), x = 7", "false|true"),
        (
            "7",
            "x IN ('7', '8') AS a, x IN ('07') AS b, x IN ('8', NULL) AS c, \
             x IN ('x', '7') AS d, x IN ('3000000000') AS e, x NOT IN (6, '7') AS f",
            "true|false||true|false|false",
        ),
        ("'x'", "CASE x WHEN 7 THEN 1 ELSE 0 END", "0"),
        (
            "'x'",
            "nullif(x, 7) AS a, nullif(7, x) AS b, nullif(x, DATE '2024-01-01') AS c",
            "x|7|x",
        ),
        ("' 7 '", "nullif(x, 7) AS a, nullif(7, x) AS b", "|"),
    ] {
        for source in [
            format!("(SELECT {value} AS x)"),
            // A column, which the planner does not evaluate.
            format!("(SELECT if(id = 0, {value}, NULL) AS x FROM range(1))"),
        ] {
            let config = PlanConfig {
                ansi_mode: false,
                ..Default::default()
            };
            let sql = format!("SELECT {predicates} FROM {source}");
            let rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
            assert_eq!(rows, [expected], "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_cast_function_names_its_column_after_the_argument() -> Result<()> {
    let tables = Tables::new()?;
    let batches = tables
        .sql("SELECT int(x), string(x + 1), sum(double(x)) FROM VALUES (3) AS t(x) GROUP BY x")
        .await?;
    let schema = batches[0].schema();
    let names = schema.fields().iter().map(|field| field.name().as_str());
    assert_eq!(names.collect::<Vec<_>>(), ["x", "(x + 1)", "sum(x)"]);
    Ok(())
}

#[tokio::test]
async fn a_list_of_strings_written_as_integers_prunes_without_ansi() -> Result<()> {
    let tables = Tables::new()?;
    tables.create("numbers", "a INT", "parquet").await?;
    tables
        .sql("INSERT INTO numbers VALUES (5), (6), (7)")
        .await?;
    for (list, prunes) in [("'5', '6'", true), ("'5', 'x'", false)] {
        let config = PlanConfig {
            ansi_mode: false,
            ..Default::default()
        };
        let sql = format!("EXPLAIN SELECT a FROM numbers WHERE a IN ({list})");
        let plan = rows_of(&tables.sql_with_config(&sql, config).await?)?.concat();
        assert_eq!(plan.contains("pruning_predicate"), prunes, "{plan}");
    }
    Ok(())
}
