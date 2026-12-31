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
async fn a_string_converts_as_in_spark_with_ansi() -> Result<()> {
    let tables = Tables::new()?;
    for (value, to, expected) in [
        ("' 7 '", "INT", Some("7")),
        (r"'\u00017\t'", "TINYINT", Some("7")),
        ("'+3000000000'", "BIGINT", Some("3000000000")),
        ("'1.0'", "INT", None),
        ("'300'", "TINYINT", None),
        ("'1e1'", "BIGINT", None),
        ("'4d'", "DOUBLE", Some("4.0")),
        ("'1.5F'", "FLOAT", Some("1.5")),
        ("'-infinity'", "DOUBLE", Some("-Infinity")),
        ("'d'", "DOUBLE", None),
        ("' Yes'", "BOOLEAN", Some("true")),
        ("'n'", "BOOLEAN", Some("false")),
        ("'on'", "BOOLEAN", None),
        ("'off'", "BOOLEAN", None),
        ("'tru'", "BOOLEAN", None),
        (
            "array('t', 'no', NULL)",
            "ARRAY<BOOLEAN>",
            Some("[true, false, null]"),
        ),
        (
            "array(array('19', '2'), NULL, array())",
            "ARRAY<ARRAY<INT>>",
            Some("[[19, 2], null, []]"),
        ),
        ("array('4d')", "ARRAY<DOUBLE>", Some("[4.0]")),
        (
            "array('2024-02-29 10:11:12')",
            "ARRAY<TIMESTAMP>",
            Some("[2024-02-29 10:11:12]"),
        ),
        (
            "array(1.96, 2.5)",
            "ARRAY<DECIMAL(3,1)>",
            Some("[2.0, 2.5]"),
        ),
        ("map('1', '7')", "MAP<INT, INT>", Some("{1 -> 7}")),
        (
            "named_struct('a', array('3'), 'b', map('k', '2.5f'))",
            "STRUCT<m: ARRAY<BIGINT>, n: MAP<STRING, DOUBLE>>",
            Some("{[3], {k -> 2.5}}"),
        ),
        ("array('on')", "ARRAY<BOOLEAN>", None),
        ("array('1.9')", "ARRAY<INT>", None),
        ("array('x')", "ARRAY<DATE>", None),
        ("array(300)", "ARRAY<TINYINT>", None),
        ("map('k', '7')", "MAP<INT, INT>", None),
    ] {
        for source in [
            format!("(SELECT {value} AS x)"),
            // A column, which the planner does not evaluate.
            format!("(SELECT if(id = 0, {value}, NULL) AS x FROM range(1))"),
        ] {
            let sql = format!("SELECT string(CAST(x AS {to})) FROM {source}");
            let rows = tables.sql(&sql).await;
            match expected {
                Some(expected) => assert_eq!(rows_of(&rows?)?, [expected], "{sql}"),
                None => assert!(
                    rows.is_err_and(|error| error.to_string().contains("[CAST_")),
                    "{sql}"
                ),
            }
        }
    }
    // Rows that a condition excludes are not cast.
    for (sql, expected) in [
        (
            "SELECT CASE WHEN id = 0 THEN -1 ELSE CAST(if(id = 0, 'x', '7') AS INT) END FROM range(2)",
            vec!["-1", "7"],
        ),
        (
            "SELECT CAST(s AS INT) FROM VALUES ('x'), ('7') AS t(s) WHERE s RLIKE '^[0-9]+$'",
            vec!["7"],
        ),
    ] {
        assert_eq!(rows_of(&tables.sql(sql).await?)?, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn try_cast_gives_null_for_what_does_not_convert() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT try_cast(s AS INT) AS i, try_cast(s AS DOUBLE) AS d, \
               try_cast(s AS BOOLEAN) AS b, string(try_cast(array(s) AS ARRAY<BIGINT>)) AS a, \
               string(try_cast(map(1, s) AS MAP<BIGINT, BOOLEAN>)) AS m \
               FROM VALUES ('1.5'), ('on'), ('4d'), ('1') AS t(s)";
    let expected = [
        "|1.5||[null]|{1 -> null}",
        "|||[null]|{1 -> null}",
        "|4.0||[null]|{1 -> null}",
        "1|1.0|true|[1]|{1 -> true}",
    ];
    for ansi_mode in [true, false] {
        let config = PlanConfig {
            ansi_mode,
            ..Default::default()
        };
        let rows = rows_of(&tables.sql_with_config(sql, config).await?)?;
        assert_eq!(rows, expected, "{ansi_mode}");
    }
    let sql = "SELECT string(try_cast(array(1.9D, 3e10D) AS ARRAY<INT>))";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["[1, null]"]);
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
    // The key of a FULL JOIN is a string, though it compares as a number.
    let config = PlanConfig {
        ansi_mode: false,
        ..Default::default()
    };
    let sql = "SELECT k, typeof(k) FROM VALUES ('07'), ('3000000000') AS a(k) \
               FULL JOIN (VALUES (7Y), (8Y) AS b(k)) USING (k) ORDER BY k";
    assert_eq!(
        rows_of(&tables.sql_with_config(sql, config).await?)?,
        ["07|string", "3000000000|string", "8|string"]
    );
    Ok(())
}

#[tokio::test]
async fn a_string_takes_the_widest_type_of_what_it_is_compared_with() -> Result<()> {
    let tables = Tables::new()?;
    for (value, predicates, expected) in [
        (
            "'3000000000'",
            "x = 2Y, x > 7S, 7 < x, x <=> 1, x BETWEEN 1Y AND 9L",
            "false|true|true|false|false",
        ),
        (
            "' 7 '",
            "x = 7Y, x IN (1Y, 7S), 7Y IN (x, '3000000000'), x NOT IN (7D, 1), \
             x IN (1, CAST(7 AS FLOAT))",
            "true|true|true|false|true",
        ),
        (
            "'2.505'",
            "x = CAST(2.5 AS DECIMAL(5,2)), x > CAST(2.5 AS DECIMAL(5,2)), 2.5 IN (x, '2.50')",
            "false|true|true",
        ),
        ("'NaN'", "x > 1.5, x = 1.5D, 2.5 <=> x", "true|false|false"),
        // The FLOAT 0.1 is another DOUBLE than 0.1.
        ("'0.1'", "x = CAST(0.1 AS FLOAT), x = 0.1D", "false|true"),
        (
            "'yes'",
            "x = true, false = x, true IN ('no', x)",
            "true|false|true",
        ),
        (
            "CAST(NULL AS STRING)",
            "x = true, x <=> false, x = 1, x IN (1, 2), x = 2.5",
            "|false|||",
        ),
        (
            "'8'",
            "nullif(x, 7Y), nullif(7Y, x), nullif(8Y, x), CASE x WHEN 8Y THEN 'a' ELSE 'b' END",
            "8|7||a",
        ),
        (
            "'3000000000'",
            "nullif(7Y, x), x IN (SELECT 7Y), 7Y IN (SELECT '3000000000' AS y), x = (SELECT 7Y)",
            "7|false|false|false",
        ),
    ] {
        for source in [
            format!("(SELECT {value} AS x)"),
            // A column, which the planner does not evaluate.
            format!("(SELECT if(id = 0, {value}, NULL) AS x FROM range(1))"),
        ] {
            let columns = split_expressions(predicates);
            let sql = format!("SELECT {columns} FROM {source}");
            assert_eq!(rows_of(&tables.sql(&sql).await?)?, [expected], "{sql}");
        }
    }
    for refused in [
        "x = 1Y",
        "x IN (1, 7)",
        "7 IN (x, '7')",
        "x IN (1, CAST(7 AS FLOAT))",
        "x < 2.5",
        "x = true",
        "x = DATE '2024-01-01'",
        "nullif(x, 1)",
        "x IN (SELECT 7Y)",
    ] {
        let sql =
            format!("SELECT {refused} FROM (SELECT if(id = 0, 'x', NULL) AS x FROM range(1))");
        let error = tables.sql(&sql).await;
        assert!(
            error.is_err_and(|error| error.to_string().contains("[CAST_INVALID_INPUT]")),
            "{sql}"
        );
    }
    Ok(())
}

/// The expressions of a list, each with a name of its own.
fn split_expressions(list: &str) -> String {
    let mut depth = 0_i32;
    let mut columns = vec![String::new()];
    for letter in list.chars() {
        depth += match letter {
            '(' => 1,
            ')' => -1,
            _ => 0,
        };
        match columns.last_mut() {
            Some(column) if letter != ',' || depth > 0 => column.push(letter),
            _ => columns.push(String::new()),
        }
    }
    let columns = columns.iter().enumerate();
    let columns = columns.map(|(index, column)| format!("{column} AS c{index}"));
    columns.collect::<Vec<_>>().join(", ")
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
async fn a_cast_names_its_column_as_in_spark_and_keeps_the_type_of_nan() -> Result<()> {
    let tables = Tables::new()?;
    // Only the cast of a value with a name keeps the name.
    let sql = "SELECT s FROM (SELECT CAST(s AS INT) FROM VALUES ('7') AS t(s)) UNION ALL \
               SELECT `CAST(CAST(s AS INT) AS BIGINT)` FROM \
               (SELECT CAST(CAST(s AS INT) AS BIGINT) FROM VALUES ('8') AS t(s)) UNION ALL \
               SELECT `CAST(CAST(d AS INT) AS BIGINT)` FROM \
               (SELECT CAST(CAST(d AS INT) AS BIGINT) FROM VALUES (9.5D) AS t(d)) UNION ALL \
               SELECT `CAST(TRY_CAST(CAST(i AS INT) AS INT) AS BIGINT)` FROM \
               (SELECT CAST(try_cast(CAST(i AS INT) AS INT) AS BIGINT) FROM VALUES (10) AS t(i))";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["7", "8", "9", "10"]);
    let sql = "SELECT typeof(a), a FROM VALUES (CAST('NaN' AS FLOAT)), (1.5) AS t(a)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["double|NaN", "double|1.5"]
    );
    Ok(())
}

#[tokio::test]
async fn a_comparison_with_a_constant_string_prunes() -> Result<()> {
    let tables = Tables::new()?;
    let columns = "a INT, b BIGINT, d DECIMAL(5,1), e DECIMAL(38,2)";
    tables.create("numbers", columns, "parquet").await?;
    tables
        .sql("INSERT INTO numbers VALUES (5, 5, 5, 5), (6, 6, 6, 6), (7, 7, 7, 7)")
        .await?;
    for (predicate, ansi, legacy) in [
        ("a = '6'", true, true),
        ("a > '5'", true, true),
        ("b = '6'", true, true),
        ("a IN ('5', '6')", true, true),
        ("d = '6.0'", true, true),
        ("e >= '6'", true, true),
        ("e IN ('5', '6.0')", true, false),
        // Spark compares both as a DOUBLE.
        ("d < '6.55'", true, true),
        ("d = 6.05D", true, true),
        ("e < '1234567890123456789.1'", true, true),
    ] {
        for (ansi_mode, prunes) in [(true, ansi), (false, legacy)] {
            let config = || PlanConfig {
                ansi_mode,
                ..Default::default()
            };
            let sql = format!("EXPLAIN SELECT a FROM numbers WHERE {predicate}");
            let plan = rows_of(&tables.sql_with_config(&sql, config()).await?)?.concat();
            // Statistics need no cast, or one that keeps every DECIMAL of up to 15 digits apart.
            let as_stored = !plan.contains("Float64") || predicate.starts_with('d');
            let pruned = plan.contains("pruning_predicate") && as_stored;
            assert_eq!(pruned, prunes, "{ansi_mode} {plan}");
        }
    }
    let config = PlanConfig {
        ansi_mode: false,
        ..Default::default()
    };
    let sql = "EXPLAIN SELECT a FROM numbers WHERE a IN ('5', 'x')";
    let plan = rows_of(&tables.sql_with_config(sql, config).await?)?.concat();
    assert!(!plan.contains("pruning_predicate"), "{plan}");
    let sql = "SELECT a FROM numbers WHERE d < '6.55' AND e >= '6' AND a IN ('6', '7') ORDER BY a";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["6"]);
    Ok(())
}

#[tokio::test]
async fn a_string_argument_converts_as_cast_does() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT sum(x), -max(x), isnan(max(x)), nullifzero(' 0 '), try_add(max(x), 1.5D) \
               FROM VALUES ('4d'), (' 1 ') AS t(x)";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["5.0|-4.0|false||5.5"]);
    for sql in ["SELECT sum(x) FROM VALUES ('on') AS t(x)", "SELECT -'on'"] {
        let error = match tables.sql(sql).await {
            Ok(_) => "none".to_string(),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("[CAST_INVALID_INPUT] The value 'on'"),
            "{sql}: {error}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn the_fields_of_a_struct_convert_by_position() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT string(CAST(array(named_struct('a', '1', 'b', 2.50)) \
               AS ARRAY<STRUCT<b: INT, a: DOUBLE>>)), \
               CAST(named_struct('a', 1, 'b', 'x') AS STRUCT<p: INT, q: STRING>).q";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["[{1, 2.5}]|x"]);
    Ok(())
}
