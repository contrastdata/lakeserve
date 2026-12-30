//! Strings as operands of arithmetic and as arguments of functions that take numbers. The expected
//! values are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

async fn check(tables: &Tables, ansi_mode: bool, cases: &[(&str, &str, &str)]) -> Result<()> {
    for (value, expression, expected) in cases {
        for source in [
            format!("(SELECT {value} AS x)"),
            // A column, which the planner does not evaluate.
            format!("(SELECT if(id = 0, {value}, NULL) AS x FROM range(1))"),
        ] {
            let config = PlanConfig {
                ansi_mode,
                ..Default::default()
            };
            let sql = format!(
                "SELECT concat_ws('|', typeof({expression}), string({expression})) FROM {source}"
            );
            let rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
            assert_eq!(rows, [*expected], "ANSI {ansi_mode}: {sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_string_next_to_an_integer_is_a_bigint() -> Result<()> {
    let tables = Tables::new()?;
    let cases = [
        ("'7'", "x + 1", "bigint|8"),
        ("' 7 '", "1L - x", "bigint|-6"),
        ("'3000000000'", "x * 2", "bigint|6000000000"),
        ("'7'", "x / 2", "double|3.5"),
        ("'7'", "x % 3", "bigint|1"),
        ("'7'", "2 div x", "bigint|0"),
        ("'7'", "pmod(x, 4)", "bigint|3"),
        ("'7'", "x & 3", "bigint|3"),
        ("'7'", "x + 1.5", "double|8.5"),
        ("'7'", "x - CAST(1 AS DECIMAL(5,2))", "double|6.0"),
        ("'1.9'", "x * 2D", "double|3.8"),
        ("CAST(NULL AS STRING)", "x + 1", "bigint"),
    ];
    check(&tables, true, &cases).await?;
    for refused in [
        "'x' + 1",
        "'1.9' + 1",
        "'9223372036854775807' + 1",
        "'7' + '1'",
    ] {
        let sql = format!("SELECT {refused}");
        assert!(tables.sql(&sql).await.is_err(), "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn a_string_in_arithmetic_is_a_double_without_ansi() -> Result<()> {
    let tables = Tables::new()?;
    let cases = [
        ("'7'", "x + 1", "double|8.0"),
        ("'x'", "x + 1", "double"),
        ("'1.9'", "x * 2", "double|3.8"),
        ("'7'", "x + x", "double|14.0"),
        ("'7'", "x - CAST(1 AS DECIMAL(5,2))", "double|6.0"),
        ("'7'", "x + NULL", "double"),
        ("'x'", "-x", "double"),
        ("'7'", "try_add(x, '2')", "double|9.0"),
        ("'x'", "try_multiply(x, x)", "double"),
        ("'7'", "try_subtract(x, NULL)", "double"),
    ];
    check(&tables, false, &cases).await
}

#[tokio::test]
async fn functions_of_numbers_take_strings() -> Result<()> {
    let tables = Tables::new()?;
    let cases = [
        ("'7'", "+x", "double|7.0"),
        ("'7'", "ceil(x)", "bigint|7"),
        ("'7.25'", "ceil(x, 1)", "decimal(22,1)|7.3"),
        ("'7'", "floor(x, -1)", "decimal(21,0)|0"),
        ("'7'", "pow(x, 2)", "double|49.0"),
        ("' 2 '", "signum(x)", "double|1.0"),
        ("'7'", "factorial(x)", "bigint|5040"),
        ("'7'", "shiftleft(1, x)", "int|128"),
        ("'7'", "substr('abcdefgh', x)", "string|gh"),
        ("'2'", "left('abcdefgh', x)", "string|ab"),
        ("'2'", "repeat('ab', x)", "string|abab"),
        ("'7'", "avg(x)", "double|7.0"),
        ("'7'", "avg(DISTINCT x)", "double|7.0"),
        ("'7'", "median(x)", "double|7.0"),
        ("'7'", "try_sum(x)", "double|7.0"),
        ("'7'", "avg(x) OVER ()", "double|7.0"),
    ];
    check(&tables, true, &cases).await?;
    check(&tables, false, &cases).await?;
    let cases = [
        ("'x'", "ceil(x)", "bigint"),
        ("'1.9'", "ceil(x)", "bigint|2"),
        ("'x'", "sqrt(x)", "double"),
        ("'1.9'", "substr('abc', x, x)", "string|a"),
        ("'x'", "avg(x)", "double"),
    ];
    check(&tables, false, &cases).await?;
    // Without ANSI mode Spark refuses a string here.
    let cases = [
        ("' 2 '", "date_add(DATE '2024-01-01', x)", "date|2024-01-03"),
        ("'2'", "date_sub(DATE '2024-01-03', x)", "date|2024-01-01"),
    ];
    check(&tables, true, &cases).await?;
    for refused in ["ceil('x')", "date_add(DATE '2024-01-01', '1.9')"] {
        let sql = format!("SELECT {refused}");
        assert!(tables.sql(&sql).await.is_err(), "{sql}");
    }
    Ok(())
}

/// As `sum` does. Spark casts them and fails here.
#[tokio::test]
async fn an_aggregate_does_not_cast_the_rows_that_its_filter_excludes() -> Result<()> {
    let tables = Tables::new()?;
    for sql in [
        "SELECT avg(x) FILTER (WHERE x <> 'x') AS a FROM VALUES ('1'), ('x'), ('3') AS t(x)",
        "SELECT DISTINCT avg(x) FILTER (WHERE x <> 'x') OVER () AS a \
         FROM VALUES ('1'), ('x'), ('3') AS t(x)",
    ] {
        assert_eq!(rows_of(&tables.sql(sql).await?)?, ["2.0"], "{sql}");
    }
    Ok(())
}
