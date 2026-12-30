//! `int(x)`, `string(x)` and the other functions that are another way to write a `CAST`. The
//! expected values are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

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
