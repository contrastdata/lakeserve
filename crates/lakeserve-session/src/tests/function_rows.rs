//! Rows of scalar functions, which are those Spark 4.1.1 returns.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn between_can_be_called_as_a_function() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT between(2, 1, 3), between(4, 1, 3), between(NULL, 1, 3), \
               between('b', 'a', 'c'), between(1, 1.5, 2)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["true|false||true|false"]
    );
    let error = tables.sql("SELECT between(2, 1)").await;
    assert!(error.is_err_and(|e| e.to_string().contains("WRONG_NUM_ARGS")));
    Ok(())
}

#[tokio::test]
async fn a_constant_in_the_order_of_a_group_is_not_a_position() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY 1), \
               percentile_disc(0.5) WITHIN GROUP (ORDER BY 0), \
               listagg(b, ',') WITHIN GROUP (ORDER BY 7) \
               FROM VALUES (1, 'x'), (2, 'x') AS t(a, b)";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["1.0|0.0|x,x"]);
    let sql = "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY 1) OVER () \
               FROM VALUES (4), (6) AS t(a)";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["1.0", "1.0"]);
    Ok(())
}

/// A constant that the optimizer finds is not NULL leaves the types of an array's values different
/// in what can be NULL in them.
#[tokio::test]
async fn the_values_of_an_array_differ_in_what_can_be_null() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE TABLE n USING parquet AS SELECT * FROM VALUES (1, 1), (2, NULL) AS t(id, a)")
        .await?;
    let sql = "SELECT * FROM (SELECT id, try_element_at(array(1), 1) AS x, a AS y FROM n) \
               UNPIVOT INCLUDE NULLS (v FOR k IN (x, y)) ORDER BY ALL";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["1|x|1", "1|y|1", "2|x|1", "2|y|"]
    );
    for constant in [
        "array(try_element_at(array(1), 1))",
        "named_struct('a', try_element_at(array(1), 1))",
        "map('a', try_element_at(array(1), 1))",
    ] {
        let value = constant.replace("try_element_at(array(1), 1)", "a");
        let sql = format!(
            "SELECT to_json(array({constant}, {value})), to_json(array({value}, {constant})) \
             FROM n ORDER BY id"
        );
        let rows = rows_of(&tables.sql(&sql).await?)?;
        assert_eq!(rows.len(), 2, "{constant}");
        assert!(
            rows[1].contains("null") || rows[1].contains("{}"),
            "{rows:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn days_of_the_week_count_as_in_spark() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT weekday(d), dayofweek(d), extract(dow FROM d), date_part('DayOfWeek', d), \
               extract(dow_iso FROM d), date_part('dayofweek_iso', d), extract(yearofweek FROM d) \
               FROM VALUES (DATE'2024-01-06'), (DATE'2023-01-01'), (DATE'2024-01-08'), \
               (DATE'1969-12-28'), (NULL) AS t(d)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [
            "5|7|7|7|6|6|2024",
            "6|1|1|1|7|7|2022",
            "0|2|2|2|1|1|2024",
            "6|1|1|1|7|7|1969",
            "||||||",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn rint_rounds_ties_to_the_even_neighbour() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT rint(0.5D), rint(1.5D), rint(2.5D), rint(-2.5D), rint(2.4999D), \
               rint(3.5BD), rint('4.5'), rint(3), CAST(rint(-0.2D) AS STRING)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["0.0|2.0|2.0|-2.0|2.0|4.0|4.0|3.0|-0.0"]
    );
    Ok(())
}

#[tokio::test]
async fn array_except_and_size_take_nulls() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT array_except(array(1, 2, NULL), array(1)), array_except(array(a), array(1)), \
               array_except(array(1), array(a)), size(NULL) FROM VALUES (1), (NULL), (3) AS t(a)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["[2, ]|[]|[]|", "[2, ]|[]|[1]|", "[2, ]|[3]|[1]|"]
    );
    Ok(())
}

#[tokio::test]
async fn slices_end_with_their_array() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT CAST(slice(a, s, n) AS STRING) FROM VALUES (1, array(1, 2, 3), -1, 2), \
               (2, array(1, 2, 3), -3, 2), (3, array(1), -2, 2), (4, array(1, 2), 1, 0), \
               (5, NULL, 1, 1), (6, array(1, NULL), 2, 5), \
               (7, array(1, 2), -2, 2147483647), (8, array(1, 2), 3, 1), (9, array(1), NULL, 1) \
               AS t(id, a, s, n) ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [
            "[3]", "[1, 2]", "[]", "[]", "", "[null]", "[1, 2]", "[]", ""
        ]
    );
    let sql = "SELECT slice(array('a', 'b'), -1, 5), size(slice(array(), 1, 1)), \
               slice(array(1, 2), 1, CAST(NULL AS INT))";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["[b]|0|"]);
    Ok(())
}

#[tokio::test]
async fn reverse_keeps_bytes_as_bytes() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT hex(reverse(b)), typeof(reverse(b)) \
               FROM VALUES (X'CAFE01'), (X''), (NULL) AS t(b)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["01FECA|binary", "|binary", "|binary"]
    );
    Ok(())
}

/// An empty string is found at the start, wherever the search starts. Without a start nothing is.
#[tokio::test]
async fn locate_finds_an_empty_string_at_the_start() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT locate(x, 'xyx', n) FROM VALUES ('x', 1), ('', 2), ('x', NULL), (NULL, 2), \
               ('', 0), ('x', 2), ('q', 1), (NULL, 0), (NULL, NULL), ('', 9), ('x', -1) AS t(x, n)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["1", "1", "0", "", "0", "3", "0", "", "0", "1", "0"]
    );
    let sql = "SELECT locate('', '', 2), position('', 'abc', 3), locate('', NULL, 2), \
               locate('é', 'aéb', 2), position('' IN ''), instr('abc', '')";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["1|1||2|1|1"]);
    Ok(())
}
