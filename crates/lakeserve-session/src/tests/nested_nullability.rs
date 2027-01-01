//! Values of one nested type keep it when the optimizer finds that one of them is never NULL.
//! The rows are Spark 4.1.1's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

#[test]
fn values_keep_the_type_they_have_in_common() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        // `nullif(1, 2)` is 1, which the optimizer finds. `v` is a column that is never NULL.
        tables.create("t", "id INT", "parquet").await?;
        tables.sql("INSERT INTO t VALUES (0), (1)").await?;
        let known = "nullif(1, 2)";
        for (expression, expected) in [
            (
                "if(id = 1, named_struct('a', KNOWN), named_struct('a', 3))",
                ["{a: 3}", "{a: 1}"],
            ),
            (
                "CASE WHEN id = 1 THEN array(KNOWN) WHEN id = 2 THEN array(5) ELSE array(v) END",
                ["[0]", "[1]"],
            ),
            (
                "nvl2(nullif(id, 1), named_struct('a', KNOWN), named_struct('a', 4))",
                ["{a: 1}", "{a: 4}"],
            ),
            (
                "array(named_struct('a', KNOWN), named_struct('a', v))",
                ["[{a: 1}, {a: 0}]", "[{a: 1}, {a: 1}]"],
            ),
            (
                "array(named_struct('a', v), named_struct('a', KNOWN))",
                ["[{a: 0}, {a: 1}]", "[{a: 1}, {a: 1}]"],
            ),
            (
                "array(array(KNOWN), array(v))",
                ["[[1], [0]]", "[[1], [1]]"],
            ),
            (
                "map('a', named_struct('a', KNOWN), 'b', named_struct('a', v))",
                ["{a: {a: 1}, b: {a: 0}}", "{a: {a: 1}, b: {a: 1}}"],
            ),
            (
                "concat(array(named_struct('a', KNOWN)), array(named_struct('a', v)))",
                ["[{a: 1}, {a: 0}]", "[{a: 1}, {a: 1}]"],
            ),
            (
                "array_append(array(named_struct('a', v)), named_struct('a', KNOWN))",
                ["[{a: 0}, {a: 1}]", "[{a: 1}, {a: 1}]"],
            ),
            (
                "array_union(array(named_struct('a', v)), array(named_struct('a', KNOWN)))",
                ["[{a: 0}, {a: 1}]", "[{a: 1}]"],
            ),
            (
                "named_struct('a', KNOWN) = named_struct('a', v)",
                ["false", "true"],
            ),
            (
                "named_struct('a', v) IN (named_struct('a', KNOWN), named_struct('a', 7))",
                ["false", "true"],
            ),
            ("greatest(array(KNOWN), array(v))", ["[1]", "[1]"]),
        ] {
            let query = format!(
                "SELECT {} FROM (SELECT id, coalesce(id, 9) AS v FROM t) ORDER BY id",
                expression.replace("KNOWN", known)
            );
            let batches =
                (tables.sql(&query).await).map_err(|error| format!("{query}: {error}"))?;
            assert_eq!(rows_of(&batches)?, expected, "{query}");
        }
        Ok(())
    })
}
