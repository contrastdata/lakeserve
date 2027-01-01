//! Examples of the functions in PySpark's documentation. The expected rows are Spark 4.1.1's, and
//! those of `is_valid_variant` Spark 4.2's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

#[test]
fn a_seed_fixes_the_order_of_shuffle() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT string(shuffle(array(1, 2, 3, 4, 5), 5))",
                vec!["[5, 1, 4, 2, 3]"],
            ),
            (
                "SELECT string(shuffle(array('a', 'b', 'c'), -9L)) = string(shuffle(array('a', 'b', 'c'), -9))",
                vec!["true"],
            ),
            (
                "SELECT string(sort_array(shuffle(array(3, 1, 2)))), string(sort_array(shuffle(array(3, 1, 2), NULL))) AS b",
                vec!["[1, 2, 3]|[1, 2, 3]"],
            ),
            (
                "SELECT shuffle(CAST(NULL AS ARRAY<INT>), 5) IS NULL",
                vec!["true"],
            ),
        ] {
            assert_eq!(rows_of(&tables.sql(query).await?)?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn outer_variant_explode_keeps_what_has_no_elements() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for json in ["[]", "{}", "1", "null"] {
            for (function, expected) in [("variant_explode", 0), ("variant_explode_outer", 1)] {
                let query = format!("SELECT pos, key, value FROM {function}(parse_json('{json}'))");
                let rows = rows_of(&tables.sql(&query).await?)?;
                assert_eq!(rows, vec!["||"; expected], "{query}");
            }
        }
        let query = "SELECT i, pos, to_json(value) FROM VALUES (1, '[]'), (2, '[7]'), (3, NULL) AS t(i, j) LATERAL VIEW OUTER variant_explode(parse_json(j)) e ORDER BY i";
        assert_eq!(
            rows_of(&tables.sql(query).await?)?,
            ["1||", "2|0|7", "3||"],
            "{query}"
        );
        let query = "SELECT is_valid_variant(parse_json(j)) FROM VALUES (1, '[1]'), (2, '{\"a\": \"b\"}'), (3, NULL) AS t(i, j) ORDER BY i";
        assert_eq!(
            rows_of(&tables.sql(query).await?)?,
            ["true", "true", ""],
            "{query}"
        );
        Ok(())
    })
}
