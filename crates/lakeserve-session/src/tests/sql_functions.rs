//! Functions whose bodies are SQL. The expected rows, names and errors are Spark 4.1.1's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

/// The rows of a query after the names of its columns.
async fn named_rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let batches = (tables.sql(sql).await).map_err(|error| format!("{sql}: {error}"))?;
    let names = match batches.first() {
        Some(batch) => {
            let schema = batch.schema();
            let names = schema.fields().iter().map(|field| field.name().as_str());
            names.collect::<Vec<_>>().join("|")
        }
        None => String::new(),
    };
    let mut rows = rows_of(&batches)?;
    rows.insert(0, names);
    Ok(rows)
}

async fn assert_fails(tables: &Tables, sql: &str, expected: &str) -> Result<()> {
    match rows(tables, sql).await {
        Ok(rows) => Err(format!("{sql} gave {rows:?}").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{sql}: {error}");
            Ok(())
        }
    }
}

/// Creates temporary functions, each `name(parameters) ... RETURN body`.
async fn create(tables: &Tables, functions: &[&str]) -> Result<()> {
    for function in functions {
        rows(tables, &format!("CREATE TEMPORARY FUNCTION {function}")).await?;
    }
    Ok(())
}

async fn with_rows() -> Result<Tables> {
    let tables = Tables::with_server_rules()?;
    tables.create("vals", "k INT, v STRING", "parquet").await?;
    rows(
        &tables,
        "INSERT INTO vals VALUES (1, 'a'), (2, 'b'), (2, 'c')",
    )
    .await?;
    Ok(tables)
}

#[test]
fn calls_give_the_value_of_the_body() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_rows().await?;
        create(
            &tables,
            &[
                "f(x INT) RETURNS INT RETURN x + 1",
                "g(x INT, y INT DEFAULT 10) RETURNS BIGINT RETURN x * y",
                "h() RETURNS STRING RETURN 'a'",
                "noret(x INT) RETURN x + 1.5",
                "ff(x INT) RETURNS INT RETURN f(f(x))",
                "st(x STRUCT<a: INT, b: STRING>) RETURNS STRING RETURN x.b || x.a",
                "lam(a ARRAY<INT>, d INT) RETURNS ARRAY<INT> RETURN transform(a, e -> e + d)",
                "rnd() RETURNS DOUBLE NOT DETERMINISTIC RETURN rand(1)",
                "c1(x INT COMMENT 'the x') RETURNS INT COMMENT 'adds' LANGUAGE SQL DETERMINISTIC \
                 CONTAINS SQL SQL SECURITY DEFINER RETURN x + 1",
                "paren(x INT) RETURNS INT RETURN (x + 1) * 2",
                "sub(x INT) RETURNS INT RETURN (SELECT 1) + x",
            ],
        )
        .await?;
        for (query, expected) in [
            (
                "SELECT f(1), f(id) FROM range(2)",
                &["f(1)|f(id)", "2|1", "2|2"][..],
            ),
            (
                "SELECT f('3'), f(2.7D), f(NULL)",
                &["f(3)|f(2.7)|f(NULL)", "4|3|"],
            ),
            ("SELECT f(x => 4)", &["f(4)", "5"]),
            ("SELECT F(1) AS a WHERE f(1) = 2", &["a", "2"]),
            (
                "SELECT g(2), g(2, 3), g(y => 5, x => 2)",
                &["g(2)|g(2, 3)|g(2, 5)", "20|6|10"],
            ),
            ("SELECT h(), h() || 'b'", &["h()|concat(h(), b)", "a|ab"]),
            (
                "SELECT noret(1), typeof(g(1)), typeof(noret(1))",
                &[
                    "noret(1)|typeof(g(1))|typeof(noret(1))",
                    "2.5|bigint|decimal(12,1)",
                ],
            ),
            ("SELECT ff(1)", &["ff(1)", "3"]),
            (
                "SELECT st(named_struct('a', 1, 'b', 'z')) AS s, st(struct(1, 'z')) AS t",
                &["s|t", "z1|z1"],
            ),
            (
                "SELECT lam(array(1, 2), 5)",
                &["lam(array(1, 2), 5)", "[6, 7]"],
            ),
            (
                "SELECT rnd() < 1, c1(1), paren(1), sub(2)",
                &["(rnd() < 1)|c1(1)|paren(1)|sub(2)", "true|2|4|3"],
            ),
            (
                "SELECT sum(f(id)), f(sum(id)) FROM range(3)",
                &["sum(f(id))|f(sum(id))", "6|4"],
            ),
            (
                "SELECT f(CAST(id AS INT)) k, count(*) FROM range(3) GROUP BY f(CAST(id AS INT)) ORDER BY k",
                &["k|count(1)", "1|1", "2|1", "3|1"],
            ),
            ("SELECT (SELECT f(1)) AS s", &["s", "2"]),
            // Spark fails with an internal error.
            (
                "SELECT transform(array(1, 2), e -> f(e)) AS t",
                &["t", "[2, 3]"],
            ),
            (
                "SELECT k, f(k) AS x FROM vals WHERE f(k) > 2 ORDER BY v",
                &["k|x", "2|3", "2|3"],
            ),
        ] {
            assert_eq!(named_rows(&tables, query).await?, expected, "{query}");
        }
        // An argument that the body does not use is not computed.
        create(&tables, &["other(x INT, y INT) RETURNS INT RETURN y"]).await?;
        assert_eq!(rows(&tables, "SELECT other(1 / 0, 2)").await?, ["2"]);
        for (query, expected) in [
            (
                "SELECT f('x')",
                "[CAST_INVALID_INPUT] The value 'x' of the type \"STRING\" cannot be cast to \"INT\"",
            ),
            (
                "SELECT f()",
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `f` requires 1 parameters but the actual number is 0.",
            ),
            (
                "SELECT f(1, 2)",
                "The `f` requires 1 parameters but the actual number is 2.",
            ),
            (
                "SELECT g()",
                "The `g` requires [1, 2] parameters but the actual number is 0.",
            ),
            ("SELECT f(y => 4)", "[UNRECOGNIZED_PARAMETER_NAME]"),
            ("SELECT g(y => 5)", "[REQUIRED_PARAMETER_NOT_FOUND]"),
            (
                "SELECT g(2, x => 5)",
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED]",
            ),
            (
                "SELECT g(1, y => 2, y => 3)",
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE]",
            ),
            (
                "SELECT f(DISTINCT 1)",
                "The function `f` does not support DISTINCT",
            ),
            (
                "SELECT f(id) FILTER (WHERE true) FROM range(1)",
                "The function `f` does not support FILTER CLAUSE",
            ),
            ("SELECT * FROM f(1)", "[NOT_A_TABLE_FUNCTION]"),
        ] {
            assert_fails(&tables, query, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn bodies_can_be_queries() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_rows().await?;
        create(
            &tables,
            &[
                "lk(key INT) RETURNS STRING RETURN SELECT max(v) FROM vals WHERE k = key",
                "amb(k INT) RETURNS STRING RETURN SELECT max(v) FROM vals WHERE k = amb.k",
                // A column hides the parameter of its name.
                "amb2(k INT) RETURNS STRING RETURN SELECT max(v) FROM vals WHERE k = k",
                "below(x INT) RETURNS INT RETURN (SELECT max(id) FROM range(10) WHERE id < x)",
                "two(x INT) RETURNS INT RETURN SELECT id FROM range(2)",
                "cte(x INT) RETURNS INT RETURN WITH a AS (SELECT x + 1 AS y) SELECT y FROM a",
                "top(x INT) RETURNS INT RETURN SELECT id FROM range(10) ORDER BY id DESC LIMIT 1",
                "known(x INT) RETURNS BOOLEAN RETURN EXISTS (SELECT 1 FROM vals WHERE k = x)",
                "listed(x INT) RETURNS BOOLEAN RETURN x IN (SELECT k FROM vals)",
            ],
        )
        .await?;
        for (query, expected) in [
            ("SELECT lk(1), lk(2), lk(3)", &["a|c|"][..]),
            (
                "SELECT k, lk(k) FROM vals ORDER BY v",
                &["1|a", "2|c", "2|c"],
            ),
            ("SELECT k FROM vals WHERE lk(k) = v ORDER BY k", &["1", "2"]),
            ("SELECT lk(k + 1) FROM vals ORDER BY v", &["c", "", ""]),
            ("SELECT amb(1), amb2(1)", &["a|c"]),
            (
                "SELECT id, below(CAST(id AS INT)) FROM range(4) ORDER BY 1",
                &["0|", "1|0", "2|1", "3|2"],
            ),
            ("SELECT cte(1), top(1)", &["2|9"]),
            (
                "SELECT known(1), known(5), listed(2), listed(7)",
                &["true|false|true|false"],
            ),
            (
                "SELECT id, known(CAST(id AS INT)) FROM range(3) ORDER BY id",
                &["0|false", "1|true", "2|true"],
            ),
            // The names of the statement are not those of the body.
            (
                "WITH vals AS (SELECT 1 AS k, 'mine' AS v) SELECT lk(1), v FROM vals",
                &["a|mine"],
            ),
        ] {
            assert_eq!(rows(&tables, query).await?, expected, "{query}");
        }
        assert_fails(&tables, "SELECT two(1)", "returned more than one row").await?;
        assert_fails(
            &tables,
            "SELECT lk(max(k)) FROM vals",
            "[UNSUPPORTED_SQL_UDF_USAGE]",
        )
        .await?;
        // The body is resolved for each call.
        let view =
            |v: &str| format!("CREATE OR REPLACE TEMPORARY VIEW letter AS SELECT '{v}' AS v");
        rows(&tables, &view("a")).await?;
        create(
            &tables,
            &["now_in() RETURNS STRING RETURN SELECT v FROM letter"],
        )
        .await?;
        assert_eq!(rows(&tables, "SELECT now_in()").await?, ["a"]);
        rows(&tables, &view("z")).await?;
        assert_eq!(rows(&tables, "SELECT now_in()").await?, ["z"]);
        Ok(())
    })
}

#[test]
fn table_functions_give_rows() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_rows().await?;
        create(
            &tables,
            &[
                "t1(n INT) RETURNS TABLE (a INT, b STRING) RETURN SELECT k, v FROM vals WHERE k <= n",
                "t2(n INT) RETURNS TABLE RETURN SELECT k, v FROM vals WHERE k <= n",
                "t4() RETURNS TABLE (a INT) RETURN SELECT 'x'",
                "tt(x INT) RETURNS TABLE (y INT) RETURN SELECT x + id FROM range(2)",
            ],
        )
        .await?;
        for (query, expected) in [
            ("SELECT * FROM t1(1)", &["a|b", "1|a"][..]),
            ("SELECT t1.b FROM t1(1)", &["b", "a"]),
            (
                "SELECT * FROM t1(n => 2) AS q(c, d) ORDER BY d",
                &["c|d", "1|a", "2|b", "2|c"],
            ),
            (
                "SELECT * FROM range(3) r, LATERAL t1(CAST(r.id AS INT)) ORDER BY 1, 3",
                &["id|a|b", "1|1|a", "2|1|a", "2|2|b", "2|2|c"],
            ),
            (
                "SELECT r.id, t.* FROM range(3) r LEFT JOIN LATERAL t1(CAST(r.id AS INT)) t ORDER BY 1, 3",
                &["id|a|b", "0||", "1|1|a", "2|1|a", "2|2|b", "2|2|c"],
            ),
            (
                "SELECT r.id, t.y FROM range(3) r JOIN LATERAL t1(r.id) AS t(x, y) ON t.x = r.id \
                 ORDER BY 1, 2",
                &["id|y", "1|a", "2|b", "2|c"],
            ),
            ("SELECT * FROM t2(1)", &["k|v", "1|a"]),
            ("SELECT * FROM tt(5) ORDER BY y", &["y", "5", "6"]),
            (
                "SELECT a.y, b.y AS z FROM tt(1) a JOIN tt(2) b ON a.y = b.y",
                &["y|z", "2|2"],
            ),
        ] {
            assert_eq!(named_rows(&tables, query).await?, expected, "{query}");
        }
        assert_fails(&tables, "SELECT * FROM t4()", "[CAST_INVALID_INPUT]").await?;
        assert_fails(&tables, "SELECT t1(1)", "[NOT_A_SCALAR_FUNCTION]").await?;
        rows(&tables, "DROP TABLE vals").await?;
        assert_fails(&tables, "SELECT * FROM t1(1)", "vals").await?;
        Ok(())
    })
}

#[test]
fn wrong_definitions_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_rows().await?;
        for (function, expected) in [
            (
                "bad(x INT DEFAULT 1, y INT) RETURNS INT RETURN x + y",
                "[USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_PARAMETER_POSITION] User defined function is invalid: In routine `bad` parameter `x` with DEFAULT must not be followed by parameter `y` without DEFAULT.",
            ),
            (
                "agg(x INT) RETURNS INT RETURN sum(x)",
                "SQL scalar function cannot contain aggregate/window/generate functions: sum(x)",
            ),
            (
                "win(x INT) RETURNS INT RETURN row_number() OVER (ORDER BY x)",
                "[USER_DEFINED_FUNCTIONS.CANNOT_CONTAIN_COMPLEX_FUNCTIONS]",
            ),
            (
                "gen(x INT) RETURNS INT RETURN explode(array(x))",
                "[USER_DEFINED_FUNCTIONS.CANNOT_CONTAIN_COMPLEX_FUNCTIONS]",
            ),
            ("unk(x INT) RETURNS INT RETURN z + 1", "[UNRESOLVED_COLUMN"),
            ("unf(x INT) RETURNS INT RETURN nofunc(x)", "nofunc"),
            (
                "dup(x INT, X INT) RETURNS INT RETURN x",
                "[DUPLICATE_ROUTINE_PARAMETER_NAMES] Found duplicate name(s) in the parameter list of the user-defined routine dup: `x`.",
            ),
            (
                "badt(x INT) RETURNS DATE RETURN x",
                "[DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION]",
            ),
            ("rec(x INT) RETURNS INT RETURN rec(x - 1)", "rec"),
            (
                "nn(x INT NOT NULL) RETURNS INT RETURN x",
                "[USER_DEFINED_FUNCTIONS.NOT_NULL_ON_FUNCTION_PARAMETERS]",
            ),
            (
                "bq(x INT) RETURNS INT LANGUAGE PYTHON RETURN x",
                "Unsupported language for user defined functions: PYTHON.",
            ),
            (
                "twod(x INT) RETURNS INT RETURN SELECT 1, 2",
                "Scalar subquery must return only one column, but got 2.",
            ),
            (
                "t3() RETURNS TABLE (a INT) RETURN SELECT 1, 2",
                "[USER_DEFINED_FUNCTIONS.RETURN_COLUMN_COUNT_MISMATCH]",
            ),
            (
                "t5() RETURNS TABLE (a INT) RETURN 1",
                "[USER_DEFINED_FUNCTIONS.SQL_TABLE_UDF_BODY_MUST_BE_A_QUERY]",
            ),
            (
                "default.tf(x INT) RETURNS INT RETURN x",
                "[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE]",
            ),
            (
                "IF NOT EXISTS f(x INT) RETURNS INT RETURN x",
                "[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS]",
            ),
            (
                "upper(x STRING) RETURNS STRING RETURN 'mine'",
                "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `upper`",
            ),
        ] {
            let statement = format!("CREATE TEMPORARY FUNCTION {function}");
            assert_fails(&tables, &statement, expected).await?;
        }
        for (statement, expected) in [
            (
                "CREATE OR REPLACE TEMPORARY FUNCTION upper(x STRING) RETURNS STRING RETURN 'mine'",
                "[USER_DEFINED_FUNCTIONS.CANNOT_REPLACE_NON_SQL_UDF_WITH_SQL_UDF]",
            ),
            (
                "CREATE OR REPLACE FUNCTION IF NOT EXISTS p(x INT) RETURNS INT RETURN x",
                "[INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE]",
            ),
            (
                "CREATE FUNCTION p(x INT) RETURNS INT RETURN x",
                "CREATE TEMPORARY FUNCTION makes one for the session",
            ),
        ] {
            assert_fails(&tables, statement, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn functions_are_replaced_described_and_dropped() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_rows().await?;
        create(
            &tables,
            &[
                "f(x INT) RETURNS INT RETURN x + 1",
                "ff(x INT) RETURNS INT RETURN f(f(x))",
                "g(x INT COMMENT 'the x', y INT DEFAULT 10) RETURNS BIGINT COMMENT 'multiplies' RETURN x * y",
                "t(n INT) RETURNS TABLE RETURN SELECT k, v FROM vals WHERE k <= n",
            ],
        )
        .await?;
        assert_fails(
            &tables,
            "CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x + 2",
            "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `f`",
        )
        .await?;
        rows(
            &tables,
            "CREATE OR REPLACE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x + 100",
        )
        .await?;
        assert_eq!(rows(&tables, "SELECT f(1), ff(1)").await?, ["101|201"]);
        // A function that would call itself once it takes the place of the other.
        assert_fails(
            &tables,
            "CREATE OR REPLACE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN ff(x)",
            "calls itself",
        )
        .await?;
        assert_eq!(
            rows(&tables, "SHOW USER FUNCTIONS").await?,
            ["f", "ff", "g", "t"]
        );
        assert_eq!(rows(&tables, "SHOW FUNCTIONS LIKE 'ff'").await?, ["ff"]);
        assert_eq!(
            rows(&tables, "DESCRIBE FUNCTION g").await?,
            [
                "Function: g",
                "Usage: g(x INT COMMENT 'the x', y INT DEFAULT 10) RETURNS BIGINT - multiplies"
            ]
        );
        let extended = rows(&tables, "DESCRIBE FUNCTION EXTENDED t").await?;
        assert_eq!(
            extended[1],
            "Usage: t(n INT) RETURNS TABLE (k INT, v STRING)"
        );
        assert!(
            extended[2].contains("SELECT k, v FROM vals WHERE k <= n"),
            "{extended:?}"
        );

        rows(
            &tables,
            "CREATE TEMPORARY VIEW calls AS SELECT f(k) AS x FROM vals",
        )
        .await?;
        assert_eq!(rows(&tables, "SELECT max(x) FROM calls").await?, ["102"]);
        assert_fails(
            &tables,
            "CREATE VIEW kept AS SELECT f(k) AS x FROM vals",
            "[INVALID_TEMP_OBJ_REFERENCE]",
        )
        .await?;
        assert_fails(
            &tables,
            "DROP FUNCTION f",
            "'DROP FUNCTION' expects a persistent function",
        )
        .await?;
        rows(&tables, "DROP TEMPORARY FUNCTION f").await?;
        for query in ["SELECT f(1)", "SELECT ff(1)", "DROP TEMPORARY FUNCTION f"] {
            assert_fails(&tables, query, "f").await?;
        }
        rows(&tables, "DROP TEMPORARY FUNCTION IF EXISTS f").await?;
        Ok(())
    })
}

#[test]
fn volatile_arguments_are_computed_once() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        create(
            &tables,
            &[
                "one(x DOUBLE) RETURNS BOOLEAN RETURN x < 1",
                "same(x DOUBLE) RETURNS BOOLEAN RETURN x = x",
            ],
        )
        .await?;
        assert_eq!(rows(&tables, "SELECT one(rand())").await?, ["true"]);
        assert_fails(
            &tables,
            "SELECT same(rand())",
            "[UNSUPPORTED_SQL_UDF_USAGE]",
        )
        .await?;
        assert_eq!(
            rows(&tables, "SELECT same(r) FROM (SELECT rand() AS r)").await?,
            ["true"]
        );
        Ok(())
    })
}

/// A view sees neither the names nor the CTEs of the statement that reads it.
#[test]
fn views_do_not_see_the_names_of_the_statement() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_rows().await?;
        rows(
            &tables,
            "CREATE VIEW all_vals AS SELECT max(v) AS m FROM vals",
        )
        .await?;
        let query = "WITH vals AS (SELECT 1 AS k, 'mine' AS v) SELECT m, v FROM all_vals, vals";
        assert_eq!(rows(&tables, query).await?, ["c|mine"]);
        Ok(())
    })
}
