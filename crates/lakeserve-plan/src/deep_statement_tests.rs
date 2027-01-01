//! Statements that nest deeply or chain many terms: they plan and run, or fail, on threads whose
//! stack they would overflow, which ends the process.
#![expect(clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::CreateTemporaryViewOptions;
use lakeserve_common::stack::{grow, max_depth, max_operators};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::rename::logical_plan::rename_logical_plan;

use crate::error::PlanResult;
use crate::testing::{create_session, execute_sql, resolve_sql};

/// Runs `test` on a thread with 1 MiB of stack: less than any that the server starts, so that
/// what counts on the size of a thread's stack overflows it.
fn on_thread(test: impl Future<Output = PlanResult<()>> + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(test)
        })
        .unwrap()
        .join()
        .unwrap()
        .unwrap();
}

/// `terms` joined by `operator`, and the same with the parentheses that it stands for.
fn chain(terms: &[String], operator: &str) -> (String, String) {
    let mut nested = format!("{}{}", "(".repeat(terms.len() - 1), terms[0]);
    for term in &terms[1..] {
        nested.push_str(&format!(" {operator} {term})"));
    }
    (terms.join(&format!(" {operator} ")), nested)
}

#[test]
fn a_chain_has_the_plan_of_its_nested_terms() {
    on_thread(async {
        let ctx = create_session()?;
        for operator in ["OR", "AND"] {
            for n in [2, 3, 32, 33, 34, 100] {
                let terms = (0..n)
                    .map(|i| match i % 5 {
                        0 => format!("a = {i}"),
                        1 => "NULL".to_string(),
                        2 => format!("(a > {i} OR a IS NULL AND b)"),
                        3 => "b".to_string(),
                        _ => format!("NOT a < {i}"),
                    })
                    .collect::<Vec<_>>();
                let (flat, nested) = chain(&terms, operator);
                let sql = |chain: &str| {
                    format!("SELECT {chain} FROM VALUES (1, true), (NULL, NULL) AS t(a, b)")
                };
                let flat = resolve_sql(&ctx, &sql(&flat), true).await?;
                let nested = resolve_sql(&ctx, &sql(&nested), true).await?;
                assert_eq!(
                    flat.display_indent_schema().to_string(),
                    nested.display_indent_schema().to_string(),
                    "{n} terms of {operator}"
                );
            }
        }
        Ok(())
    });
}

#[test]
fn a_chain_of_unions_has_the_rows_of_nested_unions() {
    on_thread(async {
        for n in [2, 32, 33, 34, 90] {
            // Types change along the chain, so that values are cast through several.
            let branches = (0..n)
                .map(|i| match i / 11 % 4 {
                    0 => format!("SELECT {i} AS a, NULL AS b"),
                    1 => format!("SELECT {i}.5D AS a, 'x' AS b"),
                    2 => format!("SELECT '{i}' AS c, DATE'2024-01-01' AS b"),
                    _ => format!("SELECT {i}L, 'y'"),
                })
                .collect::<Vec<_>>();
            let (flat, nested) = chain(&branches, "UNION ALL");
            for ansi_mode in [false, true] {
                let sort = |mut rows: Vec<Vec<ScalarValue>>| {
                    rows.sort_by_key(|row| format!("{row:?}"));
                    rows
                };
                assert_eq!(
                    execute_sql(&flat, ansi_mode).await.map(sort).ok(),
                    execute_sql(&nested, ansi_mode).await.map(sort).ok(),
                    "{n} branches"
                );
            }
        }
        Ok(())
    });
}

#[test]
fn a_chain_of_unions_of_different_widths_fails() {
    on_thread(async {
        let ctx = create_session()?;
        let mut branches = vec!["SELECT 1, 2"; 40];
        branches[37] = "SELECT 1";
        let sql = branches.join(" UNION ALL ");
        assert!(resolve_sql(&ctx, &sql, true).await.is_err());
        Ok(())
    });
}

#[test]
fn long_chains_run() {
    on_thread(async {
        let terms = |operator: &str, comparison: &str| {
            (0..2000)
                .map(|i| format!("a {comparison} {i}"))
                .collect::<Vec<_>>()
                .join(&format!(" {operator} "))
        };
        for (chain, rows) in [(terms("OR", "="), 2), (terms("AND", "<>"), 1)] {
            let sql = format!("SELECT a FROM VALUES (1), (2), (-1), (NULL) AS t(a) WHERE {chain}");
            assert_eq!(execute_sql(&sql, true).await?.len(), rows);
        }
        // Of all kinds of terms.
        let mut chain = "a = -1".to_string();
        for i in 0..1000 {
            chain.push_str([" AND ", " OR ", " OR ", " AND "][i % 4]);
            chain.push_str(&match i % 4 {
                0 => format!("a <> {i}"),
                1 => format!("NOT a > {i} - 9"),
                2 => format!("a BETWEEN {i} AND {i} + 1"),
                _ => format!("a IN ({i}, NULL)"),
            });
        }
        let sql = format!("SELECT a FROM VALUES (1), (2), (-1), (NULL) AS t(a) WHERE {chain}");
        assert_eq!(execute_sql(&sql, true).await?.len(), 3);
        let unions = vec!["SELECT 1 AS a"; 500].join(" UNION ALL ");
        assert_eq!(execute_sql(&unions, true).await?.len(), 500);
        Ok(())
    });
}

#[test]
fn what_nests_as_deeply_as_allowed_runs_or_fails() {
    fn nest(times: usize, inner: &str, before: &str, after: &str) -> String {
        [&before.repeat(times), inner, &after.repeat(times)].concat()
    }
    on_thread(async {
        for n in [150, 500, 4 * max_depth()] {
            for sql in [
                nest(n, "SELECT 1 AS a", "SELECT a FROM (", ") t"),
                nest(n, "SELECT 1 AS a", "SELECT a FROM (", ") t WHERE a = 1"),
                format!("SELECT {}", nest(n, "true", "NOT ", "")),
                format!(
                    "SELECT {}",
                    nest(n, "1", "CASE WHEN a = 7 THEN 1 ELSE ", " END")
                ) + " FROM VALUES (1) AS t(a)",
                format!(
                    "SELECT a{} FROM VALUES (1) AS t(a)",
                    "::int::string".repeat(n / 2)
                ),
                format!("SELECT 1 AS a{}", " INTERSECT SELECT 1".repeat(n / 4)),
            ] {
                let result = execute_sql(&sql, true).await;
                match result {
                    Ok(rows) => assert_eq!(rows.len(), 1),
                    Err(e) => {
                        let e = e.to_string();
                        assert!(n > 150 && e.contains("nests more than"), "{n}: {e}");
                    }
                }
            }
        }
        Ok(())
    });
}

/// Resolves `sql`, and drops its plan with the stack that the server's threads have for that.
async fn resolve(ctx: &SessionContext, sql: &str) -> PlanResult<()> {
    let plan = resolve_sql(ctx, sql, true).await?;
    grow(|| drop(plan));
    Ok(())
}

/// Defines the temporary view `name` of one column, `a`, as `sql`.
async fn create_view(ctx: &SessionContext, name: &str, sql: &str) -> PlanResult<()> {
    // The statement itself defines nothing until it runs.
    let _ = resolve_sql(ctx, &format!("CREATE TEMPORARY VIEW {name} AS {sql}"), true).await?;
    let input = resolve_sql(ctx, sql, true).await?;
    let options = CreateTemporaryViewOptions {
        input: Arc::new(rename_logical_plan(input, &["a".to_string()])?).into(),
        columns: vec![],
        if_not_exists: false,
        replace: false,
        comment: None,
        properties: vec![],
        source: None,
    };
    let manager = ctx.extension::<CatalogManager>()?;
    Ok(manager.create_temporary_view(name, options).await?)
}

#[test]
fn what_reads_a_chain_of_views_resolves_or_fails() {
    on_thread(async {
        let ctx = create_session()?;
        create_view(&ctx, "v0", "SELECT 1 AS a").await?;
        // Each view nests 100 queries.
        let (before, after) = ("SELECT a FROM (".repeat(99), ") t".repeat(99));
        let mut views = 0;
        let error = loop {
            let sql = format!("{before}SELECT a + 1 AS a FROM v{views}{after}");
            match create_view(&ctx, &format!("v{}", views + 1), &sql).await {
                Ok(()) => views += 1,
                Err(e) => break e.to_string(),
            }
        };
        assert!(error.contains("nests more than"), "{views}: {error}");
        // Up to 7,400 operators were planned before there was a limit.
        assert!(3 * 100 * (views + 1) > max_operators() * 9 / 10, "{views}");
        let last = format!("v{}", views - 1);
        for sql in [
            format!("SELECT * FROM {last}"),
            format!("SELECT (SELECT max(a) FROM {last})"),
            format!("SELECT a IN (SELECT a FROM {last}) FROM v0"),
            format!("SELECT a FROM v0 WHERE a IN (SELECT a FROM {last})"),
            format!("SELECT EXISTS (SELECT 1 FROM {last} l WHERE l.a = o.a) FROM v0 o"),
            format!("SELECT * FROM v0 o, LATERAL (SELECT a FROM {last} l WHERE l.a = o.a)"),
            format!(
                "WITH c AS (SELECT a FROM {last}) SELECT * FROM c WHERE a = (SELECT max(a) FROM c)"
            ),
        ] {
            resolve(&ctx, &sql).await?;
        }
        grow(|| drop(ctx));
        Ok(())
    });
}

#[test]
fn a_chain_of_with_queries_resolves_or_fails() {
    fn chain(steps: usize) -> String {
        let definitions = (0..steps)
            .map(|i| format!(", c{} AS (SELECT a + 1 AS a FROM c{i})", i + 1))
            .collect::<String>();
        format!("WITH c0 AS (SELECT 1 AS a){definitions} SELECT * FROM c{steps}")
    }
    on_thread(async {
        let ctx = create_session()?;
        resolve(&ctx, &chain(max_operators() / 3 - 10)).await?;
        for steps in [max_operators() / 2, 5 * max_operators()] {
            let error = resolve(&ctx, &chain(steps)).await.unwrap_err();
            assert!(error.to_string().contains("nests more than"), "{error}");
        }
        // It is how deeply they nest that counts, not how many there are.
        let many = (1..5000)
            .map(|i| format!(", c{i} AS (SELECT a FROM c0)"))
            .collect::<String>();
        let sql = format!("WITH c0 AS (SELECT 1 AS a){many} SELECT * FROM c4999");
        resolve(&ctx, &sql).await?;
        Ok(())
    });
}

#[test]
fn a_long_chain_of_unions_may_define_a_recursive_query() {
    on_thread(async {
        // As of a short chain, all inputs but the last are the anchor.
        for anchors in [2, 100] {
            let anchor = vec!["SELECT 1 AS a"; anchors].join(" UNION ALL ");
            let sql = |anchor: &str| {
                format!(
                    "WITH RECURSIVE r AS ({anchor} UNION ALL SELECT a + 1 FROM r WHERE a < 3) \
                     SELECT * FROM r"
                )
            };
            let rows = execute_sql(&sql(&anchor), false).await?;
            assert_eq!(rows.len(), 3 * anchors);
            let error = execute_sql(&sql(&format!("SELECT a FROM r UNION ALL {anchor}")), false)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("INVALID_RECURSIVE_CTE"),
                "{error}"
            );
        }
        Ok(())
    });
}

#[test]
fn recursive_definitions_that_nest_resolve_or_fail() {
    on_thread(async {
        let ctx = create_session()?;
        // A definition whose own `WITH` clause has another, and an anchor that reads another.
        for (start, end) in [
            ("WITH RECURSIVE r AS (", ") SELECT a FROM r"),
            (
                "SELECT a FROM (WITH RECURSIVE r AS (",
                " UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r)",
            ),
        ] {
            let nested = |n: usize| format!("{}SELECT 1 AS a{}", start.repeat(n), end.repeat(n));
            resolve(&ctx, &nested(50)).await?;
            for n in [max_depth() + 1, 20 * max_depth()] {
                let error = resolve(&ctx, &nested(n)).await.unwrap_err();
                assert!(error.to_string().contains("nests more than"), "{error}");
            }
        }
        // The first kind takes no time for each level of it.
        let nested = |n: usize| {
            format!(
                "{}SELECT 1 AS a{}",
                "WITH RECURSIVE r AS (".repeat(n),
                ") SELECT a FROM r".repeat(n)
            )
        };
        resolve(&ctx, &nested(max_depth() / 4)).await
    });
}
