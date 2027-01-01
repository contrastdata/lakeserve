//! `session_window`, which groups rows that follow each other within a gap. The expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs a query and gives its rows as text.
async fn rows(tables: &Tables, ansi_mode: bool, query: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    let sql = format!("SELECT string(struct(*)) FROM ({query})");
    let mut rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
    rows.sort();
    Ok(rows)
}

#[test]
fn sessions_of_groups() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT k, session_window.start, session_window.end, count(*) AS c, sum(v) AS s FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY k, session_window(ts, '5 minutes')",
                vec![
                    "{a, 2024-01-01 00:00:00, 2024-01-01 00:14:30, 3, 7}",
                    "{a, 2024-01-01 00:14:31, 2024-01-01 00:19:31, 1, 8}",
                    "{b, 2024-01-01 00:03:00, 2024-01-01 00:08:00, 1, 16}",
                    "{b, 2024-01-01 01:00:00, 2024-01-01 01:05:00, 1, 32}",
                ],
            ),
            (
                "SELECT session_window, sum(v) AS s FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '5 minutes')",
                vec![
                    "{{2024-01-01 00:00:00, 2024-01-01 00:14:30}, 23}",
                    "{{2024-01-01 00:14:31, 2024-01-01 00:19:31}, 8}",
                    "{{2024-01-01 01:00:00, 2024-01-01 01:05:00}, 32}",
                ],
            ),
            (
                "SELECT session_window(ts, '5 minutes').end AS e, max(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '5 minutes')",
                vec![
                    "{2024-01-01 00:14:30, 16}",
                    "{2024-01-01 00:19:31, 8}",
                    "{2024-01-01 01:05:00, 32}",
                ],
            ),
            (
                "SELECT k, session_window.start, session_window.end, sum(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY k, session_window(ts, CASE WHEN k = 'a' THEN '1 minute' ELSE '2 hours' END)",
                vec![
                    "{a, 2024-01-01 00:00:00, 2024-01-01 00:01:00, 1}",
                    "{a, 2024-01-01 00:04:30, 2024-01-01 00:05:30, 2}",
                    "{a, 2024-01-01 00:09:30, 2024-01-01 00:10:30, 4}",
                    "{a, 2024-01-01 00:14:31, 2024-01-01 00:15:31, 8}",
                    "{b, 2024-01-01 00:03:00, 2024-01-01 03:00:00, 48}",
                ],
            ),
            (
                "SELECT k, session_window.start, session_window.end, sum(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY k, session_window(ts, CASE WHEN v = 2 THEN '0 seconds' WHEN v = 4 THEN '-1 minute' WHEN v = 8 THEN NULL ELSE '5 minutes' END)",
                vec![
                    "{a, 2024-01-01 00:00:00, 2024-01-01 00:05:00, 1}",
                    "{b, 2024-01-01 00:03:00, 2024-01-01 00:08:00, 16}",
                    "{b, 2024-01-01 01:00:00, 2024-01-01 01:05:00, 32}",
                ],
            ),
            (
                "SELECT k, session_window.end, sum(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY k, session_window(ts, '5 minutes') HAVING sum(v) > 10",
                vec![
                    "{b, 2024-01-01 00:08:00, 16}",
                    "{b, 2024-01-01 01:05:00, 32}",
                ],
            ),
            (
                "SELECT session_window.start, count(DISTINCT k), collect_list(v)[0] FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '1 hour')",
                vec!["{2024-01-01 00:00:00, 2, 1}"],
            ),
            (
                "SELECT k, session_window.start, session_window.end, sum(v) FROM (SELECT k, CAST(ts AS TIMESTAMP_NTZ) AS ts, v FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v)) GROUP BY k, session_window(ts, '5 minutes')",
                vec![
                    "{a, 2024-01-01 00:00:00, 2024-01-01 00:14:30, 7}",
                    "{a, 2024-01-01 00:14:31, 2024-01-01 00:19:31, 8}",
                    "{b, 2024-01-01 00:03:00, 2024-01-01 00:08:00, 16}",
                    "{b, 2024-01-01 01:00:00, 2024-01-01 01:05:00, 32}",
                ],
            ),
            (
                "SELECT session_window.start, session_window.end, sum(v) FROM (SELECT string(ts) AS ts, v FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v)) GROUP BY session_window(ts, '5 minutes')",
                vec![
                    "{2024-01-01 00:00:00, 2024-01-01 00:14:30, 23}",
                    "{2024-01-01 00:14:31, 2024-01-01 00:19:31, 8}",
                    "{2024-01-01 01:00:00, 2024-01-01 01:05:00, 32}",
                ],
            ),
            (
                "SELECT session_window.start, sum(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) WHERE v > 100 GROUP BY session_window(ts, '5 minutes')",
                vec![],
            ),
            (
                "SELECT typeof(session_window), sum(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '5 minutes')",
                vec![
                    "{struct<start:timestamp,end:timestamp>, 23}",
                    "{struct<start:timestamp,end:timestamp>, 32}",
                    "{struct<start:timestamp,end:timestamp>, 8}",
                ],
            ),
            (
                "SELECT k, session_window.start, count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '5 minutes'), k ORDER BY session_window.start, k",
                vec![
                    "{a, 2024-01-01 00:00:00, 3}",
                    "{a, 2024-01-01 00:14:31, 1}",
                    "{b, 2024-01-01 00:03:00, 1}",
                    "{b, 2024-01-01 01:00:00, 1}",
                ],
            ),
            (
                "SELECT session_window.start, session_window.end, count(*) FROM VALUES (TIMESTAMP '2024-01-01 00:00:00', '10 minutes'), (TIMESTAMP '2024-01-01 00:01:00', '1 minute'), (TIMESTAMP '2024-01-01 00:09:00', '30 seconds'), (TIMESTAMP '2024-01-01 00:10:00', '1 minute') AS t(ts, gap) GROUP BY session_window(ts, gap)",
                vec!["{2024-01-01 00:00:00, 2024-01-01 00:11:00, 4}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // Gap duration expression used in session window must be CalendarIntervalType, but
            "SELECT k, session_window.start, sum(v) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY k, session_window(ts, INTERVAL '5' MINUTE)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn some_sessions_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT session_window(ts, '5 minutes') FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v)",
                vec![
                    "{{2024-01-01 00:00:00, 2024-01-01 00:05:00}}",
                    "{{2024-01-01 00:03:00, 2024-01-01 00:08:00}}",
                    "{{2024-01-01 00:04:30, 2024-01-01 00:09:30}}",
                    "{{2024-01-01 00:09:30, 2024-01-01 00:14:30}}",
                    "{{2024-01-01 00:14:31, 2024-01-01 00:19:31}}",
                    "{{2024-01-01 01:00:00, 2024-01-01 01:05:00}}",
                ],
            ),
            (
                "SELECT session_window(ts, '5 minutes') AS w, k FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) WHERE v > 1",
                vec![
                    "{{2024-01-01 00:03:00, 2024-01-01 00:08:00}, b}",
                    "{{2024-01-01 00:04:30, 2024-01-01 00:09:30}, a}",
                    "{{2024-01-01 00:09:30, 2024-01-01 00:14:30}, a}",
                    "{{2024-01-01 00:14:31, 2024-01-01 00:19:31}, a}",
                    "{{2024-01-01 01:00:00, 2024-01-01 01:05:00}, b}",
                ],
            ),
            (
                "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '1 month')",
                vec!["{6}"],
            ),
            (
                "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, 'x')",
                vec![],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(v, '5 minutes')",
            // Multiple time/session window expressions would result in a cartesian product of
            "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '5 minutes'), session_window(ts, '10 minutes')",
            // Multiple time/session window expressions would result in a cartesian product of
            "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts, '5 minutes'), window(ts, '10 minutes')",
            // Job aborted due to stage failure: Task 0 in stage 46.0 failed 1 times, most rece
            "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY ROLLUP(k, session_window(ts, '5 minutes'))",
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT count(*) FROM (VALUES ('a', TIMESTAMP '2024-01-01 00:00:00', 1), ('a', TIMESTAMP '2024-01-01 00:04:30', 2), ('a', TIMESTAMP '2024-01-01 00:09:30', 4), ('a', TIMESTAMP '2024-01-01 00:14:31', 8), ('b', TIMESTAMP '2024-01-01 00:03:00', 16), ('b', TIMESTAMP '2024-01-01 01:00:00', 32), ('b', NULL, 64)) AS e(k, ts, v) GROUP BY session_window(ts)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
