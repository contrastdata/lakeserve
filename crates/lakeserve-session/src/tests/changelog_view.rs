//! Iceberg's `create_changelog_view`. The expected rows and errors are those of Spark 4.1.1 with
//! Iceberg 1.11.0.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

const HISTORY: [&str; 6] = [
    "CREATE TABLE t (i INT, s STRING) USING iceberg TBLPROPERTIES ('format-version' = '2')",
    "INSERT INTO t VALUES (1, 'a'), (1, 'a'), (2, 'b'), (NULL, 'n')",
    "INSERT INTO t VALUES (1, 'a'), (3, 'c')",
    "UPDATE t SET s = 'z' WHERE i = 2",
    "DELETE FROM t WHERE i = 3",
    "UPDATE t SET s = 'm' WHERE i IS NULL",
];

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

async fn with_history() -> Result<Tables> {
    let tables = local().await?;
    for statement in HISTORY {
        run(&tables, statement).await?;
    }
    Ok(tables)
}

/// The sorted changes of a view named `v` that is made with `arguments`.
async fn changes(tables: &Tables, arguments: &str) -> Result<Vec<String>> {
    let call = format!("CALL system.create_changelog_view('t', changelog_view => 'v'{arguments})");
    assert_eq!(run(tables, &call).await?, ["v"]);
    let read = "SELECT i, s, _change_type, _change_ordinal FROM v ORDER BY ALL";
    run(tables, read).await
}

async fn assert_error(tables: &Tables, statement: &str, expected: &str) -> Result<()> {
    match run(tables, statement).await {
        Ok(rows) => Err(format!("{statement} gives {rows:?}").into()),
        Err(error) => {
            let error = error.to_string();
            assert!(error.contains(expected), "{statement}: {error}");
            Ok(())
        }
    }
}

#[test]
fn rows_that_were_only_copied_are_no_changes() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_history().await?;
        let each = [
            "|m|INSERT|4",
            "|n|DELETE|4",
            "|n|INSERT|0",
            "1|a|INSERT|0",
            "1|a|INSERT|0",
            "1|a|INSERT|1",
            "2|b|DELETE|2",
            "2|b|INSERT|0",
            "2|z|INSERT|2",
            "3|c|DELETE|3",
            "3|c|INSERT|1",
        ];
        assert_eq!(changes(&tables, "").await?, each);
        let without_updates = ", compute_updates => false, identifier_columns => array('i')";
        assert_eq!(changes(&tables, without_updates).await?, each);

        // Two sides of an update.
        let updates = [
            "|m|UPDATE_AFTER|4",
            "|n|INSERT|0",
            "|n|UPDATE_BEFORE|4",
            "1|a|INSERT|0",
            "1|a|INSERT|0",
            "1|a|INSERT|1",
            "2|b|INSERT|0",
            "2|b|UPDATE_BEFORE|2",
            "2|z|UPDATE_AFTER|2",
            "3|c|DELETE|3",
            "3|c|INSERT|1",
        ];
        let identifiers = ", identifier_columns => array('i')";
        assert_eq!(changes(&tables, identifiers).await?, updates);
        let all = ", compute_updates => true, identifier_columns => array('i', 's')";
        assert_eq!(changes(&tables, all).await?, each);

        let net = [
            "|m|INSERT|4",
            "1|a|INSERT|0",
            "1|a|INSERT|0",
            "1|a|INSERT|0",
            "2|z|INSERT|4",
        ];
        assert_eq!(changes(&tables, ", net_changes => true").await?, net);
        run(&tables, "DELETE FROM t WHERE i = 1").await?;
        // The delete also copied these rows.
        let net = ["|m|INSERT|5", "2|z|INSERT|5"];
        assert_eq!(changes(&tables, ", net_changes => true").await?, net);
        // Equal rows with the same identifier cannot be told apart.
        changes(&tables, "").await?;
        let call = format!("CALL system.create_changelog_view('t', 'v'{identifiers})");
        run(&tables, &call).await?;
        let expected = "multiple rows with the same identifier fields([i])";
        assert_error(&tables, "SELECT * FROM v", expected).await
    })
}

#[test]
fn views_have_the_snapshots_and_the_name_of_the_call() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_history().await?;
        let snapshots = "SELECT snapshot_id FROM t.snapshots ORDER BY committed_at";
        let snapshots = run(&tables, snapshots).await?;
        let (first, second, third) = (&snapshots[0], &snapshots[1], &snapshots[2]);
        let options = format!(
            ", options => map('start-snapshot-id', '{second}', 'end-snapshot-id', '{third}'), \
             identifier_columns => array('i')"
        );
        let update = ["2|b|UPDATE_BEFORE|0", "2|z|UPDATE_AFTER|0"];
        assert_eq!(changes(&tables, &options).await?, update);

        let call = "CALL system.create_changelog_view(table => 't')";
        assert_eq!(run(&tables, call).await?, ["`t_changes`"]);
        let columns = run(&tables, "DESCRIBE t_changes").await?;
        let columns = columns.iter().map(|row| row.trim_end_matches('|'));
        assert_eq!(
            columns.collect::<Vec<_>>(),
            [
                "i|int",
                "s|string",
                "_change_type|string",
                "_change_ordinal|int",
                "_commit_snapshot_id|bigint",
            ]
        );
        let call = format!(
            "CALL system.create_changelog_view(table => 't', changelog_view => '`a b`', \
             options => map('end-snapshot-id', '{first}'))"
        );
        assert_eq!(run(&tables, &call).await?, ["`a b`"]);
        assert_eq!(run(&tables, "SELECT count(*) FROM `a b`").await?, ["4"]);

        // The view also has the changes of later snapshots.
        let later = "SELECT i, s, _change_type FROM t_changes WHERE _change_ordinal > 4";
        assert!(run(&tables, later).await?.is_empty());
        run(&tables, "INSERT INTO t VALUES (9, 'later')").await?;
        assert_eq!(run(&tables, later).await?, ["9|later|INSERT"]);

        for (arguments, expected) in [
            (
                "changelog_view => 'x.y'",
                "TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS",
            ),
            ("changelog_view => ''", "Invalid view name"),
            (
                "compute_updates => true",
                "Cannot compute the update images because identifier columns are not set",
            ),
            (
                "net_changes => true, identifier_columns => array('i')",
                "Not support net changes with update images",
            ),
            ("identifier_columns => array('nope')", "nope"),
        ] {
            let call = format!("CALL system.create_changelog_view(table => 't', {arguments})");
            assert_error(&tables, &call, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn rows_with_nested_columns_and_nans_are_compared() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        for statement in [
            "CREATE TABLE t (i INT, a STRUCT<x: INT>, l ARRAY<INT>, d DOUBLE) USING iceberg",
            "INSERT INTO t SELECT * FROM VALUES
                (1, named_struct('x', 1), array(1, NULL), double('NaN')),
                (2, named_struct('x', CAST(NULL AS INT)), NULL, -0.0D),
                (3, NULL, array(), 3.5D)",
            "UPDATE t SET i = 30 WHERE i = 3",
        ] {
            run(&tables, statement).await?;
        }
        run(&tables, "CALL system.create_changelog_view('t')").await?;
        let read = "SELECT i, _change_type FROM t_changes WHERE _change_ordinal = 1 ORDER BY i";
        assert_eq!(run(&tables, read).await?, ["3|DELETE", "30|INSERT"]);
        Ok(())
    })
}

#[test]
fn rows_with_a_map_column_are_compared() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        for statement in [
            "CREATE TABLE t (i INT, m MAP<STRING, INT>) USING iceberg",
            "INSERT INTO t VALUES (1, map('a', 1)), (2, map('b', 2))",
            "UPDATE t SET i = 20 WHERE i = 2",
            "CALL system.create_changelog_view('t')",
        ] {
            run(&tables, statement).await?;
        }
        let read = "SELECT i, _change_type FROM t_changes WHERE _change_ordinal = 1 ORDER BY i";
        assert_eq!(run(&tables, read).await?, ["2|DELETE", "20|INSERT"]);
        Ok(())
    })
}
