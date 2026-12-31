//! Runs a maintenance action as the SQL procedure that does the same, in the service's session:
//! `rewrite_data_files` over an explicit set of files, `expire_snapshots` and
//! `compute_table_stats`. The statement is planned as any other and its plan runs through the
//! session's job runner, which the session's policy puts at background priority.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use lakeserve_common_datafusion::error::CommonErrorCause;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_maintenance::{Action, Policy};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolve_and_execute_plan;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

#[cfg(test)]
mod tests;

/// The statement that runs `action` on `table` (`[catalog, database..., table]`), whose policy
/// is `policy` and which has a sort order if `sorted`.
pub fn statement(
    table: &[String],
    action: &Action,
    policy: &Policy,
    sorted: bool,
) -> Result<String> {
    let Some(catalog) = table.first() else {
        return Err(DataFusionError::Plan("a table without a name".to_string()));
    };
    let name = table
        .iter()
        .map(|part| identifier(part))
        .collect::<Vec<_>>()
        .join(".");
    let call = |procedure: &str, arguments: String| {
        format!(
            "CALL {}.system.{procedure}(table => {}{arguments})",
            identifier(catalog),
            literal(&name)
        )
    };
    Ok(match action {
        Action::Compact { runs } => {
            let files = runs
                .iter()
                .flat_map(|run| run.paths.iter())
                .map(|path| literal(path))
                .collect::<Vec<_>>()
                .join(", ");
            let strategy = if sorted { "sort" } else { "binpack" };
            call(
                "rewrite_data_files",
                format!(", strategy => '{strategy}', files => array({files})"),
            )
        }
        Action::Recluster { paths, .. } => {
            let files = paths
                .iter()
                .map(|path| literal(path))
                .collect::<Vec<_>>()
                .join(", ");
            // Parallel sorts may still run, but merge their streams in order. Otherwise
            // each writer sorts its own subset and their output ranges overlap again.
            call(
                "rewrite_data_files",
                format!(
                    ", strategy => 'sort', files => array({files}), options => map('max-concurrent-file-group-rewrites', '1')"
                ),
            )
        }
        Action::RemoveDeletes { .. } => call(
            "rewrite_data_files",
            format!(
                ", options => map('min-file-size-bytes', '0', 'max-file-size-bytes', '{}', \
                 'delete-file-threshold', '{}', 'delete-ratio-threshold', '{}', \
                 'remove-dangling-deletes', 'true')",
                i64::MAX,
                policy.delete_files.max(1),
                policy.delete_ratio
            ),
        ),
        Action::ExpireSnapshots { older_than_ms } => call(
            "expire_snapshots",
            older_than_ms
                .map(|ms| format!(", older_than => timestamp_millis({ms})"))
                .unwrap_or_default(),
        ),
        Action::ComputeStats => call("compute_table_stats", String::new()),
        Action::RemoveOrphanFiles => call("remove_orphan_files", String::new()),
    })
}

/// Runs `sql` in `ctx` through the session's job runner, or the session itself if it has
/// none. Returns the number of rows the statement produced.
pub async fn run(ctx: &SessionContext, sql: &str) -> Result<u64> {
    let external =
        |error: Box<dyn std::error::Error + Send + Sync>| DataFusionError::External(error);
    let statement = parse_one_statement(sql).map_err(|e| external(Box::new(e)))?;
    let plan = from_ast_statement(statement).map_err(|e| external(Box::new(e)))?;
    let plan = resolve_and_execute_plan(ctx, Arc::new(PlanConfig::default()), plan)
        .await
        .map_err(|e| external(Box::new(e)))?;
    let stream = match ctx.extension::<JobService>() {
        Ok(service) => service.runner().execute(ctx, plan).await?,
        Err(_) => execute_stream(plan, ctx.task_ctx())?,
    };
    count_rows(stream).await
}

async fn count_rows(mut stream: SendableRecordBatchStream) -> Result<u64> {
    let mut rows = 0;
    while let Some(batch) = stream.try_next().await? {
        rows += batch.num_rows() as u64;
    }
    Ok(rows)
}

/// Whether `error` is a commit that lost to another one, which is retried after a while.
pub fn is_conflict(error: &DataFusionError) -> bool {
    let mut current: &(dyn std::error::Error + 'static) = error;
    loop {
        if let Some(DataFusionError::Collection(errors)) = current.downcast_ref() {
            return !errors.is_empty() && errors.iter().all(is_conflict);
        }
        let Some(source) = current.source() else {
            return matches!(
                CommonErrorCause::new(current),
                CommonErrorCause::CommitValidation(_)
            );
        };
        current = source;
    }
}

/// `name` quoted as a SQL identifier.
fn identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `value` quoted as a SQL string literal.
fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}
