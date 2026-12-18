//! Local-only insert buffering for `lakeserve local`.
//!
//! Unlike a server's [`crate::insert::AsyncInserts`], which holds each statement open until its
//! commit finishes so concurrent clients share a batch, `lakeserve local` runs one statement at a
//! time. It answers an eligible `INSERT ... VALUES` as soon as its rows are fitted and buffered,
//! and commits when:
//! - `insert.interval_ms` has passed since the oldest buffered insert;
//! - `insert.commit_size` (or `insert.buffer_size`) is reached;
//! - a statement other than a buffered insert into the same table is about to run; or
//! - the local session is shutting down.

use std::fmt::Display;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::config::InsertConfig;
use lakeserve_common::spec::{self, Expr, InsertMode, QueryNode};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_iceberg::buffered_append::bufferable_append;
use lakeserve_ingest::{BufferStats, FittedRows, TableKey, Work};
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::insert::{commit_rows, run_plan, with_work};

/// Maximum characters of a statement kept in error messages naming lost inserts.
const STATEMENT_PREVIEW_CHARS: usize = 120;

#[derive(Clone, Debug)]
struct StatementRef {
    index: usize,
    sql: String,
}

struct PendingBatch {
    key: TableKey,
    work: Arc<Work>,
    batches: Vec<RecordBatch>,
    bytes: usize,
    started_at: Instant,
    statements: Vec<StatementRef>,
    ctx: SessionContext,
}

#[derive(Default)]
struct BufferState {
    pending: Option<PendingBatch>,
    /// Failure from a background interval-timer commit, reported on the next statement or exit.
    failed_background: Option<String>,
    timer: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct Counters {
    statements: AtomicU64,
    rows: AtomicU64,
    commits: AtomicU64,
    failed_commits: AtomicU64,
    buffered_bytes: AtomicUsize,
}

/// Local-only insert buffer attached as a session extension in [`crate::local::LocalServer`].
pub(crate) struct LocalInserts {
    interval: Duration,
    commit_size: usize,
    max_size: usize,
    state: Mutex<BufferState>,
    next_statement: AtomicUsize,
    current_statement: StdMutex<Option<StatementRef>>,
    counters: Counters,
}

impl SessionExtension for LocalInserts {
    fn name() -> &'static str {
        "local inserts"
    }
}

impl LocalInserts {
    pub(crate) fn new(config: &InsertConfig) -> Arc<Self> {
        Arc::new(Self {
            interval: Duration::from_millis(config.interval_ms),
            commit_size: usize::try_from(config.commit_size).unwrap_or(usize::MAX),
            max_size: usize::try_from(config.buffer_size).unwrap_or(usize::MAX),
            state: Mutex::new(BufferState::default()),
            next_statement: AtomicUsize::new(0),
            current_statement: StdMutex::new(None),
            counters: Counters::default(),
        })
    }

    pub(crate) fn stats(&self) -> BufferStats {
        let pending_tables = usize::from(self.counters.buffered_bytes.load(Ordering::Relaxed) > 0);
        BufferStats {
            statements: self.counters.statements.load(Ordering::Relaxed),
            rows: self.counters.rows.load(Ordering::Relaxed),
            commits: self.counters.commits.load(Ordering::Relaxed),
            failed_commits: self.counters.failed_commits.load(Ordering::Relaxed),
            refused: 0,
            buffered_bytes: self.counters.buffered_bytes.load(Ordering::Relaxed),
            tables: pending_tables,
            ..Default::default()
        }
    }

    /// Runs before `sql` is executed by [`crate::local::LocalServer::run`].
    ///
    /// Surfaces any background commit error and flushes buffered rows whenever `sql` is not a
    /// bufferable `INSERT INTO <same_table> VALUES ...` (or async insert is disabled), so later
    /// reads and DDL in the script see every buffered row.
    pub(crate) async fn prepare_for_statement(
        self: &Arc<Self>,
        ctx: &SessionContext,
        sql: &str,
    ) -> std::result::Result<(), String> {
        let index = self.next_statement.fetch_add(1, Ordering::Relaxed) + 1;
        let stmt = StatementRef {
            index,
            sql: preview_sql(sql),
        };
        *self
            .current_statement
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(stmt);

        let mut state = self.state.lock().await;
        if let Some(error) = state.failed_background.take() {
            return Err(error);
        }
        let Some(pending) = state.pending.as_ref() else {
            return Ok(());
        };
        let async_enabled = LakeserveOptions::of(ctx.state_ref().read().config().options())
            .map(|o| o.async_insert)
            .unwrap_or(false);
        let keep_buffered = async_enabled && targets_same_values_insert(ctx, sql, &pending.key);
        if !keep_buffered {
            self.commit_locked(&mut state)
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Commits any buffered rows before running a non-bufferable statement that bypassed the SQL
    /// pre-check (for example, a write to a non-Iceberg table or a different table UUID/schema).
    pub(crate) async fn flush(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        if let Some(error) = state.failed_background.take() {
            return Err(DataFusionError::Execution(error));
        }
        self.commit_locked(&mut state).await
    }

    /// Commits any buffered rows if they belong to a different table or schema version than `key`.
    async fn flush_if_different(&self, key: &TableKey) -> Result<()> {
        let mut state = self.state.lock().await;
        if let Some(error) = state.failed_background.take() {
            return Err(DataFusionError::Execution(error));
        }
        if state.pending.as_ref().is_some_and(|p| p.key != *key) {
            self.commit_locked(&mut state).await?;
        }
        Ok(())
    }

    /// Commits any remaining buffered rows when `lakeserve local` is exiting.
    pub(crate) async fn flush_on_exit(&self) -> std::result::Result<(), String> {
        let mut state = self.state.lock().await;
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
        let background = state.failed_background.take();
        let exit = self.commit_locked(&mut state).await;
        match (background, exit) {
            (None, Ok(())) => Ok(()),
            (Some(err), Ok(())) => Err(err),
            (None, Err(err)) => Err(err.to_string()),
            (Some(bg), Err(err)) => Err(format!("{bg}; {err}")),
        }
    }

    async fn flush_if_due(&self) {
        let mut state = self.state.lock().await;
        state.timer = None;
        let due = state
            .pending
            .as_ref()
            .is_some_and(|p| p.started_at.elapsed() >= self.interval);
        if !due {
            return;
        }
        if let Err(error) = self.commit_locked(&mut state).await {
            state.failed_background = Some(error.to_string());
        }
    }

    async fn buffer_or_commit(
        self: &Arc<Self>,
        ctx: &SessionContext,
        key: TableKey,
        batches: Vec<RecordBatch>,
        rows: u64,
        bytes: usize,
    ) -> Result<()> {
        let stmt = self
            .current_statement
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .unwrap_or_else(|| StatementRef {
                index: self.next_statement.load(Ordering::Relaxed).max(1),
                sql: format!("INSERT INTO {}", key.name.join(".")),
            });

        let mut state = self.state.lock().await;
        if let Some(error) = state.failed_background.take() {
            return Err(DataFusionError::Execution(error));
        }
        if state.pending.as_ref().is_some_and(|p| p.key != key) {
            self.commit_locked(&mut state).await?;
        }

        self.counters.statements.fetch_add(1, Ordering::Relaxed);
        self.counters.rows.fetch_add(rows, Ordering::Relaxed);

        // A single statement exceeding `buffer_size` commits on its own after flushing earlier rows.
        if bytes > self.max_size {
            self.commit_locked(&mut state).await?;
            let work = Work::new();
            let result = commit_rows(&with_work(ctx, &work), &key, batches, vec![]).await;
            match result {
                Ok(_) => {
                    self.counters.commits.fetch_add(1, Ordering::Relaxed);
                    notify_written(ctx, &key);
                    return Ok(());
                }
                Err(error) => {
                    self.counters.failed_commits.fetch_add(1, Ordering::Relaxed);
                    return Err(DataFusionError::Execution(format_lost_statements(
                        &[stmt],
                        &error,
                    )));
                }
            }
        }

        let started_new = state.pending.is_none();
        let pending = state.pending.get_or_insert_with(|| PendingBatch {
            key,
            work: Work::new(),
            batches: Vec::new(),
            bytes: 0,
            started_at: Instant::now(),
            statements: Vec::new(),
            ctx: ctx.clone(),
        });
        pending.batches.extend(batches);
        pending.bytes = pending.bytes.saturating_add(bytes);
        pending.statements.push(stmt);
        self.counters
            .buffered_bytes
            .store(pending.bytes, Ordering::Relaxed);

        let elapsed = pending.started_at.elapsed();
        let should_commit = pending.bytes >= self.commit_size
            || pending.bytes >= self.max_size
            || self.interval.is_zero()
            || elapsed >= self.interval;

        if should_commit {
            self.commit_locked(&mut state).await?;
        } else if started_new || state.timer.is_none() {
            let remaining = self.interval.saturating_sub(elapsed);
            let local = Arc::clone(self);
            state.timer = Some(tokio::spawn(async move {
                tokio::time::sleep(remaining).await;
                local.flush_if_due().await;
            }));
        }
        Ok(())
    }

    async fn commit_locked(&self, state: &mut BufferState) -> Result<()> {
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
        let Some(batch) = state.pending.take() else {
            return Ok(());
        };
        self.counters.buffered_bytes.store(0, Ordering::Relaxed);
        let result = commit_rows(
            &with_work(&batch.ctx, &batch.work),
            &batch.key,
            batch.batches,
            vec![],
        )
        .await;
        match result {
            Ok(_) => {
                self.counters.commits.fetch_add(1, Ordering::Relaxed);
                notify_written(&batch.ctx, &batch.key);
                Ok(())
            }
            Err(error) => {
                self.counters.failed_commits.fetch_add(1, Ordering::Relaxed);
                Err(DataFusionError::Execution(format_lost_statements(
                    &batch.statements,
                    &error,
                )))
            }
        }
    }
}

/// Runs `plan` through [`LocalInserts`] when the session is a `lakeserve local` session.
///
/// Returns `Ok(Some(stream))` when the plan is a bufferable append (fitting rows immediately and
/// answering once buffered or committed), or `Ok(None)` after flushing any buffered rows when the
/// plan is not a bufferable append.
pub(crate) async fn buffered_local(
    ctx: &SessionContext,
    local: Arc<LocalInserts>,
    plan: &LogicalPlan,
) -> Result<Option<SendableRecordBatchStream>> {
    let enabled = LakeserveOptions::of(ctx.state_ref().read().config().options())?.async_insert;
    if !enabled {
        local.flush().await?;
        return Ok(None);
    }
    let Some(append) = bufferable_append(plan) else {
        local.flush().await?;
        return Ok(None);
    };
    let (uuid, schema_id) = append.version;
    let name = ctx
        .extension::<CatalogManager>()?
        .resolve_fully_qualified_object_name(&append.table)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let key = TableKey {
        uuid,
        schema_id,
        name,
    };
    let output = append.output;
    let schema = output.schema();
    let input = append.input.as_ref().clone();
    let ctx = ctx.clone();

    let answer = async move {
        // Flush any buffered rows belonging to a different table/schema before running this insert.
        local.flush_if_different(&key).await?;
        // Fit the statement's rows first so cast, NOT NULL and CHECK errors fail this statement
        // immediately without touching the buffer.
        let batches = run_plan(&ctx, input).await?;
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows > 0 {
            let fitted = FittedRows::new(batches);
            let bytes = fitted.bytes();
            local
                .buffer_or_commit(&ctx, key, fitted.into_batches(), rows, bytes)
                .await?;
        }
        let rows = i64::try_from(rows).unwrap_or(i64::MAX);
        match output {
            CommandOutput::Empty => output.batch(&[]),
            _ => output.batch(&[rows]),
        }
    };
    Ok(Some(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::once(answer),
    ))))
}

fn notify_written(ctx: &SessionContext, key: &TableKey) {
    if let Ok(catalogs) = ctx.extension::<CatalogManager>() {
        let _ = catalogs.table_written(&key.name);
    }
}

/// Whether `sql` is a plain `INSERT INTO <same_table> VALUES (...)` with no subqueries, so we can
/// keep `pending` buffered while resolving it. Any other statement flushes `pending` first.
fn targets_same_values_insert(ctx: &SessionContext, sql: &str, pending: &TableKey) -> bool {
    let Ok(ast) = parse_one_statement(sql) else {
        return false;
    };
    let Ok(spec::Plan::Command(command)) = from_ast_statement(ast) else {
        return false;
    };
    let spec::CommandNode::InsertInto {
        input,
        table,
        mode,
        partition,
        ..
    } = command.node
    else {
        return false;
    };
    let overwrite = match mode {
        InsertMode::InsertByPosition { overwrite }
        | InsertMode::InsertByName { overwrite }
        | InsertMode::InsertByColumns { overwrite, .. } => overwrite,
        InsertMode::Replace { .. } => true,
    };
    if overwrite || !partition.is_empty() {
        return false;
    }
    let QueryNode::Values(rows) = &input.node else {
        return false;
    };
    if rows.iter().flatten().any(expr_has_subquery) {
        return false;
    }
    let Ok(catalogs) = ctx.extension::<CatalogManager>() else {
        return false;
    };
    let Ok(resolved) = catalogs.resolve_fully_qualified_object_name(table.parts()) else {
        return false;
    };
    resolved == pending.name
}

fn expr_has_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::InSubquery { .. }
        | Expr::ScalarSubquery { .. }
        | Expr::Exists { .. }
        | Expr::Subquery { .. } => true,
        Expr::Literal(_)
        | Expr::UnresolvedAttribute { .. }
        | Expr::UnresolvedStar { .. }
        | Expr::UnresolvedRegex { .. }
        | Expr::UnresolvedNamedLambdaVariable(_)
        | Expr::DefaultColumnValue
        | Expr::Placeholder(_)
        | Expr::UnresolvedDate { .. }
        | Expr::UnresolvedTime { .. }
        | Expr::UnresolvedTimestamp { .. } => false,
        Expr::UnresolvedFunction(f) => {
            f.arguments.iter().any(expr_has_subquery)
                || f.named_arguments.iter().any(|(_, e)| expr_has_subquery(e))
                || f.filter.as_deref().is_some_and(expr_has_subquery)
                || f.order_by
                    .iter()
                    .flatten()
                    .any(|o| expr_has_subquery(&o.child))
        }
        Expr::Alias { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::NamedArgument { value: expr, .. }
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr)
        | Expr::SimilarTo { expr, .. }
        | Expr::Table { expr }
        | Expr::IdentifierClause { expr } => expr_has_subquery(expr),
        Expr::SortOrder(order) => expr_has_subquery(&order.child),
        Expr::LambdaFunction { function, .. } => expr_has_subquery(function),
        Expr::Window {
            window_function,
            window,
        } => {
            expr_has_subquery(window_function)
                || match window {
                    spec::Window::Named(_) => false,
                    spec::Window::Unnamed {
                        partition_by,
                        order_by,
                        ..
                    } => {
                        partition_by.iter().any(expr_has_subquery)
                            || order_by.iter().any(|o| expr_has_subquery(&o.child))
                    }
                }
        }
        Expr::UnresolvedExtractValue { child, extraction } => {
            expr_has_subquery(child) || expr_has_subquery(extraction)
        }
        Expr::UpdateFields {
            struct_expression,
            value_expression,
            ..
        } => {
            expr_has_subquery(struct_expression)
                || value_expression.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::CommonInlineUserDefinedFunction(f) => f.arguments.iter().any(expr_has_subquery),
        Expr::CallFunction { arguments, .. } | Expr::Rollup(arguments) | Expr::Cube(arguments) => {
            arguments.iter().any(expr_has_subquery)
        }
        Expr::GroupingSets(sets) => sets.iter().flatten().any(expr_has_subquery),
        Expr::InList { expr, list, .. } => {
            expr_has_subquery(expr) || list.iter().any(expr_has_subquery)
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_has_subquery(expr) || expr_has_subquery(low) || expr_has_subquery(high),
        Expr::IsDistinctFrom { left, right } | Expr::IsNotDistinctFrom { left, right } => {
            expr_has_subquery(left) || expr_has_subquery(right)
        }
    }
}

fn preview_sql(sql: &str) -> String {
    let mut single_line = String::new();
    for word in sql.split_whitespace() {
        if !single_line.is_empty() {
            single_line.push(' ');
        }
        single_line.push_str(word);
        if single_line.chars().count() > STATEMENT_PREVIEW_CHARS {
            break;
        }
    }
    let mut chars = single_line.chars();
    let truncated: String = chars.by_ref().take(STATEMENT_PREVIEW_CHARS).collect();
    if chars.next().is_some() {
        format!("{truncated}...")
    } else {
        truncated
    }
}

fn format_index_ranges(indices: &[usize]) -> String {
    let mut parts = Vec::new();
    let mut i = 0;
    while i < indices.len() {
        let start = indices[i];
        let mut end = start;
        while i + 1 < indices.len() && indices[i + 1] == end + 1 {
            i += 1;
            end = indices[i];
        }
        if start == end {
            parts.push(format!("#{start}"));
        } else {
            parts.push(format!("#{start}..=#{end}"));
        }
        i += 1;
    }
    parts.join(", ")
}

fn format_lost_statements(statements: &[StatementRef], error: &impl Display) -> String {
    match statements {
        [] => format!("buffered insert commit failed: {error}"),
        [only] => format!(
            "buffered insert commit failed (lost statement #{} {:?}): {error}",
            only.index, only.sql
        ),
        many if many.len() <= 5 => {
            let list = many
                .iter()
                .map(|s| format!("#{} {:?}", s.index, s.sql))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "buffered insert commit failed (lost {} statements: {list}): {error}",
                many.len()
            )
        }
        many => {
            let indices: Vec<usize> = many.iter().map(|s| s.index).collect();
            let ranges = format_index_ranges(&indices);
            let first = &many[0];
            let last = &many[many.len() - 1];
            format!(
                "buffered insert commit failed (lost {} statements {ranges}, first #{} {:?}, last #{} {:?}): {error}",
                many.len(),
                first.index,
                first.sql,
                last.index,
                last.sql
            )
        }
    }
}
