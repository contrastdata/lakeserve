use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use crate::action::{Action, Outcome};
use crate::error::Result;
use crate::table::{TableId, TableState};

/// The engine, as maintenance sees it. The server implements this over its own SQL: metadata
/// tables for the state, a `CALL` of the procedure for each action.
#[async_trait]
pub trait MaintenanceBackend: Send + Sync + 'static {
    /// The tables under automatic maintenance.
    async fn tables(&self) -> Result<Vec<TableId>>;

    /// The table at its current snapshot.
    async fn table_state(&self, table: &TableId) -> Result<TableState>;

    /// Runs one action to its commit. A [`crate::MaintenanceError::Conflict`] means the
    /// table changed under the action and nothing was committed. The future may be dropped at
    /// shutdown; the action must then leave a valid table.
    async fn run(&self, table: &TableId, action: &Action) -> Result<Outcome>;
}

/// Wall-clock time, for snapshot ages. Timers run on tokio's clock.
pub trait Clock: Send + Sync + 'static {
    /// Milliseconds since the epoch.
    fn now_ms(&self) -> i64;
}

/// The system's clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0)
    }
}
