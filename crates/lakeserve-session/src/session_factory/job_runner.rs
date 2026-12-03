use lakeserve_common_datafusion::session::job::JobRunner;

use crate::error::SessionResult;

/// Creates the job runner a new session executes its plans with.
pub trait SessionJobRunnerFactory: Send + Sync {
    fn create(&self, session_id: String) -> SessionResult<Box<dyn JobRunner>>;
}
