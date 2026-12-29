mod core;
mod handler;
mod message;
mod options;

use std::collections::HashMap;

use lakeserve_telemetry::events::SystemEventReporter;
pub(crate) use message::SessionManagerMessage;
pub use options::{SessionManagerComponents, SessionManagerOptions};
use tokio::task::AbortHandle;

use crate::session_manager::session::Sessions;

/// Keeps the sessions that requests create: it reports them, removes them once idle, and deletes
/// them on request.
pub struct SessionManagerActor {
    options: SessionManagerOptions,
    sessions: Sessions,
    /// The task that waits to probe each running session, stopped once the session closes.
    probes: HashMap<String, AbortHandle>,
    shutdown_notifier: Option<tokio::sync::oneshot::Sender<()>>,
    event_reporter: SystemEventReporter,
}
