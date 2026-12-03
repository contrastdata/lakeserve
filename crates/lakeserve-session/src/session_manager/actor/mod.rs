mod core;
mod handler;
mod message;
mod options;

use lakeserve_telemetry::events::SystemEventReporter;
pub(crate) use message::SessionManagerMessage;
pub use options::{SessionManagerComponents, SessionManagerOptions};

use crate::session_manager::session::Sessions;

/// Keeps the sessions that requests create: it reports them, removes them once idle, and deletes
/// them on request.
pub struct SessionManagerActor {
    options: SessionManagerOptions,
    sessions: Sessions,
    shutdown_notifier: Option<tokio::sync::oneshot::Sender<()>>,
    event_reporter: SystemEventReporter,
}
