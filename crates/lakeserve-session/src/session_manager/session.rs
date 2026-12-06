use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::prelude::SessionContext;
use indexmap::IndexSet;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_memory::{Area, AreaHeld};
use log::warn;

use crate::error::{SessionError, SessionResult};

/// The sessions of a server, which requests look up and add to themselves.
pub(crate) type Sessions = Arc<Mutex<ServerSessions>>;

/// How many closed sessions a server remembers, as many as Spark Connect's
/// `spark.connect.session.manager.closedSessionsTombstonesSize` keeps by default.
pub(crate) const CLOSED_SESSIONS_KEPT: usize = 1000;

/// How long a session must have been idle, with no operation running, before the server closes
/// it to make room for a new session when `spark.max_sessions` run.
pub(crate) const EVICTABLE_AFTER_IDLE: Duration = Duration::from_secs(60);

/// A session that the server closed to make room for a new one, as the idle timeout closes one.
pub(crate) struct Evicted {
    pub(crate) session_id: String,
    pub(crate) context: SessionContext,
    /// The closed session that the server forgot to remember this one.
    pub(crate) forgotten: Option<String>,
}

/// The running sessions of a server by their IDs, and the IDs of the sessions it closed last,
/// oldest first: a request that names one of those is refused, rather than given a new session
/// under the same ID that would lack what its client set in the closed one.
#[derive(Default)]
pub struct ServerSessions {
    /// Each with what creating it allocated, which counts toward the server's sessions while
    /// the session runs.
    running: HashMap<String, AreaHeld<SessionContext>>,
    closed: IndexSet<String>,
}

impl ServerSessions {
    /// The context of the session, used now, if it is running; the error of a request that names
    /// it if it was closed; `None` if the server does not know it.
    pub(crate) fn use_context(&self, session_id: &str) -> Option<SessionResult<SessionContext>> {
        let Some(context) = self.running.get(session_id) else {
            return self
                .closed
                .contains(session_id)
                .then(|| Err(closed(session_id)));
        };
        if let Err(e) = context
            .extension::<ActivityTracker>()
            .and_then(|tracker| tracker.track_activity())
        {
            warn!("failed to track the activity of session {session_id}: {e}");
        }
        Some(Ok(SessionContext::clone(context)))
    }

    /// The context of the running session `session_id`, not counted as a use.
    pub(crate) fn get(&self, session_id: &str) -> Option<&SessionContext> {
        self.running.get(session_id).map(|context| &**context)
    }

    /// The contexts of the running sessions.
    pub(crate) fn contexts(&self) -> impl Iterator<Item = &SessionContext> {
        self.running.values().map(|context| &**context)
    }

    /// Refuses a new session when `max_sessions` are running and none of them may be evicted.
    pub(crate) fn check_room(&self, max_sessions: usize) -> SessionResult<()> {
        if self.running.len() < max_sessions || self.evictable().is_some() {
            return Ok(());
        }
        Err(full(max_sessions))
    }

    /// Makes room for a new session when `max_sessions` are running, by closing the one that has
    /// been idle the longest, if it has been idle for [`EVICTABLE_AFTER_IDLE`] with no operation
    /// running. The session closed, if any; an error if there is no room to make.
    pub(crate) fn make_room(&mut self, max_sessions: usize) -> SessionResult<Option<Evicted>> {
        if self.running.len() < max_sessions {
            return Ok(None);
        }
        let session_id = self
            .evictable()
            .ok_or_else(|| full(max_sessions))?
            .to_string();
        let (context, forgotten) = self.close(&session_id).ok_or_else(|| {
            SessionError::internal(format!("session {session_id} is not running"))
        })?;
        Ok(Some(Evicted {
            session_id,
            context,
            forgotten,
        }))
    }

    /// The running session that has been idle the longest, if it has been idle for
    /// [`EVICTABLE_AFTER_IDLE`], has no operation running and is not leased.
    fn evictable(&self) -> Option<&str> {
        self.running
            .iter()
            .filter_map(|(session_id, context)| {
                let tracker = context.extension::<ActivityTracker>().ok()?;
                // The count before the time: an operation that ends marks its session active
                // before it stops counting.
                if tracker.running_operations() > 0 || tracker.leased() {
                    return None;
                }
                let active_at = tracker.active_at().ok()?;
                (active_at.elapsed() >= EVICTABLE_AFTER_IDLE)
                    .then_some((active_at, session_id.as_str()))
            })
            .min()
            .map(|(_, session_id)| session_id)
    }

    /// Adds the running session `session_id`, whose creation left `bytes` allocated.
    pub(crate) fn insert(&mut self, session_id: String, context: SessionContext, bytes: usize) {
        self.running
            .insert(session_id, AreaHeld::adopt(context, bytes, Area::Sessions));
    }

    /// Takes the running session `session_id` out and remembers it as closed, forgetting the
    /// oldest closed session beyond [`CLOSED_SESSIONS_KEPT`]. The context of the session and the
    /// ID of the one forgotten, or `None` if the session is not running.
    pub(crate) fn close(&mut self, session_id: &str) -> Option<(SessionContext, Option<String>)> {
        let context = SessionContext::clone(&*self.running.remove(session_id)?);
        if let Ok(tracker) = context.extension::<ActivityTracker>() {
            tracker.mark_closed();
        }
        self.closed.insert(session_id.to_string());
        let forgotten = if self.closed.len() > CLOSED_SESSIONS_KEPT {
            self.closed.shift_remove_index(0)
        } else {
            None
        };
        Some((context, forgotten))
    }
}

/// The error of a request that needs a new session when `max_sessions` run and none may be
/// evicted. Spark Connect clients retry it, as they retry a server at capacity.
fn full(max_sessions: usize) -> SessionError {
    SessionError::Unavailable(format!(
        "every one of the {max_sessions} sessions that the server may run (spark.max_sessions) is \
         running an operation, was used in the last minute, or is held by an open PostgreSQL \
         connection: retry later, or close a session"
    ))
}

/// Spark Connect's error for a request that names a session it closed.
fn closed(session_id: &str) -> SessionError {
    SessionError::invalid(format!(
        "[INVALID_HANDLE.SESSION_CLOSED] The handle {session_id} is invalid. Session was closed."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_server_names_postgresql_connections_among_what_holds_its_sessions() {
        let message = full(2).to_string();
        assert!(message.contains("PostgreSQL connection"), "{message}");
        assert!(message.contains("spark.max_sessions"), "{message}");
    }
}
