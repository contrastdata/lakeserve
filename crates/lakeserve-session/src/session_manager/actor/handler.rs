use std::sync::Arc;

use chrono::{DateTime, Utc};
use datafusion::prelude::SessionContext;
use lakeserve_common::actor::{ActorAction, ActorContext};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_storage::remote_checkpoint::RemoteCheckpointRegistry;
use lakeserve_system_store::SystemEvent;
use log::{info, warn};
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::error::{SessionError, SessionResult};
use crate::session_manager::SessionManagerMessage;
use crate::session_manager::actor::SessionManagerActor;

/// The status of a running session in `system.session.sessions`.
const RUNNING: &str = "RUNNING";
/// The status of a session that its client, the idle timeout or a new session closed.
const DELETED: &str = "DELETED";

impl SessionManagerActor {
    pub(super) fn handle_session_created(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        user_id: String,
        created_at: DateTime<Utc>,
        active_at: Option<Instant>,
    ) -> ActorAction {
        // The record of a session waits for room in the mailbox when many are made at once, and the
        // release of one whose client went away meanwhile may overtake it.
        if !self.runs(&session_id) {
            return ActorAction::Continue;
        }
        info!("created session {session_id}");
        self.event_reporter.report(SystemEvent::SessionCreated {
            session_id: session_id.clone(),
            user_id,
            status: RUNNING.to_string(),
            created_at,
        });
        if let Some(active_at) = active_at {
            self.schedule_idle_session_probe(ctx, session_id, active_at);
        }
        ActorAction::Continue
    }

    /// Whether the session is running: no request released it, nor did anything close it.
    fn runs(&self, session_id: &str) -> bool {
        (self.sessions.lock()).is_ok_and(|sessions| sessions.get(session_id).is_some())
    }

    /// Probes the session once it has been idle for the session timeout since `active_at`. A session
    /// has one probe at a time: a probe that finds it active since then schedules the next.
    fn schedule_idle_session_probe(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        active_at: Instant,
    ) {
        let probe = ctx.send_with_delay(
            SessionManagerMessage::ProbeIdleSession {
                session_id: session_id.clone(),
                instant: active_at,
            },
            self.options
                .session_timeout
                .saturating_sub(active_at.elapsed()),
        );
        if let Some(earlier) = self.probes.insert(session_id, probe) {
            earlier.abort();
        }
    }

    pub(super) fn handle_probe_idle_session(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        instant: Instant,
    ) -> ActorAction {
        let sessions = Arc::clone(&self.sessions);
        let forgotten = {
            let Ok(mut sessions) = sessions.lock() else {
                warn!("failed to probe idle session {session_id}: the sessions are poisoned");
                return ActorAction::Continue;
            };
            let Some(context) = sessions.get(&session_id) else {
                return ActorAction::Continue;
            };
            let Ok(tracker) = context.extension::<ActivityTracker>() else {
                return ActorAction::Continue;
            };
            // As in Spark, a session with an operation running does not expire, however long the
            // operation runs; its idle time counts from when its last operation ends. Nor does a
            // session that a connection leases, as a PostgreSQL connection does while it is open.
            if tracker.running_operations() > 0 || tracker.leased() {
                self.schedule_idle_session_probe(ctx, session_id, Instant::now());
                return ActorAction::Continue;
            }
            match tracker.active_at() {
                Ok(active_at) if active_at > instant => {
                    self.schedule_idle_session_probe(ctx, session_id, active_at);
                    return ActorAction::Continue;
                }
                Ok(_) => {
                    let Some((context, forgotten)) = sessions.close(&session_id) else {
                        return ActorAction::Continue;
                    };
                    info!("removing idle session {session_id}");
                    self.delete_session(ctx, session_id.clone(), &context);
                    forgotten
                }
                Err(_) => return ActorAction::Continue,
            }
        };
        self.report_closed(session_id, forgotten);
        ActorAction::Continue
    }

    pub(super) fn handle_session_evicted(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        context: &SessionContext,
        forgotten: Option<String>,
    ) -> ActorAction {
        info!("removing idle session {session_id} to make room for a new session");
        self.delete_session(ctx, session_id.clone(), context);
        self.report_closed(session_id, forgotten);
        ActorAction::Continue
    }

    pub(super) fn handle_session_released(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        context: &SessionContext,
    ) -> ActorAction {
        self.delete_session(ctx, session_id.clone(), context);
        self.event_reporter
            .report(SystemEvent::SessionRemoved { session_id });
        ActorAction::Continue
    }

    pub(super) fn handle_delete_session(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        result: oneshot::Sender<SessionResult<()>>,
    ) -> ActorAction {
        let sessions = Arc::clone(&self.sessions);
        let closed = sessions
            .lock()
            .map_err(SessionError::from)
            .map(|mut sessions| {
                // As in Spark Connect, releasing a session that is not running does nothing: a
                // client releases its session as it stops, also after a restart or a timeout.
                let (context, forgotten) = sessions.close(&session_id)?;
                info!("removing session {session_id}");
                self.delete_session(ctx, session_id.clone(), &context);
                Some(forgotten)
            });
        let output = closed.map(|closed| {
            if let Some(forgotten) = closed {
                self.report_closed(session_id, forgotten);
            }
        });
        let _ = result.send(output);
        ActorAction::Continue
    }

    /// Reports a closed session, and the closed session that the server `forgot` to remember
    /// this one.
    fn report_closed(&self, session_id: String, forgot: Option<String>) {
        self.event_reporter.report(SystemEvent::SessionUpdated {
            session_id,
            status: DELETED.to_string(),
            updated_at: Utc::now(),
        });
        if let Some(session_id) = forgot {
            self.event_reporter
                .report(SystemEvent::SessionRemoved { session_id });
        }
    }

    /// Stops the work of a closed session, and the wait to probe it.
    fn delete_session(
        &mut self,
        ctx: &mut ActorContext<Self>,
        session_id: String,
        context: &SessionContext,
    ) {
        if let Some(probe) = self.probes.remove(&session_id) {
            probe.abort();
        }
        let Ok(service) = context.extension::<JobService>() else {
            warn!("job service not found for session {session_id}");
            return;
        };
        let checkpoint_registry = context.extension::<RemoteCheckpointRegistry>().ok();
        let runtime_env = context.runtime_env();
        ctx.spawn(async move {
            // Stop tasks before deleting the namespace so late attempts cannot recreate objects.
            service.runner().stop().await;
            if let Some(checkpoint_registry) = checkpoint_registry
                && let Err(error) = checkpoint_registry
                    .cleanup_session(runtime_env.as_ref())
                    .await
            {
                warn!("failed to clean checkpoints for session {session_id}: {error}");
            }
        });
    }
}
