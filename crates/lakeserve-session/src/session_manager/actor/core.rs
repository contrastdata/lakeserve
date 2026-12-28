use std::collections::HashMap;

use lakeserve_common::actor::{Actor, ActorAction, ActorContext};
use lakeserve_system_store::SystemEvent;
use lakeserve_telemetry::events::SystemEventReporter;

use crate::session_manager::actor::SessionManagerActor;
use crate::session_manager::session::Sessions;
use crate::session_manager::{SessionManagerMessage, SessionManagerOptions};

impl Actor for SessionManagerActor {
    type Message = SessionManagerMessage;
    type Options = (SessionManagerOptions, SystemEventReporter, Sessions);

    fn name() -> &'static str {
        "SessionManagerActor"
    }

    fn new(options: Self::Options) -> Self {
        let (options, event_reporter, sessions) = options;
        Self {
            options,
            sessions,
            probes: HashMap::new(),
            shutdown_notifier: None,
            event_reporter,
        }
    }

    async fn start(&mut self, _ctx: &mut ActorContext<Self>) {
        for (key, value) in &self.options.options {
            self.event_reporter.report(SystemEvent::OptionCreated {
                key: key.clone(),
                value: value.clone(),
            });
        }
    }

    async fn receive(
        &mut self,
        ctx: &mut ActorContext<Self>,
        message: Self::Message,
    ) -> ActorAction {
        match message {
            SessionManagerMessage::SessionCreated {
                session_id,
                user_id,
                created_at,
                active_at,
            } => self.handle_session_created(ctx, session_id, user_id, created_at, active_at),
            SessionManagerMessage::ProbeIdleSession {
                session_id,
                instant,
            } => self.handle_probe_idle_session(ctx, session_id, instant),
            SessionManagerMessage::SessionEvicted {
                session_id,
                context,
                forgotten,
            } => self.handle_session_evicted(ctx, session_id, &context, forgotten),
            SessionManagerMessage::SessionReleased {
                session_id,
                context,
            } => self.handle_session_released(ctx, session_id, &context),
            SessionManagerMessage::DeleteSession { session_id, result } => {
                self.handle_delete_session(ctx, session_id, result)
            }
            SessionManagerMessage::Shutdown { result } => {
                self.shutdown_notifier = Some(result);
                ActorAction::Stop
            }
        }
    }

    async fn stop(self, ctx: &mut ActorContext<Self>) {
        ctx.children_mut().join().await;
        if let Some(result) = self.shutdown_notifier {
            let _ = result.send(());
        }
    }
}
