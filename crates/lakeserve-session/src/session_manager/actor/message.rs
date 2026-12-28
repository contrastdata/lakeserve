use std::borrow::Cow;

use chrono::{DateTime, Utc};
use datafusion::prelude::SessionContext;
use lakeserve_common::telemetry::{SpanAssociation, SpanAttribute};
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::error::SessionResult;

pub enum SessionManagerMessage {
    /// A request created the session, which was last active at `active_at`.
    SessionCreated {
        session_id: String,
        user_id: String,
        created_at: DateTime<Utc>,
        active_at: Option<Instant>,
    },
    ProbeIdleSession {
        session_id: String,
        /// The time when the session was known to be active.
        instant: Instant,
    },
    /// The server closed the session to make room for a new one; the actor finishes closing it
    /// as it closes an idle session.
    SessionEvicted {
        session_id: String,
        context: SessionContext,
        /// The closed session that the server forgot to remember this one.
        forgotten: Option<String>,
    },
    /// The server let go of a session that no later request may need; the actor finishes closing
    /// it. The server does not remember it as closed.
    SessionReleased {
        session_id: String,
        context: SessionContext,
    },
    /// Closes the session, which the server remembers as closed.
    DeleteSession {
        session_id: String,
        result: oneshot::Sender<SessionResult<()>>,
    },
    Shutdown {
        result: oneshot::Sender<()>,
    },
}

impl SpanAssociation for SessionManagerMessage {
    fn name(&self) -> Cow<'static, str> {
        let name = match self {
            SessionManagerMessage::SessionCreated { .. } => "SessionCreated",
            SessionManagerMessage::ProbeIdleSession { .. } => "ProbeIdleSession",
            SessionManagerMessage::SessionEvicted { .. } => "SessionEvicted",
            SessionManagerMessage::SessionReleased { .. } => "SessionReleased",
            SessionManagerMessage::DeleteSession { .. } => "DeleteSession",
            SessionManagerMessage::Shutdown { .. } => "Shutdown",
        };
        name.into()
    }

    fn properties(&self) -> impl IntoIterator<Item = (Cow<'static, str>, Cow<'static, str>)> {
        let mut p: Vec<(&'static str, String)> = vec![];
        match self {
            SessionManagerMessage::SessionCreated { session_id, .. }
            | SessionManagerMessage::SessionEvicted { session_id, .. }
            | SessionManagerMessage::SessionReleased { session_id, .. }
            | SessionManagerMessage::ProbeIdleSession {
                session_id,
                instant: _,
            }
            | SessionManagerMessage::DeleteSession {
                session_id,
                result: _,
            } => {
                p.push((SpanAttribute::SESSION_ID, session_id.to_string()));
            }
            SessionManagerMessage::Shutdown { .. } => {}
        }
        p.into_iter().map(|(k, v)| (k.into(), v.into()))
    }
}
