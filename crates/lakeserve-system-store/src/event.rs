//! Durable system events emitted by the server.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SystemEvent {
    OptionCreated {
        key: String,
        value: String,
    },
    OptionUpdated {
        key: String,
        value: String,
    },
    SessionCreated {
        session_id: String,
        user_id: String,
        status: String,
        created_at: DateTime<Utc>,
    },
    SessionUpdated {
        session_id: String,
        status: String,
        updated_at: DateTime<Utc>,
    },
    /// The server forgot the session, which it no longer runs: its row goes.
    SessionRemoved {
        session_id: String,
    },
}

pub(crate) fn is_session_deleted(status: &str) -> bool {
    status == "DELETED"
}
