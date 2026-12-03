use std::borrow::Cow;

use lakeserve_common::telemetry::SpanAssociation;
use tokio::sync::oneshot;

use crate::{SystemEvent, SystemStoreQuery, SystemStoreResult};

pub(crate) enum SystemStoreMessage {
    WriteEvent(SystemEvent),
    Read(SystemStoreQuery),
    Flush {
        reply: oneshot::Sender<SystemStoreResult<()>>,
    },
    Shutdown {
        reply: oneshot::Sender<SystemStoreResult<()>>,
    },
}

impl SpanAssociation for SystemStoreMessage {
    fn name(&self) -> Cow<'static, str> {
        match self {
            Self::WriteEvent(_) => "WriteEvent",
            Self::Read(_) => "Read",
            Self::Flush { .. } => "Flush",
            Self::Shutdown { .. } => "Shutdown",
        }
        .into()
    }

    fn properties(&self) -> impl IntoIterator<Item = (Cow<'static, str>, Cow<'static, str>)> {
        []
    }
}
