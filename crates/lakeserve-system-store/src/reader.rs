//! Public row-batch reader for system tables.

use tokio::sync::mpsc;

use crate::actor::SystemStoreMessage;
use crate::catalog::{OptionRow, SessionRow};
use crate::engine::SystemStoreQuery;
use crate::handle::SystemStoreHandleInner;
use crate::predicate::ValueFilter;
use crate::{SystemStoreError, SystemStoreResult};

// Keep at most one batch queued behind the batch currently being converted by the service.
const ROW_BATCH_CHANNEL_CAPACITY: usize = 1;

#[derive(Clone, Debug)]
pub struct SystemStoreReader {
    pub(crate) inner: SystemStoreHandleInner,
}

impl SystemStoreReader {
    pub fn read_options(
        &self,
        key: ValueFilter<String>,
        fetch: usize,
        batch_size: usize,
    ) -> SystemStoreResult<mpsc::Receiver<SystemStoreResult<Option<Vec<OptionRow>>>>> {
        self.start(|sender| SystemStoreQuery::Options {
            key,
            fetch,
            batch_size,
            sender,
        })
    }

    pub fn read_sessions(
        &self,
        session_id: ValueFilter<String>,
        fetch: usize,
        batch_size: usize,
    ) -> SystemStoreResult<mpsc::Receiver<SystemStoreResult<Option<Vec<SessionRow>>>>> {
        self.start(|sender| SystemStoreQuery::Sessions {
            session_id,
            fetch,
            batch_size,
            sender,
        })
    }

    fn start<T>(
        &self,
        query: impl FnOnce(mpsc::Sender<SystemStoreResult<Option<Vec<T>>>>) -> SystemStoreQuery,
    ) -> SystemStoreResult<mpsc::Receiver<SystemStoreResult<Option<Vec<T>>>>> {
        let (sender, receiver) = mpsc::channel(ROW_BATCH_CHANNEL_CAPACITY);
        self.inner
            .send(SystemStoreMessage::Read(query(sender)))
            .map_err(|error| {
                SystemStoreError::internal(format!("failed to send system store read: {error}"))
            })?;
        Ok(receiver)
    }
}
