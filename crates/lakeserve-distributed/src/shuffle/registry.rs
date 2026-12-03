//! Where the readers of an exchange meet its writer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use datafusion::common::{DataFusionError, Result, internal_err};
use lakeserve_mesh::StreamSender;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::ExchangeKey;
use crate::error::fail_stream;

/// How long readers' streams wait for a writer that has not started.
const UNCLAIMED_TIMEOUT: Duration = Duration::from_secs(60);

/// The exchanges this worker writes: a reader's stream waits here for the writer, whichever of the
/// two arrives first.
#[derive(Default)]
pub(crate) struct ExchangeRegistry {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    pending: HashMap<ExchangeKey, Pending>,
    /// Exchanges whose writer failed, with the error that readers attaching later fail with.
    failed: HashMap<ExchangeKey, (Arc<DataFusionError>, Instant)>,
}

/// One exchange's streams, on their way from the readers to the writer.
struct Pending {
    senders: Vec<Option<oneshot::Sender<StreamSender>>>,
    receivers: Option<Vec<oneshot::Receiver<StreamSender>>>,
    created: Instant,
}

impl Pending {
    fn new(partitions: usize) -> Self {
        let (senders, receivers) = (0..partitions)
            .map(|_| {
                let (sender, receiver) = oneshot::channel();
                (Some(sender), receiver)
            })
            .unzip();
        Self {
            senders,
            receivers: Some(receivers),
            created: Instant::now(),
        }
    }

    fn done(&self) -> bool {
        self.receivers.is_none() && self.senders.iter().all(Option::is_none)
    }
}

impl State {
    /// Applies `f` to the exchange's streams, dropping them once every stream is handed over.
    fn pending<T>(
        &mut self,
        key: &ExchangeKey,
        partitions: usize,
        f: impl FnOnce(&mut Pending) -> T,
    ) -> T {
        let entry = self
            .pending
            .entry(key.clone())
            .or_insert_with(|| Pending::new(partitions));
        let result = f(entry);
        if entry.done() {
            self.pending.remove(key);
        }
        result
    }
}

impl ExchangeRegistry {
    fn state(&self) -> MutexGuard<'_, State> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .pending
            .retain(|_, p| p.created.elapsed() < UNCLAIMED_TIMEOUT);
        state
            .failed
            .retain(|_, (_, at)| at.elapsed() < UNCLAIMED_TIMEOUT);
        state
    }

    /// Hands a reader's stream for one partition to the writer. A writer that fails marks its
    /// exchange failed before it takes the streams that arrived, so under the lock each reader
    /// either reaches the writer or gets its error.
    pub(crate) fn attach(
        &self,
        key: ExchangeKey,
        partitions: usize,
        partition: usize,
        stream: StreamSender,
    ) {
        let mut state = self.state();
        if let Some((error, _)) = state.failed.get(&key) {
            let error = Arc::clone(error);
            drop(state);
            tokio::spawn(async move { fail_stream(stream, &error).await });
            return;
        }
        let sender = state.pending(&key, partitions, |pending| {
            pending.senders.get_mut(partition).and_then(Option::take)
        });
        match sender {
            Some(sender) => {
                let _ = sender.send(stream);
            }
            None => log::warn!("unexpected read of partition {partition} of {key:?}"),
        }
    }

    /// Records that the writer of `key` failed, for the readers that attach later.
    pub(crate) fn fail(&self, key: &ExchangeKey, error: &Arc<DataFusionError>) {
        let mut state = self.state();
        state.pending.remove(key);
        state
            .failed
            .insert(key.clone(), (Arc::clone(error), Instant::now()));
    }

    /// The writer's streams, one per partition, which complete as readers attach.
    pub(crate) fn claim(
        &self,
        key: &ExchangeKey,
        partitions: usize,
    ) -> Result<Vec<oneshot::Receiver<StreamSender>>> {
        let claimed = self
            .state()
            .pending(key, partitions, |pending| pending.receivers.take());
        match claimed {
            Some(receivers) if receivers.len() == partitions => Ok(receivers),
            Some(_) => internal_err!("{key:?} has a different partition count"),
            None => internal_err!("{key:?} was claimed twice"),
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn key(exchange: u32) -> ExchangeKey {
        ExchangeKey {
            query: "q".into(),
            attempt: 0,
            exchange,
        }
    }

    #[tokio::test]
    async fn a_writer_claims_its_exchange_once() {
        let exchanges = ExchangeRegistry::default();
        let readers = exchanges.claim(&key(1), 2).unwrap();
        assert_eq!(readers.len(), 2);
        assert!(exchanges.claim(&key(1), 2).is_err());
        // Another exchange of the same query is separate.
        assert_eq!(exchanges.claim(&key(2), 1).unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn failures_expire_for_readers_that_never_come() {
        let exchanges = ExchangeRegistry::default();
        let error = Arc::new(DataFusionError::Execution("failed".into()));
        exchanges.fail(&key(1), &error);
        tokio::time::advance(UNCLAIMED_TIMEOUT / 2).await;
        assert_eq!(exchanges.state().failed.len(), 1);
        tokio::time::advance(UNCLAIMED_TIMEOUT / 2).await;
        assert!(exchanges.state().failed.is_empty());
    }
}
