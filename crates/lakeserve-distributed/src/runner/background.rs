//! Background queries: they run on a runtime of lower OS priority, under a shared hold on a gate
//! that a query running again after it ran out of memory holds alone. A query waits for memory
//! (see [`admission`](super::admission)) before it waits for its hold, so that queries waiting
//! for memory hold none, and a query that runs again alone waits only for those that run.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{FutureExt, StreamExt};
use lakeserve_common_datafusion::error::UnavailableError;
use tokio::runtime::Handle;
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, watch};

/// How long a query that ran out of memory waits to run alone among background queries before it
/// fails with its error.
pub(super) const RERUN_MEMORY_WAIT: Duration = Duration::from_secs(60);

/// How a server runs background queries.
pub struct BackgroundOptions {
    /// A runtime whose threads have a lower OS priority than the others.
    pub runtime: Handle,
    /// Queries whose scans read more bytes than this run in the background.
    pub scan_bytes_threshold: u64,
    /// Background queries that may wait for a shared or exclusive hold to be released.
    pub max_waiting: usize,
}

/// Where background queries run, and the gate they pass.
#[derive(Debug)]
pub(super) struct Background {
    pub(super) runtime: Handle,
    pub(super) scan_bytes_threshold: u64,
    pub(super) gate: BackgroundGate,
    pub(super) fanout_writes: BackgroundGate,
}

impl Background {
    pub(super) fn new(options: BackgroundOptions, max_running: u16) -> Self {
        let BackgroundOptions {
            runtime,
            scan_bytes_threshold,
            max_waiting,
        } = options;
        Self {
            runtime,
            scan_bytes_threshold,
            gate: BackgroundGate::new(max_waiting, max_running),
            fanout_writes: BackgroundGate {
                progress: Some(watch::channel(()).0),
                ..BackgroundGate::new(max_waiting, 1)
            },
        }
    }
}

/// Background queries run under a shared hold on the gate, and a query that ran out of memory
/// runs again under an exclusive one, after the background queries running then.
#[derive(Debug)]
pub(super) struct BackgroundGate {
    lock: Arc<RwLock<()>>,
    progress: Option<watch::Sender<()>>,
    waiting: AtomicUsize,
    max_waiting: usize,
}

impl BackgroundGate {
    pub(super) fn new(max_waiting: usize, max_running: u16) -> Self {
        let lock = if max_running == 0 {
            RwLock::new(())
        } else {
            RwLock::with_max_readers((), u32::from(max_running))
        };
        Self {
            lock: Arc::new(lock),
            progress: None,
            waiting: AtomicUsize::new(0),
            max_waiting,
        }
    }

    /// A shared hold, if one is free now.
    pub(super) fn try_shared(&self) -> Option<OwnedRwLockReadGuard<()>> {
        Arc::clone(&self.lock).try_read_owned().ok()
    }

    pub(super) async fn shared_with_grant<T, F: Future<Output = Option<T>>>(
        &self,
        grant: &mut Option<T>,
        readmit: impl FnOnce() -> F,
    ) -> Result<OwnedRwLockReadGuard<()>> {
        if let Some(hold) = self.try_shared() {
            return Ok(hold);
        }
        drop(grant.take());
        let hold = self.shared().await?;
        let mut readmit = std::pin::pin!(readmit());
        if let Some(ready) = (&mut readmit).now_or_never() {
            *grant = ready;
            return Ok(hold);
        }
        drop(hold);
        *grant = readmit.await;
        self.shared().await
    }

    /// A shared hold, unless too many queries wait for one already or none comes within
    /// [`RERUN_MEMORY_WAIT`]; either way the query fails with an error that clients retry.
    pub(super) async fn shared(&self) -> Result<OwnedRwLockReadGuard<()>> {
        if let Ok(hold) = Arc::clone(&self.lock).try_read_owned() {
            return Ok(hold);
        }
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let waiting = self.waiting.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting(&self.waiting);
        let busy = |reason: &str| {
            DataFusionError::External(Box::new(UnavailableError::new(format!(
                "background capacity busy: {reason}; retry later"
            ))))
        };
        if waiting >= self.max_waiting {
            return Err(busy("the background queue is full"));
        }
        let mut hold = std::pin::pin!(Arc::clone(&self.lock).read_owned());
        let mut progress = self.progress.as_ref().map(watch::Sender::subscribe);
        loop {
            let advanced = async {
                match &mut progress {
                    Some(progress) => {
                        let _ = progress.changed().await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                guard = &mut hold => {
                    if let Some(progress) = &self.progress {
                        progress.send_replace(());
                    }
                    return Ok(guard);
                }
                // The dedicated writer queue can span several writes. Keep this query's position
                // while a predecessor gets its turn within the wait interval.
                () = advanced => {}
                () = tokio::time::sleep(RERUN_MEMORY_WAIT) => {
                    return Err(busy(&format!(
                        "no background execution slot became available within {}s",
                        RERUN_MEMORY_WAIT.as_secs()
                    )));
                }
            }
        }
    }

    /// An exclusive hold, or `None` if none comes within `timeout`.
    pub(super) async fn exclusive(&self, timeout: Duration) -> Option<OwnedRwLockWriteGuard<()>> {
        tokio::time::timeout(timeout, Arc::clone(&self.lock).write_owned())
            .await
            .ok()
    }
}

/// `stream`, polled by a task on `runtime` until it ends or is dropped, which drops `hold` after
/// the stream; a panic of the task ends the stream with an error.
pub(super) fn polled_on<T: Send + 'static>(
    runtime: &Handle,
    stream: SendableRecordBatchStream,
    hold: T,
) -> SendableRecordBatchStream {
    let schema = stream.schema();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let task = runtime.spawn(async move {
        let _hold = hold;
        let mut stream = stream;
        loop {
            tokio::select! {
                () = sender.closed() => break,
                batch = stream.next() => match batch {
                    Some(batch) => {
                        let failed = batch.is_err();
                        if sender.send(batch).await.is_err() || failed {
                            break;
                        }
                    }
                    None => break,
                },
            }
        }
    });
    let batches = futures::stream::poll_fn(move |cx| receiver.poll_recv(cx));
    // The channel also closes when the task panics, which must not read as the stream's end.
    let ended = futures::stream::once(task).filter_map(|joined| {
        futures::future::ready(
            joined
                .err()
                .map(|e| Err(DataFusionError::ExecutionJoin(Box::new(e)))),
        )
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches.chain(ended)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use futures::FutureExt;

    use super::*;

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap()
    }

    #[tokio::test]
    async fn empty_and_cancelled_streams_release_their_holds() {
        let (hold, released) = tokio::sync::oneshot::channel::<()>();
        let empty = Box::pin(RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::empty(),
        ));
        assert!(
            polled_on(&Handle::current(), empty, hold)
                .next()
                .await
                .is_none()
        );
        assert!(released.await.is_err());

        let (hold, released) = tokio::sync::oneshot::channel::<()>();
        let (input_hold, input_released) = tokio::sync::oneshot::channel::<()>();
        let pending = futures::stream::unfold(input_hold, |hold| async move {
            futures::future::pending::<()>().await;
            Some((Ok(batch()), hold))
        });
        let input = Box::pin(RecordBatchStreamAdapter::new(batch().schema(), pending));
        drop(polled_on(&Handle::current(), input, hold));
        tokio::time::timeout(Duration::from_secs(5), async move {
            assert!(released.await.is_err());
            assert!(input_released.await.is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_error_releases_the_background_slot_without_polling_the_failed_input_again() {
        let (hold, released) = tokio::sync::oneshot::channel::<()>();
        let failure = DataFusionError::ResourcesExhausted("first attempt".into());
        let input = futures::stream::iter([Err(failure)]).chain(futures::stream::once(async {
            panic!("polled after an error")
        }));
        let input = Box::pin(RecordBatchStreamAdapter::new(batch().schema(), input));
        let mut stream = polled_on(&Handle::current(), input, hold);
        assert!(matches!(
            stream.next().await,
            Some(Err(DataFusionError::ResourcesExhausted(_)))
        ));
        assert!(released.await.is_err());
        assert!(stream.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn contended_background_waiters_keep_the_slot_they_are_granted() {
        let gate = BackgroundGate::new(2, 1);
        let first = gate.shared().await.unwrap();
        let (mut a, mut b) = (Some(()), Some(()));
        let mut second = Box::pin(gate.shared_with_grant(&mut a, || std::future::ready(Some(()))));
        let mut third = Box::pin(gate.shared_with_grant(&mut b, || std::future::ready(Some(()))));
        assert!((&mut second).now_or_never().is_none());
        assert!((&mut third).now_or_never().is_none());
        drop(first);
        let held = second.now_or_never().unwrap().unwrap();
        assert!((&mut third).now_or_never().is_none());
        drop(held);
        assert!(third.now_or_never().unwrap().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn readmission_waits_for_memory_without_blocking_an_exclusive_rerun() {
        let gate = BackgroundGate::new(2, 1);
        let first = gate.shared().await.unwrap();
        let admit = tokio::sync::Notify::new();
        let mut grant = Some(());
        let mut next = Box::pin(gate.shared_with_grant(&mut grant, || async {
            admit.notified().await;
            Some(())
        }));
        assert!((&mut next).now_or_never().is_none());
        drop(first);
        assert!((&mut next).now_or_never().is_none());
        let exclusive = gate.exclusive(Duration::ZERO).await.unwrap();
        admit.notify_one();
        assert!((&mut next).now_or_never().is_none());
        let mut later = Box::pin(gate.shared());
        assert!((&mut later).now_or_never().is_none());
        drop(exclusive);
        assert!(next.now_or_never().unwrap().is_ok());
        assert_eq!(grant, Some(()));
    }

    #[tokio::test(start_paused = true)]
    async fn releasing_a_background_slot_wakes_the_next_reader() {
        let gate = BackgroundGate::new(1, 2);
        let first = gate.shared().await.unwrap();
        let second = gate.shared().await.unwrap();
        let mut third = Box::pin(gate.shared());
        assert!((&mut third).now_or_never().is_none());
        assert!(UnavailableError::caused(&gate.shared().await.unwrap_err()));
        drop(first);
        let third = third.await.unwrap();
        assert!(gate.exclusive(Duration::ZERO).await.is_none());
        drop((second, third));
        assert!(gate.exclusive(Duration::ZERO).await.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_fanout_writer_keeps_its_place_while_the_queue_advances() {
        let gate = BackgroundGate {
            progress: Some(watch::channel(()).0),
            ..BackgroundGate::new(2, 1)
        };
        let first = gate.shared().await.unwrap();
        let mut second = Box::pin(gate.shared());
        let mut third = Box::pin(gate.shared());
        assert!((&mut second).now_or_never().is_none());
        assert!((&mut third).now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(40)).await;
        drop(first);
        let second = second.await.unwrap();
        assert!((&mut third).now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(40)).await;
        assert!((&mut third).now_or_never().is_none());
        drop(second);
        assert!(third.await.is_ok());
        let held = gate.shared().await.unwrap();
        assert!(UnavailableError::caused(&gate.shared().await.unwrap_err()));
        drop(held);
    }

    #[tokio::test(start_paused = true)]
    async fn shared_waiters_fail_after_the_deadline_while_the_exclusive_hold_lasts() {
        let gate = BackgroundGate::new(4, 0);
        let exclusive = gate.exclusive(Duration::ZERO).await.unwrap();
        let started = tokio::time::Instant::now();
        let waiters = futures::future::join_all((0..3).map(|_| gate.shared())).await;
        assert!(started.elapsed() >= RERUN_MEMORY_WAIT);
        assert!(started.elapsed() < RERUN_MEMORY_WAIT + Duration::from_secs(1));
        for waiter in waiters {
            let error = waiter.unwrap_err();
            assert!(UnavailableError::caused(&error), "{error}");
            assert!(
                error.to_string().contains("background capacity busy"),
                "{error}"
            );
        }
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);

        drop(exclusive);
        assert!(gate.shared().now_or_never().unwrap().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_shared_waiter_leaves_no_state_behind() {
        let gate = BackgroundGate::new(1, 0);
        let exclusive = gate.exclusive(Duration::ZERO).await.unwrap();
        let references = Arc::strong_count(&gate.lock);
        let mut waiter = Box::pin(gate.shared());
        assert!((&mut waiter).now_or_never().is_none());
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 1);
        drop(waiter);
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&gate.lock), references);

        // The one waiting place is free again, and the lock holds no permit of the dropped waiter.
        let mut second = Box::pin(gate.shared());
        assert!((&mut second).now_or_never().is_none());
        drop(exclusive);
        drop(second.await.unwrap());
        assert!(gate.exclusive(Duration::ZERO).await.is_some());
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&gate.lock), 1);
    }

    #[tokio::test]
    async fn a_stream_that_panics_ends_with_an_error() {
        let panics = futures::stream::iter([Ok(batch())]).chain(futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<RecordBatch>>> { panic!("writer failed") },
        ));
        let stream = Box::pin(RecordBatchStreamAdapter::new(batch().schema(), panics));
        let out: Vec<_> = polled_on(&Handle::current(), stream, ()).collect().await;
        assert_eq!(out.len(), 2);
        assert!(out[0].is_ok());
        assert!(matches!(out[1], Err(DataFusionError::ExecutionJoin(_))));

        let stream = Box::pin(RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::iter([Ok(batch())]),
        ));
        let out: Vec<_> = polled_on(&Handle::current(), stream, ()).collect().await;
        assert_eq!(out.len(), 1);
        assert!(out[0].is_ok());
    }
}
