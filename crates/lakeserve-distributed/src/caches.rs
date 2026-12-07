//! Emptying the caches of a coordinator's workers, so that the queries after it run as on a
//! cluster started afresh: each worker empties its own caches and answers with what it removed.

use std::sync::Arc;
use std::time::Duration;

use futures::future::{BoxFuture, join_all};
use lakeserve_mesh::proto::{CachesCleared, ClearCaches};
use lakeserve_mesh::{Frame, FrameKind, StreamSender};
use prost::Message;

use crate::cluster::Cluster;

/// Empties the caches of the process it is given to, waiting up to the duration for the fetches
/// in flight that would fill its block cache again, and tells what it removed.
pub type ClearNodeCaches = Arc<dyn Fn(Duration) -> BoxFuture<'static, CachesCleared> + Send + Sync>;

/// What one worker removed from its caches, or why it did not.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerCachesCleared {
    pub worker: String,
    pub cleared: Result<CachesCleared, String>,
}

impl Cluster {
    /// Asks every live worker to empty its caches, as [`ClearNodeCaches`] does, and waits for
    /// each to answer. The coordinator's own memory of the cluster's queries goes too.
    pub async fn clear_worker_caches(&self, wait: Duration) -> Vec<WorkerCachesCleared> {
        self.key_outcomes().clear();
        let workers = self.workers();
        join_all(workers.iter().map(|worker| async {
            WorkerCachesCleared {
                worker: worker.id.clone(),
                cleared: self.clear_worker(&worker.id, wait).await,
            }
        }))
        .await
    }

    async fn clear_worker(&self, worker: &str, wait: Duration) -> Result<CachesCleared, String> {
        let mux = self
            .worker(worker)
            .ok_or_else(|| "the worker left the cluster".to_string())?;
        let mut answer = mux.open();
        let request = ClearCaches {
            wait_ms: u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        };
        mux.send(Frame::new(
            FrameKind::ClearCaches,
            answer.id(),
            request.encode_to_vec(),
        ))
        .await
        .map_err(|e| e.to_string())?;
        let message = answer
            .next()
            .await
            .ok_or_else(|| "the worker ended its answer without one".to_string())?
            .map_err(|e| e.to_string())?;
        CachesCleared::decode(message).map_err(|e| e.to_string())
    }
}

/// Empties a worker's caches with `clear`, as its coordinator asks in `request`, and answers on
/// `answer` with what it removed; a worker that has nothing to empty them with says so.
pub(crate) async fn clear_caches(
    clear: Option<ClearNodeCaches>,
    request: Result<ClearCaches, String>,
    mut answer: StreamSender,
) {
    let result = match (clear, request) {
        (Some(clear), Ok(request)) => {
            let cleared = clear(Duration::from_millis(request.wait_ms)).await;
            match answer.send(cleared.encode_to_vec().into()).await {
                Ok(()) => answer.finish().await,
                Err(e) => Err(e),
            }
        }
        (None, _) => {
            answer
                .fail(lakeserve_mesh::proto::ErrorMessage {
                    message: "this worker cannot empty its caches".to_string(),
                    ..Default::default()
                })
                .await
        }
        (_, Err(e)) => {
            answer
                .fail(lakeserve_mesh::proto::ErrorMessage {
                    message: format!("cannot read the request to empty the caches: {e}"),
                    ..Default::default()
                })
                .await
        }
    };
    if let Err(e) = result {
        log::debug!("cannot answer the coordinator's request to empty the caches: {e}");
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use datafusion::prelude::SessionContext;
    use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
    use tokio::runtime::Handle;
    use tokio::task::JoinSet;

    use super::*;
    use crate::worker::{WorkerOptions, run_worker};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_worker_empties_its_caches_and_says_what_it_removed() {
        let secret = Secret::new(b"clear-worker-caches");
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
                .await
                .unwrap();
        let mut membership = coordinator.membership();
        // The waits that the worker that empties its caches was given, in milliseconds.
        let waits = Arc::new(AtomicU64::new(0));
        let mut workers = JoinSet::new();
        for id in ["empties", "cannot"] {
            let clear_caches = (id == "empties").then(|| {
                let waits = Arc::clone(&waits);
                Arc::new(move |wait: Duration| {
                    waits.fetch_add(wait.as_millis() as u64, Ordering::Relaxed);
                    Box::pin(async {
                        CachesCleared {
                            block_cache_bytes: 4096,
                            fetches_in_flight: 1,
                            memory_bytes: 512,
                        }
                    }) as BoxFuture<'static, CachesCleared>
                }) as ClearNodeCaches
            });
            let options = WorkerOptions {
                id: id.into(),
                coordinators: vec![address.to_string()],
                secret: secret.clone(),
                mesh_address: "127.0.0.1:0".parse().unwrap(),
                compression: MeshCompression::None,
                connections_per_peer: 1,
                mesh: Handle::current(),
                background: Handle::current(),
                clear_caches,
            };
            workers.spawn(run_worker(SessionContext::new().state(), options));
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            membership.wait_for(|membership| membership.workers.len() == 2),
        )
        .await
        .unwrap()
        .unwrap();
        let cluster = Cluster::new(coordinator);
        let mut cleared = cluster
            .clear_worker_caches(Duration::from_millis(250))
            .await;
        cleared.sort_by(|a, b| a.worker.cmp(&b.worker));
        assert_eq!(
            cleared,
            vec![
                WorkerCachesCleared {
                    worker: "cannot".to_string(),
                    cleared: Err("remote error: this worker cannot empty its caches".to_string()),
                },
                WorkerCachesCleared {
                    worker: "empties".to_string(),
                    cleared: Ok(CachesCleared {
                        block_cache_bytes: 4096,
                        fetches_in_flight: 1,
                        memory_bytes: 512,
                    }),
                },
            ]
        );
        assert_eq!(waits.load(Ordering::Relaxed), 250);
        // The workers serve their coordinator as before.
        assert_eq!(cluster.workers().len(), 2);
        let cleared = cluster.clear_worker_caches(Duration::ZERO).await;
        assert_eq!(cleared.len(), 2);
        assert_eq!(waits.load(Ordering::Relaxed), 250);
        workers.abort_all();
    }
}
