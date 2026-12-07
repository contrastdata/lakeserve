//! Emptying what a node keeps for its later queries, as a node started with an empty cache
//! directory has nothing: the blocks of its block cache and their files, its decoded metadata,
//! decompressed pages, reusable results and the granules its filters matched nothing in, and the
//! rows its queries observed. A coordinator empties its own and asks its workers to empty theirs
//! for `POST /v1/caches/clear`; a worker empties its own when its coordinator asks.

use std::sync::Arc;
use std::time::Duration;

use datafusion::execution::cache::Cache as _;
use datafusion::execution::cache::condition_cache::ConditionCache;
use datafusion::execution::runtime_env::RuntimeEnv;
use lakeserve_distributed::{ClearNodeCaches, Cluster};
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_mesh::proto::CachesCleared;
use lakeserve_spark_connect::http::{self, ClearCaches, NodeCachesCleared};
use lakeserve_storage::BlockCache;

use crate::metadata::DecodedMetadata;

/// The caches of one node.
#[derive(Clone)]
pub(crate) struct NodeCaches {
    pub block_cache: Arc<BlockCache>,
    pub metadata: DecodedMetadata,
    pub artifacts: Option<Arc<ArtifactCache>>,
    pub conditions: Option<Arc<ConditionCache>>,
}

impl NodeCaches {
    /// Empties the caches, waiting up to `wait` for the block cache's fetches in flight, and
    /// with them those of `runtime`'s file listings and statistics if given; then what they held.
    pub(crate) async fn clear(
        &self,
        wait: Duration,
        runtime: Option<&RuntimeEnv>,
    ) -> CachesCleared {
        // The fetches in flight end first, as what they read may be decoded into the others.
        let blocks = self.block_cache.clear(wait).await;
        let DecodedMetadata {
            iceberg,
            footers,
            history,
            pages,
        } = &self.metadata;
        let mut memory = iceberg.clear();
        memory += footers.memory_used() as u64;
        footers.clear();
        if let Some(history) = history {
            memory += history.memory_used() as u64;
            history.clear();
        }
        if let Some(pages) = pages {
            memory += pages.clear();
        }
        if let Some(artifacts) = &self.artifacts {
            memory += artifacts.clear() as u64;
        }
        if let Some(conditions) = &self.conditions {
            memory += conditions.memory_used() as u64;
            conditions.clear();
        }
        if let Some(runtime) = runtime {
            let caches = &runtime.cache_manager;
            if let Some(listings) = caches.get_list_files_cache() {
                listings.clear();
            }
            if let Some(statistics) = caches.get_file_statistic_cache() {
                statistics.clear();
            }
        }
        CachesCleared {
            block_cache_bytes: blocks.disk_bytes,
            fetches_in_flight: blocks.fetches_in_flight as u64,
            memory_bytes: memory,
        }
    }

    /// What a worker empties its caches with when its coordinator asks, those of `runtime`, its
    /// session's, included.
    pub(crate) fn for_worker(self, runtime: Arc<RuntimeEnv>) -> ClearNodeCaches {
        Arc::new(move |wait| {
            let (caches, runtime) = (self.clone(), Arc::clone(&runtime));
            Box::pin(async move { caches.clear(wait, Some(&runtime)).await })
        })
    }

    /// What a coordinator empties its caches and its workers' with, if it has `cluster`.
    pub(crate) fn for_coordinator(self, cluster: Option<Cluster>) -> ClearCaches {
        Arc::new(move |wait| {
            let (caches, cluster) = (self.clone(), cluster.clone());
            Box::pin(async move {
                let (own, workers) = tokio::join!(caches.clear(wait, None), async {
                    match &cluster {
                        Some(cluster) => cluster.clear_worker_caches(wait).await,
                        None => vec![],
                    }
                });
                std::iter::once(NodeCachesCleared {
                    node: "coordinator".to_string(),
                    cleared: Ok(cleared(own)),
                })
                .chain(workers.into_iter().map(|worker| NodeCachesCleared {
                    node: worker.worker,
                    cleared: worker.cleared.map(cleared),
                }))
                .collect()
            })
        })
    }
}

/// `report` as the HTTP endpoint reports it.
fn cleared(report: CachesCleared) -> http::CachesCleared {
    http::CachesCleared {
        block_cache_bytes: report.block_cache_bytes,
        fetches_in_flight: report.fetches_in_flight,
        memory_bytes: report.memory_bytes,
    }
}
