//! Warming: the ranges of data files that a commit added, read into the block caches of the
//! workers that own them, so that the first scans after a write read from the caches as later
//! ones do.
//!
//! The coordinator places each file's ranges as planning will, from the row group starts that
//! the commit records, and asks each owner for its ranges. A worker fetches them into its block
//! cache as prefetches, as the cache's queue of writes has room for them, so that none it fetches
//! is dropped, on the background runtime, so that warming yields to queries.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use datafusion::execution::SessionState;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::path::Path;
use lakeserve_common::storage_credentials::is_scoped_scheme;
use lakeserve_common_datafusion::session::job::WrittenFile;
use lakeserve_mesh::proto::{WarmFile, WarmFiles};
use lakeserve_mesh::{Frame, FrameKind, WorkerInfo};
use lakeserve_storage::BlockCache;

use crate::cluster::Cluster;
use crate::locality::RangeRead;
use crate::planner::{RANGE_BYTES, placement_ranges, ranked_workers, run_bounds};

/// The files a frame asks a worker to warm at most, well within the largest frame.
const FILES_PER_FRAME: usize = 10_000;

/// Asks the owners of the ranges of `files` to warm them.
pub(crate) fn warm_written(cluster: &Cluster, files: &[WrittenFile]) {
    let workers = cluster.workers();
    let owned = owned_ranges(&workers, files);
    if owned.is_empty() {
        return;
    }
    // The owners will hold the ranges they warm: placement weighs the next queries with it.
    let mut readers = BTreeMap::<&str, Vec<RangeRead>>::new();
    for (owner, file, index, _) in range_owners(&workers, files) {
        readers
            .entry(owner.id.as_str())
            .or_default()
            .push(RangeRead {
                location: file.location.clone(),
                range: index,
                columns: Arc::new([]),
            });
    }
    for (owner, ranges) in readers {
        cluster.locality().record(owner, &ranges);
    }
    let cluster = cluster.clone();
    tokio::spawn(async move {
        for (worker, files) in owned {
            let Some(mux) = cluster.worker(&worker) else {
                continue;
            };
            for files in files.chunks(FILES_PER_FRAME) {
                let warm = WarmFiles {
                    files: files.to_vec(),
                };
                if let Err(e) = mux.send(Frame::control(FrameKind::WarmFiles, &warm)).await {
                    log::debug!("cannot ask worker {worker} to warm written files: {e}");
                    break;
                }
            }
        }
    });
}

/// Each range of `files` with the worker that owns it: the worker, the file, the range's index in
/// it and its bytes.
fn range_owners<'a>(
    workers: &'a [WorkerInfo],
    files: &'a [WrittenFile],
) -> impl Iterator<Item = (&'a WorkerInfo, &'a WrittenFile, u64, std::ops::Range<u64>)> + 'a {
    let files = if workers.is_empty() { &[][..] } else { files };
    files
        .iter()
        // A store registered for a read with storage credentials of its own is not the workers'.
        .filter(|file| {
            !file
                .store
                .split_once(':')
                .is_some_and(|(scheme, _)| is_scoped_scheme(scheme))
        })
        .flat_map(move |file| {
            // Without its row group starts, a file is placed alike only if it is a single range.
            let bounds = if file.row_groups.is_empty() {
                (file.size <= RANGE_BYTES).then(|| vec![0, file.size])
            } else {
                run_bounds(&file.row_groups, file.size)
            };
            bounds
                .map(|bounds| placement_ranges(&bounds).collect::<Vec<_>>())
                .into_iter()
                .flatten()
                .filter(|(_, range)| !range.is_empty())
                .map(move |(index, range)| {
                    let owner = &workers[ranked_workers(workers, &file.location, index)[0]];
                    (owner, file, index, range)
                })
        })
}

/// The ranges of `files` by the worker that owns them.
fn owned_ranges(workers: &[WorkerInfo], files: &[WrittenFile]) -> BTreeMap<String, Vec<WarmFile>> {
    let mut owned = BTreeMap::<String, Vec<WarmFile>>::new();
    for (owner, file, _, range) in range_owners(workers, files) {
        let warmed = owned.entry(owner.id.clone()).or_default();
        match warmed.last_mut() {
            Some(last) if last.location == file.location => {
                last.bounds.extend([range.start, range.end]);
            }
            _ => warmed.push(WarmFile {
                store: file.store.clone(),
                location: file.location.clone(),
                size: file.size,
                bounds: vec![range.start, range.end],
            }),
        }
    }
    owned
}

/// Fetches the ranges that `warm` names into the block cache of `state`'s stores, as the cache
/// has room for them; a node without a cache has nothing to warm.
pub(crate) async fn warm(state: Arc<SessionState>, warm: WarmFiles) {
    let Some(cache) = state.config().get_extension::<BlockCache>() else {
        return;
    };
    let started = Instant::now();
    let (mut warmed, mut failed) = (0u64, 0usize);
    for file in warm.files {
        let store = match ObjectStoreUrl::parse(&file.store)
            .and_then(|url| state.runtime_env().object_store(url))
        {
            Ok(store) => store,
            Err(e) => {
                log::debug!("cannot warm {}: {e}", file.location);
                failed += 1;
                continue;
            }
        };
        let Some(store) = cache.served(&store) else {
            continue;
        };
        let ranges = file
            .bounds
            .as_chunks::<2>()
            .0
            .iter()
            .map(|bound| bound[0]..bound[1].min(file.size))
            .collect::<Vec<_>>();
        match store
            .warm(&Path::from(file.location.as_str()), &ranges)
            .await
        {
            Ok(()) => {
                warmed += ranges
                    .iter()
                    .map(|range| range.end - range.start)
                    .sum::<u64>()
            }
            Err(e) => {
                log::debug!("cannot warm {}: {e}", file.location);
                failed += 1;
            }
        }
    }
    log::debug!(
        "started warming {warmed} bytes of written files in {:?}, {failed} files failed",
        started.elapsed()
    );
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::test::worker;

    fn written(location: &str, size: u64, row_groups: Vec<u64>) -> WrittenFile {
        WrittenFile {
            store: "s3://bucket".to_string(),
            location: location.to_string(),
            size,
            row_groups,
        }
    }

    #[test]
    fn each_range_goes_to_the_worker_that_planning_places_it_on() {
        let workers: Vec<WorkerInfo> = (0..4).map(|i| worker(&format!("w{i}"), 4)).collect();
        let mib = |n: u64| n << 20;
        let starts: Vec<u64> = (0..8).map(|i| 4 + i * mib(40)).collect();
        let size = 4 + mib(320) + 1000;
        let files = [
            written("t/data/a.parquet", size, starts.clone()),
            written("t/data/small.parquet", 1000, vec![]),
            // A large file without row group starts is not placed.
            written("t/data/unknown.parquet", mib(200), vec![]),
        ];
        let owned = owned_ranges(&workers, &files);
        let mut warmed: Vec<(String, String, u64, u64)> = owned
            .iter()
            .flat_map(|(worker, files)| {
                files.iter().flat_map(move |file| {
                    file.bounds
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(move |b| (worker.clone(), file.location.clone(), b[0], b[1]))
                })
            })
            .collect();
        warmed.sort_by_key(|(_, location, start, _)| (location.clone(), *start));
        let bounds = run_bounds(&starts, size).unwrap();
        let expected: Vec<(String, String, u64, u64)> = placement_ranges(&bounds)
            .map(|(index, range)| {
                let owner = &workers[ranked_workers(&workers, "t/data/a.parquet", index)[0]].id;
                (
                    owner.clone(),
                    "t/data/a.parquet".to_string(),
                    range.start,
                    range.end,
                )
            })
            .chain(std::iter::once((
                workers[ranked_workers(&workers, "t/data/small.parquet", 0)[0]]
                    .id
                    .clone(),
                "t/data/small.parquet".to_string(),
                0,
                1000,
            )))
            .collect();
        assert_eq!(warmed, expected);
        assert!(owned_ranges(&[], &files).is_empty());
    }

    #[tokio::test]
    async fn owners_fetch_their_ranges_of_written_files_into_their_caches() {
        use std::time::Duration;

        use datafusion::object_store::ObjectStoreExt;
        use datafusion::object_store::memory::InMemory;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use lakeserve_mesh::{Coordinator, MeshCompression, Secret};
        use lakeserve_storage::{
            BlockCacheConfig, BlockCacheDiskConfig, CountingObjectStore, ObjectStoreCounters,
        };
        use tokio::runtime::Handle;
        use tokio::task::JoinSet;

        use crate::worker::{WorkerOptions, run_worker};

        let objects = Arc::new(InMemory::new());
        let mut files = vec![];
        for i in 0..24 {
            let location = format!("t/data/{i}.parquet");
            let size = 1000 + i as u64;
            objects
                .put(
                    &Path::from(location.as_str()),
                    vec![7; size as usize].into(),
                )
                .await
                .unwrap();
            files.push(WrittenFile {
                store: "memory://bucket".to_string(),
                location,
                size,
                row_groups: vec![4],
            });
        }
        let secret = Secret::new(b"warm-written-files");
        let (coordinator, address) =
            Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
                .await
                .unwrap();
        let mut membership = coordinator.membership();
        let (mut workers, mut counters, mut dirs) = (JoinSet::new(), vec![], vec![]);
        for id in ["warm-a", "warm-b"] {
            let read = Arc::new(ObjectStoreCounters::default());
            let dir = tempfile::tempdir().unwrap();
            let config = BlockCacheConfig {
                disk: BlockCacheDiskConfig {
                    path: Some(dir.path().display().to_string()),
                    ..Default::default()
                },
                ..Default::default()
            };
            let cache = Arc::new(BlockCache::try_new(&config, None, Handle::current()).unwrap());
            let url = ObjectStoreUrl::parse("memory://bucket").unwrap();
            let counted = Arc::new(CountingObjectStore::new(objects.clone(), Arc::clone(&read)));
            let session = SessionContext::new_with_config(
                SessionConfig::new().with_extension(Arc::clone(&cache)),
            );
            session
                .runtime_env()
                .register_object_store(url.as_ref(), cache.serve(counted, url.as_ref()));
            counters.push((id, read));
            dirs.push(dir);
            let options = WorkerOptions {
                id: id.into(),
                coordinators: vec![address.to_string()],
                secret: secret.clone(),
                mesh_address: "127.0.0.1:0".parse().unwrap(),
                compression: MeshCompression::None,
                connections_per_peer: 1,
                mesh: Handle::current(),
                background: Handle::current(),
            };
            workers.spawn(run_worker(session.state(), options));
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            membership.wait_for(|membership| membership.workers.len() == 2),
        )
        .await
        .unwrap()
        .unwrap();
        let cluster = Cluster::new(coordinator);
        let owned = owned_ranges(&cluster.workers(), &files);
        let expected = |id: &str| -> u64 {
            owned.get(id).map_or(0, |files| {
                files
                    .iter()
                    .flat_map(|file| file.bounds.as_chunks::<2>().0.iter())
                    .map(|bound| bound[1] - bound[0])
                    .sum()
            })
        };
        // Both own some of two dozen files.
        assert!(counters.iter().all(|(id, _)| expected(id) > 0));
        warm_written(&cluster, &files);
        let total: u64 = files.iter().map(|file| file.size).sum();
        tokio::time::timeout(Duration::from_secs(10), async {
            while counters
                .iter()
                .map(|(_, read)| read.snapshot().get_bytes)
                .sum::<u64>()
                < total
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        for (id, read) in &counters {
            assert_eq!(read.snapshot().get_bytes, expected(id), "{id}");
        }
        workers.abort_all();
    }
}
