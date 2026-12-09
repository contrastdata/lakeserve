//! Reads of the blocks of data ranges that other workers own from those workers' caches, and the
//! serving of theirs: the cluster's side of [`PeerReads`].
//!
//! Each range of a data file has one owner among the workers (its rendezvous owner, where
//! fanned-out stages read it), whose block cache holds it. A coordinator tells a worker, with each
//! task, the owners of the ranges the task reads that the worker does not own; the worker keeps
//! them in a directory, and its block cache reads the blocks of those ranges that it misses from
//! their owners rather than from object storage. An owner reads them through its own cache,
//! fetching what it does not hold once, so each block is fetched and cached once in the cluster.
//! The directory forgets everything when the workers change, as ranges then change owners.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_mesh::proto::{BlockRead, ErrorMessage, OwnedRange, Peer};
use lakeserve_mesh::{Frame, FrameKind, StreamSender};
use lakeserve_storage::{BlockCache, PeerRead, PeerReadError, PeerReads};
use object_store::path::Path;
use prost::Message;

use crate::peers::Peers;

/// The most ranges the directory keeps: past it, it forgets the older half (two generations, as
/// [`crate::locality::ReadLocality`] keeps its readers).
const GENERATION: usize = 1 << 16;

/// How long a worker is not asked for blocks after a read from it failed, doubling with each
/// failure in a row up to [`MAX_BACKOFF`]: a worker that is gone or overloaded is left alone,
/// and asked again before long.
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Where a worker reads the blocks that other workers own.
pub(crate) struct PeerBlocks {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for PeerBlocks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerBlocks")
            .field("own", &self.inner.own)
            .finish_non_exhaustive()
    }
}

struct Inner {
    /// This worker, which is never asked.
    own: String,
    peers: Arc<Peers>,
    directory: Mutex<Directory>,
}

#[derive(Debug, Default)]
struct Directory {
    /// A digest of the workers the coordinators place ranges over.
    workers: u64,
    /// Where each worker is reached, by id.
    addresses: HashMap<Arc<str>, Arc<str>>,
    /// The owned ranges of each object, by its store's scope and location, as the block cache
    /// keys objects, in two generations.
    current: HashMap<String, Vec<Owned>>,
    previous: HashMap<String, Vec<Owned>>,
    /// The workers not to ask until a time, after their reads failed, with the backoff they are at.
    backoff: HashMap<Arc<str>, (Instant, Duration)>,
}

/// A range of an object and its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Owned {
    range: Range<u64>,
    owner: Arc<str>,
}

impl Directory {
    /// The owner of `range` of the object of `key`: of the range that holds its start, and the
    /// owner of the range that holds its end too.
    fn owner(&self, key: &str, range: &Range<u64>) -> Option<Arc<str>> {
        let ranges = self.current.get(key).or_else(|| self.previous.get(key))?;
        let holding = |at: u64| {
            ranges
                .iter()
                .find(|owned| owned.range.contains(&at))
                .map(|owned| &owned.owner)
        };
        let first = holding(range.start)?;
        let last = holding(range.end.checked_sub(1)?)?;
        (first == last).then(|| Arc::clone(first))
    }

    fn insert(&mut self, key: String, owned: Owned) {
        if !self.current.contains_key(&key) && self.current.len() >= GENERATION {
            self.previous = std::mem::take(&mut self.current);
        }
        let ranges = match self.current.get_mut(&key) {
            Some(ranges) => ranges,
            None => {
                let known = self.previous.remove(&key).unwrap_or_default();
                self.current.entry(key).or_insert(known)
            }
        };
        ranges.retain(|known| {
            known.range.end <= owned.range.start || owned.range.end <= known.range.start
        });
        ranges.push(owned);
    }
}

/// A digest of the workers of `peers`, whatever their order.
fn workers_digest(peers: &[Peer]) -> u64 {
    let mut ids: Vec<&str> = peers.iter().map(|peer| peer.worker_id.as_str()).collect();
    ids.sort_unstable();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    ids.hash(&mut hasher);
    hasher.finish()
}

/// The key the block cache knows an object of the store at `url` under `location` by.
fn object_key(url: &str, location: &str) -> Option<String> {
    let url = url::Url::parse(url).ok()?;
    Some(format!(
        "{}/{location}",
        store_scope(url.scheme(), url.authority())
    ))
}

impl PeerBlocks {
    pub(crate) fn new(own: String, peers: Arc<Peers>) -> Self {
        Self {
            inner: Arc::new(Inner {
                own,
                peers,
                directory: Mutex::default(),
            }),
        }
    }

    /// Learns from a task where the `peers` of its query are reached and which of them own the
    /// `ranges` it reads; forgets what it knew of other workers' ranges if the workers changed.
    pub(crate) fn learn(&self, peers: &[Peer], ranges: &[OwnedRange]) {
        if ranges.is_empty() {
            return;
        }
        let mut directory = self.inner.directory();
        let workers = workers_digest(peers);
        if directory.workers != workers {
            directory.current.clear();
            directory.previous.clear();
            directory.workers = workers;
        }
        for peer in peers {
            if directory
                .addresses
                .get(peer.worker_id.as_str())
                .map(|a| &**a)
                != Some(peer.address.as_str())
            {
                directory.addresses.insert(
                    Arc::from(peer.worker_id.as_str()),
                    Arc::from(peer.address.as_str()),
                );
            }
        }
        for range in ranges {
            if range.owner == self.inner.own || range.start >= range.end {
                continue;
            }
            let Some(key) = object_key(&range.store, &range.location) else {
                continue;
            };
            let Some((owner, _)) = directory.addresses.get_key_value(range.owner.as_str()) else {
                continue;
            };
            let owner = Arc::clone(owner);
            directory.insert(
                key,
                Owned {
                    range: range.start..range.end,
                    owner,
                },
            );
        }
    }
}

impl Inner {
    fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Records how a read from `owner` went: a failure keeps it from being asked for a while.
    fn answered(&self, owner: &Arc<str>, ok: bool) {
        let mut directory = self.directory();
        match ok {
            true => {
                directory.backoff.remove(owner);
            }
            false => {
                let backoff = match directory.backoff.get(owner) {
                    Some(&(_, backoff)) => (backoff * 2).min(MAX_BACKOFF),
                    None => FIRST_BACKOFF,
                };
                directory
                    .backoff
                    .insert(Arc::clone(owner), (Instant::now() + backoff, backoff));
            }
        }
    }

    /// The bytes of `read` from `owner`, at `address`.
    async fn read_from(
        &self,
        owner: &str,
        address: &str,
        read: PeerRead,
    ) -> Result<Bytes, PeerReadError> {
        let request = BlockRead {
            store: read.scope.to_string(),
            location: read.location.to_string(),
            size: read.size,
            e_tag: read.e_tag,
            start: read.range.start,
            end: read.range.end,
        };
        // Reads of the blocks of one range share a connection; those of others spread over the
        // connections kept to the owner.
        let lane = (read.range.start / (64 << 20)) as usize;
        let mux = self.peers.connect(address, lane).await?;
        let mut stream = mux.open();
        mux.send(Frame::new(
            FrameKind::BlockRead,
            stream.id(),
            request.encode_to_vec(),
        ))
        .await?;
        // The owner sends its bytes as one message.
        let mut parts = vec![];
        while let Some(message) = stream.next().await {
            parts.push(message?);
        }
        let bytes = match parts.len() {
            1 => parts.pop().unwrap_or_default(),
            _ => Bytes::from(parts.concat()),
        };
        log::trace!(
            "read {} bytes of {} from worker {owner}",
            bytes.len(),
            read.location
        );
        Ok(bytes)
    }
}

impl PeerReads for PeerBlocks {
    fn read(&self, read: PeerRead) -> Option<BoxFuture<'static, Result<Bytes, PeerReadError>>> {
        let key = format!("{}/{}", read.scope, read.location);
        let (owner, address) = {
            let directory = self.inner.directory();
            let owner = directory.owner(&key, &read.range)?;
            if directory
                .backoff
                .get(&owner)
                .is_some_and(|&(until, _)| Instant::now() < until)
            {
                return None;
            }
            let address = Arc::clone(directory.addresses.get(&owner)?);
            (owner, address)
        };
        let inner = Arc::clone(&self.inner);
        Some(
            async move {
                let result = inner.read_from(&owner, &address, read).await;
                inner.answered(&owner, result.is_ok());
                result
            }
            .boxed(),
        )
    }
}

/// Serves a peer's read of blocks of a range this worker owns, from `cache`, on `stream`.
pub(crate) async fn serve_block_read(
    cache: Arc<BlockCache>,
    read: BlockRead,
    stream: StreamSender,
) {
    let fail = |message: String| ErrorMessage {
        message,
        ..Default::default()
    };
    let store = cache.served_scope(&read.store);
    let result = match store {
        None => Err(fail(format!("no cache serves the store {}", read.store))),
        Some(store) => store
            .read_for_peer(
                &Path::from(read.location.as_str()),
                read.size,
                &read.e_tag,
                read.start..read.end,
            )
            .await
            .map_err(|e| fail(e.to_string())),
    };
    let mut stream = stream;
    let sent = match result {
        Ok(bytes) => match stream.send(bytes).await {
            Ok(()) => stream.finish().await,
            Err(e) => Err(e),
        },
        Err(error) => stream.fail(error).await,
    };
    if let Err(e) = sent {
        log::debug!("cannot send blocks of {} to a peer: {e}", read.location);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(id: &str) -> Peer {
        Peer {
            worker_id: id.into(),
            address: format!("{id}:1"),
        }
    }

    fn owned(location: &str, range: Range<u64>, owner: &str) -> OwnedRange {
        OwnedRange {
            store: "s3://bucket".into(),
            location: location.into(),
            start: range.start,
            end: range.end,
            owner: owner.into(),
        }
    }

    fn owner_of(blocks: &PeerBlocks, location: &str, range: Range<u64>) -> Option<String> {
        let key = format!("s3://bucket/{location}");
        blocks
            .inner
            .directory()
            .owner(&key, &range)
            .map(|owner| owner.to_string())
    }

    fn blocks() -> PeerBlocks {
        let runtime = tokio::runtime::Handle::try_current();
        let peers = Peers::new(
            lakeserve_mesh::Secret::new(&[0; 32]),
            runtime.unwrap_or_else(|_| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .map(|runtime| runtime.handle().clone())
                    .unwrap_or_else(|_| unreachable!())
            }),
        );
        PeerBlocks::new("a".into(), Arc::new(peers))
    }

    #[tokio::test]
    async fn a_read_goes_to_the_owner_of_the_range_it_falls_in() {
        let blocks = blocks();
        let peers = [peer("a"), peer("b"), peer("c")];
        blocks.learn(
            &peers,
            &[
                owned("t/0", 0..100, "b"),
                owned("t/0", 100..200, "c"),
                owned("t/0", 200..300, "a"),
            ],
        );
        assert_eq!(owner_of(&blocks, "t/0", 10..90).as_deref(), Some("b"));
        assert_eq!(owner_of(&blocks, "t/0", 100..200).as_deref(), Some("c"));
        // Across two owners, or of a range this worker owns or nobody named: read from the store.
        assert_eq!(owner_of(&blocks, "t/0", 90..110), None);
        assert_eq!(owner_of(&blocks, "t/0", 210..220), None);
        assert_eq!(owner_of(&blocks, "t/1", 0..10), None);
    }

    #[tokio::test]
    async fn the_directory_forgets_the_owners_when_the_workers_change() {
        let blocks = blocks();
        blocks.learn(&[peer("a"), peer("b")], &[owned("t/0", 0..100, "b")]);
        assert_eq!(owner_of(&blocks, "t/0", 0..10).as_deref(), Some("b"));
        // The same workers in another order: nothing changed.
        blocks.learn(&[peer("b"), peer("a")], &[owned("t/1", 0..100, "b")]);
        assert_eq!(owner_of(&blocks, "t/0", 0..10).as_deref(), Some("b"));
        blocks.learn(
            &[peer("a"), peer("b"), peer("c")],
            &[owned("t/1", 0..100, "c")],
        );
        assert_eq!(owner_of(&blocks, "t/0", 0..10), None);
        assert_eq!(owner_of(&blocks, "t/1", 0..10).as_deref(), Some("c"));
    }

    #[tokio::test]
    async fn a_newer_owner_of_a_range_replaces_the_older() {
        let blocks = blocks();
        let peers = [peer("a"), peer("b"), peer("c")];
        blocks.learn(&peers, &[owned("t/0", 0..100, "b")]);
        blocks.learn(&peers, &[owned("t/0", 0..100, "c")]);
        assert_eq!(owner_of(&blocks, "t/0", 0..100).as_deref(), Some("c"));
        let directory = blocks.inner.directory();
        assert_eq!(
            directory.current.get("s3://bucket/t/0").map(Vec::len),
            Some(1)
        );
    }

    #[tokio::test]
    async fn a_worker_whose_read_failed_is_not_asked_for_a_while() {
        let blocks = blocks();
        blocks.learn(&[peer("a"), peer("b")], &[owned("t/0", 0..100, "b")]);
        let read = || PeerRead {
            scope: Arc::from("s3://bucket"),
            location: Path::from("t/0"),
            size: 100,
            e_tag: "e".into(),
            range: 0..50,
        };
        assert!(blocks.read(read()).is_some());
        blocks.inner.answered(&Arc::from("b"), false);
        assert!(blocks.read(read()).is_none());
        blocks.inner.answered(&Arc::from("b"), true);
        assert!(blocks.read(read()).is_some());
    }
}
