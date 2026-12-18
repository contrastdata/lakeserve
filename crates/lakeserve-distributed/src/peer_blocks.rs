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
use std::net::IpAddr;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::FutureExt;
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_mesh::proto::{BlockRead, ErrorMessage, OwnedRange, Peer};
use lakeserve_mesh::{Frame, FrameKind, MeshResult, SendMeter, StreamSender};
use lakeserve_storage::{
    BlockCache, BlockCacheObjectStore, PeerAnswer, PeerDeclined, PeerNotHeld, PeerRead,
    PeerReadError, PeerReads, PeerReply, PeerStatus,
};
use object_store::path::Path;
use prost::Message;
use tokio::runtime::Handle;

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
    /// The connection to an owner the next read goes over, of those kept for reads of blocks.
    next_lane: AtomicUsize,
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

/// A range of an object and its owner, asked, `held_only`, only for what it holds; or, `keep`, a
/// worker that held it, of a range this worker owns and keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Owned {
    range: Range<u64>,
    owner: Arc<str>,
    held_only: bool,
    keep: bool,
}

/// Whom a read of a range is asked of, and how.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Asked {
    owner: Arc<str>,
    /// It declines what it does not hold, rather than fetch it.
    held_only: bool,
    /// This worker owns the range, and keeps what it takes.
    keep: bool,
}

impl Directory {
    /// The owner of `range` of the object of `key`: of the range that holds its start, and the
    /// owner of the range that holds its end too; and how it is asked.
    fn owner(&self, key: &str, range: &Range<u64>) -> Option<Asked> {
        let ranges = self.current.get(key).or_else(|| self.previous.get(key))?;
        let holding = |at: u64| ranges.iter().find(|owned| owned.range.contains(&at));
        let first = holding(range.start)?;
        let last = holding(range.end.checked_sub(1)?)?;
        (first.owner == last.owner).then(|| Asked {
            owner: Arc::clone(&first.owner),
            held_only: first.held_only || last.held_only,
            keep: first.keep || last.keep,
        })
    }

    /// Forgets the workers named as holding the parts of `range` of the object of `key` that this
    /// worker owns: one that declined to serve them holds them no longer, or never kept them.
    fn forget_holders(&mut self, key: &str, range: &Range<u64>) {
        let overlaps =
            |owned: &Owned| owned.range.start < range.end && range.start < owned.range.end;
        for ranges in [self.current.get_mut(key), self.previous.get_mut(key)]
            .into_iter()
            .flatten()
        {
            ranges.retain(|owned| !(owned.keep && overlaps(owned)));
        }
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

/// The scope the block cache knows the objects of the store at `url` by, as `s3://bucket`.
fn store_scope_of(url: &str) -> Option<String> {
    let url = url::Url::parse(url).ok()?;
    Some(store_scope(url.scheme(), url.authority()))
}

impl PeerBlocks {
    pub(crate) fn new(own: String, peers: Arc<Peers>) -> Self {
        Self {
            inner: Arc::new(Inner {
                own,
                peers,
                directory: Mutex::default(),
                next_lane: AtomicUsize::new(0),
            }),
        }
    }

    /// Learns from a task where the `peers` of its query are reached and which of them own the
    /// `ranges` it reads; forgets what it knew of other workers' ranges if the workers changed.
    pub(crate) fn learn(&self, peers: &[Peer], ranges: &[OwnedRange]) {
        if peers.is_empty() {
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
        // The scope of each store, parsed once.
        let mut scopes: HashMap<&str, Option<String>> = HashMap::new();
        for range in ranges {
            if range.owner == self.inner.own || range.start >= range.end {
                continue;
            }
            let scope = scopes
                .entry(range.store.as_str())
                .or_insert_with(|| store_scope_of(&range.store));
            let Some(scope) = scope else {
                continue;
            };
            let key = format!("{scope}/{}", range.location);
            let Some((owner, _)) = directory.addresses.get_key_value(range.owner.as_str()) else {
                continue;
            };
            let owner = Arc::clone(owner);
            directory.insert(
                key,
                Owned {
                    range: range.start..range.end,
                    owner,
                    held_only: range.held_only || range.keep,
                    keep: range.keep,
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

    /// The read of `read` from `owner`, at `address`: its first answer, whether the owner holds
    /// the bytes, then the bytes.
    async fn read_from(
        &self,
        owner: &str,
        address: &str,
        read: PeerRead,
        held_only: bool,
    ) -> Result<PeerAnswer, PeerReadError> {
        let request = BlockRead {
            store: read.scope.to_string(),
            location: read.location.to_string(),
            size: read.size,
            e_tag: read.e_tag,
            start: read.range.start,
            end: read.range.end,
            held_only,
            budget_micros: read
                .budget
                .map_or(0, |budget| (budget.as_micros() as u64).max(1)),
        };
        // Reads take the connections kept to the owner in turn. An owner sends the bytes of the
        // reads on one connection in order, so a burst of reads on one would queue each behind the
        // bytes of all before it and be held to the bandwidth of one connection.
        let lane = self.next_lane.fetch_add(1, Ordering::Relaxed);
        let mux = self.peers.connect_for_blocks(address, lane).await?;
        let mut stream = mux.open();
        mux.send(Frame::new(
            FrameKind::BlockRead,
            stream.id(),
            request.encode_to_vec(),
        ))
        .await?;
        // The reader takes all it asked for: the owner sends it without waiting for credit.
        stream.expect(1 + read.range.end - read.range.start).await?;
        let held = match stream.next().await {
            Some(status) => match status?.first() {
                Some(&HELD) => true,
                Some(&FETCHING) => false,
                Some(&NOT_HELD) => return Err(Box::new(PeerNotHeld)),
                _ => return Err(Box::new(PeerDeclined)),
            },
            None => return Err(format!("worker {owner} answered nothing").into()),
        };
        let bytes = async move {
            // The owner sends its bytes as one message.
            let mut parts = vec![];
            while let Some(message) = stream.next().await {
                parts.push(message?);
            }
            Ok(match parts.len() {
                1 => parts.pop().unwrap_or_default(),
                _ => Bytes::from(parts.concat()),
            })
        };
        Ok(PeerAnswer {
            held,
            bytes: bytes.boxed(),
        })
    }
}

impl PeerReads for PeerBlocks {
    fn read(&self, read: PeerRead) -> Option<PeerReply> {
        self.request(read, false)
    }

    fn read_slice(&self, read: PeerRead) -> Option<PeerReply> {
        self.request(read, true)
    }
}

impl PeerBlocks {
    fn request(&self, read: PeerRead, slice: bool) -> Option<PeerReply> {
        let key = format!("{}/{}", read.scope, read.location);
        let (
            Asked {
                owner,
                held_only,
                keep,
            },
            address,
        ) = {
            let directory = self.inner.directory();
            let asked = if slice {
                // A previous reader opened this file and may still have its
                // footer, even if the footer lies outside the assigned range.
                let ranges = directory
                    .current
                    .get(&key)
                    .or_else(|| directory.previous.get(&key))?;
                let reader = ranges.iter().find(|range| range.keep)?;
                Asked {
                    owner: Arc::clone(&reader.owner),
                    held_only: true,
                    keep: true,
                }
            } else {
                directory.owner(&key, &read.range)?
            };
            if directory
                .backoff
                .get(&asked.owner)
                .is_some_and(|&(until, _)| Instant::now() < until)
            {
                return None;
            }
            let address = Arc::clone(directory.addresses.get(&asked.owner)?);
            (asked, address)
        };
        let inner = Arc::clone(&self.inner);
        let range = read.range.clone();
        Some(PeerReply {
            // A range this worker owns, which another worker held: it is this worker's to cache.
            keep,
            answer: async move {
                let answer = inner.read_from(&owner, &address, read, held_only).await;
                match answer {
                    Ok(PeerAnswer { held, bytes }) => {
                        // A read given up on, as when the store answered first, counts as failed:
                        // an owner slower than the store is not asked for a while.
                        let mut outcome = Outcome {
                            inner,
                            owner,
                            ok: false,
                        };
                        let bytes = async move {
                            let result = bytes.await;
                            outcome.ok = result.is_ok();
                            drop(outcome);
                            result
                        };
                        Ok(PeerAnswer {
                            held,
                            bytes: bytes.boxed(),
                        })
                    }
                    // An owner that declines is asked again: it was busy, not failing. A worker
                    // that only held the range is not: this worker fetches the range itself.
                    Err(e) => {
                        if !e.is::<PeerDeclined>() && !e.is::<PeerNotHeld>() {
                            inner.answered(&owner, false);
                        }
                        if keep && !slice {
                            inner.directory().forget_holders(&key, &range);
                        }
                        Err(e)
                    }
                }
            }
            .boxed(),
        })
    }
}

/// How a read from `owner` went, recorded once the read ends or is given up on.
struct Outcome {
    inner: Arc<Inner>,
    owner: Arc<str>,
    ok: bool,
}

impl Drop for Outcome {
    fn drop(&mut self) {
        self.inner.answered(&self.owner, self.ok);
    }
}

/// The first message of an owner's answer to a read of blocks: that it holds them, fetches them
/// first, or declines the read, which then ends.
const HELD: u8 = 1;
const FETCHING: u8 = 0;
const BUSY: u8 = 2;
const NOT_HELD: u8 = 3;

/// What serves peers' reads of the blocks of ranges this worker owns: its block cache, over the
/// stores of its runtime, on the cache's own runtime, which neither query operators nor the
/// mesh's connections wait on.
#[derive(Clone)]
pub(crate) struct BlockServer {
    cache: Arc<BlockCache>,
    env: Arc<RuntimeEnv>,
    runtime: Handle,
    /// What it sends each reader, by the reader's address.
    links: Arc<Mutex<HashMap<IpAddr, Arc<Link>>>>,
}

/// The share of the rate a link was measured to drain at that admission counts on. Too low a
/// rate declines reads that would have come in time, which the reader then fetches from the store
/// at once; too high a rate admits reads that come late, which cost the reader both its wait and a
/// request to the store, and hold up the reads behind them. Ten percent below the measured rate
/// gave the fewest late reads and requests to the store on a saturated link.
const DRAIN_SHARE: f64 = 0.9;

/// The most links kept before those not in use are forgotten.
const MAX_LINKS: usize = 1024;

/// The bytes a worker sends one reader: those queued on its connections and not yet sent, and
/// those of reads admitted and not yet queued.
#[derive(Debug, Default)]
struct Link {
    meter: Arc<SendMeter>,
    reserved: AtomicU64,
    /// Held while a read is admitted, so that reads admitted at once see each other.
    admitting: Mutex<()>,
}

/// The bytes of an admitted read until they are queued, where the link's meter counts them.
struct Reserved {
    link: Arc<Link>,
    bytes: u64,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.link.reserved.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl Link {
    /// Admits a read of `bytes` that the reader waits `budget` for, unless the bytes it waits
    /// behind, at the rate the link drains them, would hold its bytes past that: a read that would
    /// come late costs the reader both its wait and a request to the store, and holds up the reads
    /// behind it, while one declined at once costs only the request. A read with nothing ahead of
    /// it, or before the link's rate is known, is admitted.
    fn admit(self: &Arc<Self>, bytes: u64, budget: Duration, now: Instant) -> Option<Reserved> {
        let _admitting = lock(&self.admitting);
        let ahead = self.meter.backlog() + self.reserved.load(Ordering::Relaxed);
        if late(ahead, bytes, self.meter.drain_rate(now), budget) {
            return None;
        }
        self.reserved.fetch_add(bytes, Ordering::Relaxed);
        Some(Reserved {
            link: Arc::clone(self),
            bytes,
        })
    }
}

/// Whether `bytes` queued behind `ahead` would be sent past `budget` on a link measured to drain
/// at `rate` bytes a second: never for a read with nothing ahead of it, which declining would not
/// speed up, nor without a budget or a rate.
fn late(ahead: u64, bytes: u64, rate: Option<f64>, budget: Duration) -> bool {
    match rate {
        Some(rate) if ahead > 0 && !budget.is_zero() && rate > 0.0 => {
            (ahead + bytes) as f64 / (rate * DRAIN_SHARE) > budget.as_secs_f64()
        }
        _ => false,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl BlockServer {
    pub(crate) fn new(cache: Arc<BlockCache>, env: Arc<RuntimeEnv>) -> Self {
        let runtime = cache.runtime().clone();
        Self {
            cache,
            env,
            runtime,
            links: Arc::default(),
        }
    }

    /// What this worker sends the reader at `peer`, over all its connections to it.
    fn link(&self, peer: IpAddr) -> Arc<Link> {
        let mut links = lock(&self.links);
        if !links.contains_key(&peer) && links.len() >= MAX_LINKS {
            links.retain(|_, link| Arc::strong_count(link) > 1 || link.meter.backlog() > 0);
        }
        Arc::clone(links.entry(peer).or_default())
    }

    /// Serves `read` on `stream`, without waiting for it, on the cache's serving runtime: its
    /// threads are idle when a read arrives, so the read does not wait for a busy thread of the
    /// cache's own runtime, and one that waits for memory or a lock holds up no router of the mesh.
    pub(crate) fn serve(&self, read: BlockRead, stream: StreamSender) {
        let server = self.clone();
        self.cache
            .serving_runtime()
            .spawn(async move { server.serve_read(read, stream).await });
    }

    /// The cached store whose objects `scope` names, opening it as a scan would.
    fn store(&self, scope: &str) -> Result<Arc<BlockCacheObjectStore>, String> {
        if let Some(store) = self.cache.served_scope(scope) {
            return Ok(store);
        }
        let store = ObjectStoreUrl::parse(scope)
            .and_then(|url| self.env.object_store(url))
            .map_err(|e| e.to_string())?;
        self.cache
            .served(&store)
            .ok_or_else(|| format!("no cache serves the store {scope}"))
    }

    async fn serve_read(&self, read: BlockRead, mut stream: StreamSender) {
        let fail = |message: String| ErrorMessage {
            message,
            ..Default::default()
        };
        let opened = self.store(&read.store).and_then(|store| {
            Path::parse(&read.location)
                .map(|location| (store, location))
                .map_err(|e| e.to_string())
        });
        let (store, location) = match opened {
            Ok(opened) => opened,
            Err(e) => {
                let _ = stream.fail(fail(e)).await;
                return;
            }
        };
        let range = read.start..read.end;
        // The read holds its serving room until its bytes are sent.
        let (status, serving) = store.peer_status(&location, &range);
        let link = self.link(stream.peer().ip());
        stream.meter(&link.meter);
        let mut byte = match (status, &serving) {
            (PeerStatus::Held, Some(_)) => HELD,
            // A read of only what this worker holds, as of a piece steering moved off it or of a
            // range it held before it changed owners: the reader fetches the rest from the store
            // itself, at once, rather than wait for this worker to fetch it first.
            (PeerStatus::Fetching, Some(_)) if read.held_only => NOT_HELD,
            (PeerStatus::Fetching, Some(_)) => FETCHING,
            (PeerStatus::Busy, _) => BUSY,
            // Unable to serve: the reader leaves this worker alone for a while.
            _ => {
                let message = format!("this worker cannot serve blocks of {}", read.location);
                let _ = stream.fail(fail(message)).await;
                return;
            }
        };
        // Bytes it holds go out behind those it sends the reader already.
        let budget = Duration::from_micros(read.budget_micros);
        let reserved = match byte {
            HELD => {
                let admitted = link.admit(range.end - range.start, budget, Instant::now());
                if admitted.is_none() {
                    self.cache.count_refused_late();
                    byte = BUSY;
                }
                admitted
            }
            _ => None,
        };
        // A declined read gives back its serving room at once, and says so ahead of the bytes
        // the reader waits for of other reads: it asks the store at once.
        let declined = byte == BUSY || byte == NOT_HELD;
        let serving = serving.filter(|_| !declined);
        let answer = Bytes::copy_from_slice(&[byte]);
        let answered = match declined {
            true => stream.send_ahead(answer).await,
            false => stream.send(answer).await,
        };
        let sent = match (answered, serving) {
            (Err(e), _) => Err(e),
            (Ok(()), None) => {
                self.cache.count_refused();
                stream.finish().await
            }
            // Bytes it fetches first are read on the cache's runtime, where the store's client
            // runs.
            (Ok(()), Some(serving)) if byte == FETCHING => {
                self.runtime.spawn(async move {
                    let fetched = store
                        .read_for_peer(&location, read.size, read.e_tag.as_deref(), range, &serving)
                        .await;
                    if let Err(e) = send_bytes(fetched, stream).await {
                        log::debug!("cannot send blocks of {} to a peer: {e}", read.location);
                    }
                });
                return;
            }
            (Ok(()), Some(serving)) => {
                let held = store.read_for_peer(
                    &location,
                    read.size,
                    read.e_tag.as_deref(),
                    range,
                    &serving,
                );
                let sent = send_bytes(held.await, stream).await;
                drop(reserved);
                sent
            }
        };
        if let Err(e) = sent {
            log::debug!("cannot send blocks of {} to a peer: {e}", read.location);
        }
    }
}

/// Sends the bytes of a read, or why it failed, and ends the stream.
async fn send_bytes(read: object_store::Result<Bytes>, mut stream: StreamSender) -> MeshResult<()> {
    match read {
        Ok(bytes) => {
            stream.send(bytes).await?;
            stream.finish().await
        }
        Err(e) => {
            let error = ErrorMessage {
                message: e.to_string(),
                ..Default::default()
            };
            stream.fail(error).await
        }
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
            placement: 0,
            held_only: false,
            keep: false,
        }
    }

    fn owner_of(blocks: &PeerBlocks, location: &str, range: Range<u64>) -> Option<String> {
        let key = format!("s3://bucket/{location}");
        blocks
            .inner
            .directory()
            .owner(&key, &range)
            .map(|asked| asked.owner.to_string())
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

    #[test]
    fn a_read_is_late_only_behind_bytes_that_would_hold_it_past_its_budget() {
        let budget = Duration::from_millis(50);
        // 100 MB/s, of which admission counts on 90: 4.5 MB in 50 ms.
        let rate = Some(100e6);
        assert!(!late(2_000_000, 2_000_000, rate, budget));
        assert!(late(3_000_000, 2_000_000, rate, budget));
        // Nothing ahead: declining would not speed it up.
        assert!(!late(0, 8_000_000, rate, budget));
        // No rate measured lately, or no budget given.
        assert!(!late(3_000_000, 2_000_000, None, budget));
        assert!(!late(3_000_000, 2_000_000, rate, Duration::ZERO));
    }

    #[test]
    fn an_admitted_read_counts_ahead_of_the_next_until_its_bytes_are_queued() {
        let link = Arc::new(Link::default());
        let now = Instant::now();
        let budget = Duration::from_millis(50);
        let first = link.admit(1_000, budget, now);
        let second = link.admit(2_000, budget, now);
        assert!(first.is_some() && second.is_some());
        assert_eq!(link.reserved.load(Ordering::Relaxed), 3_000);
        drop((first, second));
        assert_eq!(link.reserved.load(Ordering::Relaxed), 0);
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
            e_tag: Some("e".into()),
            range: 0..50,
            budget: None,
        };
        assert!(blocks.read(read()).is_some());
        blocks.inner.answered(&Arc::from("b"), false);
        assert!(blocks.read(read()).is_none());
        blocks.inner.answered(&Arc::from("b"), true);
        assert!(blocks.read(read()).is_some());
    }
}
