//! Room for what ranged reads hold, from before they read until their readers let the bytes go.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

/// How long the room may stay full without any read letting go before waiting reads go ahead,
/// as far as the server has the memory for them. A reader that holds part of the room may wait for
/// more itself; readers that each hold some and wait for more would otherwise wait for good.
const STUCK: Duration = Duration::from_secs(2);

/// How often a read that the server lacks the memory to let ahead of a stuck room looks again,
/// for memory freed or its query cancelled.
const RECHECK: Duration = Duration::from_millis(100);

/// What reads hold of the room, and the readers waiting for some of it.
struct Held {
    bytes: AtomicU64,
    freed: Notify,
    /// When a read last took room or let some go, in milliseconds since `start`.
    moved: AtomicU64,
    /// The bytes of reads that went ahead of a stuck room and have yet to be read, which the
    /// server's count does not hold yet.
    pending: AtomicU64,
    /// When a read waiting for a stuck room was first refused the memory to go ahead of it since
    /// reads last moved, in milliseconds since `start` plus one; 0 while none is.
    blocked: AtomicU64,
    /// The waiting reads that were refused that memory, each counted by its [`Blocked`] until it
    /// returns or is dropped: the last to go clears `blocked`, so that a cancelled read leaves no
    /// room counted as blocked with nothing waiting.
    blocked_waiters: AtomicU64,
    start: Instant,
}

impl Held {
    fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    fn moved(&self) {
        self.moved.store(self.now(), Ordering::Release);
        self.unblocked();
    }

    fn unblocked(&self) {
        if self.blocked.load(Ordering::Relaxed) != 0 {
            self.blocked.store(0, Ordering::Relaxed);
        }
    }
}

/// Room for the bytes of ranged reads, the column chunks of row groups that scans decode above
/// all: a read waits for room while others hold the rest, so that scans that read row groups of
/// 100 MiB or more, many at once, stay within it. A read's buffers are allocated before it reads,
/// faster than the governor can refuse anything else.
pub(crate) struct ReadRoom {
    capacity: AtomicU64,
    held: Arc<Held>,
}

impl ReadRoom {
    pub(crate) fn new(capacity: u64) -> Self {
        Self {
            capacity: AtomicU64::new(capacity),
            held: Arc::new(Held {
                bytes: AtomicU64::new(0),
                freed: Notify::new(),
                moved: AtomicU64::new(0),
                pending: AtomicU64::new(0),
                blocked: AtomicU64::new(0),
                blocked_waiters: AtomicU64::new(0),
                start: Instant::now(),
            }),
        }
    }

    pub(crate) fn set_capacity(&self, capacity: u64) {
        self.capacity.store(capacity, Ordering::Relaxed);
        self.held.freed.notify_waiters();
    }

    /// The bytes that reads may hold at once.
    pub(crate) fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// How long reads waiting for a stuck room have been refused the memory to go ahead of it
    /// while no read moved, read by `probe` without the room.
    pub(crate) fn blocked_probe(&self) -> impl Fn() -> Option<Duration> + Send + Sync + 'static {
        let held = Arc::clone(&self.held);
        move || {
            let since = held.blocked.load(Ordering::Relaxed);
            (since != 0).then(|| Duration::from_millis(held.now().saturating_sub(since - 1)))
        }
    }

    /// The bytes that reads hold.
    pub(crate) fn held(&self) -> u64 {
        self.held.bytes.load(Ordering::Relaxed)
    }

    /// Admits a read of `bytes`: at once if it fits beside what others hold or nothing else is
    /// held, else once others let enough go. If none lets any go for [`STUCK`], waiting reads go
    /// ahead while `memory_for` says the server has the memory for their bytes and for those that
    /// went ahead and have yet to be read ([`HeldRead::read`]): a room that stays full because
    /// its readers' consumers wait for memory, as writers that hold what they wrote do, would
    /// otherwise let reads through past what the server holds, and one at a time a room whose
    /// readers each wait for more would let a few cores' work through. Without that memory the
    /// read waits for room, for memory, or for `cancelled` to say its query was cancelled, which
    /// returns `None`; the room counts as blocked ([`ReadRoom::blocked_probe`]) until a read
    /// moves or no read refused the memory waits any more, for the server to cancel a query that
    /// holds memory, as it does past its hard limit.
    pub(crate) async fn admit(
        &self,
        bytes: u64,
        memory_for: impl Fn(u64) -> bool,
        cancelled: impl Fn() -> bool,
    ) -> Option<HeldRead> {
        let held = &self.held;
        let mut counted = None;
        loop {
            if cancelled() {
                return None;
            }
            let mut freed = pin!(held.freed.notified());
            freed.as_mut().enable();
            let before = held.bytes.load(Ordering::Acquire);
            let capacity = self.capacity.load(Ordering::Relaxed);
            let fits = before == 0 || before.saturating_add(bytes) <= capacity;
            let stuck_at = held
                .moved
                .load(Ordering::Acquire)
                .saturating_add(STUCK.as_millis() as u64);
            let stuck = !fits && held.now() >= stuck_at;
            let pending = held.pending.load(Ordering::Acquire);
            let short = stuck && !memory_for(bytes.saturating_add(pending));
            if short {
                if counted.is_none() {
                    held.blocked_waiters.fetch_add(1, Ordering::AcqRel);
                    counted = Some(Blocked(held));
                }
                let _ = held.blocked.compare_exchange(
                    0,
                    held.now() + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
            if fits || (stuck && !short) {
                // A read that goes ahead of a stuck room leaves it stuck, for the others to follow
                // while the server has the memory.
                if held
                    .bytes
                    .compare_exchange(before, before + bytes, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    continue;
                }
                let pending = match fits {
                    true => {
                        held.moved();
                        0
                    }
                    false => {
                        held.pending.fetch_add(bytes, Ordering::AcqRel);
                        held.unblocked();
                        bytes
                    }
                };
                return Some(HeldRead {
                    bytes,
                    pending,
                    held: Arc::clone(held),
                });
            }
            let wake = match short {
                true => Instant::now() + RECHECK,
                false => held.start + Duration::from_millis(stuck_at),
            };
            let _ = tokio::time::timeout_at(wake, freed).await;
        }
    }
}

/// A waiting read that was refused the memory to go ahead of a stuck room, counted among
/// [`Held::blocked_waiters`] until it returns or is dropped.
struct Blocked<'a>(&'a Held);

impl Drop for Blocked<'_> {
    fn drop(&mut self) {
        if self.0.blocked_waiters.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.unblocked();
        }
    }
}

/// Bytes of the room that a read holds, given back when it is dropped.
pub(crate) struct HeldRead {
    bytes: u64,
    /// The bytes of a read that went ahead of a stuck room until it is read.
    pending: u64,
    held: Arc<Held>,
}

impl HeldRead {
    /// Says the read is done, its bytes held where the server counts them.
    pub(crate) fn read(&mut self) {
        let pending = std::mem::take(&mut self.pending);
        if pending > 0 {
            self.held.pending.fetch_sub(pending, Ordering::AcqRel);
        }
    }

    /// Moves up to `bytes` of what this holds into a hold of their own.
    pub(crate) fn split(&mut self, bytes: u64) -> HeldRead {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        HeldRead {
            bytes,
            pending: 0,
            held: Arc::clone(&self.held),
        }
    }
}

impl Drop for HeldRead {
    fn drop(&mut self) {
        self.read();
        if self.bytes > 0 {
            self.held.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
            self.held.moved();
            self.held.freed.notify_waiters();
        }
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;

    impl ReadRoom {
        /// Admits a read of `bytes` on a server that has the memory for it.
        async fn admit_any(&self, bytes: u64) -> HeldRead {
            self.admit(bytes, |_| true, || false)
                .await
                .expect("not cancelled")
        }
    }

    fn admit(room: &Arc<ReadRoom>, bytes: u64) -> tokio::task::JoinHandle<HeldRead> {
        let room = Arc::clone(room);
        tokio::spawn(async move { room.admit_any(bytes).await })
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_waits_until_others_leave_it_room() {
        let room = Arc::new(ReadRoom::new(100));
        let first = room.admit_any(80).await;
        assert_eq!(room.held(), 80);
        let waiting = admit(&room, 40);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!waiting.is_finished());
        drop(first);
        let second = waiting.await.expect("admitted");
        assert_eq!(room.held(), 40);
        drop(second);
        assert_eq!(room.held(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_larger_than_the_room_goes_ahead_alone() {
        let room = ReadRoom::new(100);
        let large = room.admit_any(300).await;
        assert_eq!(room.held(), 300);
        drop(large);
        assert_eq!(room.held(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn reads_wait_while_others_let_room_go() {
        let room = Arc::new(ReadRoom::new(100));
        let _large = room.admit_any(90).await;
        let waiting = admit(&room, 50);
        // Small reads come and go for longer than the room may stay stuck.
        for _ in 0..4 {
            tokio::time::sleep(STUCK / 2).await;
            drop(room.admit_any(10).await);
        }
        assert!(!waiting.is_finished());
    }

    #[tokio::test(start_paused = true)]
    async fn reads_go_ahead_of_a_stuck_room_as_far_as_the_server_has_memory_for_them() {
        let room = Arc::new(ReadRoom::new(100));
        let _held = room.admit_any(100).await;
        // The server has the memory for 120 bytes beyond the room: of three reads of 50 waiting,
        // two go ahead once the room is stuck, and the third waits.
        let admit_within = |bytes| {
            let room = Arc::clone(&room);
            tokio::spawn(async move { room.admit(bytes, |wanted| wanted <= 120, || false).await })
        };
        let (first, second, third) = (admit_within(50), admit_within(50), admit_within(50));
        tokio::time::sleep(STUCK + Duration::from_millis(10)).await;
        assert_eq!(room.held(), 200);
        assert_eq!(
            [&first, &second, &third]
                .iter()
                .filter(|read| read.is_finished())
                .count(),
            2
        );
        tokio::time::sleep(STUCK * 2).await;
        assert_eq!(room.held(), 200);
        // The third counts as blocked until a read moves.
        let blocked = room.blocked_probe();
        assert!(blocked().is_some_and(|blocked| blocked >= STUCK * 2));
        let mut gone = [first, second, third]
            .into_iter()
            .find(|read| read.is_finished())
            .expect("one went ahead")
            .await
            .expect("admitted")
            .expect("not cancelled");
        gone.read();
        drop(gone);
        assert_eq!(blocked(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stuck_room_lets_no_read_ahead_without_the_memory_for_it() {
        let room = Arc::new(ReadRoom::new(100));
        let held = room.admit_any(100).await;
        let memory = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waiting = {
            let (room, memory, cancelled) = (
                Arc::clone(&room),
                Arc::clone(&memory),
                Arc::clone(&cancelled),
            );
            tokio::spawn(async move {
                room.admit(
                    50,
                    |_| memory.load(Ordering::Relaxed),
                    || cancelled.load(Ordering::Relaxed),
                )
                .await
            })
        };
        tokio::time::sleep(STUCK * 4).await;
        assert!(!waiting.is_finished());
        assert_eq!(room.held(), 100);
        // Once the server has the memory, the read goes ahead of the stuck room.
        memory.store(true, Ordering::Relaxed);
        tokio::time::sleep(RECHECK * 2).await;
        let read = waiting.await.expect("admitted").expect("not cancelled");
        assert_eq!(room.held(), 150);
        drop((read, held));
        // A read waiting for memory gives up once its query is cancelled.
        let _held = room.admit_any(100).await;
        memory.store(false, Ordering::Relaxed);
        let waiting = {
            let (room, cancelled) = (Arc::clone(&room), Arc::clone(&cancelled));
            tokio::spawn(async move {
                room.admit(50, |_| false, || cancelled.load(Ordering::Relaxed))
                    .await
            })
        };
        tokio::time::sleep(STUCK * 2).await;
        cancelled.store(true, Ordering::Relaxed);
        tokio::time::sleep(RECHECK * 2).await;
        assert!(waiting.await.expect("returned").is_none());
        assert_eq!(room.held(), 100);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_stops_waiting_leaves_the_room_unblocked() {
        let room = Arc::new(ReadRoom::new(100));
        let _held = room.admit_any(100).await;
        let blocked = room.blocked_probe();
        // One read is cancelled while it waits for memory, another dropped.
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waiting = {
            let (room, cancelled) = (Arc::clone(&room), Arc::clone(&cancelled));
            tokio::spawn(async move {
                room.admit(50, |_| false, || cancelled.load(Ordering::Relaxed))
                    .await
            })
        };
        let dropped = {
            let room = Arc::clone(&room);
            tokio::spawn(async move { room.admit(50, |_| false, || false).await })
        };
        tokio::time::sleep(STUCK * 2).await;
        assert!(blocked().is_some());
        cancelled.store(true, Ordering::Relaxed);
        tokio::time::sleep(RECHECK * 2).await;
        assert!(waiting.await.expect("returned").is_none());
        // The dropped read still waits, so the room stays blocked.
        assert!(blocked().is_some());
        dropped.abort();
        assert!(dropped.await.is_err_and(|e| e.is_cancelled()));
        assert_eq!(blocked(), None);
        assert_eq!(room.held(), 100);
    }

    #[tokio::test(start_paused = true)]
    async fn parts_of_a_read_give_back_their_room_as_they_go() {
        let room = ReadRoom::new(100);
        let mut read = room.admit_any(90).await;
        let part = read.split(60);
        drop(read);
        assert_eq!(room.held(), 60);
        drop(part);
        assert_eq!(room.held(), 0);
    }
}
