use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion_common::internal_datafusion_err;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::extension::SessionExtension;

/// When a Spark session was last active, how many of its operations are running, and whether a
/// connection holds it open.
pub struct ActivityTracker {
    activity: Arc<Activity>,
}

struct Activity {
    /// The time when the Spark session is last seen as active.
    active_at: Mutex<Instant>,
    /// The operations of the session that have begun and not yet ended.
    running: AtomicUsize,
    /// The leases on the session that have not been released.
    leases: AtomicUsize,
    /// Whether a later request may need this very session.
    kept: AtomicBool,
    /// Whether the server closed the session.
    closed: AtomicBool,
    /// Wakes the leases waiting for the session to close.
    closing: Notify,
}

impl Activity {
    fn track(&self) -> datafusion_common::Result<Instant> {
        let mut active_at = self
            .active_at
            .lock()
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        *active_at = Instant::now();
        Ok(*active_at)
    }
}

impl Default for ActivityTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl ActivityTracker {
    pub fn new() -> Self {
        Self {
            activity: Arc::new(Activity {
                active_at: Mutex::new(Instant::now()),
                running: AtomicUsize::new(0),
                leases: AtomicUsize::new(0),
                kept: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                closing: Notify::new(),
            }),
        }
    }

    pub fn track_activity(&self) -> datafusion_common::Result<Instant> {
        self.activity.track()
    }

    pub fn active_at(&self) -> datafusion_common::Result<Instant> {
        let active_at = self
            .activity
            .active_at
            .lock()
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        Ok(*active_at)
    }

    /// Counts an operation of the session as running, and the session as active, until the
    /// returned guard is dropped, however the operation ends.
    pub fn begin_operation(&self) -> RunningOperation {
        self.activity.running.fetch_add(1, Ordering::AcqRel);
        let _ = self.activity.track();
        RunningOperation {
            activity: Arc::clone(&self.activity),
        }
    }

    /// How many operations of the session are running.
    pub fn running_operations(&self) -> usize {
        self.activity.running.load(Ordering::Acquire)
    }

    /// Holds the session open for a connection that lives as long as the session, as a
    /// PostgreSQL connection does, until the returned lease is dropped: neither the session's
    /// idle timeout nor a new session closes it meanwhile.
    pub fn lease(&self) -> SessionLease {
        self.activity.leases.fetch_add(1, Ordering::AcqRel);
        let _ = self.activity.track();
        SessionLease {
            activity: Arc::clone(&self.activity),
        }
    }

    /// Whether a lease holds the session open.
    pub fn leased(&self) -> bool {
        self.activity.leases.load(Ordering::Acquire) > 0
    }

    /// Records that a later request may need this very session: one names it, or a statement in
    /// it may change what later statements see, as `SET`, `USE` and `CREATE TEMPORARY VIEW` do.
    pub fn keep(&self) {
        self.activity.kept.store(true, Ordering::Release);
    }

    /// Whether [`Self::keep`] was called. If not, a new session under the same ID would serve a
    /// later request as well.
    pub fn kept(&self) -> bool {
        self.activity.kept.load(Ordering::Acquire)
    }

    /// Records that the server closed the session, which its leases then tell.
    pub fn mark_closed(&self) {
        self.activity.closed.store(true, Ordering::Release);
        self.activity.closing.notify_waiters();
    }
}

/// A session held open for a connection, from [`ActivityTracker::lease`]. The session can still
/// be closed on purpose, as when a client releases it, which [`SessionLease::is_closed`] tells.
#[must_use = "the session is released when the lease is dropped"]
pub struct SessionLease {
    activity: Arc<Activity>,
}

impl SessionLease {
    /// Whether the server closed the session after all.
    pub fn is_closed(&self) -> bool {
        self.activity.closed.load(Ordering::Acquire)
    }

    /// Completes once the server has closed the session, so that a connection waiting for its
    /// client learns of it at once, and ends.
    pub async fn closed(&self) {
        loop {
            let notified = self.activity.closing.notified();
            tokio::pin!(notified);
            // Registered before the flag is read, so that a close in between still wakes it.
            notified.as_mut().enable();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        let _ = self.activity.track();
        self.activity.leases.fetch_sub(1, Ordering::AcqRel);
    }
}

/// An operation of a session that is running, from [`ActivityTracker::begin_operation`]. The
/// session is active when it ends, so that its idle time counts from then.
#[must_use = "the operation ends when the guard is dropped"]
pub struct RunningOperation {
    activity: Arc<Activity>,
}

impl Drop for RunningOperation {
    fn drop(&mut self) {
        let _ = self.activity.track();
        self.activity.running.fetch_sub(1, Ordering::AcqRel);
    }
}

impl SessionExtension for ActivityTracker {
    fn name() -> &'static str {
        "ActivityTracker"
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn an_operation_counts_until_its_guard_is_dropped_and_leaves_the_session_active() {
        let tracker = ActivityTracker::new();
        let first = tracker.begin_operation();
        let second = tracker.begin_operation();
        assert_eq!(tracker.running_operations(), 2);
        std::thread::sleep(Duration::from_millis(5));
        let before = Instant::now();
        drop(first);
        assert_eq!(tracker.running_operations(), 1);
        assert!(tracker.active_at().unwrap() >= before);
        // A guard dropped as a task holding it is aborted ends its operation too.
        let task = tokio::spawn(async move {
            let _second = second;
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        task.abort();
        let _ = task.await;
        assert_eq!(tracker.running_operations(), 0);
    }

    #[test]
    fn a_lease_holds_the_session_until_it_is_dropped_and_tells_that_it_was_closed() {
        let tracker = ActivityTracker::new();
        assert!(!tracker.leased());
        let first = tracker.lease();
        let second = tracker.lease();
        assert!(tracker.leased());
        drop(first);
        assert!(tracker.leased());
        assert!(!second.is_closed());
        tracker.mark_closed();
        assert!(second.is_closed());
        drop(second);
        assert!(!tracker.leased());
        assert_eq!(tracker.running_operations(), 0);
    }

    #[test]
    fn a_lease_waiting_for_its_session_wakes_when_the_session_is_closed() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let tracker = ActivityTracker::new();
            let lease = tracker.lease();
            let waiting = tokio::spawn(async move { lease.closed().await });
            tokio::task::yield_now().await;
            assert!(!waiting.is_finished());
            tracker.mark_closed();
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .unwrap()
                .unwrap();
            // A lease of a session already closed does not wait.
            tracker.lease().closed().await;
        });
    }
}
