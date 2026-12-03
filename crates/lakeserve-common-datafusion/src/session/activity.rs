use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion_common::internal_datafusion_err;
use tokio::time::Instant;

use crate::extension::SessionExtension;

/// When a Spark session was last active, and how many of its operations are running.
pub struct ActivityTracker {
    activity: Arc<Activity>,
}

struct Activity {
    /// The time when the Spark session is last seen as active.
    active_at: Mutex<Instant>,
    /// The operations of the session that have begun and not yet ended.
    running: AtomicUsize,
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
}
