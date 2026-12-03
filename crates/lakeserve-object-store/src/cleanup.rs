//! Cleanups of what failed writes leave in object stores: deletes of their files and aborts of
//! their uploads, which pass again a while later for requests that were still in flight. They
//! outlive the queries and sessions whose drops start them, so they are the process's: a server
//! that stops hurries them and waits for them, with [`Cleanups::finish`].

use std::future::Future;
use std::sync::LazyLock;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Once the process stops, how long after its write stopped a cleanup's last pass waits for
/// requests that were in flight then: a part or file that lands later stays.
pub const SETTLE: Duration = Duration::from_secs(2);

/// How long the process waits for no cleanup to run before it takes the cleanups to be done:
/// writes dropped as the server stops start theirs a little later.
const QUIET: Duration = Duration::from_millis(300);

static PROCESS: LazyLock<Cleanups> = LazyLock::new(Cleanups::new);

/// The process's cleanups.
pub fn process() -> &'static Cleanups {
    &PROCESS
}

/// Cleanups that run in the background, which a stopping process hurries and waits for.
#[derive(Debug, Default)]
pub struct Cleanups {
    tasks: TaskTracker,
    stopping: CancellationToken,
}

impl Cleanups {
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs `cleanup` on the current runtime; returns `false`, dropping it, outside a runtime.
    pub fn spawn(&self, cleanup: impl Future<Output = ()> + Send + 'static) -> bool {
        match Handle::try_current() {
            Ok(runtime) => {
                self.spawn_on(&runtime, cleanup);
                true
            }
            Err(_) => false,
        }
    }

    /// Runs `cleanup` on `runtime`.
    pub fn spawn_on(&self, runtime: &Handle, cleanup: impl Future<Output = ()> + Send + 'static) {
        drop(self.tasks.spawn_on(cleanup, runtime));
    }

    /// Waits `delay` before a cleanup passes again. Once the process stops, it waits only until
    /// [`SETTLE`] after `stopped`, when the cleanup's write stopped, or not at all if that passed.
    /// Returns whether the process stops: the pass that follows is then the last.
    pub async fn pause(&self, stopped: Instant, delay: Duration) -> bool {
        let until = Instant::now() + delay;
        tokio::select! {
            () = tokio::time::sleep_until(until) => self.stopping.is_cancelled(),
            () = self.stopping.cancelled() => {
                tokio::time::sleep_until((stopped + SETTLE).min(until)).await;
                true
            }
        }
    }

    /// The cleanups that have not ended.
    pub fn pending(&self) -> usize {
        self.tasks.len()
    }

    /// Hurries the cleanups, as the process stops, and waits for them for at most `within`, until
    /// none has run for a moment. Returns how many are left.
    pub async fn finish(&self, within: Duration) -> usize {
        let deadline = Instant::now() + within;
        self.stopping.cancel();
        self.tasks.close();
        loop {
            if tokio::time::timeout_at(deadline, self.tasks.wait())
                .await
                .is_err()
            {
                break;
            }
            tokio::time::sleep_until((Instant::now() + QUIET).min(deadline)).await;
            if self.tasks.is_empty() || Instant::now() >= deadline {
                break;
            }
        }
        self.tasks.len()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A cleanup that passes at once and again after `delays`, counting its passes.
    async fn passes(cleanups: Arc<Cleanups>, delays: Vec<Duration>, count: Arc<AtomicUsize>) {
        let stopped = Instant::now();
        count.fetch_add(1, Ordering::SeqCst);
        for delay in delays {
            let last = cleanups.pause(stopped, delay).await;
            count.fetch_add(1, Ordering::SeqCst);
            if last {
                break;
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_cleanup_passes_again_after_its_delays() {
        let cleanups = Arc::new(Cleanups::new());
        let count = Arc::new(AtomicUsize::new(0));
        let delays = vec![Duration::from_secs(5), Duration::from_secs(60)];
        let started = Instant::now();
        assert!(cleanups.spawn(passes(Arc::clone(&cleanups), delays, Arc::clone(&count))));
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(count.load(Ordering::SeqCst), 3);
        assert_eq!(cleanups.pending(), 0);
        assert!(started.elapsed() >= Duration::from_secs(65));
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopping_process_waits_for_one_last_pass_once_requests_settled() {
        let cleanups = Arc::new(Cleanups::new());
        let count = Arc::new(AtomicUsize::new(0));
        let delays = vec![Duration::from_secs(5), Duration::from_secs(60)];
        let started = Instant::now();
        cleanups.spawn(passes(Arc::clone(&cleanups), delays, Arc::clone(&count)));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(cleanups.finish(Duration::from_secs(30)).await, 0);
        // The first pass, then one more once requests in flight settled, well before 5 s.
        assert_eq!(count.load(Ordering::SeqCst), 2);
        let waited = started.elapsed();
        assert!(
            waited >= SETTLE && waited < SETTLE + Duration::from_secs(1),
            "{waited:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_cleanup_whose_requests_settled_long_ago_passes_at_once() {
        let cleanups = Arc::new(Cleanups::new());
        let count = Arc::new(AtomicUsize::new(0));
        let delays = vec![Duration::from_secs(5), Duration::from_secs(60)];
        cleanups.spawn(passes(Arc::clone(&cleanups), delays, Arc::clone(&count)));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        let stopping = Instant::now();
        assert_eq!(cleanups.finish(Duration::from_secs(30)).await, 0);
        assert_eq!(count.load(Ordering::SeqCst), 3);
        assert!(
            stopping.elapsed() < Duration::from_secs(1),
            "{:?}",
            stopping.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopping_process_waits_for_cleanups_started_as_it_stops() {
        let cleanups = Arc::new(Cleanups::new());
        let count = Arc::new(AtomicUsize::new(0));
        let late = {
            let (cleanups, count) = (Arc::clone(&cleanups), Arc::clone(&count));
            async move {
                // As a write dropped while the server stops its queries.
                tokio::time::sleep(Duration::from_millis(100)).await;
                let delays = vec![Duration::from_secs(5)];
                cleanups.spawn(passes(Arc::clone(&cleanups), delays, count));
            }
        };
        let (left, ()) = tokio::join!(cleanups.finish(Duration::from_secs(30)), late);
        assert_eq!(left, 0);
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopping_process_waits_no_longer_than_it_may() {
        let cleanups = Arc::new(Cleanups::new());
        cleanups.spawn(std::future::pending());
        let stopping = Instant::now();
        assert_eq!(cleanups.finish(Duration::from_secs(3)).await, 1);
        assert_eq!(stopping.elapsed(), Duration::from_secs(3));
    }

    #[test]
    fn a_cleanup_outside_a_runtime_does_not_run() {
        let cleanups = Cleanups::new();
        assert!(!cleanups.spawn(async {}));
        assert_eq!(cleanups.pending(), 0);
    }
}
