//! Iceberg's commit retry policy: the `commit.retry.*` table properties and exponential backoff
//! with jitter, as Iceberg's `Tasks` retries a commit.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use datafusion::prelude::SessionConfig;
use rand::{RngExt, rng};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::Instant;

const NUM_RETRIES: &str = "commit.retry.num-retries";
const MIN_WAIT_MS: &str = "commit.retry.min-wait-ms";
const MAX_WAIT_MS: &str = "commit.retry.max-wait-ms";
const TOTAL_TIMEOUT_MS: &str = "commit.retry.total-timeout-ms";

/// How often and how long a commit is retried after a conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitRetryPolicy {
    pub num_retries: u32,
    pub min_wait: Duration,
    pub max_wait: Duration,
    pub total_timeout: Duration,
}

impl Default for CommitRetryPolicy {
    fn default() -> Self {
        Self {
            num_retries: 4,
            min_wait: Duration::from_millis(100),
            max_wait: Duration::from_secs(60),
            total_timeout: Duration::from_secs(30 * 60),
        }
    }
}

impl CommitRetryPolicy {
    /// Reads the policy from table properties, with Iceberg's defaults for absent ones.
    pub fn from_properties(properties: &HashMap<String, String>) -> Result<Self, String> {
        let default = Self::default();
        let millis = |key: &str, default: Duration| -> Result<Duration, String> {
            match properties.get(key) {
                Some(value) => value
                    .trim()
                    .parse::<u64>()
                    .map(Duration::from_millis)
                    .map_err(|e| format!("invalid Iceberg table property {key}={value}: {e}")),
                None => Ok(default),
            }
        };
        let num_retries = match properties.get(NUM_RETRIES) {
            Some(value) => value.trim().parse::<u32>().map_err(|e| {
                format!("invalid Iceberg table property {NUM_RETRIES}={value}: {e}")
            })?,
            None => default.num_retries,
        };
        Ok(Self {
            num_retries,
            min_wait: millis(MIN_WAIT_MS, default.min_wait)?,
            max_wait: millis(MAX_WAIT_MS, default.max_wait)?,
            total_timeout: millis(TOTAL_TIMEOUT_MS, default.total_timeout)?,
        })
    }

    /// Starts counting the attempts of one commit.
    pub fn start(self) -> CommitAttempts {
        CommitAttempts {
            policy: self,
            failed: 0,
            started: Instant::now(),
        }
    }

    /// The wait after the `failed`-th failed attempt, before jitter.
    fn backoff(&self, failed: u32) -> Duration {
        let scale = 2u32
            .checked_pow(failed.saturating_sub(1))
            .unwrap_or(u32::MAX);
        self.min_wait
            .checked_mul(scale)
            .unwrap_or(self.max_wait)
            .min(self.max_wait)
    }
}

/// The attempts of one commit under a [`CommitRetryPolicy`].
#[derive(Debug)]
pub struct CommitAttempts {
    policy: CommitRetryPolicy,
    failed: u32,
    started: Instant,
}

impl CommitAttempts {
    /// Goes by another policy from now on, such as that of the table once it is read.
    pub fn follow(&mut self, policy: CommitRetryPolicy) {
        self.policy = policy;
    }

    /// Records a failed attempt and waits before the next one, or returns false when the policy
    /// allows no further attempt.
    pub async fn retry(&mut self) -> bool {
        self.failed += 1;
        let exhausted = self.failed > self.policy.num_retries
            || (self.failed > 1 && self.started.elapsed() > self.policy.total_timeout);
        if exhausted {
            return false;
        }
        let delay = self.policy.backoff(self.failed);
        let jitter_bound = (delay.as_millis() / 10).max(1) as u64;
        let jitter = Duration::from_millis(rng().random_range(0..jitter_bound));
        tokio::time::sleep(delay + jitter).await;
        true
    }

    /// The number of failed attempts.
    pub fn failed(&self) -> u32 {
        self.failed
    }
}

/// The turns of commit attempts, of which tables share a fixed number.
const COMMIT_TURNS: usize = 64;

/// The turns of a server's commit attempts, which its sessions share on their configurations:
/// the attempts of the server to one table are made one at a time. Attempts that race make all
/// but one of them read and validate again, and an attempt that takes longer than the appends
/// between others, as a rewrite that validates what was committed since it started does, would
/// lose every race.
pub struct CommitTurns {
    turns: Vec<Arc<Mutex<()>>>,
}

impl Default for CommitTurns {
    fn default() -> Self {
        Self {
            turns: (0..COMMIT_TURNS).map(|_| Arc::default()).collect(),
        }
    }
}

impl CommitTurns {
    /// Waits for the turn of a commit attempt to the table at `location`.
    pub async fn turn(&self, location: &str) -> OwnedMutexGuard<()> {
        let mut hasher = DefaultHasher::new();
        location.hash(&mut hasher);
        let turn = usize::try_from(hasher.finish() % self.turns.len() as u64).unwrap_or_default();
        Arc::clone(&self.turns[turn]).lock_owned().await
    }
}

/// Waits for the turn of a commit attempt to the table at `location` among the attempts of the
/// sessions that share the turns of `config`; a session without them takes no turns.
pub async fn commit_turn(config: &SessionConfig, location: &str) -> Option<OwnedMutexGuard<()>> {
    let turns = config.get_extension::<CommitTurns>()?;
    Some(turns.turn(location).await)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn properties_override_the_defaults() {
        assert_eq!(
            CommitRetryPolicy::from_properties(&HashMap::new()).unwrap(),
            CommitRetryPolicy::default()
        );
        let properties = HashMap::from([
            (NUM_RETRIES.to_string(), "2".to_string()),
            (MIN_WAIT_MS.to_string(), "10".to_string()),
            (MAX_WAIT_MS.to_string(), "15".to_string()),
            (TOTAL_TIMEOUT_MS.to_string(), "1000".to_string()),
        ]);
        assert_eq!(
            CommitRetryPolicy::from_properties(&properties).unwrap(),
            CommitRetryPolicy {
                num_retries: 2,
                min_wait: Duration::from_millis(10),
                max_wait: Duration::from_millis(15),
                total_timeout: Duration::from_secs(1),
            }
        );
        let invalid = HashMap::from([(NUM_RETRIES.to_string(), "many".to_string())]);
        assert!(CommitRetryPolicy::from_properties(&invalid).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn retries_back_off_exponentially_with_jitter_up_to_the_limit() {
        let mut attempts = CommitRetryPolicy::default().start();
        for expected in [100u64, 200, 400, 800] {
            let before = Instant::now();
            assert!(attempts.retry().await);
            let waited = before.elapsed();
            assert!(waited >= Duration::from_millis(expected), "{waited:?}");
            assert!(
                waited < Duration::from_millis(expected * 11 / 10),
                "{waited:?}"
            );
        }
        let before = Instant::now();
        assert!(!attempts.retry().await);
        assert_eq!(before.elapsed(), Duration::ZERO);
        assert_eq!(attempts.failed(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn attempts_to_one_table_take_turns() {
        let config = SessionConfig::new().with_extension(Arc::new(CommitTurns::default()));
        let first = commit_turn(&config, "s3://bucket/turns/t").await;
        assert!(first.is_some());
        let second = tokio::spawn(async move {
            let _turn = commit_turn(&config, "s3://bucket/turns/t").await;
            Instant::now()
        });
        tokio::time::sleep(Duration::from_secs(3)).await;
        let released = Instant::now();
        drop(first);
        assert!(second.await.unwrap() >= released);
        assert!(
            commit_turn(&SessionConfig::new(), "s3://bucket/turns/t")
                .await
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waits_are_capped_and_retries_stop_after_the_total_timeout() {
        let policy = CommitRetryPolicy {
            num_retries: 10,
            min_wait: Duration::from_secs(1),
            max_wait: Duration::from_secs(2),
            total_timeout: Duration::from_secs(4),
        };
        let mut attempts = policy.start();
        assert!(attempts.retry().await);
        assert!(attempts.retry().await);
        let before = Instant::now();
        assert!(attempts.retry().await);
        assert!(before.elapsed() < Duration::from_millis(2200));
        assert!(before.elapsed() >= Duration::from_secs(2));
        assert!(!attempts.retry().await);
    }
}
