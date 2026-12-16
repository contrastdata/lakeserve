use std::collections::{HashMap, VecDeque};

use tokio::sync::watch;
use tokio::time::advance;

use super::*;

const REVALIDATE: Duration = Duration::from_secs(10);
const MAX_STALENESS: Duration = Duration::from_secs(60);

fn options() -> TableStateOptions {
    TableStateOptions {
        revalidate_after: REVALIDATE,
        max_staleness: MAX_STALENESS,
        request_timeout: Duration::from_secs(5),
        max_tables: 16,
    }
}

fn key() -> TableKey {
    TableKey {
        namespace: "db".to_string(),
        table: "t".to_string(),
        data_access: None,
    }
}

/// A version of a table as a fake catalog answers it.
#[derive(Debug, Clone)]
struct Version {
    uuid: &'static str,
    location: String,
    /// The metadata files of the versions before it.
    log: Vec<String>,
    last_sequence_number: Option<i64>,
    last_updated_ms: Option<i64>,
    snapshots: Vec<i64>,
    /// What else the catalog sent with it, as a REST catalog sends configuration.
    config: Option<HashMap<String, String>>,
}

impl TableVersion for Version {
    fn same_table(&self, other: &Self) -> bool {
        self.uuid == other.uuid
    }

    fn metadata_location(&self) -> Option<&str> {
        Some(&self.location)
    }

    fn follows(&self, location: &str) -> bool {
        self.log.iter().any(|file| file == location)
    }

    fn sequence(&self) -> (Option<i64>, Option<i64>) {
        (self.last_sequence_number, self.last_updated_ms)
    }

    fn contains_snapshot(&self, id: i64) -> bool {
        self.snapshots.contains(&id)
    }
}

type States = TableStates<Version>;

fn result(last_updated_ms: i64, location: &str) -> Version {
    Version {
        uuid: "12345678-1234-1234-1234-123456789012",
        location: location.to_string(),
        log: Vec::new(),
        last_sequence_number: None,
        last_updated_ms: Some(last_updated_ms),
        snapshots: Vec::new(),
        config: None,
    }
}

fn location(result: &Version) -> String {
    result.location.clone()
}

/// Holds a commit that made `location` as fresh state, as a REST catalog does: it keeps what
/// else the held state carries, and holds nothing without held state.
fn commit(states: &States, last_updated_ms: i64, location: &str, etag: Option<String>) {
    states.committed(&key(), etag, |previous| {
        Some(Version {
            config: previous?.config.clone(),
            ..result(last_updated_ms, location)
        })
    });
}

type Outcome = Result<Fetched<Version>, FetchError>;

/// A fake catalog that answers with scripted outcomes and records each request's ETag.
#[derive(Clone)]
struct Catalog {
    script: Arc<Mutex<VecDeque<Outcome>>>,
    requests: Arc<watch::Sender<usize>>,
    etags: Arc<Mutex<Vec<Option<String>>>>,
}

impl Catalog {
    fn new() -> Self {
        Self {
            script: Arc::default(),
            requests: Arc::new(watch::Sender::new(0)),
            etags: Arc::default(),
        }
    }

    fn push(&self, outcome: Outcome) {
        self.script.lock().unwrap().push_back(outcome);
    }

    fn requests(&self) -> usize {
        *self.requests.borrow()
    }

    /// Waits until the catalog has received `count` requests.
    async fn received(&self, count: usize) {
        self.requests
            .subscribe()
            .wait_for(|requests| *requests >= count)
            .await
            .unwrap();
    }

    fn fetch(
        &self,
    ) -> impl Fn(Option<String>) -> std::future::Ready<Outcome> + Send + Sync + 'static {
        let this = self.clone();
        move |etag| {
            this.etags.lock().unwrap().push(etag);
            let outcome = this.script.lock().unwrap().pop_front().unwrap_or_else(|| {
                Err(FetchError::Unavailable(CatalogError::External(
                    "down".to_string(),
                )))
            });
            this.requests.send_modify(|requests| *requests += 1);
            std::future::ready(outcome)
        }
    }
}

fn loaded(last_updated_ms: i64, location: &str, etag: Option<&str>) -> Outcome {
    Ok(Fetched::Loaded {
        result: result(last_updated_ms, location),
        etag: etag.map(ToOwned::to_owned),
    })
}

fn snapshot_result(id: i64, location: &str) -> Outcome {
    let mut result = result(id, location);
    result.snapshots = vec![id];
    Ok(Fetched::Loaded {
        result,
        etag: Some(location.to_owned()),
    })
}

#[tokio::test(start_paused = true)]
async fn a_background_revalidation_reports_a_changed_version_of_a_table_still_held() {
    let changes = Arc::new(Mutex::new(Vec::new()));
    let states = {
        let changes = Arc::clone(&changes);
        States::new(options()).with_on_change(move |previous, next| {
            changes
                .lock()
                .unwrap()
                .push((location(previous), location(next)));
        })
    };
    let catalog = Catalog::new();
    catalog.push(snapshot_result(1, "v1"));
    states.get(key(), catalog.fetch()).await.unwrap();
    for response in [
        Ok(Fetched::NotModified),
        snapshot_result(3, "v3"),
        snapshot_result(2, "v2"),
    ] {
        advance(REVALIDATE).await;
        catalog.push(response);
        states.get(key(), catalog.fetch()).await.unwrap();
        let entry = states.entries.get(&key()).unwrap();
        drop(entry.refresh.lock().await);
    }
    // Only the newer version was a change: the 304 kept the version, the older one was refused.
    assert_eq!(*changes.lock().unwrap(), [("v1".into(), "v3".into())]);
    // Nor is a change reported for a table dropped while its revalidation was out.
    advance(MAX_STALENESS).await;
    catalog.push(snapshot_result(4, "v4"));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(REVALIDATE).await;
    catalog.push(snapshot_result(5, "v5"));
    states.get(key(), catalog.fetch()).await.unwrap();
    let entry = states.entries.get(&key()).unwrap();
    states.invalidate(&key());
    drop(entry.refresh.lock().await);
    assert_eq!(changes.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_complete_commit_is_held_without_held_state() {
    let states = States::new(options());
    // A commit that needs held state, without it, leaves no entry to take a held table's place.
    commit(&states, 1, "v1", None);
    assert!(!states.entries.contains_key(&key()));
    // As a catalog whose commit makes the whole state, as Glue's does.
    states.committed(&key(), None, |_| Some(result(1, "v1")));
    assert_eq!(location(&states.fresh(&key(), None).unwrap()), "v1");
    // And it never takes the held state back.
    states.committed(&key(), None, |_| Some(result(0, "v0")));
    assert_eq!(location(&states.fresh(&key(), None).unwrap()), "v1");
}

#[tokio::test(start_paused = true)]
async fn snapshot_miss_joins_background_refresh() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(snapshot_result(1, "v1"));
    states.get(key(), catalog.fetch()).await.unwrap();
    assert!(states.fresh(&key(), Some(1)).is_some());
    assert!(states.fresh(&key(), Some(2)).is_none());
    advance(REVALIDATE).await;
    assert!(states.fresh(&key(), Some(1)).is_none());
    catalog.push(snapshot_result(2, "v2"));
    // The cached ID returns before the background task has run.
    let first = states
        .get_for_snapshot(key(), Some(1), catalog.fetch())
        .await
        .unwrap();
    assert_eq!(location(&first), "v1");
    let second = states
        .get_for_snapshot(key(), Some(2), catalog.fetch())
        .await
        .unwrap();
    assert_eq!(location(&second), "v2");
    assert_eq!(
        *catalog.etags.lock().unwrap(),
        vec![None, Some("v1".into())]
    );
}

#[tokio::test(start_paused = true)]
async fn concurrent_snapshot_misses_share_one_304_even_for_fresh_state() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(snapshot_result(1, "v1"));
    states.get(key(), catalog.fetch()).await.unwrap();
    catalog.push(Ok(Fetched::NotModified));
    let fetch = catalog.fetch();
    let delayed = move |etag| {
        let response = fetch(etag);
        async move {
            tokio::task::yield_now().await;
            response.await
        }
    };
    let (a, b) = tokio::join!(biased;
        states.get_for_snapshot(key(), Some(2), delayed),
        states.get_for_snapshot(key(), Some(3), catalog.fetch()),
    );
    assert_eq!(location(&a.unwrap()), "v1");
    assert_eq!(location(&b.unwrap()), "v1");
    assert_eq!(catalog.requests(), 2);
}

#[tokio::test(start_paused = true)]
async fn fresh_state_needs_no_request() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", None));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    assert!(states.fresh(&key(), None).is_some());
    assert_eq!(catalog.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn aging_state_is_served_while_one_background_request_revalidates() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(REVALIDATE).await;
    catalog.push(loaded(2, "v2", Some("e2")));
    // Both queries get the held state at once; only one revalidation is sent.
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    // The revalidation applies its response before this test task runs again.
    catalog.received(2).await;
    assert_eq!(catalog.etags.lock().unwrap()[1].as_deref(), Some("e1"));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 2);
}

#[tokio::test(start_paused = true)]
async fn not_modified_keeps_the_held_state_fresh() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(MAX_STALENESS).await;
    catalog.push(Ok(Fetched::NotModified));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    assert!(states.fresh(&key(), None).is_some());
    assert_eq!(catalog.requests(), 2);
}

#[tokio::test(start_paused = true)]
async fn outage_read_bursts_respect_retry_and_expiry() {
    // Reproducible arrival sequences with uneven gaps and bursts of immediate reads.
    for seed in 1..=64_u64 {
        let mut sequence = seed;
        let max_staleness = Duration::from_secs(if seed % 2 == 0 { 60 } else { 300 });
        let states = States::new(TableStateOptions {
            max_staleness,
            ..options()
        });
        let catalog = Catalog::new();
        catalog.push(loaded(1, "v1", Some("e1")));
        states.get(key(), catalog.fetch()).await.unwrap();
        let start = Instant::now();
        advance(REVALIDATE).await;
        let mut last_attempt = None;
        while start.elapsed() < max_staleness {
            sequence = sequence.wrapping_mul(6364136223846793005).wrapping_add(1);
            for _ in 0..=sequence % 8 {
                let before = catalog.requests();
                states.get(key(), catalog.fetch()).await.unwrap();
                tokio::task::yield_now().await;
                if catalog.requests() > before {
                    if let Some(last) = last_attempt {
                        assert!(Instant::now() - last >= REVALIDATE / 2, "seed {seed}");
                    }
                    last_attempt = Some(Instant::now());
                }
            }
            let gap = Duration::from_millis(1 + (sequence >> 32) % 1800);
            advance(gap.min(max_staleness - start.elapsed())).await;
        }
        assert!(catalog.requests() > 2);
        assert!(matches!(
            states.get(key(), catalog.fetch()).await,
            Err(CatalogError::Unavailable(_))
        ));
        advance(Duration::from_millis(500)).await;
        catalog.push(Ok(Fetched::NotModified));
        states.get(key(), catalog.fetch()).await.unwrap();
        assert!(states.fresh(&key(), None).is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn delayed_catalog_responses_interleave_with_commits_and_reloads() {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    let cases = std::env::var("LAKESERVE_CATALOG_FUZZ_CASES")
        .map(|value| value.parse::<u64>().expect("number of catalog race cases"))
        .unwrap_or(2048);
    for seed in 0..cases {
        let mut rng = StdRng::seed_from_u64(seed);
        let states = Arc::new(States::new(TableStateOptions {
            request_timeout: MAX_STALENESS * 2,
            ..options()
        }));
        let catalog = Catalog::new();
        catalog.push(loaded(1, "old", Some("old")));
        states.get(key(), catalog.fetch()).await.unwrap();
        advance(REVALIDATE).await;

        let background = rng.random::<bool>();
        let replace = rng.random::<bool>();
        let response = rng.random_range(0..6);
        let arrived = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let task = {
            let states = Arc::clone(&states);
            let arrived = Arc::clone(&arrived);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                let fetch = move |etag: Option<String>| {
                    assert_eq!(etag.as_deref(), Some("old"));
                    let release = Arc::clone(&release);
                    arrived.notify_one();
                    async move {
                        release.notified().await;
                        match response {
                            0 => Ok(Fetched::NotModified),
                            1 => loaded(1, "old", Some("old")),
                            2 => loaded(9000, "external", Some("external")),
                            3 => Err(FetchError::Gone(CatalogError::Forbidden("denied".into()))),
                            4 => Err(FetchError::Unavailable(CatalogError::External(
                                "down".into(),
                            ))),
                            _ => Err(FetchError::Failed(CatalogError::External(
                                "invalid response".into(),
                            ))),
                        }
                    }
                };
                if background {
                    states.get(key(), fetch).await
                } else {
                    states.current(key(), fetch).await
                }
            })
        };
        arrived.notified().await;
        let old_entry = states.entries.get(&key()).unwrap();
        if replace {
            states.invalidate(&key());
            catalog.push(loaded(2, "new", Some("new")));
            states.get(key(), catalog.fetch()).await.unwrap();
        }
        let commits = rng.random_range(1..=8);
        for n in 0..commits {
            commit(&states, 3 + n, "commit", Some("commit".into()));
        }
        advance(Duration::from_secs(rng.random_range(10..110))).await;
        release.notify_one();
        let response_result = task.await.unwrap();
        if !background && matches!(response, 3..=5) {
            assert!(response_result.is_err(), "seed {seed}");
        }
        let _completed = old_entry.refresh.lock().await;
        let held = states.entries.get(&key()).and_then(|e| e.held());
        if !replace && response == 3 {
            assert!(held.is_none(), "seed {seed}");
        } else {
            assert!(held.is_some(), "seed {seed}");
            let held = held.unwrap();
            let advanced = !replace && response == 2;
            assert_eq!(
                location(&held.result),
                if advanced { "external" } else { "commit" },
                "seed {seed}"
            );
            assert_eq!(
                held.validated_at.elapsed() < REVALIDATE,
                advanced,
                "seed {seed}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn failed_refreshes_and_unsolicited_304s_are_rate_limited() {
    for unsolicited in [false, true] {
        let states = States::new(options());
        let catalog = Catalog::new();
        catalog.push(loaded(1, "held", None));
        states.get(key(), catalog.fetch()).await.unwrap();
        advance(REVALIDATE).await;
        for _ in 0..64 {
            catalog.push(if unsolicited {
                Ok(Fetched::NotModified)
            } else {
                Err(FetchError::Failed(CatalogError::External(
                    "bad response".into(),
                )))
            });
            states.get(key(), catalog.fetch()).await.unwrap();
            tokio::task::yield_now().await;
        }
        assert_eq!(catalog.requests(), 2);
        assert!(states.fresh(&key(), None).is_none());
        advance(MAX_STALENESS - REVALIDATE).await;
        assert!(states.get(key(), catalog.fetch()).await.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn cold_and_expired_readers_share_a_transient_failure() {
    for warm in [false, true] {
        let states = States::new(options());
        let catalog = Catalog::new();
        if warm {
            catalog.push(loaded(1, "old", Some("old")));
            states.get(key(), catalog.fetch()).await.unwrap();
            advance(MAX_STALENESS).await;
        }
        let requests = catalog.requests();
        for _ in 0..4 {
            let readers = (0..128).map(|_| states.get(key(), catalog.fetch()));
            for result in futures::future::join_all(readers).await {
                assert!(matches!(result, Err(CatalogError::Unavailable(_))));
            }
            advance(Duration::from_millis(50)).await;
        }
        assert_eq!(catalog.requests(), requests + 1);
        advance(Duration::from_millis(500)).await;
        catalog.push(loaded(2, "new", Some("new")));
        assert_eq!(
            location(&states.get(key(), catalog.fetch()).await.unwrap()),
            "new"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn zero_refresh_interval_still_spaces_failed_background_requests() {
    let states = States::new(TableStateOptions {
        revalidate_after: Duration::ZERO,
        ..options()
    });
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", None));
    for _ in 0..200 {
        states.get(key(), catalog.fetch()).await.unwrap();
        tokio::task::yield_now().await;
        advance(Duration::from_millis(1)).await;
    }
    assert_eq!(catalog.requests(), 2);
    advance(Duration::from_millis(500)).await;
    states.get(key(), catalog.fetch()).await.unwrap();
    catalog.received(3).await;
}

#[tokio::test(start_paused = true)]
async fn three_readers_keep_serving_two_tables_during_a_fast_outage() {
    for max_staleness in [MAX_STALENESS, Duration::from_secs(300)] {
        let catalog = Catalog::new();
        let readers = (0..3)
            .map(|_| {
                States::new(TableStateOptions {
                    max_staleness,
                    ..options()
                })
            })
            .collect::<Vec<_>>();
        let tables = [
            key(),
            TableKey {
                table: "dashboard".into(),
                ..key()
            },
        ];
        for reader in &readers {
            for table in &tables {
                catalog.push(loaded(1, "v1", None));
                reader.get(table.clone(), catalog.fetch()).await.unwrap();
            }
        }
        advance(REVALIDATE).await;
        let before = catalog.requests();
        for tick in 0..100 {
            for table in &tables {
                let result = readers[tick % 3]
                    .get(table.clone(), catalog.fetch())
                    .await
                    .unwrap();
                assert_eq!(location(&result), "v1");
            }
            tokio::task::yield_now().await;
            advance(Duration::from_millis(250)).await;
        }
        let attempts = catalog.requests() - before;
        // Each of the six entries retries at least once every 10s plus arrival lag,
        // and at most once every 5s during this 25s window.
        assert!((18..=30).contains(&attempts), "{attempts}");
    }
}

#[tokio::test(start_paused = true)]
async fn staleness_bound_shorter_than_refresh_interval() {
    let states = States::new(TableStateOptions {
        max_staleness: REVALIDATE / 2,
        ..options()
    });
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", None));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(REVALIDATE / 2).await;
    assert!(states.fresh(&key(), None).is_none());
    assert!(matches!(
        states.get(key(), catalog.fetch()).await,
        Err(CatalogError::Unavailable(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn timeout_cools_only_the_affected_table_and_a_snapshot_miss_still_checks_access() {
    let states = States::new(options());
    let catalog = Catalog::new();
    let other = TableKey {
        table: "other".into(),
        ..key()
    };
    for table in [key(), other.clone()] {
        catalog.push(loaded(1, "v1", None));
        states.get(table, catalog.fetch()).await.unwrap();
    }
    advance(REVALIDATE).await;
    states.get(key(), |_| std::future::pending()).await.unwrap();
    tokio::task::yield_now().await;
    advance(options().request_timeout).await;
    tokio::task::yield_now().await;
    states.get(key(), catalog.fetch()).await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(catalog.requests(), 2);
    states.get(other, catalog.fetch()).await.unwrap();
    catalog.received(3).await;
    catalog.push(Err(FetchError::Gone(CatalogError::Forbidden(
        "revoked".into(),
    ))));
    assert!(matches!(
        states
            .get_for_snapshot(key(), Some(42), catalog.fetch())
            .await,
        Err(CatalogError::Forbidden(_))
    ));
    assert!(states.get(key(), catalog.fetch()).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn outage_serves_held_state_until_the_bound_then_fails_retryably() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", None));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(MAX_STALENESS).await;
    // The catalog is down (the script is empty) and the held state is too old.
    let error = states.get(key(), catalog.fetch()).await.unwrap_err();
    assert!(matches!(error, CatalogError::Unavailable(_)), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_dropped_table_is_forgotten() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", None));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(MAX_STALENESS).await;
    catalog.push(Err(FetchError::Gone(CatalogError::Forbidden(
        "no".to_string(),
    ))));
    assert!(matches!(
        states.get(key(), catalog.fetch()).await,
        Err(CatalogError::Forbidden(_))
    ));
    assert!(states.fresh(&key(), None).is_none());
    catalog.push(loaded(3, "v3", None));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v3"
    );
}

#[tokio::test(start_paused = true)]
async fn state_never_moves_backwards() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(5, "v5", None));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(REVALIDATE).await;
    catalog.push(loaded(4, "v4", Some("e4")));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v5"
    );
    catalog.received(2).await;
    assert!(states.fresh(&key(), None).is_none());
    advance(MAX_STALENESS - REVALIDATE).await;
    catalog.push(loaded(4, "v4", Some("e4")));
    assert!(matches!(
        states.get(key(), catalog.fetch()).await,
        Err(CatalogError::Unavailable(_))
    ));
    assert_eq!(catalog.etags.lock().unwrap().last(), Some(&None));
}

/// `result` for `location`, the version after `previous`, written by a writer whose clock
/// gave it the time `last_updated_ms`.
fn after(previous: &str, last_updated_ms: i64, location: &str) -> Outcome {
    let mut result = result(last_updated_ms, location);
    result.log = vec![previous.to_string()];
    Ok(Fetched::Loaded { result, etag: None })
}

#[tokio::test(start_paused = true)]
async fn a_newer_version_from_a_writer_whose_clock_is_behind_is_taken() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(5_000, "v5", None));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(MAX_STALENESS).await;
    // v6 names v5 as its predecessor, though its writer's clock put it earlier.
    catalog.push(after("v5", 4_000, "v6"));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v6"
    );
    // And v5, answered late by a lagging catalog replica, does not take v6 back.
    advance(MAX_STALENESS).await;
    catalog.push(loaded(5_000, "v5", None));
    assert!(matches!(
        states.get(key(), catalog.fetch()).await,
        Err(CatalogError::Unavailable(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn a_table_created_again_elsewhere_replaces_the_one_held() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(after("v1", 5_000, "v9"));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(MAX_STALENESS).await;
    // Dropped and created by another engine: a new UUID, a new log, its first sequence number.
    let mut created = result(5_000, "v1-new");
    created.uuid = "87654321-4321-4321-4321-210987654321";
    catalog.push(Ok(Fetched::Loaded {
        result: created,
        etag: None,
    }));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1-new"
    );
}

#[tokio::test(start_paused = true)]
async fn a_commit_is_held_as_fresh_state() {
    let states = States::new(options());
    let catalog = Catalog::new();
    let mut loaded = result(1, "v1");
    loaded.config = Some(HashMap::from([("token".to_string(), "t".to_string())]));
    catalog.push(Ok(Fetched::Loaded {
        result: loaded,
        etag: Some("e1".to_string()),
    }));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(MAX_STALENESS).await;
    commit(&states, 2, "v2", None);
    let held = states.fresh(&key(), None).expect("a commit is fresh");
    assert_eq!(location(&held), "v2");
    assert_eq!(held.last_updated_ms, Some(2));
    assert!(
        held.config
            .as_ref()
            .is_some_and(|config| config.contains_key("token"))
    );
    // A commit older than the held state does not replace it.
    commit(&states, 0, "v0", None);
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_commit_asks_the_catalog_with_the_held_etag() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    catalog.push(Ok(Fetched::NotModified));
    assert_eq!(
        location(&states.current(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    catalog.push(loaded(2, "v2", Some("e2")));
    assert_eq!(
        location(&states.current(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 3);
    assert_eq!(
        catalog.etags.lock().unwrap()[1..],
        [Some("e1".to_string()), Some("e1".to_string())]
    );
}

#[tokio::test(start_paused = true)]
async fn commit_validation_requires_a_catalog_answer() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "cached", Some("cached")));
    states.get(key(), catalog.fetch()).await.unwrap();
    assert!(matches!(
        states.current(key(), catalog.fetch()).await,
        Err(CatalogError::Unavailable(_))
    ));
    assert!(states.fresh(&key(), None).is_some());
    catalog.push(Ok(Fetched::NotModified));
    states.current(key(), catalog.fetch()).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn invalidated_state_is_loaded_again() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    states.invalidate(&key());
    catalog.push(loaded(2, "v2", None));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 2);
    assert_eq!(catalog.etags.lock().unwrap()[1], None);
}

#[tokio::test(start_paused = true)]
async fn concurrent_cold_queries_share_one_request() {
    let states = Arc::new(States::new(options()));
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", None));
    let tasks = (0..8)
        .map(|_| {
            let states = Arc::clone(&states);
            let fetch = catalog.fetch();
            tokio::spawn(async move { states.get(key(), fetch).await.map(|r| location(&r)) })
        })
        .collect::<Vec<_>>();
    for task in tasks {
        assert_eq!(task.await.unwrap().unwrap(), "v1");
    }
    assert_eq!(catalog.requests(), 1);
}

/// An idle gap past the soft limit and within the hard limit.
const IDLE_GAP: Duration = Duration::from_secs(75);

fn defaults() -> States {
    States::new(TableStateOptions::default())
}

/// A fetch from `catalog` whose response waits until `gate` is notified.
fn gated(
    catalog: &Catalog,
    gate: &Arc<tokio::sync::Notify>,
) -> impl Fn(Option<String>) -> futures::future::BoxFuture<'static, Outcome> + Send + Sync + 'static
{
    let fetch = catalog.fetch();
    let gate = Arc::clone(gate);
    move |etag| {
        let response = fetch(etag);
        let gate = Arc::clone(&gate);
        Box::pin(async move {
            gate.notified().await;
            response.await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn defaults_use_state_within_the_soft_limit_without_a_request() {
    let states = defaults();
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(TableStateOptions::default().revalidate_after - Duration::from_millis(1)).await;
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    tokio::task::yield_now().await;
    assert_eq!(catalog.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn after_an_idle_gap_held_state_is_served_and_revalidated_in_the_background() {
    let states = defaults();
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(IDLE_GAP).await;
    catalog.push(loaded(2, "v2", Some("e2")));
    // The read returns before the revalidation is even sent.
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    assert_eq!(catalog.requests(), 1);
    catalog.received(2).await;
    drop(states.entries.get(&key()).unwrap().refresh.lock().await);
    assert_eq!(catalog.etags.lock().unwrap()[1].as_deref(), Some("e1"));
    assert_eq!(location(&states.fresh(&key(), None).unwrap()), "v2");
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 2);
}

#[tokio::test(start_paused = true)]
async fn past_the_hard_limit_a_read_waits_for_the_catalog() {
    let states = defaults();
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(TableStateOptions::default().max_staleness).await;
    catalog.push(loaded(2, "v2", Some("e2")));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 2);
    assert_eq!(catalog.etags.lock().unwrap()[1].as_deref(), Some("e1"));
    assert!(states.fresh(&key(), None).is_some());
}

#[tokio::test(start_paused = true)]
async fn readers_after_an_idle_gap_share_one_background_request() {
    let states = defaults();
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(IDLE_GAP).await;
    catalog.push(loaded(2, "v2", Some("e2")));
    let gate = Arc::new(tokio::sync::Notify::new());
    for _ in 0..4 {
        let readers = (0..64).map(|_| states.get(key(), gated(&catalog, &gate)));
        for read in futures::future::join_all(readers).await {
            assert_eq!(location(&read.unwrap()), "v1");
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(catalog.requests(), 2);
    gate.notify_one();
    drop(states.entries.get(&key()).unwrap().refresh.lock().await);
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    assert_eq!(catalog.requests(), 2);
}

#[tokio::test(start_paused = true)]
async fn background_failures_do_not_fail_reads_before_the_hard_limit() {
    let max_staleness = TableStateOptions::default().max_staleness;
    let states = defaults();
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    let validated = Instant::now();
    advance(IDLE_GAP).await;
    // The catalog is down from here on: the script is empty.
    let step = Duration::from_secs(5);
    while validated.elapsed() + step < max_staleness {
        assert_eq!(
            location(&states.get(key(), catalog.fetch()).await.unwrap()),
            "v1"
        );
        tokio::task::yield_now().await;
        advance(step).await;
    }
    // Failed revalidations are retried in the background, 5 to 10 s apart.
    let attempts = catalog.requests() - 1;
    assert!((50..=106).contains(&attempts), "{attempts}");
    advance(max_staleness - validated.elapsed()).await;
    assert!(matches!(
        states.get(key(), catalog.fetch()).await,
        Err(CatalogError::Unavailable(_))
    ));
    advance(Duration::from_millis(500)).await;
    catalog.push(Ok(Fetched::NotModified));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v1"
    );
    assert!(states.fresh(&key(), None).is_some());
}

#[tokio::test(start_paused = true)]
async fn a_commit_is_read_at_once_after_an_idle_gap_or_past_the_hard_limit() {
    let states = defaults();
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.get(key(), catalog.fetch()).await.unwrap();
    advance(IDLE_GAP).await;
    // A background revalidation sent before the commit and answered after it.
    catalog.push(Ok(Fetched::NotModified));
    let gate = Arc::new(tokio::sync::Notify::new());
    assert_eq!(
        location(&states.get(key(), gated(&catalog, &gate)).await.unwrap()),
        "v1"
    );
    catalog.received(2).await;
    commit(&states, 2, "v2", Some("e2".into()));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v2"
    );
    gate.notify_one();
    drop(states.entries.get(&key()).unwrap().refresh.lock().await);
    // The 304 answered the state before the commit and does not replace the commit.
    assert_eq!(location(&states.fresh(&key(), None).unwrap()), "v2");
    advance(TableStateOptions::default().max_staleness).await;
    commit(&states, 3, "v3", Some("e3".into()));
    assert_eq!(
        location(&states.get(key(), catalog.fetch()).await.unwrap()),
        "v3"
    );
    assert_eq!(catalog.requests(), 2);
}

#[tokio::test(start_paused = true)]
async fn not_modified_and_commits_keep_when_the_state_was_loaded() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    let first = states.get(key(), catalog.fetch()).await.unwrap();
    let loaded_at = states.loaded_at(&key(), &first).unwrap();

    // A 304 validates the held state without sending it again.
    advance(MAX_STALENESS).await;
    catalog.push(Ok(Fetched::NotModified));
    let validated = states.get(key(), catalog.fetch()).await.unwrap();
    assert!(Arc::ptr_eq(&first, &validated));
    assert_eq!(states.loaded_at(&key(), &validated), Some(loaded_at));

    // A commit's metadata replaces the held result, with what the catalog sent before.
    advance(REVALIDATE).await;
    commit(&states, 2, "v2", Some("e2".to_string()));
    let committed = states.fresh(&key(), None).unwrap();
    assert_eq!(location(&committed), "v2");
    assert_eq!(states.loaded_at(&key(), &committed), Some(loaded_at));
    assert_eq!(states.loaded_at(&key(), &first), None);

    // A full response is loaded now.
    advance(MAX_STALENESS).await;
    catalog.push(loaded(3, "v3", Some("e3")));
    let reloaded = states.get(key(), catalog.fetch()).await.unwrap();
    assert_eq!(location(&reloaded), "v3");
    assert_eq!(
        states.loaded_at(&key(), &reloaded),
        Some(loaded_at + 2 * MAX_STALENESS + REVALIDATE)
    );
}

#[tokio::test(start_paused = true)]
async fn queued_writers_share_only_a_validation_started_after_they_arrived() {
    for changed in [false, true] {
        let states = States::new(options());
        let catalog = Catalog::new();
        catalog.push(loaded(1, "v1", Some("e1")));
        catalog.push(if changed {
            loaded(2, "v2", Some("e2"))
        } else {
            Ok(Fetched::NotModified)
        });
        let delayed = |etag| {
            let response = catalog.fetch()(etag);
            async move {
                // Both followers arrive while the first lookup is in flight.
                tokio::time::sleep(Duration::from_millis(1)).await;
                response.await
            }
        };
        let (first, second, third) = tokio::join!(biased;
            states.current(key(), delayed),
            states.current(key(), catalog.fetch()),
            states.current(key(), catalog.fetch()),
        );
        assert_eq!(location(&first.unwrap()), "v1");
        let second = second.unwrap();
        assert_eq!(location(&second), if changed { "v2" } else { "v1" });
        assert!(Arc::ptr_eq(&second, &third.unwrap()));
        assert_eq!(catalog.requests(), 2);
        assert_eq!(
            *catalog.etags.lock().unwrap(),
            [None, Some("e1".to_string())]
        );

        // A sequential caller still contacts the catalog, even within the TTL.
        catalog.push(loaded(3, "v3", None));
        assert_eq!(
            location(&states.current(key(), catalog.fetch()).await.unwrap()),
            "v3"
        );
        assert_eq!(catalog.requests(), 3);
    }
}

#[tokio::test(start_paused = true)]
async fn failed_validation_does_not_authorize_queued_writers_to_use_held_state() {
    let states = States::new(options());
    let catalog = Catalog::new();
    catalog.push(loaded(1, "v1", Some("e1")));
    states.current(key(), catalog.fetch()).await.unwrap();
    let entry = states.entries.get(&key()).unwrap();
    let guard = entry.refresh.lock().await;
    catalog.push(Err(FetchError::Unavailable(CatalogError::External(
        "down".into(),
    ))));
    catalog.push(loaded(2, "v2", None));
    let (a, b, _) = tokio::join!(biased;
        states.current(key(), catalog.fetch()),
        states.current(key(), catalog.fetch()),
        async {
            advance(Duration::from_millis(1)).await;
            drop(guard);
        }
    );
    assert!(matches!(a, Err(CatalogError::Unavailable(_))));
    assert_eq!(location(&b.unwrap()), "v2");
    assert_eq!(catalog.requests(), 3);
}
