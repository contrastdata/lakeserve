use super::*;

struct Stalled(Notify);

#[async_trait]
impl Sessions for Stalled {
    async fn session(&self) -> Result<SessionContext> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn shutdown_interrupts_stalled_discovery() {
    let sessions = Arc::new(Stalled(Notify::new()));
    let service = MaintenanceService::start(
        MaintenanceOptions {
            catalogs: vec![],
            concurrency: 1,
            shutdown_grace: Duration::ZERO,
        },
        sessions.clone(),
        Arc::default(),
        Arc::new(SystemClock),
    );
    sessions.0.notified().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(200), service.shutdown())
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn a_large_catalog_does_not_start_every_metadata_read_at_once() {
    struct Checks(AtomicU64, Notify);
    #[async_trait]
    impl Sessions for Checks {
        async fn session(&self) -> Result<SessionContext> {
            if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                return Ok(SessionContext::new());
            }
            self.1.notify_one();
            std::future::pending().await
        }
    }
    let sessions = Arc::new(Checks(AtomicU64::new(0), Notify::new()));
    let service = MaintenanceService::start(
        MaintenanceOptions {
            catalogs: vec![],
            concurrency: 2,
            shutdown_grace: Duration::ZERO,
        },
        sessions.clone(),
        Arc::default(),
        Arc::new(SystemClock),
    );
    for n in 0..100 {
        service
            .shared
            .lock()
            .insert(vec![n.to_string()], TableState::default());
    }
    sessions.1.notified().await;
    tokio::task::yield_now().await;
    assert_eq!(service.counters().checks.load(Ordering::Relaxed), 2);
    service.shutdown().await;
}

#[tokio::test]
async fn action_sessions_do_not_accumulate_other_actions_snapshot_ids() {
    let base = SessionContext::new();
    let ids = Arc::new(GeneratedSnapshotIds::default());
    let first = action_session(
        &base,
        Arc::clone(&ids),
        MaintenanceTarget(Default::default()),
    );
    let next_ids = Arc::new(GeneratedSnapshotIds::default());
    let _next = action_session(
        &base,
        Arc::clone(&next_ids),
        MaintenanceTarget(Default::default()),
    );
    let id =
        lakeserve_iceberg::utils::snapshot_id::generate_session_snapshot_id(first.state().config());
    assert!(ids.contains(id));
    assert!(!next_ids.contains(id));
}
