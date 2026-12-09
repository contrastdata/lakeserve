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
