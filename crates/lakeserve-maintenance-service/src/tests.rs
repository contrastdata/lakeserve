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
async fn a_slow_orphan_sweep_leaves_time_for_other_actions_after_it_finishes() {
    struct Finished;
    impl Clock for Finished {
        fn now_ms(&self) -> i64 {
            100
        }
    }
    let service = MaintenanceService::start(
        MaintenanceOptions {
            catalogs: vec![],
            concurrency: 1,
            shutdown_grace: Duration::ZERO,
        },
        Arc::new(Stalled(Notify::new())),
        Arc::default(),
        Arc::new(Finished),
    );
    let name = vec!["t".to_string()];
    let policy = Policy {
        orphan_interval: Duration::from_millis(20),
        ..Default::default()
    };
    let counts = lakeserve_maintenance::TableFileCounts {
        maintained: true,
        records: 10,
        ..Default::default()
    };
    for result in [
        Ok(1),
        Err(datafusion::common::DataFusionError::Execution(
            "failed".into(),
        )),
    ] {
        service
            .shared
            .lock()
            .entry(name.clone())
            .or_default()
            .last_runs
            .orphan_ms = Some(50);
        let stats = OrphanSweepStats::default();
        stats.record(512, 256);
        finish(
            &service.shared,
            &name,
            Action::RemoveOrphanFiles,
            result,
            &stats,
        );
        let last = service.shared.lock()[&name].last_runs;
        assert_eq!(
            plan(&counts, &policy, 100, &last).next(),
            Some(&Action::ComputeStats)
        );
        assert_eq!(
            plan(&counts, &policy, 120, &last).next(),
            Some(&Action::RemoveOrphanFiles)
        );
    }
    service.shutdown().await;
}

#[test]
fn initial_orphan_check_is_spread_across_the_interval() {
    let now = 10_000_000_000_i64;
    let interval = Duration::from_secs(24 * 60 * 60);
    let interval_ms = millis(interval);
    let mut due_offsets = Vec::new();
    for _ in 0..200 {
        let orphan_ms = initial_orphan_ms(now, interval);
        let due_at = orphan_ms + interval_ms;
        assert!(
            due_at >= now && due_at <= now + interval_ms,
            "first run due_at={due_at} outside [now={now}, now+interval]"
        );
        due_offsets.push(due_at - now);
    }
    let Some(&min) = due_offsets.iter().min() else {
        unreachable!("due_offsets is non-empty");
    };
    let Some(&max) = due_offsets.iter().max() else {
        unreachable!("due_offsets is non-empty");
    };
    assert!(
        max - min > interval_ms / 4,
        "expected random spread across interval, got range {min}..={max}"
    );
}

#[test]
fn pressure_interrupts_idle_waits_but_preserves_backoff_and_in_flight_checks() {
    let mut table = TableState {
        last_seen: Some(1),
        next_check_ms: 60_000,
        ..TableState::default()
    };
    table.request_check(1, PressureLevel::Slow);
    assert_eq!(table.next_check_ms, 60_000);
    table.request_check(2, PressureLevel::Slow);
    assert_eq!(table.next_check_ms, 0);
    let priority = table_priority(&table);
    table.request_check(2, PressureLevel::Reject);
    assert!(table_priority(&table) > priority);
    table.busy = true;
    table.pressure_hint = None;
    // The check reads 2, then an insert observes 3 before the check finishes.
    table.last_seen = Some(2);
    table.request_check(3, PressureLevel::Slow);
    table.schedule(1_000, IDLE_CHECK, false);
    assert_eq!(table.next_check_ms, 1_000);
    // A check which covered the hint does not immediately repeat itself.
    table.last_seen = Some(3);
    table.schedule(1_000, FAST_CHECK, false);
    assert_eq!(table.next_check_ms, 3_000);
    assert!(table.pressure_hint.is_none());
    table.busy = false;
    for wait in [CONFLICT_BACKOFF, FAILURE_BACKOFF_MAX] {
        table.schedule(2_000, wait, true);
        table.request_check(4, PressureLevel::Reject);
        assert_eq!(table.next_check_ms, 2_000 + millis(wait));
    }
}

#[tokio::test]
async fn pressure_schedules_only_its_maintained_table_in_an_allowed_catalog() {
    let service = MaintenanceService::start(
        MaintenanceOptions {
            catalogs: vec!["local".into()],
            concurrency: 1,
            shutdown_grace: Duration::ZERO,
        },
        Arc::new(Stalled(Notify::new())),
        Arc::default(),
        Arc::new(SystemClock),
    );
    let mut counts = TableFileCounts {
        name: vec!["other".into(), "db".into(), "events".into()],
        snapshot_id: Some(12),
        maintained: true,
        ..TableFileCounts::default()
    };
    let pressure = InsertPressure::Reject {
        retry_after: Duration::from_secs(1),
    };
    service.on_insert_pressure(&counts, pressure);
    counts.name[0] = "local".into();
    counts.maintained = false;
    service.on_insert_pressure(&counts, pressure);
    counts.maintained = true;
    service.on_insert_pressure(&counts, InsertPressure::None);
    assert!(service.shared.lock().is_empty());
    let cold = vec!["local".into(), "db".into(), "cold".into()];
    service.shared.lock().insert(
        cold.clone(),
        TableState {
            next_check_ms: 60_000,
            ..TableState::default()
        },
    );
    for _ in 0..100 {
        service.on_insert_pressure(&counts, pressure);
    }
    {
        let tables = service.shared.lock();
        assert_eq!(tables.len(), 2);
        assert_eq!(tables[&cold].next_check_ms, 60_000);
        assert_eq!(
            tables[&counts.name].pressure_hint,
            Some((12, PressureLevel::Reject))
        );
        assert_eq!(tables[&counts.name].next_check_ms, 0);
        assert!(!service.shared.rediscover.load(Ordering::Relaxed));
    }
    service.shutdown().await;
}

#[test]
fn compaction_tables_outrank_orphan_only_tables() {
    let pressured = TableState {
        backlog: Some(Backlog {
            pressure: Some(PressureLevel::Slow),
            ..Default::default()
        }),
        ..Default::default()
    };
    let compacting = TableState {
        next: Some("compact"),
        ..Default::default()
    };
    let orphan = TableState {
        next: Some("remove_orphan_files"),
        ..Default::default()
    };

    assert!(table_priority(&pressured) > table_priority(&compacting));
    assert!(table_priority(&compacting) > table_priority(&orphan));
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
        Arc::default(),
    );
    let next_ids = Arc::new(GeneratedSnapshotIds::default());
    let _next = action_session(
        &base,
        Arc::clone(&next_ids),
        MaintenanceTarget(Default::default()),
        Arc::default(),
    );
    let id =
        lakeserve_iceberg::utils::snapshot_id::generate_session_snapshot_id(first.state().config());
    assert!(ids.contains(id));
    assert!(!next_ids.contains(id));
}
