//! Publish cache and load hints without making a coordinator wait for a worker to place a query:
//! the builds a worker keeps, the work other coordinators run on it, and how busy its host is
//! ([`CpuSampler`]), at least once a second.
use std::time::Duration;

use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_mesh::proto::{CachedBuild, Heartbeat, WorkerRouting};
use lakeserve_mesh::{Frame, FrameKind, Mux};
use tokio::sync::watch;

use super::Worker;
use super::cpu::CpuSampler;
use crate::load::REPORT_GAP;

pub(super) async fn report(worker: &Worker, coordinator: &str, mux: &Mux) {
    let cache = worker.state.config().get_extension::<ArtifactCache>();
    let mut builds = cache.as_ref().map(|cache| cache.watch_builds());
    let mut tasks = worker.shared.then(|| worker.active.watch());
    let mut cpu = CpuSampler::default();
    loop {
        // Consume notifications before reading their values so a concurrent change wakes the
        // loop.
        if let Some(rx) = &mut builds {
            rx.borrow_and_update();
        }
        if let Some(rx) = &mut tasks {
            rx.borrow_and_update();
        }
        let other_running = if worker.shared {
            worker.active.excluding(coordinator)
        } else {
            0
        };
        let builds_to_send = cache.as_ref().map_or_else(Vec::new, |cache| {
            cache
                .cached_builds()
                .into_iter()
                .map(|(cost, key, bytes)| CachedBuild {
                    resident_bytes: bytes as u64,
                    key: key.as_bytes().to_vec(),
                    build_micros: u64::try_from(cost.as_micros()).unwrap_or(u64::MAX),
                })
                .collect()
        });
        let busy = cpu.sample();
        let heartbeat = Heartbeat {
            routing: Some(WorkerRouting {
                other_running,
                builds: builds_to_send,
                cpu_busy_permille: busy.map(|b| b.busy_permille),
                process_busy_permille: busy.map(|b| b.process_permille),
            }),
        };
        if mux
            .send(Frame::control(FrameKind::Heartbeat, &heartbeat))
            .await
            .is_err()
        {
            return;
        }
        // Coalesce a burst of short tasks and refresh the lease even if no work changes.
        tokio::time::sleep(REPORT_GAP).await;
        tokio::select! {
            () = changed(&mut builds) => {}
            () = changed(&mut tasks) => {}
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

async fn changed(rx: &mut Option<watch::Receiver<()>>) {
    match rx {
        Some(rx) => {
            let _ = rx.changed().await;
        }
        None => std::future::pending().await,
    }
}
