//! Publish cache, load and memory hints without making a coordinator wait for a worker to place a
//! query: the builds a worker keeps, the work other coordinators run on it, its query memory and
//! how busy its host is ([`CpuWatch`](super::cpu::CpuWatch)), at least once a second.
use std::time::Duration;

use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_mesh::proto::{CachedBuild, Heartbeat, WorkerMemory, WorkerRouting};
use lakeserve_mesh::{Frame, FrameKind, Mux};
use tokio::sync::watch;
use tokio::time::Instant;

use super::Worker;
use super::grants::moved;
use crate::load::REPORT_GAP;

/// The longest time between two reports.
const REPORT_EVERY: Duration = Duration::from_secs(1);
/// The least time between a report and one sent because the worker's memory moved: a report
/// carries the cached builds too, which the protocol sends whole.
const MEMORY_GAP: Duration = Duration::from_millis(100);

pub(super) async fn report(worker: &Worker, coordinator: &str, mux: &Mux) {
    let cache = worker.state.config().get_extension::<ArtifactCache>();
    let mut builds = cache.as_ref().map(|cache| cache.watch_builds());
    let mut tasks = worker.shared.then(|| worker.active.watch());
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
        let memory = worker.grants.report(coordinator);
        let busy = worker.cpu.latest();
        let heartbeat = Heartbeat {
            routing: Some(WorkerRouting {
                other_running,
                builds: builds_to_send,
                memory: memory.clone(),
                cpu_busy_permille: busy.map(|b| b.busy_permille),
                process_busy_permille: busy.map(|b| b.process_permille),
                cpu_demand_permille: busy.and_then(|b| b.demand_permille),
            }),
        };
        if mux
            .send(Frame::control(FrameKind::Heartbeat, &heartbeat))
            .await
            .is_err()
        {
            return;
        }
        // The grants that ended are told once a report of them went out, and again until then.
        if let Some(memory) = &memory {
            worker.grants.told(coordinator, memory.ended.len());
        }
        let looked = Instant::now();
        // Coalesce a burst of short tasks and refresh the lease even if no work changes.
        tokio::time::sleep(REPORT_GAP).await;
        tokio::select! {
            () = changed(&mut builds) => {}
            () = changed(&mut tasks) => {}
            () = memory_moved(worker, coordinator, memory, looked) => {}
            () = tokio::time::sleep_until(looked + REPORT_EVERY) => {}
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

/// Returns once the worker's memory moved from `last`, what the coordinator was last told, enough
/// to tell it at once (see [`moved`]), or once there is memory to tell a coordinator told none:
/// [`MEMORY_GAP`] after the report at `looked` at the soonest, looking every [`REPORT_GAP`].
async fn memory_moved(
    worker: &Worker,
    coordinator: &str,
    last: Option<WorkerMemory>,
    looked: Instant,
) {
    if !worker.grants.budgeted() {
        return std::future::pending().await;
    }
    tokio::time::sleep_until(looked + MEMORY_GAP).await;
    loop {
        let tell = match (worker.grants.report(coordinator), &last) {
            (Some(now), Some(last)) => moved(last, &now),
            (now, None) => now.is_some(),
            (None, Some(_)) => false,
        };
        if tell {
            return;
        }
        tokio::time::sleep(REPORT_GAP).await;
    }
}
