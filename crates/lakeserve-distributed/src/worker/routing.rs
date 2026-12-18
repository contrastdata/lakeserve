//! Publish cache, load and memory hints without making a coordinator wait for a worker to place a
//! query: the builds a worker keeps, the work other coordinators run on it, its query memory and
//! how busy its host is ([`CpuWatch`](super::cpu::CpuWatch)), at least once a second.
use std::collections::VecDeque;
use std::time::Duration;

use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_mesh::proto::{CachedBuild, Heartbeat, ScanTimings, WorkerMemory, WorkerRouting};
use lakeserve_mesh::{Frame, FrameKind, Mux};
use lakeserve_storage::{BlockCache, PeerReadStats};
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

#[derive(Default)]
struct ScanWindow {
    samples: VecDeque<(Instant, PeerReadStats)>,
    timings: Option<ScanTimings>,
}

impl ScanWindow {
    fn report(&mut self, cache: &BlockCache) -> Option<ScanTimings> {
        let now = Instant::now();
        if self
            .samples
            .back()
            .is_none_or(|(at, _)| now - *at >= REPORT_EVERY)
        {
            self.update(
                now,
                cache.peer_read_stats(),
                cache.store_first_byte_median(),
            );
        }
        self.timings
    }

    fn update(&mut self, now: Instant, stats: PeerReadStats, first_byte: Option<Duration>) {
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| now - *at > Duration::from_secs(10))
        {
            self.samples.pop_front();
        }
        let mut timings = ScanTimings::default();
        if let Some(first) = first_byte {
            timings.store_first_byte_us = first.as_micros() as u64;
        }
        if let Some((_, before)) = self.samples.front() {
            // Ratios of sums weight reads by their bytes. A worker need not have
            // observed every tier, e.g. a hot scan may do no blocking I/O.
            let rate = |bytes: u64, nanos: u64| {
                (u128::from(bytes) * 1_000_000_000)
                    .checked_div(u128::from(nanos))
                    .unwrap_or_default()
                    .min(u128::from(u64::MAX)) as u64
            };
            let disk = stats.disk_bytes.saturating_sub(before.disk_bytes);
            let memory = stats.memory_bytes.saturating_sub(before.memory_bytes);
            if stats.memory_samples.saturating_sub(before.memory_samples) >= 8 {
                timings.memory_bytes_per_second = rate(
                    memory,
                    stats.memory_nanos.saturating_sub(before.memory_nanos),
                );
            }
            if stats.disk_reads.saturating_sub(before.disk_reads) >= 8 {
                timings.disk_bytes_per_second =
                    rate(disk, stats.disk_nanos.saturating_sub(before.disk_nanos));
                timings.disk_permille =
                    (disk.saturating_mul(1000) / disk.saturating_add(memory).max(1)) as u32;
            }
            let cpu = stats
                .served_cpu_nanos
                .saturating_sub(before.served_cpu_nanos);
            if stats.served.saturating_sub(before.served) >= 8 && cpu > 0 {
                timings.served_bytes_per_cpu_second =
                    rate(stats.served_bytes.saturating_sub(before.served_bytes), cpu);
            }
            let fetching = stats.fetching_reads.saturating_sub(before.fetching_reads);
            let took = stats
                .fetching_read_micros
                .saturating_sub(before.fetching_read_micros);
            if fetching >= 8 && took >= fetching {
                timings.fetching_read_us = took / fetching;
                timings.fetching_bytes_per_second = stats
                    .fetching_read_bytes
                    .saturating_sub(before.fetching_read_bytes)
                    .saturating_mul(1_000_000)
                    / took;
            }
            let count = stats.held_reads.saturating_sub(before.held_reads);
            let bytes = stats.held_read_bytes.saturating_sub(before.held_read_bytes);
            let micros = stats
                .held_read_micros
                .saturating_sub(before.held_read_micros);
            if count >= 8 && micros >= count && bytes > 0 {
                timings.held_read_us = micros / count;
                timings.held_bytes_per_second = bytes.saturating_mul(1_000_000) / micros;
            }
        }
        self.samples.push_back((now, stats));
        self.timings = (timings != ScanTimings::default()).then_some(timings);
        log::debug!("recent scan timings: {:?}", self.timings);
    }
}

pub(super) async fn report(worker: &Worker, coordinator: &str, mux: &Mux) {
    let cache = worker.state.config().get_extension::<ArtifactCache>();
    let blocks = worker.state.config().get_extension::<BlockCache>();
    let mut scans = ScanWindow::default();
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
                scan_timings: blocks.as_ref().and_then(|cache| scans.report(cache)),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_rates_use_recent_deltas_and_keep_tiers_independent() {
        let mut window = ScanWindow::default();
        let start = Instant::now();
        let stats = |n| PeerReadStats {
            served: n,
            served_cpu_nanos: n * 100_000,
            served_bytes: n * 200_000,
            memory_samples: n,
            memory_bytes: n * 300_000,
            memory_nanos: n * 100_000,
            disk_reads: n,
            disk_bytes: n * 100_000,
            disk_nanos: n * 400_000,
            fetching_reads: n,
            fetching_read_bytes: n * 200_000,
            fetching_read_micros: n * 10_000,
            ..Default::default()
        };
        window.update(start, stats(100), None);
        window.update(start + REPORT_EVERY, stats(107), None);
        assert_eq!(window.timings, None);
        window.update(start + REPORT_EVERY * 2, stats(108), None);
        assert_eq!(
            window.timings,
            Some(ScanTimings {
                fetching_read_us: 10_000,
                fetching_bytes_per_second: 20_000_000,
                served_bytes_per_cpu_second: 2_000_000_000,
                memory_bytes_per_second: 3_000_000_000,
                disk_bytes_per_second: 250_000_000,
                disk_permille: 250,
                ..Default::default()
            })
        );
        window.update(start + REPORT_EVERY * 3, stats(0), None);
        assert_eq!(window.timings, None);
        window.update(start + REPORT_EVERY * 13, stats(0), None);
        assert_eq!(window.timings, None);
    }

    #[test]
    fn scan_times_exclude_old_reads_and_expire_after_idle_periods() {
        let now = Instant::now();
        let mut window = ScanWindow::default();
        let stats = |reads| PeerReadStats {
            held_reads: reads,
            held_read_bytes: reads * 1_000_000,
            held_read_micros: reads * 4_000,
            ..Default::default()
        };
        window.update(now, stats(100), None);
        window.update(now + REPORT_EVERY, stats(101), None);
        assert_eq!(window.timings, None);
        window.update(
            now + REPORT_EVERY * 2,
            stats(110),
            Some(Duration::from_millis(15)),
        );
        assert_eq!(
            window.timings,
            Some(ScanTimings {
                store_first_byte_us: 15_000,
                held_read_us: 4_000,
                held_bytes_per_second: 250_000_000,
                ..Default::default()
            })
        );
        window.update(now + REPORT_EVERY * 13, stats(110), None);
        assert_eq!(window.timings, None);
    }
}
