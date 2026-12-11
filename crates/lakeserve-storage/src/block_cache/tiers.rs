use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};

#[derive(Clone, Copy, Debug)]
pub(super) enum Tier {
    Memory,
    Disk,
    PeerHeld,
    PeerFetching,
    Store,
    OwnerMiss,
}

#[derive(Debug, Default)]
pub(super) struct Lookups {
    memory: Count,
    disk: Count,
    held: Count,
    fetching: Count,
    store: Count,
    missed: Count,
    reported: AtomicBool,
}

impl Lookups {
    pub(super) fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let counter = |name| MetricBuilder::new(metrics).counter(name, partition);
        Self {
            memory: counter("cache_memory"),
            disk: counter("cache_disk"),
            held: counter("cache_peer_held"),
            fetching: counter("cache_peer_fetching"),
            store: counter("cache_store"),
            missed: counter("moved_owner_miss"),
            reported: AtomicBool::new(false),
        }
    }

    fn counter(&self, tier: Tier) -> &Count {
        match tier {
            Tier::Memory => &self.memory,
            Tier::Disk => &self.disk,
            Tier::PeerHeld => &self.held,
            Tier::PeerFetching => &self.fetching,
            Tier::Store | Tier::OwnerMiss => &self.store,
        }
    }
}

impl super::BlockCacheObjectStore {
    pub(crate) fn with_metrics(&self, metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            reader: Some(std::sync::Arc::new(Lookups::new(metrics, partition))),
            ..self.clone()
        }
    }

    pub(super) fn record(&self, tier: Tier, count: usize) {
        let total = &self.cache.lookups;
        total.counter(tier).add(count);
        if let Some(reader) = &self.reader {
            reader.counter(tier).add(count);
            if matches!(tier, Tier::OwnerMiss) && !reader.reported.swap(true, Ordering::Relaxed) {
                reader.missed.add(1);
                total.missed.add(1);
            }
        }
    }
}

impl super::BlockCache {
    pub fn lookup_metrics(&self) -> [(&'static str, &'static str, u64); 6] {
        let counts = &self.lookups;
        [
            (
                "lakeserve_cache_memory_total",
                "Cache lookups served from local memory.",
                counts.memory.value() as u64,
            ),
            (
                "lakeserve_cache_disk_total",
                "Cache lookups served from local disk.",
                counts.disk.value() as u64,
            ),
            (
                "lakeserve_cache_peer_held_total",
                "Cache lookups served by a peer holding the data.",
                counts.held.value() as u64,
            ),
            (
                "lakeserve_cache_peer_fetching_total",
                "Cache lookups served by a peer fetching the data.",
                counts.fetching.value() as u64,
            ),
            (
                "lakeserve_cache_store_total",
                "Cache lookups served directly by the object store.",
                counts.store.value() as u64,
            ),
            (
                "lakeserve_moved_owner_miss_total",
                "Moved scan pieces reading from the store after an owner miss.",
                counts.missed.value() as u64,
            ),
        ]
    }
}
