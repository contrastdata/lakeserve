//! What the cache of artifacts frees, in a process whose global allocator reports to the server.
#![expect(clippy::unwrap_used)]

use std::alloc::System;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use datafusion::physical_plan::fingerprint::Fingerprint;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_memory::{QueryMemory, SERVER, TrackingAllocator, in_scope};

#[global_allocator]
static GLOBAL: TrackingAllocator<System> = TrackingAllocator::new(System, &SERVER);

const MIB: usize = 1 << 20;

/// Held by each test: the tests run on threads of one process, and one that reads what the process
/// holds would otherwise count what another allocates meanwhile.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

fn key(n: u64) -> Fingerprint {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&n.to_le_bytes());
    Fingerprint::from_bytes(bytes)
}

/// A cache of 32 MiB that holds an artifact of 8 MiB that `keeping` computed, and lets itself
/// hold 10 MiB, so that the next artifact of 7 MiB evicts it.
fn holding(keeping: &Arc<QueryMemory>) -> Arc<ArtifactCache> {
    let cache = ArtifactCache::new(32 * MIB).unwrap();
    in_scope(keeping, || {
        let artifact = Arc::new(vec![1u8; 8 * MIB]);
        assert!(cache.insert(key(1), artifact, 7 * MIB, Duration::from_millis(1)));
    });
    assert_eq!(cache.resize(10 * MIB), 0);
    cache
}

#[test]
fn a_query_that_evicts_an_artifact_is_not_credited_with_its_memory() {
    let _serial = serial();
    let keeping = QueryMemory::new();
    let cache = holding(&keeping);
    let evicting = QueryMemory::new();
    let before = SERVER.used();
    in_scope(&evicting, || {
        let artifact = Arc::new(0u64);
        assert!(cache.insert(key(2), artifact, 7 * MIB, Duration::from_secs(1)));
    });
    assert_eq!(cache.stats().evicted, 1);
    // The process got the 8 MiB back, and the query that evicted them counts none of it.
    assert!(
        SERVER.used() + 7 * MIB < before,
        "{} {before}",
        SERVER.used()
    );
    assert!(
        evicting.allocated().signed() > -(MIB as isize),
        "{}",
        evicting.allocated().signed()
    );
}

#[test]
fn a_query_whose_thread_shrinks_the_cache_is_not_credited_with_what_it_evicts() {
    let _serial = serial();
    let keeping = QueryMemory::new();
    let cache = holding(&keeping);
    let shrinking = QueryMemory::new();
    let freed = in_scope(&shrinking, || cache.resize(0));
    assert!(freed >= 7 * MIB);
    assert_eq!(cache.held(), 0);
    assert!(
        shrinking.allocated().signed() > -(MIB as isize),
        "{}",
        shrinking.allocated().signed()
    );
}

#[test]
fn an_artifact_the_cache_declines_is_freed_in_the_scope_that_made_it() {
    let _serial = serial();
    let declining = QueryMemory::new();
    let cache = ArtifactCache::new(32 * MIB).unwrap();
    in_scope(&declining, || {
        let artifact = Arc::new(vec![1u8; 8 * MIB]);
        // More than a quarter of the limit: the cache keeps none of it.
        assert!(!cache.insert(key(1), artifact, 9 * MIB, Duration::from_secs(1)));
    });
    assert!(declining.allocated().signed().unsigned_abs() < MIB);
}
