use std::sync::atomic::AtomicU64;

#[derive(Default)]
pub struct Counters {
    pub contended: AtomicU64,
    pub busy: AtomicU64,
    pub offers: AtomicU64,
    pub joins: AtomicU64,
    pub replays: AtomicU64,
    pub projected: AtomicU64,
    pub filtered: AtomicU64,
    pub fallbacks: AtomicU64,
    pub timeouts: AtomicU64,
    pub abandoned: AtomicU64,
    pub declined: AtomicU64,
    pub cooldowns: AtomicU64,
    pub oversized: AtomicU64,
    pub refused: AtomicU64,
    pub wait_ns: AtomicU64,
    pub cancelled: AtomicU64,
    pub observed: AtomicU64,
    pub observed_compute_ns: AtomicU64,
    pub buffered_bytes: AtomicU64,
    pub active: AtomicU64,
    pub waiting: AtomicU64,
    pub reserved: AtomicU64,
}
