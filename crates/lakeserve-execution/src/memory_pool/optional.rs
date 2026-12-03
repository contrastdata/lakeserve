//! Reservations for optional work that can be skipped when the query is short of memory.
use super::*;

/// Registers reservations against the same query and reclaimer registry as its operators.
/// Optional growth gets one admission decision, with no operator floor, waits, spills or
/// cancellation to make room. Pools outside the server use their ordinary admission policy.
pub fn optional_query_pool(pool: &Arc<dyn MemoryPool>) -> Arc<dyn MemoryPool> {
    match (Arc::clone(pool) as Arc<dyn Any + Send + Sync>).downcast::<QueryMemoryPool>() {
        Ok(query) => Arc::new(OptionalPool(query)),
        Err(_) => Arc::clone(pool),
    }
}

#[derive(Debug)]
struct OptionalPool(Arc<QueryMemoryPool>);

impl std::fmt::Display for OptionalPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "optional reservations in {}", self.0)
    }
}

impl MemoryPool for OptionalPool {
    fn name(&self) -> &str {
        "optional query allocations"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.0.register(consumer);
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.0.unregister(consumer);
    }
    fn grow(&self, reservation: &MemoryReservation, bytes: usize) {
        self.0.grow(reservation, bytes);
    }
    fn shrink(&self, reservation: &MemoryReservation, bytes: usize) {
        self.0.shrink(reservation, bytes);
    }
    fn try_grow(&self, reservation: &MemoryReservation, bytes: usize) -> Result<()> {
        self.0.memory.check().map_err(cancelled)?;
        self.0.try_grow_once(reservation, bytes, false, true)
    }
    fn try_grow_ahead(&self, reservation: &MemoryReservation, bytes: usize) -> Result<()> {
        self.0.memory.check().map_err(cancelled)?;
        self.0.try_grow_once(reservation, bytes, true, true)
    }
    fn try_grow_optional(&self, reservation: &MemoryReservation, bytes: usize) -> Result<()> {
        self.try_grow(reservation, bytes)
    }
    fn backed(&self, reservation: &MemoryReservation, bytes: usize) {
        self.0.backed(reservation, bytes);
    }
    fn reserved(&self) -> usize {
        self.0.reserved()
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "a pool reads the limit of the pool it wraps"
    )]
    fn memory_limit(&self) -> MemoryLimit {
        self.0.memory_limit()
    }
}
