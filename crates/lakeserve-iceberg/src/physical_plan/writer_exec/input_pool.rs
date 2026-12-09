//! The memory pool the input of a rewrite's writer runs in: a share of the query's pool, so that
//! what its sort holds leaves the writer the rest. A sort that has spilled merges its runs with
//! as many of them open as the pool admits when it runs on one partition, and so would hold the
//! pool until the writer it feeds could not buffer a page.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};
use datafusion_common::{Result, resources_datafusion_err};

/// A pool that grows in `inner` what the reservations made in it hold, refusing growth past
/// half its current limit: an operator that can spill spills, and a sort's merge opens fewer runs.
#[derive(Debug)]
struct InputPool {
    inner: Arc<dyn MemoryPool>,
    used: AtomicUsize,
}

#[derive(Debug, Default)]
pub(super) struct InputPools(Mutex<Vec<Weak<InputPool>>>);

impl InputPools {
    /// Half of `inner`, if its size is known.
    pub(super) fn half_of(&self, inner: &Arc<dyn MemoryPool>) -> Option<Arc<dyn MemoryPool>> {
        let MemoryLimit::Finite(_) = input_limit(inner.as_ref()) else {
            return None;
        };
        let mut pools = self.0.lock().unwrap_or_else(|e| e.into_inner());
        pools.retain(|pool| pool.strong_count() != 0);
        for pool in pools.iter().filter_map(Weak::upgrade) {
            if Arc::ptr_eq(&pool.inner, inner) {
                return Some(pool);
            }
        }
        let pool = Arc::new(InputPool {
            inner: Arc::clone(inner),
            used: AtomicUsize::new(0),
        });
        pools.push(Arc::downgrade(&pool));
        Some(pool)
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the share follows the query's pool"
)]
fn input_limit(inner: &dyn MemoryPool) -> MemoryLimit {
    match inner.memory_limit() {
        MemoryLimit::Finite(bytes) => MemoryLimit::Finite(bytes / 2),
        other => other,
    }
}

impl InputPool {
    /// Takes `additional` bytes of the share, then grows `inner` by them with `grow`.
    fn try_grow_with(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
        grow: impl FnOnce(&dyn MemoryPool) -> Result<()>,
    ) -> Result<()> {
        let share = match input_limit(self.inner.as_ref()) {
            MemoryLimit::Finite(bytes) => bytes,
            _ => usize::MAX,
        };
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(additional).filter(|&new| new <= share)
            })
            .map_err(|used| {
                resources_datafusion_err!(
                    "Failed to allocate additional {} for {} with {} already allocated for this \
                     reservation - {} remain available for the input of the writer",
                    human_readable_size(additional),
                    reservation.consumer().name(),
                    human_readable_size(reservation.size()),
                    human_readable_size(share.saturating_sub(used))
                )
            })?;
        grow(self.inner.as_ref()).inspect_err(|_| {
            self.used.fetch_sub(additional, Ordering::Relaxed);
        })
    }
}

impl std::fmt::Display for InputPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InputPool(half of {})", self.inner)
    }
}

impl MemoryPool for InputPool {
    fn name(&self) -> &str {
        "writer input"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.used.fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
        self.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.try_grow_with(reservation, additional, |inner| {
            inner.try_grow(reservation, additional)
        })
    }

    fn try_grow_ahead(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.try_grow_with(reservation, additional, |inner| {
            inner.try_grow_ahead(reservation, additional)
        })
    }

    fn try_grow_optional(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.try_grow_with(reservation, additional, |inner| {
            inner.try_grow_optional(reservation, additional)
        })
    }

    fn backed(&self, reservation: &MemoryReservation, bytes: usize) {
        self.inner.backed(reservation, bytes);
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        input_limit(self.inner.as_ref())
    }
}
