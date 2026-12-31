//! Memory accounting for the server, at the allocator.
//!
//! Every allocation reaches the server's count through [`TrackingAllocator`], in the manner of
//! ClickHouse's `MemoryTracker`: each thread keeps what it allocates and frees in thread-local
//! counters and adds them to the shared atomic once they pass [`FLUSH_BYTES`] either way, so the
//! common allocation touches no shared cache line. The server's count is therefore never further
//! from the truth than [`FLUSH_BYTES`] per thread.
//!
//! What a query holds is counted alongside: while a thread polls a query's work, inside
//! [`in_scope`] or a [`Tracked`] future or stream, what it allocates and frees counts toward that
//! query's [`QueryMemory`] too. Memory a query holds that another thread allocated for it, such as
//! the buffers a shared fetch fills, is [`Charged`] to it while it lives. Memory shared between
//! queries, such as a cache's, is allocated outside any query and freed as [`Shared`]. Work a
//! query hands to another runtime or thread works for the query: [`Tracked::inheriting`] and
//! [`inheriting`].
//!
//! The counts serve the memory governor, which admits growth against them, wakes when the server
//! crosses its levels, holds back scans' fetches through the [`ScanGate`] past the budget and
//! cancels the largest query past the hard limit.

mod allocator;
mod charged;
mod gate;
#[cfg(feature = "mimalloc")]
pub mod mimalloc;
mod query;
mod scope;
pub mod slots;
mod tracked;
mod tracker;

pub use allocator::{FLUSH_BYTES, TrackingAllocator};
pub use charged::{Charged, Shared};
pub use gate::{GatePermit, ScanGate};
pub use query::{CancelWatch, MemoryExceeded, QueryMemory, Work};
pub use scope::{current, detached, hand_to_caller, handed, in_scope, inheriting, works_for};
pub use tracked::{Tracked, run_blocking};
pub use tracker::{MemoryTracker, SERVER, ServerMemory};

/// What freed memory goes back to the OS.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purge {
    /// What has been free for the purge delay, if it is time: whole huge pages only, where the
    /// process has them, so that the next allocations find them whole.
    Due,
    /// The same, with the free parts of huge pages that are in use.
    DueInParts,
    /// All of it now, with the free parts of huge pages.
    All,
}

/// Gives back the empty pages that the allocator keeps for this thread, if the governor asked for
/// them since the thread last did.
///
/// A thread calls this before it waits for work: only the thread itself can give them back, and
/// one that waits does nothing until work arrives. Unless the governor asked, this costs a load.
#[inline]
pub fn before_idle() {
    #[cfg(feature = "mimalloc")]
    mimalloc::collect_if_requested();
}
