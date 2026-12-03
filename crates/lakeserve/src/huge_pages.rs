//! Transparent huge pages: whether the kernel backs the server's memory with 2 MiB pages.
//!
//! Hash tables, accumulators and sort buffers that queries reach at random take one TLB entry per
//! 2 MiB of huge pages rather than per 4 KiB, and fault once per 2 MiB. But a huge page stays
//! resident whole while any allocation in it lives, so the allocator's memory that concurrent
//! queries leave sparse stays resident well beyond what their allocations need.
//!
//! The governor measures that slack and counts it against queries. By default (`auto`) a node
//! with room keeps huge pages everywhere while their slack costs nothing, and once the slack
//! passes a share of the budget while it is near the budget keeps them for the rest of its life
//! only where `advised` asks for them: in large allocations, which have mappings of their own that
//! no other allocation shares. A node with little memory runs near its budget, where the slack
//! and the compaction that faulting huge pages takes once the page cache holds the rest cost
//! memory-bound queries more than the TLB misses they save, and starts there.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};

use log::{info, warn};
use serde::Deserialize;

use crate::os::{self, HugePageRequest};

/// Allocations of at least this many bytes have mappings of their own that ask for huge pages,
/// under every setting but `never`: as [`HugePages::apply`] was given.
static MIN_ALLOCATION: AtomicUsize = AtomicUsize::new(0);

/// Under `auto`, nodes with at least this much memory (physical, or their cgroup's limit) keep
/// huge pages everywhere until their slack calls for `advised`; smaller ones start as `advised`.
/// Small nodes run memory-bound queries faster as `advised`: huge pages everywhere leave too much
/// slack in a small budget. Large nodes gain from huge pages everywhere.
const AUTO_EVERYWHERE_FROM: u64 = 48 << 30;

/// The `memory.huge_pages` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum HugePages {
    /// On nodes of at least 48 GiB, huge pages everywhere until the governor measures slack past
    /// `memory.huge_page_slack_fraction` of the server's memory while the process is near its
    /// budget, then as `advised`; on smaller nodes, as `advised`.
    Auto,
    /// Huge pages for all the server's memory.
    Always,
    /// Huge pages only for allocations of at least `memory.huge_page_min_allocation`, on a kernel
    /// that grants them alone (Linux 6.18 on); none on older kernels.
    Advised,
    /// No huge pages.
    Never,
}

impl fmt::Display for HugePages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::Always => "always",
            Self::Advised => "advised",
            Self::Never => "never",
        })
    }
}

impl HugePages {
    /// The setting: `configured` if set, else what `MIMALLOC_ALLOW_THP` in the environment asks
    /// (`0` none, anything else all), else `auto`.
    pub(crate) fn resolve(configured: Option<Self>) -> Self {
        Self::resolve_with(
            configured,
            std::env::var("MIMALLOC_ALLOW_THP").ok().as_deref(),
        )
    }

    /// Whether `auto` keeps huge pages everywhere, for now, on a node of `memory` bytes.
    fn everywhere_under_auto(memory: u64) -> bool {
        memory >= AUTO_EVERYWHERE_FROM
    }

    fn resolve_with(configured: Option<Self>, allow_thp: Option<&str>) -> Self {
        match (configured, allow_thp) {
            (Some(configured), _) => configured,
            (None, Some("0")) => Self::Never,
            (None, Some(_)) => Self::Always,
            (None, None) => Self::Auto,
        }
    }

    /// Gives a node of `memory` bytes huge pages as `self` asks, allocations of at least
    /// `min_allocation` bytes having mappings of their own that ask for them, and logs what it
    /// has. Returns what it has: `auto` only where it keeps huge pages everywhere for now, and
    /// `never` where the kernel grants no huge pages alone.
    pub(crate) fn apply(self, min_allocation: usize, memory: u64) -> Self {
        MIN_ALLOCATION.store(min_allocation, Ordering::Relaxed);
        let mode = match self {
            Self::Auto if !Self::everywhere_under_auto(memory) => Self::Advised,
            mode => mode,
        };
        let applied = match mode {
            Self::Auto | Self::Always => {
                set_allocator(true, min_allocation);
                os::request_huge_pages(HugePageRequest::Allow);
                self
            }
            Self::Advised
                if min_allocation > 0 && os::request_huge_pages(HugePageRequest::Advised) =>
            {
                // Arenas mapped before the allocator stopped asking, early in the process, ask
                // for huge pages everywhere.
                set_allocator(false, min_allocation);
                os::withdraw_huge_page_advice(&large_allocations());
                Self::Advised
            }
            Self::Advised | Self::Never => {
                set_allocator(false, 0);
                os::request_huge_pages(HugePageRequest::Never);
                Self::Never
            }
        };
        let system = os::SystemHugePages::read();
        info!(
            "huge pages: {applied} (memory.huge_pages {self}, {} GiB); kernel {}, \
             transparent_hugepage {}, defrag {}, khugepaged max_ptes_none {}",
            memory >> 30,
            system.kernel,
            system.enabled,
            system.defrag,
            system.max_ptes_none
        );
        if applied == Self::Never && mode == Self::Advised {
            warn!("huge pages: the kernel grants none to a process that asks for some alone");
        }
        applied
    }
}

/// Gives up the huge pages of `auto` for the rest of the process: keeps them only as `advised`
/// does, where the kernel can grant that alone, else gives them all up. What mimalloc mapped asks
/// for them no more, so that faults and collapses there take small pages, and what it maps from
/// now on does not ask; huge pages already made stay until freed. Takes a moment: call it off the
/// governor's thread.
pub(crate) fn give_up() -> HugePages {
    let min_allocation = MIN_ALLOCATION.load(Ordering::Relaxed);
    // The kernel's setting first, so that what is mapped without asking takes small pages
    // whatever the system's mode.
    let advised = min_allocation > 0 && os::request_huge_pages(HugePageRequest::Advised);
    if !advised {
        os::request_huge_pages(HugePageRequest::Never);
    }
    set_allocator(false, if advised { min_allocation } else { 0 });
    let mut withdrawn = os::withdraw_huge_page_advice(&large_allocations());
    // An arena mapped while the allocator still asked may have asked after the first pass.
    std::thread::sleep(SETTLE);
    withdrawn += os::withdraw_huge_page_advice(&large_allocations());
    let applied = if advised {
        HugePages::Advised
    } else {
        HugePages::Never
    };
    warn!("huge pages: {applied} from now on; advice withdrawn from {withdrawn} mappings");
    applied
}

/// How long [`give_up`] lets allocations that read the allocator's setting before it changed
/// finish asking before it withdraws their advice again.
const SETTLE: std::time::Duration = std::time::Duration::from_millis(100);

/// Has mimalloc ask for huge pages in the arenas it maps or not, and gives allocations of at least
/// `large` bytes mappings of their own that ask for them (none for zero).
fn set_allocator(arenas: bool, large: usize) {
    #[cfg(feature = "mimalloc")]
    {
        lakeserve_memory::mimalloc::set_transparent_huge_pages(arenas);
        lakeserve_memory::mimalloc::map_large_allocations(large);
    }
    #[cfg(not(feature = "mimalloc"))]
    let _ = (arenas, large);
}

/// The address ranges of the mappings that large allocations have of their own, which keep their
/// advice when the rest of the process's memory withdraws it.
fn large_allocations() -> Vec<(usize, usize)> {
    #[cfg(feature = "mimalloc")]
    return lakeserve_memory::mimalloc::large_allocation_ranges();
    #[cfg(not(feature = "mimalloc"))]
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_configured_setting_comes_before_the_allocator_s_variable() {
        use HugePages::*;
        assert_eq!(HugePages::resolve_with(None, None), Auto);
        assert_eq!(HugePages::resolve_with(None, Some("0")), Never);
        assert_eq!(HugePages::resolve_with(None, Some("1")), Always);
        assert_eq!(HugePages::resolve_with(Some(Advised), Some("1")), Advised);
        assert_eq!(HugePages::resolve_with(Some(Auto), Some("0")), Auto);
    }

    #[test]
    fn auto_keeps_huge_pages_everywhere_on_nodes_with_room() {
        assert!(!HugePages::everywhere_under_auto(16 << 30));
        assert!(!HugePages::everywhere_under_auto(32 << 30));
        assert!(HugePages::everywhere_under_auto(62 << 30));
        assert!(HugePages::everywhere_under_auto(256 << 30));
    }
}
