//! The runtime of background queries. Its threads run at a lower OS priority, so that under
//! contention the kernel gives the threads of short queries the CPU first, while background
//! queries still take every core nothing else wants.

use std::sync::atomic::{AtomicBool, Ordering};

use log::warn;
use tokio::runtime::{Builder, Runtime};

/// The nice value of background threads. Under contention, Linux weighs a thread at nice 15 at
/// 36 against 1,024 at nice 0, so short queries keep their latency beside large scans; idle CPU
/// goes to whichever thread wants it. A higher nice value would protect short queries little
/// more, but would slow background queries further, since their threads also give way to the
/// server's own threads at nice 0.
#[cfg(target_os = "linux")]
const BACKGROUND_NICE: libc::c_int = 15;

/// A runtime with a thread per core, every thread of which (blocking ones included) runs at
/// background priority.
pub(crate) fn background_runtime(stack_size: usize) -> std::io::Result<Runtime> {
    Builder::new_multi_thread()
        .thread_name("background")
        .thread_stack_size(stack_size)
        .enable_all()
        .on_thread_start(lower_priority)
        .on_thread_park(lakeserve_memory::before_idle)
        .thread_keep_alive(lakeserve_common::runtime::BLOCKING_THREAD_IDLE)
        .build()
}

fn lower_priority() {
    static WARNED: AtomicBool = AtomicBool::new(false);
    if let Err(e) = set_background_priority()
        && !WARNED.swap(true, Ordering::Relaxed)
    {
        warn!("background queries run at normal priority: {e}");
    }
}

#[cfg(target_os = "linux")]
fn set_background_priority() -> std::io::Result<()> {
    // SAFETY: neither call has memory-safety preconditions. Linux keeps a nice value per thread,
    // and the thread id makes `setpriority` act on the calling thread alone.
    let result = unsafe {
        let thread = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, thread, BACKGROUND_NICE)
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn set_background_priority() -> std::io::Result<()> {
    Err(std::io::Error::other(
        "thread priorities are only set on Linux",
    ))
}

#[cfg(all(test, target_os = "linux"))]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn background_threads_run_at_a_lower_priority() {
        let runtime = background_runtime(2 << 20).unwrap();
        let nice = runtime.block_on(async {
            tokio::spawn(async {
                // SAFETY: as above.
                unsafe {
                    let thread = libc::syscall(libc::SYS_gettid) as libc::id_t;
                    libc::getpriority(libc::PRIO_PROCESS, thread)
                }
            })
            .await
            .unwrap()
        });
        assert!(nice >= BACKGROUND_NICE, "{nice}");
    }
}
