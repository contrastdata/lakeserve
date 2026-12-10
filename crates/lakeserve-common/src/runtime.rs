use std::sync::atomic::{AtomicBool, Ordering};

use tokio::runtime::{Handle, Runtime};

use crate::config::RuntimeConfig;
use crate::error::{CommonError, CommonResult};

#[derive(Debug)]
pub struct RuntimeManager {
    primary: Runtime,
    // FIXME:
    //  Ideally IO bound tasks should be run on the primary runtime,
    //  and CPU bound tasks on the secondary runtime.
    io: Runtime,
}

impl RuntimeManager {
    /// Builds the primary and IO runtimes; fails if either cannot be built.
    pub fn try_new(config: &RuntimeConfig) -> CommonResult<Self> {
        let primary = Self::build_runtime(config.stack_size)?;
        let slice = config.latency_slice_us;
        let io = tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(config.stack_size)
            .thread_name("io")
            .enable_all()
            .on_thread_start(move || ask_latency_slice(slice))
            .build()
            .map_err(|e| CommonError::internal(e.to_string()))?;
        Ok(Self { primary, io })
    }

    pub fn handle(&self) -> RuntimeHandle {
        let primary = self.primary.handle().clone();
        let io = self.io.handle().clone();
        RuntimeHandle { primary, io }
    }

    fn build_runtime(stack_size: usize) -> CommonResult<Runtime> {
        tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(stack_size)
            .enable_all()
            .build()
            .map_err(|e| CommonError::internal(e.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeHandle {
    primary: Handle,
    io: Handle,
}

impl RuntimeHandle {
    pub fn new(primary: Handle, io: Handle) -> Self {
        Self { primary, io }
    }

    pub fn primary(&self) -> &Handle {
        &self.primary
    }

    pub fn io(&self) -> &Handle {
        &self.io
    }
}

/// Asks the scheduler to give the calling thread a time slice of `micros` microseconds, keeping
/// its policy and nice value; `0` keeps the kernel's. Under EEVDF (Linux 6.12 and later) a thread
/// that wakes with a shorter slice than the running thread's preempts it, rather than waiting for
/// that thread's slice to end: threads that move data between nodes and the block cache, each
/// briefly, then do not wait behind query threads for milliseconds. Earlier kernels keep their
/// own slice. A failure is logged once.
pub fn ask_latency_slice(micros: u64) {
    static WARNED: AtomicBool = AtomicBool::new(false);
    if micros == 0 {
        return;
    }
    if let Err(e) = set_slice(micros)
        && !WARNED.swap(true, Ordering::Relaxed)
    {
        log::warn!("threads keep the kernel's time slice: {e}");
    }
}

/// The calling thread's slice in nanoseconds, as Linux 6.12 and later report it.
#[cfg(target_os = "linux")]
pub fn current_slice() -> Option<u64> {
    let sched = std::fs::read_to_string("/proc/thread-self/sched").ok()?;
    sched
        .lines()
        .find(|line| line.starts_with("se.slice"))?
        .split(':')
        .nth(1)?
        .trim()
        .parse()
        .ok()
}

#[cfg(target_os = "linux")]
fn set_slice(micros: u64) -> std::io::Result<()> {
    /// `struct sched_attr` of `sched_setattr(2)`, as of its first version.
    #[repr(C)]
    struct SchedAttr {
        size: u32,
        policy: u32,
        flags: u64,
        nice: i32,
        priority: u32,
        runtime: u64,
        deadline: u64,
        period: u64,
    }
    // SAFETY: neither call has memory-safety preconditions; the thread id makes both act on the
    // calling thread alone.
    let thread = unsafe { libc::syscall(libc::SYS_gettid) } as libc::id_t;
    // A nice value of -1 is also an error's; `errno` tells them apart.
    // SAFETY: as above.
    let nice = unsafe {
        *libc::__errno_location() = 0;
        libc::getpriority(libc::PRIO_PROCESS, thread)
    };
    let error = std::io::Error::last_os_error();
    if nice == -1 && error.raw_os_error() != Some(0) {
        return Err(error);
    }
    // SAFETY: no memory-safety preconditions; 0 is the calling thread.
    let policy = match unsafe { libc::sched_getscheduler(0) } {
        // A slice is the fair classes' alone.
        policy @ (libc::SCHED_OTHER | libc::SCHED_BATCH) => policy as u32,
        -1 => return Err(std::io::Error::last_os_error()),
        _ => return Ok(()),
    };
    let attr = SchedAttr {
        size: std::mem::size_of::<SchedAttr>() as u32,
        policy,
        flags: 0,
        nice,
        priority: 0,
        runtime: micros.saturating_mul(1000),
        deadline: 0,
        period: 0,
    };
    // SAFETY: `attr` is a valid `sched_attr` of the size it declares, alive across the call.
    let result = unsafe { libc::syscall(libc::SYS_sched_setattr, 0, &attr as *const SchedAttr, 0) };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn set_slice(_: u64) -> std::io::Result<()> {
    Err(std::io::Error::other("time slices are only set on Linux"))
}

#[cfg(all(test, target_os = "linux"))]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_thread_gets_the_slice_it_asks_for_and_keeps_its_nice_value() {
        std::thread::spawn(|| {
            // SAFETY: as in `set_slice`.
            let nice = || unsafe {
                libc::getpriority(libc::PRIO_PROCESS, libc::syscall(libc::SYS_gettid) as _)
            };
            // SAFETY: as above; raising one's own nice value takes no privilege.
            unsafe {
                libc::setpriority(libc::PRIO_PROCESS, libc::syscall(libc::SYS_gettid) as _, 5)
            };
            // Kernels before 6.12 keep their own slice.
            let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap();
            let mut version = release
                .split(['.', '-'])
                .map(|part| part.parse::<u32>().ok());
            let (major, minor) = (version.next().flatten(), version.next().flatten());
            if (major.unwrap(), minor.unwrap()) >= (6, 12) {
                set_slice(250).unwrap();
                assert_eq!(current_slice(), Some(250_000));
            } else {
                let _ = set_slice(250);
            }
            assert_eq!(nice(), 5);
        })
        .join()
        .unwrap();
    }
}
