use std::cell::Cell;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokio::runtime::{Builder, Handle, Runtime};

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
    /// Builds the primary and IO runtimes, and sets how deeply statements may nest on their
    /// threads; fails if either cannot be built.
    pub fn try_new(config: &RuntimeConfig) -> CommonResult<Self> {
        crate::stack::configure(config.stack_size);
        let primary = runtime_builder(config.interactive_slice_us)
            .thread_stack_size(config.stack_size)
            .enable_all()
            .build()
            .map_err(|e| CommonError::internal(e.to_string()))?;
        let io = runtime_builder(config.latency_slice_us)
            .thread_stack_size(config.stack_size)
            .thread_name("io")
            .enable_all()
            .build()
            .map_err(|e| CommonError::internal(e.to_string()))?;
        Ok(Self { primary, io })
    }

    pub fn handle(&self) -> RuntimeHandle {
        let primary = self.primary.handle().clone();
        let io = self.io.handle().clone();
        RuntimeHandle { primary, io }
    }
}

/// Build a Tokio runtime whose async workers request a short scheduling slice when they
/// first park, and which give back memory the governor asked for whenever they do. The blocking
/// pool can grow later, from a worker already using that slice.
///
/// The builder holds one `on_thread_park`: a caller that sets its own replaces both.
pub fn runtime_builder(worker_slice_us: u64) -> Builder {
    let mut builder = Builder::new_multi_thread();
    builder.on_thread_park(lakeserve_memory::before_idle);
    if worker_slice_us != 0 {
        // Linux can copy a custom slice into a new thread. Give new threads the runtime
        // creator's original slice before Tokio distinguishes workers from blocking threads.
        #[cfg(target_os = "linux")]
        let Some(original) = current_slice() else {
            // Without a baseline we cannot undo inheritance on the blocking pool.
            return builder;
        };
        #[cfg(target_os = "linux")]
        builder.on_thread_start(move || {
            if current_slice().is_some_and(|slice| slice != original) {
                ask_slice_ns(original);
            }
        });
        builder.on_thread_park(move || {
            ask_latency_slice_once(worker_slice_us);
            lakeserve_memory::before_idle();
        });
    }
    builder
}

/// How long the workers that [`wake_idle_workers`] woke wait for each other.
const MEETING: Duration = Duration::from_millis(2);

/// Wakes the workers of `runtime` that wait for work, so that they give back the memory the
/// governor asked for since they began to wait.
///
/// Only a thread itself can give back the empty pages that the allocator keeps for it, and a
/// runtime of [`runtime_builder`] has it do so before it waits. What others free later of the
/// memory it allocated stays with it: after a scan on all workers, that is most of what a sort of
/// its rows on one of them frees.
///
/// One worker could run all the tasks sent to wake them. So each task keeps its worker until as
/// many came as there are workers, or for [`MEETING`] if others are at work: those give memory
/// back once they next wait.
pub fn wake_idle_workers(runtime: &Handle) {
    let workers = runtime.metrics().num_workers();
    let until = Instant::now() + MEETING;
    let meeting = Arc::new((Mutex::new(0), Condvar::new()));
    for _ in 0..workers {
        let meeting = Arc::clone(&meeting);
        runtime.spawn(async move {
            let (come, all) = &*meeting;
            let mut come = come.lock().unwrap_or_else(|e| e.into_inner());
            *come += 1;
            if *come == workers {
                all.notify_all();
                return;
            }
            let left = until.saturating_duration_since(Instant::now());
            let _come = all
                .wait_timeout_while(come, left, |come| *come < workers)
                .unwrap_or_else(|e| e.into_inner());
        });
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
#[cfg(target_os = "linux")]
pub fn ask_latency_slice(micros: u64) {
    if micros != 0 {
        ask_slice_ns(micros.saturating_mul(1000));
    }
}

#[cfg(target_os = "linux")]
fn ask_slice_ns(nanos: u64) {
    use std::sync::atomic::{AtomicBool, Ordering};

    static WARNED: AtomicBool = AtomicBool::new(false);
    if let Err(e) = set_slice_ns(nanos)
        && !WARNED.swap(true, Ordering::Relaxed)
    {
        log::warn!("threads keep the kernel's time slice: {e}");
    }
}

/// Elsewhere threads keep the system's scheduling.
#[cfg(not(target_os = "linux"))]
pub fn ask_latency_slice(_: u64) {}

/// [`ask_latency_slice`] once per thread, for a runtime's `on_thread_park`: tokio runs that on its
/// worker threads alone, whereas `on_thread_start` also runs on its blocking pool's, whose file
/// writes and other long work should not preempt query threads.
pub fn ask_latency_slice_once(micros: u64) {
    thread_local! {
        static ASKED: Cell<bool> = const { Cell::new(false) };
    }
    if !ASKED.replace(true) {
        ask_latency_slice(micros);
    }
}

/// `struct sched_attr` of `sched_setattr(2)`, as of its first version.
#[cfg(target_os = "linux")]
#[derive(Default)]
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

/// The calling thread's fair scheduling slice in nanoseconds. Use the scheduler API
/// directly since /proc/thread-self/sched depends on kernel debugging options.
#[cfg(target_os = "linux")]
pub fn current_slice() -> Option<u64> {
    let mut attr = SchedAttr::default();
    // SAFETY: 0 selects the calling thread, and the writable buffer has the size passed.
    let result = unsafe {
        libc::syscall(
            libc::SYS_sched_getattr,
            0,
            &mut attr as *mut SchedAttr,
            std::mem::size_of::<SchedAttr>(),
            0,
        )
    };
    (result == 0
        && matches!(attr.policy as i32, libc::SCHED_OTHER | libc::SCHED_BATCH)
        && attr.runtime > 0)
        .then_some(attr.runtime)
}

#[cfg(target_os = "linux")]
fn set_slice_ns(nanos: u64) -> std::io::Result<()> {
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
    /// `SCHED_FLAG_RESET_ON_FORK` of `sched_setattr(2)`.
    const RESET_ON_FORK: u64 = 0x01;
    // SAFETY: no memory-safety preconditions; 0 is the calling thread.
    let scheduler = unsafe { libc::sched_getscheduler(0) };
    if scheduler == -1 {
        return Err(std::io::Error::last_os_error());
    }
    let flags = match scheduler & libc::SCHED_RESET_ON_FORK {
        0 => 0,
        _ => RESET_ON_FORK,
    };
    let policy = match scheduler & !libc::SCHED_RESET_ON_FORK {
        // A slice is the fair classes' alone.
        policy @ (libc::SCHED_OTHER | libc::SCHED_BATCH) => policy as u32,
        _ => return Ok(()),
    };
    let attr = SchedAttr {
        size: std::mem::size_of::<SchedAttr>() as u32,
        policy,
        flags,
        nice,
        priority: 0,
        runtime: nanos,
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

#[cfg(all(test, target_os = "linux"))]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_thread_gets_the_slice_it_asks_for_and_keeps_its_nice_value() {
        std::thread::spawn(|| {
            // SAFETY: as in `set_slice_ns`.
            let nice = || unsafe {
                libc::getpriority(libc::PRIO_PROCESS, libc::syscall(libc::SYS_gettid) as _)
            };
            // SAFETY: as above; raising one's own nice value takes no privilege.
            unsafe {
                libc::setpriority(libc::PRIO_PROCESS, libc::syscall(libc::SYS_gettid) as _, 5)
            };
            let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap();
            let mut version = release
                .split(['.', '-'])
                .map(|part| part.parse::<u32>().ok());
            let (major, minor) = (version.next().flatten(), version.next().flatten());
            match set_slice_ns(250_000) {
                // A sandbox may refuse the call (seccomp).
                Err(e) if e.raw_os_error() == Some(libc::EPERM) => return,
                result => result.unwrap(),
            }
            // Older kernels and sandboxes may not expose a scheduling slice.
            if (major.unwrap(), minor.unwrap()) >= (6, 12)
                && let Some(slice) = current_slice()
            {
                assert_eq!(slice, 250_000);
            }
            assert_eq!(nice(), 5);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn every_idle_worker_wakes_and_waits_again() {
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::thread::ThreadId;

        const WORKERS: usize = 4;
        let waited: Arc<Mutex<HashSet<ThreadId>>> = Arc::default();
        let waits = Arc::clone(&waited);
        let runtime = Builder::new_multi_thread()
            .worker_threads(WORKERS)
            .on_thread_park(move || {
                waits.lock().unwrap().insert(std::thread::current().id());
            })
            .build()
            .unwrap();
        let settle = || std::thread::sleep(Duration::from_millis(100));
        settle();
        waited.lock().unwrap().clear();
        settle();
        assert_eq!(waited.lock().unwrap().len(), 0, "a worker woke by itself");
        // The meeting may end before the last worker comes on a busy machine.
        for _ in 0..20 {
            wake_idle_workers(runtime.handle());
            settle();
            if waited.lock().unwrap().len() == WORKERS {
                break;
            }
            waited.lock().unwrap().clear();
        }
        assert_eq!(waited.lock().unwrap().len(), WORKERS);

        // Workers that are busy are not waited for, and find nothing to wait for later.
        let stop = Arc::new(AtomicBool::new(false));
        for _ in 0..WORKERS - 1 {
            let stop = Arc::clone(&stop);
            runtime.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }
        settle();
        wake_idle_workers(runtime.handle());
        let (send, done) = std::sync::mpsc::channel();
        runtime.spawn(async move { send.send(()) });
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        stop.store(true, Ordering::Relaxed);
    }

    #[test]
    fn a_runtime_s_workers_get_the_slice_and_its_blocking_threads_do_not() {
        let Some(default) = current_slice() else {
            return;
        };
        let runtime = runtime_builder(250)
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (worker, blocking) = runtime.block_on(async {
            // Both workers park once they find nothing to run.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            // Force the first blocking thread to be created by a worker, so the test
            // also covers kernels where a child inherits its parent's requested slice.
            tokio::spawn(async {
                let worker = current_slice();
                let blocking = tokio::task::spawn_blocking(current_slice).await.unwrap();
                (worker, blocking)
            })
            .await
            .unwrap()
        });
        assert_eq!(blocking, Some(default));
        if set_slice_ns(250_000).is_ok() && current_slice() == Some(250_000) {
            assert_eq!(worker, Some(250_000));
        }
    }
}
