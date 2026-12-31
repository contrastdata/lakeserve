//! What the operating system tells the server about its memory, file systems and host, and the
//! limit of open files the server raises.

use std::path::Path;
use std::time::Duration;

/// Raises the process's soft limit of open files to its hard limit, as servers do: client
/// sessions, mesh streams, connections, spill files and the block files the cache keeps open each
/// hold a descriptor. Then why it could not, if it could not. On macOS the hard limit is
/// unlimited by default, which the soft limit cannot be, so the soft limit stays.
pub(crate) fn raise_open_file_limit() -> Result<(), String> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let limit = getrlimit(Resource::Nofile);
    if limit.current == limit.maximum {
        return Ok(());
    }
    let raised = Rlimit {
        current: limit.maximum,
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, raised).map_err(|e| {
        format!(
            "cannot raise the limit of open files from {:?} to {:?}: {e}",
            limit.current, limit.maximum
        )
    })
}

/// Grows the process's table of file descriptors to hold `count` of them, at most its limit of open
/// files, once as it starts. Opening a descriptor past a full table doubles it, and in a process of
/// several threads the kernel first waits for a grace period of RCU (`expand_fdtable`), tens of
/// milliseconds in which every thread that opens a file waits too: a block cache that opens
/// thousands of files as a query plans would otherwise stall every few thousand of them. The
/// table takes 8 bytes per descriptor. A descriptor at the top, which grows it, is opened and
/// closed again.
#[cfg(target_os = "linux")]
pub(crate) fn reserve_file_descriptors(count: u64) {
    let limit = open_file_limit().unwrap_or(u64::MAX);
    let Ok(top) = i32::try_from(count.min(limit).saturating_sub(1)) else {
        return;
    };
    let grown = std::fs::File::open("/dev/null")
        .and_then(|file| Ok(rustix::io::fcntl_dupfd_cloexec(&file, top)?));
    if let Err(e) = grown {
        log::debug!("cannot reserve {count} file descriptors: {e}");
    }
}

/// Reserves nothing: other systems grow their tables of file descriptors without waiting.
#[cfg(not(target_os = "linux"))]
pub(crate) fn reserve_file_descriptors(_: u64) {}

/// A line read from the terminal without echoing it, after `prompt` on standard error.
pub(crate) fn read_hidden(prompt: &str) -> Result<String, Box<dyn std::error::Error>> {
    use rustix::termios::{LocalModes, OptionalActions, tcgetattr, tcsetattr};
    let stdin = std::io::stdin();
    let echoing = tcgetattr(&stdin)?;
    let mut silent = echoing.clone();
    silent.local_modes.remove(LocalModes::ECHO);
    tcsetattr(&stdin, OptionalActions::Now, &silent)?;
    eprint!("{prompt}");
    let mut line = String::new();
    let read = stdin.read_line(&mut line);
    tcsetattr(&stdin, OptionalActions::Now, &echoing)?;
    eprintln!();
    if read? == 0 {
        return Err("no input".into());
    }
    Ok(line.trim_end_matches(['\n', '\r']).to_string())
}

/// The executable on its way into the page cache ([`preload_executable`]): the channel, on which
/// nothing is sent, closes once no thread reads.
pub(crate) struct Preload(Option<tokio::sync::mpsc::Receiver<()>>);

impl Preload {
    /// Waits until the executable is read, or cannot be, but for `at_most` that long.
    pub(crate) async fn finished(self, at_most: Duration) {
        let Some(mut finished) = self.0 else {
            return;
        };
        if tokio::time::timeout(at_most, finished.recv())
            .await
            .is_err()
        {
            log::info!("the executable is still being read, which can slow the first queries");
        }
    }
}

/// The threads that read the executable. Network block storage serves each request within about
/// a millisecond whatever else it reads, so that one reader gets a fraction of its throughput.
#[cfg(target_os = "linux")]
const PRELOAD_THREADS: usize = 16;
/// The bytes a thread reads at a time.
#[cfg(target_os = "linux")]
const PRELOAD_BLOCK: u64 = 1 << 20;
/// Parts of a file of at most [`PRELOAD_BLOCK`] each.
#[cfg(target_os = "linux")]
type Blocks = Vec<std::ops::Range<u64>>;

/// Reads the server's executable into the page cache, on threads of its own: after a reboot,
/// the code of the first queries would otherwise be read from the disk one page fault at a time,
/// which slows short queries on network block storage. The file is read rather than advised:
/// Linux reads at most a readahead window for each `WILLNEED`.
///
/// Most of a release's code runs for no usual query. `packaging/order-code/order-code.py` puts what
/// does in one place. The rest of the code, and the tables that only a panic reads, are read after
/// the server has become ready.
#[cfg(target_os = "linux")]
pub(crate) fn preload_executable() -> Preload {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    let (file, first, rest) = match parts_of_the_executable() {
        Ok((file, first, rest)) => (Arc::new(file), Arc::<[_]>::from(first), rest),
        Err(e) => {
            log::debug!("cannot preload the executable: {e}");
            return Preload(None);
        }
    };
    let spawn = |read: Box<dyn FnOnce() -> std::io::Result<()> + Send>| {
        let spawned = std::thread::Builder::new()
            .name("preload".to_string())
            .spawn(move || {
                if let Err(e) = read() {
                    log::debug!("cannot preload the executable: {e}");
                }
            });
        if let Err(e) = spawned {
            log::debug!("cannot preload the executable: {e}");
        }
    };
    let next = Arc::new(AtomicUsize::new(0));
    // Each thread holds a sender, so that the channel closes when the last one ends.
    let (reading, finished) = tokio::sync::mpsc::channel(1);
    for _ in 0..PRELOAD_THREADS.min(first.len()) {
        let (file, first, next) = (Arc::clone(&file), Arc::clone(&first), Arc::clone(&next));
        let reading = reading.clone();
        spawn(Box::new(move || {
            let _reading = reading;
            read_blocks(&file, &first, &next)
        }));
    }
    if !rest.is_empty() {
        spawn(Box::new(move || {
            std::thread::sleep(PRELOAD_REST_AFTER);
            read_blocks(&file, &rest, &AtomicUsize::new(0))
        }));
    }
    Preload(Some(finished))
}

/// The server's executable, the blocks of it to read before the server is ready, and those to
/// read later.
#[cfg(target_os = "linux")]
fn parts_of_the_executable() -> std::io::Result<(std::fs::File, Blocks, Blocks)> {
    let file = std::fs::File::open("/proc/self/exe")?;
    let len = file.metadata()?.len();
    let maps = std::fs::read_to_string("/proc/self/maps")?;
    let mut rest = rarely_run_code(&maps, ordered_code());
    if !rest.is_empty() {
        rest.extend(unwind_tables(&file)?);
        rest.sort_unstable_by_key(|part| part.start);
    }
    let first = without(0..len, &rest);
    Ok((file, blocks(first), blocks(rest)))
}

/// `parts` in blocks to read.
#[cfg(target_os = "linux")]
fn blocks(parts: Vec<std::ops::Range<u64>>) -> Blocks {
    let in_blocks = |part: std::ops::Range<u64>| {
        let starts = part.clone().step_by(PRELOAD_BLOCK as usize);
        starts.map(move |start| start..part.end.min(start + PRELOAD_BLOCK))
    };
    parts.into_iter().flat_map(in_blocks).collect()
}

/// Reads those of `blocks` that no other thread has taken from `next`.
#[cfg(target_os = "linux")]
fn read_blocks(
    file: &std::fs::File,
    blocks: &[std::ops::Range<u64>],
    next: &std::sync::atomic::AtomicUsize,
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;

    let mut buffer = vec![0; PRELOAD_BLOCK as usize];
    while let Some(block) = blocks.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)) {
        let mut at = block.start;
        while at < block.end {
            match file.read_at(&mut buffer[..(block.end - at) as usize], at)? {
                0 => break,
                read => at += read as u64,
            }
        }
    }
    Ok(())
}

/// How long the code that hardly ever runs leaves the disk to the first queries.
#[cfg(target_os = "linux")]
const PRELOAD_REST_AFTER: Duration = Duration::from_secs(10);

/// Ordered code closer together than this was not ordered: the linker put the two marks where
/// the compiler had them.
#[cfg(target_os = "linux")]
const ORDERED_CODE_AT_LEAST: usize = 1 << 20;

/// The first function of the code that `packaging/order-code/order-code.py` has the linker put
/// together.
#[cfg(target_os = "linux")]
#[unsafe(no_mangle)]
#[inline(never)]
extern "C" fn lakeserve_ordered_code_begins() -> u32 {
    std::hint::black_box(1)
}

/// The last function of the code that `packaging/order-code/order-code.py` has the linker put
/// together. It differs from the first one, or the linker could fold the two.
#[cfg(target_os = "linux")]
#[unsafe(no_mangle)]
#[inline(never)]
extern "C" fn lakeserve_ordered_code_ends() -> u32 {
    std::hint::black_box(2)
}

/// Where the code that usual queries run is in memory, if the linker put it together.
#[cfg(target_os = "linux")]
fn ordered_code() -> Option<std::ops::Range<usize>> {
    let begins = std::hint::black_box(lakeserve_ordered_code_begins as extern "C" fn() -> u32);
    let ends = std::hint::black_box(lakeserve_ordered_code_ends as extern "C" fn() -> u32);
    let range = begins as usize..ends as usize;
    (range.end.saturating_sub(range.start) >= ORDERED_CODE_AT_LEAST).then_some(range)
}

/// The parts of the executable's file with code outside of `ordered`, which is in one of the
/// mappings that `maps`, the text of `/proc/self/maps`, lists.
#[cfg(target_os = "linux")]
fn rarely_run_code(
    maps: &str,
    ordered: Option<std::ops::Range<usize>>,
) -> Vec<std::ops::Range<u64>> {
    let Some(ordered) = ordered else {
        return Vec::new();
    };
    let mapping = maps.lines().find_map(|line| {
        let mut fields = line.split_ascii_whitespace();
        let (start, end) = fields.next()?.split_once('-')?;
        let start = usize::from_str_radix(start, 16).ok()?;
        let end = usize::from_str_radix(end, 16).ok()?;
        let offset = u64::from_str_radix(fields.nth(1)?, 16).ok()?;
        (start <= ordered.start && ordered.end <= end).then_some((start, end, offset))
    });
    let Some((start, end, offset)) = mapping else {
        return Vec::new();
    };
    let at = |address: usize| offset + (address - start) as u64;
    [at(start)..at(ordered.start), at(ordered.end)..at(end)]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect()
}

/// Where the tables for unwinding the stack are in a 64-bit little-endian ELF file, one after the
/// other.
#[cfg(target_os = "linux")]
fn unwind_tables(file: &std::fs::File) -> std::io::Result<Option<std::ops::Range<u64>>> {
    use std::os::unix::fs::FileExt;
    fn number(bytes: &[u8], at: usize, len: usize) -> u64 {
        let bytes = bytes.iter().skip(at).take(len).rev();
        bytes.fold(0, |number, byte| (number << 8) | u64::from(*byte))
    }
    let mut header = [0; 64];
    file.read_exact_at(&mut header, 0)?;
    let (size, count) = (number(&header, 58, 2), number(&header, 60, 2));
    let mut sections = vec![0; (size * count) as usize];
    file.read_exact_at(&mut sections, number(&header, 40, 8))?;
    let sections: Vec<_> = sections.chunks_exact(size.max(64) as usize).collect();
    let place = |section: &[u8]| {
        let start = number(section, 24, 8);
        start..start + number(section, 32, 8)
    };
    let Some(names) = sections.get(number(&header, 62, 2) as usize) else {
        return Ok(None);
    };
    let names = place(names);
    let mut text = vec![0; (names.end - names.start) as usize];
    file.read_exact_at(&mut text, names.start)?;
    let find = |name: &[u8]| {
        let named = |section: &&&[u8]| {
            let rest = text.get(number(section, 0, 4) as usize..);
            rest.is_some_and(|rest| rest.starts_with(name))
        };
        sections.iter().find(named).map(|section| place(section))
    };
    let first = find(b".gcc_except_table\0");
    let last = find(b".eh_frame\0");
    Ok(first
        .zip(last)
        .map(|(first, last)| first.start..last.end)
        .filter(|tables| tables.start < tables.end))
}

/// `whole` without `parts`, which are in order and do not overlap.
#[cfg(target_os = "linux")]
fn without(
    whole: std::ops::Range<u64>,
    parts: &[std::ops::Range<u64>],
) -> Vec<std::ops::Range<u64>> {
    let mut left = Vec::with_capacity(parts.len() + 1);
    let mut from = whole.start;
    for part in parts {
        left.push(from..part.start);
        from = part.end;
    }
    left.push(from..whole.end);
    left.retain(|part| !part.is_empty());
    left
}

/// Does nothing: macOS keeps executables in its unified buffer cache as it maps them.
#[cfg(not(target_os = "linux"))]
pub(crate) fn preload_executable() -> Preload {
    Preload(None)
}

/// The process's soft limit of open files, if it has one.
pub(crate) fn open_file_limit() -> Option<u64> {
    rustix::process::getrlimit(rustix::process::Resource::Nofile).current
}

/// The memory the process may use: physical memory, or its cgroup's limit if lower.
#[cfg(not(target_os = "macos"))]
pub(crate) fn memory_bytes() -> u64 {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok();
    let cgroup = std::fs::read_to_string("/proc/self/cgroup").ok();
    let limit = cgroup.as_deref().and_then(|cgroup| {
        cgroup_memory_limit(cgroup, |dir| {
            std::fs::read_to_string(format!("/sys/fs/cgroup{dir}/memory.max")).ok()
        })
    });
    memory_bytes_within(meminfo.as_deref(), limit)
}

/// The memory the process may use: physical memory, as `sysctl hw.memsize` reports it; 8 GiB
/// when it cannot be read.
#[cfg(target_os = "macos")]
pub(crate) fn memory_bytes() -> u64 {
    std::process::Command::new("sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .and_then(|bytes| bytes.trim().parse().ok())
        .unwrap_or(DEFAULT_MEMORY_BYTES)
}

/// The memory assumed when the host's cannot be read.
const DEFAULT_MEMORY_BYTES: u64 = 8 << 30;

/// `MemTotal` of `meminfo` (as `/proc/meminfo` lists it), or `limit` if lower; 8 GiB when
/// neither is known.
#[cfg_attr(all(target_os = "macos", not(test)), expect(dead_code))]
fn memory_bytes_within(meminfo: Option<&str>, limit: Option<u64>) -> u64 {
    let total = meminfo.and_then(|info| {
        let kib = info
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))?
            .trim()
            .trim_end_matches("kB")
            .trim()
            .parse::<u64>()
            .ok()?;
        Some(kib * 1024)
    });
    match (total, limit) {
        (Some(total), Some(limit)) => total.min(limit),
        (total, limit) => total.or(limit).unwrap_or(DEFAULT_MEMORY_BYTES),
    }
}

/// The lowest `memory.max` of the cgroup v2 that `cgroup` (as `/proc/self/cgroup` lists it)
/// names and of its ancestors, which `memory_max` reads by path; `None` if none is limited.
#[cfg_attr(all(target_os = "macos", not(test)), expect(dead_code))]
fn cgroup_memory_limit(cgroup: &str, memory_max: impl Fn(&str) -> Option<String>) -> Option<u64> {
    let mut dir = cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?
        .trim_end_matches('/');
    let mut limit: Option<u64> = None;
    loop {
        // An unlimited cgroup reads `max`.
        if let Some(max) = memory_max(dir).and_then(|max| max.trim().parse().ok()) {
            limit = Some(limit.map_or(max, |limit| limit.min(max)));
        }
        let Some(parent) = dir.rfind('/') else {
            return limit;
        };
        dir = &dir[..parent];
    }
}

/// What the OS page cache did with files since boot, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileReclaim {
    /// Dropped at some time and read again (`workingset_refault_file`).
    pub(crate) refaulted: u64,
    /// Dropped to make room (`pgsteal_file`, or `pgsteal` in a cgroup, which counts anonymous
    /// memory too), if the kernel says.
    pub(crate) reclaimed: Option<u64>,
}

/// What the OS page cache did with files, as its cgroup v2 counts it for the process, or the
/// whole system outside one; `None` where Linux's counters are not available.
#[cfg(not(target_os = "macos"))]
pub(crate) fn file_reclaim() -> Option<FileReclaim> {
    let cgroup = std::fs::read_to_string("/proc/self/cgroup").ok();
    let dir = cgroup
        .as_deref()
        .and_then(|cgroup| cgroup.lines().find_map(|line| line.strip_prefix("0::")))
        .map(|dir| dir.trim_end_matches('/'))
        .filter(|dir| !dir.is_empty());
    let stat = dir
        .and_then(|dir| std::fs::read_to_string(format!("/sys/fs/cgroup{dir}/memory.stat")).ok())
        .or_else(|| std::fs::read_to_string("/proc/vmstat").ok())?;
    let page = rustix::param::page_size() as u64;
    let pages = |name| counter(&stat, name).map(|pages| pages * page);
    Some(FileReclaim {
        refaulted: pages("workingset_refault_file")?,
        reclaimed: pages("pgsteal_file").or_else(|| pages("pgsteal")),
    })
}

#[cfg(target_os = "macos")]
pub(crate) fn file_reclaim() -> Option<FileReclaim> {
    None
}

/// The counter `name` of a `memory.stat` or `/proc/vmstat`.
#[cfg_attr(all(target_os = "macos", not(test)), expect(dead_code))]
fn counter(stat: &str, name: &str) -> Option<u64> {
    stat.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))?
        .trim()
        .parse()
        .ok()
}

/// What the process asks the kernel for of transparent huge pages (`prctl(PR_SET_THP_DISABLE)`),
/// within what the system allows (`/sys/kernel/mm/transparent_hugepage/enabled`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HugePageRequest {
    /// As the system allows them: everywhere in `always` mode, where the process asks with
    /// `madvise(MADV_HUGEPAGE)` in `madvise` mode.
    Allow,
    /// Only where the process asks for them with `madvise`, whatever the system's mode.
    Advised,
    /// None, wherever the process asks.
    Never,
}

/// `PR_THP_DISABLE_EXCEPT_ADVISED` (Linux 6.18): with `PR_SET_THP_DISABLE`, the process keeps
/// the huge pages it asks for with `madvise`.
#[cfg(target_os = "linux")]
const PR_THP_DISABLE_EXCEPT_ADVISED: libc::c_ulong = 1 << 1;

/// Asks the kernel for `request` of transparent huge pages for the whole process, from its next
/// page faults and collapses on: those already huge stay so until freed. Returns whether the
/// kernel took it; `Advised` needs Linux 6.18.
#[cfg(target_os = "linux")]
pub(crate) fn request_huge_pages(request: HugePageRequest) -> bool {
    let (disable, flags): (libc::c_ulong, libc::c_ulong) = match request {
        HugePageRequest::Allow => (0, 0),
        HugePageRequest::Advised => (1, PR_THP_DISABLE_EXCEPT_ADVISED),
        HugePageRequest::Never => (1, 0),
    };
    // SAFETY: PR_SET_THP_DISABLE takes integers only.
    unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, disable, flags, 0, 0) == 0 }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn request_huge_pages(request: HugePageRequest) -> bool {
    request == HugePageRequest::Allow
}

/// Withdraws what the process asked for of transparent huge pages in its private anonymous memory
/// mapped so far (`madvise(MADV_NOHUGEPAGE)`), but for the ranges in `keep`: later faults there
/// take small pages and khugepaged collapses none of it. Returns how many mappings it covered.
#[cfg(target_os = "linux")]
pub(crate) fn withdraw_huge_page_advice(keep: &[(usize, usize)]) -> usize {
    let Ok(maps) = std::fs::read_to_string("/proc/self/maps") else {
        return 0;
    };
    let mut keep = keep.to_vec();
    keep.sort_unstable();
    anonymous_mappings(&maps)
        .filter(|&mapping| {
            uncovered(mapping, &keep).fold(false, |withdrawn, (start, end)| {
                // SAFETY: the range is mapped by this process; advice changes no contents, and
                // its failure leaves the range as it was.
                let done = unsafe {
                    libc::madvise(
                        start as *mut libc::c_void,
                        end - start,
                        libc::MADV_NOHUGEPAGE,
                    ) == 0
                };
                withdrawn || done
            })
        })
        .count()
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn withdraw_huge_page_advice(keep: &[(usize, usize)]) -> usize {
    let _ = keep;
    0
}

/// The parts of `range` that none of the ranges in `keep`, sorted, covers.
#[cfg_attr(all(target_os = "macos", not(test)), expect(dead_code))]
fn uncovered(
    (start, end): (usize, usize),
    keep: &[(usize, usize)],
) -> impl Iterator<Item = (usize, usize)> + '_ {
    let mut from = start;
    keep.iter()
        .filter(move |&&(kept_start, kept_end)| kept_start < end && kept_end > start)
        .map(Some)
        .chain([None])
        .filter_map(move |kept| {
            let (to, next) = kept.map_or((end, end), |&(kept_start, kept_end)| {
                (kept_start.max(from), kept_end.min(end))
            });
            let part = (from < to).then_some((from, to));
            from = from.max(next);
            part
        })
}

/// The process's anonymous memory in transparent huge pages (`AnonHugePages`), if the kernel
/// reports it. Reading it walks the process's page tables: once in a while only.
#[cfg(target_os = "linux")]
pub(crate) fn anonymous_huge_page_bytes() -> Option<usize> {
    let rollup = std::fs::read_to_string("/proc/self/smaps_rollup").ok()?;
    let kib: usize = rollup
        .lines()
        .find_map(|line| line.strip_prefix("AnonHugePages:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kib << 10)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn anonymous_huge_page_bytes() -> Option<usize> {
    None
}

/// The private, writable anonymous mappings in `maps` (`/proc/self/maps`), as address ranges: the
/// heap and what allocators map, not stacks or the kernel's own pages.
#[cfg_attr(all(target_os = "macos", not(test)), expect(dead_code))]
fn anonymous_mappings(maps: &str) -> impl Iterator<Item = (usize, usize)> + '_ {
    maps.lines().filter_map(|line| {
        let mut fields = line.split_whitespace();
        let (range, perms) = (fields.next()?, fields.next()?);
        let inode = fields.nth(2)?;
        let path = fields.next().unwrap_or("");
        let anonymous =
            inode == "0" && (path.is_empty() || path == "[heap]" || path.starts_with("[anon:"));
        if !(anonymous && perms.starts_with("rw") && perms.ends_with('p')) {
            return None;
        }
        let (start, end) = range.split_once('-')?;
        Some((
            usize::from_str_radix(start, 16).ok()?,
            usize::from_str_radix(end, 16).ok()?,
        ))
    })
}

/// The system's transparent huge pages, as the kernel reports them, for the log.
pub(crate) struct SystemHugePages {
    pub kernel: String,
    /// The mode: `always`, `madvise` or `never`.
    pub enabled: String,
    /// When faults compact memory to make a huge page.
    pub defrag: String,
    /// How many absent small pages khugepaged fills to collapse a range into a huge page.
    pub max_ptes_none: String,
}

impl SystemHugePages {
    pub(crate) fn read() -> Self {
        let read = |path: &str| {
            std::fs::read_to_string(path).map_or_else(
                |_| "unknown".to_string(),
                |text| {
                    // A mode file lists the modes with the selected one in brackets.
                    let text = text.trim();
                    text.split_whitespace()
                        .find_map(|mode| mode.strip_prefix('[')?.strip_suffix(']'))
                        .unwrap_or(text)
                        .to_string()
                },
            )
        };
        let thp = "/sys/kernel/mm/transparent_hugepage";
        Self {
            kernel: read("/proc/sys/kernel/osrelease"),
            enabled: read(&format!("{thp}/enabled")),
            defrag: read(&format!("{thp}/defrag")),
            max_ptes_none: read(&format!("{thp}/khugepaged/max_ptes_none")),
        }
    }
}

/// The process's resident memory: from `/proc/self/status` on Linux, from `proc_pid_rusage` on
/// macOS.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProcessMemory {
    pub resident: usize,
    /// What is not mapped from files.
    pub anonymous: usize,
    /// Anonymous memory that the kernel swapped out, on Linux. The macOS footprint counts it in
    /// `anonymous`.
    pub swapped: usize,
}

impl ProcessMemory {
    /// The anonymous memory that the process holds, resident or swapped out. Under memory
    /// pressure the kernel swaps out anonymous pages rather than refuse them, so the resident
    /// part alone stays below a limit that the process has passed.
    pub(crate) fn charged(&self) -> usize {
        self.anonymous.saturating_add(self.swapped)
    }

    #[cfg(not(target_os = "macos"))]
    pub(crate) fn read() -> Option<Self> {
        Self::parse(&std::fs::read_to_string("/proc/self/status").ok()?)
    }

    /// The resident size, and as its anonymous part the physical footprint: what the kernel
    /// charges the process, which leaves out clean pages mapped from files. The footprint also
    /// counts compressed and swapped pages, so it is capped at the resident size.
    #[cfg(target_os = "macos")]
    pub(crate) fn read() -> Option<Self> {
        let pid = libc::c_int::try_from(std::process::id()).ok()?;
        let mut info = std::mem::MaybeUninit::<libc::rusage_info_v2>::zeroed();
        // SAFETY: `info` is a `rusage_info_v2`, the struct that the `RUSAGE_INFO_V2` flavor
        // writes, and it is read only after the call reports that it wrote it.
        let info = unsafe {
            if libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V2, info.as_mut_ptr().cast()) != 0 {
                return None;
            }
            info.assume_init()
        };
        let resident = usize::try_from(info.ri_resident_size).ok()?;
        let footprint = usize::try_from(info.ri_phys_footprint).ok()?;
        Some(Self {
            resident,
            anonymous: footprint.min(resident),
            swapped: 0,
        })
    }

    #[cfg_attr(target_os = "macos", expect(dead_code))]
    fn parse(status: &str) -> Option<Self> {
        let field = |name: &str| -> Option<usize> {
            let kib: usize = status
                .lines()
                .find_map(|line| line.strip_prefix(name))?
                .split_whitespace()
                .next()?
                .parse()
                .ok()?;
            Some(kib << 10)
        };
        Some(Self {
            resident: field("VmRSS:")?,
            anonymous: field("RssAnon:")?,
            // Kernels without swap support leave the field out.
            swapped: field("VmSwap:").unwrap_or(0),
        })
    }
}

/// Whether `path` lies on a file system held in memory (tmpfs or ramfs).
pub(crate) fn held_in_memory(path: &Path) -> bool {
    let (Ok(path), Ok(mounts)) = (
        path.canonicalize(),
        std::fs::read_to_string("/proc/self/mounts"),
    ) else {
        return false;
    };
    mount_held_in_memory(&mounts, &path)
}

/// Whether the mount in `mounts` (as `/proc/self/mounts` lists them) that holds `path` is a file
/// system held in memory: the mount with the longest mount point that `path` starts with.
fn mount_held_in_memory(mounts: &str, path: &Path) -> bool {
    mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let (_, point, kind) = (fields.next()?, fields.next()?, fields.next()?);
            Some((point, kind))
        })
        .filter(|(point, _)| path.starts_with(point))
        .max_by_key(|(point, _)| point.len())
        .is_some_and(|(_, kind)| matches!(kind, "tmpfs" | "ramfs"))
}

/// The bytes that the file system holding `path` has free for the server, and its device.
pub(crate) fn free_space(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let device = std::fs::metadata(path).ok()?.dev();
    let stat = rustix::fs::statvfs(path).ok()?;
    Some((device, stat.f_bavail.saturating_mul(stat.f_frsize)))
}

/// The size of the file system that holds `path`, and the space it has free for this process.
pub(crate) fn file_system_space(path: &Path) -> Option<(u64, u64)> {
    let stat = rustix::fs::statvfs(path).ok()?;
    Some((
        stat.f_blocks.saturating_mul(stat.f_frsize),
        stat.f_bavail.saturating_mul(stat.f_frsize),
    ))
}

/// The disk space that the files under `path` take, and its file system's device.
pub(crate) fn disk_usage(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let device = std::fs::metadata(path).ok()?.dev();
    let mut bytes = 0u64;
    let mut pending = vec![path.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            if metadata.is_dir() {
                pending.push(entry.path());
            } else {
                bytes = bytes.saturating_add(metadata.blocks().saturating_mul(512));
            }
        }
    }
    Some((device, bytes))
}

/// The host's name, or a name made of the process id when it cannot be read.
pub(crate) fn host_name() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|name| name.trim().to_string())
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| format!("worker-{}", std::process::id()))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn waiting_for_the_executable_ends_when_it_is_read_and_has_a_limit() {
        let limit = Duration::from_secs(2);
        let started = tokio::time::Instant::now();
        // Every reader drops its end when it is done, or could not start.
        let (reading, finished) = tokio::sync::mpsc::channel(1);
        drop(reading);
        Preload(Some(finished)).finished(limit).await;
        Preload(None).finished(limit).await;
        assert_eq!(started.elapsed(), Duration::ZERO);
        let (_reading, finished) = tokio::sync::mpsc::channel(1);
        Preload(Some(finished)).finished(limit).await;
        assert!(started.elapsed() >= limit);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn readers_share_the_blocks_of_a_file_and_stop_at_its_end() {
        let file = tempfile::tempfile().unwrap();
        file.set_len(2 * PRELOAD_BLOCK + 5).unwrap();
        let blocks = blocks(vec![0..2 * PRELOAD_BLOCK + 5, 7..8]);
        assert_eq!(blocks.len(), 4);
        assert_eq!(blocks[2], 2 * PRELOAD_BLOCK..2 * PRELOAD_BLOCK + 5);
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| read_blocks(&file, &blocks, &next).unwrap());
            }
        });
        // Each of the 4 blocks is taken once, and each reader then finds none left.
        assert_eq!(next.into_inner(), 4 + 3);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_executable_is_read_once_the_preload_finishes() {
        let mut finished = preload_executable().0.unwrap();
        assert_eq!(finished.recv().await, None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn code_outside_of_the_ordered_part_is_read_last() {
        let maps = "\
55d0a0000000-55d0a2000000 r--p 00000000 08:01 42 /usr/bin/lakeserve
55d0a2001000-55d0aa001000 r-xp 02000000 08:01 42 /usr/bin/lakeserve
55d0aa002000-55d0aa100000 rw-p 0a000000 08:01 42 /usr/bin/lakeserve
";
        let ordered = 0x55d0_a300_1000..0x55d0_a500_1000;
        let rest = rarely_run_code(maps, Some(ordered));
        assert_eq!(rest, [0x200_0000..0x300_0000, 0x500_0000..0xa00_0000]);
        assert_eq!(
            without(0..0xa10_0000, &rest),
            [
                0..0x200_0000,
                0x300_0000..0x500_0000,
                0xa00_0000..0xa10_0000
            ]
        );
        // At the very front of the code.
        let rest = rarely_run_code(maps, Some(0x55d0_a200_1000..0x55d0_a300_1000));
        assert_eq!(rest, vec![0x300_0000..0xa00_0000; 1]);
        // Not ordered, or not found: the whole file is read first.
        assert!(rarely_run_code(maps, None).is_empty());
        assert!(rarely_run_code(maps, Some(1..2)).is_empty());
        assert_eq!(without(0..7, &[]), vec![0..7; 1]);
        // This test's own executable is not ordered, and its marks are two functions.
        assert_eq!(ordered_code(), None);
        assert_ne!(
            lakeserve_ordered_code_begins(),
            lakeserve_ordered_code_ends()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_tables_for_unwinding_are_found() {
        let file = std::fs::File::open("/proc/self/exe").unwrap();
        let tables = unwind_tables(&file).unwrap().unwrap();
        assert!(tables.end <= file.metadata().unwrap().len());
        // A test has more than a function to unwind.
        assert!(tables.end - tables.start > 10_000, "{tables:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_table_of_file_descriptors_grows_once_to_hold_those_reserved() {
        let size = || {
            let status = std::fs::read_to_string("/proc/self/status").unwrap();
            status
                .lines()
                .find_map(|line| line.strip_prefix("FDSize:"))
                .and_then(|size| size.trim().parse::<u64>().ok())
                .unwrap()
        };
        let wanted = (size() * 4).min(open_file_limit().unwrap_or(u64::MAX));
        reserve_file_descriptors(wanted);
        assert!(size() >= wanted, "{} < {wanted}", size());
    }

    #[test]
    fn a_cgroup_limit_below_physical_memory_bounds_the_memory() {
        const GIB: u64 = 1 << 30;
        let meminfo = "MemTotal:       67108864 kB\nMemFree:        1048576 kB\n";
        let limits = |dir: &str| match dir {
            "/system.slice/lakeserve.service" => Some("max\n".to_string()),
            "/system.slice" => Some(format!("{}\n", 8 * GIB)),
            "" => Some(format!("{}\n", 16 * GIB)),
            _ => None,
        };
        let limit = cgroup_memory_limit("0::/system.slice/lakeserve.service\n", limits);
        assert_eq!(limit, Some(8 * GIB));
        assert_eq!(memory_bytes_within(Some(meminfo), limit), 8 * GIB);
        // Without a limit, physical memory.
        assert_eq!(
            cgroup_memory_limit("0::/\n", |_| Some("max".to_string())),
            None
        );
        assert_eq!(memory_bytes_within(Some(meminfo), None), 64 * GIB);
    }

    #[test]
    fn file_refaults_are_read_from_memory_stat() {
        let stat = "workingset_refault_anon 3\nworkingset_refault_file 1234\npgsteal_kswapd 7\npgsteal 9\n";
        assert_eq!(counter(stat, "workingset_refault_file"), Some(1234));
        assert_eq!(counter(stat, "pgsteal"), Some(9));
        assert_eq!(counter(stat, "pgsteal_file"), None);
        assert_eq!(file_reclaim().is_some(), cfg!(target_os = "linux"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_process_asks_for_huge_pages_as_requested() {
        // SAFETY: PR_GET_THP_DISABLE takes integers only.
        let disabled = || unsafe { libc::prctl(libc::PR_GET_THP_DISABLE, 0, 0, 0, 0) };
        assert!(request_huge_pages(HugePageRequest::Never));
        assert_eq!(disabled(), 1);
        if request_huge_pages(HugePageRequest::Advised) {
            assert_eq!(disabled(), 1 | PR_THP_DISABLE_EXCEPT_ADVISED as libc::c_int);
        }
        assert!(request_huge_pages(HugePageRequest::Allow));
        assert_eq!(disabled(), 0);
    }

    #[test]
    fn anonymous_mappings_are_the_private_writable_ones_without_files() {
        let maps = "\
00400000-00452000 r-xp 00000000 08:02 173521 /usr/bin/lakeserve
7f0000000000-7f0000400000 rw-p 00000000 00:00 0 
7f0000400000-7f0000600000 rw-p 00000000 00:00 0 [heap]
7f0000600000-7f0000800000 rw-s 00000000 00:01 4242 /dev/shm/x
7f0000800000-7f0000a00000 ---p 00000000 00:00 0 
7ffd00000000-7ffd00021000 rw-p 00000000 00:00 0 [stack]
7f0000a00000-7f0000c00000 rw-p 00000000 00:00 0 [anon:mimalloc]
";
        let found: Vec<_> = anonymous_mappings(maps).collect();
        assert_eq!(
            found,
            [
                (0x7f00_0000_0000, 0x7f00_0040_0000),
                (0x7f00_0040_0000, 0x7f00_0060_0000),
                (0x7f00_00a0_0000, 0x7f00_00c0_0000),
            ]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn withdrawn_advice_marks_the_process_s_anonymous_memory() {
        let mut memory = vec![0u8; 8 << 20];
        let start = memory.as_mut_ptr() as usize;
        assert!(withdraw_huge_page_advice(&[]) > 0);
        // The mapping that holds the vector now refuses huge pages (`nh` in its flags).
        let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
        let mut covering = false;
        let mut flags = None;
        for line in smaps.lines() {
            if let Some((range, _)) = line.split_once(' ')
                && let Some((from, to)) = range.split_once('-')
                && let (Ok(from), Ok(to)) = (
                    usize::from_str_radix(from, 16),
                    usize::from_str_radix(to, 16),
                )
            {
                covering = from <= start && start < to;
            } else if covering && let Some(vm_flags) = line.strip_prefix("VmFlags:") {
                flags = Some(vm_flags.to_string());
            }
        }
        assert!(flags.unwrap().split_whitespace().any(|flag| flag == "nh"));
        drop(memory);
    }

    #[test]
    fn advice_is_withdrawn_around_the_ranges_kept() {
        let parts = |range, keep: &[(usize, usize)]| uncovered(range, keep).collect::<Vec<_>>();
        assert_eq!(parts((10, 20), &[]), [(10, 20)]);
        assert_eq!(parts((10, 20), &[(0, 5), (25, 30)]), [(10, 20)]);
        assert_eq!(
            parts((10, 20), &[(12, 14), (16, 18)]),
            [(10, 12), (14, 16), (18, 20)]
        );
        assert_eq!(parts((10, 20), &[(5, 12), (18, 25)]), [(12, 18)]);
        assert_eq!(parts((10, 20), &[(10, 20)]), []);
        assert_eq!(parts((10, 20), &[(0, 30)]), []);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn huge_page_bytes_are_read() {
        assert!(anonymous_huge_page_bytes().is_some());
    }

    #[test]
    fn the_system_s_huge_pages_are_read() {
        let system = SystemHugePages::read();
        assert!(!system.kernel.is_empty());
        assert!(!system.enabled.contains('['));
    }

    #[test]
    fn process_memory_is_read() {
        let memory = ProcessMemory::read().unwrap();
        assert!(memory.anonymous > 0 && memory.anonymous <= memory.resident);
        assert!(memory.charged() >= memory.anonymous);
    }

    #[test]
    fn swapped_out_anonymous_memory_is_charged() {
        let status = "VmRSS:\t  24014864 kB\nRssAnon:\t  23948432 kB\nRssFile:\t     66432 kB\nVmSwap:\t   9703232 kB\n";
        let memory = ProcessMemory::parse(status).unwrap();
        assert_eq!(memory.anonymous, 23_948_432 << 10);
        assert_eq!(memory.swapped, 9_703_232 << 10);
        assert_eq!(memory.charged(), (23_948_432 + 9_703_232) << 10);
        let without_swap = ProcessMemory::parse("VmRSS:\t 2048 kB\nRssAnon:\t 1024 kB\n").unwrap();
        assert_eq!(without_swap.charged(), 1024 << 10);
    }

    #[test]
    fn a_path_is_held_in_memory_by_the_deepest_mount_that_holds_it() {
        let mounts = "\
/dev/nvme0n1p1 / xfs rw,noatime 0 0
tmpfs /tmp tmpfs rw,nosuid,nodev 0 0
/dev/nvme1n1 /tmp/disk ext4 rw 0 0
none /mnt/ram ramfs rw 0 0
";
        assert!(!mount_held_in_memory(mounts, Path::new("/home/user/spill")));
        assert!(mount_held_in_memory(mounts, Path::new("/tmp")));
        assert!(mount_held_in_memory(mounts, Path::new("/tmp/spill")));
        assert!(!mount_held_in_memory(mounts, Path::new("/tmp/disk/spill")));
        assert!(mount_held_in_memory(mounts, Path::new("/mnt/ram/spill")));
        // Mount points match whole path components.
        assert!(!mount_held_in_memory(mounts, Path::new("/tmpdir")));
    }
}
