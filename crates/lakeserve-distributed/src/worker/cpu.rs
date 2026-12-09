//! How busy a worker's CPU is, for the coordinators' placement of fan-out stages: the share of its
//! CPU time that was busy, and of that what this process used, each an exponential average over
//! [`AVERAGE`] of what the kernel counts between samples. Busy time counts everything that shares
//! the CPU, other programs and other coordinators' queries as well as this coordinator's, and a
//! slow host is busy longer for the same work.
//!
//! Busy time stops at all of the CPU, however much more wants it. Where the kernel counts how long
//! runnable tasks waited for a CPU (`/proc/schedstat`), the worker also reports its demand
//! ([`CpuBusy::demand_permille`]): the busy share plus the tasks that waited, per core, as the
//! load average counts them. Below saturation it is about the busy share; beyond, it goes on
//! growing with what wants the CPU. Another program that keeps cores busy shows mostly in this
//! process's threads' waits (`/proc/self/task`): its tasks keep their CPUs while this process's
//! wake to find them taken. Other processes' waits count as far as this process's threads wait
//! alike, so that a job of lower weight, which yields to them, does not.
//!
//! The CPU is the host's, from `/proc/stat`, unless a cgroup (v2) quota limits this process: then
//! it is the quota, and busy time is the cgroup's usage (`cpu.stat`), so that a worker in a
//! container that uses up its limit on an idle host reads as busy. Under a quota the demand is this
//! process's threads' waits, throttled ones too, per core of the quota.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The time constant of the averages.
const AVERAGE: Duration = Duration::from_secs(2);

/// The least time between two readings of the counters: reports may go out every few
/// milliseconds, and the averages need no finer samples.
const MIN_SAMPLE: Duration = Duration::from_millis(250);

/// The least share of the run queues' running time this process's threads must take for how long
/// they wait to tell whether other programs' waiting tasks would hold them back: below it, they
/// count as if they did.
const ALIKE_RUN: f64 = 0.05;

/// The most demand a worker reports, as a share of its CPU: past twice its CPU, a worker sheds all
/// it may anyway, and a lumpy reading (the kernel counts a wait when it ends) moves less.
const MAX_DEMAND: f64 = 2.0;

/// What [`CpuSampler::sample`] reports: shares of the worker's CPU time, in thousandths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CpuBusy {
    pub(crate) busy_permille: u32,
    pub(crate) process_permille: u32,
    /// The busy share plus the runnable tasks that waited for a CPU, per core, at most
    /// [`MAX_DEMAND`]; `None` where the kernel does not count waits.
    pub(crate) demand_permille: Option<u32>,
}

/// The CPU times counted at one moment, in microseconds.
#[derive(Debug, Clone, Copy)]
struct Ticks {
    /// The CPU time there was, busy or not.
    total: u64,
    /// The busy CPU time: not idle and not waiting for I/O, or the cgroup's usage.
    busy: u64,
    /// This process's user and system time.
    process: u64,
    /// The run queues' counts, where the kernel keeps them.
    waits: Option<Waits>,
    at: Instant,
}

/// What the kernel's run queues counted, in nanoseconds, summed so that each only grows
/// ([`Counters`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Waits {
    /// The time the CPUs ran tasks.
    ran: u64,
    /// The time runnable tasks waited for a CPU, all of them.
    all: u64,
    /// The time this process's threads ran, and waited.
    own_ran: u64,
    own: u64,
}

/// Each CPU's, or each thread's, time running and time waiting to run, in nanoseconds, by id.
type Counts = HashMap<u64, (u64, u64)>;

/// The run queues' counts at one moment: all of them by CPU, if this process's CPU is the host's,
/// and this process's by thread.
type RunQueues = (Option<Counts>, Counts);

/// Sums of counters kept per CPU or per thread, which come and go: each reading adds what the
/// counters read before have grown by and, for threads, which start at zero, new threads' whole
/// counts. A CPU that comes online counts from its second reading.
#[derive(Debug, Default)]
struct Counters {
    last: Counts,
    sums: (u64, u64),
    read: bool,
}

impl Counters {
    fn add(&mut self, now: Counts, new_from_zero: bool) -> (u64, u64) {
        for (id, &(ran, waited)) in &now {
            let (ran_before, waited_before) = match self.last.get(id) {
                Some(&before) => before,
                None if new_from_zero && self.read => (0, 0),
                None => continue,
            };
            self.sums.0 += ran.saturating_sub(ran_before);
            self.sums.1 += waited.saturating_sub(waited_before);
        }
        self.last = now;
        self.read = true;
        self.sums
    }
}

/// The averaged shares since the first sample.
#[derive(Debug, Clone, Copy)]
struct Average {
    busy: f64,
    process: f64,
    /// The tasks that waited, per core, while both readings of each sample had the run queues'
    /// counts.
    queued: Option<f64>,
}

/// Averages of how busy the CPU is, sampled at most every [`MIN_SAMPLE`].
#[derive(Debug, Default)]
pub(crate) struct CpuSampler {
    last: Option<Ticks>,
    average: Option<Average>,
    /// Where this process's CPU limit is, found at the first sample.
    source: Option<Source>,
    cpus: Counters,
    threads: Counters,
}

impl CpuSampler {
    /// Samples the counters now, unless they were read less than [`MIN_SAMPLE`] ago, and
    /// returns the averages; `None` where the counters cannot be read, or before two samples.
    pub(crate) fn sample(&mut self) -> Option<CpuBusy> {
        let now = Instant::now();
        if self
            .last
            .is_some_and(|last| now.saturating_duration_since(last.at) < MIN_SAMPLE)
        {
            return self.busy();
        }
        let source = self.source.get_or_insert_with(Source::find);
        let (mut ticks, counts) = source.read(now)?;
        ticks.waits = counts.map(|(cpus, threads)| {
            let (own_ran, own) = self.threads.add(threads, true);
            // Under a quota, this process's threads are all that run on its CPU.
            let (ran, all) = cpus.map_or((own_ran, own), |cpus| self.cpus.add(cpus, false));
            Waits {
                ran,
                all,
                own_ran,
                own,
            }
        });
        self.advance(ticks)
    }

    fn busy(&self) -> Option<CpuBusy> {
        let average = self.average?;
        let permille = |share: f64| (share * 1000.0).round() as u32;
        Some(CpuBusy {
            busy_permille: permille(average.busy),
            process_permille: permille(average.process),
            demand_permille: average
                .queued
                .map(|queued| permille((average.busy + queued).min(MAX_DEMAND))),
        })
    }

    fn advance(&mut self, now: Ticks) -> Option<CpuBusy> {
        let last = self.last.replace(now)?;
        let total = now.total.checked_sub(last.total)?;
        if total > 0 {
            let busy_time = now.busy.saturating_sub(last.busy);
            let busy = busy_time as f64 / total as f64;
            let process = now.process.saturating_sub(last.process) as f64 / total as f64;
            let (busy, process) = (busy.clamp(0.0, 1.0), process.clamp(0.0, 1.0));
            let queued = queued(last.waits, now.waits, busy_time, total);
            let elapsed = now.at.saturating_duration_since(last.at).as_secs_f64();
            let keep = (-elapsed / AVERAGE.as_secs_f64()).exp();
            let follow = |average: f64, sample: f64| sample + (average - sample) * keep;
            self.average = Some(match self.average {
                Some(average) => Average {
                    busy: follow(average.busy, busy),
                    process: follow(average.process, process),
                    queued: match (average.queued, queued) {
                        (Some(average), Some(queued)) => Some(follow(average, queued)),
                        (_, queued) => queued,
                    },
                },
                None => Average {
                    busy,
                    process,
                    queued,
                },
            });
        }
        self.busy()
    }
}

/// The latest averages of a [`CpuSampler`] that samples every [`MIN_SAMPLE`] on a thread of its
/// own, for the reports to every coordinator to read: reading the counters of a few hundred
/// threads takes about a millisecond, which the tasks of the runtime the reports run on, the
/// exchanges between workers among them, should not wait for. The thread ends once the watch is
/// dropped.
#[derive(Debug)]
pub(crate) struct CpuWatch(Arc<Mutex<Option<CpuBusy>>>);

impl CpuWatch {
    pub(crate) fn start() -> Self {
        let latest = Arc::new(Mutex::new(None));
        let watched = Arc::downgrade(&latest);
        let spawned = std::thread::Builder::new()
            .name("lakeserve-cpu".into())
            .spawn(move || {
                let mut sampler = CpuSampler::default();
                while let Some(latest) = watched.upgrade() {
                    let busy = sampler.sample();
                    *latest.lock().unwrap_or_else(PoisonError::into_inner) = busy;
                    drop(latest);
                    std::thread::sleep(MIN_SAMPLE);
                }
            });
        if let Err(error) = spawned {
            log::warn!("placement: the worker reports no CPU load: {error}");
        }
        Self(latest)
    }

    /// The averages as last sampled; `None` before two samples, or where the counters cannot be
    /// read.
    pub(crate) fn latest(&self) -> Option<CpuBusy> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The runnable tasks that waited for a CPU between two readings, per core: the time they waited
/// over the `total` CPU time there was (microseconds), at most [`MAX_DEMAND`]. Other processes'
/// tasks count only as far as this process's threads wait as long for each moment they run as
/// tasks do on the whole ([`ALIKE_RUN`]): a job of lower weight, niced, idle-class or in a cgroup
/// of less weight, waits long while it takes the CPU only as this process leaves it. `None` unless
/// both readings have the run queues' counts, and if the CPUs were `busy` while the run queues
/// counted nothing: counters a kernel shows but does not keep.
fn queued(last: Option<Waits>, now: Option<Waits>, busy: u64, total: u64) -> Option<f64> {
    let (last, now) = (last?, now?);
    let ran = now.ran.saturating_sub(last.ran);
    if ran == 0 && busy > 0 {
        return None;
    }
    let all = now.all.saturating_sub(last.all);
    let own_ran = now.own_ran.saturating_sub(last.own_ran);
    let own = now.own.saturating_sub(last.own).min(all);
    let alike = match own_ran as f64 >= ran as f64 * ALIKE_RUN && all > 0 {
        true => ((own as f64 / own_ran as f64) / (all as f64 / ran as f64)).min(1.0),
        false => 1.0,
    };
    let waited = own as f64 + (all - own) as f64 * alike;
    // Nanoseconds against microseconds.
    Some((waited / 1000.0 / total as f64).clamp(0.0, MAX_DEMAND))
}

/// The kernel's clock ticks per second in `/proc`, `USER_HZ`, which Linux fixes at 100 on every
/// architecture it reports to user space.
#[cfg(target_os = "linux")]
const USER_HZ: u64 = 100;

/// Where the CPU time comes from: the host's, or a cgroup's within its quota.
#[derive(Debug, Clone, PartialEq)]
enum Source {
    Host,
    /// The `cpu.stat` of this process's cgroup, and the cores its tightest quota allows.
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    Cgroup {
        stat: String,
        cores: f64,
    },
}

impl Source {
    #[cfg(target_os = "linux")]
    fn find() -> Self {
        let Ok(cgroups) = std::fs::read_to_string("/proc/self/cgroup") else {
            return Self::Host;
        };
        let Some(path) = cgroup_path(&cgroups) else {
            return Self::Host;
        };
        let root = std::path::Path::new("/sys/fs/cgroup");
        let own = root.join(path.trim_start_matches('/'));
        // The tightest quota of the cgroup and its ancestors limits the process.
        let cores = own
            .ancestors()
            .take_while(|dir| dir.starts_with(root))
            .filter_map(|dir| std::fs::read_to_string(dir.join("cpu.max")).ok())
            .filter_map(|max| quota_cores(&max))
            .fold(None, |least: Option<f64>, cores| {
                Some(least.map_or(cores, |least| least.min(cores)))
            });
        match cores {
            Some(cores) if own.join("cpu.stat").exists() => Self::Cgroup {
                stat: own.join("cpu.stat").to_string_lossy().into_owned(),
                cores,
            },
            _ => Self::Host,
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn find() -> Self {
        Self::Host
    }

    /// The CPU times now, with this process's run queue counts by thread and, if the CPU is the
    /// host's, the run queues' by CPU, where the kernel keeps them.
    #[cfg(target_os = "linux")]
    fn read(&self, at: Instant) -> Option<(Ticks, Option<RunQueues>)> {
        use std::io::BufRead;
        let own = std::fs::read_to_string("/proc/self/stat").ok()?;
        let process = parse_self_stat(&own)? * (1_000_000 / USER_HZ);
        match self {
            Self::Host => {
                let mut line = String::new();
                std::io::BufReader::new(std::fs::File::open("/proc/stat").ok()?)
                    .read_line(&mut line)
                    .ok()?;
                let (total, busy) = parse_stat(&line)?;
                let ticks = Ticks {
                    total: total * (1_000_000 / USER_HZ),
                    busy: busy * (1_000_000 / USER_HZ),
                    process,
                    waits: None,
                    at,
                };
                Some((ticks, read_waits(true)))
            }
            Self::Cgroup { stat, cores } => {
                let usage = parse_cpu_stat(&std::fs::read_to_string(stat).ok()?)?;
                // The CPU time the quota allows since an arbitrary origin, as it advances with
                // the clock.
                let since = at.saturating_duration_since(*ORIGIN).as_micros();
                let total = (since as f64 * cores) as u64;
                let ticks = Ticks {
                    total,
                    busy: usage,
                    process,
                    waits: None,
                    at,
                };
                Some((ticks, read_waits(false)))
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn read(&self, _at: Instant) -> Option<(Ticks, Option<RunQueues>)> {
        None
    }
}

/// This process's run queue counts by thread (`/proc/self/task/*/schedstat`) and, for the `host`,
/// the run queues' by CPU (`/proc/schedstat`); `None` where the kernel does not show them.
#[cfg(target_os = "linux")]
fn read_waits(host: bool) -> Option<RunQueues> {
    let cpus = match host {
        true => Some(parse_schedstat(
            &std::fs::read_to_string("/proc/schedstat").ok()?,
        )?),
        false => None,
    };
    let mut threads = Counts::new();
    for entry in std::fs::read_dir("/proc/self/task").ok()?.flatten() {
        let Some(tid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
        else {
            continue;
        };
        // A thread that ended since the listing has no file left.
        let Ok(stat) = std::fs::read_to_string(entry.path().join("schedstat")) else {
            continue;
        };
        if let Some(counts) = parse_task_schedstat(&stat) {
            threads.insert(tid, counts);
        }
    }
    Some((cpus, threads))
}

/// Each CPU's time running tasks and time tasks waited on its run queue (`rq_cpu_time` and
/// `run_delay`, nanoseconds), by CPU, from `/proc/schedstat`; `None` for a version whose CPU lines
/// may differ from those of 15 to 17, which kept them.
#[cfg(any(test, target_os = "linux"))]
fn parse_schedstat(text: &str) -> Option<Counts> {
    let mut lines = text.lines();
    let version: u32 = lines
        .next()?
        .strip_prefix("version ")?
        .trim()
        .parse()
        .ok()?;
    (15..=17).contains(&version).then_some(())?;
    let mut cpus = Counts::new();
    for line in lines {
        let mut fields = line.split_ascii_whitespace();
        let Some(id) = fields.next().and_then(|name| name.strip_prefix("cpu")) else {
            continue;
        };
        let values: Vec<u64> = fields
            .map(|field| field.parse().ok())
            .collect::<Option<_>>()?;
        // yld_count, a legacy zero, sched_count, sched_goidle, ttwu_count, ttwu_local,
        // rq_cpu_time, run_delay, pcount.
        cpus.insert(id.parse().ok()?, (*values.get(6)?, *values.get(7)?));
    }
    (!cpus.is_empty()).then_some(cpus)
}

/// A thread's time on a CPU and time waiting on a run queue, in nanoseconds, from its
/// `schedstat`.
#[cfg(any(test, target_os = "linux"))]
fn parse_task_schedstat(stat: &str) -> Option<(u64, u64)> {
    let mut fields = stat.split_ascii_whitespace();
    Some((fields.next()?.parse().ok()?, fields.next()?.parse().ok()?))
}

/// The origin of the CPU time a cgroup's quota allows.
#[cfg(target_os = "linux")]
static ORIGIN: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

/// The path of this process's cgroup v2 in `/proc/self/cgroup` (the `0::` line).
#[cfg(any(test, target_os = "linux"))]
fn cgroup_path(cgroups: &str) -> Option<&str> {
    cgroups.lines().find_map(|line| line.strip_prefix("0::"))
}

/// The cores a `cpu.max` (`QUOTA PERIOD`, or `max PERIOD` without a limit) allows.
#[cfg(any(test, target_os = "linux"))]
fn quota_cores(max: &str) -> Option<f64> {
    let mut fields = max.split_ascii_whitespace();
    let quota: f64 = fields.next()?.parse().ok()?;
    let period: f64 = fields.next()?.parse().ok()?;
    (quota > 0.0 && period > 0.0).then(|| quota / period)
}

/// The cgroup's CPU usage in microseconds, from its `cpu.stat`.
#[cfg(any(test, target_os = "linux"))]
fn parse_cpu_stat(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|line| line.strip_prefix("usage_usec "))?
        .trim()
        .parse()
        .ok()
}

/// All CPUs' total and busy ticks from the `cpu` line of `/proc/stat`. Guest time is already in
/// user time, so only the first eight fields count.
#[cfg(any(test, target_os = "linux"))]
fn parse_stat(line: &str) -> Option<(u64, u64)> {
    let mut fields = line.split_ascii_whitespace();
    (fields.next()? == "cpu").then_some(())?;
    let values: Vec<u64> = fields
        .take(8)
        .map(|f| f.parse().ok())
        .collect::<Option<_>>()?;
    (values.len() >= 5).then_some(())?;
    let total: u64 = values.iter().sum();
    let idle = values[3] + values[4];
    Some((total, total.saturating_sub(idle)))
}

/// This process's user and system ticks from `/proc/self/stat`, whose second field, the command
/// name in parentheses, may hold spaces.
#[cfg(any(test, target_os = "linux"))]
fn parse_self_stat(stat: &str) -> Option<u64> {
    let rest = &stat[stat.rfind(')')? + 1..];
    // Fields after the name, from the third (state): utime and stime are the 14th and 15th.
    let mut fields = rest.split_ascii_whitespace().skip(11);
    let utime: u64 = fields.next()?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some(utime + stime)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn proc_and_cgroup_files_parse() {
        let (total, busy) = parse_stat("cpu  100 5 50 800 40 3 2 0 10 0").unwrap();
        assert_eq!(total, 1000);
        assert_eq!(busy, 160);
        assert!(parse_stat("intr 1 2 3").is_none());
        let own =
            "1234 (lake serve) S 1 1234 1234 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 8 0 1 2 3";
        assert_eq!(parse_self_stat(own), Some(300));
        assert_eq!(
            cgroup_path("1:name=systemd:/x\n0::/system.slice/lakeserve.service\n"),
            Some("/system.slice/lakeserve.service")
        );
        assert_eq!(quota_cores("max 100000\n"), None);
        assert_eq!(quota_cores("400000 100000\n"), Some(4.0));
        assert_eq!(
            parse_cpu_stat("usage_usec 123456\nuser_usec 100000\nsystem_usec 23456\n"),
            Some(123456)
        );
    }

    #[test]
    fn run_queue_files_parse() {
        let schedstat = "version 17\ntimestamp 4294863509\n\
                         cpu0 0 0 0 0 0 0 916460618 164630729 4896\n\
                         domain0 MC 0000ffff 1 2 3\n\
                         cpu1 0 0 0 0 0 0 1000 20 7\n";
        let cpus = parse_schedstat(schedstat).unwrap();
        assert_eq!(cpus.len(), 2);
        assert_eq!(cpus[&0], (916_460_618, 164_630_729));
        assert_eq!(cpus[&1], (1000, 20));
        // Versions whose CPU lines may differ, and files without CPU lines, count nothing.
        assert!(parse_schedstat(&schedstat.replace("version 17", "version 18")).is_none());
        assert!(parse_schedstat(&schedstat.replace("version 17", "version 14")).is_none());
        assert!(parse_schedstat("version 15\ntimestamp 1\n").is_none());
        assert!(parse_schedstat("version 15\ncpu0 1 2 3\n").is_none());
        assert_eq!(
            parse_task_schedstat("386081 1200 1\n"),
            Some((386_081, 1200))
        );
        assert!(parse_task_schedstat("386081\n").is_none());
    }

    #[test]
    fn counters_sum_what_cpus_and_threads_that_come_and_go_add() {
        let counts = |pairs: &[(u64, u64, u64)]| -> Counts {
            pairs
                .iter()
                .map(|&(id, ran, waited)| (id, (ran, waited)))
                .collect()
        };
        let mut threads = Counters::default();
        // The first reading is the origin.
        assert_eq!(
            threads.add(counts(&[(1, 100, 10), (2, 50, 5)]), true),
            (0, 0)
        );
        // Thread 2 ended, 3 started since: all of 3's time counts, none of 2's.
        assert_eq!(
            threads.add(counts(&[(1, 130, 12), (3, 40, 4)]), true),
            (70, 6)
        );
        let mut cpus = Counters::default();
        assert_eq!(cpus.add(counts(&[(0, 100, 10)]), false), (0, 0));
        // A CPU that comes online counts from its next reading, one that goes offline no more.
        assert_eq!(
            cpus.add(counts(&[(0, 150, 20), (1, 900, 90)]), false),
            (50, 10)
        );
        assert_eq!(cpus.add(counts(&[(1, 1000, 95)]), false), (150, 15));
    }

    fn ticks(start: Instant, millis: u64, total: u64, busy: u64, waits: Option<Waits>) -> Ticks {
        Ticks {
            total,
            busy,
            process: 0,
            waits,
            at: start + Duration::from_millis(millis),
        }
    }

    #[test]
    fn busy_shares_average_over_seconds() {
        let start = Instant::now();
        let ticks = |seconds: u64, total, busy, process| Ticks {
            total,
            busy,
            process,
            waits: None,
            at: start + Duration::from_secs(seconds),
        };
        let mut sampler = CpuSampler::default();
        assert_eq!(sampler.advance(ticks(0, 0, 0, 0)), None);
        // Half busy, a quarter of it this process's.
        let first = sampler.advance(ticks(1, 1000, 500, 250)).unwrap();
        assert_eq!(
            first,
            CpuBusy {
                busy_permille: 500,
                process_permille: 250,
                demand_permille: None,
            }
        );
        // Fully busy for a long while: the average follows.
        let mut last = first;
        for s in 2..30 {
            last = sampler
                .advance(ticks(s, 1000 * s, 500 + 1000 * (s - 1), 250))
                .unwrap();
        }
        assert!(last.busy_permille > 990, "{last:?}");
        assert!(last.process_permille < 10, "{last:?}");
        // A tenth of a second idle moves it only in part.
        let brief = sampler
            .advance(Ticks {
                total: 29_100,
                busy: 28_500,
                process: 250,
                waits: None,
                at: start + Duration::from_millis(29_100),
            })
            .unwrap();
        assert!((900..990).contains(&brief.busy_permille), "{brief:?}");
    }

    #[test]
    fn demand_adds_what_waits_beyond_a_busy_cpu() {
        let start = Instant::now();
        let mut sampler = CpuSampler::default();
        let waits = |ran, all, own| {
            Some(Waits {
                ran,
                all,
                own_ran: ran / 2,
                own,
            })
        };
        sampler.advance(ticks(start, 0, 0, 0, waits(0, 0, 0)));
        // Each second, 16 cores' worth of CPU time (16 000 000 us), all busy, half of it this
        // process's; tasks waited 8 cores' worth (in ns), half of it this process's threads.
        for s in 1..=30u64 {
            let at = s * 1000;
            let busy = sampler
                .advance(ticks(
                    start,
                    at,
                    s * 16_000_000,
                    s * 16_000_000,
                    waits(s * 16_000_000_000, s * 8_000_000_000, s * 4_000_000_000),
                ))
                .unwrap();
            if s == 30 {
                assert_eq!(busy.busy_permille, 1000);
                assert_eq!(busy.demand_permille, Some(1500), "{busy:?}");
            }
        }
        // Nothing waits: demand is the busy share.
        let mut sampler = CpuSampler::default();
        sampler.advance(ticks(start, 0, 0, 0, waits(0, 0, 0)));
        let busy = sampler
            .advance(ticks(start, 1000, 1000, 300, waits(300_000, 0, 0)))
            .unwrap();
        assert_eq!(busy.demand_permille, Some(300));
        // A reading without the run queues' counts reports none, and the next with them starts
        // the average over.
        let busy = sampler
            .advance(ticks(start, 2000, 2000, 600, None))
            .unwrap();
        assert_eq!(busy.demand_permille, None);
    }

    #[test]
    fn demand_is_bounded_and_needs_counters_that_move() {
        let start = Instant::now();
        let waits = |ran, all| {
            Some(Waits {
                ran,
                all,
                own_ran: 0,
                own: 0,
            })
        };
        // Others waiting ten cores' worth per core count as twice the CPU at most.
        let mut sampler = CpuSampler::default();
        sampler.advance(ticks(start, 0, 0, 0, waits(0, 0)));
        let busy = sampler
            .advance(ticks(start, 1000, 1000, 1000, waits(1_000_000, 10_000_000)))
            .unwrap();
        assert_eq!(busy.demand_permille, Some(2000));
        // Run queues that counted nothing of a busy CPU are not kept: no demand.
        let mut sampler = CpuSampler::default();
        sampler.advance(ticks(start, 0, 0, 0, waits(0, 0)));
        let busy = sampler
            .advance(ticks(start, 1000, 1000, 800, waits(0, 0)))
            .unwrap();
        assert_eq!(busy.demand_permille, None);
    }

    #[test]
    fn waits_of_work_that_yields_to_this_process_do_not_count() {
        let start = Instant::now();
        // A second of 16 busy cores: this process's threads ran half of it.
        let reading = |all, own| Waits {
            ran: 16_000_000_000,
            all,
            own_ran: 8_000_000_000,
            own,
        };
        let origin = Waits {
            ran: 0,
            all: 0,
            own_ran: 0,
            own: 0,
        };
        let demand = |all, own| {
            let mut sampler = CpuSampler::default();
            sampler.advance(ticks(start, 0, 0, 0, Some(origin)));
            sampler
                .advance(ticks(
                    start,
                    1000,
                    16_000_000,
                    16_000_000,
                    Some(reading(all, own)),
                ))
                .unwrap()
                .demand_permille
        };
        // A niced job's tasks waited 8 cores' worth while this process's never waited: they took
        // the CPU only as it left it.
        assert_eq!(demand(8_000_000_000, 0), Some(1000));
        // This process's threads waited as long for each moment run as all tasks did: the
        // others' waits count whole beside theirs.
        assert_eq!(demand(8_000_000_000, 4_000_000_000), Some(1500));
        // Waiting a quarter as long, a quarter of the others' count: 1 + 7 / 4 cores' worth.
        assert_eq!(demand(8_000_000_000, 1_000_000_000), Some(1172));
        // Another program kept its CPUs while this process's threads waited behind it: their
        // waits count, the others' whole.
        assert_eq!(demand(10_000_000_000, 9_000_000_000), Some(1625));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_watch_samples_on_its_own_thread_until_dropped() {
        let watch = CpuWatch::start();
        let weak = Arc::downgrade(&watch.0);
        let deadline = Instant::now() + Duration::from_secs(10);
        while watch.latest().is_none() {
            assert!(Instant::now() < deadline, "no sample within 10 s");
            std::thread::sleep(Duration::from_millis(50));
        }
        drop(watch);
        // The thread holds the averages only while it writes them.
        while weak.upgrade().is_some() {
            assert!(Instant::now() < deadline, "the sampler outlived its watch");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn this_process_reads() {
        let mut sampler = CpuSampler::default();
        assert!(sampler.sample().is_none());
        // Within the least time between samples, the last averages come back unread.
        assert!(sampler.sample().is_none());
        std::thread::sleep(MIN_SAMPLE + Duration::from_millis(20));
        let busy = sampler.sample().unwrap();
        assert!(busy.busy_permille <= 1000, "{busy:?}");
        assert!(busy.process_permille <= 1000, "{busy:?}");
        if let Some(demand) = busy.demand_permille {
            assert!((busy.busy_permille..=2000).contains(&demand), "{busy:?}");
        }
    }
}
