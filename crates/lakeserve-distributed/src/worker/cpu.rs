//! How busy a worker's CPU is, for the coordinators' placement of fan-out stages: the share of its
//! CPU time that was busy, and of that what this process used, each an exponential average over
//! [`AVERAGE`] of what the kernel counts between samples. Busy time counts everything that shares
//! the CPU, other programs and other coordinators' queries as well as this coordinator's, and a
//! slow host is busy longer for the same work.
//!
//! The CPU is the host's, from `/proc/stat`, unless a cgroup (v2) quota limits this process: then
//! it is the quota, and busy time is the cgroup's usage (`cpu.stat`), so that a worker in a
//! container that uses up its limit on an idle host reads as busy.

use std::time::{Duration, Instant};

/// The time constant of the averages.
const AVERAGE: Duration = Duration::from_secs(2);

/// The least time between two readings of the counters: reports may go out every few
/// milliseconds, and the averages need no finer samples.
const MIN_SAMPLE: Duration = Duration::from_millis(250);

/// What [`CpuSampler::sample`] reports: shares of the worker's CPU time, in thousandths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CpuBusy {
    pub(crate) busy_permille: u32,
    pub(crate) process_permille: u32,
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
    at: Instant,
}

/// Averages of how busy the CPU is, sampled at most every [`MIN_SAMPLE`].
#[derive(Debug, Default)]
pub(crate) struct CpuSampler {
    last: Option<Ticks>,
    /// The averaged shares of busy and of this process's time, once a sample has been taken.
    average: Option<(f64, f64)>,
    /// Where this process's CPU limit is, found at the first sample.
    source: Option<Source>,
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
        let ticks = source.read(now)?;
        self.advance(ticks)
    }

    fn busy(&self) -> Option<CpuBusy> {
        let (busy, process) = self.average?;
        Some(CpuBusy {
            busy_permille: (busy * 1000.0).round() as u32,
            process_permille: (process * 1000.0).round() as u32,
        })
    }

    fn advance(&mut self, now: Ticks) -> Option<CpuBusy> {
        let last = self.last.replace(now)?;
        let total = now.total.checked_sub(last.total)?;
        if total > 0 {
            let busy = now.busy.saturating_sub(last.busy) as f64 / total as f64;
            let process = now.process.saturating_sub(last.process) as f64 / total as f64;
            let (busy, process) = (busy.clamp(0.0, 1.0), process.clamp(0.0, 1.0));
            let elapsed = now.at.saturating_duration_since(last.at).as_secs_f64();
            let keep = (-elapsed / AVERAGE.as_secs_f64()).exp();
            self.average = Some(match self.average {
                Some((b, p)) => (busy + (b - busy) * keep, process + (p - process) * keep),
                None => (busy, process),
            });
        }
        self.busy()
    }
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

    #[cfg(target_os = "linux")]
    fn read(&self, at: Instant) -> Option<Ticks> {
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
                Some(Ticks {
                    total: total * (1_000_000 / USER_HZ),
                    busy: busy * (1_000_000 / USER_HZ),
                    process,
                    at,
                })
            }
            Self::Cgroup { stat, cores } => {
                let usage = parse_cpu_stat(&std::fs::read_to_string(stat).ok()?)?;
                // The CPU time the quota allows since an arbitrary origin, as it advances with
                // the clock.
                let since = at.saturating_duration_since(*ORIGIN).as_micros();
                let total = (since as f64 * cores) as u64;
                Some(Ticks {
                    total,
                    busy: usage,
                    process,
                    at,
                })
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn read(&self, _at: Instant) -> Option<Ticks> {
        None
    }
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
    fn busy_shares_average_over_seconds() {
        let start = Instant::now();
        let ticks = |seconds: u64, total, busy, process| Ticks {
            total,
            busy,
            process,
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
                process_permille: 250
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
                at: start + Duration::from_millis(29_100),
            })
            .unwrap();
        assert!((900..990).contains(&brief.busy_permille), "{brief:?}");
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
    }
}
