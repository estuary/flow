use crate::{Config, proto};
use std::time::{Duration, Instant};

/// Interval of memory samples. A peak briefer than it may go unseen.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

/// Memory samples of the instance, held for the longest interval of a report.
#[derive(Debug, Default)]
pub(crate) struct Samples {
    /// When each was taken, and the bytes in use. Oldest first.
    used: std::collections::VecDeque<(Instant, u64)>,
    limit: u64,
}

impl Samples {
    /// Records a sample, and drops those older than `retain`.
    fn record(&mut self, at: Instant, used: u64, limit: u64, retain: Duration) {
        self.used.push_back((at, used));
        self.limit = limit;

        while let Some((first, _)) = self.used.front() {
            if at.saturating_duration_since(*first) <= retain {
                break;
            }
            self.used.pop_front();
        }
    }

    /// Returns memory in use, its peak since `since`, and its limit.
    /// The latest sample counts towards the peak, even if taken before `since`.
    fn memory(&self, since: Instant) -> (u64, u64, u64) {
        let Some((_, latest)) = self.used.back() else {
            return (0, 0, self.limit);
        };
        let peak = self
            .used
            .iter()
            .filter(|(at, _)| *at >= since)
            .map(|(_, used)| *used)
            .fold(*latest, u64::max);

        (*latest, peak, self.limit)
    }
}

/// Samples memory each second, logging usage on `config.usage_log_interval`.
pub(crate) async fn sample(
    config: std::sync::Arc<Config>,
    samples: std::sync::Arc<std::sync::Mutex<Samples>>,
) -> std::convert::Infallible {
    let retain = std::cmp::max(config.heartbeat_interval, config.usage_log_interval);
    let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut logged_at = Instant::now();

    loop {
        ticker.tick().await;
        let now = Instant::now();

        match read_memory() {
            Ok((used, limit)) => samples.lock().unwrap().record(now, used, limit, retain),
            Err(err) => tracing::debug!(%err, "failed to sample memory"),
        }

        if now.saturating_duration_since(logged_at) < config.usage_log_interval {
            continue;
        }
        let usage = report(&config, &samples, logged_at);
        logged_at = now;

        let proto::Usage {
            memory_used_bytes,
            memory_peak_bytes,
            memory_limit_bytes,
            work,
            tmp,
        } = usage;
        let (work, tmp) = (work.unwrap_or_default(), tmp.unwrap_or_default());
        tracing::info!(
            memory_used_bytes,
            memory_peak_bytes,
            memory_limit_bytes,
            work_used_bytes = work.used_bytes,
            work_size_bytes = work.size_bytes,
            tmp_used_bytes = tmp.used_bytes,
            tmp_size_bytes = tmp.size_bytes,
            "sandbox usage"
        );
    }
}

/// Returns current usage, with the memory peak since `since`.
pub(crate) fn report(
    config: &Config,
    samples: &std::sync::Mutex<Samples>,
    since: Instant,
) -> proto::Usage {
    let (memory_used_bytes, memory_peak_bytes, memory_limit_bytes) =
        samples.lock().unwrap().memory(since);

    proto::Usage {
        memory_used_bytes,
        memory_peak_bytes,
        memory_limit_bytes,
        work: volume(&config.work_root),
        tmp: volume(&config.tmp_root),
    }
}

fn volume(path: &std::path::Path) -> Option<proto::usage::Volume> {
    let stat = rustix::fs::statvfs(path).ok()?;
    Some(proto::usage::Volume {
        used_bytes: (stat.f_blocks - stat.f_bfree) * stat.f_frsize,
        size_bytes: stat.f_blocks * stat.f_frsize,
    })
}

/// Reads memory in use and its limit. A memory cgroup with a limit (Docker's
/// `--memory`) is the instance's own. Otherwise the instance is a VM (Cloud
/// Run), whose `/proc/meminfo` is its own.
fn read_memory() -> std::io::Result<(u64, u64)> {
    let cgroup = ["memory.current", "memory.max", "memory.stat"]
        .map(|name| std::fs::read_to_string(std::path::Path::new("/sys/fs/cgroup").join(name)));
    if let [Ok(current), Ok(max), Ok(stat)] = &cgroup
        && let Some(memory) = parse_cgroup(current, max, stat)
    {
        return Ok(memory);
    }

    let meminfo = std::fs::read_to_string("/proc/meminfo")?;
    parse_meminfo(&meminfo)
        .ok_or_else(|| std::io::Error::other("/proc/meminfo lacks MemTotal or MemAvailable"))
}

/// Parses a cgroup v2 memory controller's files into bytes in use and the
/// limit, or None if it has no limit. Its inactive file cache isn't in use:
/// the kernel reclaims it before it kills.
fn parse_cgroup(current: &str, max: &str, stat: &str) -> Option<(u64, u64)> {
    let limit = max.trim().parse::<u64>().ok()?;
    let current = current.trim().parse::<u64>().ok()?;
    let inactive_file = stat
        .lines()
        .find_map(|line| line.strip_prefix("inactive_file "))
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0);

    Some((current.saturating_sub(inactive_file), limit))
}

/// Parses `/proc/meminfo` into bytes in use and the total. Memory which isn't
/// available is in use, which includes tmpfs files.
fn parse_meminfo(meminfo: &str) -> Option<(u64, u64)> {
    let field = |name: &str| {
        meminfo.lines().find_map(|line| {
            let kib = line.strip_prefix(name)?.strip_prefix(':')?;
            kib.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()
        })
    };
    let total = field("MemTotal")? << 10;
    let available = field("MemAvailable")? << 10;

    Some((total.saturating_sub(available), total))
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_parse_meminfo() {
        let meminfo = "MemTotal:        4007936 kB\nMemFree:         1561088 kB\nMemAvailable:    1519616 kB\nShmem:           2097152 kB\n";
        assert_eq!(
            parse_meminfo(meminfo),
            Some(((4007936 - 1519616) << 10, 4007936 << 10))
        );
        assert_eq!(parse_meminfo("MemTotal: 1 kB\n"), None);
    }

    #[test]
    fn test_parse_cgroup() {
        let stat = "anon 1000\nfile 5000\ninactive_file 3000\nshmem 2000\n";
        assert_eq!(
            parse_cgroup("9000\n", "8589934592\n", stat),
            Some((6000, 8589934592))
        );
        assert_eq!(parse_cgroup("9000\n", "max\n", stat), None);
        assert_eq!(parse_cgroup("9000\n", "10000\n", ""), Some((9000, 10000)));
    }

    #[test]
    fn test_samples() {
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        let retain = Duration::from_secs(10);
        let mut samples = Samples::default();

        assert_eq!(samples.memory(t0), (0, 0, 0));

        samples.record(at(0), 100, 1000, retain);
        samples.record(at(1), 700, 1000, retain);
        samples.record(at(2), 300, 1000, retain);
        assert_eq!(samples.memory(t0), (300, 700, 1000));
        // The peak is only of samples since `since`, and the latest.
        assert_eq!(samples.memory(at(2)), (300, 300, 1000));
        assert_eq!(samples.memory(at(5)), (300, 300, 1000));

        // Samples older than `retain` are dropped.
        samples.record(at(12), 200, 1000, retain);
        assert_eq!(samples.used.len(), 2);
        assert_eq!(samples.memory(t0), (200, 300, 1000));
    }
}
