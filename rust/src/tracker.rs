use std::time::{Duration, Instant};

pub struct ThroughputTracker {
    pub target_total: i64,
    pub start_time: Instant,
    pub last_check_time: Instant,
    pub processed_count: i64,
}

pub struct TrackerStats {
    pub processed: i64,
    pub total: i64,
    pub current_ops: f64,
    pub avg_ops: f64,
    pub elapsed: Duration,
    pub eta: Duration,
    pub progress_pct: f64,
}

impl ThroughputTracker {
    pub fn new(target_total: i64) -> Self {
        let now = Instant::now();
        Self {
            target_total,
            start_time: now,
            last_check_time: now,
            processed_count: 0,
        }
    }

    pub fn update(&mut self, count: i64) -> TrackerStats {
        self.processed_count += count;
        let now = Instant::now();
        let elapsed = now.duration_since(self.start_time);
        let window_elapsed = now.duration_since(self.last_check_time);

        let current_ops = if window_elapsed.as_secs_f64() > 0.0 {
            (count as f64) / window_elapsed.as_secs_f64()
        } else {
            0.0
        };

        let avg_ops = if elapsed.as_secs_f64() > 0.0 {
            (self.processed_count as f64) / elapsed.as_secs_f64()
        } else {
            0.0
        };

        let remaining = std::cmp::max(0, self.target_total - self.processed_count);
        let eta = if avg_ops > 0.0 {
            Duration::from_secs_f64((remaining as f64) / avg_ops)
        } else {
            Duration::from_secs(0)
        };

        let progress_pct = if self.target_total > 0 {
            ((self.processed_count as f64) / (self.target_total as f64)) * 100.0
        } else {
            100.0
        };

        self.last_check_time = now;

        TrackerStats {
            processed: self.processed_count,
            total: self.target_total,
            current_ops,
            avg_ops,
            elapsed,
            eta,
            progress_pct,
        }
    }
}

pub struct ResourceMonitor {
    start_time: Instant,
    start_usage: libc::rusage,
}

impl ResourceMonitor {
    pub fn new() -> Self {
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        unsafe {
            libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        }
        Self {
            start_time: Instant::now(),
            start_usage: usage,
        }
    }

    pub fn stop(&self) -> (f64, f64) {
        let elapsed = self.start_time.elapsed().as_secs_f64();
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        unsafe {
            libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        }

        // In Linux, ru_maxrss is in kilobytes
        let peak_memory_mb = (usage.ru_maxrss as f64) / 1024.0;

        let start_cpu_time = (self.start_usage.ru_utime.tv_sec as f64)
            + (self.start_usage.ru_utime.tv_usec as f64) / 1e6
            + (self.start_usage.ru_stime.tv_sec as f64)
            + (self.start_usage.ru_stime.tv_usec as f64) / 1e6;

        let end_cpu_time = (usage.ru_utime.tv_sec as f64)
            + (usage.ru_utime.tv_usec as f64) / 1e6
            + (usage.ru_stime.tv_sec as f64)
            + (usage.ru_stime.tv_usec as f64) / 1e6;

        let cpu_delta = end_cpu_time - start_cpu_time;
        let avg_cpu_percent = if elapsed > 0.0 {
            (cpu_delta / elapsed) * 100.0
        } else {
            0.0
        };

        (peak_memory_mb, avg_cpu_percent)
    }
}

pub fn apply_cpu_constraint(max_cpus: usize) {
    if max_cpus == 0 {
        return;
    }
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        for i in 0..max_cpus {
            libc::CPU_SET(i, &mut set);
        }
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}
