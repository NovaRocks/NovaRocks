// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The processor and memory readings a node page shows for this process.

use crate::memory_observation::process_resident_bytes;
use novarocks_cluster_types::{NodeReader, NodeReading};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// `allocator_bytes` supplies the allocator's resident bytes from a sample
/// its owner already takes.
pub(crate) fn node_reader(
    started_at: Instant,
    memory_limit_bytes: u64,
    allocator_bytes: impl Fn() -> Option<u64> + Send + Sync + 'static,
) -> NodeReader {
    let system = SystemTicks::new();
    let processors = processors();
    let load = Mutex::new(ProcessorLoad::new(Sample::take(&system)));
    Arc::new(move || {
        let (process_cpu_load, system_cpu_load) = load
            .lock()
            .expect("processor load")
            .advance(Sample::take(&system), processors);
        let allocator_bytes = allocator_bytes();
        NodeReading {
            processors,
            uptime: started_at.elapsed(),
            process_cpu_load,
            system_cpu_load,
            memory_limit_bytes,
            allocator_bytes,
            // The two sources are read apart, so the difference can be negative.
            other_resident_bytes: allocator_bytes
                .and_then(|held| Some(process_resident_bytes()?.saturating_sub(held))),
        }
    })
}

fn processors() -> u32 {
    std::thread::available_parallelism()
        .ok()
        .and_then(|count| u32::try_from(count.get()).ok())
        .unwrap_or(1)
}

/// Cumulative counters at one moment.
#[derive(Clone, Copy)]
struct Sample {
    at: Instant,
    process: Option<Duration>,
    /// Busy and total ticks of the machine.
    system: Option<(u64, u64)>,
}

impl Sample {
    fn take(system: &SystemTicks) -> Self {
        Self {
            at: Instant::now(),
            process: process_cpu_time(),
            system: system.read(),
        }
    }
}

/// Averages between consecutive readings, whoever asked for them. The first
/// reading covers the time since the process started.
struct ProcessorLoad {
    previous: Sample,
    process: Option<f64>,
    system: Option<f64>,
}

impl ProcessorLoad {
    fn new(start: Sample) -> Self {
        Self {
            previous: start,
            process: None,
            system: None,
        }
    }

    fn advance(&mut self, now: Sample, processors: u32) -> (Option<f64>, Option<f64>) {
        let before = std::mem::replace(&mut self.previous, now);
        let available =
            now.at.saturating_duration_since(before.at).as_secs_f64() * f64::from(processors);
        self.process = match (before.process, now.process) {
            (Some(before), Some(now)) => now
                .checked_sub(before)
                .and_then(|used| share(used.as_secs_f64(), available))
                .or(self.process),
            _ => None,
        };
        // Machine ticks are coarse and can wrap. Such a reading has no
        // interval of its own and repeats the previous share.
        self.system = match (before.system, now.system) {
            (Some(before), Some(now)) => now
                .0
                .checked_sub(before.0)
                .zip(now.1.checked_sub(before.1))
                .and_then(|(busy, total)| share(busy as f64, total as f64))
                .or(self.system),
            _ => None,
        };
        (self.process, self.system)
    }
}

fn share(used: f64, available: f64) -> Option<f64> {
    (available > 0.0).then(|| (used / available).clamp(0.0, 1.0))
}

#[cfg(unix)]
fn process_cpu_time() -> Option<Duration> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: the pointer is valid for one `rusage`.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: a successful `getrusage` filled the whole struct.
    let usage = unsafe { usage.assume_init() };
    let time = |value: libc::timeval| {
        Some(
            Duration::from_secs(u64::try_from(value.tv_sec).ok()?)
                + Duration::from_micros(u64::try_from(value.tv_usec).ok()?),
        )
    };
    Some(time(usage.ru_utime)? + time(usage.ru_stime)?)
}

#[cfg(not(unix))]
fn process_cpu_time() -> Option<Duration> {
    None
}

/// The first line of `/proc/stat`. Guest time is already part of user time.
#[cfg(any(target_os = "linux", test))]
fn ticks_from_stat(stat: &str) -> Option<(u64, u64)> {
    let mut fields = stat.lines().next()?.split_whitespace();
    if fields.next()? != "cpu" {
        return None;
    }
    let ticks = fields
        .take(8)
        .map(|field| field.parse::<u64>().ok())
        .collect::<Option<Vec<_>>>()?;
    let idle = ticks.get(3)? + ticks.get(4).copied().unwrap_or(0);
    let total = ticks.iter().sum::<u64>();
    Some((total - idle, total))
}

#[cfg(target_os = "linux")]
struct SystemTicks;

#[cfg(target_os = "linux")]
impl SystemTicks {
    fn new() -> Self {
        Self
    }

    fn read(&self) -> Option<(u64, u64)> {
        ticks_from_stat(&std::fs::read_to_string("/proc/stat").ok()?)
    }
}

/// The host port is taken once, because each request adds a reference to it.
#[cfg(target_os = "macos")]
struct SystemTicks(libc::mach_port_t);

#[cfg(target_os = "macos")]
impl SystemTicks {
    fn new() -> Self {
        #[expect(
            deprecated,
            reason = "libc is the only Mach binding this workspace depends on"
        )]
        // SAFETY: `mach_host_self` has no preconditions.
        Self(unsafe { libc::mach_host_self() })
    }

    fn read(&self) -> Option<(u64, u64)> {
        let mut info = std::mem::MaybeUninit::<libc::host_cpu_load_info>::zeroed();
        let mut count = libc::HOST_CPU_LOAD_INFO_COUNT;
        // SAFETY: the buffer is one `host_cpu_load_info`, which is `count`
        // integers long, and the port came from `mach_host_self`.
        let result = unsafe {
            libc::host_statistics(
                self.0,
                libc::HOST_CPU_LOAD_INFO,
                info.as_mut_ptr().cast(),
                &mut count,
            )
        };
        if result != libc::KERN_SUCCESS || count != libc::HOST_CPU_LOAD_INFO_COUNT {
            return None;
        }
        // SAFETY: `host_statistics` filled the whole struct.
        let ticks = unsafe { info.assume_init() }.cpu_ticks;
        let total = ticks.iter().copied().map(u64::from).sum::<u64>();
        Some((
            total - u64::from(ticks[libc::CPU_STATE_IDLE as usize]),
            total,
        ))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
struct SystemTicks;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl SystemTicks {
    fn new() -> Self {
        Self
    }

    fn read(&self) -> Option<(u64, u64)> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_average_the_time_between_two_readings() {
        let start = Instant::now();
        let at = |seconds, used, system| Sample {
            at: start + Duration::from_secs(seconds),
            process: Some(Duration::from_secs(used)),
            system: Some(system),
        };
        let mut load = ProcessorLoad::new(at(0, 1, (100, 1000)));
        // Two of four processors, then a machine three quarters busy.
        let first = load.advance(at(10, 21, (400, 1400)), 4);
        assert_eq!(first, (Some(0.5), Some(0.75)));
        // Another viewer asks at once, and the machine counter wraps.
        let repeated = load.advance(at(10, 21, (3, 4)), 4);
        assert_eq!(repeated, first);
        assert_eq!(
            load.advance(at(20, 21, (3, 404)), 4),
            (Some(0.0), Some(0.0))
        );
        // A failed source is unknown rather than idle.
        let mut failed = at(30, 0, (0, 0));
        (failed.process, failed.system) = (None, None);
        assert_eq!(load.advance(failed, 4), (None, None));
    }

    #[test]
    fn machine_ticks_leave_out_idle_and_waiting() {
        let stat = "cpu  10 1 9 70 10 0 0 0 5 0\ncpu0 1 1 1 1 1 1 1 1 1 1\n";
        assert_eq!(ticks_from_stat(stat), Some((20, 100)));
        assert_eq!(ticks_from_stat("intr 5"), None);
    }

    #[test]
    fn a_busy_process_reports_what_it_uses() {
        let reader = node_reader(Instant::now(), 1 << 40, || Some(1));
        let until = Instant::now() + Duration::from_millis(50);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        let reading = reader();
        assert!(reading.uptime >= Duration::from_millis(50));
        assert!(reading.process_cpu_load.unwrap() > 0.0, "{reading:?}");
        assert!(reading.system_cpu_load.is_some(), "{reading:?}");
        assert!(reading.other_resident_bytes.unwrap() > 0, "{reading:?}");
    }
}
