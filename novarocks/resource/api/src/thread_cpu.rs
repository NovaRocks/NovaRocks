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

//! CPU time of the calling thread. Both roles measure their own work with it.

use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThreadCpuClockError {
    Unavailable,
    Invalid,
}

impl fmt::Display for ThreadCpuClockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "the host thread CPU clock is unavailable",
            Self::Invalid => "invalid thread CPU clock reading",
        })
    }
}

impl std::error::Error for ThreadCpuClockError {}

/// CPU consumed by the current thread, including kernel time. The clock
/// origin is thread-local, so only subtract readings of one synchronous run.
pub fn thread_cpu_nanos() -> Result<u64, ThreadCpuClockError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: clock_gettime writes a single timespec to this local variable.
        if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } == 0 {
            return cpu_nanos(time.tv_sec, time.tv_nsec);
        }
    }
    Err(ThreadCpuClockError::Unavailable)
}

#[cfg(any(test, target_os = "linux", target_os = "macos"))]
fn cpu_nanos(seconds: i64, nanos: i64) -> Result<u64, ThreadCpuClockError> {
    const PER_SECOND: u64 = 1_000_000_000;
    u64::try_from(seconds)
        .ok()
        .and_then(|s| s.checked_mul(PER_SECOND))
        .zip(u64::try_from(nanos).ok().filter(|&ns| ns < PER_SECOND))
        .and_then(|(s, ns)| s.checked_add(ns))
        .ok_or(ThreadCpuClockError::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_clock_conversion_checks_both_units_and_the_sum() {
        assert_eq!(cpu_nanos(0, 0), Ok(0));
        assert_eq!(cpu_nanos(18_446_744_073, 709_551_615), Ok(u64::MAX));
        for (seconds, nanos) in [
            (-1, 0),
            (0, -1),
            (1, 1_000_000_000),
            (18_446_744_073, 709_551_616),
            (18_446_744_074, 0),
        ] {
            assert_eq!(cpu_nanos(seconds, nanos), Err(ThreadCpuClockError::Invalid));
        }
    }
}
