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

use novarocks_functions::{KernelDiagnostic, KernelFailure};

/// Airlift's system ticker uses HotSpot's monotonic clock origin. Imported
/// landmarks must use the same origin across processes on the host.
pub(crate) fn monotonic_seconds() -> Result<i64, KernelFailure> {
    #[cfg(target_os = "linux")]
    let clock = libc::CLOCK_MONOTONIC;
    #[cfg(target_os = "macos")]
    let clock = libc::CLOCK_UPTIME_RAW;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: The pointer to the local timespec is writable until the call returns.
        if unsafe { libc::clock_gettime(clock, &mut time) } == 0 {
            return Ok(time.tv_sec);
        }
    }
    Err(KernelFailure::Operational(KernelDiagnostic::new(
        "the host monotonic clock is unavailable",
    )))
}

/// CPU consumed by the current thread, including kernel time. The clock
/// origin is thread-local, so only subtract readings within a single poll.
pub(crate) fn thread_cpu_nanos() -> Result<u64, KernelFailure> {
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
    Err(KernelFailure::Operational(KernelDiagnostic::new(
        "the host thread CPU clock is unavailable",
    )))
}

#[cfg(any(test, target_os = "linux", target_os = "macos"))]
fn cpu_nanos(seconds: i64, nanos: i64) -> Result<u64, KernelFailure> {
    const PER_SECOND: u64 = 1_000_000_000;
    let value = u64::try_from(seconds)
        .ok()
        .and_then(|s| s.checked_mul(PER_SECOND))
        .and_then(|s| {
            let ns = u64::try_from(nanos).ok()?;
            (ns < PER_SECOND)
                .then_some(ns)
                .and_then(|ns| s.checked_add(ns))
        });
    value.ok_or_else(|| {
        KernelFailure::Operational(KernelDiagnostic::new("invalid thread CPU clock reading"))
    })
}

#[cfg(test)]
mod tests;
