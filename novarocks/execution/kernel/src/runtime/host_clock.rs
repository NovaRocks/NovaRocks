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

/// The shared thread clock, reported in this crate's failure domain.
pub(crate) fn thread_cpu_nanos() -> Result<u64, KernelFailure> {
    novarocks_resource_api::thread_cpu_nanos().map_err(clock_failure)
}

fn clock_failure(error: novarocks_resource_api::ThreadCpuClockError) -> KernelFailure {
    KernelFailure::Operational(KernelDiagnostic::new(&error.to_string()))
}

#[cfg(test)]
mod tests;
