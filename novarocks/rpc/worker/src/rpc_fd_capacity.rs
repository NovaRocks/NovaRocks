// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Observe the process limits as configured by the deployment.
use std::io;

pub fn log_process_limits() {
    match query_limits() {
        Ok((soft, hard)) => tracing::info!(
            soft = soft.value(),
            hard = hard.value(),
            soft_unlimited = soft == Limit::Unlimited,
            hard_unlimited = hard == Limit::Unlimited,
            "Process file descriptor limits"
        ),
        Err(error) => tracing::warn!(%error, "Process file descriptor limits unavailable"),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Limit {
    Finite(u64),
    Unlimited,
}

impl Limit {
    fn value(self) -> u64 {
        match self {
            Self::Finite(value) => value,
            Self::Unlimited => u64::MAX,
        }
    }
}

// Keep the conversion generic so a platform's rlim_t width cannot silently
// truncate. The infinity sentinel is recognized before conversion.
fn convert_limit<T: Copy + PartialEq + TryInto<u64>>(raw: T, infinity: T) -> io::Result<Limit> {
    if raw == infinity {
        return Ok(Limit::Unlimited);
    }
    raw.try_into()
        .map(Limit::Finite)
        .map_err(|_| io::ErrorKind::InvalidData.into())
}

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
fn query_limits() -> io::Result<(Limit, Limit)> {
    let mut limits = std::mem::MaybeUninit::<libc::rlimit>::uninit();
    // SAFETY: getrlimit receives valid writable storage for one rlimit and
    // initializes both members on success. No storage is read on failure.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, limits.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful getrlimit call initialized this entire value.
    let limits = unsafe { limits.assume_init() };
    Ok((
        convert_limit(limits.rlim_cur, libc::RLIM_INFINITY)?,
        convert_limit(limits.rlim_max, libc::RLIM_INFINITY)?,
    ))
}

#[cfg(not(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
)))]
fn query_limits() -> io::Result<(Limit, Limit)> {
    unsupported_target()
}

#[cfg(any(
    test,
    not(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    ))
))]
fn unsupported_target<T>() -> io::Result<T> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn infinity_is_explicit_and_finite_conversion_cannot_truncate() {
        assert_eq!(convert_limit(7_u32, u32::MAX).unwrap(), Limit::Finite(7));
        assert_eq!(convert_limit(u64::MAX, u64::MAX).unwrap(), Limit::Unlimited);
        assert_eq!(
            convert_limit(u128::MAX, u128::MAX).unwrap(),
            Limit::Unlimited
        );
        assert_eq!(
            convert_limit(u128::from(u64::MAX) + 1, u128::MAX)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
    #[test]
    fn unsupported_operational_target_has_an_explicit_error() {
        assert_eq!(
            unsupported_target::<()>().unwrap_err().kind(),
            io::ErrorKind::Unsupported
        );
    }
}
