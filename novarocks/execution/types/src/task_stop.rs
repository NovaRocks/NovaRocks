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

//! Immutable execution counters frozen when a Task stops.

use std::fmt;
use std::num::NonZeroU64;

use crate::identity::TaskIdentity;
use crate::status::TaskExecutionCounters;

/// This version belongs to the stop observation, not to the terminal status.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct TaskStopVersion(NonZeroU64);

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ZeroTaskStopVersion;

impl fmt::Display for ZeroTaskStopVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("task stop version must be nonzero")
    }
}

impl std::error::Error for ZeroTaskStopVersion {}

impl TaskStopVersion {
    pub const FIRST: Self = Self(NonZeroU64::new(1).expect("one is nonzero"));

    pub fn new(value: u64) -> Result<Self, ZeroTaskStopVersion> {
        NonZeroU64::new(value).map(Self).ok_or(ZeroTaskStopVersion)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub const fn next(self) -> Option<Self> {
        match self.0.get().checked_add(1) {
            Some(value) => match NonZeroU64::new(value) {
                Some(value) => Some(Self(value)),
                None => None,
            },
            None => None,
        }
    }
}

/// Address of the immutable operator summary selected by the first actual-stop
/// observation. Task status progression does not change this address.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct FinalTaskInfoKey {
    identity: TaskIdentity,
    stop_version: TaskStopVersion,
}

impl FinalTaskInfoKey {
    pub const fn new(identity: TaskIdentity, stop_version: TaskStopVersion) -> Self {
        Self {
            identity,
            stop_version,
        }
    }

    pub const fn identity(self) -> TaskIdentity {
        self.identity
    }

    pub const fn stop_version(self) -> TaskStopVersion {
        self.stop_version
    }
}

/// A worker-owned fact for one exact Task identity.
/// An actual stop freezes the counters and operator summary at the same version.
/// Task status alone cannot produce this event. Other resources may still be held.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TaskFinalCounters {
    identity: TaskIdentity,
    version: TaskStopVersion,
    final_counters: TaskExecutionCounters,
}

impl TaskFinalCounters {
    pub const fn actual_stopped(
        identity: TaskIdentity,
        version: TaskStopVersion,
        final_counters: TaskExecutionCounters,
    ) -> Self {
        Self {
            identity,
            version,
            final_counters,
        }
    }

    pub const fn identity(self) -> TaskIdentity {
        self.identity
    }

    pub const fn version(self) -> TaskStopVersion {
        self.version
    }

    pub const fn final_counters(self) -> TaskExecutionCounters {
        self.final_counters
    }

    pub const fn final_info_key(self) -> FinalTaskInfoKey {
        FinalTaskInfoKey::new(self.identity, self.version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_nonzero_and_do_not_wrap() {
        assert_eq!(TaskStopVersion::FIRST.get(), 1);
        assert_eq!(TaskStopVersion::FIRST.next().unwrap().get(), 2);
        assert!(TaskStopVersion::new(0).is_err());
        assert!(TaskStopVersion::new(u64::MAX).unwrap().next().is_none());
    }
}
