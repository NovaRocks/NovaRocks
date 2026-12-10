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

use std::fmt;

use uuid::Uuid;

/// Process-lifetime identity for one backend process.
///
/// A backend generates this identifier once during process startup. It is not
/// a durable membership id and is never reused after a restart.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct WorkerProcessId(Uuid);

/// Transport-neutral validation failure for a backend process identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerProcessIdentityError {
    Nil,
    NotUuidV7,
}

impl fmt::Display for WorkerProcessIdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Nil => "backend process id must not be nil",
            Self::NotUuidV7 => "backend process id must be UUIDv7",
        })
    }
}

impl std::error::Error for WorkerProcessIdentityError {}

impl WorkerProcessId {
    /// Allocates a fresh process-lifetime UUIDv7 identity.
    pub fn new_v7() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn try_from_uuid(value: Uuid) -> Result<Self, WorkerProcessIdentityError> {
        if value.is_nil() {
            return Err(WorkerProcessIdentityError::Nil);
        }
        if value.get_version_num() != 7 {
            return Err(WorkerProcessIdentityError::NotUuidV7);
        }
        Ok(Self(value))
    }

    pub fn try_from_bytes(value: [u8; 16]) -> Result<Self, WorkerProcessIdentityError> {
        Self::try_from_uuid(Uuid::from_bytes(value))
    }

    pub const fn to_bytes(self) -> [u8; 16] {
        self.0.into_bytes()
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for WorkerProcessId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for WorkerProcessId {
    type Err = WorkerProcessIdentityError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = Uuid::parse_str(value).map_err(|_| WorkerProcessIdentityError::NotUuidV7)?;
        Self::try_from_uuid(value)
    }
}

/// Process-lifetime identity for one coordinator process.
///
/// A coordinator mints this identifier once per process start. It fences query
/// context ownership across coordinator restarts so that a request from a dead
/// coordinator incarnation can never be applied under a live owner. It is not a
/// health proof: application liveness is carried by the query execution lease.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct CoordinatorProcessId(Uuid);

/// Transport-neutral validation failure for a coordinator process identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoordinatorProcessIdentityError {
    Nil,
    NotUuidV7,
}

impl fmt::Display for CoordinatorProcessIdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Nil => "coordinator process id must not be nil",
            Self::NotUuidV7 => "coordinator process id must be UUIDv7",
        })
    }
}

impl std::error::Error for CoordinatorProcessIdentityError {}

impl CoordinatorProcessId {
    /// Allocates a fresh process-lifetime UUIDv7 identity.
    pub fn new_v7() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn try_from_uuid(value: Uuid) -> Result<Self, CoordinatorProcessIdentityError> {
        if value.is_nil() {
            return Err(CoordinatorProcessIdentityError::Nil);
        }
        if value.get_version_num() != 7 {
            return Err(CoordinatorProcessIdentityError::NotUuidV7);
        }
        Ok(Self(value))
    }

    pub fn try_from_bytes(value: [u8; 16]) -> Result<Self, CoordinatorProcessIdentityError> {
        Self::try_from_uuid(Uuid::from_bytes(value))
    }

    pub const fn to_bytes(self) -> [u8; 16] {
        self.0.into_bytes()
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for CoordinatorProcessId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for CoordinatorProcessId {
    type Err = CoordinatorProcessIdentityError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value =
            Uuid::parse_str(value).map_err(|_| CoordinatorProcessIdentityError::NotUuidV7)?;
        Self::try_from_uuid(value)
    }
}

/// Bit-exact identifier used for protocol, fragment, and execution identities.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct UniqueId {
    high: i64,
    low: i64,
}

impl UniqueId {
    pub const fn new(high: i64, low: i64) -> Self {
        Self { high, low }
    }

    pub const fn high(self) -> i64 {
        self.high
    }

    pub const fn low(self) -> i64 {
        self.low
    }

    pub fn to_uuid_string(self) -> String {
        format_uuid(self.high, self.low)
    }
}

impl fmt::Display for UniqueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_uuid(f, self.high, self.low)
    }
}

pub fn format_uuid(high: i64, low: i64) -> String {
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        ((high as u64) >> 32) as u32,
        ((high as u64) >> 16) as u16,
        (high as u64) as u16,
        ((low as u64) >> 48) as u16,
        (low as u64) & 0x0000_FFFF_FFFF_FFFF
    )
}

fn write_uuid(f: &mut fmt::Formatter<'_>, high: i64, low: i64) -> fmt::Result {
    f.write_str(&format_uuid(high, low))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_process_id_is_exact_uuid_v7_and_non_nil() {
        let id = WorkerProcessId::new_v7();
        assert_eq!(WorkerProcessId::try_from_bytes(id.to_bytes()), Ok(id));
        assert_eq!(id.as_uuid().get_version_num(), 7);
        assert_eq!(
            WorkerProcessId::try_from_uuid(Uuid::nil()),
            Err(WorkerProcessIdentityError::Nil)
        );
        assert_eq!(
            WorkerProcessId::try_from_uuid(Uuid::new_v4()),
            Err(WorkerProcessIdentityError::NotUuidV7)
        );
    }

    #[test]
    fn coordinator_process_id_is_exact_uuid_v7_and_non_nil() {
        let id = CoordinatorProcessId::new_v7();
        assert_eq!(CoordinatorProcessId::try_from_bytes(id.to_bytes()), Ok(id));
        assert_eq!(id.as_uuid().get_version_num(), 7);
        assert_eq!(
            CoordinatorProcessId::try_from_uuid(Uuid::nil()),
            Err(CoordinatorProcessIdentityError::Nil)
        );
        assert_eq!(
            CoordinatorProcessId::try_from_uuid(Uuid::new_v4()),
            Err(CoordinatorProcessIdentityError::NotUuidV7)
        );
        assert_ne!(CoordinatorProcessId::new_v7(), id);
    }
}
