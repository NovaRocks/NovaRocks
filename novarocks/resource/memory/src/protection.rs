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

//! Configured protections exposed by the memory owner during process preparation.

use std::fmt;
use std::num::NonZeroU64;

pub const COMPONENT: &str = env!("CARGO_PKG_NAME");

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionHost {
    QueryExecution,
    Coordination,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionScope {
    Process,
    QueryOnProcess,
    QueryAcrossProcesses,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MeteredMemory {
    UntrackedHeadroom,
    QueryUserMemory,
    QueryTotalMemory,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionEnforcement {
    /// Headroom is excluded from governed capacity for the process lifetime.
    ReserveOutsideGovernedCapacity,
    /// Stop a query that exceeds its accounted memory limit within the scope.
    QueryGrowthCap,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EnforcedProtection {
    pub scope: ProtectionScope,
    pub metered: MeteredMemory,
    pub enforcement: ProtectionEnforcement,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnavailableProtection {
    pub scope: ProtectionScope,
    pub metered: MeteredMemory,
    pub recovery: &'static str,
}

const WHOLE_QUERY_WORK: UnavailableProtection = UnavailableProtection {
    scope: ProtectionScope::QueryAcrossProcesses,
    metered: MeteredMemory::QueryUserMemory,
    recovery: "Enforce one query's user memory limit across execution processes",
};
const WHOLE_QUERY_TOTAL: UnavailableProtection = UnavailableProtection {
    scope: ProtectionScope::QueryAcrossProcesses,
    metered: MeteredMemory::QueryTotalMemory,
    recovery: "Enforce one query's combined user and revocable memory limit across execution processes",
};
const WHOLE_QUERY_GAPS: &[UnavailableProtection] = &[WHOLE_QUERY_WORK, WHOLE_QUERY_TOTAL];
const COORDINATION_GAPS: &[UnavailableProtection] = &[UnavailableProtection {
    scope: ProtectionScope::QueryOnProcess,
    metered: MeteredMemory::QueryUserMemory,
    recovery: "Enforce a per-node query memory limit on the coordinator",
}];

/// The coordinator compares both limits with the sampled user balance
/// while the worker memory model has no revocable reservations.
pub fn cluster_protections(user: u64, total: u64) -> [EnforcedProtection; 2] {
    [
        (MeteredMemory::QueryUserMemory, user),
        (MeteredMemory::QueryTotalMemory, total),
    ]
    .map(|(metered, bytes)| EnforcedProtection {
        scope: ProtectionScope::QueryAcrossProcesses,
        metered,
        enforcement: ProtectionEnforcement::QueryGrowthCap,
        bytes,
    })
}

/// Enumerate the protection classes the selected execution host cannot offer.
pub fn unavailable_protections(host: ExecutionHost) -> &'static [UnavailableProtection] {
    match host {
        ExecutionHost::QueryExecution => WHOLE_QUERY_GAPS,
        ExecutionHost::Coordination => COORDINATION_GAPS,
    }
}

/// Project the protections provided by the worker's validated memory layout.
pub fn enforced_protections(layout: WorkerMemoryLayout) -> [EnforcedProtection; 2] {
    [
        EnforcedProtection {
            scope: ProtectionScope::Process,
            metered: MeteredMemory::UntrackedHeadroom,
            enforcement: ProtectionEnforcement::ReserveOutsideGovernedCapacity,
            bytes: layout.headroom_bytes(),
        },
        EnforcedProtection {
            scope: ProtectionScope::QueryOnProcess,
            metered: MeteredMemory::QueryUserMemory,
            enforcement: ProtectionEnforcement::QueryGrowthCap,
            bytes: layout.query_memory_limit_per_node_bytes().get(),
        },
    ]
}

/// Validated worker capacity. All inputs are in bytes after resolving
/// deployment percentages against the process memory bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerMemoryLayout {
    process_bound_bytes: u64,
    headroom_bytes: u64,
    cache_budget_bytes: u64,
    pool_capacity_bytes: u64,
    query_memory_limit_per_node_bytes: NonZeroU64,
}

impl WorkerMemoryLayout {
    pub fn new(
        process_bound_bytes: u64,
        headroom_bytes: Option<u64>,
        query_memory_limit_per_node_bytes: Option<u64>,
    ) -> Result<Self, WorkerMemoryLayoutError> {
        Self::with_cache_budget(
            process_bound_bytes,
            headroom_bytes,
            query_memory_limit_per_node_bytes,
            0,
        )
    }

    /// Reserve the worker's file cache outside the shared query pool. The
    /// per-query limit constrains use of that pool, without reserving bytes.
    pub fn with_cache_budget(
        process_bound_bytes: u64,
        headroom_bytes: Option<u64>,
        query_memory_limit_per_node_bytes: Option<u64>,
        cache_budget_bytes: u64,
    ) -> Result<Self, WorkerMemoryLayoutError> {
        // Trino defaults both values to 30% of its corresponding process bound.
        let default_bytes = || ((u128::from(process_bound_bytes) * 30) / 100) as u64;
        let headroom_bytes = headroom_bytes.unwrap_or_else(default_bytes);
        let query_limit = query_memory_limit_per_node_bytes.unwrap_or_else(default_bytes);
        let query_memory_limit_per_node_bytes =
            NonZeroU64::new(query_limit).ok_or(WorkerMemoryLayoutError::ZeroQueryLimit)?;
        let pool_capacity_bytes = process_bound_bytes
            .checked_sub(headroom_bytes)
            .and_then(|bytes| bytes.checked_sub(cache_budget_bytes))
            .filter(|bytes| query_limit <= *bytes)
            .ok_or(WorkerMemoryLayoutError::ExceedsProcessBound {
                process_bound_bytes,
                headroom_bytes,
                cache_budget_bytes,
                query_memory_limit_per_node_bytes: query_limit,
            })?;
        Ok(Self {
            process_bound_bytes,
            headroom_bytes,
            cache_budget_bytes,
            pool_capacity_bytes,
            query_memory_limit_per_node_bytes,
        })
    }

    pub const fn process_bound_bytes(self) -> u64 {
        self.process_bound_bytes
    }

    pub const fn headroom_bytes(self) -> u64 {
        self.headroom_bytes
    }

    pub const fn pool_capacity_bytes(self) -> u64 {
        self.pool_capacity_bytes
    }

    pub const fn cache_budget_bytes(self) -> u64 {
        self.cache_budget_bytes
    }

    pub const fn query_memory_limit_per_node_bytes(self) -> NonZeroU64 {
        self.query_memory_limit_per_node_bytes
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerMemoryLayoutError {
    ZeroQueryLimit,
    ExceedsProcessBound {
        process_bound_bytes: u64,
        headroom_bytes: u64,
        cache_budget_bytes: u64,
        query_memory_limit_per_node_bytes: u64,
    },
}

impl fmt::Display for WorkerMemoryLayoutError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroQueryLimit => formatter.write_str(
                "Invalid memory configuration. Max query memory per node must be positive",
            ),
            Self::ExceedsProcessBound {
                process_bound_bytes,
                headroom_bytes,
                cache_budget_bytes,
                query_memory_limit_per_node_bytes,
            } => write!(
                formatter,
                "Invalid memory configuration. The sum of max query memory per node ({query_memory_limit_per_node_bytes} bytes), heap headroom ({headroom_bytes} bytes) and file cache budget ({cache_budget_bytes} bytes) cannot be larger than the available memory ({process_bound_bytes} bytes)",
            ),
        }
    }
}

impl std::error::Error for WorkerMemoryLayoutError {}
