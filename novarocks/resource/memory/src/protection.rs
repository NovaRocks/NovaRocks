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
use std::num::{NonZeroU32, NonZeroU64};

use crate::{AuthorityConfig, NodeQueryMemoryLimit};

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
    QueryWork,
    QueryWorkAndRevocable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionEnforcement {
    /// Headroom is excluded from governed capacity for the process lifetime.
    ReserveOutsideGovernedCapacity,
    /// Check accounted growth against both the original Work and the shared
    /// process-local query ledger. An over-limit ordinary allocation already
    /// observed by the allocator stops the Work at its safe boundary.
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
    metered: MeteredMemory::QueryWork,
    recovery: "Enforce one query's Work memory limit across execution processes",
};
const WHOLE_QUERY_TOTAL: UnavailableProtection = UnavailableProtection {
    scope: ProtectionScope::QueryAcrossProcesses,
    metered: MeteredMemory::QueryWorkAndRevocable,
    recovery: "Enforce one query's combined Work and revocable memory limit across execution processes",
};
const WHOLE_QUERY_GAPS: &[UnavailableProtection] = &[WHOLE_QUERY_WORK, WHOLE_QUERY_TOTAL];
const EXECUTION_GAPS_WITHOUT_NODE_LIMIT: &[UnavailableProtection] = &[
    UnavailableProtection {
        scope: ProtectionScope::QueryOnProcess,
        metered: MeteredMemory::QueryWork,
        recovery: "Bind the configured node query limit to the process-local query ledger",
    },
    WHOLE_QUERY_WORK,
    WHOLE_QUERY_TOTAL,
];
const COORDINATION_GAPS: &[UnavailableProtection] = &[
    UnavailableProtection {
        scope: ProtectionScope::QueryOnProcess,
        metered: MeteredMemory::QueryWork,
        recovery: "Provide a process-local query memory ledger for coordination work",
    },
    WHOLE_QUERY_WORK,
    WHOLE_QUERY_TOTAL,
];

/// Enumerate the protection classes the selected execution host cannot offer.
pub fn unavailable_protections(
    host: ExecutionHost,
    has_node_query_limit: bool,
) -> &'static [UnavailableProtection] {
    match (host, has_node_query_limit) {
        (ExecutionHost::QueryExecution, true) => WHOLE_QUERY_GAPS,
        (ExecutionHost::QueryExecution, false) => EXECUTION_GAPS_WITHOUT_NODE_LIMIT,
        (ExecutionHost::Coordination, _) => COORDINATION_GAPS,
    }
}

/// Project the validated authority configuration and the optional query quota
/// the execution host will bind. This function does not install an authority.
pub fn enforced_protections(
    host: ExecutionHost,
    authority: &AuthorityConfig,
    node_query: Option<NodeQueryMemoryLimit>,
) -> (Vec<EnforcedProtection>, &'static [UnavailableProtection]) {
    let mut protections = vec![EnforcedProtection {
        scope: ProtectionScope::Process,
        metered: MeteredMemory::UntrackedHeadroom,
        enforcement: ProtectionEnforcement::ReserveOutsideGovernedCapacity,
        bytes: authority.headroom_budget_bytes,
    }];
    if host == ExecutionHost::QueryExecution
        && let Some(limit) = node_query
    {
        protections.push(EnforcedProtection {
            scope: ProtectionScope::QueryOnProcess,
            metered: MeteredMemory::QueryWork,
            enforcement: ProtectionEnforcement::QueryGrowthCap,
            bytes: limit.effective_bytes(),
        });
    }
    (
        protections,
        unavailable_protections(host, node_query.is_some()),
    )
}

const DEFAULT_QUERY_WORK_SHARE_PPM: NonZeroU32 = NonZeroU32::new(250_000).unwrap();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryMemoryShareError {
    ExceedsCapacity,
    RoundsToZero,
}

impl fmt::Display for QueryMemoryShareError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::ExceedsCapacity => "query memory share exceeds the node capacity",
            Self::RoundsToZero => "query memory share rounds to zero bytes",
        })
    }
}

impl std::error::Error for QueryMemoryShareError {}

/// Apply the calibrated share to the configured governed capacity and round down.
pub fn derive_query_work_limit(
    configured_capacity: u64,
    share_ppm: NonZeroU32,
) -> Result<NonZeroU64, QueryMemoryShareError> {
    const SCALE: u32 = 1_000_000;
    if share_ppm.get() > SCALE {
        return Err(QueryMemoryShareError::ExceedsCapacity);
    }
    let product = u128::from(configured_capacity) * u128::from(share_ppm.get());
    let bytes = u64::try_from(product / u128::from(SCALE))
        .map_err(|_| QueryMemoryShareError::ExceedsCapacity)?;
    NonZeroU64::new(bytes).ok_or(QueryMemoryShareError::RoundsToZero)
}

/// The default administrator cap before a session supplies its own query limit.
pub fn default_node_query_limit(
    configured_capacity: u64,
) -> Result<NonZeroU64, QueryMemoryShareError> {
    derive_query_work_limit(configured_capacity, DEFAULT_QUERY_WORK_SHARE_PPM)
}
