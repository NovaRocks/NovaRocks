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

use novarocks_cluster_types::ClusterRole;
use novarocks_memory::protection::{self, ExecutionHost, MeteredMemory, ProtectionEnforcement};

pub use novarocks_config_declaration::{
    ConstraintKind, ProtectionMetric, ProtectionMode, ProtectionRequest, ProtectionScope,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionKey {
    QueryUserMemory,
    QueryTotalMemory,
    NodeQueryMemory,
    HeapHeadroom,
}

impl ProtectionKey {
    pub(super) const fn request(self) -> ProtectionRequest {
        ProtectionRequest {
            scope: self.scope(),
            metric: self.metric(),
            mode: self.mode(),
            kind: self.kind(),
        }
    }

    pub(crate) const fn scope(self) -> ProtectionScope {
        match self {
            Self::QueryUserMemory | Self::QueryTotalMemory => ProtectionScope::WholeQuery,
            Self::NodeQueryMemory | Self::HeapHeadroom => ProtectionScope::PerNode,
        }
    }

    pub(crate) const fn metric(self) -> ProtectionMetric {
        match self {
            Self::QueryUserMemory | Self::NodeQueryMemory => ProtectionMetric::UserMemory,
            Self::QueryTotalMemory => ProtectionMetric::TotalMemory,
            Self::HeapHeadroom => ProtectionMetric::UntrackedMemoryReserve,
        }
    }

    pub(crate) const fn kind(self) -> ConstraintKind {
        match self {
            Self::HeapHeadroom => ConstraintKind::MinimumReserve,
            _ => ConstraintKind::MaximumUse,
        }
    }

    pub(crate) const fn mode(self) -> ProtectionMode {
        match self {
            Self::QueryUserMemory | Self::QueryTotalMemory | Self::NodeQueryMemory => {
                ProtectionMode::NonTaskRetryWithoutOvercommit
            }
            Self::HeapHeadroom => ProtectionMode::All,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectionConstraint {
    pub scope: ProtectionScope,
    pub metric: ProtectionMetric,
    pub mode: ProtectionMode,
    pub kind: ConstraintKind,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapacityBasis {
    pub bytes: u64,
    pub source: &'static str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionStatus {
    Satisfied,
    Insufficient,
    Incomparable,
    Unavailable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProtectionReport {
    pub key: ProtectionKey,
    pub status: ProtectionStatus,
    pub trino_default: &'static str,
    pub owner: &'static str,
    pub basis: &'static str,
    pub recovery: &'static str,
    pub requested: Option<ProtectionConstraint>,
    pub actual: Option<ProtectionConstraint>,
    pub percentage_basis: Option<CapacityBasis>,
    pub percentage: Option<String>,
    pub redacted: bool,
}

pub(super) fn default_host_gap(
    role: ClusterRole,
    request: ProtectionRequest,
) -> Option<&'static str> {
    let host = match role {
        ClusterRole::Coordinator => ExecutionHost::Coordination,
        ClusterRole::Worker => ExecutionHost::QueryExecution,
    };
    protection::unavailable_protections(host, role == ClusterRole::Worker)
        .iter()
        .find(|gap| {
            protection_request(
                gap.scope,
                gap.metered,
                ProtectionEnforcement::QueryGrowthCap,
            ) == request
        })
        .map(|gap| gap.recovery)
}

pub(crate) fn protection_request(
    scope: protection::ProtectionScope,
    metered: MeteredMemory,
    enforcement: ProtectionEnforcement,
) -> ProtectionRequest {
    let scope = match scope {
        protection::ProtectionScope::Process | protection::ProtectionScope::QueryOnProcess => {
            ProtectionScope::PerNode
        }
        protection::ProtectionScope::QueryAcrossProcesses => ProtectionScope::WholeQuery,
    };
    let metric = match metered {
        MeteredMemory::UntrackedHeadroom => ProtectionMetric::UntrackedMemoryReserve,
        MeteredMemory::QueryWork => ProtectionMetric::UserMemory,
        MeteredMemory::QueryWorkAndRevocable => ProtectionMetric::TotalMemory,
    };
    let (mode, kind) = match enforcement {
        ProtectionEnforcement::ReserveOutsideGovernedCapacity => {
            (ProtectionMode::All, ConstraintKind::MinimumReserve)
        }
        ProtectionEnforcement::QueryGrowthCap => (
            ProtectionMode::NonTaskRetryWithoutOvercommit,
            ConstraintKind::MaximumUse,
        ),
    };
    ProtectionRequest {
        scope,
        metric,
        mode,
        kind,
    }
}
