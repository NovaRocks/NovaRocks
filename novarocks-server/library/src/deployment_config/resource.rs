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

use novarocks_config_value::{HeapPercent, HeapSize, parse_data_size, parse_heap_size};
use novarocks_types::ClusterRole;

use super::prepare::Preparation;
use super::report::{DefaultSource, DiagnosticKind, PropertyDefault, PropertyReport, Source};
use super::value::PreparedProperty;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionKey {
    QueryUserMemory,
    QueryTotalMemory,
    NodeQueryMemory,
    HeapHeadroom,
}

impl ProtectionKey {
    pub(crate) fn scope(self) -> ProtectionScope {
        match self {
            Self::QueryUserMemory | Self::QueryTotalMemory => ProtectionScope::WholeQuery,
            Self::NodeQueryMemory | Self::HeapHeadroom => ProtectionScope::PerNode,
        }
    }

    pub(crate) fn metric(self) -> ProtectionMetric {
        match self {
            Self::QueryUserMemory | Self::NodeQueryMemory => ProtectionMetric::UserMemory,
            Self::QueryTotalMemory => ProtectionMetric::TotalMemory,
            Self::HeapHeadroom => ProtectionMetric::UntrackedMemoryReserve,
        }
    }

    pub(crate) fn kind(self) -> ConstraintKind {
        match self {
            Self::HeapHeadroom => ConstraintKind::MinimumReserve,
            _ => ConstraintKind::MaximumUse,
        }
    }

    pub(crate) fn mode(self) -> ProtectionMode {
        match self {
            Self::QueryUserMemory | Self::QueryTotalMemory | Self::NodeQueryMemory => {
                ProtectionMode::NonTaskRetryWithoutOvercommit
            }
            Self::HeapHeadroom => ProtectionMode::All,
        }
    }

    pub(crate) fn recovery(self) -> &'static str {
        match self {
            Self::QueryUserMemory | Self::QueryTotalMemory => {
                "Provide an enforced whole-query limit with the requested accounting and execution mode"
            }
            Self::NodeQueryMemory => {
                "Provide a per-node query limit and its governed capacity for this key"
            }
            Self::HeapHeadroom => {
                "Provide a reserve for untracked allocation and an applicable capacity basis"
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionScope {
    WholeQuery,
    PerNode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionMetric {
    UserMemory,
    TotalMemory,
    UntrackedMemoryReserve,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionMode {
    NonTaskRetryWithoutOvercommit,
    TaskRetry,
    All,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConstraintKind {
    MaximumUse,
    MinimumReserve,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectionConstraint {
    pub scope: ProtectionScope,
    pub metric: ProtectionMetric,
    pub mode: ProtectionMode,
    pub kind: ConstraintKind,
    pub bytes: u64,
}

impl ProtectionConstraint {
    /// An owner with an equivalent counting model can use this comparison.
    pub fn compare(self, requirement: Self) -> ProtectionStatus {
        if self.scope != requirement.scope
            || self.metric != requirement.metric
            || self.kind != requirement.kind
            || (self.mode != requirement.mode && self.mode != ProtectionMode::All)
        {
            return ProtectionStatus::Incomparable;
        }
        let meets = match self.kind {
            ConstraintKind::MaximumUse => self.bytes <= requirement.bytes,
            ConstraintKind::MinimumReserve => self.bytes >= requirement.bytes,
        };
        if meets {
            ProtectionStatus::Satisfied
        } else {
            ProtectionStatus::Insufficient
        }
    }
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

pub struct ProtectionRequest {
    pub key: ProtectionKey,
    pub role: ClusterRole,
    pub explicit: bool,
    pub scope: ProtectionScope,
    pub metric: ProtectionMetric,
    pub mode: ProtectionMode,
    pub kind: ConstraintKind,
    pub requested_bytes: Option<u64>,
    pub percentage: Option<HeapPercent>,
    pub trino_default: &'static str,
}

pub struct OwnerProtection {
    pub status: ProtectionStatus,
    pub actual: Option<ProtectionConstraint>,
    pub owner: &'static str,
    pub basis: &'static str,
    pub recovery: &'static str,
    pub sensitive: bool,
}

pub trait ResourceProtectionOwner {
    fn percentage_basis(&self, key: ProtectionKey, role: ClusterRole) -> Option<CapacityBasis>;
    fn assess(&self, request: ProtectionRequest) -> OwnerProtection;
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

impl Preparation<'_> {
    pub(super) fn assess_protection(
        &mut self,
        key: ProtectionKey,
        text: Option<&str>,
        source: &Source,
        sensitive: bool,
        user_limit: Option<&PreparedProperty>,
        row: &mut PropertyReport,
    ) -> Result<Option<PreparedProperty>, DiagnosticKind> {
        let explicit = text.is_some();
        let mut basis = None;
        let mut percentage = None;
        let mut sensitive = sensitive;
        let (trino_default, default_bytes) = match key {
            ProtectionKey::QueryUserMemory => ("20GB", Some(20 << 30)),
            ProtectionKey::QueryTotalMemory => {
                let configured_user_limit = user_limit.and_then(|property| {
                    sensitive |= property.is_sensitive();
                    property.requested_resource_bytes()
                });
                (
                    "Twice query.max-memory",
                    configured_user_limit.unwrap_or(20 << 30).checked_mul(2),
                )
            }
            ProtectionKey::NodeQueryMemory | ProtectionKey::HeapHeadroom => {
                ("30% of Trino JVM max heap", None)
            }
        };
        row.default = PropertyDefault {
            reference: Some(trino_default.to_owned()),
            fixed: None,
            source: DefaultSource::DerivedByOwner,
        };
        let bytes = match (key, text) {
            (_, None) => default_bytes,
            (ProtectionKey::QueryUserMemory | ProtectionKey::QueryTotalMemory, Some(text)) => {
                Some(parse_data_size(text).map_err(|_| DiagnosticKind::InvalidValue)?)
            }
            (_, Some(text)) => {
                let bytes = match parse_heap_size(text).map_err(|_| DiagnosticKind::InvalidValue)? {
                    HeapSize::Absolute(bytes) => Some(bytes),
                    HeapSize::Percent(percent) => {
                        basis = self
                            .resource_owner
                            .and_then(|owner| owner.percentage_basis(key, self.role));
                        let bytes = basis.map(|basis| percent.bytes_floor(basis.bytes));
                        percentage = Some(percent);
                        bytes
                    }
                };
                if key == ProtectionKey::NodeQueryMemory && bytes == Some(0) {
                    return Err(DiagnosticKind::InvalidValue);
                }
                bytes
            }
        };
        let request = ProtectionRequest {
            key,
            role: self.role,
            explicit,
            scope: key.scope(),
            metric: key.metric(),
            mode: key.mode(),
            kind: key.kind(),
            requested_bytes: bytes,
            percentage: percentage.clone(),
            trino_default,
        };
        let requested = bytes.map(|bytes| ProtectionConstraint {
            scope: request.scope,
            metric: request.metric,
            mode: request.mode,
            kind: request.kind,
            bytes,
        });
        let decision = self.resource_owner.map_or_else(
            || OwnerProtection {
                status: ProtectionStatus::Unavailable,
                actual: None,
                owner: "MEM-1",
                basis: "No equivalent resource owner declaration is available",
                recovery: key.recovery(),
                sensitive: false,
            },
            |owner| owner.assess(request),
        );
        let status = if explicit && bytes.is_none() {
            ProtectionStatus::Unavailable
        } else {
            decision.status
        };
        let redacted = sensitive || decision.sensitive;
        row.protection = Some(ProtectionReport {
            key,
            status,
            trino_default,
            owner: decision.owner,
            basis: decision.basis,
            recovery: decision.recovery,
            requested: if sensitive { None } else { requested },
            actual: if redacted { None } else { decision.actual },
            percentage_basis: if redacted { None } else { basis },
            percentage: if redacted {
                None
            } else {
                percentage.as_ref().map(ToString::to_string)
            },
            redacted,
        });
        if status != ProtectionStatus::Satisfied {
            if explicit {
                return Err(DiagnosticKind::UnfulfilledProtection);
            }
            self.diagnose(
                source.clone(),
                DiagnosticKind::MissingDefaultProtection,
                Some(decision.recovery),
            );
            return Ok(None);
        }
        let actual = decision.actual.map(|actual| {
            PreparedProperty::resource(source.clone(), redacted, actual.bytes, bytes)
        });
        if let Some(actual) = &actual {
            row.runtime = actual.runtime();
        }
        Ok(actual)
    }
}
