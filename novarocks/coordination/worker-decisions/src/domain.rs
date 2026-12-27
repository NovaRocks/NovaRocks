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

//! Pure domain facts. Confidential content remains in driver custody.
use novarocks_execution_types::{
    ContentFingerprint, CredentialDomainId, CredentialEpoch, DomainConflict, DomainProgression,
    DomainVersion, ExchangeEdgeId, NodeExecutionDomainReceipt, PlanNodeId, PlanNodeSplitReceipt,
    SplitOffer, SplitWatermark, TaskDomainApplication, TaskDomainReceipt, TaskIdentity,
};
use std::collections::{BTreeMap, BTreeSet};
/// Accepted state for a scalar-versioned Worker domain.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ScalarDomain {
    accepted: Option<(DomainVersion, ContentFingerprint)>,
    sealed: bool,
}

impl Default for ScalarDomain {
    fn default() -> Self {
        Self::empty()
    }
}

impl ScalarDomain {
    pub const fn empty() -> Self {
        Self {
            accepted: None,
            sealed: false,
        }
    }

    pub const fn accepted_version(self) -> Option<DomainVersion> {
        match self.accepted {
            Some((version, _)) => Some(version),
            None => None,
        }
    }

    pub fn classify(
        self,
        version: DomainVersion,
        fingerprint: ContentFingerprint,
    ) -> DomainProgression {
        match self.accepted {
            Some((accepted_version, accepted_fingerprint)) if accepted_version == version => {
                if accepted_fingerprint == fingerprint {
                    DomainProgression::Idempotent
                } else {
                    DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
                }
            }
            Some((accepted_version, _)) if version < accepted_version => DomainProgression::Older,
            _ if self.sealed => DomainProgression::Conflict(DomainConflict::AfterSeal),
            _ => DomainProgression::Apply,
        }
    }

    pub fn apply(self, version: DomainVersion, fingerprint: ContentFingerprint) -> Self {
        Self {
            accepted: Some((version, fingerprint)),
            sealed: self.sealed,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskDomainInput {
    Split {
        node: PlanNodeId,
        offer: SplitOffer,
    },
    Filter {
        version: DomainVersion,
        fingerprint: ContentFingerprint,
    },
    Open {
        edges: Vec<ExchangeEdgeId>,
    },
    Close {
        destinations: Vec<(ExchangeEdgeId, TaskIdentity)>,
    },
}

/// The single writer keeps committed facts visible while an application is in flight.
#[derive(Debug, Default)]
pub(crate) struct TaskDomains {
    splits: BTreeMap<PlanNodeId, SplitWatermark>,
    filter: ScalarDomain,
    edges: BTreeSet<ExchangeEdgeId>,
    destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
    opened: BTreeSet<ExchangeEdgeId>,
    withdrawn: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWatermarks {
    pub splits: BTreeMap<PlanNodeId, SplitWatermark>,
    pub filter: Option<DomainVersion>,
    pub opened: BTreeSet<ExchangeEdgeId>,
    pub withdrawn: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
}

pub(crate) enum TaskDomainDecision {
    Apply(TaskDomainInput),
    Replay(TaskDomainReceipt),
}

fn difference<T: Ord + Copy>(
    requested: &[T],
    members: &BTreeSet<T>,
    applied: &BTreeSet<T>,
) -> Result<Vec<T>, DomainConflict> {
    if requested.is_empty() {
        return Err(DomainConflict::UnknownMember);
    }
    let mut seen = BTreeSet::new();
    let mut delta = Vec::new();
    for member in requested {
        if !members.contains(member) || !seen.insert(*member) {
            return Err(DomainConflict::UnknownMember);
        }
        if !applied.contains(member) {
            delta.push(*member);
        }
    }
    Ok(delta)
}

impl TaskDomains {
    pub(crate) fn from_frozen_shape(
        edges: BTreeSet<ExchangeEdgeId>,
        destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
    ) -> Self {
        Self {
            edges,
            destinations,
            ..Self::default()
        }
    }

    pub(crate) fn install(
        &mut self,
        queues: &[novarocks_execution_types::SplitProgress],
        withdrawable: &BTreeSet<ExchangeEdgeId>,
    ) {
        self.splits = queues
            .iter()
            .map(|queue| (queue.plan_node_id, SplitWatermark::empty()))
            .collect();
        self.destinations
            .retain(|(edge, _)| withdrawable.contains(edge));
    }

    pub(crate) fn into_watermarks(self) -> TaskWatermarks {
        TaskWatermarks {
            splits: self.splits,
            filter: self.filter.accepted_version(),
            opened: self.opened,
            withdrawn: self.withdrawn,
        }
    }

    pub(crate) fn decide(
        &self,
        update: &TaskDomainInput,
    ) -> Result<TaskDomainDecision, DomainConflict> {
        use TaskDomainDecision::{Apply, Replay};
        Ok(match update {
            TaskDomainInput::Split { node, offer } => {
                let previous = *self.splits.get(node).ok_or(DomainConflict::UnknownMember)?;
                match previous.classify_offer(*offer) {
                    DomainProgression::Apply => Apply(update.clone()),
                    DomainProgression::Idempotent => Replay(TaskDomainReceipt::SplitAssignment(
                        PlanNodeSplitReceipt::new(*node, previous, false),
                    )),
                    DomainProgression::Conflict(reason) => return Err(reason),
                    DomainProgression::Older => return Err(DomainConflict::NotMonotonic),
                }
            }
            TaskDomainInput::Filter {
                version,
                fingerprint,
            } => match self.filter.classify(*version, *fingerprint) {
                DomainProgression::Apply => Apply(update.clone()),
                DomainProgression::Conflict(reason) => return Err(reason),
                progression => Replay(TaskDomainReceipt::TaskDynamicFilter {
                    accepted_version: self
                        .filter
                        .accepted_version()
                        .expect("a replay has a retained version"),
                    progression,
                }),
            },
            TaskDomainInput::Open { edges } => {
                let delta = difference(edges, &self.edges, &self.opened)?;
                if delta.is_empty() {
                    Replay(TaskDomainReceipt::OpenExchangeEdges {
                        opened: edges.clone(),
                    })
                } else {
                    Apply(TaskDomainInput::Open { edges: delta })
                }
            }
            TaskDomainInput::Close { destinations } => {
                let delta = difference(destinations, &self.destinations, &self.withdrawn)?;
                if delta.is_empty() {
                    Replay(TaskDomainReceipt::CloseExchangeDestination {
                        destinations: destinations.clone(),
                    })
                } else {
                    Apply(TaskDomainInput::Close {
                        destinations: delta,
                    })
                }
            }
        })
    }

    pub(crate) fn commit(
        &mut self,
        update: TaskDomainInput,
        result: TaskDomainApplication,
    ) -> Option<TaskDomainReceipt> {
        Some(match (update, result) {
            (
                TaskDomainInput::Split { node, .. },
                TaskDomainApplication::Split {
                    watermark,
                    no_demand,
                },
            ) => {
                *self.splits.get_mut(&node)? = watermark;
                TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                    node, watermark, no_demand,
                ))
            }
            (
                TaskDomainInput::Filter {
                    version,
                    fingerprint,
                },
                TaskDomainApplication::Applied,
            ) => {
                self.filter = self.filter.apply(version, fingerprint);
                TaskDomainReceipt::TaskDynamicFilter {
                    accepted_version: version,
                    progression: DomainProgression::Apply,
                }
            }
            (TaskDomainInput::Open { edges }, TaskDomainApplication::Applied) => {
                self.opened.extend(edges.iter().copied());
                TaskDomainReceipt::OpenExchangeEdges { opened: edges }
            }
            (TaskDomainInput::Close { destinations }, TaskDomainApplication::Applied) => {
                self.withdrawn.extend(destinations.iter().copied());
                TaskDomainReceipt::CloseExchangeDestination { destinations }
            }
            _ => return None,
        })
    }
}

/// `same_material` is measured against this exact resource identity by the
/// credential owner. The pure core never hashes or retains secret material.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CredentialInput {
    pub credential_domain_id: CredentialDomainId,
    pub epoch: CredentialEpoch,
    pub current_resource: u64,
    pub replacement_resource: u64,
    pub same_material: bool,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CredentialState {
    pub credential_domain_id: CredentialDomainId,
    pub epoch: CredentialEpoch,
    pub resource: u64,
}
impl CredentialState {
    pub fn classify(self, update: CredentialInput) -> DomainProgression {
        if update.credential_domain_id != self.credential_domain_id
            || update.current_resource != self.resource
        {
            return DomainProgression::Conflict(DomainConflict::UnknownMember);
        }
        if update.epoch == self.epoch {
            return if update.same_material {
                DomainProgression::Idempotent
            } else {
                DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
            };
        }
        if update.epoch < self.epoch {
            return DomainProgression::Older;
        }
        if self.epoch.next() == Some(update.epoch) {
            DomainProgression::Apply
        } else {
            DomainProgression::Conflict(DomainConflict::Gap)
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeExecutionDomainInput {
    Catalog {
        version: DomainVersion,
        fingerprint: ContentFingerprint,
    },
    Filter {
        version: DomainVersion,
        fingerprint: ContentFingerprint,
    },
    Credential(CredentialInput),
}
#[derive(Clone, Debug, Default)]
pub struct NodeExecutionDomains {
    catalog: ScalarDomain,
    shared_filter: ScalarDomain,
    credential: Option<CredentialState>,
}
impl NodeExecutionDomains {
    pub const fn credential(&self) -> Option<CredentialState> {
        self.credential
    }
    pub fn install_initial(
        catalog: ContentFingerprint,
        filter: ContentFingerprint,
        credential: CredentialState,
    ) -> Self {
        Self {
            catalog: ScalarDomain::empty().apply(DomainVersion::FIRST, catalog),
            shared_filter: ScalarDomain::empty().apply(DomainVersion::FIRST, filter),
            credential: Some(credential),
        }
    }
    pub fn classify(&self, input: NodeExecutionDomainInput) -> DomainProgression {
        match input {
            NodeExecutionDomainInput::Catalog {
                version,
                fingerprint,
            } => self.catalog.classify(version, fingerprint),
            NodeExecutionDomainInput::Filter {
                version,
                fingerprint,
            } => self.shared_filter.classify(version, fingerprint),
            NodeExecutionDomainInput::Credential(input) => self.credential.map_or(
                DomainProgression::Conflict(DomainConflict::UnknownMember),
                |current| current.classify(input),
            ),
        }
    }
    pub fn apply(
        &mut self,
        input: NodeExecutionDomainInput,
    ) -> Result<DomainProgression, DomainConflict> {
        let progression = self.classify(input);
        if let DomainProgression::Conflict(c) = progression {
            return Err(c);
        }
        if progression == DomainProgression::Apply {
            match input {
                NodeExecutionDomainInput::Catalog {
                    version,
                    fingerprint,
                } => self.catalog = self.catalog.apply(version, fingerprint),
                NodeExecutionDomainInput::Filter {
                    version,
                    fingerprint,
                } => self.shared_filter = self.shared_filter.apply(version, fingerprint),
                NodeExecutionDomainInput::Credential(input) => {
                    self.credential = Some(CredentialState {
                        credential_domain_id: input.credential_domain_id,
                        epoch: input.epoch,
                        resource: input.replacement_resource,
                    })
                }
            }
        }
        Ok(progression)
    }
    pub fn receipt(
        &self,
        input: NodeExecutionDomainInput,
        progression: DomainProgression,
    ) -> NodeExecutionDomainReceipt {
        match input {
            NodeExecutionDomainInput::Catalog { .. } => {
                NodeExecutionDomainReceipt::CatalogBinding {
                    accepted_version: self.catalog.accepted_version(),
                    progression,
                }
            }
            NodeExecutionDomainInput::Filter { .. } => {
                NodeExecutionDomainReceipt::SharedDynamicFilter {
                    accepted_version: self.shared_filter.accepted_version(),
                    progression,
                }
            }
            NodeExecutionDomainInput::Credential(input) => NodeExecutionDomainReceipt::Credential {
                credential_domain_id: input.credential_domain_id,
                accepted_epoch: self.credential.map_or(input.epoch, |c| c.epoch),
                progression,
            },
        }
    }
}

#[cfg(test)]
mod tests;
