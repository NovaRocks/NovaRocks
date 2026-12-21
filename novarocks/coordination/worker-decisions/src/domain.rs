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
    DomainVersion, EdgeOpenVersion, EdgeSendPermission, ExchangeEdgeId, NodeExecutionDomainReceipt,
    PlanNodeId, PlanNodeSplitReceipt, SplitOffer, SplitSequence, SplitWatermark, TaskDomainReceipt,
    TaskIdentity,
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

#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct AcceptedSplitWatermark {
    accepted_through: Option<SplitSequence>,
    no_more: bool,
}

impl AcceptedSplitWatermark {
    const fn next_expected(self) -> u64 {
        match self.accepted_through {
            Some(sequence) => sequence.get() + 1,
            None => 1,
        }
    }

    fn classify(self, offer: SplitOffer) -> DomainProgression {
        let SplitOffer::Batch {
            first,
            last,
            no_more,
        } = offer
        else {
            return self.classify_no_more(None);
        };
        let already_accepted = last.get() < self.next_expected();
        if no_more && already_accepted && !self.no_more {
            return self.classify_no_more(Some(last));
        }
        if last < first {
            return DomainProgression::Conflict(DomainConflict::NotMonotonic);
        }
        if already_accepted {
            return DomainProgression::Idempotent;
        }
        if self.no_more {
            return DomainProgression::Conflict(DomainConflict::AfterSeal);
        }
        if first.get() > self.next_expected() {
            return DomainProgression::Conflict(DomainConflict::Gap);
        }
        DomainProgression::Apply
    }

    fn classify_no_more(self, through: Option<SplitSequence>) -> DomainProgression {
        if self.no_more {
            return match through {
                Some(through) if self.accepted_through.is_some_and(|value| through > value) => {
                    DomainProgression::Conflict(DomainConflict::AfterSeal)
                }
                _ => DomainProgression::Idempotent,
            };
        }
        match (through, self.accepted_through) {
            (Some(through), Some(accepted)) if through < accepted => {
                DomainProgression::Conflict(DomainConflict::NotMonotonic)
            }
            (Some(_), None) => DomainProgression::Conflict(DomainConflict::Gap),
            _ => DomainProgression::Apply,
        }
    }

    fn apply(self, offer: SplitOffer) -> Self {
        match offer {
            SplitOffer::Seal => Self {
                no_more: true,
                ..self
            },
            SplitOffer::Batch { last, no_more, .. } if last.get() < self.next_expected() => Self {
                no_more: self.no_more || no_more,
                ..self
            },
            SplitOffer::Batch { last, no_more, .. } => Self {
                accepted_through: Some(match self.accepted_through {
                    Some(accepted) if accepted > last => accepted,
                    _ => last,
                }),
                no_more: self.no_more || no_more,
            },
        }
    }

    fn receipt(self) -> SplitWatermark {
        let mut receipt = SplitWatermark::empty();
        if let Some(accepted) = self.accepted_through {
            receipt = receipt.apply_batch(accepted, self.no_more);
        } else if self.no_more {
            receipt = receipt.apply_no_more();
        }
        receipt
    }
}

/// Accepted split watermarks, independently keyed by plan node.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct SplitDomain {
    nodes: BTreeMap<PlanNodeId, AcceptedSplitWatermark>,
}

impl SplitDomain {
    pub fn new() -> Self {
        Self::default()
    }

    fn watermark(&self, node: PlanNodeId) -> AcceptedSplitWatermark {
        self.nodes.get(&node).copied().unwrap_or_default()
    }

    fn set_watermark(&mut self, node: PlanNodeId, watermark: AcceptedSplitWatermark) {
        self.nodes.insert(node, watermark);
    }
}

/// Accepted edge-open versions and frozen edge permissions.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ExchangeEdgeDomain {
    members: BTreeSet<ExchangeEdgeId>,
    opened: BTreeSet<ExchangeEdgeId>,
    opened_sets: BTreeMap<EdgeOpenVersion, BTreeSet<ExchangeEdgeId>>,
}

/// One retained verdict per version and frozen destination. Each successful
/// version consumes a previously open member, so this cannot outgrow the
/// producer descriptor's destination count.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ExchangeDestinationClosureDomain {
    accepted: BTreeMap<DomainVersion, (ExchangeEdgeId, TaskIdentity)>,
    closed: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
}

impl ExchangeDestinationClosureDomain {
    fn classify(
        &self,
        version: DomainVersion,
        member: (ExchangeEdgeId, TaskIdentity),
    ) -> DomainProgression {
        if let Some(accepted) = self.accepted.get(&version) {
            return if *accepted == member {
                DomainProgression::Idempotent
            } else {
                DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
            };
        }
        if self
            .accepted
            .keys()
            .next_back()
            .is_some_and(|highest| version < *highest)
        {
            return DomainProgression::Older;
        }
        if self.closed.contains(&member) {
            return DomainProgression::Conflict(DomainConflict::NotMonotonic);
        }
        DomainProgression::Apply
    }

    fn apply(&mut self, version: DomainVersion, member: (ExchangeEdgeId, TaskIdentity)) {
        self.accepted.insert(version, member);
        self.closed.insert(member);
    }

    fn accepted_version(&self) -> Option<DomainVersion> {
        self.accepted.keys().next_back().copied()
    }
}

impl ExchangeEdgeDomain {
    pub fn permission(&self, edge: ExchangeEdgeId) -> Option<EdgeSendPermission> {
        self.members.contains(&edge).then(|| {
            if self.opened.contains(&edge) {
                EdgeSendPermission::Open
            } else {
                EdgeSendPermission::Closed
            }
        })
    }

    fn accepted_version(&self) -> Option<EdgeOpenVersion> {
        self.opened_sets.keys().next_back().copied()
    }

    fn classify(
        &self,
        version: EdgeOpenVersion,
        requested: &[ExchangeEdgeId],
    ) -> DomainProgression {
        if requested.is_empty() {
            return DomainProgression::Conflict(DomainConflict::UnknownMember);
        }
        let mut set = BTreeSet::new();
        for edge in requested {
            if !self.members.contains(edge) {
                return DomainProgression::Conflict(DomainConflict::UnknownMember);
            }
            if !set.insert(*edge) {
                return DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent);
            }
        }
        if let Some(applied) = self.opened_sets.get(&version) {
            return if *applied == set {
                DomainProgression::Idempotent
            } else {
                DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
            };
        }
        if self
            .opened_sets
            .keys()
            .next_back()
            .is_some_and(|highest| version < *highest)
        {
            return DomainProgression::Older;
        }
        if set.iter().any(|edge| self.opened.contains(edge)) {
            return DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent);
        }
        DomainProgression::Apply
    }

    fn apply(&mut self, version: EdgeOpenVersion, requested: &[ExchangeEdgeId]) {
        for edge in requested {
            self.opened.insert(*edge);
        }
        self.opened_sets
            .insert(version, requested.iter().copied().collect());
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
        version: EdgeOpenVersion,
        edges: Vec<ExchangeEdgeId>,
    },
    Close {
        version: DomainVersion,
        edge: ExchangeEdgeId,
        destination: TaskIdentity,
    },
}
#[derive(Clone, Debug, Default)]
pub struct TaskDomains {
    split_members: BTreeSet<PlanNodeId>,
    destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
    splits: SplitDomain,
    dynamic_filter: ScalarDomain,
    edges: ExchangeEdgeDomain,
    closed_destinations: ExchangeDestinationClosureDomain,
}

/// Final applied positions survive the frozen shape and host resources.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWatermarks {
    pub splits: BTreeMap<PlanNodeId, SplitWatermark>,
    pub filter: Option<DomainVersion>,
    pub open: Option<EdgeOpenVersion>,
    pub close: Option<DomainVersion>,
}
impl TaskDomains {
    pub(crate) fn install_scans(&mut self, queues: &[novarocks_execution_types::SplitProgress]) {
        self.split_members = queues.iter().map(|queue| queue.plan_node_id).collect();
    }

    pub(crate) fn into_watermarks(self) -> TaskWatermarks {
        TaskWatermarks {
            splits: self
                .splits
                .nodes
                .into_iter()
                .map(|(node, watermark)| (node, watermark.receipt()))
                .collect(),
            filter: self.dynamic_filter.accepted_version(),
            open: self.edges.accepted_version(),
            close: self.closed_destinations.accepted_version(),
        }
    }

    pub fn new(
        split_nodes: impl IntoIterator<Item = PlanNodeId>,
        edges: impl IntoIterator<Item = ExchangeEdgeId>,
        destinations: impl IntoIterator<Item = (ExchangeEdgeId, TaskIdentity)>,
    ) -> Self {
        Self::from_frozen_shape(
            split_nodes.into_iter().collect(),
            edges.into_iter().collect(),
            destinations.into_iter().collect(),
        )
    }
    /// Frozen descriptor sets transfer into the actor in constant time. Their
    /// structural decoding, duplicate checks and resource charge precede this
    /// handoff; no initial metadata traversal is hidden in NodeExecutionCore.
    pub fn from_frozen_shape(
        split_members: BTreeSet<PlanNodeId>,
        members: BTreeSet<ExchangeEdgeId>,
        destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
    ) -> Self {
        Self {
            split_members,
            destinations,
            splits: SplitDomain::new(),
            edges: ExchangeEdgeDomain {
                members,
                opened: BTreeSet::new(),
                opened_sets: BTreeMap::new(),
            },
            ..Self::default()
        }
    }
    pub fn classify(&self, update: &TaskDomainInput) -> DomainProgression {
        match update {
            TaskDomainInput::Split { node, offer } => {
                if !self.split_members.contains(node) {
                    return DomainProgression::Conflict(DomainConflict::UnknownMember);
                }
                self.splits.watermark(*node).classify(*offer)
            }
            TaskDomainInput::Filter {
                version,
                fingerprint,
            } => self.dynamic_filter.classify(*version, *fingerprint),
            TaskDomainInput::Open { version, edges } => self.edges.classify(*version, edges),
            TaskDomainInput::Close {
                version,
                edge,
                destination,
            } => {
                if !self.destinations.contains(&(*edge, *destination)) {
                    return DomainProgression::Conflict(DomainConflict::UnknownMember);
                }
                self.closed_destinations
                    .classify(*version, (*edge, *destination))
            }
        }
    }
    /// Apply to the private journal. The host result determines publication.
    pub fn apply(&mut self, update: &TaskDomainInput) -> Result<DomainProgression, DomainConflict> {
        let progression = self.classify(update);
        if let DomainProgression::Conflict(conflict) = progression {
            return Err(conflict);
        }
        if progression == DomainProgression::Apply {
            match update {
                TaskDomainInput::Split { node, offer } => {
                    let current = self.splits.watermark(*node);
                    self.splits.set_watermark(*node, current.apply(*offer));
                }
                TaskDomainInput::Filter {
                    version,
                    fingerprint,
                } => {
                    self.dynamic_filter = self.dynamic_filter.apply(*version, *fingerprint);
                }
                TaskDomainInput::Open { version, edges } => self.edges.apply(*version, edges),
                TaskDomainInput::Close {
                    version,
                    edge,
                    destination,
                } => self
                    .closed_destinations
                    .apply(*version, (*edge, *destination)),
            }
        }
        Ok(progression)
    }
    pub fn permission(&self, edge: ExchangeEdgeId) -> Option<EdgeSendPermission> {
        self.edges.permission(edge)
    }
    pub fn receipt(
        &self,
        update: &TaskDomainInput,
        progression: DomainProgression,
        queued: Option<u64>,
    ) -> TaskDomainReceipt {
        match update {
            TaskDomainInput::Split { node, .. } => TaskDomainReceipt::SplitAssignment {
                nodes: vec![match queued {
                    Some(depth) => {
                        PlanNodeSplitReceipt::new(*node, self.splits.watermark(*node).receipt())
                            .with_queued_splits(depth)
                    }
                    None => {
                        PlanNodeSplitReceipt::new(*node, self.splits.watermark(*node).receipt())
                    }
                }],
                progression,
            },
            TaskDomainInput::Filter { .. } => TaskDomainReceipt::TaskDynamicFilter {
                accepted_version: self.dynamic_filter.accepted_version(),
                progression,
            },
            TaskDomainInput::Open { edges, .. } => TaskDomainReceipt::OpenExchangeEdges {
                accepted_version: self
                    .edges
                    .accepted_version()
                    .expect("accepted edge update has a version"),
                opened: edges
                    .iter()
                    .copied()
                    .filter(|edge| self.edges.permission(*edge) == Some(EdgeSendPermission::Open))
                    .collect(),
                progression,
            },
            TaskDomainInput::Close { .. } => TaskDomainReceipt::CloseExchangeDestination {
                accepted_version: self
                    .closed_destinations
                    .accepted_version()
                    .expect("accepted close has a version"),
                progression,
            },
        }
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

/// Only speculative changes from this request are reversible. The host owns
/// any external effects until actual exit even when this journal rolls back.
#[derive(Debug)]
pub(crate) struct TaskDomainTransaction {
    domains: TaskDomains,
    updates: Vec<TaskDomainInput>,
    progressions: std::sync::Arc<Vec<DomainProgression>>,
    undo: Vec<DomainUndo>,
}
#[derive(Debug)]
enum DomainUndo {
    Split(PlanNodeId, Option<AcceptedSplitWatermark>),
    Filter(ScalarDomain),
    Open(EdgeOpenVersion),
    Close(DomainVersion, (ExchangeEdgeId, TaskIdentity)),
}
impl TaskDomainTransaction {
    pub(crate) fn new(domains: TaskDomains, updates: Vec<TaskDomainInput>) -> Self {
        Self {
            domains,
            updates,
            progressions: std::sync::Arc::default(),
            undo: Vec::new(),
        }
    }
    /// Prepare the complete domain batch without copying the original maps.
    /// No other request for this Task may use the maps until commit or rollback.
    pub(crate) fn project(&mut self) -> Result<(), DomainConflict> {
        let mut progressions = Vec::with_capacity(self.updates.len());
        for update in &self.updates {
            let old = match update {
                TaskDomainInput::Split { node, .. } => {
                    DomainUndo::Split(*node, self.domains.splits.nodes.get(node).copied())
                }
                TaskDomainInput::Filter { .. } => DomainUndo::Filter(self.domains.dynamic_filter),
                TaskDomainInput::Open { version, .. } => DomainUndo::Open(*version),
                TaskDomainInput::Close {
                    version,
                    edge,
                    destination,
                } => DomainUndo::Close(*version, (*edge, *destination)),
            };
            let progression = self.domains.apply(update)?;
            if progression == DomainProgression::Apply {
                self.undo.push(old);
            }
            progressions.push(progression);
        }
        self.progressions = std::sync::Arc::new(progressions);
        Ok(())
    }
    pub(crate) fn progressions(&self) -> std::sync::Arc<Vec<DomainProgression>> {
        self.progressions.clone()
    }
    pub(crate) fn rollback(mut self) -> TaskDomains {
        for undo in self.undo.into_iter().rev() {
            match undo {
                DomainUndo::Split(node, Some(previous)) => {
                    self.domains.splits.set_watermark(node, previous)
                }
                DomainUndo::Split(node, None) => {
                    self.domains.splits.nodes.remove(&node);
                }
                DomainUndo::Filter(old) => self.domains.dynamic_filter = old,
                DomainUndo::Open(version) => {
                    // Applying an Open requires all requested members to be closed.
                    if let Some(edges) = self.domains.edges.opened_sets.remove(&version) {
                        for edge in edges {
                            self.domains.edges.opened.remove(&edge);
                        }
                    }
                }
                DomainUndo::Close(version, member) => {
                    self.domains.closed_destinations.accepted.remove(&version);
                    self.domains.closed_destinations.closed.remove(&member);
                }
            }
        }
        self.domains
    }
    pub(crate) fn can_commit(&self, queued: &[Option<u64>]) -> bool {
        self.progressions.len() == self.updates.len() && queued.len() == self.updates.len()
    }
    pub(crate) fn commit(
        self,
        queued: Vec<Option<u64>>,
    ) -> (TaskDomains, Vec<TaskDomainReceipt>, bool) {
        assert!(self.can_commit(&queued));
        let applied = !self.undo.is_empty();
        let receipts = self
            .updates
            .iter()
            .zip(self.progressions.iter())
            .zip(queued)
            .map(|((update, &progression), depth)| self.domains.receipt(update, progression, depth))
            .collect();
        (self.domains, receipts, applied)
    }
}

#[cfg(test)]
mod tests;
