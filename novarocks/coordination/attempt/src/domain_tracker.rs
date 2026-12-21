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

//! Query-side progression of immutable domain intents and Worker receipts.
//!
//! These trackers record what query coordination chose to send. They do not
//! model Worker state and cannot authorize a Worker mutation. The Worker owns
//! its accepted-domain state; coordination owns only producer ordering and
//! verification that a receipt settles the immutable intent it released.

use crate::effect::TaskDomainIntent as TaskDomainUpdate;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use novarocks_execution_types::{
    ContentFingerprint, DomainConflict, DomainProgression, DomainVersion, ExchangeEdgeId,
    PlanNodeId, SplitOffer, SplitSequence, SplitWatermark, TaskDomainReceipt, TaskIdentity,
};
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct SentScalar {
    version: DomainVersion,
    fingerprint: ContentFingerprint,
}

/// Query coordination's record of task-domain intents it has accepted from
/// producers. It is initialized from the original plan.
#[derive(Clone, Debug, Default)]
pub struct TaskDomainIntentTracker {
    split_members: BTreeSet<PlanNodeId>,
    // The previous prefix is the floor for a short NoDemand answer.
    splits: BTreeMap<PlanNodeId, (SplitWatermark, SplitWatermark)>,
    // Only a released update can explain a received watermark.
    released: BTreeMap<PlanNodeId, SplitSequence>,
    dynamic_filter: Option<SentScalar>,
    edge_members: BTreeSet<ExchangeEdgeId>,
    opened_edges: BTreeSet<ExchangeEdgeId>,
    destination_members: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
    confirmed: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
    closed_destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
}

/// The exact Worker receipt facts expected for one recorded task-domain
/// intent. Query coordination stores this beside the immutable request so a
/// later queued intent cannot move the expectation forward.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskDomainReceiptExpectation {
    SplitAssignment {
        previous: SplitWatermark,
        watermark: SplitWatermark,
    },
    Exact,
}

impl TaskDomainIntentTracker {
    pub fn new(
        split_members: impl IntoIterator<Item = PlanNodeId>,
        edge_members: impl IntoIterator<Item = ExchangeEdgeId>,
    ) -> Self {
        Self {
            split_members: split_members.into_iter().collect(),
            edge_members: edge_members.into_iter().collect(),
            ..Self::default()
        }
    }

    pub(crate) fn note_release(&mut self, node: PlanNodeId, offer: SplitOffer) {
        if let Some((_, last)) = offer.range() {
            self.released
                .entry(node)
                .and_modify(|held| *held = (*held).max(last))
                .or_insert(last);
        }
    }

    pub(crate) fn accepts_snapshot(&self, status: &novarocks_execution_types::TaskStatus) -> bool {
        let progress = status.split_progress();
        if !status.installed() {
            return progress.is_empty();
        }
        self.split_members.len() == progress.len()
            && self
                .split_members
                .iter()
                .zip(progress.iter())
                .all(|(&node, queue)| {
                    node == queue.plan_node_id
                        && queue.received_through <= self.released.get(&node).map(|s| s.get())
                })
    }

    pub fn split_watermark(&self, node: PlanNodeId) -> SplitWatermark {
        self.splits
            .get(&node)
            .map(|pair| pair.1)
            .unwrap_or_default()
    }

    /// Installs the exact outbound members frozen by the task descriptor.
    pub fn with_exchange_destinations(
        mut self,
        members: impl IntoIterator<Item = (ExchangeEdgeId, TaskIdentity)>,
    ) -> Self {
        self.destination_members = members.into_iter().collect();
        self
    }

    #[cfg(test)]
    pub(crate) fn edges_for_test(&self) -> BTreeSet<ExchangeEdgeId> {
        self.edge_members.clone()
    }
    pub(crate) fn confirm_withdrawal(&mut self, members: &[(ExchangeEdgeId, TaskIdentity)]) {
        self.confirmed.extend(members.iter().copied());
    }
    pub(crate) fn confirmed(&self, edge: ExchangeEdgeId, destination: TaskIdentity) -> bool {
        self.confirmed.contains(&(edge, destination))
    }
    pub(crate) fn has_demand(&self, edge: ExchangeEdgeId) -> bool {
        self.destination_members
            .iter()
            .any(|member| member.0 == edge && !self.closed_destinations.contains(member))
    }

    pub fn record(&mut self, update: &TaskDomainUpdate) -> DomainProgression {
        match update {
            TaskDomainUpdate::SplitAssignment { node, offer, .. } => {
                if !self.split_members.contains(node) {
                    return DomainProgression::Conflict(DomainConflict::UnknownMember);
                }
                let watermark = self.split_watermark(*node);
                let progression = watermark.classify_offer(*offer);
                if matches!(progression, DomainProgression::Apply) {
                    self.splits
                        .insert(*node, (watermark, watermark.apply_offer(*offer)));
                }
                progression
            }
            TaskDomainUpdate::TaskDynamicFilter { version, payload } => {
                let fingerprint = payload.fingerprint;
                match self.dynamic_filter {
                    Some(held) if held.version == *version => {
                        if held.fingerprint == fingerprint {
                            DomainProgression::Idempotent
                        } else {
                            DomainProgression::Conflict(DomainConflict::SameTokenDifferentContent)
                        }
                    }
                    Some(held) if *version < held.version => DomainProgression::Older,
                    _ => {
                        self.dynamic_filter = Some(SentScalar {
                            version: *version,
                            fingerprint,
                        });
                        DomainProgression::Apply
                    }
                }
            }
            TaskDomainUpdate::OpenExchangeEdges { edges } => {
                record_set(edges, &self.edge_members, &mut self.opened_edges)
            }
            TaskDomainUpdate::CloseExchangeDestination { destinations } => record_set(
                destinations,
                &self.destination_members,
                &mut self.closed_destinations,
            ),
        }
    }

    pub fn receipt_expectation(&self, update: &TaskDomainUpdate) -> TaskDomainReceiptExpectation {
        if let TaskDomainUpdate::SplitAssignment { node, .. } = update {
            let (previous, watermark) = self.splits.get(node).copied().unwrap_or_default();
            TaskDomainReceiptExpectation::SplitAssignment {
                previous,
                watermark,
            }
        } else {
            TaskDomainReceiptExpectation::Exact
        }
    }
}

fn record_set<T: Ord + Copy>(
    request: &[T],
    members: &BTreeSet<T>,
    recorded: &mut BTreeSet<T>,
) -> DomainProgression {
    if request.is_empty() || request.iter().any(|member| !members.contains(member)) {
        return DomainProgression::Conflict(DomainConflict::UnknownMember);
    }
    let count = recorded.len();
    recorded.extend(request.iter().copied());
    if recorded.len() == count {
        DomainProgression::Idempotent
    } else {
        DomainProgression::Apply
    }
}

/// Why a Worker receipt does not settle the immutable intent sent by query
/// coordination.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DomainReceiptMismatch {
    detail: String,
}

impl DomainReceiptMismatch {
    fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

impl fmt::Display for DomainReceiptMismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.detail.fmt(formatter)
    }
}

impl std::error::Error for DomainReceiptMismatch {}

/// Verifies that one Worker task-domain receipt settles the exact immutable
/// intent released by query coordination.
pub fn verify_task_domain_receipt(
    intent: &TaskDomainUpdate,
    expected: &TaskDomainReceiptExpectation,
    receipt: &TaskDomainReceipt,
) -> Result<(), DomainReceiptMismatch> {
    use TaskDomainReceiptExpectation::{Exact, SplitAssignment};
    let valid = match (intent, expected, receipt) {
        (
            TaskDomainUpdate::SplitAssignment { node, .. },
            SplitAssignment {
                previous,
                watermark,
            },
            TaskDomainReceipt::SplitAssignment(answer),
        ) if *node == answer.node() => {
            let actual = answer.watermark();
            if answer.no_demand() {
                !actual.no_more_splits()
                    && actual != *watermark
                    && (actual == *previous
                        || actual.accepted_through() == watermark.accepted_through())
            } else {
                actual == *watermark
            }
        }
        (
            TaskDomainUpdate::TaskDynamicFilter { version, .. },
            Exact,
            TaskDomainReceipt::TaskDynamicFilter {
                accepted_version,
                progression,
            },
        ) => {
            version == accepted_version
                && matches!(
                    progression,
                    DomainProgression::Apply | DomainProgression::Idempotent
                )
        }
        (
            TaskDomainUpdate::OpenExchangeEdges { edges },
            Exact,
            TaskDomainReceipt::OpenExchangeEdges { opened },
        ) => exact_members(edges, opened),
        (
            TaskDomainUpdate::CloseExchangeDestination { destinations },
            Exact,
            TaskDomainReceipt::CloseExchangeDestination {
                destinations: closed,
            },
        ) => exact_members(destinations, closed),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(DomainReceiptMismatch::new(format!(
            "the Worker receipt does not match the frozen {:?} update",
            intent.kind()
        )))
    }
}

fn exact_members<T: Ord>(expected: &[T], actual: &[T]) -> bool {
    let expected = expected.iter().collect::<BTreeSet<_>>();
    !expected.is_empty()
        && expected.len() == actual.len()
        && actual.iter().collect::<BTreeSet<_>>() == expected
}
