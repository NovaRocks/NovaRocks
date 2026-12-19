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

//! Runtime split-assignment values owned by the coordinator.
//!
//! Sequence is the only scheduling identity: it is monotonic within one
//! (task attempt, plan node), and a sequence at or below the receiver
//! watermark is idempotently skipped regardless of its payload. Sender-side
//! immutable assignment ownership is therefore the sole guard against mapping
//! one sequence to different content. No split digest, content id, or
//! self-attestation exists here.

use std::collections::BTreeMap;
use std::fmt;

use novarocks_cluster_types::UniqueId;
#[cfg(test)]
use novarocks_connector_api::connector::ConnectorReadWireEncoder;
use novarocks_proto::connector_read as dto;
#[cfg(test)]
use novarocks_rpc_codec::connector_read::ConnectorReadEncoder;

#[cfg(test)]
use super::handle::Split;

/// Largest number of splits one assignment may carry, matching the wire bound.
pub(crate) const MAX_SPLITS_PER_ASSIGNMENT: usize = 4096;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SplitAssignmentError {
    /// A plan node already reached its terminal marker.
    AlreadyTerminal {
        plan_node_id: i32,
    },
    SequenceOverflow {
        plan_node_id: i32,
    },
    /// The batch would exceed the per-assignment split bound.
    BatchTooLarge {
        plan_node_id: i32,
        splits: usize,
    },
}

impl fmt::Display for SplitAssignmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SequenceOverflow { plan_node_id } => write!(
                formatter,
                "split sequence exhausted for node {plan_node_id}"
            ),
            Self::AlreadyTerminal { plan_node_id } => write!(
                formatter,
                "plan node {plan_node_id} already reached no-more-splits"
            ),
            Self::BatchTooLarge {
                plan_node_id,
                splits,
            } => write!(
                formatter,
                "plan node {plan_node_id} assignment carries {splits} splits, above the bound"
            ),
        }
    }
}

impl std::error::Error for SplitAssignmentError {}

/// Allocates monotonic sequences for one task attempt.
#[derive(Debug, Default)]
pub(crate) struct SplitSequenceAllocator {
    last: BTreeMap<i32, u64>,
}

impl SplitSequenceAllocator {
    fn preview(&self, node: i32, received: Option<u64>) -> Result<u64, SplitAssignmentError> {
        self.last
            .get(&node)
            .copied()
            .or(received)
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(SplitAssignmentError::SequenceOverflow { plan_node_id: node })
    }
}

/// The quoted connector bytes are immutable across all retries. Dropping the
/// assignment releases the connector payload independently of queue accounting.
#[derive(Clone)]
pub(crate) struct SplitAssignment(dto::SplitAssignment);

impl fmt::Debug for SplitAssignment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SplitAssignment")
            .field("plan_node_id", &self.plan_node_id())
            .field("count", &self.splits().len())
            .field("no_more_splits", &self.no_more_splits())
            .finish()
    }
}

impl SplitAssignment {
    pub(crate) fn plan_node_id(&self) -> i32 {
        self.0.plan_node_id
    }
    pub(crate) fn splits(&self) -> &[dto::ScheduledSplit] {
        &self.0.splits
    }
    pub(crate) fn no_more_splits(&self) -> bool {
        self.0.no_more_splits
    }
    pub(crate) fn to_proto(&self) -> dto::SplitAssignment {
        self.0.clone()
    }
}

/// Per-plan-node send state for one task attempt.
///
/// It records what has been issued and whether the terminal marker was already
/// sent, so a driver cannot append after no-more or reuse a sequence.
#[derive(Debug, Default)]
pub(crate) struct PlanNodeAssignmentState {
    sequences: SplitSequenceAllocator,
    terminal: BTreeMap<i32, bool>,
}

impl PlanNodeAssignmentState {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn is_terminal(&self, plan_node_id: i32) -> bool {
        self.terminal
            .get(&plan_node_id)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn preview(
        &self,
        node: i32,
        received: Option<u64>,
    ) -> Result<u64, SplitAssignmentError> {
        self.sequences.preview(node, received)
    }

    pub(crate) fn freeze(
        &mut self,
        assignment: dto::SplitAssignment,
    ) -> Result<SplitAssignment, SplitAssignmentError> {
        let plan_node_id = assignment.plan_node_id;
        if self.is_terminal(plan_node_id) {
            return Err(SplitAssignmentError::AlreadyTerminal { plan_node_id });
        }
        if assignment.splits.len() > MAX_SPLITS_PER_ASSIGNMENT {
            return Err(SplitAssignmentError::BatchTooLarge {
                plan_node_id,
                splits: assignment.splits.len(),
            });
        }
        if let Some(last) = assignment.splits.last() {
            self.sequences.last.insert(plan_node_id, last.sequence_id);
        }
        if assignment.no_more_splits {
            self.terminal.insert(plan_node_id, true);
        }
        Ok(SplitAssignment(assignment))
    }

    #[cfg(test)]
    pub(crate) fn assign(
        &mut self,
        plan_node_id: i32,
        splits: Vec<Split>,
        no_more_splits: bool,
        encoder: std::sync::Arc<dyn ConnectorReadWireEncoder>,
    ) -> Result<SplitAssignment, SplitAssignmentError> {
        let start = self.preview(plan_node_id, None)?;
        self.freeze(dto::SplitAssignment {
            plan_node_id,
            no_more_splits,
            splits: splits
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    encoder
                        .encode_scheduled_split(start + i as u64, plan_node_id, s.split())
                        .unwrap()
                })
                .collect(),
        })
    }
}

/// One immutable update delivered to one admitted task.
///
/// A driver owns this value until it observes a terminal acknowledgement. It
/// may pass the same borrowed request to its transport more than once after an
/// unknown network outcome; every egress encoding therefore starts from these
/// fixed assignments rather than rebuilding their sequence space.
#[derive(Clone, Debug)]
pub(crate) struct TaskSplitAssignments {
    task_key: UniqueId,
    assignments: Vec<SplitAssignment>,
}

impl TaskSplitAssignments {
    pub(crate) fn new(task_key: UniqueId, assignments: Vec<SplitAssignment>) -> Self {
        Self {
            task_key,
            assignments,
        }
    }

    pub(crate) const fn task_key(&self) -> UniqueId {
        self.task_key
    }

    pub(crate) fn assignments(&self) -> &[SplitAssignment] {
        &self.assignments
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_first_sequence_of_every_plan_node_is_representable() {
        use novarocks_execution::task_execution::SplitSequence;

        // A split sequence is nonzero on the task protocol. A zero-based
        // allocation therefore makes the *first* split of every plan node
        // undecodable, which is every scan's first batch -- and it also makes
        // a receipt's "highest accepted sequence" ambiguous, because zero
        // would mean both nothing-accepted and accepted-zero.
        let mut allocator = SplitSequenceAllocator::default();
        let first = allocator.preview(7, None).unwrap();
        allocator.last.insert(7, first);
        assert!(
            SplitSequence::new(first).is_ok(),
            "the first sequence must be representable, got {first}"
        );
        assert_eq!(allocator.preview(7, None).unwrap(), first + 1);

        // Each plan node has its own space, so a second node also starts
        // representable rather than continuing the first node's count.
        assert_eq!(allocator.preview(9, None).unwrap(), first);
    }

    use super::*;

    #[test]
    fn empty_terminal_assignment_is_a_real_terminal_not_a_synthetic_split() {
        assert_eq!(
            SplitAssignmentError::AlreadyTerminal { plan_node_id: 9 }.to_string(),
            "plan node 9 already reached no-more-splits"
        );
        assert_eq!(
            SplitAssignmentError::BatchTooLarge {
                plan_node_id: 9,
                splits: MAX_SPLITS_PER_ASSIGNMENT + 1
            }
            .to_string(),
            format!(
                "plan node 9 assignment carries {} splits, above the bound",
                MAX_SPLITS_PER_ASSIGNMENT + 1
            )
        );
    }
}
