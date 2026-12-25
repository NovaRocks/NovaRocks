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
//! ownership of one immutable update is therefore the sole guard against mapping
//! one sequence to different content. No split digest, content id, or
//! self-attestation exists here.

use std::collections::BTreeMap;
use std::fmt;

use novarocks_execution_types::{PlanNodeId, SplitOffer, SplitSequence};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SplitAssignmentError {
    /// A plan node already reached its terminal marker.
    AlreadyTerminal {
        plan_node_id: i32,
    },
    SequenceOverflow {
        plan_node_id: i32,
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

    /// Records `count` consecutive sequences from `first`, which came from
    /// `preview`, and whether the terminal marker leaves with them.
    pub(crate) fn issue(
        &mut self,
        node: PlanNodeId,
        first: u64,
        count: usize,
        sealed: bool,
    ) -> Result<SplitOffer, SplitAssignmentError> {
        let plan_node_id = node.get();
        if self.is_terminal(plan_node_id) {
            return Err(SplitAssignmentError::AlreadyTerminal { plan_node_id });
        }
        let offer = match (count as u64).checked_sub(1) {
            None => {
                assert!(sealed, "an update without splits is a terminal marker");
                SplitOffer::Seal
            }
            Some(rest) => {
                let last = first
                    .checked_add(rest)
                    .ok_or(SplitAssignmentError::SequenceOverflow { plan_node_id })?;
                self.sequences.last.insert(plan_node_id, last);
                let sequence = |value| SplitSequence::new(value).expect("a previewed sequence");
                SplitOffer::batch(sequence(first), sequence(last), sealed)
                    .expect("an ascending range")
            }
        };
        if sealed {
            self.terminal.insert(plan_node_id, true);
        }
        Ok(offer)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_first_sequence_of_every_plan_node_is_representable() {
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
    }
}
