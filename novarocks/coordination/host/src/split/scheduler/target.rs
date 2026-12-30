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

//! The ledger of one scan on one task: every split placed there that the
//! backend has not yet reported dequeued.

use std::collections::VecDeque;

use novarocks_attempt::split_delivery::TaskSplitSnapshot;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadSplit, STANDARD_SPLIT_WEIGHT_RAW,
};
use novarocks_execution_types::SplitProgress;

use super::super::MeasuredSplit;
use super::{DiscardedSplits, SplitAssignmentSchedulerError};

/// Trino's default `node-scheduler.max-splits-per-node`, in standard splits.
const WINDOW_WEIGHT: u64 = 256 * STANDARD_SPLIT_WEIGHT_RAW;

/// How far the no-more-splits marker has travelled to this task.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum Seal {
    #[default]
    Open,
    Sent,
    Confirmed,
}

#[derive(Debug)]
struct IssuedSplit {
    sequence: u64,
    weight: u64,
    bytes: u64,
}

/// A split is charged when it is placed and released when the backend reports
/// it dequeued. Sending, acknowledgement and replay leave the charge alone.
// Design: ADR-0390 (docs/adr/ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md)
#[derive(Debug, Default)]
pub(super) struct TargetScan {
    /// Placed but not sent. These splits have no sequence yet.
    pending: VecDeque<MeasuredSplit>,
    /// Sent and not yet reported dequeued, in sequence order.
    issued: VecDeque<IssuedSplit>,
    weight: u64,
    bytes: u64,
    pub(super) seal: Seal,
    retired: bool,
    /// The last adopted facts. Absent until the task is installed.
    pub(super) latest: Option<(TaskSplitSnapshot, SplitProgress)>,
    #[cfg(novarocks_dev_controls)]
    pub(super) pause_reported: bool,
}

impl TargetScan {
    pub(super) fn is_needed(&self) -> bool {
        !self.retired
    }

    /// Both thresholds are soft: a target below them takes one more split of
    /// any size, so a split larger than the window still has somewhere to go.
    pub(super) fn has_room(&self, window_bytes: u64) -> bool {
        self.weight < WINDOW_WEIGHT && self.bytes < window_bytes
    }

    pub(super) fn pending(&self) -> &VecDeque<MeasuredSplit> {
        &self.pending
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn is_settled(&self) -> bool {
        self.retired || self.seal == Seal::Confirmed
    }

    /// Returns the weight added to this task.
    pub(super) fn place(
        &mut self,
        split: MeasuredSplit,
    ) -> Result<u64, SplitAssignmentSchedulerError> {
        let overflow = || SplitAssignmentSchedulerError::SplitSource {
            scan: None,
            detail: "split queue accounting overflow".into(),
        };
        let weight = split.weight_raw();
        self.weight = self.weight.checked_add(weight).ok_or_else(overflow)?;
        self.bytes = self
            .bytes
            .checked_add(split.retained_bytes())
            .ok_or_else(overflow)?;
        self.pending.push_back(split);
        Ok(weight)
    }

    /// Hands out the first `count` pending splits, which leave under
    /// consecutive sequences starting at `first`.
    pub(super) fn issue(&mut self, first: u64, count: usize) -> Vec<ConnectorReadSplit> {
        self.pending
            .drain(..count)
            .zip(first..)
            .map(|(split, sequence)| {
                self.issued.push_back(IssuedSplit {
                    sequence,
                    weight: split.weight_raw(),
                    bytes: split.retained_bytes(),
                });
                split.into_split()
            })
            .collect()
    }

    /// Releases what the backend reports dequeued and returns its weight.
    pub(super) fn release_through(&mut self, dequeued: Option<u64>) -> u64 {
        let mut released = 0;
        while let Some(split) = self
            .issued
            .pop_front_if(|split| Some(split.sequence) <= dequeued)
        {
            released += split.weight;
            self.bytes -= split.bytes;
        }
        self.weight -= released;
        released
    }

    /// Stops this scan here and returns the weight it still held. An update in
    /// flight is settled by the attempt and is not affected.
    pub(super) fn retire(&mut self, discarded: &mut DiscardedSplits) -> u64 {
        self.retired = true;
        discarded.push(std::mem::take(&mut self.pending));
        self.issued.clear();
        self.bytes = 0;
        std::mem::take(&mut self.weight)
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn usage(&self) -> super::super::window::WindowUsage {
        super::super::window::WindowUsage {
            weight: self.weight,
            bytes: self.bytes,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn occupancy(&self, suffix: usize) -> super::super::window::WindowOccupancy {
        let (pending_weight, pending_bytes) =
            self.pending.iter().fold((0, 0), |(weight, bytes), split| {
                (weight + split.weight_raw(), bytes + split.retained_bytes())
            });
        super::super::window::WindowOccupancy {
            used_items: self.issued.len() as u64,
            used_bytes: self.bytes - pending_bytes,
            used_weight: self.weight - pending_weight,
            pending_items: self.pending.len(),
            pending_bytes,
            suffix,
        }
    }
}
