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

//! What development builds report about each target's window.

use novarocks_attempt::split_delivery::TaskSplitSnapshot;
use novarocks_execution_types::SplitProgress;

/// What the ledger of one target scan holds, beside the snapshot it was
/// reconciled with. These facts never take part in a scheduling decision.
pub struct WindowOccupancy {
    /// Sent and not yet reported dequeued.
    pub used_items: u64,
    pub used_bytes: u64,
    pub used_weight: u64,
    /// Placed on this target and not yet sent.
    pub pending_items: usize,
    pub pending_bytes: u64,
    /// Still held by the scan, without a target.
    pub suffix: usize,
}

pub struct WindowSend {
    pub operation_bytes: usize,
    pub selected: usize,
    pub retained_bytes: u64,
    pub first: u64,
    pub last: u64,
    pub sealed: bool,
}

impl WindowSend {
    pub(super) fn new(
        first: u64,
        quote: &super::SplitQuote,
        pending: &std::collections::VecDeque<super::MeasuredSplit>,
    ) -> Self {
        Self {
            operation_bytes: quote.operation_bytes,
            selected: quote.splits,
            retained_bytes: pending
                .iter()
                .take(quote.splits)
                .map(|split| split.retained_bytes())
                .sum(),
            first,
            last: (first + quote.splits as u64).saturating_sub(1),
            sealed: quote.sealed,
        }
    }
}

/// One observed turn of a target window: a send, or a wait for space.
pub struct WindowDecision {
    pub occupancy: WindowOccupancy,
    pub send: Option<WindowSend>,
}

/// All splits charged at placement, including pending and already issued.
pub struct WindowUsage {
    pub weight: u64,
    pub bytes: u64,
}

/// One frozen Task, immediately before placing the current head.
pub struct WindowTarget<'a> {
    pub node_id: &'a str,
    pub task: novarocks_execution_types::TaskIdentity,
    pub preferred: bool,
    pub ready: bool,
    pub needed: bool,
    pub outstanding_weight: u64,
    pub usage: WindowUsage,
}

pub struct SplitPlacement<'a> {
    pub scan: super::ScanNodeKey,
    pub ordinal: u64,
    pub catalog: &'a str,
    pub key: Option<&'a str>,
    pub next: usize,
    pub chosen: usize,
    pub window_bytes: u64,
    pub targets: Vec<WindowTarget<'a>>,
}

pub trait WindowObserver: Send + Sync {
    fn placement(&self, placement: SplitPlacement<'_>);
    fn adopted(&self, progress: &TaskSplitSnapshot) {
        for queue in progress.queues.iter() {
            self.observe(
                novarocks_observation_markers::TASK_SPLIT_WINDOW_ADOPT,
                progress,
                *queue,
                None,
            );
        }
    }
    fn decided(
        &self,
        marker: &'static str,
        progress: &TaskSplitSnapshot,
        queue: SplitProgress,
        decision: &WindowDecision,
    ) {
        self.observe(marker, progress, queue, Some(decision));
    }
    fn observe(
        &self,
        marker: &'static str,
        progress: &TaskSplitSnapshot,
        queue: SplitProgress,
        decision: Option<&WindowDecision>,
    );
}
