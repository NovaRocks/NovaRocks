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

use std::sync::Arc;

use novarocks_attempt::split_delivery::TaskSplitSnapshot;
use novarocks_execution_types::SplitProgress;

use crate::{rpc::data_runtime::CoordinatorDataRuntime, test_session::control_rpc::ControlRpc};

/// What the ledger of one target scan holds, beside the snapshot it was
/// reconciled with. These facts never take part in a scheduling decision.
pub(crate) struct WindowOccupancy {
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

pub(crate) struct WindowSend {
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
        quote: &novarocks_rpc_codec::connector_read::SplitQuote,
        pending: &std::collections::VecDeque<
            crate::query_execution::connector_domain::MeasuredSplit,
        >,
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
pub(crate) struct WindowDecision {
    pub occupancy: WindowOccupancy,
    pub send: Option<WindowSend>,
}

pub(crate) struct WindowObserver {
    control: Arc<ControlRpc>,
    /// The response limit field, which every operation carries.
    response_bytes: usize,
}

impl WindowObserver {
    pub(crate) fn granted(runtime: &CoordinatorDataRuntime) -> Option<Self> {
        let control = runtime.control_rpc.clone()?;
        let limit = crate::rpc::transport::apply_response_limit(
            runtime.task_message_limits(),
            crate::rpc::task_transport::wire::apply_method(false),
        );
        Some(Self {
            control,
            response_bytes: novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
                limit,
            ),
        })
    }

    pub(super) fn adopted(&self, progress: &TaskSplitSnapshot) {
        for queue in progress.queues.iter() {
            self.control.split_window(
                novarocks_observation_markers::TASK_SPLIT_WINDOW_ADOPT,
                progress,
                *queue,
                None,
                self.response_bytes,
            );
        }
    }

    pub(super) fn decided(
        &self,
        marker: &'static str,
        progress: &TaskSplitSnapshot,
        queue: SplitProgress,
        decision: &WindowDecision,
    ) {
        self.control
            .split_window(marker, progress, queue, Some(decision), self.response_bytes);
    }
}
