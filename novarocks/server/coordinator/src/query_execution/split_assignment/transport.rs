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

//! The port a scheduler uses to deliver one task update.
//!
//! Keeping this a port rather than a concrete client is what lets the scheduler
//! be tested for ack, backpressure, terminal, and cancellation behavior without
//! a live backend, and keeps RPC transport ownership with the coordinator.

use std::fmt;
use std::sync::Arc;

use super::scheduler::AssignmentTarget;
use super::scheduler::SplitAssignmentStop;
use crate::query_execution::connector_domain::SplitUpdateSource;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

pub(crate) use novarocks_attempt::split_delivery::AcceptedPlanNode;

/// The outcome of one delivered task update.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TaskUpdateOutcome {
    Accepted(AcceptedPlanNode),
    /// The task refused the update. The scheduler must not retry the same content
    /// blindly: a rejection is a decision about this attempt, not a hiccup.
    Rejected {
        reason: String,
        detail: String,
    },
    /// The destination finished before this update reached it, so there is
    /// nothing left to deliver there.
    ///
    /// Neither accepted nor refused: no split was enqueued, and the backend
    /// did not judge the request -- it had already stopped consuming. The
    /// sender must stop delivering to this destination and keep serving the
    /// others rather than failing the round, because the coordinator held a
    /// status older than that terminal by construction and could not have
    /// known.
    DestinationFinished {
        detail: String,
    },
}

/// One transport-owned immutable delivery.
///
/// The scheduler observes this ticket while the attempt owns the original
/// operation, including any retransmission after a lost acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TaskUpdateTicket(pub(crate) u64);

/// Whether a TaskUpdate failure has an unknown remote outcome and may be
/// retried with the exact same immutable request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TaskUpdateTransportErrorKind {
    /// The request, client construction, or received response was invalid for
    /// this attempt. Retrying it would not establish what the backend did.
    Fatal,
    /// The split-assignment round was stopped locally.
    Closed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TaskUpdateTransportError {
    kind: TaskUpdateTransportErrorKind,
    detail: String,
}

impl TaskUpdateTransportError {
    /// Compatibility constructor for tests with no retryable transport evidence.
    #[cfg(test)]
    pub(crate) fn new(detail: impl Into<String>) -> Self {
        Self::fatal(detail)
    }

    pub(crate) fn fatal(detail: impl Into<String>) -> Self {
        Self {
            kind: TaskUpdateTransportErrorKind::Fatal,
            detail: detail.into(),
        }
    }

    /// Constructed by the scheduler when its round stop has won the race with an
    /// in-flight delivery. The transport itself never guesses local stop from
    /// a gRPC status.
    pub(crate) fn closed(detail: impl Into<String>) -> Self {
        Self {
            kind: TaskUpdateTransportErrorKind::Closed,
            detail: detail.into(),
        }
    }

    #[cfg(test)]
    pub(crate) const fn kind(&self) -> TaskUpdateTransportErrorKind {
        self.kind
    }

    pub(crate) fn detail(&self) -> &str {
        &self.detail
    }
}

impl fmt::Display for TaskUpdateTransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.detail)
    }
}

impl std::error::Error for TaskUpdateTransportError {}

/// One coalesced accepted snapshot for an exact target. The operation
/// limit was frozen for this original attempt, net of the response field.
#[derive(Clone, Debug)]
pub(crate) struct TargetProgress {
    pub task: novarocks_execution_types::TaskIdentity,
    pub version: novarocks_execution_types::TaskStatusVersion,
    pub queues: novarocks_execution_types::SplitProgressSnapshot,
    pub terminal: bool,
    pub operation_limit: usize,
    pub update_wait: novarocks_execution_types::MaxWait,
}

/// What the ledger of one target scan holds, beside the snapshot it was
/// reconciled with. These facts never take part in a scheduling decision.
#[cfg(novarocks_dev_controls)]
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

#[cfg(novarocks_dev_controls)]
pub(crate) struct WindowSend {
    pub operation_bytes: usize,
    pub selected: usize,
    pub retained_bytes: u64,
    pub first: u64,
    pub last: u64,
    pub sealed: bool,
}

#[cfg(novarocks_dev_controls)]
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
#[cfg(novarocks_dev_controls)]
pub(crate) struct WindowDecision {
    pub occupancy: WindowOccupancy,
    pub send: Option<WindowSend>,
}

pub(crate) trait TaskUpdateTransport: Send + Sync {
    fn progress(&self, target: &AssignmentTarget, node: i32) -> Option<TargetProgress>;

    #[cfg(novarocks_dev_controls)]
    fn observe_window(
        &self,
        _marker: &'static str,
        _progress: &TargetProgress,
        _queue: novarocks_execution_types::SplitProgress,
        _decision: Option<&WindowDecision>,
    ) {
    }

    /// Opens or reattaches to one exact immutable request without waiting for
    /// its acknowledgement.
    fn begin(
        &self,
        execution_id: QueryExecutionId,
        target: &AssignmentTarget,
        request: &Arc<SplitUpdateSource>,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError>;

    /// Observes a delivery. `None` means it is still owned by the substrate.
    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        stop: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::{AttemptId, QueryId};

    struct RecordingTransport {
        observed_request_addresses: std::sync::Mutex<Vec<usize>>,
    }

    impl TaskUpdateTransport for RecordingTransport {
        fn progress(
            &self,
            _: &crate::query_execution::split_assignment::AssignmentTarget,
            node: i32,
        ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
            crate::query_execution::split_assignment::installed_test_progress(node)
        }
        fn begin(
            &self,
            _execution_id: QueryExecutionId,
            _target: &AssignmentTarget,
            request: &Arc<SplitUpdateSource>,
        ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
            self.observed_request_addresses
                .lock()
                .expect("recording transport lock")
                .push(Arc::as_ptr(request).addr());
            Ok(TaskUpdateTicket(1))
        }

        fn poll(
            &self,
            _ticket: TaskUpdateTicket,
            _stop: &SplitAssignmentStop,
        ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
            Some(Ok(TaskUpdateOutcome::Accepted(AcceptedPlanNode {
                plan_node_id: 1,
                accepted_through_sequence: 0,
                no_more_splits: true,
                no_demand: false,
            })))
        }
    }

    #[test]
    fn unclassified_transport_failure_is_fatal() {
        let error = TaskUpdateTransportError::new("local encoding failed");
        assert_eq!(error.kind(), TaskUpdateTransportErrorKind::Fatal);
        assert_eq!(error.detail(), "local encoding failed");
    }

    #[test]
    fn closed_means_local_round_stop() {
        assert_eq!(
            TaskUpdateTransportError::closed("round cancelled").kind(),
            TaskUpdateTransportErrorKind::Closed
        );
    }

    #[test]
    fn transport_can_receive_the_same_immutable_request_more_than_once() {
        let transport = RecordingTransport {
            observed_request_addresses: std::sync::Mutex::new(Vec::new()),
        };
        let execution_id = QueryExecutionId::new(
            QueryId::new(3, 4),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("valid execution id");
        let target = AssignmentTarget {
            worker_index: 0,
            task_key: UniqueId::new(5, 6),
        };
        let request = crate::fixtures::splits::seal(
            crate::query_execution::split_assignment::installed_test_progress(1)
                .expect("installed target")
                .task,
            1,
        );
        transport
            .begin(execution_id, &target, &request)
            .expect("first borrowed send");
        transport
            .begin(execution_id, &target, &request)
            .expect("second borrowed send");

        assert_eq!(
            *transport
                .observed_request_addresses
                .lock()
                .expect("recording transport lock"),
            vec![Arc::as_ptr(&request).addr(); 2]
        );
    }
}
