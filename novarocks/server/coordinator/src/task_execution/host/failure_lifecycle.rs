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

//! Each attempt host owns the frozen roster until the failure ticket moves.
//! Dispatch is monotonic. The original physical reports alone settle sends.

use crate::task_execution::{
    intent::{AckPayload, OperationAcknowledgement},
    operation::OperationDispatchResult,
};
use novarocks_attempt::{
    effect::OperationIntent,
    operation::{CoordinatorAction, coordinator_action},
    port_projection::abort_worker_closure,
};
use novarocks_coordination_types::{MonotonicClock, MonotonicInstant};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef, OperationEnvelope, OperationKind,
    OperationOutcome, ReleaseNodeExecution, TaskOperationId,
};
use tokio::{sync::oneshot, time::Instant};

#[derive(Clone, Copy, Debug)]
pub(crate) enum CleanupRequest {
    Abort(AbortNodeExecution),
    Release(ReleaseNodeExecution),
}

impl CleanupRequest {
    pub(crate) fn node_execution(self) -> NodeExecutionRef {
        match self {
            Self::Abort(r) => r.node_execution(),
            Self::Release(r) => r.node_execution(),
        }
    }

    pub(crate) fn envelope(self) -> OperationEnvelope {
        match self {
            Self::Abort(r) => r.envelope(),
            Self::Release(r) => r.envelope(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Disposition {
    Confirmed,
    Unused,
    Retry,
    Unconfirmed,
    Lost,
}

/// A single original SendKey has one reporting position. Keeping the receiver
/// does not keep the whole send report, input positions or operation alive.
pub(crate) struct LifecycleReport {
    node: NodeExecutionRef,
    send: oneshot::Sender<Disposition>,
}

impl LifecycleReport {
    pub(crate) fn unused(self) {
        let _ = self.send.send(Disposition::Unused);
    }

    pub(crate) fn complete(self, ack: &OperationAcknowledgement, delivered: bool) {
        let disposition = if ack.kind() == OperationKind::CreationHeader {
            // A pending dispatch already has a TransportOwned fact. Only a
            // lost settlement with uncertain effects adds a lost-owner fact.
            let uncertain = match ack.dispatch_result() {
                OperationDispatchResult::NonWorkerRejected => false,
                OperationDispatchResult::IngressRejected(reason) => !reason.proves_non_admission(),
                OperationDispatchResult::WorkerReceipt(receipt) => {
                    receipt.outcome() == OperationOutcome::OwnerFailed
                }
                _ => true,
            };
            if uncertain && !delivered {
                Disposition::Lost
            } else {
                Disposition::Unconfirmed
            }
        } else if confirmed(self.node, ack) {
            Disposition::Confirmed
        } else if coordinator_action(ack.dispatch_result()) == CoordinatorAction::RetryExactRequest
        {
            Disposition::Retry
        } else {
            Disposition::Unconfirmed
        };
        let _ = self.send.send(disposition);
    }
}

pub(crate) fn confirmed(node: NodeExecutionRef, ack: &OperationAcknowledgement) -> bool {
    let Some(outcome) = ack.worker_outcome() else {
        return false;
    };
    let receipt = match (ack.kind(), ack.payload()) {
        (OperationKind::AbortNodeExecution, AckPayload::NodeExecution(receipt))
        | (OperationKind::ReleaseNodeExecution, AckPayload::Release { receipt, .. }) => receipt,
        _ => return false,
    };
    abort_worker_closure(node, outcome, receipt).is_ok()
}

struct Member {
    abort: AbortNodeExecution,
    dispatched: bool,
    closed: bool,
    header: Option<oneshot::Receiver<Disposition>>,
    lost: bool,
    closing: Option<Closing>,
}

struct Closing {
    request: CleanupRequest,
    deadline: Instant,
    report: oneshot::Receiver<Disposition>,
}

#[must_use]
pub(crate) struct FailureLifecycle(Box<[Member]>);

pub(crate) struct NodeCleanup {
    pub(crate) request: CleanupRequest,
    pub(crate) deadline: Instant,
    release: Option<oneshot::Receiver<Disposition>>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Decision {
    Send,
    Closed,
    Unconfirmed,
}

impl NodeCleanup {
    /// Only this node waits for its already selected Release. A closed report
    /// channel alone proves neither that the operation was unused nor success.
    pub(crate) async fn decide(self) -> Decision {
        if let Some(report) = self.release {
            match tokio::time::timeout_at(self.deadline, report).await {
                Ok(Ok(Disposition::Confirmed)) => return Decision::Closed,
                Ok(Ok(Disposition::Unused | Disposition::Retry)) => {}
                _ => return Decision::Unconfirmed,
            }
        }
        if Instant::now() >= self.deadline {
            Decision::Unconfirmed
        } else {
            Decision::Send
        }
    }
}

impl Member {
    fn collect_header(&mut self) {
        if let Some(mut report) = self.header.take() {
            self.lost |= report.try_recv() == Ok(Disposition::Lost);
        }
    }

    fn cleanup(self, at: Instant) -> Option<NodeCleanup> {
        if self.closed {
            return None;
        }
        let mut deadline = at + self.abort.envelope().max_wait().get();
        if let Some(mut closing) = self.closing {
            if let CleanupRequest::Release(_) = closing.request {
                return Some(NodeCleanup {
                    request: closing.request,
                    deadline: closing.deadline,
                    release: Some(closing.report),
                });
            }
            if closing.report.try_recv() == Ok(Disposition::Confirmed) {
                return None;
            }
            deadline = deadline.min(closing.deadline);
        } else if !self.dispatched {
            return None;
        }
        Some(NodeCleanup {
            request: CleanupRequest::Abort(self.abort),
            deadline,
            release: None,
        })
    }
}

impl FailureLifecycle {
    pub(crate) fn freeze(node_executions: impl ExactSizeIterator<Item = NodeExecutionRef>) -> Self {
        let mut members = node_executions
            .map(|node_execution| Member {
                abort: AbortNodeExecution::new(
                    TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                        .expect("fresh UUIDv7 is a valid TaskOperationId"),
                    node_execution,
                    AbortCause::QueryFailed,
                ),
                dispatched: false,
                closed: false,
                header: None,
                lost: false,
                closing: None,
            })
            .collect::<Box<[_]>>();
        members.sort_unstable_by_key(|member| member.abort.node_execution());
        assert!(
            members
                .windows(2)
                .all(|pair| pair[0].abort.node_execution() != pair[1].abort.node_execution())
        );
        Self(members)
    }

    fn member(&mut self, node: NodeExecutionRef) -> &mut Member {
        let index = self
            .0
            .binary_search_by_key(&node, |row| row.abort.node_execution())
            .expect("bound operation belongs to the frozen roster");
        &mut self.0[index]
    }

    pub(crate) fn dispatch_header(&mut self, node: NodeExecutionRef) -> LifecycleReport {
        let row = self.member(node);
        row.collect_header();
        let (send, receive) = oneshot::channel();
        row.dispatched = true;
        row.header = Some(receive);
        LifecycleReport { node, send }
    }

    pub(crate) fn bind(
        &mut self,
        operation: &OperationIntent,
        deadline: MonotonicInstant,
        clock: &dyn MonotonicClock,
    ) -> Option<LifecycleReport> {
        let request = match operation {
            OperationIntent::CreationHeader { node_execution, .. } => {
                return Some(self.dispatch_header(*node_execution));
            }
            OperationIntent::ReleaseNodeExecution(r) => CleanupRequest::Release(*r),
            OperationIntent::AbortNodeExecution(r) => CleanupRequest::Abort(*r),
            _ => return None,
        };
        let remaining = deadline
            .saturating_duration_since(clock.now())
            .min(request.envelope().max_wait().get());
        Some(self.bind_close(request, Instant::now() + remaining))
    }

    fn bind_close(&mut self, request: CleanupRequest, deadline: Instant) -> LifecycleReport {
        let node = request.node_execution();
        let row = self.member(node);
        let (send, report) = oneshot::channel();
        // Replays follow a disposition of the preceding send. Keep the
        // original operation and only shorten its remaining budget.
        row.closing = Some(match row.closing.take() {
            Some(mut old) => {
                // Independent Abort senders own distinct operation IDs. Only
                // Release is an exclusive selection for this node.
                if matches!(old.request, CleanupRequest::Release(_)) {
                    assert!(matches!(request, CleanupRequest::Release(_)));
                    assert_eq!(
                        old.request.envelope().operation_id(),
                        request.envelope().operation_id()
                    );
                }
                let earlier = old.deadline.min(deadline);
                if old.report.try_recv() == Ok(Disposition::Confirmed) {
                    row.closed = true;
                }
                Closing {
                    request,
                    deadline: earlier,
                    report,
                }
            }
            None => Closing {
                request,
                deadline,
                report,
            },
        });
        LifecycleReport { node, send }
    }

    pub(crate) fn transfer(self) -> (Box<[NodeExecutionRef]>, Vec<NodeCleanup>) {
        let now = Instant::now();
        let mut lost = Vec::new();
        let mut cleanup = Vec::new();
        for mut row in self.0 {
            row.collect_header();
            if row.lost {
                lost.push(row.abort.node_execution());
            }
            cleanup.extend(row.cleanup(now));
        }
        (lost.into_boxed_slice(), cleanup)
    }
}

#[cfg(test)]
mod tests;
