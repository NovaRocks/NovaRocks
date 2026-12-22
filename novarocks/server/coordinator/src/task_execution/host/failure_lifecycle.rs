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
    config::TaskUpdateRetryPolicy,
    effect::OperationIntent,
    operation::{CoordinatorAction, coordinator_action},
    port_projection::worker_closure,
};
use novarocks_coordination_types::{MonotonicClock, MonotonicInstant, logical_port::WorkerClosure};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef, OperationEnvelope, OperationOutcome,
    ReleaseNodeExecution, TaskOperationId,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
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
    Confirmed(WorkerClosure),
    Unused,
    Retry,
    Unconfirmed,
    Lost,
}

/// A single original SendKey has one reporting position. Keeping the receiver
/// does not keep the whole send report, input positions or operation alive.
/// Per-node receipt slot shared by original sends and the failure supervisor.
/// Only the decision is shared. Each operation keeps its own disposition.
#[derive(Clone)]
pub(crate) struct CloseReports {
    pub(crate) node: NodeExecutionRef,
    state: Arc<Mutex<(Instant, Option<WorkerClosure>)>>,
}
impl CloseReports {
    pub(crate) fn new(node: NodeExecutionRef, end: Instant) -> Self {
        Self {
            node,
            state: Arc::new(Mutex::new((end, None))),
        }
    }
    pub(crate) fn deadline(&self) -> Instant {
        self.state.lock().unwrap().0
    }
    pub(crate) fn shorten(&self, end: Instant) {
        let mut state = self.state.lock().unwrap();
        state.0 = state.0.min(end);
    }
    pub(crate) fn confirmed(&self) -> Option<WorkerClosure> {
        self.state.lock().unwrap().1
    }
    pub(crate) fn submit(&self, ack: &OperationAcknowledgement) -> bool {
        let closure = match (ack.worker_outcome(), ack.payload()) {
            (Some(outcome), AckPayload::NodeExecution(receipt)) => {
                worker_closure(ack.kind(), self.node, outcome, receipt).ok()
            }
            _ => None,
        };
        let mut state = self.state.lock().unwrap();
        if Instant::now() >= state.0 {
            return false;
        }
        if let Some(next) = closure {
            if let Some(old) = state.1 {
                if old.abort_cause() != next.abort_cause() {
                    drop(state);
                    tracing::error!(node=?self.node,?old,?next,"Conflicting Worker closure receipts");
                    return false;
                }
                if matches!(old, WorkerClosure::Gone(_))
                    || matches!(old, WorkerClosure::TerminalRetained(_))
                        && !matches!(next, WorkerClosure::Gone(_))
                {
                    return true;
                }
            }
            state.1 = Some(next);
        }
        true
    }
}
pub(crate) struct LifecycleReport {
    send: oneshot::Sender<Disposition>,
    close: Option<(CleanupRequest, CloseReports)>,
}

impl LifecycleReport {
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.close.as_ref().map(|(_, reports)| reports.deadline())
    }
    pub(crate) fn unused(self) {
        let _ = self.send.send(Disposition::Unused);
    }

    pub(crate) fn complete(self, ack: &OperationAcknowledgement, delivered: bool) {
        if let Some((request, reports)) = self.close {
            let verdict = disposition(request, ack);
            let before_deadline = request.envelope().operation_id() == ack.operation_id()
                && request.envelope().kind() == ack.kind()
                && reports.submit(ack);
            let result = if before_deadline {
                verdict
            } else {
                Disposition::Unconfirmed
            };
            let _ = self.send.send(result);
            if !matches!(result, Disposition::Confirmed(_)) {
                tracing::debug!(node=?request.node_execution(),operation=?ack.operation_id(),?before_deadline,dispatch=?ack.dispatch_result(),"Worker closure sent without confirmation");
            }
            return;
        }
        let disposition = {
            // A pending dispatch already has a TransportOwned fact. Only a
            // lost settlement with uncertain effects adds a lost-owner fact.
            let uncertain = match ack.dispatch_result() {
                OperationDispatchResult::DefinitelyUnsent
                | OperationDispatchResult::NonWorkerRejected => false,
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
        };
        let _ = self.send.send(disposition);
    }
}
pub(crate) fn disposition(request: CleanupRequest, ack: &OperationAcknowledgement) -> Disposition {
    if request.envelope().operation_id() != ack.operation_id()
        || request.envelope().kind() != ack.kind()
    {
        return Disposition::Unconfirmed;
    }
    if let (Some(outcome), AckPayload::NodeExecution(receipt)) =
        (ack.worker_outcome(), ack.payload())
        && let Ok(closure) = worker_closure(ack.kind(), request.node_execution(), outcome, receipt)
    {
        return Disposition::Confirmed(closure);
    }
    if coordinator_action(ack.kind(), ack.dispatch_result()) == CoordinatorAction::RetryExactRequest
    {
        return Disposition::Retry;
    }
    Disposition::Unconfirmed
}
struct Member {
    abort: AbortNodeExecution,
    dispatched: bool,
    header: Option<oneshot::Receiver<Disposition>>,
    lost: bool,
    closing: Option<Closing>,
}

struct Closing {
    request: CleanupRequest,
    reports: CloseReports,
    report: oneshot::Receiver<Disposition>,
    generation: u64,
}

#[must_use]
pub(crate) struct FailureLifecycle(Box<[Member]>, Duration, TaskUpdateRetryPolicy);

pub(crate) struct NodeCleanup {
    pub(crate) reports: CloseReports,
    pub(crate) request: CleanupRequest,
    pub(crate) deadline: Instant,
    pub(crate) generation: u64,
    pub(crate) retry: TaskUpdateRetryPolicy,
    original: Option<oneshot::Receiver<Disposition>>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Decision {
    Send,
    Closed,
    Unconfirmed,
}
impl NodeCleanup {
    // The supervisor may already be sending its own Abort when the
    // first one settles. Keep the two send results distinct.
    pub(crate) fn take_original(&mut self) -> Option<Disposition> {
        let report = self.original.as_mut()?;
        match report.try_recv() {
            Ok(value) => {
                self.original = None;
                Some(value)
            }
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => {
                self.original = None;
                Some(Disposition::Unused)
            }
        }
    }

    /// Release is exclusive. An in-flight Abort never delays independent
    /// cancellation, but its original receipt can end further replays.
    pub(crate) async fn decide(&mut self) -> Decision {
        if self.reports.confirmed().is_some() {
            return Decision::Closed;
        }
        if self.original.is_some() {
            let result = match self.request {
                CleanupRequest::Release(_) => {
                    tokio::time::timeout_at(self.deadline, self.original.take().unwrap())
                        .await
                        .ok()
                        .and_then(Result::ok)
                }
                CleanupRequest::Abort(_) => {
                    Some(self.take_original().unwrap_or(Disposition::Unused))
                }
            };
            match result {
                Some(Disposition::Confirmed(_)) => return Decision::Closed,
                Some(Disposition::Retry) => {
                    return self.backoff(self.retry.initial_backoff()).await;
                }
                Some(Disposition::Unused) => {}
                _ => return Decision::Unconfirmed,
            }
        }
        self.remaining()
    }

    fn remaining(&self) -> Decision {
        if self.reports.confirmed().is_some() {
            return Decision::Closed;
        }
        if Instant::now() >= self.deadline {
            Decision::Unconfirmed
        } else {
            Decision::Send
        }
    }

    pub(crate) async fn backoff(&mut self, delay: Duration) -> Decision {
        let end = (Instant::now() + delay).min(self.deadline);
        if let Some(mut original) = self.original.take() {
            match tokio::time::timeout_at(end, &mut original).await {
                Ok(Ok(Disposition::Confirmed(_))) => return Decision::Closed,
                Ok(Ok(Disposition::Unconfirmed)) => return Decision::Unconfirmed,
                Err(_) => {
                    self.original = Some(original);
                    return self.remaining();
                }
                _ => {}
            }
        }
        tokio::time::sleep_until(end).await;
        self.remaining()
    }
}
impl Member {
    fn collect_header(&mut self) {
        if let Some(mut report) = self.header.take() {
            self.lost |= report.try_recv() == Ok(Disposition::Lost);
        }
    }

    fn cleanup(self, fallback: Instant, retry: TaskUpdateRetryPolicy) -> Option<NodeCleanup> {
        if self.closing.is_none() && !self.dispatched {
            return None;
        }
        let reports = self
            .closing
            .as_ref()
            .map(|c| c.reports.clone())
            .unwrap_or_else(|| CloseReports::new(self.abort.node_execution(), fallback));
        let mut cleanup = NodeCleanup {
            reports,
            request: CleanupRequest::Abort(self.abort),
            deadline: fallback,
            generation: 0,
            retry,
            original: None,
        };
        if let Some(closing) = self.closing {
            if let CleanupRequest::Release(_) = closing.request {
                cleanup.request = closing.request;
                cleanup.generation = closing.generation;
            }
            cleanup.deadline = closing.reports.deadline();
            cleanup.original = Some(closing.report);
        }
        Some(cleanup)
    }
}
impl FailureLifecycle {
    pub(crate) fn freeze(
        node_executions: impl ExactSizeIterator<Item = NodeExecutionRef>,
        budget: Duration,
        retry: TaskUpdateRetryPolicy,
    ) -> Self {
        let mut members = node_executions
            .map(|node_execution| Member {
                abort: AbortNodeExecution::new(
                    TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                        .expect("fresh UUIDv7 is a valid TaskOperationId"),
                    node_execution,
                    AbortCause::QueryFailed,
                ),
                dispatched: false,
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
        Self(members, budget, retry)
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
        LifecycleReport { send, close: None }
    }

    pub(crate) fn bind(
        &mut self,
        operation: &OperationIntent,
        deadline: MonotonicInstant,
        clock: &dyn MonotonicClock,
        generation: u64,
    ) -> Option<LifecycleReport> {
        let request = match operation {
            OperationIntent::CreationHeader { node_execution, .. } => {
                return Some(self.dispatch_header(*node_execution));
            }
            OperationIntent::ReleaseNodeExecution(r) => CleanupRequest::Release(*r),
            OperationIntent::AbortNodeExecution(r) => CleanupRequest::Abort(*r),
            _ => return None,
        };
        let now = Instant::now();
        let remaining = deadline.saturating_duration_since(clock.now());
        Some(self.bind_close(request, now + remaining, generation))
    }
    fn bind_close(
        &mut self,
        request: CleanupRequest,
        deadline: Instant,
        generation: u64,
    ) -> LifecycleReport {
        let node = request.node_execution();
        let row = self.member(node);
        let (send, report) = oneshot::channel();
        // Replays follow a disposition of the preceding send. Keep the
        // original operation and only shorten its remaining budget.
        row.closing = Some(match row.closing.take() {
            Some(old) => {
                // Independent Abort senders own distinct operation IDs. Only
                // Release is an exclusive selection for this node.
                if matches!(old.request, CleanupRequest::Release(_)) {
                    assert!(matches!(request, CleanupRequest::Release(_)));
                    assert_eq!(
                        old.request.envelope().operation_id(),
                        request.envelope().operation_id()
                    );
                }
                old.reports.shorten(deadline);
                Closing {
                    request,
                    reports: old.reports,
                    report,
                    generation,
                }
            }
            None => Closing {
                request,
                reports: CloseReports::new(node, deadline),
                report,
                generation,
            },
        });
        LifecycleReport {
            send,
            close: Some((request, row.closing.as_ref().unwrap().reports.clone())),
        }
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
            cleanup.extend(row.cleanup(now + self.1, self.2));
        }
        (lost.into_boxed_slice(), cleanup)
    }
}

#[cfg(test)]
mod tests;
