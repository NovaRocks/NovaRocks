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

//! Immutable diagnostic views survive the writer. Each Task publication swaps
//! the whole neutral snapshot. Rich execution failures stay with the Task.

use super::message::Reply;
use crate::{
    TaskExecutionPorts, TaskProtocolEvent, TaskSecondaryDiagnosticsSnapshot,
    WorkerControlReplyBody, WorkerNodeExecutionReplyBody,
};
use novarocks_execution_types::{
    OperationKind, TaskFinalCounters, TaskIdentity, TaskOperationId, TaskStatus,
};
use novarocks_worker_decisions::convergence::TaskConvergenceSnapshot;
use std::sync::{Arc, RwLock};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TaskReadSnapshot {
    pub status: TaskStatus,
    pub convergence: TaskConvergenceSnapshot,
    pub diagnostics: TaskSecondaryDiagnosticsSnapshot,
    pub counters: Option<TaskFinalCounters>,
}

impl TaskReadSnapshot {
    pub fn new(status: TaskStatus, convergence: TaskConvergenceSnapshot) -> Self {
        Self {
            status,
            convergence,
            diagnostics: TaskSecondaryDiagnosticsSnapshot::from_protocol(&Default::default())
                .expect("empty diagnostics"),
            counters: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TaskReadError {
    OwnerMissing,
}

pub(crate) struct TaskReadBinding {
    identity: TaskIdentity,
    current: RwLock<Option<Arc<TaskReadSnapshot>>>,
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone)]
pub struct TaskStatusRead(pub(crate) Arc<TaskReadBinding>);
#[cfg(novarocks_dev_controls)]
impl TaskStatusRead {
    pub fn current(&self) -> Result<TaskStatus, TaskReadError> {
        Ok(self.0.snapshot()?.status.clone())
    }
    pub fn convergence(&self) -> Result<TaskConvergenceSnapshot, TaskReadError> {
        Ok(self.0.snapshot()?.convergence)
    }
}

impl TaskReadBinding {
    pub fn new(identity: TaskIdentity) -> Self {
        Self {
            identity,
            current: RwLock::default(),
        }
    }

    #[cfg(test)]
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub fn snapshot(&self) -> Result<Arc<TaskReadSnapshot>, TaskReadError> {
        self.current
            .read()
            .expect("published Task snapshot")
            .clone()
            .ok_or(TaskReadError::OwnerMissing)
    }

    /// The writer commits status, convergence and counters together. Only a
    /// first transition to terminal produces a terminal protocol observation.
    pub fn commit(&self, snapshot: TaskReadSnapshot) -> Option<TaskProtocolEvent> {
        assert_eq!(snapshot.status.identity(), self.identity);
        let state = snapshot.status.state();
        let next = Arc::new(snapshot);
        let previous = self
            .current
            .write()
            .expect("published Task snapshot")
            .replace(next);
        (state.is_terminal() && previous.is_none_or(|old| !old.status.is_terminal()))
            .then(|| TaskProtocolEvent::task_terminal_retained(self.identity, state))
    }
}

/// Classify from the actual decision, including replays and conflicts.
/// A lost RPC waiter does not erase an already accepted creation.
pub(crate) fn protocol_event(
    operation: TaskOperationId,
    kind: OperationKind,
    reply: &Reply,
) -> Option<TaskProtocolEvent> {
    let body = match reply {
        Reply::Control(body) => match body.as_ref() {
            WorkerControlReplyBody::NodeExecution(ack) => return node_event(operation, kind, ack),
            WorkerControlReplyBody::CreateNodeExecution(body) => body.as_ref(),
            _ => return None,
        },
        Reply::Node(body) => body.as_ref(),
        Reply::DynamicFilters(..) => return None,
    };
    match body {
        WorkerNodeExecutionReplyBody::Create { outcome, receipt } => {
            let original = crate::CreateTaskOutcome::acknowledged(
                operation,
                *outcome,
                receipt.as_ref().clone(),
            );
            TaskProtocolEvent::create_task(receipt.identity(), &original)
        }
        WorkerNodeExecutionReplyBody::NodeExecution(ack) => node_event(operation, kind, ack),
        _ => None,
    }
}

fn node_event(
    operation: TaskOperationId,
    kind: OperationKind,
    ack: &novarocks_worker_decisions::node_execution::NodeExecutionAcknowledgement,
) -> Option<TaskProtocolEvent> {
    let identity = ack.receipt.node_execution();
    let receipt = crate::NodeExecutionOutcome::acknowledged(
        operation,
        ack.outcome,
        ack.receipt.as_ref().clone(),
    );
    match kind {
        OperationKind::CreationHeader => {
            TaskProtocolEvent::establish_node_execution(identity, &receipt)
        }
        OperationKind::AbortNodeExecution => {
            TaskProtocolEvent::abort_node_execution(identity, &receipt)
        }
        OperationKind::ReleaseNodeExecution => {
            TaskProtocolEvent::release_node_execution(identity, &receipt)
        }
        _ => None,
    }
}

pub(crate) fn observe(ports: &TaskExecutionPorts, event: TaskProtocolEvent) {
    let created = matches!(event, TaskProtocolEvent::TaskCreateApplied { .. });
    ports.observe(event);
    if created {
        ports.record_task_created();
    }
}

/// One immutable publication per node execution. Receivers only own the
/// diagnostic value and a wakeup, never the execution host or the stream.
pub(crate) type FinalNodeExecutionResult =
    Result<crate::FinalNodeExecutionEvidence, novarocks_execution_types::OperationOutcome>;
pub(crate) type FinalInfoExpiry =
    Arc<std::sync::OnceLock<novarocks_worker_decisions::retention::RetentionOrigin>>;
pub(crate) type FinalNodeExecutionRead =
    tokio::sync::watch::Receiver<Option<FinalNodeExecutionResult>>;
/// Failure cleanup and a real sealing worker can finish concurrently.
/// Every early and late reader must observe the same first decision.
pub(crate) fn publish_final_node_execution(
    sender: &tokio::sync::watch::Sender<Option<FinalNodeExecutionResult>>,
    result: FinalNodeExecutionResult,
) -> bool {
    sender.send_if_modified(|value| {
        if value.is_some() {
            return false;
        }
        *value = Some(result);
        true
    })
}
pub(crate) async fn await_final_node_execution(
    mut read: FinalNodeExecutionRead,
    deadline: std::time::Instant,
) -> FinalNodeExecutionResult {
    use novarocks_execution_types::OperationOutcome;
    if std::time::Instant::now() >= deadline {
        return Err(OperationOutcome::OperationTimedOut);
    }
    let result = tokio::time::timeout_at(deadline.into(), read.wait_for(Option::is_some))
        .await
        .map_err(|_| OperationOutcome::OperationTimedOut)?
        .map_err(|_| OperationOutcome::Gone)?;
    result
        .as_ref()
        .expect("wait predicate required a published value")
        .clone()
}

#[cfg(test)]
mod tests;
