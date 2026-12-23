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

//! Creation and closure evidence for a single frozen node execution.
use crate::{
    error::TaskExecutionError,
    input::{AckPayload, OperationReply},
    operation::OperationDispatchResult as D,
    remote_operation::{RemoteOperation, Replay},
};
use novarocks_coordination_types::logical_port::WorkerClosure;
use novarocks_coordination_types::{AttemptActionId, AttemptIssueSettlement as S};
use novarocks_execution_types::{
    NodeExecutionRef, NodeExecutionState, OperationKind, TaskIdentity, TaskOperationId,
};
use std::collections::BTreeSet;
#[derive(Debug)]
pub(crate) struct HeaderRequest {
    pub id: TaskOperationId,
    pub members: Vec<TaskIdentity>,
}

#[derive(Debug)]
pub struct RemoteNodeExecution {
    identity: NodeExecutionRef,
    pub(crate) header: Option<RemoteOperation<HeaderRequest>>,
    uncertain: bool,
    confirmed: bool,
    closure: Option<WorkerClosure>,
    pub(crate) counts: BTreeSet<TaskIdentity>,
    pub(crate) observation_lost: bool,
}
impl RemoteNodeExecution {
    pub(crate) fn new(identity: NodeExecutionRef) -> Self {
        Self {
            identity,
            header: None,
            uncertain: false,
            confirmed: false,
            closure: None,
            counts: BTreeSet::new(),
            observation_lost: false,
        }
    }
    pub fn acknowledged(&self) -> bool {
        self.confirmed
    }
    pub fn closed(&self) -> bool {
        self.closure.is_some()
    }
    pub(crate) fn has_unknown_dispatch(&self) -> bool {
        self.uncertain
    }
    pub fn may_have_started(&self) -> bool {
        self.confirmed
            || self.uncertain
            || self
                .header
                .as_ref()
                .is_some_and(|op| op.state.in_flight.is_some())
    }
    pub(crate) fn stop_header(&mut self) -> Option<(TaskOperationId, Replay)> {
        let header = self.header.as_mut()?;
        let id = header.request.id;
        let timer = header.state.replay.take();
        if header.state.in_flight.is_none() {
            self.header = None;
        }
        timer.map(|timer| (id, timer))
    }
    pub fn closure(&self) -> Option<WorkerClosure> {
        self.closure
    }
    pub(crate) fn confirm_closure(
        &mut self,
        fact: WorkerClosure,
    ) -> Result<(), TaskExecutionError> {
        if let Some(previous) = self.closure {
            if previous.abort_cause() != fact.abort_cause() {
                return Err(TaskExecutionError::DomainReceipt(
                    "Worker changed the original node close decision".into(),
                ));
            }
            if matches!(previous, WorkerClosure::Gone(_))
                || matches!(previous, WorkerClosure::TerminalRetained(_))
                    && !matches!(fact, WorkerClosure::Gone(_))
            {
                return Ok(());
            }
        }
        self.closure = Some(fact);
        Ok(())
    }
    pub(crate) fn settle(
        &mut self,
        send: AttemptActionId,
        reply: Option<&OperationReply>,
    ) -> Result<S, TaskExecutionError> {
        let header = self
            .header
            .as_mut()
            .ok_or(TaskExecutionError::UnknownOperation)?;
        header.state.receive(send)?;
        let Some(r) = reply else {
            return Ok(S::DefinitelyUnsent);
        };
        if r.operation_id != header.request.id || r.kind != OperationKind::CreationHeader {
            self.uncertain = true;
            return Err(TaskExecutionError::UnknownOperation);
        }
        Ok(match r.dispatch_result() {
            D::IngressRejected(reason) if reason.proves_non_admission() => S::PreWorkerRejected,
            D::DefinitelyUnsent | D::NonWorkerRejected => S::DefinitelyUnsent,
            D::WorkerReceipt(receipt) => {
                if receipt.outcome() == novarocks_execution_types::OperationOutcome::OwnerFailed {
                    self.uncertain = true;
                }
                if r.is_applied() {
                    let AckPayload::NodeExecution(fact) = r.payload() else {
                        self.uncertain = true;
                        return Err(TaskExecutionError::MissingReceipt(r.kind));
                    };
                    if fact.node_execution() != self.identity
                        || fact.state() != NodeExecutionState::Active
                        || fact.termination_cause().is_some()
                    {
                        self.uncertain = true;
                        return Err(TaskExecutionError::DomainReceipt(
                            "creation header acknowledgement differs from the active node execution"
                                .into(),
                        ));
                    }
                    self.confirmed = true;
                }
                S::Worker(receipt.outcome())
            }
            _ => {
                self.uncertain = true;
                S::TransportUnknown
            }
        })
    }
}
#[cfg(test)]
mod tests;
