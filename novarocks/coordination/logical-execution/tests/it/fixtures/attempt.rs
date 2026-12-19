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

//! Exercise the original activation and exact dispatch identity through public ports.
use super::super::support::*;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination_types::{
    AttemptIssueSettlement, ExecutionFailure, ExecutionFailureInput, ExecutionFailureSite,
    QueryFailureReason,
};
use novarocks_execution_types::{
    NodeExecutionRef, SafeDetail, TaskOperationId, failure::FailureProjection,
};
use std::{num::NonZeroU64, time::Duration};
pub(crate) fn at(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}
pub(crate) fn operation(tag: u128) -> TaskOperationId {
    OperationIds::new(IdSeed::new(tag, 400)).issue()
}
pub(crate) fn participant(attempt: u64, backend: u128) -> NodeExecutionRef {
    NodeExecutionRef::new(
        activation(attempt).execution(),
        CoordinatorProcessId::try_from_bytes(operation(900).to_bytes()).unwrap(),
        if backend == 1 {
            root(attempt).worker_process_id()
        } else {
            WorkerProcessId::try_from_bytes(operation(1000 + backend).to_bytes()).unwrap()
        },
    )
}
pub(crate) fn roster(attempt: u64) -> Vec<NodeExecutionRef> {
    vec![participant(attempt, 1), participant(attempt, 2)]
}

pub(crate) fn backend_failure(attempt: u64, text: &'static str) -> ExecutionFailure {
    ExecutionFailure::from_input(ExecutionFailureInput::new(
        QueryFailureReason::BackendLost.failure_fact(),
        SafeDetail::truncating(text),
        ExecutionFailureSite::Backend {
            process: root(attempt).worker_process_id(),
        },
    ))
}
#[derive(Clone, Copy)]
pub(crate) struct Issued {
    pub activation: AttemptActivationIdentity,
    pub node_execution: NodeExecutionRef,
    pub send: AttemptActionId,
    pub operation: TaskOperationId,
}
pub(crate) struct AttemptFixture {
    pub f: Fixture,
    next: u64,
}
impl AttemptFixture {
    pub(crate) fn new(output: LogicalOutputMode) -> Self {
        let mut original = start(output);
        original.first_attempt.node_executions = roster(1).into_boxed_slice();
        let mut result = Self::unstarted(original);
        result.f.begin();
        result
    }
    pub(crate) fn unstarted(original: LogicalStart) -> Self {
        Self {
            f: Fixture::with_start(original),
            next: 1000,
        }
    }
    pub(crate) fn send_port(&mut self, a: AttemptActivationIdentity, body: AttemptToLogicalBody) {
        self.next += 1;
        self.f
            .send(LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: a,
                action: AttemptActionId::new(NonZeroU64::new(self.next).unwrap()),
                body,
            })));
    }
    pub(crate) fn issue(
        &mut self,
        activation: AttemptActivationIdentity,
        node_execution: NodeExecutionRef,
        tag: u8,
    ) -> Issued {
        let issue = Issued {
            activation,
            node_execution,
            send: AttemptActionId::new(NonZeroU64::new(self.next).unwrap()),
            operation: operation(tag.into()),
        };
        self.settle(issue, AttemptIssueSettlement::TransportOwned)
            .unwrap();
        issue
    }
    pub(crate) fn settle(
        &mut self,
        issue: Issued,
        settlement: AttemptIssueSettlement,
    ) -> Result<(), novarocks_logical_execution::CoreFault> {
        self.next += 1;
        let mut sink = Sink::default();
        self.f.core.handle(
            self.f.now,
            LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: issue.activation,
                action: AttemptActionId::new(NonZeroU64::new(self.next).unwrap()),
                body: AttemptToLogicalBody::HeaderDispatch {
                    send: issue.send,
                    node_execution: issue.node_execution,
                    operation_id: issue.operation,
                    settlement,
                },
            })),
            &mut sink,
        )?;
        self.f.effects.extend(sink.0);
        self.f.core.check_invariants().unwrap();
        Ok(())
    }
    pub(crate) fn dispatch_initial(&mut self, settlement: AttemptIssueSettlement) -> Vec<Issued> {
        roster(1)
            .into_iter()
            .enumerate()
            .map(|(i, p)| {
                let tag = 10 + i as u8;
                let issued = self.issue(activation(1), p, tag);
                self.settle(issued, settlement).unwrap();
                issued
            })
            .collect()
    }
    pub(crate) fn fail(&mut self, a: AttemptActivationIdentity, failure: ExecutionFailure) {
        self.send_port(
            a,
            AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(failure)),
        );
    }
    pub(crate) fn relay(&mut self, a: AttemptActivationIdentity, request: RelayRequest) {
        self.next += 1;
        self.f.send(LogicalInput::Relay {
            source: LogicalSourceId::new(NonZeroU64::new(a.generation()).unwrap()),
            token: LogicalRequestToken::new(NonZeroU64::new(self.next).unwrap()),
            activation: a,
            request,
        });
    }
}
#[derive(Default)]
struct Sink(Vec<LogicalEffect>);
impl EffectSink for Sink {
    fn emit(&mut self, e: LogicalEffect) {
        self.0.push(e);
    }
}
