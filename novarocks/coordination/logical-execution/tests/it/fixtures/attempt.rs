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

//! Exercise the original activation and aggregate readiness through public ports.
use super::super::support::*;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination_types::{
    ExecutionFailure, ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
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
pub(crate) fn backend_failure(attempt: u64, text: &'static str) -> ExecutionFailure {
    ExecutionFailure::from_input(ExecutionFailureInput::new(
        QueryFailureReason::BackendLost.failure_fact(),
        SafeDetail::truncating(text),
        ExecutionFailureSite::Backend {
            process: root(attempt).worker_process_id(),
        },
    ))
}
pub(crate) struct AttemptFixture {
    pub f: Fixture,
    next: u64,
}
impl AttemptFixture {
    pub(crate) fn new(output: LogicalOutputMode) -> Self {
        let original = start(output);
        let mut result = Self::unstarted(original);
        result.f.begin_pending();
        result
    }
    pub(crate) fn unstarted(original: LogicalStart) -> Self {
        Self {
            f: Fixture::with_start(original),
            next: 1000,
        }
    }
    pub(crate) fn send_port(&mut self, a: AttemptActivationIdentity, body: AttemptToLogicalBody) {
        self.f
            .send(LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: a,
                body,
            })));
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
