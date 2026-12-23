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

//! Drive an original logical execution with explicit inputs and an effect log.
use crate::task_execution::tests::start;
use novarocks_coordination_types::{AttemptActivationIdentity, MonotonicInstant};
use novarocks_logical_execution::{
    EffectSink, LogicalActionId, LogicalExecutionCore,
    effect::{BackendEffect, LogicalEffect, LogicalEffectBody},
    input::{ActionResult, LogicalInput},
    start::{
        InitialAttempt, LogicalBudgets, LogicalFinishBoundary, LogicalOutputMode, LogicalPolicy,
        LogicalStart, ObservationBudgets,
    },
};
use std::time::Duration;

#[derive(Default)]
pub(super) struct Log(pub Vec<LogicalEffect>);
impl EffectSink for Log {
    fn emit(&mut self, effect: LogicalEffect) {
        self.0.push(effect);
    }
}

pub(super) struct Logical {
    pub activation: AttemptActivationIdentity,
    pub core: LogicalExecutionCore,
    pub log: Log,
    pub action: LogicalActionId,
}
impl Logical {
    pub fn new(stream: bool) -> Self {
        let original = start();
        let activation = original.activation.identity;
        let start = LogicalStart {
            identity: activation.execution().query_id(),
            actor_instance: activation.actor(),
            policy: LogicalPolicy {
                effect: novarocks_coordination_types::ExecutionEffect::None,
                output: if stream {
                    LogicalOutputMode::ResultStream
                } else {
                    LogicalOutputMode::CompletionOnly
                },
                finish: if stream {
                    LogicalFinishBoundary::ClientEof
                } else {
                    LogicalFinishBoundary::TaskCompletion
                },
                retain_diagnostics: false,
                root_carrier: stream.then(|| novarocks_logical_execution::start::RootCarrier {
                    kind: novarocks_result_types::RootOutputKind::ClientRows,
                    client_rows: Some(
                        novarocks_result_types::ClientRowProfile::try_new(16, 64).unwrap(),
                    ),
                }),
                internal_plan: None,
            },
            budgets: LogicalBudgets {
                operation_wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
                remote_cleanup_timeout: Duration::from_secs(1),
                observation: ObservationBudgets {
                    diagnostics: Duration::from_millis(10),
                    convergence: Duration::from_secs(1),
                },
            },
            first_attempt: InitialAttempt {
                activation,
                node_executions: original.plan.headers.keys().copied().collect(),
            },
            statement_deadline: None,
            id_seed: novarocks_coordination_types::IdSeed::new(1001, 100),
            started_at: MonotonicInstant::ORIGIN,
        };
        let mut core = LogicalExecutionCore::new(start);
        let mut log = Log::default();
        core.handle(MonotonicInstant::ORIGIN, LogicalInput::Started, &mut log)
            .unwrap();
        let action = log
            .0
            .iter()
            .find(|e| {
                matches!(
                    e.body,
                    LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
                )
            })
            .unwrap()
            .action;
        Self {
            activation,
            core,
            log,
            action,
        }
    }
    pub fn apply(&mut self, input: LogicalInput) {
        self.core
            .handle(MonotonicInstant::ORIGIN, input, &mut self.log)
            .unwrap();
    }
    pub fn result(&mut self, result: ActionResult) {
        self.apply(LogicalInput::ActionResult {
            action: self.action,
            result,
        });
    }
    pub fn cancel(&mut self) {
        self.apply(LogicalInput::Cancelled(
            novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
        ));
    }
}
