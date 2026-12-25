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

use novarocks_cluster_types::WorkerProcessId;
pub use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionEffect, IdSeed, MonotonicInstant, OperationIds,
    logical_port::RemoteClosure,
    logical_port::{AttemptTerminal, AttemptToLogical, AttemptToLogicalBody, LogicalToAttemptBody},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
pub use novarocks_execution_types::{
    TaskIdentity, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    root_result::RootResultEnd,
};
pub use novarocks_logical_execution::{
    EffectSink, LogicalActionId, LogicalExecutionCore, LogicalRequestToken, LogicalSourceId,
    effect::*, input::*, start::*,
};
use std::{num::NonZeroU64, time::Duration};
pub fn activation(n: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(
        71,
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(n).unwrap()).unwrap(),
        11 + n,
    )
}
pub fn root(n: u64) -> TaskIdentity {
    let mut ids = OperationIds::new(IdSeed::new(23, 100));
    TaskIdentity::new(
        activation(n).execution(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        WorkerProcessId::try_from_bytes(ids.issue().to_bytes()).unwrap(),
    )
}
pub fn end(packets: u64, rows: u64) -> RootResultEnd {
    RootResultEnd {
        sequence: NonZeroU64::new(packets + 1).unwrap(),
        output_rows: rows,
    }
}
pub fn carrier(internal: bool) -> RootCarrier {
    use novarocks_result_types::{ClientRowProfile, RootOutputKind};
    if internal {
        RootCarrier {
            kind: RootOutputKind::CountOnly,
            client_rows: None,
        }
    } else {
        RootCarrier {
            kind: RootOutputKind::ClientRows,
            client_rows: Some(ClientRowProfile::try_new(16, 64).unwrap()),
        }
    }
}
pub const PLAN: LogicalPlanIdentity = LogicalPlanIdentity([97; 16]);
pub fn start(output: LogicalOutputMode) -> LogicalStart {
    LogicalStart {
        identity: activation(1).execution().query_id(),
        actor_instance: activation(1).actor(),
        policy: LogicalPolicy {
            effect: ExecutionEffect::None,
            output,
            finish: match output {
                LogicalOutputMode::ResultStream => LogicalFinishBoundary::ClientEof,
                LogicalOutputMode::InternalResultStream => LogicalFinishBoundary::ComputationReady,
                LogicalOutputMode::CompletionOnly => LogicalFinishBoundary::TaskCompletion,
            },
            retain_diagnostics: false,
            root_carrier: (output != LogicalOutputMode::CompletionOnly)
                .then(|| carrier(output == LogicalOutputMode::InternalResultStream)),
            internal_plan: (output == LogicalOutputMode::InternalResultStream).then_some(PLAN),
        },
        budgets: LogicalBudgets {
            remote_cleanup_timeout: Duration::from_millis(100),
            observation: ObservationBudgets {
                diagnostics: Duration::from_millis(20),
                convergence: Duration::from_millis(90),
            },
        },
        // Zero-node-execution fixtures isolate logical result/exit contracts.
        // They do not claim distributed topology or physical runtime validation.
        first_attempt: InitialAttempt {
            activation: activation(1),
        },
        statement_deadline: None,
        started_at: MonotonicInstant::ORIGIN,
    }
}
#[derive(Default)]
struct Sink(Vec<LogicalEffect>);
impl EffectSink for Sink {
    fn emit(&mut self, effect: LogicalEffect) {
        self.0.push(effect)
    }
}
pub struct Fixture {
    output: LogicalOutputMode,
    pub core: LogicalExecutionCore,
    pub effects: Vec<LogicalEffect>,
    pub now: MonotonicInstant,
    pub run: Option<LogicalActionId>,
    token: u64,
    pub steps: usize,
}
impl Fixture {
    pub fn new(output: LogicalOutputMode) -> Self {
        Self::with_start(start(output))
    }
    pub fn with_start(start: LogicalStart) -> Self {
        let output = start.policy.output;
        Self {
            output,
            core: LogicalExecutionCore::new(start),
            effects: Vec::new(),
            now: MonotonicInstant::ORIGIN,
            run: None,
            token: 1,
            steps: 0,
        }
    }
    pub fn declared_read_root(
        &self,
        original: novarocks_execution_types::TaskIdentity,
    ) -> Option<novarocks_execution_types::TaskIdentity> {
        (self.output != LogicalOutputMode::CompletionOnly).then_some(original)
    }
    pub fn send(&mut self, input: LogicalInput) {
        let mut out = Sink::default();
        self.steps += 1;
        self.core.handle(self.now, input, &mut out).unwrap();
        self.effects.extend(out.0);
        self.core.check_invariants().unwrap();
        assert_ne!(
            self.core.next_deadline(),
            Some(self.now),
            "immediate work was not drained"
        );
    }
    pub fn take(&mut self, predicate: impl Fn(&LogicalEffectBody) -> bool) -> LogicalEffect {
        let i = self
            .effects
            .iter()
            .position(|effect| predicate(&effect.body))
            .unwrap_or_else(|| panic!("expected effect absent"));
        self.effects.remove(i)
    }
    pub fn result(&mut self, action: LogicalActionId, result: ActionResult) {
        self.send(LogicalInput::ActionResult { action, result })
    }
    pub fn exit(&mut self, action: LogicalActionId) {
        self.send(LogicalInput::ActionExited { action })
    }
    pub fn ack(&mut self, action: LogicalActionId, result: ActionResult) {
        self.result(action, result);
        self.exit(action)
    }
    pub fn acknowledge_original_read_close(&mut self, activation: AttemptActivationIdentity) {
        let close = self.take(|body| matches!(body, LogicalEffectBody::Backend(BackendEffect::SealRootRead { activation: held, .. }) if *held == activation));
        let LogicalEffectBody::Backend(BackendEffect::SealRootRead { sealed, .. }) = close.body
        else {
            unreachable!()
        };
        assert_eq!(sealed.task().query_execution_id(), activation.execution());
        // A public Core action result, never a real port callback or host exit.
        self.ack(close.action, ActionResult::Backend(BackendFact::Applied));
    }
    pub fn begin(&mut self) {
        self.begin_pending();
        self.port(AttemptToLogicalBody::HeadersReady);
    }
    pub fn all_closed(&mut self) {
        self.port(AttemptToLogicalBody::ConvergenceProgress {
            closure: Some(RemoteClosure::AllClosed),
            local_exited: false,
            lifecycle_runtime_filters: None,
        });
    }
    pub fn begin_pending(&mut self) {
        if let Some(expose) = self.begin_unexposed() {
            self.ack(expose, ActionResult::Consumer(ConsumerFact::OutputExposed));
        }
    }
    /// Start the attempt and leave the statement's output handover pending.
    pub fn begin_unexposed(&mut self) -> Option<LogicalActionId> {
        self.send(LogicalInput::Started);
        let register = self.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
            )
        });
        self.ack(
            register.action,
            ActionResult::Governance(GovernanceFact::ObligationRegistered {
                activation: activation(1),
            }),
        );
        let expose = self
            .effects
            .iter()
            .position(|e| {
                matches!(
                    e.body,
                    LogicalEffectBody::Consumer(ConsumerEffect::ExposeOutput { .. })
                )
            })
            .map(|i| self.effects.remove(i).action);
        let activate = self.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
            )
        });
        self.ack(
            activate.action,
            ActionResult::Backend(BackendFact::AttemptActivated {
                activation: activation(1),
                root: self.declared_read_root(root(1)),
            }),
        );
        self.run = Some(
            self.take(|b| {
                matches!(
                    b,
                    LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
                )
            })
            .action,
        );
        expose
    }
    /// Reserve the client position and return the End delivery the core asks for.
    pub fn end_slot_ready(&mut self) -> LogicalActionId {
        let slot = self.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
            )
        });
        self.ack(
            slot.action,
            ActionResult::Consumer(ConsumerFact::EndSlotReady),
        );
        self.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
            )
        })
        .action
    }
    /// Report that the client queue accepted End, as the writer does.
    pub fn hand_off_end(&mut self, action: LogicalActionId) {
        assert!(self.core.end_deliverable(activation(1)));
        assert_ne!(
            self.core.facts().conclusion(),
            Some(LogicalConclusion::Succeeded)
        );
        self.send(LogicalInput::EndHandedOff { action });
    }
    pub fn port(&mut self, body: AttemptToLogicalBody) {
        self.send(LogicalInput::AttemptPort(Box::new(AttemptToLogical {
            activation: activation(1),
            body,
        })));
    }
    pub fn relay(&mut self, request: RelayRequest) -> LogicalRequestToken {
        let token = LogicalRequestToken::new(NonZeroU64::new(self.token).unwrap());
        self.token += 1;
        self.send(LogicalInput::Relay {
            source: LogicalSourceId::new(NonZeroU64::new(1).unwrap()),
            token,
            activation: activation(1),
            request,
        });
        token
    }
    pub fn internal(&mut self, request: InternalRequest) -> LogicalRequestToken {
        let token = LogicalRequestToken::new(NonZeroU64::new(self.token).unwrap());
        self.token += 1;
        self.send(LogicalInput::Internal {
            source: LogicalSourceId::new(NonZeroU64::new(2).unwrap()),
            token,
            activation: activation(1),
            request,
        });
        token
    }
    pub fn finished_root(&mut self) {
        let status = TaskStatus::try_new(
            root(1),
            TaskStatusVersion::new(6).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .unwrap();
        self.port(AttemptToLogicalBody::RootStatus(Box::new(
            novarocks_coordination_types::AttemptRootProjection {
                status,
                failure: novarocks_coordination_types::AttemptRootFailure::None,
            },
        )));
    }
    pub fn open(&mut self, internal: bool) {
        self.relay(RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(internal),
        });
        if !internal {
            let schema = self.take(|b| {
                matches!(
                    b,
                    LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
                )
            });
            self.ack(
                schema.action,
                ActionResult::Consumer(ConsumerFact::SchemaWritten),
            );
        }
    }
    pub fn seal(&mut self) {
        let effect=self.take(|b|matches!(b,LogicalEffectBody::AttemptPort(p) if matches!(p.body,LogicalToAttemptBody::SealRequest)));
        let LogicalEffectBody::AttemptPort(p) = effect.body else {
            unreachable!()
        };
        let LogicalToAttemptBody::SealRequest = p.body else {
            unreachable!()
        };
        self.port(AttemptToLogicalBody::SealResult { result: Ok(()) });
    }
}
