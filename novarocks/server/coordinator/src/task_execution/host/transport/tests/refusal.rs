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

//! Preserve settled Worker refusals and original report identity.

mod create;

use super::super::AttemptCreationHeaderMaterial;
use crate::{
    query_execution::lifecycle_plan::QueryCredentialLeases,
    task_execution::{
        host::adapter::tests::start,
        intent::{AckPayload, OperationAcknowledgement},
        sources::AttemptCreationHeaderFacts,
    },
};
use novarocks_attempt::port_output::{AttemptTerminal, AttemptToLogicalBody};
use novarocks_attempt::{
    AttemptCore, AttemptStep, Core, InputSelection,
    effect::{AttemptEffect, EffectBody, OperationIntent, Publication},
    error::TaskExecutionError,
    failure::AttemptFailure,
    input::{
        AttemptInput, AttemptInputClaim, AttemptInputId, AttemptSourceCut, AttemptSourceId,
        ExecutorFact, PublicationApplied,
    },
    start::{AttemptSources, AttemptStart},
};

use novarocks_control_runtime::actor_turn::Clock;
use novarocks_control_runtime_core::identity::Tick;
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptFailureClass, LogicalToAttemptBody, MonotonicInstant,
};
use novarocks_execution_types::{NodeExecutionRef, OperationKind, OperationOutcome, SafeDetail};
use novarocks_query::execution_error::ExecutionFailureSite;
use novarocks_workload_control::CancellationReason;
use std::{
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

fn id(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

#[derive(Default)]
struct SampleClock(AtomicU64);

impl SampleClock {
    fn set_seconds(&self, seconds: u64) {
        self.0.store(seconds * 1_000_000_000, Ordering::SeqCst);
    }

    fn instant(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_nanos(self.now().0))
    }
}

impl Clock for SampleClock {
    fn now(&self) -> Tick {
        Tick(self.0.load(Ordering::SeqCst))
    }
}

use novarocks_coordination_types::{AttemptActionId, AttemptIssueSettlement};
use novarocks_execution_types::TaskOperationId;

struct Cut {
    core: Core,
    sources: AttemptSources,
    clock: SampleClock,
    owner: PortOwner,
    material: AttemptCreationHeaderMaterial,
    next: u64,
    round_failure: Option<AttemptFailure>,
}
impl Cut {
    fn step(&mut self, source: AttemptSourceId, input: AttemptInput) -> AttemptStep {
        self.next += 1;
        let input_id = AttemptInputId(id(self.next));
        self.core
            .handle(
                self.clock.instant(),
                AttemptInputClaim {
                    source,
                    input: input_id,
                    backend_cut: Some(AttemptSourceCut {
                        source: self.sources.backend_source,
                        tail: (source == self.sources.backend_source).then_some(input_id),
                    }),
                    selected_cut: Some(AttemptSourceCut {
                        source: self.sources.observation,
                        tail: None,
                    }),
                },
                input,
            )
            .unwrap()
    }
    async fn advance(&mut self, step: AttemptStep) -> Vec<AttemptEffect> {
        let mut pending = std::collections::VecDeque::from([step]);
        let mut retained = Vec::new();
        while let Some(step) = pending.pop_front() {
            if let Some(Err(cause)) = step.round_result {
                assert!(self.round_failure.replace(cause).is_none());
            }
            for effect in step.effects {
                match effect.body {
                    EffectBody::Port(ref message)
                        if matches!(message.body, AttemptToLogicalBody::HeaderDispatch { .. }) =>
                    {
                        let projected =
                            novarocks_attempt::port_projection::project_attempt_message(
                                message,
                                &mut |_| None,
                                &mut |_, _, _| None,
                            )
                            .unwrap();
                        self.owner.publish(projected, self.clock.instant()).await;
                    }
                    EffectBody::Publish(publish) => {
                        let applied = match publish {
                            Publication::ProtocolBatch(_) => {
                                PublicationApplied::ProtocolBatch { published: true }
                            }
                            Publication::Counter(_) => PublicationApplied::Counter,
                            other => panic!("unexpected publication {other:?}"),
                        };
                        pending.push_back(self.step(
                            self.sources.publication,
                            AttemptInput::Executor(ExecutorFact::PublicationApplied {
                                effect: effect.id,
                                result: Ok(applied),
                            }),
                        ));
                    }
                    EffectBody::ReleaseCreationPayload { .. } | EffectBody::Withdraw { .. } => {}
                    _ => retained.push(effect),
                }
            }
        }
        retained
    }
    async fn new(
        header_only: bool,
    ) -> (
        Self,
        AttemptActionId,
        Box<[OperationIntent]>,
        NodeExecutionRef,
    ) {
        let mut start = start();
        let node_execution = *start.plan.headers.keys().next().unwrap();
        let facts = AttemptCreationHeaderFacts::freeze(
            Default::default(),
            [(node_execution.worker_process_id(), Default::default())],
            Default::default(),
            &QueryCredentialLeases::empty(),
        )
        .unwrap();
        let mut preparation = super::super::CreationHeaderMaterialPreparation::new();
        preparation
            .freeze(
                &facts,
                [node_execution],
                start.plan.wait_caps.for_kind(OperationKind::CreationHeader),
            )
            .unwrap();
        let (quotes, material) = preparation.take_material(&mut id(500)).unwrap();
        start.plan.headers = quotes;
        if header_only {
            start.plan.transport.ordinary_request_max_bytes =
                start.plan.transport.ordinary_response_limit_field_bytes
                    + start.plan.headers[&node_execution].size.request.max(
                        start.plan.graph.tasks[&start.plan.graph.root.task_id()]
                            .creation
                            .size
                            .request,
                    );
        }
        let owner = PortOwner::new(&mut start).await;
        let sources = start.sources;
        let mut cut = Self {
            core: <Core as AttemptCore>::new(
                start,
                crate::task_execution::manifest_projection::price_task,
            )
            .unwrap(),
            sources,
            clock: SampleClock::default(),
            owner,
            material,
            next: 100,
            round_failure: None,
        };
        let boot = cut.step(sources.actor, AttemptInput::Bootstrap);
        assert!(boot.effects.is_empty());
        assert_eq!(
            boot.selection,
            InputSelection::Prefer(sources.backend_source)
        );
        let start = cut.step(sources.actor, AttemptInput::StartProtocol);
        let mut effects = cut.advance(start).await;
        assert_eq!(effects.len(), 1);
        let send = effects.pop().unwrap();
        let EffectBody::SendBatch { batch } = send.body else {
            panic!("the original request must be dispatched")
        };
        assert_eq!(batch.operations.len(), if header_only { 1 } else { 2 });
        let header = &batch.operations[0];
        assert_eq!(header.kind(), OperationKind::CreationHeader);
        let canonical = cut.material.resolve(header).unwrap();
        cut.assert_record(
            0,
            node_execution,
            header.operation_id(),
            send.id,
            AttemptIssueSettlement::TransportOwned,
        );
        let started = cut.step(
            sources.transport,
            AttemptInput::Executor(ExecutorFact::SendStarted {
                effect: send.id,
                started_at: cut.clock.instant(),
            }),
        );
        assert!(cut.advance(started).await.is_empty());
        assert!(Arc::ptr_eq(
            &canonical,
            &cut.material.resolve(header).unwrap()
        ));
        (cut, send.id, batch.operations, node_execution)
    }
    fn assert_record(
        &self,
        index: usize,
        p: NodeExecutionRef,
        original: TaskOperationId,
        generation: AttemptActionId,
        expected: AttemptIssueSettlement,
    ) {
        use novarocks_coordination_types::logical_port::AttemptToLogicalBody as Body;
        assert!(
            matches!(self.owner.sent[index].body,Body::HeaderDispatch{send,node_execution,operation_id,settlement} if send==generation&&node_execution==p&&operation_id==original&&settlement==expected)
        );
    }
    async fn original_refusal(
        &mut self,
        op: &OperationIntent,
        generation: AttemptActionId,
        node_execution: NodeExecutionRef,
    ) {
        let operation_id = op.operation_id();
        let detail = if matches!(op, OperationIntent::CreationHeader { .. }) {
            "original header process mismatch"
        } else {
            "original Create process mismatch"
        };
        let raw = OperationAcknowledgement::worker_receipt(
            operation_id,
            op.kind(),
            OperationOutcome::IdentityMismatch,
            AckPayload::None,
        )
        .with_detail(Some(SafeDetail::truncating(detail)));
        let rejection = raw.worker_header().unwrap();
        let expected = AttemptFailure::TaskProtocol(Box::new(match op {
            OperationIntent::CreationHeader { .. } => TaskExecutionError::PreReadyHeaderRejected {
                prior_unknown: false,
                node_execution,
                operation_id,
                rejection,
            },
            OperationIntent::CreateTask { identity, .. } => TaskExecutionError::OperationFailed {
                task: Some(*identity),
                create_rejected_without_custody: true,
                node_execution,
                operation_id,
                kind: op.kind(),
                rejection,
            },
            other => panic!("unexpected refusal {other:?}"),
        }));
        let receipt = raw
            .attempt_observation(operation_id, generation, false, None)
            .unwrap();
        let refused = self.step(
            self.sources.backend_source,
            AttemptInput::Executor(ExecutorFact::Operation(receipt)),
        );
        let effects = self.advance(refused).await;
        let terminal = effects
            .iter()
            .find_map(|effect| match &effect.body {
                EffectBody::Port(port)
                    if matches!(port.body, AttemptToLogicalBody::AttemptTerminal(_)) =>
                {
                    Some(port)
                }
                _ => None,
            })
            .expect("original terminal after refusal");
        assert_eq!(self.round_failure.as_ref(), Some(&expected));
        assert!(
            matches!(&terminal.body,AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(original)) if original==&expected)
        );
        let projected = novarocks_attempt::port_projection::project_attempt_message(
            terminal,
            &mut |_| None,
            &mut |_, _, _| None,
        )
        .unwrap();
        let novarocks_coordination_types::logical_port::AttemptToLogicalBody::AttemptTerminal(
            novarocks_coordination_types::logical_port::AttemptTerminal::Failed(failure),
        ) = projected.body
        else {
            panic!("expected original failure")
        };
        assert_eq!(failure.class(), AttemptFailureClass::ContractViolation);
        assert_eq!(
            failure.input().site(),
            ExecutionFailureSite::Operation {
                node_execution,
                operation_id,
                kind: op.kind()
            }
        );
        assert_eq!(failure.input().detail().as_str(), detail);
    }
}

#[tokio::test]
async fn original_header_only_refusal_is_immediately_terminal_after_settlement() {
    let (mut cut, send, operations, p) = Cut::new(true).await;
    cut.clock.set_seconds(1);
    cut.original_refusal(&operations[0], send, p).await;
    cut.assert_record(
        1,
        p,
        operations[0].operation_id(),
        send,
        AttemptIssueSettlement::Worker(OperationOutcome::IdentityMismatch),
    );
    assert_eq!(cut.owner.sent.len(), 2);
    cut.owner.finish().await;
}

struct PortOwner {
    fixture: crate::fixtures::CoordinatorFixture,
    logical: crate::fixtures::LogicalCase,
    attempt: crate::fixtures::AttemptCase,
    sent: Vec<novarocks_coordination_types::logical_port::AttemptToLogical>,

    now: MonotonicInstant,
}
impl PortOwner {
    async fn new(start: &mut AttemptStart) -> Self {
        use crate::fixtures::{AttemptScript, CoordinatorFixture, LogicalScript};
        let mut initial = LogicalScript::start(700, 0);
        initial.identity = start.activation.identity.execution().query_id();
        initial.actor_instance = start.activation.identity.actor();
        initial.first_attempt.activation = start.activation.identity;
        initial.first_attempt.node_executions = start.plan.headers.keys().copied().collect();
        let mut fixture = CoordinatorFixture::new();
        let logical = fixture.install_logical(initial, LogicalScript::default());
        let attempt = fixture
            .activate_attempt(
                &logical,
                start.activation.identity,
                AttemptScript::default(),
            )
            .await;
        start.sources.actor = AttemptSourceId(id(attempt.registration.actor().get()));
        start.sources.owner = AttemptSourceId(id(logical.registration.actor().get()));
        // These are the pure AP driver's external source descriptors, not
        // registrations or newly granted runtime input positions.
        let source = |n: u64| AttemptSourceId(id(10_000 + n));
        start.sources.publication = source(1);

        start.sources.process = source(3);
        start.sources.backend_source = source(4);
        start.sources.observation = source(5);

        start.sources.membership = source(7);
        start.sources.subscription = source(8);
        start.sources.transport = source(9);
        Self {
            fixture,
            logical,
            attempt,
            sent: Vec::new(),

            now: MonotonicInstant::ORIGIN,
        }
    }
    fn activation(&self) -> AttemptActivationIdentity {
        self.attempt.activation
    }
    fn advance_to(&mut self, now: MonotonicInstant) {
        assert!(now >= self.now);
        self.fixture
            .advance_time(now.saturating_duration_since(self.now));
        self.now = now;
    }
    async fn turn(&mut self) {
        self.fixture
            .progress(
                crate::fixtures::ProgressSelection::All,
                crate::fixtures::ProgressBudget::default(),
            )
            .await;
    }
    fn assert_unconcluded(&self) {
        use novarocks_logical_execution::effect::{
            BackendEffect, ConsumerEffect, LogicalEffectBody,
        };
        let actual = self.fixture.observe(&self.logical);
        assert!(!actual.failed);
        assert!(!actual.effects.iter().any(|e| matches!(
            e,
            LogicalEffectBody::Consumer(
                ConsumerEffect::PublishFailure(_) | ConsumerEffect::PublishCompletion
            )
        )));
        assert_eq!(
            actual
                .effects
                .iter()
                .filter(|e| matches!(
                    e,
                    LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
                ))
                .count(),
            1
        );
    }
    async fn publish(
        &mut self,
        message: novarocks_coordination_types::logical_port::AttemptToLogical,
        now: MonotonicInstant,
    ) {
        assert_eq!(message.activation, self.activation());
        self.advance_to(now);
        let action = message.action;
        self.sent.push(message.clone());
        self.attempt.script.enqueue_original(message);
        for _ in 0..256 {
            self.turn().await;
            if self.attempt.script.published().contains(&action) && !self.attempt.occupied() {
                self.assert_unconcluded();
                return;
            }
        }
        panic!(
            "the actual LP did not retire the original header fact: {:?}",
            self.sent
        );
    }
    async fn stop(
        &mut self,
    ) -> (
        novarocks_control_runtime_core::identity::InputId,
        novarocks_coordination_types::LogicalToAttempt,
    ) {
        self.logical
            .request_cancel(CancellationReason::Requested)
            .unwrap();
        for _ in 0..256 {
            if let Some(original) = self
                .attempt
                .script
                .received_inputs()
                .into_iter()
                .find(|(_, m)| matches!(m.body, LogicalToAttemptBody::Stop { .. }))
            {
                assert!(matches!(&original.1.body, LogicalToAttemptBody::Stop {
                    reason: novarocks_coordination_types::AttemptStopReason::Client,
                    failure,
                } if failure.input().site() == ExecutionFailureSite::Coordinator));
                let LogicalToAttemptBody::Stop { failure, .. } = &original.1.body else {
                    unreachable!()
                };
                assert_eq!(
                    failure.input().fact(),
                    novarocks_execution_types::failure::FailureProjection::failure_fact(
                        &novarocks_coordination_types::QueryFailureReason::Cancelled
                    )
                );
                return original;
            }
            self.turn().await;
        }
        panic!("the original Scope latch did not reach the actual LP/AP Stop port");
    }
    async fn finish(mut self) {
        use novarocks_coordination_types::{
            AttemptConvergenceClosure, AttemptNodeExecutionConvergence,
            logical_port::AttemptToLogicalBody,
        };
        use novarocks_logical_execution::effect::{ConsumerEffect, LogicalEffectBody};
        // The pure AP decision probe has already ended. Close the SAME actual
        // carrier through the original Scope cancellation and explicit script
        // facts. A script fact is never claimed to be a real remote RPC exit.
        self.stop().await;
        let roster = self.logical.start.first_attempt.node_executions.to_vec();
        let closure = self
            .attempt
            .script
            .enqueue(AttemptToLogicalBody::ConvergenceProgress {
                local_exited: false,
                closure: Some(Arc::new(AttemptConvergenceClosure::Evidence(
                    roster
                        .into_iter()
                        .map(|p| (p, AttemptNodeExecutionConvergence::WorkerProcessReplaced))
                        .collect(),
                ))),
                lifecycle_runtime_filters: None,
            });
        let local = self
            .attempt
            .script
            .enqueue(AttemptToLogicalBody::ConvergenceProgress {
                local_exited: true,
                closure: None,
                lifecycle_runtime_filters: None,
            });
        self.logical.script.run.open();
        let mut concluded = false;
        for _ in 0..256 {
            self.turn().await;
            let actual = self.fixture.observe(&self.logical);
            if self.attempt.script.published().contains(&closure)
                && self.attempt.script.published().contains(&local)
                && actual.effects.iter().any(|e| {
                    matches!(
                        e,
                        LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(_))
                    )
                })
            {
                concluded = true;
                break;
            }
        }
        assert!(
            concluded,
            "actual cancellation and both explicit closure facts must be consumed before Registry close"
        );
        assert_eq!(
            self.attempt
                .script
                .received()
                .iter()
                .filter(|m| matches!(m.body, LogicalToAttemptBody::Stop { .. }))
                .count(),
            1,
            "the same original cancellation produces one Stop, even after a repeated request"
        );
        self.fixture.finish().await;
        assert!(
            self.attempt.exited(),
            "the real AP Actor/Scope must exit independently of its scripted local fact"
        );
        let history =
            crate::fixtures::history::CapturedHistory::drain(&self.fixture.history(), usize::MAX);
        history
            .check_completed_runtime(self.fixture.runtime(), self.fixture.ledger())
            .unwrap();
    }
}

/// A transport becoming ready may lose to withdrawal. If it wins, the
/// physical reply stays attached to this send even after the retry position
/// has been installed. Exercise the real gate, exit custody and receipt table.
#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_ready_withdrawal_and_late_original_report_retirement() {
    use crate::task_execution::host::{
        port::abort::{AbortReceiptSlot, AbortReceiptTable},
        transport::SendKey,
    };
    use novarocks_control_runtime::{
        completion::ReportSlot,
        exit_custody::{ExitCustody, ExitCustodyPhase},
        exit_work::{GatedNotStarted, GatedOutcome, GatedWork, HandoffCell, PanicSink, Withdrawal},
        reported_work::ReportedWork,
        transaction::RuntimeLedger,
    };
    use novarocks_control_runtime_core::{
        capacity::{ReservationResources, ResourceVector},
        completion::ConsumerKind,
        identity::{ConsumerId, Generation},
        owned_storage::OwnedSlotNeed,
        scope::{WorkAdmission, WorkKind},
    };
    use novarocks_coordination_types::{IdSeed, OperationIds};
    use novarocks_execution_types::{NodeExecutionReceipt, NodeExecutionState};
    use std::{
        future::Future,
        task::{Context, Poll, Waker},
    };

    use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
    let node_execution = *start().plan.headers.keys().next().unwrap();
    // Aggregate coverage outside the explored model. The gate and the
    // receipt table are the actual production objects, so put explicit
    // Loom scheduling points at the boundaries of their synchronous calls.
    const WITHDRAWN: u8 = 1;
    const EARLY: u8 = 2;
    const LATE: u8 = 4;
    let coverage = Arc::new(AtomicU8::new(0));
    let observed = coverage.clone();
    loom::model(move || {
        let table = AbortReceiptTable::new(AttemptActivationIdentity::from_parts(
            71,
            node_execution.query_execution_id(),
            8,
        ));
        let key = SendKey {
            operation: OperationIds::new(IdSeed::new(21, 17)).issue(),
            generation: AttemptActionId::new(id(5)),
        };
        let retry = SendKey {
            generation: AttemptActionId::new(id(6)),
            ..key
        };
        let original = Arc::new(AbortReceiptSlot::new(key, node_execution));
        table.register(&original).unwrap();
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let generation = Generation::new(1).unwrap();
        let scope = ledger.open_scope_next(None, generation).unwrap();
        let (work, mut capacity) = scope
            .reserve_next(
                generation,
                ReservationResources::new(
                    ResourceVector::default(),
                    OwnedSlotNeed {
                        work_headers: 1,
                        completions: 1,
                        captures: 1,
                        ..Default::default()
                    },
                ),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let consumer = ConsumerId::new(1).unwrap();
        let report = ReportSlot::reserve_next(
            &mut capacity,
            generation,
            1,
            [(consumer, ConsumerKind::Observer)],
        )
        .unwrap();
        let (custody, exit) = ExitCustody::from_admitted(
            ReportedWork::try_new(work, capacity, report.clone()).unwrap(),
        );
        let gate = Arc::new(HandoffCell::new());
        let job = GatedWork::new(exit, original.clone(), gate.clone(), PanicSink::new());
        let events = loom::sync::Arc::new(loom::sync::atomic::AtomicUsize::new(0));
        let poll = events.clone();
        let ready = events.clone();
        let reply = events.clone();
        let running = loom::thread::spawn(move || {
            let mut future = Box::pin(job.run(
                generation,
                async move {
                    ready.fetch_add(1, SeqCst);
                },
                move |slot, ()| async move {
                    reply.fetch_add(1, SeqCst);
                    let ack = OperationAcknowledgement::worker_receipt(
                        key.operation,
                        OperationKind::AbortNodeExecution,
                        OperationOutcome::Accepted,
                        AckPayload::NodeExecution(NodeExecutionReceipt::new(
                            node_execution,
                            NodeExecutionState::TerminalRetained,
                        )),
                    );
                    slot.record(&ack).unwrap();
                },
            ));
            // Even a withdrawn job must reach a model-visible scheduling
            // point before its first check of the real handoff cell.
            poll.fetch_add(1, SeqCst);
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        });
        events.fetch_add(1, SeqCst);
        let withdrawal = gate.withdraw();
        let next = Arc::new(AbortReceiptSlot::new(retry, node_execution));
        table.register(&next).unwrap();
        assert!(!table.retire(key));
        let before_join = {
            events.fetch_add(1, SeqCst);
            table.resolve(node_execution, key.operation, key.generation)
        };
        match (withdrawal, running.join().unwrap()) {
            (
                Withdrawal::Withdrawn,
                Poll::Ready(Ok(GatedOutcome::NotStarted(GatedNotStarted::Withdrawn))),
            ) => {
                observed.fetch_or(WITHDRAWN, SeqCst);
                assert!(before_join.is_none());
                assert!(original.original_for_test().is_none());
            }
            (Withdrawal::TooLate, Poll::Ready(Ok(GatedOutcome::Completed(())))) => {
                observed.fetch_or(if before_join.is_some() { EARLY } else { LATE }, SeqCst);
                let receipt = table
                    .resolve(node_execution, key.operation, key.generation)
                    .unwrap();
                assert_eq!(receipt.generation, key.generation);
                assert_eq!(receipt.outcome, OperationOutcome::Accepted);
                report.consume(consumer).unwrap();
            }
            other => panic!("inconsistent original handoff {other:?}"),
        }
        assert!(
            table
                .resolve(node_execution, retry.operation, retry.generation)
                .is_none()
        );
        assert!(!table.retire(key));
        drop(original);
        assert!(table.retire(key));
        assert!(!table.retire(retry));
        drop(next);
        assert!(table.retire(retry));
        assert_eq!(custody.phase(), ExitCustodyPhase::Exited);
        assert!(custody.try_retire().unwrap());
        ledger.reap_scope_ready(scope.id(), 1).unwrap();
        scope.close_external().unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(ledger.is_empty());
    });
    assert_eq!(coverage.load(SeqCst), WITHDRAWN | EARLY | LATE);
}
