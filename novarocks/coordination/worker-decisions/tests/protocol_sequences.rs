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

//! Contract sequences use explicit identities, time and an inline reservation
//! observer. Driver synchronization and actual holder teardown are separate tests.
#[path = "it/task_statistics.rs"]
mod task_statistics;

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_control_runtime_core::identity::{
    Generation, InputId, ReservationId, ScopeId, ScopedWorkRef, WorkId,
};
use novarocks_execution_types::{
    AbortCause, AcquireParticipationAdmissionTicket, AdmissionTicketId, CancelReason, LeaseReceipt,
    LeaseSequence, LeaseValidFor, OperationOutcome, ParticipationConvergenceReceipt,
    ParticipationConvergenceState, ParticipationConvergenceVersion, ParticipationRef,
    ParticipationState, TaskConclusion, TaskIdentity, TaskOperationId, TaskOutputFacts, TaskState,
    TaskStatus, TaskStatusVersion, TerminationDetail,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_worker_decisions::{
    admission::{
        AdmissionCore, AdmissionTicketConfig, AdmissionTicketObservation, AdmissionTicketRedemption,
    },
    creation::{
        AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId, RequestReplyTag,
    },
    lease::{LeaseBounds, MonotonicInstant, RequestHorizon},
    observation::{
        CoveredObservationFact, CoveredObservationFrame, CoveredSubscriptionError,
        ObservationSource, SubscriptionId,
    },
    participation::{
        ParticipationAbortOrigin, ParticipationClose, ParticipationCommand, ParticipationConfig,
        ParticipationCore, ParticipationEffect, ParticipationEstablishment,
        ParticipationEstablishmentDecision, ParticipationInput, ParticipationMaterialized,
        ParticipationReplyBody, ParticipationRequestSettlement, ParticipationStep, PhysicalFact,
        RequestResult,
    },
    proposal_summary::Proposal,
    retention::RetentionOrigin,
};
use std::time::Duration;
fn bytes(n: u8) -> [u8; 16] {
    let mut bytes = [n; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes
}
// One explicit model process owns these requests. The fixture's non-reused
// input issuance ordinal also names its original R Work; this is plain protocol
// metadata and cannot create runtime Work, capacity or an InputAuthor proof.
fn model_request_author(token: InputId) -> ScopedWorkRef {
    ScopedWorkRef {
        scope: ScopeId::new(1).expect("the model process Scope"),
        work: WorkId::new(token.get()).expect("the original model request ordinal"),
    }
}

fn at(n: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(n))
}
fn operation(n: u8) -> TaskOperationId {
    TaskOperationId::try_from_bytes(bytes(n)).unwrap()
}
fn participation() -> ParticipationRef {
    ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(7101, 7102), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
fn task(n: u32) -> TaskIdentity {
    let c = participation();
    TaskIdentity::new(
        c.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        c.worker_process_id(),
    )
}
fn core(max_preparing: usize) -> ParticipationCore {
    core_with_initial_lease(max_preparing, at(0))
}
fn core_with_initial_lease(
    max_preparing: usize,
    elected_at: MonotonicInstant,
) -> ParticipationCore {
    core_with_establishment(
        ParticipationEstablishment {
            operation: operation(2),
            ticket: AdmissionTicketId::try_from_bytes([4; 16]).unwrap(),
            payload: PayloadId(1),
            semantics: semantics(),
            elected_at,
        },
        max_preparing,
    )
}
fn core_with_establishment(
    establishment: ParticipationEstablishment,

    max_preparing: usize,
) -> ParticipationCore {
    core_from_original_establishment(
        participation(),
        Generation::new(1).unwrap(),
        establishment,
        max_preparing,
    )
}
fn core_from_original_establishment(
    identity: ParticipationRef,
    generation: Generation,
    establishment: ParticipationEstablishment,

    max_preparing: usize,
) -> ParticipationCore {
    ParticipationCore::new(
        identity,
        generation,
        establishment,
        ParticipationConfig {
            max_creation_waiters: 8,
            max_pending_requests: 64,
            max_preparing,
            max_task_bytes: 100,
            step_budget: ParticipationCore::MAX_STEP_WORK,
            lease_bounds: LeaseBounds::DEFAULT,
            metric_publish_interval: Duration::from_millis(100),
            request_horizon: novarocks_worker_decisions::lease::RequestHorizon::DEFAULT,
        },
    )
    .unwrap()
}
#[derive(Default)]
struct Port {
    calls: Vec<AdmissionNeed>,
    next: u64,
    reject: Option<OperationOutcome>,
    typed_reject: Option<AdmissionRefusal>,
    next_participation_input: u64,
    participation_tokens: std::collections::BTreeMap<TaskOperationId, InputId>,
}
impl AdmissionPort for Port {
    fn try_reserve(&mut self, need: AdmissionNeed) -> Result<ReservationId, AdmissionRefusal> {
        self.calls.push(need);
        if let Some(refusal) = &self.typed_reject {
            return Err(refusal.clone());
        }
        if let Some(reject) = self.reject {
            return Err(reject.into());
        }
        self.next += 1;
        Ok(ReservationId::new(self.next).unwrap())
    }
}

#[derive(Debug)]
enum FixtureInput {
    Fact(Box<ParticipationInput>),
    Rpc(TaskOperationId, Box<ParticipationCommand>),
}
impl From<ParticipationInput> for FixtureInput {
    fn from(input: ParticipationInput) -> Self {
        Self::Fact(Box::new(input))
    }
}
fn rpc(operation: TaskOperationId, command: ParticipationCommand) -> FixtureInput {
    FixtureInput::Rpc(operation, Box::new(command))
}
impl Port {
    fn request_token(&self, operation: TaskOperationId) -> InputId {
        *self
            .participation_tokens
            .get(&operation)
            .expect("the fixture issued this actual request")
    }
}
trait FixtureParticipation {
    fn apply_fixture(
        &mut self,
        now: MonotonicInstant,
        input: impl Into<FixtureInput>,
        port: &mut Port,
    ) -> Result<ParticipationStep, novarocks_worker_decisions::participation::CoreError>;
}
impl FixtureParticipation for ParticipationCore {
    fn apply_fixture(
        &mut self,
        now: MonotonicInstant,
        input: impl Into<FixtureInput>,
        port: &mut Port,
    ) -> Result<ParticipationStep, novarocks_worker_decisions::participation::CoreError> {
        match input.into() {
            FixtureInput::Fact(input) => self.handle(now, *input, port),
            FixtureInput::Rpc(operation, command) => {
                // The external fixture issues every token, even for the same wire operation.
                port.next_participation_input += 1;
                let token = InputId::new(1_000_000 + port.next_participation_input).unwrap();
                port.participation_tokens.insert(operation, token);
                self.handle_request(
                    now,
                    RequestReplyTag {
                        author: model_request_author(token),
                        token,
                        operation,
                        deadline: at(10_000),
                    },
                    *command,
                    port,
                )
            }
        }
    }
}

fn cost() -> CreationCost {
    CreationCost {
        input_retained_bytes: 3,
        ingress_retained_bytes: 4,
        structural_bytes: 7,
    }
}
fn activate(core: &mut ParticipationCore, port: &mut Port) {
    core.handle(
        at(0),
        ParticipationInput::MaterializationFinished {
            result: Ok(ParticipationMaterialized {
                initial_credential_resource: 101,
            }),
        },
        port,
    )
    .unwrap();
}
fn create(core: &mut ParticipationCore, port: &mut Port, n: u8) {
    core.apply_fixture(
        at(0),
        rpc(
            operation(n),
            ParticipationCommand::Create {
                task: task(n.into()),
                payload: PayloadId(n.into()),
            },
        ),
        port,
    )
    .unwrap();
}
struct LoadedSteps {
    steps: Vec<ParticipationStep>,
}
impl LoadedSteps {
    fn iter(&self) -> impl Iterator<Item = &ParticipationEffect> {
        self.steps.iter().flat_map(|step| &step.effects)
    }
    fn requests(&self) -> impl Iterator<Item = &ParticipationRequestSettlement> {
        self.steps.iter().flat_map(|step| &step.requests)
    }
}
fn has_verdict(
    replies: &[ParticipationRequestSettlement],
    token: InputId,
    outcome: OperationOutcome,
) -> bool {
    replies.iter().any(|reply| reply.request.token == token
        && reply.result == RequestResult::Outcome(outcome)
        && matches!(reply.body.as_ref(), ParticipationReplyBody::Verdict(value) if *value == reply.result))
}
fn initial_lease_receipt() -> LeaseReceipt {
    LeaseReceipt::new(
        LeaseSequence::INITIAL,
        semantics().initial_lease_valid_for,
        Duration::from_secs(30),
    )
}
fn assert_participation_acknowledgement(
    replies: &[ParticipationRequestSettlement],
    token: InputId,
    outcome: OperationOutcome,
    state: ParticipationState,
    cause: Option<AbortCause>,
    lease: LeaseReceipt,
) {
    let mut matches = replies.iter().filter(|reply| reply.request.token == token);
    let reply = matches.next().expect("the original Participation reply");
    assert!(matches.next().is_none(), "one reply for the original token");
    assert_eq!(reply.result, RequestResult::Outcome(outcome));
    assert!(reply.task.is_none());
    let ParticipationReplyBody::Participation(ack) = reply.body.as_ref() else {
        panic!("the operation retains its complete original Participation acknowledgement")
    };
    assert_eq!(ack.outcome, outcome);
    assert_eq!(ack.receipt.participation(), participation());
    assert_eq!(ack.receipt.state(), state);
    assert_eq!(ack.termination_cause, cause);
    assert_eq!(
        ack.receipt.lease(),
        Some(lease),
        "the acknowledgement names the exact accepted lease"
    );
}
fn assert_domain_reply(
    replies: &[ParticipationRequestSettlement],
    token: InputId,
    expected: &AdmissionRefusal,
) {
    let reply = replies
        .iter()
        .find(|reply| reply.request.token == token)
        .expect("the original request has a complete typed reply");
    let AdmissionRefusal::Domain(outcome, failure) = expected else {
        panic!("this oracle requires the original typed domain refusal")
    };
    assert_eq!(reply.result, RequestResult::Outcome(outcome.outcome()));
    assert!(
        matches!(reply.body.as_ref(), ParticipationReplyBody::Domain(actual) if actual.outcome == *outcome && actual.failure == *failure)
    );
}
fn actual_stop_version(
    step: &ParticipationStep,
) -> novarocks_execution_types::TaskConvergenceVersion {
    step.effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::PublishTaskConvergence {
                version,
                first_actual_stop: true,
                ..
            } => novarocks_execution_types::TaskConvergenceVersion::new(*version).ok(),
            _ => None,
        })
        .expect("the first actual-stop receipt")
}
fn final_info_reply(
    step: &ParticipationStep,
    token: InputId,
) -> std::sync::Arc<novarocks_execution_types::FinalTaskInfo> {
    let reply = step
        .requests
        .iter()
        .find(|reply| reply.request.token == token)
        .expect("the actual request settled");
    assert_eq!(
        reply.result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    match reply.body.as_ref() {
        ParticipationReplyBody::FinalInfo(info) => info.clone(),
        _ => panic!("the same request retains the original final information"),
    }
}
fn loaded(core: &mut ParticipationCore, port: &mut Port, n: u8) -> LoadedSteps {
    let mut all = Vec::new();
    let mut input = ParticipationInput::Loaded {
        task: task(n.into()),
        result: Ok(cost()),
    };
    loop {
        let step = core.handle(at(0), input, port).unwrap();
        assert!(step.charged_work() <= ParticipationCore::MAX_BODY_WORK);
        let more = step
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::ContinueReplies { .. }));
        all.push(step);
        if !more {
            return LoadedSteps { steps: all };
        }
        input = ParticipationInput::ContinueReplies {
            task: task(n.into()),
        };
    }
}

fn proposal(conclusion: TaskConclusion) -> Proposal {
    Proposal {
        conclusion,
        evidence: None,
        source: None,
        diagnostic: None,
    }
}

#[test]
fn settlement_flushes_its_predecessors_without_freezing_later_conclusions_or_claiming_exit() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    let admission_calls = port.calls.len();
    let first = core
        .handle(
            at(0),
            ParticipationInput::Settle {
                task: task(1),
                work: model_request_author(InputId::new(1).unwrap()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(
        first.effects,
        [ParticipationEffect::SettlementBarrier {
            task: task(1),
            work: model_request_author(InputId::new(1).unwrap()),
        }]
    );
    assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
    let cancellation = TaskConclusion::Terminated(TerminationDetail::Canceled(
        CancelReason::UpstreamNoLongerNeeded,
    ));
    let queued = core
        .handle(
            at(1),
            ParticipationInput::Proposal {
                task: task(1),
                proposal: proposal(cancellation.clone()),
            },
            &mut port,
        )
        .unwrap();
    assert!(queued.effects.is_empty());
    let second = core
        .handle(
            at(1),
            ParticipationInput::Settle {
                task: task(1),
                work: model_request_author(InputId::new(2).unwrap()),
            },
            &mut port,
        )
        .unwrap();
    assert!(second.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    let publication = second
        .effects
        .iter()
        .position(|effect| {
            matches!(effect,
        ParticipationEffect::PublishConclusion { conclusion, .. } if conclusion == &cancellation)
        })
        .unwrap();
    let barrier = second
        .effects
        .iter()
        .position(|effect| {
            matches!(effect,
        ParticipationEffect::SettlementBarrier { work, .. } if *work == model_request_author(InputId::new(2).unwrap()))
        })
        .unwrap();
    assert!(publication < barrier);
    let task = core.task(task(1)).unwrap();
    assert_eq!(task.conclusion.accepted, Some(cancellation));
    assert!(!task.actual_stopped);
    assert!(!task.output_released);
    assert!(!task.resources_converged);
    assert_eq!(
        port.calls.len(),
        admission_calls,
        "settlement consumes its original admission instead of reserving more capacity"
    );
}

#[test]
fn exact_create_replays_share_one_loader_and_reserve_the_complete_preparation_cost() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    core.apply_fixture(
        at(0),
        rpc(
            operation(2),
            ParticipationCommand::Create {
                task: task(1),
                payload: PayloadId(999),
            },
        ),
        &mut port,
    )
    .unwrap();
    assert!(port.calls.is_empty());
    let effects = loaded(&mut core, &mut port, 1);
    assert!(matches!(
        port.calls[0],
        AdmissionNeed::Preparation { bytes: 14, .. }
    ));
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, ParticipationEffect::EnqueuePreparation { .. }))
            .count(),
        1
    );
    let published = effects
        .iter()
        .position(|e| matches!(e, ParticipationEffect::PublishTask { .. }))
        .unwrap();
    let enqueue = effects
        .iter()
        .position(|effect| matches!(effect, ParticipationEffect::EnqueuePreparation { .. }))
        .unwrap();
    assert!(
        published < enqueue,
        "preparation starts only after the Accepted publication commits"
    );
    let enqueue_step = effects
        .steps
        .iter()
        .position(|step| {
            step.effects
                .iter()
                .any(|effect| matches!(effect, ParticipationEffect::EnqueuePreparation { .. }))
        })
        .unwrap();
    let replies: Vec<_> = effects
        .steps
        .iter()
        .enumerate()
        .flat_map(|(index, step)| step.requests.iter().map(move |reply| (index, reply)))
        .collect();
    assert_eq!(replies.len(), 2);
    assert!(replies.iter().all(|(index, reply)| *index >= enqueue_step
        && reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
        && reply.body.matches(reply.result)));
    assert_eq!(
        replies
            .iter()
            .map(|(_, reply)| reply.request.token)
            .collect::<Vec<_>>(),
        vec![
            port.request_token(operation(1)),
            port.request_token(operation(2))
        ]
    );
    assert_eq!(core.tasks().count(), 1);
}
#[test]
fn quiesce_counts_retired_tasks_without_scanning_them() {
    fn visits_with_history(retired: u32) -> usize {
        let mut model = core(1);
        let mut port = Port::default();
        activate(&mut model, &mut port);

        for n in 1..=retired + 1 {
            let identity = task(n);
            model
                .apply_fixture(
                    at(0),
                    rpc(
                        operation(1),
                        ParticipationCommand::Create {
                            task: identity,
                            payload: PayloadId(u64::from(n)),
                        },
                    ),
                    &mut port,
                )
                .unwrap();
            let accepted = model
                .handle(
                    at(0),
                    ParticipationInput::Loaded {
                        task: identity,
                        result: Ok(cost()),
                    },
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                accepted.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Accepted)
            );
            if n == retired + 1 {
                break;
            }
            let conclusion = TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            ));
            for input in [
                ParticipationInput::Proposal {
                    task: identity,
                    proposal: proposal(conclusion),
                },
                ParticipationInput::Adjudicate { task: identity },
            ] {
                model.handle(at(0), input, &mut port).unwrap();
            }
            for fact in [
                PhysicalFact::LoaderExited,
                PhysicalFact::PreparationExited,
                PhysicalFact::ActualStopped,
                PhysicalFact::OutputReleased,
                PhysicalFact::RootIdle,
                PhysicalFact::ResourcesConverged,
            ] {
                model
                    .handle(
                        at(0),
                        ParticipationInput::Physical {
                            task: identity,
                            fact,
                        },
                        &mut port,
                    )
                    .unwrap();
            }
            model
                .handle(
                    at(0),
                    ParticipationInput::Finish { task: identity },
                    &mut port,
                )
                .unwrap();
            let record = model.task(identity).unwrap();
            let custody = ParticipationInput::TaskExecutionCustodyRetired {
                task: identity,
                payload: record.payload,
                close_epoch: record.applied_close_generation,
            };
            model.handle(at(0), custody, &mut port).unwrap();
            for _ in 0..16 {
                if model.decided_task(identity).is_some() {
                    break;
                }
                model
                    .handle(at(0), ParticipationInput::NextInternal, &mut port)
                    .unwrap();
            }
            assert!(model.task(identity).is_none());
            assert!(model.decided_task(identity).is_some());
        }
        assert_eq!(model.decided_tasks().count(), retired as usize);
        assert_eq!(model.tasks().count(), 1);

        let begin = model
            .apply_fixture(
                at(0),
                rpc(operation(2), ParticipationCommand::Quiesce),
                &mut port,
            )
            .unwrap();
        let complete = model
            .handle(at(0), ParticipationInput::ContinueQuiesce, &mut port)
            .unwrap();
        assert!(complete.effects.iter().any(|effect| matches!(
            effect,
            ParticipationEffect::ApplyTaskClose { task: identity, .. } if *identity == task(retired + 1)
        )));
        let ParticipationReplyBody::Quiesce { receipt, .. } = complete.requests[0].body.as_ref()
        else {
            panic!("missing Quiesce receipt");
        };
        assert_eq!(receipt.accepted_count(), u64::from(retired) + 1);
        assert_eq!(receipt.fence_revision(), None);

        let replay = model
            .apply_fixture(
                at(0),
                rpc(operation(2), ParticipationCommand::Quiesce),
                &mut port,
            )
            .unwrap();
        let ParticipationReplyBody::Quiesce {
            receipt: replayed, ..
        } = replay.requests[0].body.as_ref()
        else {
            panic!("missing replayed Quiesce receipt");
        };
        assert_eq!(receipt, replayed);
        begin.records_visited + complete.records_visited
    }

    let without_history = visits_with_history(0);
    assert_eq!(visits_with_history(4_097), without_history);
    assert_eq!(visits_with_history(8_194), without_history);
}

#[test]
fn abort_predecessor_is_applied_before_a_late_loader_result() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    core.apply_fixture(
        at(0),
        rpc(
            operation(4),
            ParticipationCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
        ),
        &mut port,
    )
    .unwrap();
    let effects = loaded(&mut core, &mut port, 1);
    assert_eq!(
        port.calls.len(),
        0,
        "late loader cannot reserve preparation after closure"
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::CancelLoader { .. })),
        "only the Task's ordered close cut cancels its loader"
    );
    assert!(!effects.iter().any(|effect| matches!(
        effect,
        ParticipationEffect::PublishTask { .. }
            | ParticipationEffect::PublishConclusion { .. }
            | ParticipationEffect::PublishTaskConvergence { .. }
    )));
    assert!(core.status(task(1)).is_none());
    assert!(effects.requests().any(|reply| reply.request.token
        == port.request_token(operation(1))
        && reply.result == RequestResult::Outcome(OperationOutcome::ParticipationTerminalReceipt)
        && reply.body.matches(reply.result)));
    assert!(!core.task(task(1)).unwrap().loader_exited);
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, ParticipationEffect::RetireTask { .. }))
    );
    for input in [
        ParticipationInput::ContinueClose,
        ParticipationInput::ApplyTaskClose {
            task: task(1),
            generation: Generation::new(2).unwrap(),
            intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                novarocks_execution_types::AbortCause::QueryFailed,
            ),
        },
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::LoaderExited,
        },
    ] {
        let step = core.handle(at(0), input, &mut port).unwrap();
        assert!(!step.effects.iter().any(|effect| matches!(
            effect,
            ParticipationEffect::PublishTask { .. }
                | ParticipationEffect::PublishConclusion { .. }
                | ParticipationEffect::PublishTaskConvergence { .. }
        )));
    }
    assert!(core.status(task(1)).is_none());
}
#[test]
fn installed_and_body_exit_do_not_return_the_preparation_position() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    core.handle(
        at(0),
        ParticipationInput::Installed { task: task(1) },
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::PreparationBodyExited,
        },
        &mut port,
    )
    .unwrap();
    create(&mut core, &mut port, 2);
    let settled = loaded(&mut core, &mut port, 2);
    assert!(settled.requests().any(|reply| reply.request.token
        == port.request_token(operation(2))
        && reply.result == RequestResult::Outcome(OperationOutcome::PreparationBusy)
        && reply.body.matches(reply.result)));
    core.handle(
        at(0),
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::PreparationExited,
        },
        &mut port,
    )
    .unwrap();
    create(&mut core, &mut port, 3);
    let settled = loaded(&mut core, &mut port, 3);
    assert!(settled.requests().any(|reply| reply.request.token
        == port.request_token(operation(3))
        && reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
        && reply.body.matches(reply.result)));
}
#[test]
fn task_update_inspection_reads_only_the_original_refusal_before_and_after_task_custody_exit() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let mut ordinal = 9_100_000;
    let mut inspect = |core: &mut ParticipationCore,
                       port: &mut Port,
                       identity: TaskIdentity,
                       deadline: MonotonicInstant,
                       expected: OperationOutcome| {
        ordinal += 1;
        let token = InputId::new(ordinal).unwrap();
        let request = RequestReplyTag {
            author: model_request_author(token),
            token,
            operation: operation(190),
            deadline,
        };
        let admissions = port.calls.len();
        let step = core
            .handle_request(
                at(0),
                request,
                ParticipationCommand::InspectTaskUpdate { task: identity },
                port,
            )
            .unwrap();
        assert_eq!(step.requests.len(), 1);
        assert_eq!(step.requests[0].request, request);
        assert_eq!(step.requests[0].task, Some(identity));
        assert_eq!(step.requests[0].result, RequestResult::Outcome(expected));
        assert!(step.effects.is_empty(), "inspection owns no domain effect");
        assert_eq!(port.calls.len(), admissions, "no Task admission or grant");
    };
    inspect(
        &mut core,
        &mut port,
        task(1),
        at(1),
        OperationOutcome::InvalidStateOrRequest,
    );
    let foreign = TaskIdentity::new(
        task(1).query_execution_id(),
        task(1).stage_id(),
        task(1).task_id(),
        WorkerProcessId::try_from_bytes(bytes(9)).unwrap(),
    );
    inspect(
        &mut core,
        &mut port,
        foreign,
        at(1),
        OperationOutcome::IdentityMismatch,
    );
    create(&mut core, &mut port, 1);
    inspect(
        &mut core,
        &mut port,
        task(1),
        at(1),
        OperationOutcome::InvalidStateOrRequest,
    );
    loaded(&mut core, &mut port, 1);
    let live_status = core.status(task(1)).unwrap().clone();
    inspect(
        &mut core,
        &mut port,
        task(1),
        at(1),
        OperationOutcome::InvalidStateOrRequest,
    );
    assert_eq!(core.status(task(1)).unwrap(), &live_status);
    core.handle(
        at(0),
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            ))),
        },
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Adjudicate { task: task(1) },
        &mut port,
    )
    .unwrap();
    for fact in [
        PhysicalFact::LoaderExited,
        PhysicalFact::PreparationExited,
        PhysicalFact::ActualStopped,
        PhysicalFact::OutputReleased,
        PhysicalFact::RootIdle,
    ] {
        core.handle(
            at(0),
            ParticipationInput::Physical {
                task: task(1),
                fact,
            },
            &mut port,
        )
        .unwrap();
    }
    core.handle(
        at(0),
        ParticipationInput::Finish { task: task(1) },
        &mut port,
    )
    .unwrap();
    inspect(
        &mut core,
        &mut port,
        task(1),
        at(1),
        OperationOutcome::TerminalRejected,
    );
    inspect(
        &mut core,
        &mut port,
        task(1),
        at(0),
        OperationOutcome::OperationTimedOut,
    );
    core.handle(
        at(0),
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::ResourcesConverged,
        },
        &mut port,
    )
    .unwrap();
    let record = core.task(task(1)).unwrap();
    let custody = ParticipationInput::TaskExecutionCustodyRetired {
        task: task(1),
        payload: record.payload,
        close_epoch: record.applied_close_generation,
    };
    core.handle(at(0), custody, &mut port).unwrap();
    for _ in 0..16 {
        if core.decided_task(task(1)).is_some() {
            break;
        }
        core.handle(at(0), ParticipationInput::NextInternal, &mut port)
            .unwrap();
    }
    assert_eq!(core.state(), ParticipationState::Active);
    assert!(core.task(task(1)).is_none() && core.decided_task(task(1)).is_some());
    inspect(
        &mut core,
        &mut port,
        task(1),
        at(1),
        OperationOutcome::TerminalRejected,
    );
}

#[test]
fn release_waits_for_each_physical_fact_and_for_actual_host_release() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    core.handle(
        at(0),
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            ))),
        },
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Adjudicate { task: task(1) },
        &mut port,
    )
    .unwrap();
    for fact in [
        PhysicalFact::LoaderExited,
        PhysicalFact::PreparationExited,
        PhysicalFact::ActualStopped,
        PhysicalFact::OutputReleased,
        PhysicalFact::RootIdle,
    ] {
        core.handle(
            at(0),
            ParticipationInput::Physical {
                task: task(1),
                fact,
            },
            &mut port,
        )
        .unwrap();
    }
    core.handle(
        at(0),
        ParticipationInput::Finish { task: task(1) },
        &mut port,
    )
    .unwrap();
    let quiescing = core
        .apply_fixture(
            at(0),
            rpc(operation(6), ParticipationCommand::Quiesce),
            &mut port,
        )
        .unwrap();
    assert!(
        quiescing
            .effects
            .contains(&ParticipationEffect::CloseExternalAdmission {
                participation: participation(),
                generation: core.generation(),
                close: ParticipationClose::NormalQuiesce,
            })
    );
    core.handle(at(0), ParticipationInput::ContinueQuiesce, &mut port)
        .unwrap();
    let refused = core
        .apply_fixture(
            at(0),
            rpc(operation(7), ParticipationCommand::Release),
            &mut port,
        )
        .unwrap();
    let original = refused
        .requests
        .iter()
        .find(|reply| reply.request.token == port.request_token(operation(7)))
        .unwrap();
    assert_eq!(
        original.result,
        RequestResult::Outcome(OperationOutcome::ReleaseNotReady)
    );
    assert_eq!(
        original.body.as_ref(),
        &ParticipationReplyBody::Release {
            participation: participation(),
            release: novarocks_execution_types::ReleaseOutcome::NotReady,
            state: ParticipationState::Quiescing,
            termination_cause: None,
        }
    );
    let exited = core
        .handle(
            at(0),
            ParticipationInput::Physical {
                task: task(1),
                fact: PhysicalFact::ResourcesConverged,
            },
            &mut port,
        )
        .unwrap();
    assert!(
        exited
            .effects
            .iter()
            .any(|e| matches!(e, ParticipationEffect::RetireTask { .. }))
    );
    let releasing = core
        .apply_fixture(
            at(0),
            rpc(operation(7), ParticipationCommand::Release),
            &mut port,
        )
        .unwrap();
    assert!(
        releasing
            .effects
            .iter()
            .any(|e| matches!(e, ParticipationEffect::ReleaseHost { .. }))
    );
    assert!(
        releasing
            .requests
            .iter()
            .all(|reply| reply.request.token != port.request_token(operation(7))),
        "the original Release reply still waits for actual HostReleased"
    );
    let released = core
        .handle(at(0), ParticipationInput::HostReleased, &mut port)
        .unwrap();
    assert_eq!(core.state(), ParticipationState::TerminalRetained);
    assert_eq!(
        released
            .effects
            .iter()
            .filter(|effect| matches!(
                effect,
                ParticipationEffect::PublishParticipationConvergence { .. }
            ))
            .collect::<Vec<_>>(),
        vec![&ParticipationEffect::PublishParticipationConvergence {
            close_epoch: core.generation(),
            receipt: ParticipationConvergenceReceipt::new(
                participation(),
                ParticipationConvergenceVersion::FIRST,
                ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
            ),
            abort_observation: None,
        }],
    );
    let original = released
        .requests
        .iter()
        .find(|reply| reply.request.token == port.request_token(operation(7)))
        .unwrap();
    assert_eq!(
        original.result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert_eq!(
        original.body.as_ref(),
        &ParticipationReplyBody::Release {
            participation: participation(),
            release: novarocks_execution_types::ReleaseOutcome::Released,
            state: ParticipationState::TerminalRetained,
            termination_cause: None,
        }
    );
    // Visible terminal state is not the physical custody handoff. These model
    // facts do not claim that a real Worker/Scope has actually exited.
    assert!(!core.is_compact_retained());
    let payload = core.task(task(1)).unwrap().payload;
    let task_epoch = core.task(task(1)).unwrap().applied_close_generation;
    let source = core.task(task(1)).unwrap().conclusion.source;
    let original_status = core.status(task(1)).unwrap().clone();
    let outcomes = [
        OperationOutcome::Idempotent,
        OperationOutcome::Idempotent,
        OperationOutcome::Accepted,
        OperationOutcome::ParticipationTerminalReceipt,
        OperationOutcome::ParticipationTerminalReceipt,
        OperationOutcome::Idempotent,
        OperationOutcome::Idempotent,
        OperationOutcome::Accepted,
        OperationOutcome::ParticipationTerminalReceipt,
        OperationOutcome::ParticipationTerminalReceipt,
        OperationOutcome::ParticipationTerminalReceipt,
        OperationOutcome::ParticipationTerminalReceipt,
        OperationOutcome::ParticipationTerminalReceipt,
    ];
    let mut bodies = Vec::new();
    for (index, command) in terminal_participation_commands().into_iter().enumerate() {
        let step = core
            .apply_fixture(at(0), rpc(operation(100 + index as u8), command), &mut port)
            .unwrap();
        assert_eq!(step.requests.len(), 1);
        assert_eq!(
            step.requests[0].result,
            RequestResult::Outcome(outcomes[index])
        );
        assert!(step.charged_work() <= core.max_step_work());
        bodies.push(step.requests[0].body.clone());
    }
    core.handle(
        at(1),
        ParticipationInput::TaskExecutionCustodyRetired {
            task: task(1),
            payload,
            close_epoch: task_epoch,
        },
        &mut port,
    )
    .unwrap();
    for _ in 0..16 {
        if core.decided_task(task(1)).is_some() {
            break;
        }
        let step = core
            .handle(at(1), ParticipationInput::NextInternal, &mut port)
            .unwrap();
        assert!(step.charged_work() <= core.max_step_work());
    }
    assert!(core.task(task(1)).is_none());
    assert_eq!(core.decided_task(task(1)).unwrap().source(), source);
    assert_eq!(
        core.decided_task(task(1)).unwrap().status(),
        &original_status
    );
    assert!(
        !core.is_compact_retained(),
        "Task custody does not prove original Participation custody exit"
    );
    let waiting_token = InputId::new(9_000_010).unwrap();
    let waiting_read = RequestReplyTag {
        author: model_request_author(waiting_token),
        token: waiting_token,
        operation: operation(193),
        deadline: at(2),
    };
    let waiting = core
        .handle_request(
            at(1),
            waiting_read,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command: novarocks_worker_decisions::participation::TaskReadCommand::FinalInfo {
                    stop_version: novarocks_execution_types::TaskConvergenceVersion::FIRST,
                },
            },
            &mut port,
        )
        .unwrap();
    assert!(
        waiting.requests.is_empty() && waiting.effects.is_empty(),
        "a decided Task still waits for the actual read seal"
    );
    let retired_at = at(1);
    let origin = RetentionOrigin::new(retired_at, RequestHorizon::DEFAULT);
    core.handle(
        at(1),
        ParticipationInput::ExecutionCustodyRetired {
            participation: participation(),
            close_epoch: core.generation(),
            origin,
        },
        &mut port,
    )
    .unwrap();
    assert!(core.is_compact_retained());
    for (index, command) in terminal_participation_commands().into_iter().enumerate() {
        let step = core
            .apply_fixture(at(1), rpc(operation(120 + index as u8), command), &mut port)
            .unwrap();
        assert_eq!(step.requests.len(), 1);
        assert_eq!(
            step.requests[0].result,
            RequestResult::Outcome(outcomes[index])
        );
        assert_eq!(step.requests[0].body, bodies[index]);
        if let (
            ParticipationReplyBody::FinalInfo(original),
            ParticipationReplyBody::FinalInfo(same),
        ) = (bodies[index].as_ref(), step.requests[0].body.as_ref())
        {
            assert!(
                std::sync::Arc::ptr_eq(original, same),
                "FinalInfo keeps its original freeze"
            );
        }
        if let (
            ParticipationReplyBody::Quiesce {
                receipt: original, ..
            },
            ParticipationReplyBody::Quiesce { receipt: same, .. },
        ) = (bodies[index].as_ref(), step.requests[0].body.as_ref())
        {
            assert!(
                std::sync::Arc::ptr_eq(original, same),
                "Quiesce keeps its original membership receipt"
            );
        }
        assert!(step.charged_work() <= core.max_step_work());
    }
    let retained_token = InputId::new(9_000_011).unwrap();
    let retained_read = RequestReplyTag {
        author: model_request_author(retained_token),
        token: retained_token,
        operation: operation(194),
        deadline: at(3),
    };
    let waiting = core
        .handle_request(
            at(1),
            retained_read,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command:
                    novarocks_worker_decisions::participation::TaskReadCommand::DynamicFilters {
                        acknowledged: None,
                    },
            },
            &mut port,
        )
        .unwrap();
    assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
    let resumed = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: retained_token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(resumed.requests.len(), 1);
    assert_eq!(resumed.requests[0].request, retained_read);
    assert_eq!(
        resumed.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent)
    );
    let cancel_token = InputId::new(9_000_012).unwrap();
    let cancel_request = RequestReplyTag {
        author: model_request_author(cancel_token),
        token: cancel_token,
        operation: operation(196),
        deadline: at(3),
    };
    let admissions = port.calls.len();
    let waiting = core
        .handle_request(
            at(1),
            cancel_request,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command: novarocks_worker_decisions::participation::TaskReadCommand::Cancel {
                    reason: CancelReason::UpstreamNoLongerNeeded,
                },
            },
            &mut port,
        )
        .unwrap();
    assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
    let resumed = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: cancel_token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(resumed.requests.len(), 1);
    assert_eq!(resumed.requests[0].request, cancel_request);
    assert!(matches!(
        resumed.requests[0].body.as_ref(),
        ParticipationReplyBody::Task { outcome: OperationOutcome::Accepted, status }
            if status.as_ref() == &original_status
    ));
    assert!(resumed.effects.is_empty());
    assert_eq!(port.calls.len(), admissions);
    assert_eq!(
        core.decided_task(task(1)).unwrap().status(),
        &original_status
    );
    assert_eq!(
        core.next_deadline(),
        Some(at(2)),
        "compaction retains the original waiting R deadline"
    );
    let timed_out = core
        .handle(at(2), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(timed_out.requests.len(), 1);
    assert_eq!(timed_out.requests[0].request, waiting_read);
    assert_eq!(
        timed_out.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    let late = core
        .handle(
            at(2),
            ParticipationInput::ResumeTaskRead {
                request: waiting_token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(
        late.requests.is_empty() && late.effects.is_empty(),
        "the retired representation cannot revive an expired original R"
    );
    let duplicate = core
        .handle(
            at(2),
            ParticipationInput::ExecutionCustodyRetired {
                participation: participation(),
                close_epoch: core.generation(),
                origin,
            },
            &mut port,
        )
        .unwrap();
    assert!(duplicate.effects.is_empty());
    assert_eq!(
        core.handle(
            at(2),
            ParticipationInput::ExecutionCustodyRetired {
                participation: participation(),
                close_epoch: core.generation(),
                origin: RetentionOrigin::new(at(2), RequestHorizon::DEFAULT),
            },
            &mut port,
        )
        .unwrap_err(),
        novarocks_worker_decisions::participation::CoreError::IllegalFact,
        "a different origin cannot restart the original retention horizon"
    );
    assert_eq!(core.next_deadline(), Some(at(121)));
    assert!(
        core.handle(at(120), ParticipationInput::Tick, &mut port)
            .unwrap()
            .effects
            .is_empty()
    );
    let expired = core
        .handle(at(121), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(
        expired.effects,
        vec![ParticipationEffect::Expired {
            participation: participation(),
            close_epoch: core.generation()
        }]
    );
    assert!(
        core.handle(at(121), ParticipationInput::Tick, &mut port)
            .unwrap()
            .effects
            .is_empty()
    );
    let gone = core
        .apply_fixture(
            at(121),
            rpc(operation(150), ParticipationCommand::Release),
            &mut port,
        )
        .unwrap();
    assert!(has_verdict(
        &gone.requests,
        port.request_token(operation(150)),
        OperationOutcome::Gone
    ));
}
fn terminal_participation_commands() -> Vec<ParticipationCommand> {
    vec![
        ParticipationCommand::Create {
            task: task(1),
            payload: PayloadId(99),
        },
        ParticipationCommand::InspectCreation { task: task(1) },
        ParticipationCommand::Cancel {
            task: task(1),
            reason: CancelReason::UpstreamNoLongerNeeded,
        },
        ParticipationCommand::UpdateTask {
            task: task(1),
            payload: PayloadId(99),
            updates: Vec::new(),
        },
        ParticipationCommand::UpdateParticipation {
            payload: PayloadId(99),
            update: novarocks_worker_decisions::domain::ParticipationDomainInput::Filter {
                version: novarocks_execution_types::DomainVersion::FIRST,
                fingerprint: novarocks_execution_types::ContentFingerprint::from_bytes([2; 16]),
            },
        },
        ParticipationCommand::GetFinalInfo {
            task: task(1),
            stop_version: novarocks_execution_types::TaskConvergenceVersion::FIRST,
        },
        ParticipationCommand::GetDynamicFilters {
            task: task(1),
            acknowledged: None,
        },
        ParticipationCommand::Subscribe {
            generation: 7,
            resume_revision: 0,
        },
        ParticipationCommand::Renew {
            sequence: LeaseSequence::INITIAL,
            valid_for: LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        },
        ParticipationCommand::Quiesce,
        ParticipationCommand::Abort {
            cause: AbortCause::QueryFailed,
        },
        ParticipationCommand::Release,
        ParticipationCommand::InspectTaskUpdate { task: task(1) },
    ]
}

#[test]
fn current_input_time_expires_a_lease_before_a_delayed_timer_arrives() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let step = core
        .apply_fixture(
            at(30),
            rpc(
                operation(7),
                ParticipationCommand::Renew {
                    sequence: LeaseSequence::new(1),
                    valid_for: LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
                },
            ),
            &mut port,
        )
        .unwrap();
    assert_eq!(core.state(), ParticipationState::Aborting);
    assert_eq!(core.generation().get(), 2);
    assert!(
        step.effects
            .contains(&ParticipationEffect::CloseExternalAdmission {
                participation: participation(),
                generation: core.generation(),
                close: ParticipationClose::Abort(ParticipationAbortOrigin::LocalLeaseExpiry),
            })
    );
    assert_participation_acknowledgement(
        &step.requests,
        port.request_token(operation(7)),
        OperationOutcome::LeaseExpired,
        ParticipationState::Aborting,
        Some(AbortCause::LeaseExpired),
        initial_lease_receipt(),
    );
    assert!(
        core.handle(at(29), ParticipationInput::Tick, &mut port)
            .is_err()
    );
}
#[test]
fn a_timely_renewal_suppresses_the_old_deadline_and_only_the_new_deadline_closes() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let generation = core.generation();
    let duration = Duration::from_secs(5);
    let sequence = LeaseSequence::new(1);
    let valid_for = LeaseValidFor::new(duration).unwrap();
    let renewed_lease = LeaseReceipt::new(sequence, valid_for, duration);
    let renew = || ParticipationCommand::Renew {
        sequence,
        valid_for,
    };
    let renewed = core
        .apply_fixture(at(28), rpc(operation(7), renew()), &mut port)
        .unwrap();
    assert_participation_acknowledgement(
        &renewed.requests,
        port.request_token(operation(7)),
        OperationOutcome::Accepted,
        ParticipationState::Active,
        None,
        renewed_lease,
    );
    assert!(renewed.effects.is_empty());

    let old_tick = core
        .handle(at(30), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert!(old_tick.effects.is_empty());
    let replay = core
        .apply_fixture(at(32), rpc(operation(8), renew()), &mut port)
        .unwrap();
    assert_participation_acknowledgement(
        &replay.requests,
        port.request_token(operation(8)),
        OperationOutcome::Idempotent,
        ParticipationState::Active,
        None,
        renewed_lease,
    );
    assert!(replay.effects.is_empty());
    assert_eq!(core.generation(), generation);

    let expired = core
        .handle(at(33), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(core.generation(), generation.next().unwrap());
    assert!(
        expired
            .effects
            .contains(&ParticipationEffect::CloseExternalAdmission {
                participation: participation(),
                generation: core.generation(),
                close: ParticipationClose::Abort(ParticipationAbortOrigin::LocalLeaseExpiry),
            })
    );
    let repeat = core
        .handle(at(33), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(core.generation(), generation.next().unwrap());
    assert!(repeat.effects.iter().all(|effect| !matches!(
        effect,
        ParticipationEffect::CloseExternalAdmission { .. }
            | ParticipationEffect::PublishParticipationConvergence { .. }
    )));
}

#[test]
fn redemption_preserves_exact_receipts_until_explicit_close_and_replay_expiry() {
    use novarocks_worker_decisions::admission::{
        AdmissionTicketAcquisitionRejection, AdmissionTicketRedemptionRejection,
    };
    let mut tickets = AdmissionCore::new(AdmissionTicketConfig::DEFAULT, [1; 8]);
    let request = AcquireParticipationAdmissionTicket::new(
        operation(5),
        participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        tickets.capability(),
    );
    let id = AdmissionTicketId::try_from_bytes([4; 16]).unwrap();
    let grant = tickets.acquire(request, id, at(0)).unwrap();
    assert_eq!(
        tickets
            .acquire(
                request,
                AdmissionTicketId::try_from_bytes([5; 16]).unwrap(),
                at(1),
            )
            .unwrap()
            .receipt(),
        grant.receipt()
    );
    assert_eq!(
        tickets.observe(id, participation(), at(2)),
        AdmissionTicketObservation::Issued {
            remaining: Duration::from_secs(3),
        }
    );
    assert_eq!(
        tickets.observe(id, another_control_participation(), at(2)),
        AdmissionTicketObservation::ForeignParticipation
    );
    assert_eq!(
        tickets.redeem(id, another_control_participation(), at(2)),
        Err(AdmissionTicketRedemptionRejection::ForeignParticipation)
    );
    assert!(matches!(
        tickets.redeem(id, participation(), at(2)),
        Ok(AdmissionTicketRedemption::Redeemed(_))
    ));
    assert_eq!(tickets.advance(at(8), 8), 0);
    assert_eq!(
        tickets.observe(id, participation(), at(8)),
        AdmissionTicketObservation::Redeemed
    );
    assert!(!tickets.revoke_unredeemed(participation(), at(8)));
    assert!(matches!(
        tickets.redeem(id, participation(), at(8)),
        Ok(AdmissionTicketRedemption::Replayed(receipt)) if receipt == grant.receipt()
    ));
    assert!(tickets.close_participation(participation(), at(8)));
    assert!(!tickets.close_participation(participation(), at(8)));
    assert_eq!(
        tickets.observe(id, participation(), at(8)),
        AdmissionTicketObservation::Closed
    );
    assert_eq!(
        tickets.redeem(id, participation(), at(127)),
        Err(AdmissionTicketRedemptionRejection::Closed)
    );
    assert_eq!(tickets.advance(at(127), 8), 0);
    assert_eq!(tickets.advance(at(128), 8), 1);
    assert_eq!(
        tickets.observe(id, participation(), at(128)),
        AdmissionTicketObservation::Unknown
    );

    let issued = AcquireParticipationAdmissionTicket::new(
        operation(6),
        participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        tickets.capability(),
    );
    let next_id = AdmissionTicketId::try_from_bytes([6; 16]).unwrap();
    tickets.acquire(issued, next_id, at(129)).unwrap();
    assert_eq!(
        tickets.observe(next_id, participation(), at(134)),
        AdmissionTicketObservation::Expired
    );
    assert_eq!(
        tickets.redeem(next_id, participation(), at(134)),
        Err(AdmissionTicketRedemptionRejection::Expired)
    );
    assert_eq!(
        tickets.logical_live_grants(),
        1,
        "observation and a refused redemption do not retire the original grant"
    );
    assert_eq!(
        tickets.advance(at(134), 8),
        1,
        "only policy advancement commits expiration of the original grant"
    );
    let oversized_validity = AcquireParticipationAdmissionTicket::new(
        operation(7),
        participation(),
        LeaseValidFor::new(Duration::from_secs(11)).unwrap(),
        tickets.capability(),
    );
    assert_eq!(
        tickets.acquire(
            oversized_validity,
            AdmissionTicketId::try_from_bytes([7; 16]).unwrap(),
            at(134),
        ),
        Err(AdmissionTicketAcquisitionRejection::ValidityExceedsWorkerLimit)
    );
}

#[test]
fn forgotten_admission_cannot_reissue_while_retained_replay_and_recent_capability_stay_usable() {
    use novarocks_worker_decisions::admission::AdmissionTicketAcquisitionRejection as Rejection;
    let config =
        AdmissionTicketConfig::new(Duration::from_secs(10), Duration::from_secs(120)).unwrap();
    let mut tickets = AdmissionCore::new(config, [1; 8]);
    let participation_for = |query| {
        ParticipationRef::new(
            QueryExecutionId::new(QueryId::new(query, query + 1), AttemptId::new(1).unwrap())
                .unwrap(),
            participation().coordinator_process_id(),
            participation().worker_process_id(),
        )
    };
    let request_for = |core: &AdmissionCore, ordinal, participation, seconds| {
        AcquireParticipationAdmissionTicket::new(
            operation(ordinal),
            participation,
            LeaseValidFor::new(Duration::from_secs(seconds)).unwrap(),
            core.capability(),
        )
    };
    let old = request_for(&tickets, 41, participation_for(41), 1);
    let old_ticket = AdmissionTicketId::try_from_bytes([41; 16]).unwrap();
    tickets.acquire(old, old_ticket, at(0)).unwrap();
    let retained = request_for(&tickets, 42, participation_for(42), 10);
    let retained_ticket = AdmissionTicketId::try_from_bytes([42; 16]).unwrap();
    let retained_receipt = tickets
        .acquire(retained, retained_ticket, at(0))
        .unwrap()
        .receipt();
    tickets
        .redeem(retained_ticket, retained.participation(), at(0))
        .unwrap();
    let refused = request_for(&tickets, 43, retained.participation(), 5);
    assert_eq!(
        tickets.acquire(
            refused,
            AdmissionTicketId::try_from_bytes([43; 16]).unwrap(),
            at(0),
        ),
        Err(Rejection::ParticipationAlreadyGranted)
    );
    assert_eq!(tickets.advance(at(1), 1), 1);
    let original_inventory = tickets.retention_inventory();
    assert_eq!(tickets.logical_live_grants(), 1);
    assert_eq!(original_inventory.ticket_records, 2);
    assert_eq!(original_inventory.acquisition_decisions, 3);
    assert_eq!(original_inventory.replay_decisions, 2);
    let recent_heartbeat = tickets.capability();
    assert_eq!(
        tickets.acquire(
            refused,
            AdmissionTicketId::try_from_bytes([99; 16]).unwrap(),
            at(1),
        ),
        Err(Rejection::ParticipationAlreadyGranted),
        "later requests cannot replace the retained original refusal"
    );

    // Two histories expire after the same 120-second replay horizon: the
    // refusal at t=120, then the expired grant at t=121. No capacity is reserved.
    let before_forget_epoch = tickets.capability();
    let before_forget_grants = tickets.logical_live_grants();
    assert_eq!(tickets.advance(at(120), 1), 1);
    assert_eq!(tickets.capability(), before_forget_epoch);
    assert_eq!(tickets.logical_live_grants(), before_forget_grants);
    let after_forget = tickets.retention_inventory();
    assert_eq!(after_forget.ticket_records, 2);
    assert_eq!(after_forget.acquisition_decisions, 2);
    assert_eq!(after_forget.replay_decisions, 1);
    assert!(
        after_forget.metadata_bytes_estimate.unwrap()
            < original_inventory.metadata_bytes_estimate.unwrap()
    );
    assert_eq!(
        tickets.acquire(
            refused,
            AdmissionTicketId::try_from_bytes([96; 16]).unwrap(),
            at(120),
        ),
        Err(Rejection::SealedEpoch),
        "the original rejected history was actually forgotten"
    );
    assert_eq!(tickets.advance(at(121), 1), 1);
    assert_eq!(tickets.retention_inventory().ticket_records, 1);
    assert_eq!(tickets.retention_inventory().acquisition_decisions, 1);
    assert_eq!(tickets.retention_inventory().replay_decisions, 0);
    assert_eq!(
        tickets.observe(old_ticket, old.participation(), at(121)),
        AdmissionTicketObservation::Unknown
    );
    assert_eq!(
        tickets.acquire(
            old,
            AdmissionTicketId::try_from_bytes([98; 16]).unwrap(),
            at(121),
        ),
        Err(Rejection::SealedEpoch),
        "forgotten original acquisition cannot obtain another ticket"
    );
    let stale_new = AcquireParticipationAdmissionTicket::new(
        operation(45),
        participation_for(45),
        old.valid_for(),
        old.admission_epoch_capability(),
    );
    assert_eq!(
        tickets.acquire(
            stale_new,
            AdmissionTicketId::try_from_bytes([45; 16]).unwrap(),
            at(121),
        ),
        Err(Rejection::SealedEpoch)
    );
    assert_eq!(
        tickets
            .acquire(
                retained,
                AdmissionTicketId::try_from_bytes([97; 16]).unwrap(),
                at(121),
            )
            .unwrap()
            .receipt(),
        retained_receipt,
        "the same old capability still identifies its retained exact decision"
    );
    let fresh = AcquireParticipationAdmissionTicket::new(
        operation(46),
        participation_for(46),
        old.valid_for(),
        recent_heartbeat,
    );
    tickets
        .acquire(
            fresh,
            AdmissionTicketId::try_from_bytes([46; 16]).unwrap(),
            at(121),
        )
        .expect("a recent heartbeat remains usable through actual history reclamation");

    // Process composition supplies the new issuer. Pure construction neither
    // reads randomness nor invents a replacement process on its own.
    let mut replacement = AdmissionCore::new(config, [2; 8]);
    assert_eq!(
        replacement.acquire(
            fresh,
            AdmissionTicketId::try_from_bytes([47; 16]).unwrap(),
            at(121),
        ),
        Err(Rejection::SealedEpoch)
    );
    let replacement_request = request_for(&replacement, 48, participation_for(48), 1);
    replacement
        .acquire(
            replacement_request,
            AdmissionTicketId::try_from_bytes([48; 16]).unwrap(),
            at(121),
        )
        .expect("the replacement accepts its own original issuer");
}
fn status(version: u64) -> TaskStatus {
    TaskStatus::try_new(
        task(1),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Planned,
        None,
        TaskOutputFacts::new(false),
    )
    .unwrap()
}
#[test]
fn covered_selection_is_not_delivery_and_a_newer_selected_key_remains_owed() {
    let mut source = ObservationSource::new(participation(), 2, 1024);
    let id = SubscriptionId(1);
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    source.begin_covered_subscription(id, 9, 0).unwrap();
    assert!(source.continue_publication(1).complete);
    while !source.continue_subscribe(id, 1).unwrap().complete {}
    let initial = source.select_next(id).unwrap().unwrap();
    assert_eq!(source.bookmark(id).unwrap().covered_prefix, 0);
    assert_eq!(source.select_next(id).unwrap().unwrap(), initial);
    source.note_delivered(id, initial.delivery_id).unwrap();
    let complete = source.select_next(id).unwrap().unwrap();
    assert!(matches!(
        complete.frame,
        CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
    ));
    assert_eq!(
        source
            .note_delivered(id, complete.delivery_id)
            .unwrap()
            .covered_prefix,
        1
    );
    source
        .publish(CoveredObservationFact::Status(status(2)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    let selected = source.select_next(id).unwrap().unwrap();
    source
        .publish(CoveredObservationFact::Status(status(3)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    assert_eq!(source.bookmark(id).unwrap().covered_prefix, 1);
    assert_eq!(
        source
            .note_delivered(id, selected.delivery_id)
            .unwrap()
            .covered_prefix,
        2
    );
    let next = source.select_next(id).unwrap().unwrap();
    assert!(matches!(
        next.frame,
        CoveredObservationFrame::Live { revision: 3, .. }
    ));
    assert_eq!(
        source
            .note_delivered(id, next.delivery_id)
            .unwrap()
            .covered_prefix,
        3
    );
    assert_eq!(
        source.publish(CoveredObservationFact::Status(status(2)), 100),
        Err(CoveredSubscriptionError::SourceRegression)
    );
}

#[test]
fn catchup_preserves_the_moving_initial_key_before_fanout_visits_it() {
    let mut source = ObservationSource::new(participation(), 2, 1024);
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    let id = SubscriptionId(7);
    assert_eq!(source.begin_covered_subscription(id, 1, 0).unwrap(), 1);

    source
        .publish(CoveredObservationFact::Status(status(2)), 100)
        .unwrap();
    assert_eq!(source.bookmark(id).unwrap().source_cut, 1);
    let paused = source.continue_subscribe(id, 1).unwrap();
    assert_eq!(paused.work, 0);
    assert!(!paused.complete);
    assert_eq!(
        source.select_next(id),
        Err(CoveredSubscriptionError::SubscriptionInitializing)
    );
    assert!(source.continue_publication(1).complete);
    assert!(source.continue_subscribe(id, 1).unwrap().complete);
    let first = source.select_next(id).unwrap().unwrap();
    assert_eq!(
        first.frame,
        CoveredObservationFrame::CatchUp(CoveredObservationFact::Status(status(2)))
    );
    assert_eq!(
        source
            .note_delivered(id, first.delivery_id)
            .unwrap()
            .covered_prefix,
        0
    );
    let complete = source.select_next(id).unwrap().unwrap();
    assert_eq!(
        complete.frame,
        CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
    );
    assert_eq!(
        source
            .note_delivered(id, complete.delivery_id)
            .unwrap()
            .covered_prefix,
        2
    );
    assert!(source.select_next(id).unwrap().is_none());
}

#[test]
fn reconnect_recovers_selected_fact_and_later_keys_wait_for_live_delivery() {
    let mut source = ObservationSource::new(participation(), 2, 1024);
    let first = SubscriptionId(1);
    source.begin_covered_subscription(first, 1, 0).unwrap();
    let complete = source.select_next(first).unwrap().unwrap();
    source.note_delivered(first, complete.delivery_id).unwrap();
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    let selected = source.select_next(first).unwrap().unwrap();
    assert!(matches!(
        selected.frame,
        CoveredObservationFrame::Live { revision: 1, .. }
    ));
    let resume = source.bookmark(first).unwrap().covered_prefix;
    assert_eq!(resume, 0);
    assert!(source.unsubscribe(first));
    assert!(source.continue_unsubscribe(first, 2).unwrap().complete);

    let second = SubscriptionId(2);
    assert_eq!(
        source
            .begin_covered_subscription(second, 2, resume)
            .unwrap(),
        1
    );
    for n in 2..=4 {
        let fact = TaskStatus::try_new(
            task(n),
            TaskStatusVersion::new(1).unwrap(),
            TaskState::Planned,
            None,
            TaskOutputFacts::new(false),
        )
        .unwrap();
        source
            .publish(CoveredObservationFact::Status(fact), 100)
            .unwrap();
        assert!(source.continue_publication(1).complete);
    }
    assert!(source.continue_subscribe(second, 1).unwrap().complete);
    let retry = source.select_next(second).unwrap().unwrap();
    assert_eq!(
        retry.frame,
        CoveredObservationFrame::CatchUp(CoveredObservationFact::Status(status(1)))
    );
    source.note_delivered(second, retry.delivery_id).unwrap();
    let boundary = source.select_next(second).unwrap().unwrap();
    assert_eq!(
        boundary.frame,
        CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
    );
    let bookmark = source.note_delivered(second, boundary.delivery_id).unwrap();
    assert_eq!(
        (
            bookmark.generation,
            bookmark.covered_prefix,
            bookmark.source_cut
        ),
        (2, 1, 4)
    );
    assert!(matches!(
        source.select_next(second).unwrap().unwrap().frame,
        CoveredObservationFrame::Live { revision: 2, .. }
    ));
}

#[test]
fn source_fence_follows_first_status_and_survives_replay() {
    use novarocks_execution_types::QuiesceParticipationReceipt;
    use std::sync::Arc;

    let mut source = ObservationSource::new(participation(), 1, 1024);
    let quiesce =
        |count, state| {
            CoveredObservationFact::Quiesce(Arc::new(
                QuiesceParticipationReceipt::new_pending_fence(participation(), count, state),
            ))
        };
    let first = source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    let state = ParticipationState::Quiescing;
    assert_eq!(
        source.publish(quiesce(2, state), 100),
        Err(CoveredSubscriptionError::SourceRegression)
    );
    let fence = source.publish(quiesce(1, state), 100).unwrap();
    assert!(first < fence);
    assert!(source.continue_publication(1).complete);
    assert_eq!(source.publish(quiesce(1, state), 100).unwrap(), fence);
    let updated = source
        .publish(quiesce(1, ParticipationState::Releasing), 100)
        .unwrap();
    assert!(updated > fence);
    assert!(source.continue_publication(1).complete);
    assert_eq!(source.status_tasks(), 1);
    assert_eq!(source.quiesce_fence().unwrap().get(), fence);
    let id = SubscriptionId(1);
    source.begin_covered_subscription(id, 1, fence).unwrap();
    assert!(source.continue_subscribe(id, 1).unwrap().complete);
    let selected = source.select_next(id).unwrap().unwrap();
    let CoveredObservationFrame::CatchUp(CoveredObservationFact::Quiesce(receipt)) = selected.frame
    else {
        panic!("missing Quiesce fact");
    };
    assert_eq!(receipt.state(), ParticipationState::Releasing);
    assert_eq!(receipt.accepted_count(), 1);
    assert_eq!(receipt.fence_revision().unwrap().get(), fence);
}

#[test]
fn publication_does_not_advance_a_subscriber_cut_before_bounded_fanout_visits_it() {
    let mut source = ObservationSource::new(participation(), 2, 1024);
    let a = SubscriptionId(1);
    let b = SubscriptionId(2);
    for id in [a, b] {
        source.begin_covered_subscription(id, 1, 0).unwrap();
        while !source.continue_subscribe(id, 1).unwrap().complete {}
        let complete = source.select_next(id).unwrap().unwrap();
        source.note_delivered(id, complete.delivery_id).unwrap();
    }
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert_eq!(
        source.publish(CoveredObservationFact::Status(status(2)), 100),
        Err(CoveredSubscriptionError::PublicationPending)
    );
    assert_eq!(
        source.continue_publication(1),
        novarocks_worker_decisions::observation::ObservationProgress {
            work: 1,
            complete: false
        }
    );
    assert_eq!(source.bookmark(a).unwrap().source_cut, 1);
    assert_eq!(source.bookmark(b).unwrap().source_cut, 0);
    assert!(source.continue_publication(1).complete);
    assert_eq!(source.bookmark(b).unwrap().source_cut, 1);
}

#[test]
fn absolute_request_deadline_settles_only_reply_and_keeps_accepted_loader_owned() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let request = RequestReplyTag {
        author: model_request_author(InputId::new(1).unwrap()),
        token: InputId::new(1).unwrap(),
        operation: operation(1),
        deadline: at(2),
    };
    let start = core
        .handle_request(
            at(0),
            request,
            ParticipationCommand::Create {
                task: task(1),
                payload: PayloadId(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(start.requests.is_empty());
    assert_eq!(core.next_deadline(), Some(at(2)));
    assert!(port.calls.is_empty());
    let timeout = core
        .handle(at(2), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(timeout.requests.len(), 1);
    assert_eq!(timeout.requests[0].request, request);
    assert_eq!(
        timeout.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert_eq!(core.state(), ParticipationState::Active);
    assert!(!core.task(task(1)).unwrap().loader_exited);
    assert!(
        !timeout
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::RetireTask { .. }))
    );
    let loaded = core
        .handle(
            at(3),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert!(loaded.requests.is_empty());
    assert_eq!(port.calls.len(), 1);
    assert!(
        core.task(task(1))
            .unwrap()
            .preparation_reservation
            .is_some()
    );
}
#[test]
fn a_late_request_never_starts_work_and_same_operation_tokens_share_only_the_created_entity() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let command = || ParticipationCommand::Create {
        task: task(1),
        payload: PayloadId(1),
    };
    let late = core
        .handle_request(
            at(1),
            RequestReplyTag {
                author: model_request_author(InputId::new(1).unwrap()),
                token: InputId::new(1).unwrap(),
                operation: operation(1),
                deadline: at(1),
            },
            command(),
            &mut port,
        )
        .unwrap();
    assert_eq!(
        late.requests[0].result,
        RequestResult::Outcome(OperationOutcome::OperationTimedOut)
    );
    assert!(port.calls.is_empty());
    for token in 2..=3 {
        core.handle_request(
            at(1),
            RequestReplyTag {
                author: model_request_author(InputId::new(token).unwrap()),
                token: InputId::new(token).unwrap(),
                operation: operation(1),
                deadline: at(10),
            },
            command(),
            &mut port,
        )
        .unwrap();
    }
    assert!(port.calls.is_empty());
    let ready = core
        .handle(
            at(2),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    let more = core
        .handle(
            at(2),
            ParticipationInput::ContinueReplies { task: task(1) },
            &mut port,
        )
        .unwrap();
    let mut replies = ready.requests;
    replies.extend(more.requests);
    assert_eq!(replies.len(), 2);
    assert_eq!(
        replies
            .iter()
            .map(|reply| reply.request.token)
            .collect::<Vec<_>>(),
        vec![InputId::new(2).unwrap(), InputId::new(3).unwrap()],
        "the same wire operation settles each actual request separately"
    );
    assert!(
        replies
            .iter()
            .all(|reply| reply.request.operation == operation(1))
    );
    assert!(
        replies
            .iter()
            .all(|reply| reply.result == RequestResult::Outcome(OperationOutcome::Accepted))
    );
    assert_eq!(port.calls.len(), 1);
}

#[test]
fn preparation_publication_hold_defers_runtime_exit_without_requiring_the_normal_tail_to_exit() {
    use novarocks_worker_decisions::participation::PreparationExitOwner;
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    core.handle(
        at(0),
        ParticipationInput::PreparationExitHold {
            task: task(1),
            preparation_exit_owner: PreparationExitOwner::Preparation,
            held: true,
        },
        &mut port,
    )
    .unwrap();
    for fact in [
        PhysicalFact::ActualStopped,
        PhysicalFact::ResourcesConverged,
    ] {
        core.handle(
            at(1),
            ParticipationInput::Physical {
                task: task(1),
                fact,
            },
            &mut port,
        )
        .unwrap();
    }
    assert!(!core.task(task(1)).unwrap().actual_stopped);
    assert!(!core.task(task(1)).unwrap().resources_converged);
    assert!(!core.task(task(1)).unwrap().preparation_exited);
    let exited = core
        .handle(
            at(2),
            ParticipationInput::PreparationExitHold {
                task: task(1),
                preparation_exit_owner: PreparationExitOwner::Preparation,
                held: false,
            },
            &mut port,
        )
        .unwrap();
    assert!(core.task(task(1)).unwrap().actual_stopped);
    assert!(core.task(task(1)).unwrap().resources_converged);
    assert!(!core.task(task(1)).unwrap().preparation_exited);
    assert!(
        exited
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::PublishTaskConvergence { .. }))
    );
}
#[test]
fn preparation_failure_phase_is_chosen_at_the_installed_cut_by_the_core() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure, TaskFailurePhase,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::SourceId;
    use std::num::NonZeroU16;
    let fact = FailureFact::new(
        FailureClass::Data,
        FailureReason::new(domain::EXECUTION, NonZeroU16::new(1).unwrap()),
    );
    let failure = |phase| Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(
            TaskFailure::new_in_phase(fact, SafeDetail::truncating("body failed"), phase),
        )),
        evidence: None,
        source: Some(SourceId(1)),
        diagnostic: None,
    };
    for installed in [false, true] {
        let mut core = core(2);
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        loaded(&mut core, &mut port, 1);
        if installed {
            core.handle(
                at(0),
                ParticipationInput::Installed { task: task(1) },
                &mut port,
            )
            .unwrap();
        }
        core.handle(
            at(1),
            ParticipationInput::PreparationBodyFailure {
                task: task(1),
                preparing: failure(TaskFailurePhase::Preparation),
                executing: failure(TaskFailurePhase::Execution),
            },
            &mut port,
        )
        .unwrap();
        let Some(TaskConclusion::Terminated(TerminationDetail::Failed(failure))) =
            &core.task(task(1)).unwrap().conclusion.accepted
        else {
            panic!("body failure selected");
        };
        assert_eq!(
            failure.phase(),
            if installed {
                TaskFailurePhase::Execution
            } else {
                TaskFailurePhase::Preparation
            }
        );
    }
}
#[test]
fn resources_converged_cannot_precede_the_actual_runtime_stop_receipt() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    assert_eq!(
        core.handle(
            at(1),
            ParticipationInput::Physical {
                task: task(1),
                fact: PhysicalFact::ResourcesConverged
            },
            &mut port
        )
        .unwrap_err(),
        novarocks_worker_decisions::participation::CoreError::IllegalFact
    );
    assert!(!core.task(task(1)).unwrap().resources_converged);
}

#[test]
fn a_losing_summary_releases_its_source_without_republishing_the_accepted_generation() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::SourceId;
    use std::num::NonZeroU16;
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    let proposal = |source| Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, NonZeroU16::new(1).unwrap()),
            ),
            SafeDetail::truncating("failure"),
        ))),
        evidence: None,
        source: Some(SourceId(source)),
        diagnostic: None,
    };
    core.handle(
        at(0),
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(1),
        },
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Adjudicate { task: task(1) },
        &mut port,
    )
    .unwrap();
    let version = core.task(task(1)).unwrap().version;
    core.handle(
        at(1),
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(2),
        },
        &mut port,
    )
    .unwrap();
    let keep = core
        .handle(
            at(1),
            ParticipationInput::Adjudicate { task: task(1) },
            &mut port,
        )
        .unwrap();
    assert_eq!(core.task(task(1)).unwrap().version, version);
    assert_eq!(
        keep.effects,
        vec![ParticipationEffect::DisposeSource {
            task: task(1),
            source: SourceId(2)
        }]
    );
}

#[test]
fn source_disposal_is_addressed_to_the_exact_task_when_occurrence_ordinals_match() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::{ProposalSummary, SourceId};
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let proposal = |source| Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(65000).unwrap()),
            ),
            SafeDetail::truncating("source routing probe"),
        ))),
        evidence: None,
        source: Some(SourceId(source)),
        diagnostic: None,
    };
    for number in [1, 2] {
        create(&mut core, &mut port, number);
        loaded(&mut core, &mut port, number);
        for occurrence in [1, 2] {
            let mut summary = ProposalSummary::default();
            summary.push(proposal(occurrence));
            let step = core
                .handle(
                    at(0),
                    ParticipationInput::Summary {
                        task: task(u32::from(number)),
                        generation: Generation::new(1).unwrap(),
                        cut: None,
                        summary,
                    },
                    &mut port,
                )
                .unwrap();
            let disposed: Vec<_> = step
                .effects
                .into_iter()
                .filter(|effect| matches!(effect, ParticipationEffect::DisposeSource { .. }))
                .collect();
            if occurrence == 1 {
                assert!(disposed.is_empty());
            } else {
                assert_eq!(
                    disposed,
                    vec![ParticipationEffect::DisposeSource {
                        task: task(u32::from(number)),
                        source: SourceId(2),
                    }]
                );
            }
        }
    }
}

#[test]
fn expired_create_replay_checks_the_entity_before_claiming_nothing_was_created() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    let request = |token, operation_id| RequestReplyTag {
        author: model_request_author(InputId::new(token).unwrap()),
        token: InputId::new(token).unwrap(),
        operation: operation(operation_id),
        deadline: at(1),
    };
    let command = || ParticipationCommand::Create {
        task: task(1),
        payload: PayloadId(99),
    };
    let creating = core
        .handle_request(at(1), request(1, 2), command(), &mut port)
        .unwrap();
    assert_eq!(
        creating.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    core.handle(
        at(1),
        ParticipationInput::Loaded {
            task: task(1),
            result: Ok(cost()),
        },
        &mut port,
    )
    .unwrap();
    let accepted = core
        .handle_request(at(1), request(2, 3), command(), &mut port)
        .unwrap();
    assert_eq!(
        accepted.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent)
    );
    assert_eq!(port.calls.len(), 1);
}

#[test]
fn pending_task_close_cuts_do_not_keep_an_unhandled_metric_timer_due() {
    use novarocks_execution_types::TaskResourceFacts;
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    for running in [1, 2] {
        core.handle(
            at(0),
            ParticipationInput::Metrics {
                task: task(1),
                facts: TaskResourceFacts::empty().with_running_drivers(running),
                writer: None,
            },
            &mut port,
        )
        .unwrap();
    }
    let request = RequestReplyTag {
        author: model_request_author(InputId::new(77).unwrap()),
        token: InputId::new(77).unwrap(),
        operation: operation(8),
        deadline: at(5),
    };
    core.handle_request(
        at(0),
        request,
        ParticipationCommand::Abort {
            cause: AbortCause::QueryFailed,
        },
        &mut port,
    )
    .unwrap();
    let scheduled = core
        .handle(at(0), ParticipationInput::ContinueClose, &mut port)
        .unwrap();
    let close_generation = scheduled
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::ApplyTaskClose {
                task: target,
                generation,
                ..
            } if *target == task(1) => Some(*generation),
            _ => None,
        })
        .expect("the original close cut is scheduled but has not been consumed");
    let due = MonotonicInstant::from_origin(Duration::from_millis(100));
    assert_eq!(core.next_deadline(), Some(due));
    let tick = core
        .handle(due, ParticipationInput::Tick, &mut port)
        .unwrap();
    assert!(
        tick.effects
            .iter()
            .any(|e| matches!(e, ParticipationEffect::PublishMetrics { .. }))
    );
    assert_eq!(
        core.next_deadline(),
        Some(request.deadline),
        "the handled metric timer is gone; only the actual unfinished Abort reply remains"
    );
    assert_eq!(
        core.task(task(1)).unwrap().applied_close_generation,
        Generation::new(1).unwrap()
    );
    let applied = core
        .handle(
            due,
            ParticipationInput::ApplyTaskClose {
                task: task(1),
                generation: close_generation,
                intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                    novarocks_execution_types::AbortCause::QueryFailed,
                ),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(applied.requests.len(), 1);
    assert_eq!(applied.requests[0].request, request);
    assert_eq!(
        applied.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert_eq!(
        core.task(task(1)).unwrap().applied_close_generation,
        close_generation
    );
    assert!(core.next_deadline().is_none());
}
#[test]
fn final_info_requires_the_actual_stop_and_freezes_original_operator_facts() {
    use novarocks_execution_types::{
        OperatorStatistics, SafeDetail, TaskResourceFacts, TaskWriterFacts,
    };
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    let writer = TaskWriterFacts::empty().with_written(7, 1234);
    core.handle(
        at(0),
        ParticipationInput::Metrics {
            task: task(1),
            facts: TaskResourceFacts::empty().with_cpu_time(Duration::from_millis(5)),
            writer: Some(writer),
        },
        &mut port,
    )
    .unwrap();
    let statistics =
        vec![OperatorStatistics::new(1, SafeDetail::truncating("scan")).with_output_rows(7)];
    core.handle(
        at(0),
        ParticipationInput::OperatorStatistics {
            task: task(1),
            statistics: statistics.clone(),
            truncated: true,
        },
        &mut port,
    )
    .unwrap();
    core.apply_fixture(
        at(0),
        rpc(
            operation(2),
            ParticipationCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
        ),
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Finish { task: task(1) },
        &mut port,
    )
    .unwrap();
    assert_eq!(core.task(task(1)).unwrap().published.writer(), Some(writer));
    assert!(!core.task(task(1)).unwrap().actual_stopped);
    let premature = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(3),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version: novarocks_execution_types::TaskConvergenceVersion::FIRST,
            },
        ),
    );
    assert_eq!(
        premature.requests[0].result,
        RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
    );
    let completion = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            counters: novarocks_execution_types::TaskExecutionCounters::no_work(),
            operators: Some(
                novarocks_worker_decisions::participation::TerminalStatistics {
                    statistics: statistics.clone(),
                    truncated: true,
                },
            ),
        },
    );
    let stop_version = actual_stop_version(&completion);
    let final_step = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(4),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version,
            },
        ),
    );
    let info = final_info_reply(&final_step, port.request_token(operation(4)));
    assert_eq!(
        info.key(),
        novarocks_execution_types::FinalTaskInfoKey::new(task(1), stop_version)
    );
    assert_eq!(info.operator_statistics(), statistics);
    assert!(info.operator_statistics_truncated());
}
fn control() -> novarocks_worker_decisions::control::ControlCore {
    control_with_pending_limit(16)
}
fn control_with_pending_limit(
    max_pending_requests: usize,
) -> novarocks_worker_decisions::control::ControlCore {
    use novarocks_worker_decisions::control::{ControlConfig, ControlCore};
    ControlCore::new(
        participation().worker_process_id(),
        ControlConfig {
            max_pending_requests,
            step_budget: ControlCore::MAX_STEP_WORK,
        },
        AdmissionTicketConfig::DEFAULT,
        [1; 8],
        at(0),
    )
    .unwrap()
}
fn semantics() -> novarocks_worker_decisions::control::EstablishSemanticFacts {
    use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
    novarocks_worker_decisions::control::EstablishSemanticFacts {
        requires_task_catalogs: false,
        catalog: ContentFingerprint::from_bytes([1; 16]),
        shared_filter: ContentFingerprint::from_bytes([2; 16]),
        identity: novarocks_execution_types::operation_identity_fingerprint(
            &novarocks_execution_types::OperationIdentity::Background,
        ),
        query_options: ContentFingerprint::from_bytes([3; 16]),
        credential_domain_id: CredentialDomainId::new(1),
        credential_epoch: CredentialEpoch::new(1).unwrap(),
        initial_lease_valid_for: LeaseValidFor::new(Duration::from_secs(30)).unwrap(),
    }
}
fn grant(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
) -> AdmissionTicketId {
    use novarocks_worker_decisions::control::ControlInput;
    let ticket = AdmissionTicketId::try_from_bytes([4; 16]).unwrap();
    let request = AcquireParticipationAdmissionTicket::new(
        operation(1),
        participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        control.admission().capability(),
    );
    control
        .handle(at(0), ControlInput::Acquire { request, ticket }, port)
        .unwrap();
    ticket
}

fn another_control_participation() -> ParticipationRef {
    ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(7301, 7302), AttemptId::new(1).unwrap()).unwrap(),
        participation().coordinator_process_id(),
        participation().worker_process_id(),
    )
}
fn active_establish_input(
    ticket: AdmissionTicketId,
    payload: u64,
) -> novarocks_worker_decisions::control::ControlInput {
    novarocks_worker_decisions::control::ControlInput::Establish {
        request: operation(2),
        participation: participation(),
        ticket,
        payload: PayloadId(payload),
        semantics: semantics(),
        generation: Generation::new(1).unwrap(),
    }
}

fn routed_establish_request(
    step: &novarocks_worker_decisions::control::ControlStep,
) -> (
    ParticipationRef,
    novarocks_worker_decisions::participation::EstablishReplayRequest,
) {
    let routes: Vec<_> = step
        .effects
        .iter()
        .filter_map(|effect| match effect {
            novarocks_worker_decisions::control::ControlEffect::RouteEstablish {
                participation,
                request,
            } => Some((*participation, *request)),
            _ => None,
        })
        .collect();
    assert_eq!(
        routes.len(),
        1,
        "one actual neutral route for this original R"
    );
    assert!(step.charged_work() <= novarocks_worker_decisions::control::ControlCore::MAX_STEP_WORK);
    assert!(step.requests.is_empty());
    routes[0]
}
fn finish_routed_establish(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
    route: &novarocks_worker_decisions::control::ControlStep,
    now: u64,
    decided_at: u64,
    result: Result<OperationOutcome, novarocks_worker_decisions::participation::DomainRefusal>,
) -> novarocks_worker_decisions::control::ControlStep {
    let (participation, request) = routed_establish_request(route);
    let step = control
        .handle(
            at(now),
            novarocks_worker_decisions::control::ControlInput::RoutedEstablishFinished {
                participation,
                request: request.request,
                result,
                acknowledgement: None,
                decided_at: at(decided_at),
            },
            port,
        )
        .unwrap();
    assert!(step.charged_work() <= control.max_step_work());
    step
}

struct ActiveControlFixture {
    control: novarocks_worker_decisions::control::ControlCore,
    port: Port,
    ticket: AdmissionTicketId,
}
impl ActiveControlFixture {
    fn new(max_pending_requests: usize, deadline: u64) -> Self {
        let mut control = control_with_pending_limit(max_pending_requests);
        let mut port = Port::default();
        let ticket = grant(&mut control, &mut port);
        let first = control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(1).unwrap()),
                    token: InputId::new(1).unwrap(),
                    operation: operation(2),
                    deadline: at(deadline),
                },
                active_establish_input(ticket, 1),
                &mut port,
            )
            .unwrap();
        assert!(first.charged_work() <= control.max_step_work());
        assert!(first.requests.is_empty());
        assert_eq!(port.calls.len(), 1);
        Self {
            control,
            port,
            ticket,
        }
    }
    fn request(
        &mut self,
        token: u64,
        deadline: u64,
        input: novarocks_worker_decisions::control::ControlInput,
    ) -> novarocks_worker_decisions::control::ControlStep {
        let step = self
            .control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(token).unwrap()),
                    token: InputId::new(token).unwrap(),
                    operation: operation(2),
                    deadline: at(deadline),
                },
                input,
                &mut self.port,
            )
            .unwrap();
        assert!(step.charged_work() <= self.control.max_step_work());
        step
    }
    fn reject(
        &mut self,
        token: u64,
        deadline: u64,
        input: novarocks_worker_decisions::control::ControlInput,
        outcome: OperationOutcome,
    ) {
        let calls = self.port.calls.len();
        let refused = self.request(token, deadline, input);
        assert!(
            refused.effects.is_empty(),
            "a conflict cannot act on the original operation"
        );
        assert_eq!(refused.requests.len(), 1);
        assert_eq!(
            refused.requests[0].request.token,
            InputId::new(token).unwrap()
        );
        assert_eq!(refused.requests[0].result, RequestResult::Outcome(outcome));
        assert_eq!(self.port.calls.len(), calls);
    }
    fn materialized(&mut self) -> novarocks_worker_decisions::control::ControlStep {
        let step = self
            .control
            .handle(
                at(0),
                novarocks_worker_decisions::control::ControlInput::EstablishmentDecided {
                    participation: participation(),
                    decision: active_establishment_decision(),
                },
                &mut self.port,
            )
            .unwrap();
        assert!(step.charged_work() <= self.control.max_step_work());
        step
    }
    fn flush(&mut self) -> novarocks_worker_decisions::control::ControlStep {
        let step = self
            .control
            .handle(
                at(0),
                novarocks_worker_decisions::control::ControlInput::ContinueRequestReplies {
                    operation: operation(2),
                },
                &mut self.port,
            )
            .unwrap();
        assert!(step.charged_work() <= self.control.max_step_work());
        step
    }
    fn finish_original(&mut self) {
        let completed = self.materialized();
        assert_eq!(completed.requests.len(), 1);
        assert_eq!(
            completed.requests[0].request.token,
            InputId::new(1).unwrap()
        );
        assert_eq!(
            completed.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert!(self.flush().requests.is_empty());
        assert_eq!(self.port.calls.len(), 1);
    }
}

#[test]
fn root_routes_existing_establish_fields_without_interpreting_entity_equality() {
    use novarocks_worker_decisions::control::ControlInput;
    for changed in 0..8 {
        let mut f = ActiveControlFixture::new(16, 100);
        let mut candidate = active_establish_input(f.ticket, 2);
        let ControlInput::Establish {
            ticket, semantics, ..
        } = &mut candidate
        else {
            unreachable!()
        };
        match changed {
            0 => *ticket = AdmissionTicketId::try_from_bytes([9; 16]).unwrap(),
            1 => {
                semantics.catalog =
                    novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
            }
            2 => {
                semantics.shared_filter =
                    novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
            }
            3 => {
                semantics.query_options =
                    novarocks_execution_types::ContentFingerprint::from_bytes([9; 16])
            }
            4 => {
                semantics.credential_domain_id =
                    novarocks_execution_types::CredentialDomainId::new(2)
            }
            5 => {
                semantics.credential_epoch =
                    novarocks_execution_types::CredentialEpoch::new(2).unwrap()
            }
            6 => {
                semantics.initial_lease_valid_for =
                    LeaseValidFor::new(Duration::from_secs(29)).unwrap()
            }
            7 => {}
            _ => unreachable!(),
        }
        let ControlInput::Establish {
            ticket: expected_ticket,
            semantics: expected_semantics,
            ..
        } = &candidate
        else {
            unreachable!()
        };
        let expected_ticket = *expected_ticket;
        let expected_semantics = *expected_semantics;
        let routed = f.request(2, 100, candidate);
        let (target, actual) = routed_establish_request(&routed);
        assert_eq!(actual.ticket, expected_ticket);
        assert_eq!(actual.semantics, expected_semantics);
        assert_eq!(target, participation());
        assert_eq!(actual.payload, PayloadId(2));
        let completed = finish_routed_establish(
            &mut f.control,
            &mut f.port,
            &routed,
            0,
            0,
            Ok(if changed == 7 {
                OperationOutcome::Idempotent
            } else {
                OperationOutcome::ParticipationConflict
            }),
        );
        assert_eq!(
            completed.requests[0].request.token,
            InputId::new(2).unwrap()
        );
        assert_eq!(
            completed.requests[0].result,
            RequestResult::Outcome(if changed == 7 {
                OperationOutcome::Idempotent
            } else {
                OperationOutcome::ParticipationConflict
            })
        );
        f.finish_original();
    }
}

#[test]
fn an_absent_other_participation_cannot_reuse_a_live_creation_operation() {
    use novarocks_worker_decisions::control::ControlInput;
    let mut f = ActiveControlFixture::new(8, 100);
    let mut candidate = active_establish_input(f.ticket, 2);
    let ControlInput::Establish {
        participation: target,
        ..
    } = &mut candidate
    else {
        unreachable!()
    };
    *target = another_control_participation();
    f.reject(2, 100, candidate, OperationOutcome::ParticipationConflict);
    assert_eq!(
        f.control.route(another_control_participation()),
        ParticipationState::Absent
    );
    f.finish_original();
}

#[test]
fn active_establish_cannot_be_joined_by_an_acquire_of_the_same_operation() {
    use novarocks_worker_decisions::control::ControlInput;
    let mut f = ActiveControlFixture::new(16, 100);
    let request = AcquireParticipationAdmissionTicket::new(
        operation(2),
        another_control_participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        f.control.admission().capability(),
    );
    f.reject(
        2,
        100,
        ControlInput::Acquire {
            request,
            ticket: AdmissionTicketId::try_from_bytes([9; 16]).unwrap(),
        },
        OperationOutcome::DomainConflict,
    );
    f.finish_original();
}

#[test]
fn same_operation_routed_requests_have_independent_results_and_settle_once() {
    let mut f = ActiveControlFixture::new(16, 100);
    let second = f.request(2, 80, active_establish_input(f.ticket, 20));
    let third = f.request(3, 90, active_establish_input(f.ticket, 30));
    assert_eq!(routed_establish_request(&second).1.payload, PayloadId(20));
    assert_eq!(routed_establish_request(&third).1.payload, PayloadId(30));
    let first = f.materialized();
    assert_eq!(first.requests.len(), 1);
    assert_eq!(first.requests[0].request.token, InputId::new(1).unwrap());
    assert_eq!(
        first.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    for (route, token, outcome) in [
        (third, 3, OperationOutcome::ParticipationConflict),
        (second, 2, OperationOutcome::Idempotent),
    ] {
        let completed =
            finish_routed_establish(&mut f.control, &mut f.port, &route, 0, 0, Ok(outcome));
        assert_eq!(completed.requests.len(), 1);
        assert_eq!(
            completed.requests[0].request.token,
            InputId::new(token).unwrap()
        );
        assert_eq!(
            completed.requests[0].result,
            RequestResult::Outcome(outcome)
        );
        assert!(
            finish_routed_establish(&mut f.control, &mut f.port, &route, 0, 0, Ok(outcome))
                .requests
                .is_empty()
        );
    }
    assert!(f.flush().requests.is_empty());
    assert_eq!(f.port.calls.len(), 1);
}

#[test]
fn a_different_operation_routes_its_own_payload_instead_of_joining_the_directory_body() {
    use novarocks_worker_decisions::control::ControlInput;
    let mut f = ActiveControlFixture::new(16, 100);
    let mut candidate = active_establish_input(f.ticket, 30);
    let ControlInput::Establish { request, .. } = &mut candidate else {
        unreachable!()
    };
    *request = operation(3);
    let routed = f
        .control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(2).unwrap()),
                token: InputId::new(2).unwrap(),
                operation: operation(3),
                deadline: at(100),
            },
            candidate,
            &mut f.port,
        )
        .unwrap();
    assert_eq!(routed_establish_request(&routed).1.payload, PayloadId(30));
    let completed = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &routed,
        0,
        0,
        Ok(OperationOutcome::ParticipationConflict),
    );
    assert_eq!(completed.requests[0].request.operation, operation(3));
    assert_eq!(
        completed.requests[0].result,
        RequestResult::Outcome(OperationOutcome::ParticipationConflict)
    );
    f.finish_original();
}

#[test]
fn an_expired_existing_request_neither_routes_nor_replays_another_requests_body() {
    let mut f = ActiveControlFixture::new(16, 100);
    let timed_out = f.request(2, 0, active_establish_input(f.ticket, 2));
    assert_eq!(timed_out.requests.len(), 1);
    assert_eq!(
        timed_out.requests[0].request.token,
        InputId::new(2).unwrap()
    );
    assert_eq!(
        timed_out.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert!(timed_out.effects.is_empty());
    f.finish_original();
}

#[test]
fn a_routed_conflict_does_not_take_or_replace_the_original_creation_success() {
    let mut f = ActiveControlFixture::new(16, 100);
    let route = f.request(2, 100, active_establish_input(f.ticket, 2));
    let first = f.materialized();
    assert_eq!(first.requests.len(), 1);
    assert_eq!(first.requests[0].request.token, InputId::new(1).unwrap());
    assert_eq!(
        first.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    let conflict = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        0,
        0,
        Ok(OperationOutcome::ParticipationConflict),
    );
    assert_eq!(conflict.requests.len(), 1);
    assert_eq!(conflict.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        conflict.requests[0].result,
        RequestResult::Outcome(OperationOutcome::ParticipationConflict)
    );
    assert!(f.flush().requests.is_empty());
    assert_eq!(
        first.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
}

#[test]
fn existing_routes_share_the_original_r_inventory_and_overflow_is_owner_failure() {
    use novarocks_worker_decisions::participation::CoreError;
    for materialized in [false, true] {
        let mut f = ActiveControlFixture::new(1, 100);
        if materialized {
            f.finish_original();
            let route = f.request(3, 100, active_establish_input(f.ticket, 3));
            assert_eq!(
                routed_establish_request(&route).1.request.token,
                InputId::new(3).unwrap()
            );
        }
        let failed = f
            .control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(4).unwrap()),
                    token: InputId::new(4).unwrap(),
                    operation: operation(2),
                    deadline: at(100),
                },
                active_establish_input(f.ticket, 4),
                &mut f.port,
            )
            .unwrap_err();
        assert_eq!(failed, CoreError::IllegalFact);
        assert_eq!(f.port.calls.len(), 1);
        // This invalid owner must follow S7; it is not reused as healthy.
    }
}

#[test]
fn active_control_shape_dies_with_the_last_waiter_without_revoking_materialization() {
    use novarocks_worker_decisions::control::ControlInput;
    let mut f = ActiveControlFixture::new(1, 1);
    let expired = f
        .control
        .handle(at(1), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert_eq!(expired.requests.len(), 1);
    assert_eq!(
        expired.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert_eq!(
        f.control.route(participation()),
        ParticipationState::Establishing
    );
    let request = AcquireParticipationAdmissionTicket::new(
        operation(2),
        another_control_participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        f.control.admission().capability(),
    );
    let acquired = f
        .control
        .handle_request(
            at(1),
            RequestReplyTag {
                author: model_request_author(InputId::new(2).unwrap()),
                token: InputId::new(2).unwrap(),
                operation: operation(2),
                deadline: at(100),
            },
            ControlInput::Acquire {
                request,
                ticket: AdmissionTicketId::try_from_bytes([9; 16]).unwrap(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(acquired.requests.len(), 1);
    assert_eq!(
        acquired.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert_eq!(
        f.port.calls.len(),
        1,
        "only the original materialization owns execution work"
    );
    let completed = f
        .control
        .handle(
            at(1),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: active_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert!(
        completed.requests.is_empty(),
        "the expired original waiter stays retired"
    );
}

#[test]
fn acquire_replay_uses_the_existing_identity_author_and_not_new_driver_coordinates() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut control = control();
    let mut port = Port::default();
    let original = AcquireParticipationAdmissionTicket::new(
        operation(1),
        participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        control.admission().capability(),
    );
    let mut receipt = None;
    for (token, new_ticket, deadline) in [(1, 4, 100), (2, 9, 80)] {
        let capability = control.admission().capability();
        if token == 2 {
            assert_ne!(capability, original.admission_epoch_capability());
        }
        let request = AcquireParticipationAdmissionTicket::new(
            operation(1),
            participation(),
            original.valid_for(),
            capability,
        );
        let step = control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(token).unwrap()),
                    token: InputId::new(token).unwrap(),
                    operation: operation(1),
                    deadline: at(deadline),
                },
                ControlInput::Acquire {
                    request,
                    ticket: AdmissionTicketId::try_from_bytes([new_ticket; 16]).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        assert!(step.charged_work() <= control.max_step_work());
        let actual = step
            .effects
            .iter()
            .find_map(|effect| match effect {
                ControlEffect::AdmissionReply {
                    result: Ok(actual), ..
                } => Some(*actual),
                _ => None,
            })
            .unwrap();
        if let Some(original_receipt) = receipt {
            assert_eq!(actual, original_receipt);
        }
        receipt = Some(actual);
        assert_eq!(step.requests.len(), 1);
        assert_eq!(step.requests[0].request.token, InputId::new(token).unwrap());
    }
    for changed in 0..2 {
        let request = AcquireParticipationAdmissionTicket::new(
            operation(1),
            if changed == 0 {
                another_control_participation()
            } else {
                participation()
            },
            LeaseValidFor::new(Duration::from_secs(if changed == 1 { 4 } else { 5 })).unwrap(),
            control.admission().capability(),
        );
        let step = control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(3 + changed).unwrap()),
                    token: InputId::new(3 + changed).unwrap(),
                    operation: operation(1),
                    deadline: at(100),
                },
                ControlInput::Acquire {
                    request,
                    ticket: AdmissionTicketId::try_from_bytes([10; 16]).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(
            step.requests[0].result,
            RequestResult::Outcome(OperationOutcome::DomainConflict)
        );
    }
    assert!(port.calls.is_empty());
}

#[test]
fn a_new_establish_with_an_unknown_ticket_keeps_the_original_gone_verdict() {
    use novarocks_worker_decisions::control::ControlInput;
    let mut control = control();
    let mut port = Port::default();
    let step = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(1).unwrap()),
                token: InputId::new(1).unwrap(),
                operation: operation(2),
                deadline: at(100),
            },
            active_establish_input(AdmissionTicketId::try_from_bytes([9; 16]).unwrap(), 1),
            &mut port,
        )
        .unwrap();
    assert!(step.charged_work() <= control.max_step_work());
    assert_eq!(step.requests.len(), 1);
    assert_eq!(
        step.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Gone)
    );
    assert!(!step.effects.iter().any(|effect| matches!(
        effect,
        novarocks_worker_decisions::control::ControlEffect::Materialize { .. }
    )));
    assert_eq!(control.route(participation()), ParticipationState::Absent);
    assert!(port.calls.is_empty());
    let no_waiter = control
        .handle(
            at(0),
            ControlInput::ContinueRequestReplies {
                operation: operation(2),
            },
            &mut port,
        )
        .unwrap();
    assert!(no_waiter.requests.is_empty());
}

fn establishment_decision(
    step: &ParticipationStep,
) -> (Generation, ParticipationEstablishmentDecision) {
    assert!(step.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    let decisions: Vec<_> = step
        .effects
        .iter()
        .filter_map(|effect| match effect {
            ParticipationEffect::EstablishmentDecided {
                participation: identity,
                close_epoch,
                decision,
            } => {
                assert_eq!(*identity, participation());
                Some((*close_epoch, decision.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(decisions.len(), 1, "one decision for the actual input");
    decisions[0].clone()
}

trait EstablishmentContract {
    type Shape: std::fmt::Debug + PartialEq;
    fn contract(self) -> Self::Shape;
}
impl EstablishmentContract for ParticipationEstablishmentDecision {
    type Shape = (
        ParticipationState,
        Result<OperationOutcome, novarocks_worker_decisions::participation::DomainRefusal>,
    );
    fn contract(self) -> Self::Shape {
        (self.state, self.outcome)
    }
}
impl EstablishmentContract for (Generation, ParticipationEstablishmentDecision) {
    type Shape = (
        Generation,
        <ParticipationEstablishmentDecision as EstablishmentContract>::Shape,
    );
    fn contract(self) -> Self::Shape {
        (self.0, self.1.contract())
    }
}
fn assert_establishment_contract<T: EstablishmentContract>(actual: T, expected: T) {
    assert_eq!(actual.contract(), expected.contract());
}

fn active_establishment_decision() -> ParticipationEstablishmentDecision {
    let mut original = core(1);
    let step = original
        .handle(
            at(0),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut Port::default(),
        )
        .unwrap();
    establishment_decision(&step).1
}
fn active_decision_from_original_materialization(
    step: &novarocks_worker_decisions::control::ControlStep,
) -> (ParticipationRef, ParticipationEstablishmentDecision) {
    use novarocks_worker_decisions::control::ControlEffect;
    let mut original = step.effects.iter().filter_map(|effect| match effect {
        ControlEffect::Materialize {
            participation,
            generation,
            establishment,
            ..
        } => Some((*participation, *generation, *establishment)),
        _ => None,
    });
    let (identity, generation, establishment) =
        original.next().expect("the original Materialize handoff");
    assert!(
        original.next().is_none(),
        "one Participation per original handoff"
    );
    let mut core = core_from_original_establishment(identity, generation, establishment, 1);
    let completed = core
        .handle(
            at(0),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut Port::default(),
        )
        .unwrap();
    let mut decisions = completed.effects.iter().filter_map(|effect| match effect {
        ParticipationEffect::EstablishmentDecided {
            participation,
            decision,
            ..
        } => {
            assert_eq!(*participation, identity);
            Some(decision.clone())
        }
        _ => None,
    });
    let decision = decisions
        .next()
        .expect("the same original Participation decided materialization");
    assert!(decisions.next().is_none());
    (identity, decision)
}
fn closed_establishment_decision(
    state: ParticipationState,
    outcome: OperationOutcome,
) -> ParticipationEstablishmentDecision {
    ParticipationEstablishmentDecision {
        state,
        outcome: Ok(outcome),
        acknowledgement: None,
        decided_at: at(0),
    }
}

#[test]
fn materialize_preserves_the_complete_original_establishment_for_the_participation_core() {
    use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut control = control();
    let mut port = Port::default();
    let ticket = selector_grant(&mut control, &mut port, participation(), 71, 5);
    let original = ParticipationEstablishment {
        operation: operation(72),
        ticket,
        payload: PayloadId(901),
        semantics: novarocks_worker_decisions::control::EstablishSemanticFacts {
            requires_task_catalogs: false,
            catalog: ContentFingerprint::from_bytes([41; 16]),
            shared_filter: ContentFingerprint::from_bytes([42; 16]),
            identity: novarocks_execution_types::operation_identity_fingerprint(
                &novarocks_execution_types::OperationIdentity::Background,
            ),
            query_options: ContentFingerprint::from_bytes([43; 16]),
            credential_domain_id: CredentialDomainId::new(44),
            credential_epoch: CredentialEpoch::new(45).unwrap(),
            initial_lease_valid_for: LeaseValidFor::new(Duration::from_secs(20)).unwrap(),
        },
        elected_at: at(2),
    };
    let elected = control
        .handle(
            at(2),
            ControlInput::Establish {
                request: original.operation,
                participation: participation(),
                ticket: original.ticket,
                payload: original.payload,
                semantics: original.semantics,
                generation: Generation::new(1).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    assert!(elected.charged_work() <= control.max_step_work());
    let materializations: Vec<_> = elected
        .effects
        .iter()
        .filter_map(|effect| match effect {
            ControlEffect::Materialize {
                participation,
                establishment,
                generation,
                ..
            } => Some((*participation, *establishment, *generation)),
            _ => None,
        })
        .collect();
    assert_eq!(
        materializations,
        vec![(participation(), original, Generation::new(1).unwrap())]
    );
    let (identity, establishment, generation) = materializations[0];
    let mut participation_core = core_with_establishment(establishment, 1);
    assert_eq!(participation_core.identity(), identity);
    assert_eq!(participation_core.generation(), generation);
    assert_eq!(participation_core.establishment(), original);
    assert_eq!(participation_core.next_deadline(), Some(at(22)));
    assert_eq!(
        participation_core
            .handle(at(1), ParticipationInput::Tick, &mut port)
            .unwrap_err(),
        novarocks_worker_decisions::participation::CoreError::TimeRegressed
    );
    let finished = participation_core
        .handle(
            at(4),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut port,
        )
        .unwrap();
    assert!(finished.charged_work() <= participation_core.max_step_work());
    assert_eq!(participation_core.state(), ParticipationState::Active);
    assert_eq!(participation_core.establishment(), original);
}

#[test]
fn matching_participation_and_generation_do_not_replace_the_original_establish_header() {
    use novarocks_execution_types::{ContentFingerprint, CredentialDomainId, CredentialEpoch};
    let original = ParticipationEstablishment {
        operation: operation(2),
        ticket: AdmissionTicketId::try_from_bytes([4; 16]).unwrap(),
        payload: PayloadId(1),
        semantics: semantics(),
        elected_at: at(0),
    };
    let original_core = core_with_establishment(original, 1);
    // Each original header field remains independently meaningful, even when
    // the routing identity and protocol generation happen to be identical.
    for changed in 0..10 {
        let mut candidate = original;
        match changed {
            0 => candidate.operation = operation(3),
            1 => candidate.ticket = AdmissionTicketId::try_from_bytes([5; 16]).unwrap(),
            2 => candidate.payload = PayloadId(2),
            3 => candidate.semantics.catalog = ContentFingerprint::from_bytes([9; 16]),
            4 => candidate.semantics.shared_filter = ContentFingerprint::from_bytes([9; 16]),
            5 => candidate.semantics.query_options = ContentFingerprint::from_bytes([9; 16]),
            6 => candidate.semantics.credential_domain_id = CredentialDomainId::new(2),
            7 => candidate.semantics.credential_epoch = CredentialEpoch::new(2).unwrap(),
            8 => {
                candidate.semantics.initial_lease_valid_for =
                    LeaseValidFor::new(Duration::from_secs(31)).unwrap();
            }
            9 => candidate.elected_at = at(1),
            _ => unreachable!(),
        }
        assert_ne!(candidate, original);
        let candidate_core = core_with_establishment(candidate, 1);
        assert_eq!(candidate_core.identity(), original_core.identity());
        assert_eq!(candidate_core.generation(), original_core.generation());
        assert_eq!(candidate_core.establishment(), candidate);
        assert_ne!(
            candidate_core.establishment(),
            original_core.establishment()
        );
        assert_eq!(original_core.establishment(), original);
    }
}

#[test]
fn materialize_carries_the_winning_step_time_without_resetting_the_initial_lease() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut control = control();
    let mut port = Port::default();
    let ticket = grant(&mut control, &mut port);
    let elected = control
        .handle(
            at(2),
            ControlInput::Establish {
                request: operation(2),
                participation: participation(),
                ticket,
                payload: PayloadId(1),
                semantics: semantics(),
                generation: Generation::new(1).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    assert!(elected.charged_work() <= control.max_step_work());
    let establishment = elected
        .effects
        .iter()
        .find_map(|effect| match effect {
            ControlEffect::Materialize { establishment, .. } => Some(*establishment),
            _ => None,
        })
        .expect("the actual elected Materialize effect");
    assert_eq!(establishment.elected_at, at(2));
    // The first observed driver input can be delayed; construction has no
    // independent clock or lease argument that could move the origin.
    let mut participation_core = core_with_establishment(establishment, 1);
    let delayed = participation_core
        .handle(at(19), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert!(delayed.charged_work() <= participation_core.max_step_work());
    assert_eq!(participation_core.next_deadline(), Some(at(32)));
    let established = participation_core
        .handle(
            at(31),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut port,
        )
        .unwrap();
    assert_establishment_contract(
        establishment_decision(&established),
        (Generation::new(1).unwrap(), active_establishment_decision()),
    );
    assert_eq!(participation_core.next_deadline(), Some(at(32)));
    let duplicate = participation_core
        .handle(
            at(31),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(
        establishment_decision(&duplicate),
        establishment_decision(&established)
    );
    assert_eq!(participation_core.next_deadline(), Some(at(32)));
    let expired = participation_core
        .handle(
            at(32),
            ParticipationInput::MaterializationFinished {
                result: Ok(ParticipationMaterialized {
                    initial_credential_resource: 101,
                }),
            },
            &mut port,
        )
        .unwrap();
    assert_establishment_contract(
        establishment_decision(&expired),
        (
            Generation::new(2).unwrap(),
            closed_establishment_decision(
                ParticipationState::Aborting,
                OperationOutcome::LeaseExpired,
            ),
        ),
    );
    assert_eq!(participation_core.state(), ParticipationState::Aborting);
    assert!(
        expired
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::CloseExternalAdmission { .. }))
    );
    assert!(!expired.effects.iter().any(|effect| matches!(
        effect,
        ParticipationEffect::EstablishmentDecided {
            decision: ParticipationEstablishmentDecision {
                state: ParticipationState::Active,
                ..
            },
            ..
        }
    )));
}

#[test]
fn a_late_first_establishment_reports_expiry_and_cannot_reopen_on_repetition() {
    let mut participation_core = core_with_initial_lease(1, at(2));
    let mut port = Port::default();
    for now in [at(32), at(33)] {
        let closed = participation_core
            .handle(
                now,
                ParticipationInput::MaterializationFinished {
                    result: Ok(ParticipationMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_establishment_contract(
            establishment_decision(&closed),
            (
                Generation::new(2).unwrap(),
                closed_establishment_decision(
                    ParticipationState::Aborting,
                    OperationOutcome::LeaseExpired,
                ),
            ),
        );
        assert_eq!(participation_core.state(), ParticipationState::Aborting);
    }
    assert!(port.calls.is_empty());
}

#[test]
fn an_abort_before_establishment_keeps_its_original_closed_outcome() {
    let mut participation_core = core(1);
    let mut port = Port::default();
    let aborted = participation_core
        .apply_fixture(
            at(1),
            rpc(
                operation(2),
                ParticipationCommand::Abort {
                    cause: AbortCause::QueryFailed,
                },
            ),
            &mut port,
        )
        .unwrap();
    assert!(aborted.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    for now in [at(1), at(31)] {
        let closed = participation_core
            .handle(
                now,
                ParticipationInput::MaterializationFinished {
                    result: Ok(ParticipationMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_establishment_contract(
            establishment_decision(&closed),
            (
                Generation::new(2).unwrap(),
                closed_establishment_decision(
                    ParticipationState::Aborting,
                    OperationOutcome::ParticipationTerminalReceipt,
                ),
            ),
        );
        assert_eq!(participation_core.state(), ParticipationState::Aborting);
    }
}

#[test]
fn quiesce_during_materialization_fences_late_establishment_and_settles_each_actual_token() {
    let mut participation_core = core(1);
    let mut port = Port::default();
    let quiesce = participation_core
        .apply_fixture(
            at(1),
            rpc(operation(2), ParticipationCommand::Quiesce),
            &mut port,
        )
        .unwrap();
    let first_token = port.request_token(operation(2));
    assert!(quiesce.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    assert_eq!(participation_core.state(), ParticipationState::Quiescing);
    assert!(
        quiesce
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::CloseExternalAdmission { .. }))
    );
    assert!(
        quiesce
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::ContinueQuiesce))
    );
    assert!(quiesce.requests.is_empty());
    let waiting = participation_core
        .apply_fixture(
            at(1),
            rpc(operation(2), ParticipationCommand::Quiesce),
            &mut port,
        )
        .unwrap();
    let second_token = port.request_token(operation(2));
    assert_ne!(first_token, second_token);
    assert!(waiting.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    assert!(waiting.requests.is_empty());
    assert!(waiting.requests.is_empty());
    for now in [at(1), at(2)] {
        let late = participation_core
            .handle(
                now,
                ParticipationInput::MaterializationFinished {
                    result: Ok(ParticipationMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_establishment_contract(
            establishment_decision(&late),
            (
                Generation::new(1).unwrap(),
                closed_establishment_decision(
                    ParticipationState::Quiescing,
                    OperationOutcome::ParticipationTerminalReceipt,
                ),
            ),
        );
        assert!(
            !late
                .effects
                .iter()
                .any(|effect| matches!(effect, ParticipationEffect::ReleaseHost { .. }))
        );
    }
    // One entity scan runs once; each continuation settles at most one actual request.
    let completed = participation_core
        .handle(at(2), ParticipationInput::ContinueQuiesce, &mut port)
        .unwrap();
    assert!(completed.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    assert_eq!(completed.requests.len(), 1);
    assert_eq!(completed.requests[0].request.token, first_token);
    assert_eq!(
        completed.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    let first_receipt = completed
        .requests
        .iter()
        .find_map(|reply| match reply.body.as_ref() {
            ParticipationReplyBody::Quiesce { receipt, outcome }
                if reply.request.token == first_token
                    && RequestResult::Outcome(*outcome) == reply.result =>
            {
                Some(receipt.clone())
            }
            _ => None,
        })
        .expect("the first request retains its complete neutral fence receipt");
    let idempotent = participation_core
        .handle(at(2), ParticipationInput::ContinueQuiesce, &mut port)
        .unwrap();
    assert!(idempotent.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    assert_eq!(idempotent.requests.len(), 1);
    assert_eq!(idempotent.requests[0].request.token, second_token);
    assert_eq!(
        idempotent.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent)
    );
    let second_receipt = idempotent
        .requests
        .iter()
        .find_map(|reply| match reply.body.as_ref() {
            ParticipationReplyBody::Quiesce { receipt, outcome }
                if reply.request.token == second_token
                    && RequestResult::Outcome(*outcome) == reply.result =>
            {
                Some(receipt.clone())
            }
            _ => None,
        })
        .expect("a pending second token needs no host RPC replay");
    assert!(std::sync::Arc::ptr_eq(&first_receipt, &second_receipt));
    assert_eq!(first_receipt.state(), ParticipationState::Quiescing);
    assert_eq!(completed.requests[0].request.operation, operation(2));
    assert_eq!(idempotent.requests[0].request.operation, operation(2));
    for step in [&quiesce, &waiting, &completed, &idempotent] {
        assert!(
            !step
                .effects
                .iter()
                .any(|effect| matches!(effect, ParticipationEffect::ReleaseHost { .. }))
        );
    }
    assert_eq!(participation_core.state(), ParticipationState::Quiescing);
    assert!(port.calls.is_empty());
}

#[test]
fn a_same_time_coordinator_fence_defeats_either_participation_establishment_delivery_order() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    for close_first in [false, true] {
        let mut control = control();
        let mut participation_core = core(1);
        let mut port = Port::default();
        let ticket = grant(&mut control, &mut port);
        control
            .handle(
                at(0),
                ControlInput::Establish {
                    request: operation(2),
                    participation: participation(),
                    ticket,
                    payload: PayloadId(1),
                    semantics: semantics(),
                    generation: Generation::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        control
            .handle(
                at(1),
                ControlInput::FenceCoordinator {
                    coordinator: participation().coordinator_process_id(),
                },
                &mut port,
            )
            .unwrap();
        let fence = control
            .handle(at(1), ControlInput::ContinueFence, &mut port)
            .unwrap();
        assert!(fence.charged_work() <= control.max_step_work());
        let close = || {
            rpc(
                operation(3),
                ParticipationCommand::Abort {
                    cause: AbortCause::QueryFailed,
                },
            )
        };
        if close_first {
            participation_core
                .apply_fixture(at(1), close(), &mut port)
                .unwrap();
        }
        let decided = participation_core
            .handle(
                at(1),
                ParticipationInput::MaterializationFinished {
                    result: Ok(ParticipationMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        let (_, verdict) = establishment_decision(&decided);
        assert_establishment_contract(
            verdict.clone(),
            if close_first {
                closed_establishment_decision(
                    ParticipationState::Aborting,
                    OperationOutcome::ParticipationTerminalReceipt,
                )
            } else {
                active_establishment_decision()
            },
        );
        if !close_first {
            participation_core
                .apply_fixture(at(1), close(), &mut port)
                .unwrap();
        }

        let returned = control
            .handle(
                at(1),
                ControlInput::EstablishmentDecided {
                    participation: participation(),
                    decision: verdict,
                },
                &mut port,
            )
            .unwrap();
        assert!(returned.charged_work() <= control.max_step_work());
        assert_eq!(participation_core.state(), ParticipationState::Aborting);
        assert_eq!(control.route(participation()), ParticipationState::Aborting);
        assert!(!returned.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::Route {
                state: ParticipationState::Active,
                ..
            }
        )));
        assert!(returned.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::Reply {
                outcome: OperationOutcome::ParticipationTerminalReceipt,
                ..
            }
        )));
    }
}

#[test]
fn establish_reply_expiry_does_not_undo_the_redeemed_ticket_or_participation_materialization() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut control = control();
    let mut port = Port::default();
    let ticket = grant(&mut control, &mut port);
    control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(1).unwrap()),
                token: InputId::new(1).unwrap(),
                operation: operation(2),
                deadline: at(1),
            },
            ControlInput::Establish {
                request: operation(2),
                participation: participation(),
                ticket,
                payload: PayloadId(1),
                semantics: semantics(),
                generation: Generation::new(1).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    let expired = control
        .handle(at(1), ControlInput::Tick, &mut port)
        .unwrap();
    assert_eq!(
        expired.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert_eq!(
        control.route(participation()),
        ParticipationState::Establishing
    );
    assert!(
        !expired
            .effects
            .iter()
            .any(|effect| matches!(effect, ControlEffect::RetireReservation(_)))
    );
    let materialized = control
        .handle(
            at(2),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: active_establishment_decision(),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(control.route(participation()), ParticipationState::Active);
    assert!(materialized.requests.is_empty());
    assert_eq!(port.calls.len(), 1);
}
#[test]
fn coordinator_fence_blocks_late_materialization_and_new_entity_routing() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut f = ActiveControlFixture::new(8, 100);
    let route = f.request(2, 100, active_establish_input(f.ticket, 2));
    routed_establish_request(&route);
    f.control
        .handle(
            at(0),
            ControlInput::FenceCoordinator {
                coordinator: participation().coordinator_process_id(),
            },
            &mut f.port,
        )
        .unwrap();
    f.control
        .handle(at(0), ControlInput::ContinueFence, &mut f.port)
        .unwrap();
    assert_eq!(
        f.control.route(participation()),
        ParticipationState::Aborting
    );
    let late = f.materialized();
    assert_eq!(
        f.control.route(participation()),
        ParticipationState::Aborting
    );
    assert!(late.effects.iter().all(|effect| !matches!(
        effect,
        ControlEffect::Route {
            state: ParticipationState::Active,
            ..
        }
    )));
    f.reject(
        3,
        100,
        active_establish_input(f.ticket, 3),
        OperationOutcome::Gone,
    );
    let completed = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        0,
        0,
        Ok(OperationOutcome::InvalidStateOrRequest),
    );
    assert_eq!(
        completed.requests[0].request.token,
        InputId::new(2).unwrap()
    );
    assert_eq!(
        completed.requests[0].result,
        RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
    );
    assert_eq!(f.port.calls.len(), 1);
}
#[test]
fn covered_reconnect_replays_only_keys_changed_after_the_applied_prefix() {
    use novarocks_execution_types::{
        ParticipationConvergenceReceipt, ParticipationConvergenceState,
        ParticipationConvergenceVersion, TaskConvergenceReceipt, TaskConvergenceVersion,
    };
    let mut source = ObservationSource::new(participation(), 2, 1024);
    let convergence = TaskConvergenceReceipt::actual_stopped(
        task(1),
        TaskConvergenceVersion::FIRST,
        novarocks_execution_types::TaskExecutionCounters::default(),
    );
    let participation_convergence = ParticipationConvergenceReceipt::new(
        participation(),
        ParticipationConvergenceVersion::FIRST,
        ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
    );
    for fact in [
        CoveredObservationFact::Status(status(1)),
        CoveredObservationFact::TaskConvergence(convergence),
        CoveredObservationFact::ParticipationConvergence(participation_convergence),
        CoveredObservationFact::Status(status(2)),
        CoveredObservationFact::Status(status(3)),
    ] {
        source.publish(fact, 100).unwrap();
        assert!(source.continue_publication(1).complete);
    }
    let id = SubscriptionId(1);
    assert_eq!(source.begin_covered_subscription(id, 2, 3).unwrap(), 5);
    assert_eq!(source.bookmark(id).unwrap().covered_prefix, 3);
    while !source.continue_subscribe(id, 1).unwrap().complete {}
    let next = source.select_next(id).unwrap().unwrap();
    assert_eq!(
        next.frame,
        CoveredObservationFrame::CatchUp(CoveredObservationFact::Status(status(3)))
    );
    assert_eq!(
        source
            .note_delivered(id, next.delivery_id)
            .unwrap()
            .covered_prefix,
        3
    );
    let complete = source.select_next(id).unwrap().unwrap();
    assert_eq!(
        complete.frame,
        CoveredObservationFrame::CatchUpComplete { initial_cut: 5 }
    );
    assert_eq!(
        source
            .note_delivered(id, complete.delivery_id)
            .unwrap()
            .covered_prefix,
        5
    );
    assert!(source.select_next(id).unwrap().is_none());

    let future = SubscriptionId(2);
    assert_eq!(
        source.begin_covered_subscription(future, 3, 6),
        Err(CoveredSubscriptionError::FutureResumeRevision)
    );
    assert!(
        source.bookmark(future).is_none(),
        "future resume must not add a subscriber"
    );
}

#[test]
fn retiring_subscriber_keeps_its_bounded_storage_slot_until_incremental_cleanup_exits() {
    let mut source = ObservationSource::new(participation(), 1, 1024);
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    let id = SubscriptionId(1);
    source.begin_covered_subscription(id, 1, 0).unwrap();
    assert!(source.continue_subscribe(id, 1).unwrap().complete);
    assert!(source.unsubscribe(id));
    assert!(source.bookmark(id).is_none());
    assert_eq!(
        source.begin_covered_subscription(SubscriptionId(2), 2, 0),
        Err(CoveredSubscriptionError::SubscriberLimitExceeded)
    );
    loop {
        let progress = source.continue_unsubscribe(id, 1).unwrap();
        assert_eq!(progress.work, 1);
        if progress.complete {
            break;
        }
    }
    source
        .begin_covered_subscription(SubscriptionId(2), 2, 0)
        .unwrap();
}

#[test]
fn task_close_cuts_do_not_overtake_old_summaries_or_serialize_other_tasks() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure,
        failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::{ProposalSummary, SourceId};
    use std::num::NonZeroU16;
    for refine_peer in [false, true] {
        let mut core = core(2);
        let mut port = Port::default();
        activate(&mut core, &mut port);
        for n in [1, 2] {
            create(&mut core, &mut port, n);
            loaded(&mut core, &mut port, n);
            core.handle(
                at(0),
                ParticipationInput::Installed {
                    task: task(n.into()),
                },
                &mut port,
            )
            .unwrap();
        }
        let first = if refine_peer {
            TaskConclusion::Terminated(TerminationDetail::Aborted(AbortCause::PeerTaskFailed))
        } else {
            TaskConclusion::Terminated(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            ))
        };
        let mut preceding = ProposalSummary::default();
        preceding.push(proposal(first.clone()));
        // A's preceding segment was already admitted by its driver, but has
        // not reached the core yet. The participation close only schedules its cut.
        let begin = core
            .apply_fixture(
                at(0),
                rpc(
                    operation(5),
                    ParticipationCommand::Abort {
                        cause: AbortCause::QueryFailed,
                    },
                ),
                &mut port,
            )
            .unwrap();
        assert!(
            !begin
                .requests
                .iter()
                .any(|reply| reply.request.token == port.request_token(operation(5)))
        );
        let a = core
            .handle(at(0), ParticipationInput::ContinueClose, &mut port)
            .unwrap();
        assert!(a.effects.contains(&ParticipationEffect::ApplyTaskClose {
            task: task(1),
            generation: Generation::new(2).unwrap(),
            intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                novarocks_execution_types::AbortCause::QueryFailed
            ),
        }));
        assert_eq!(
            core.task(task(1)).unwrap().applied_close_generation.get(),
            1
        );
        let b = core
            .handle(at(0), ParticipationInput::Tick, &mut port)
            .unwrap();
        assert!(b.effects.contains(&ParticipationEffect::ApplyTaskClose {
            task: task(2),
            generation: Generation::new(2).unwrap(),
            intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                novarocks_execution_types::AbortCause::QueryFailed
            ),
        }));
        let another_abort = core
            .apply_fixture(
                at(0),
                rpc(
                    operation(6),
                    ParticipationCommand::Abort {
                        cause: AbortCause::QueryFailed,
                    },
                ),
                &mut port,
            )
            .unwrap();
        assert!(another_abort.requests.is_empty());
        let b_applied = core
            .handle(
                at(0),
                ParticipationInput::ApplyTaskClose {
                    task: task(2),
                    generation: Generation::new(2).unwrap(),
                    intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                        novarocks_execution_types::AbortCause::QueryFailed,
                    ),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(
            core.task(task(2)).unwrap().applied_close_generation.get(),
            2
        );
        assert!(matches!(
            core.task(task(2)).unwrap().conclusion.accepted,
            Some(TaskConclusion::Terminated(TerminationDetail::Aborted(
                AbortCause::QueryFailed
            )))
        ));
        assert!(b_applied.requests.is_empty());
        assert_eq!(
            core.task(task(1)).unwrap().applied_close_generation.get(),
            1
        );
        // Core consumption, rather than source/capture destruction, is the
        // predecessor required before the close action can apply.
        core.handle(
            at(0),
            ParticipationInput::Summary {
                task: task(1),
                generation: Generation::new(1).unwrap(),
                cut: None,
                summary: preceding,
            },
            &mut port,
        )
        .unwrap();
        assert_eq!(
            core.task(task(1)).unwrap().conclusion.accepted,
            Some(first.clone())
        );
        let a_applied = core
            .handle(
                at(0),
                ParticipationInput::ApplyTaskClose {
                    task: task(1),
                    generation: Generation::new(2).unwrap(),
                    intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                        novarocks_execution_types::AbortCause::QueryFailed,
                    ),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(core.task(task(1)).unwrap().conclusion.accepted, Some(first));
        assert_participation_acknowledgement(
            &a_applied.requests,
            port.request_token(operation(5)),
            OperationOutcome::Accepted,
            ParticipationState::Aborting,
            Some(AbortCause::QueryFailed),
            initial_lease_receipt(),
        );
        assert!(!core.task(task(1)).unwrap().loader_exited);
        assert!(!core.task(task(1)).unwrap().actual_stopped);
        let replay = core
            .handle(at(0), ParticipationInput::ContinueClose, &mut port)
            .unwrap();
        assert!(has_verdict(
            &replay.requests,
            port.request_token(operation(6)),
            OperationOutcome::Idempotent
        ));
        let failure = TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, NonZeroU16::new(1).unwrap()),
            ),
            SafeDetail::truncating("origin failed"),
        );
        let mut later = ProposalSummary::default();
        later.push(Proposal {
            conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(failure.clone())),
            evidence: Some(FailureEvidence::Originating),
            source: Some(SourceId(11)),
            diagnostic: None,
        });
        core.handle(
            at(0),
            ParticipationInput::Summary {
                task: task(1),
                generation: Generation::new(2).unwrap(),
                cut: None,
                summary: later,
            },
            &mut port,
        )
        .unwrap();
        if refine_peer {
            assert_eq!(
                core.task(task(1)).unwrap().conclusion.accepted,
                Some(TaskConclusion::Terminated(TerminationDetail::Failed(
                    failure
                )))
            );
        } else {
            assert!(matches!(
                core.task(task(1)).unwrap().conclusion.accepted,
                Some(TaskConclusion::Terminated(TerminationDetail::Canceled(_)))
            ));
        }
    }
}
#[test]
fn a_preparation_failure_before_its_ordered_close_is_not_preempted_by_participation_abort() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure, TaskFailurePhase,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::SourceId;
    use std::num::NonZeroU16;
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    let fact = FailureFact::new(
        FailureClass::Data,
        FailureReason::new(domain::EXECUTION, NonZeroU16::new(1).unwrap()),
    );
    let projection = |phase| Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(
            TaskFailure::new_in_phase(fact, SafeDetail::truncating("prepare failed"), phase),
        )),
        evidence: None,
        source: Some(SourceId(12)),
        diagnostic: None,
    };
    core.apply_fixture(
        at(0),
        rpc(
            operation(5),
            ParticipationCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
        ),
        &mut port,
    )
    .unwrap();
    core.handle(at(0), ParticipationInput::ContinueClose, &mut port)
        .unwrap();
    core.handle(
        at(0),
        ParticipationInput::PreparationBodyFailure {
            task: task(1),
            preparing: projection(TaskFailurePhase::Preparation),
            executing: projection(TaskFailurePhase::Execution),
        },
        &mut port,
    )
    .unwrap();
    assert_eq!(
        core.task(task(1)).unwrap().applied_close_generation.get(),
        1
    );
    core.handle(
        at(0),
        ParticipationInput::ApplyTaskClose {
            task: task(1),
            generation: Generation::new(2).unwrap(),
            intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                novarocks_execution_types::AbortCause::QueryFailed,
            ),
        },
        &mut port,
    )
    .unwrap();
    assert!(
        matches!(core.task(task(1)).unwrap().conclusion.accepted, Some(TaskConclusion::Terminated(TerminationDetail::Failed(ref failure))) if failure.phase() == TaskFailurePhase::Preparation)
    );
}
#[test]
fn an_applied_close_waits_for_core_consumption_but_not_the_failure_sources_actual_drop() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::{ProposalSummary, SourceId};
    use std::num::NonZeroU16;
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    let mut preceding = ProposalSummary::default();
    preceding.push(Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, NonZeroU16::new(1).unwrap()),
            ),
            SafeDetail::truncating("driver failed"),
        ))),
        evidence: None,
        source: Some(SourceId(17)),
        diagnostic: None,
    });
    core.apply_fixture(
        at(0),
        rpc(
            operation(5),
            ParticipationCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
        ),
        &mut port,
    )
    .unwrap();
    core.handle(at(0), ParticipationInput::ContinueClose, &mut port)
        .unwrap();
    core.handle(
        at(0),
        ParticipationInput::Summary {
            task: task(1),
            generation: Generation::new(1).unwrap(),
            cut: None,
            summary: preceding,
        },
        &mut port,
    )
    .unwrap();
    let closed = core
        .handle(
            at(0),
            ParticipationInput::ApplyTaskClose {
                task: task(1),
                generation: Generation::new(2).unwrap(),
                intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                    novarocks_execution_types::AbortCause::QueryFailed,
                ),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.source,
        Some(SourceId(17))
    );
    assert!(
        !closed
            .effects
            .contains(&ParticipationEffect::DisposeSource {
                task: task(1),
                source: SourceId(17)
            })
    );
    assert_participation_acknowledgement(
        &closed.requests,
        port.request_token(operation(5)),
        OperationOutcome::Accepted,
        ParticipationState::Aborting,
        Some(AbortCause::QueryFailed),
        initial_lease_receipt(),
    );
    assert!(!core.task(task(1)).unwrap().actual_stopped);
    assert!(!core.task(task(1)).unwrap().resources_converged);
}
#[test]
fn expired_repeated_abort_reply_roles_do_not_leave_ghost_waiters_behind_a_slow_task_cut() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    core.handle_request(
        at(0),
        RequestReplyTag {
            author: model_request_author(InputId::new(1).unwrap()),
            token: InputId::new(1).unwrap(),
            operation: operation(4),
            deadline: at(1000),
        },
        ParticipationCommand::Abort {
            cause: AbortCause::QueryFailed,
        },
        &mut port,
    )
    .unwrap();
    core.handle(at(0), ParticipationInput::ContinueClose, &mut port)
        .unwrap();
    for n in 0..71u8 {
        let now = u64::from(n) + 1;
        let op = operation(n + 10);
        let token = InputId::new(u64::from(n) + 2).unwrap();
        let admitted = core
            .handle_request(
                at(now),
                RequestReplyTag {
                    author: model_request_author(token),
                    token,
                    operation: op,
                    deadline: at(now + 1),
                },
                ParticipationCommand::Abort {
                    cause: AbortCause::QueryFailed,
                },
                &mut port,
            )
            .unwrap();
        assert!(
            admitted.requests.is_empty(),
            "live RPC admission owns the waiter; expired predecessors cannot exhaust it"
        );
        assert!(admitted.requests.is_empty());
        let timeout = core
            .handle(at(now + 1), ParticipationInput::Tick, &mut port)
            .unwrap();
        assert_eq!(timeout.requests.len(), 1);
        assert_eq!(timeout.requests[0].request.token, token);
        assert_eq!(
            timeout.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert_eq!(
            core.task(task(1)).unwrap().applied_close_generation.get(),
            1
        );
    }
    let live = core
        .handle_request(
            at(100),
            RequestReplyTag {
                author: model_request_author(InputId::new(100).unwrap()),
                token: InputId::new(100).unwrap(),
                operation: operation(200),
                deadline: at(1000),
            },
            ParticipationCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
            &mut port,
        )
        .unwrap();
    assert!(live.requests.is_empty());
    let applied = core
        .handle(
            at(100),
            ParticipationInput::ApplyTaskClose {
                task: task(1),
                generation: Generation::new(2).unwrap(),
                intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                    novarocks_execution_types::AbortCause::QueryFailed,
                ),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(applied.requests.len(), 1);
    assert_eq!(applied.requests[0].request.operation, operation(4));
    assert_eq!(
        applied.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(!core.task(task(1)).unwrap().actual_stopped);
    let remaining = core
        .handle(at(100), ParticipationInput::ContinueClose, &mut port)
        .unwrap();
    assert_eq!(remaining.requests.len(), 1);
    assert_eq!(remaining.requests[0].request.operation, operation(200));
    assert_eq!(
        remaining.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent)
    );
    assert!(
        core.handle(at(100), ParticipationInput::ContinueClose, &mut port)
            .unwrap()
            .effects
            .is_empty()
    );
}
#[test]
fn expired_creation_reply_positions_do_not_fill_the_waiter_bound_or_cancel_the_loader() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    core.handle_request(
        at(0),
        RequestReplyTag {
            author: model_request_author(InputId::new(1).unwrap()),
            token: InputId::new(1).unwrap(),
            operation: operation(1),
            deadline: at(1),
        },
        ParticipationCommand::Create {
            task: task(1),
            payload: PayloadId(1),
        },
        &mut port,
    )
    .unwrap();
    core.handle(at(1), ParticipationInput::Tick, &mut port)
        .unwrap();
    for n in 0..13u8 {
        let now = u64::from(n) + 1;
        let op = operation(n + 10);
        let admitted = core
            .handle_request(
                at(now),
                RequestReplyTag {
                    author: model_request_author(InputId::new(u64::from(n) + 2).unwrap()),
                    token: InputId::new(u64::from(n) + 2).unwrap(),
                    operation: op,
                    deadline: at(now + 1),
                },
                ParticipationCommand::Create {
                    task: task(1),
                    payload: PayloadId(99),
                },
                &mut port,
            )
            .unwrap();
        assert!(admitted.requests.is_empty());
        core.handle(at(now + 1), ParticipationInput::Tick, &mut port)
            .unwrap();
        assert!(core.task(task(1)).unwrap().waiting_replies.is_empty());
        assert!(!core.task(task(1)).unwrap().loader_exited);
    }
    core.handle_request(
        at(20),
        RequestReplyTag {
            author: model_request_author(InputId::new(100).unwrap()),
            token: InputId::new(100).unwrap(),
            operation: operation(50),
            deadline: at(25),
        },
        ParticipationCommand::Create {
            task: task(1),
            payload: PayloadId(99),
        },
        &mut port,
    )
    .unwrap();
    let loaded = core
        .handle(
            at(20),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(loaded.requests.len(), 1);
    assert_eq!(loaded.requests[0].request.operation, operation(50));
    assert_eq!(
        loaded.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert_eq!(core.task(task(1)).unwrap().payload, PayloadId(1));
    assert!(!core.task(task(1)).unwrap().loader_exited);
    assert_eq!(
        port.calls.len(),
        1,
        "one original loader reaches the original preparation reservation"
    );
}
#[test]
fn expired_establish_routes_do_not_fill_the_request_bound_or_revoke_materialization() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut f = ActiveControlFixture::new(2, 1);
    let first = f
        .control
        .handle(at(1), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert_eq!(first.requests[0].request.token, InputId::new(1).unwrap());
    for n in 0..13u64 {
        let now = n + 1;
        let routed = f
            .control
            .handle_request(
                at(now),
                RequestReplyTag {
                    author: model_request_author(InputId::new(n + 2).unwrap()),
                    token: InputId::new(n + 2).unwrap(),
                    operation: operation(2),
                    deadline: at(now + 1),
                },
                active_establish_input(f.ticket, n + 99),
                &mut f.port,
            )
            .unwrap();
        let original = routed_establish_request(&routed).1.request;
        let timed = f
            .control
            .handle(at(now + 1), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(timed.requests[0].request, original);
        assert_eq!(
            timed.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert!(timed.effects.iter().any(|effect|matches!(effect,ControlEffect::CancelEstablishRoute{request,..} if *request==original)));
        assert_eq!(
            f.control.route(participation()),
            ParticipationState::Establishing
        );
    }
    let route = f
        .control
        .handle_request(
            at(20),
            RequestReplyTag {
                author: model_request_author(InputId::new(100).unwrap()),
                token: InputId::new(100).unwrap(),
                operation: operation(2),
                deadline: at(100),
            },
            active_establish_input(f.ticket, 100),
            &mut f.port,
        )
        .unwrap();
    let materialized = f
        .control
        .handle(
            at(20),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: active_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert!(
        materialized.requests.is_empty(),
        "the expired creator is not a live routed request"
    );
    let reply = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        20,
        20,
        Ok(OperationOutcome::Idempotent),
    );
    assert_eq!(reply.requests[0].request.token, InputId::new(100).unwrap());
    assert_eq!(
        reply.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent)
    );
    assert_eq!(f.control.route(participation()), ParticipationState::Active);
    assert_eq!(f.port.calls.len(), 1);
}
#[test]
fn a_creation_wait_position_survives_until_its_last_real_reply_token_exits() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    for (token, deadline) in [(1, 1), (2, 10)] {
        core.handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(token).unwrap()),
                token: InputId::new(token).unwrap(),
                operation: operation(1),
                deadline: at(deadline),
            },
            ParticipationCommand::Create {
                task: task(1),
                payload: PayloadId(1),
            },
            &mut port,
        )
        .unwrap();
    }
    let expired = core
        .handle(at(1), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(expired.requests[0].request.token, InputId::new(1).unwrap());
    assert!(
        core.task(task(1))
            .unwrap()
            .waiting_replies
            .contains(&InputId::new(2).unwrap())
    );
    let ready = core
        .handle(
            at(2),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(ready.requests.len(), 1);
    assert_eq!(ready.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        ready.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(core.task(task(1)).unwrap().waiting_replies.is_empty());
    assert_eq!(port.calls.len(), 1);
}
fn typed_resource_refusal() -> AdmissionRefusal {
    use novarocks_execution_types::{
        OperationDomainFailure, SafeDetail,
        failure::{
            FailureClass, FailureFact, FailureReason, ResourceDimension, ResourceFacts,
            ResourceScope, domain,
        },
        operation::DomainFailureOutcome,
    };
    let fact = FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(73).unwrap()),
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Task),
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Bytes,
        requested: Some(9),
        required_growth: Some(9),
        limit: Some(10),
        live: None,
        committed: Some(8),
    });
    AdmissionRefusal::Domain(
        DomainFailureOutcome::ResourceExhausted,
        OperationDomainFailure::new(
            fact,
            SafeDetail::truncating("original typed resource refusal"),
        ),
    )
}
#[test]
fn typed_admission_refusal_survives_loader_exit_and_exact_entity_replay() {
    use novarocks_worker_decisions::participation::DomainRefusal;
    let refusal = typed_resource_refusal();
    let AdmissionRefusal::Domain(outcome, failure) = refusal.clone() else {
        unreachable!();
    };
    let expected = DomainRefusal { outcome, failure };
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    core.handle_request(
        at(0),
        RequestReplyTag {
            author: model_request_author(InputId::new(1).unwrap()),
            token: InputId::new(1).unwrap(),
            operation: operation(1),
            deadline: at(100),
        },
        ParticipationCommand::Create {
            task: task(1),
            payload: PayloadId(1),
        },
        &mut port,
    )
    .unwrap();
    port.typed_reject = Some(refusal.clone());
    let rejected = core
        .handle(
            at(1),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert_domain_reply(&rejected.requests, InputId::new(1).unwrap(), &refusal);
    assert_eq!(
        rejected.requests[0].result,
        RequestResult::Outcome(outcome.outcome())
    );
    assert!(!rejected.effects.iter().any(|effect| matches!(
        effect,
        ParticipationEffect::EnqueuePreparation { .. }
            | ParticipationEffect::RetireTask { .. }
            | ParticipationEffect::PublishTask { .. }
            | ParticipationEffect::PublishTaskConvergence { .. }
    )));
    assert!(!core.task(task(1)).unwrap().loader_exited);
    assert!(
        core.task(task(1))
            .unwrap()
            .preparation_reservation
            .is_none()
    );
    assert_eq!(core.task(task(1)).unwrap().creation_refusal, Some(refusal));
    assert!(core.status(task(1)).is_none());
    let exited = core
        .handle(
            at(2),
            ParticipationInput::Physical {
                task: task(1),
                fact: PhysicalFact::LoaderExited,
            },
            &mut port,
        )
        .unwrap();
    assert!(exited.effects.iter().any(|effect| matches!(
        effect,
        ParticipationEffect::RetireTask {
            preparation: None,
            ..
        }
    )));
    assert_eq!(
        core.task(task(1)).unwrap().phase,
        novarocks_worker_decisions::task::CreationPhase::Retained
    );
    port.typed_reject = None;
    for (token, op, deadline) in [(2, 2, 100), (3, 3, 1)] {
        let replay = core
            .handle_request(
                at(3),
                RequestReplyTag {
                    author: model_request_author(InputId::new(token).unwrap()),
                    token: InputId::new(token).unwrap(),
                    operation: operation(op),
                    deadline: at(deadline),
                },
                ParticipationCommand::Create {
                    task: task(1),
                    payload: PayloadId(99),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(replay.requests.len(), 1);
        assert_eq!(
            replay.requests[0].request.token,
            InputId::new(token).unwrap()
        );
        assert_eq!(replay.requests[0].request.operation, operation(op));
        assert_eq!(replay.requests[0].task, Some(task(1)));
        assert!(matches!(replay.requests[0].body.as_ref(),
            novarocks_worker_decisions::participation::ParticipationReplyBody::Domain(actual) if actual == &expected));
        if deadline <= 3 {
            assert!(
                replay.effects.is_empty(),
                "an expired unadmitted request publishes no host effect"
            );
        }
        assert_eq!(
            replay.requests[0].result,
            RequestResult::Outcome(outcome.outcome())
        );
    }
    assert_eq!(
        port.calls.len(),
        1,
        "a retained refusal never starts preparation or re-reserves capacity on replay"
    );
}
#[test]
fn typed_loader_failure_preserves_its_domain_body() {
    let refusal = typed_resource_refusal();
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    let loaded = core
        .handle(
            at(0),
            ParticipationInput::Loaded {
                task: task(1),
                result: Err(refusal.clone()),
            },
            &mut port,
        )
        .unwrap();
    assert_domain_reply(&loaded.requests, port.request_token(operation(1)), &refusal);
    assert_eq!(core.task(task(1)).unwrap().creation_refusal, Some(refusal));
    assert!(
        port.calls.is_empty(),
        "loader failure never attempts a preparation reservation"
    );
}
#[test]
fn every_control_reply_carries_its_original_body_when_a_later_decision_reuses_the_operation() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
    let mut control = control();
    let mut port = Port::default();
    let request = AcquireParticipationAdmissionTicket::new(
        operation(1),
        participation(),
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        control.admission().capability(),
    );
    let first = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(1).unwrap()),
                token: InputId::new(1).unwrap(),
                operation: operation(1),
                deadline: at(100),
            },
            ControlInput::Acquire {
                request,
                ticket: AdmissionTicketId::try_from_bytes([4; 16]).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    let receipt = first
        .effects
        .iter()
        .find_map(|effect| match effect {
            ControlEffect::AdmissionReply {
                result: Ok(receipt),
                ..
            } => Some(*receipt),
            _ => None,
        })
        .unwrap();
    // Keep the earlier output unconsumed while the Core decides a conflicting
    // later input. Neither host order nor a new operation cache is an oracle.
    let conflicting = AcquireParticipationAdmissionTicket::new(
        operation(1),
        participation(),
        LeaseValidFor::new(Duration::from_secs(4)).unwrap(),
        request.admission_epoch_capability(),
    );
    let next = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(2).unwrap()),
                token: InputId::new(2).unwrap(),
                operation: operation(1),
                deadline: at(100),
            },
            ControlInput::Acquire {
                request: conflicting,
                ticket: AdmissionTicketId::try_from_bytes([5; 16]).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(
        first.requests[0].body,
        ControlReplyBody::Admission(Ok(receipt))
    );
    assert_eq!(
        next.requests[0].body,
        ControlReplyBody::Admission(Err(OperationOutcome::DomainConflict))
    );
    assert!(first.requests[0].body.matches(first.requests[0].result));
    assert!(next.requests[0].body.matches(next.requests[0].result));
    assert!(port.calls.is_empty());
}
#[test]
fn a_single_task_byte_refusal_keeps_precedence_over_a_full_preparation_position() {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    create(&mut core, &mut port, 2);
    let mut oversized = cost();
    oversized.input_retained_bytes = 101;
    let rejected = core
        .handle(
            at(0),
            ParticipationInput::Loaded {
                task: task(2),
                result: Ok(oversized),
            },
            &mut port,
        )
        .unwrap();
    assert!(has_verdict(
        &rejected.requests,
        port.request_token(operation(2)),
        OperationOutcome::ResourceExhausted
    ));
    create(&mut core, &mut port, 3);
    let full = loaded(&mut core, &mut port, 3);
    assert!(full.requests().any(
        |reply| reply.request.token == port.request_token(operation(3))
            && reply.result == RequestResult::Outcome(OperationOutcome::PreparationBusy)
            && reply.body.matches(reply.result)
    ));
}
#[test]
fn typed_participation_materialization_capacity_refusal_keeps_its_failure_projection() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let refusal = typed_resource_refusal();
    let mut control = control();
    let mut port = Port::default();
    let ticket = grant(&mut control, &mut port);
    port.typed_reject = Some(refusal.clone());
    let step = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(1).unwrap()),
                token: InputId::new(1).unwrap(),
                operation: operation(2),
                deadline: at(100),
            },
            ControlInput::Establish {
                request: operation(2),
                participation: participation(),
                ticket,
                payload: PayloadId(1),
                semantics: semantics(),
                generation: Generation::new(1).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    assert!(
        matches!(&step.effects[0], ControlEffect::DomainFailureReply { refusal: value, .. } if value.outcome.outcome() == refusal.outcome() && Some(&value.failure) == match &refusal { AdmissionRefusal::Domain(_, failure) => Some(failure), _ => None })
    );
    assert_eq!(
        step.requests[0].result,
        RequestResult::Outcome(refusal.outcome())
    );
    assert!(!step.effects.iter().any(|effect| matches!(
        effect,
        ControlEffect::Materialize { .. } | ControlEffect::RetireReservation(_)
    )));
    assert_eq!(control.route(participation()), ParticipationState::Absent);
}
#[test]
fn aggregate_preparation_capacity_refusal_remains_preparation_busy() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    port.reject = Some(OperationOutcome::PreparationBusy);
    let step = core
        .handle(
            at(0),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert!(has_verdict(
        &step.requests,
        port.request_token(operation(1)),
        OperationOutcome::PreparationBusy
    ));
    assert!(
        !step
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::EnqueuePreparation { .. }))
    );
    assert!(!core.task(task(1)).unwrap().loader_exited);
    assert_eq!(port.calls.len(), 1);
}
#[test]
fn independent_creation_reply_tokens_follow_runtime_consumption_order_not_numeric_order() {
    use novarocks_worker_decisions::participation::CoreError;
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    // The earlier issued role 10 belongs to another source. Runtime fairness
    // may consume role 20 first; neither token has been retired or reused.
    for (token, op, number) in [(20, 1, 1), (10, 2, 2)] {
        let step = core
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(token).unwrap()),
                    token: InputId::new(token).unwrap(),
                    operation: operation(op),
                    deadline: at(100),
                },
                ParticipationCommand::Create {
                    task: task(number),
                    payload: PayloadId(u64::from(number)),
                },
                &mut port,
            )
            .unwrap();
        assert!(step.requests.is_empty());
    }
    let duplicate = core
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(20).unwrap()),
                token: InputId::new(20).unwrap(),
                operation: operation(3),
                deadline: at(100),
            },
            ParticipationCommand::Create {
                task: task(3),
                payload: PayloadId(3),
            },
            &mut port,
        )
        .unwrap_err();
    assert_eq!(duplicate, CoreError::WrongIdentity);
    let independent = core
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(30).unwrap()),
                token: InputId::new(30).unwrap(),
                operation: operation(4),
                deadline: at(100),
            },
            ParticipationCommand::Create {
                task: task(3),
                payload: PayloadId(3),
            },
            &mut port,
        )
        .unwrap();
    assert!(independent.requests.is_empty());
    assert!(core.task(task(3)).is_some());
    assert!(port.calls.is_empty());
    let mut replies = Vec::new();
    for number in [1, 2, 3] {
        replies.extend(
            core.handle(
                at(0),
                ParticipationInput::Loaded {
                    task: task(number),
                    result: Ok(cost()),
                },
                &mut port,
            )
            .unwrap()
            .requests,
        );
    }
    assert_eq!(replies.len(), 3);
    assert_eq!(replies[0].request.token, InputId::new(20).unwrap());
    assert_eq!(replies[1].request.token, InputId::new(10).unwrap());
    assert_eq!(replies[2].request.token, InputId::new(30).unwrap());
    assert_eq!(replies[2].request.operation, operation(4));
    assert_eq!(
        replies[2].result,
        RequestResult::Outcome(OperationOutcome::PreparationBusy),
        "the independent third loader reaches the original two-position preparation limit"
    );
    assert!(
        replies
            .iter()
            .take(2)
            .all(|reply| reply.result == RequestResult::Outcome(OperationOutcome::Accepted))
    );
    assert!(
        core.handle(at(0), ParticipationInput::Tick, &mut port)
            .unwrap()
            .requests
            .is_empty()
    );
}
#[test]
fn independent_establish_reply_tokens_accept_numeric_reordering_and_reject_live_duplicates() {
    use novarocks_worker_decisions::{control::ControlInput, participation::CoreError};
    let mut control = control();
    let mut port = Port::default();
    let second = ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(7201, 7202), AttemptId::new(1).unwrap()).unwrap(),
        participation().coordinator_process_id(),
        participation().worker_process_id(),
    );
    let ticket_a = AdmissionTicketId::try_from_bytes([4; 16]).unwrap();
    let ticket_b = AdmissionTicketId::try_from_bytes([5; 16]).unwrap();
    for (token, op, identity, ticket) in
        [(1, 1, participation(), ticket_a), (2, 2, second, ticket_b)]
    {
        let request = AcquireParticipationAdmissionTicket::new(
            operation(op),
            identity,
            LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
            control.admission().capability(),
        );
        control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(token).unwrap()),
                    token: InputId::new(token).unwrap(),
                    operation: operation(op),
                    deadline: at(100),
                },
                ControlInput::Acquire { request, ticket },
                &mut port,
            )
            .unwrap();
    }
    let establish = |op, identity, ticket, payload| ControlInput::Establish {
        request: operation(op),
        participation: identity,
        ticket,
        payload: PayloadId(payload),
        semantics: semantics(),
        generation: Generation::new(1).unwrap(),
    };
    let mut materializations = Vec::new();
    for (token, op, identity, ticket, payload) in [
        (20, 3, participation(), ticket_a, 1),
        (10, 4, second, ticket_b, 2),
    ] {
        let step = control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(token).unwrap()),
                    token: InputId::new(token).unwrap(),
                    operation: operation(op),
                    deadline: at(100),
                },
                establish(op, identity, ticket, payload),
                &mut port,
            )
            .unwrap();
        assert!(step.requests.is_empty());
        materializations.push(active_decision_from_original_materialization(&step));
    }
    let duplicate = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(20).unwrap()),
                token: InputId::new(20).unwrap(),
                operation: operation(5),
                deadline: at(100),
            },
            establish(5, second, ticket_b, 2),
            &mut port,
        )
        .unwrap_err();
    assert_eq!(duplicate, CoreError::WrongIdentity);
    let mismatch = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(30).unwrap()),
                token: InputId::new(30).unwrap(),
                operation: operation(6),
                deadline: at(100),
            },
            establish(7, second, ticket_b, 2),
            &mut port,
        )
        .unwrap_err();
    assert_eq!(mismatch, CoreError::WrongIdentity);
    assert_eq!(
        port.calls.len(),
        2,
        "two distinct actual participation materialization roles were admitted"
    );
    let mut replies = Vec::new();
    for (identity, decision) in materializations {
        replies.extend(
            control
                .handle(
                    at(0),
                    ControlInput::EstablishmentDecided {
                        participation: identity,
                        decision,
                    },
                    &mut port,
                )
                .unwrap()
                .requests,
        );
    }
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0].request.token, InputId::new(20).unwrap());
    assert_eq!(replies[1].request.token, InputId::new(10).unwrap());
    assert!(
        replies
            .iter()
            .all(|reply| reply.result == RequestResult::Outcome(OperationOutcome::Accepted))
    );
    assert!(
        control
            .handle(at(0), ControlInput::Tick, &mut port)
            .unwrap()
            .requests
            .is_empty()
    );
}

#[test]
fn actual_execution_retirement_releases_bootstrap_work_and_keeps_ticket_metadata_neutral() {
    use novarocks_control_runtime_core::identity::ActorId;
    use novarocks_worker_decisions::control::{
        ControlConfig, ControlCore, ControlEffect, ControlInput,
    };
    use novarocks_worker_decisions::retention::ParticipationRetirementIdentity;
    // These are explicit pure caller facts, never runtime failure authority.
    for retirement in [
        ParticipationRetirementIdentity::Protocol {
            close_epoch: Generation::new(2).unwrap(),
        },
        ParticipationRetirementIdentity::OwnerFailure {
            actor: ActorId::new(77).unwrap(),
            initial_epoch: Generation::new(1).unwrap(),
            failed_epoch: Generation::new(2).unwrap(),
        },
    ] {
        let mut control = ControlCore::new(
            participation().worker_process_id(),
            ControlConfig {
                max_pending_requests: 16,
                step_budget: ControlCore::MAX_STEP_WORK,
            },
            AdmissionTicketConfig::new(Duration::from_secs(10), Duration::from_secs(120)).unwrap(),
            [1; 8],
            at(0),
        )
        .unwrap();
        let mut port = Port {
            typed_reject: Some(typed_resource_refusal()),
            ..Port::default()
        };
        let ticket = grant(&mut control, &mut port);
        assert!(port.calls.is_empty());
        port.typed_reject = None;
        control
            .handle(
                at(0),
                ControlInput::Establish {
                    request: operation(2),
                    participation: participation(),
                    ticket,
                    payload: PayloadId(1),
                    semantics: semantics(),
                    generation: Generation::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        control
            .handle(
                at(1),
                ControlInput::EstablishmentDecided {
                    participation: participation(),
                    decision: active_establishment_decision(),
                },
                &mut port,
            )
            .unwrap();
        let revoked = control
            .handle(
                at(1),
                ControlInput::RevokeTicket {
                    participation: participation(),
                },
                &mut port,
            )
            .unwrap();
        assert!(
            revoked.effects.is_empty(),
            "closing external admission cannot release a live redeemed participation"
        );
        assert_eq!(
            control.admission().observe(ticket, participation(), at(1)),
            AdmissionTicketObservation::Redeemed
        );
        assert_eq!(
            control
                .handle(
                    at(1),
                    ControlInput::ExecutionRetired {
                        participation: participation(),
                        retirement: ParticipationRetirementIdentity::OwnerFailure {
                            actor: ActorId::new(77).unwrap(),
                            initial_epoch: Generation::new(2).unwrap(),
                            failed_epoch: Generation::new(2).unwrap(),
                        },
                    },
                    &mut port,
                )
                .unwrap_err(),
            novarocks_worker_decisions::participation::CoreError::IllegalFact,
            "a neutral failure identity must advance its actual initial epoch"
        );
        let retained = control
            .handle(
                at(1),
                ControlInput::ExecutionRetired {
                    participation: participation(),
                    retirement,
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(retained.effects.iter().filter(|effect| matches!(effect,
        ControlEffect::RetireReservation(original) if *original == ReservationId::new(1).unwrap()
    )).count(), 1, "the real execution receipt retires the original bootstrap Work exactly once");
        assert_eq!(
            control.admission().observe(ticket, participation(), at(1)),
            AdmissionTicketObservation::Closed
        );
        let conflicting = match retirement {
            ParticipationRetirementIdentity::Protocol { .. } => {
                ParticipationRetirementIdentity::OwnerFailure {
                    actor: ActorId::new(77).unwrap(),
                    initial_epoch: Generation::new(1).unwrap(),
                    failed_epoch: Generation::new(2).unwrap(),
                }
            }
            ParticipationRetirementIdentity::OwnerFailure { .. } => {
                ParticipationRetirementIdentity::Protocol {
                    close_epoch: Generation::new(2).unwrap(),
                }
            }
        };
        assert_eq!(
            control
                .handle(
                    at(1),
                    ControlInput::ExecutionRetired {
                        participation: participation(),
                        retirement: conflicting,
                    },
                    &mut port,
                )
                .unwrap_err(),
            novarocks_worker_decisions::participation::CoreError::IllegalFact,
            "retirement provenance cannot change after its first original fact"
        );
        let replay = control
            .handle(
                at(1),
                ControlInput::ExecutionRetired {
                    participation: participation(),
                    retirement,
                },
                &mut port,
            )
            .unwrap();
        assert!(
            replay.effects.is_empty(),
            "the original physical receipt neither double-releases nor extends retention"
        );
        let c = participation();
        let next = ParticipationRef::new(
            QueryExecutionId::new(QueryId::new(7203, 7204), AttemptId::new(1).unwrap()).unwrap(),
            c.coordinator_process_id(),
            c.worker_process_id(),
        );
        let next_ticket = AdmissionTicketId::try_from_bytes([5; 16]).unwrap();
        let request = AcquireParticipationAdmissionTicket::new(
            operation(3),
            next,
            LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
            control.admission().capability(),
        );
        let acquired = control
            .handle(
                at(1),
                ControlInput::Acquire {
                    request,
                    ticket: next_ticket,
                },
                &mut port,
            )
            .unwrap();
        assert!(acquired.effects.iter().any(|effect| matches!(effect,
        ControlEffect::AdmissionReply { result: Ok(receipt), .. } if receipt.ticket_id() == next_ticket)));
        let revoked = control
            .handle(
                at(1),
                ControlInput::RevokeTicket {
                    participation: next,
                },
                &mut port,
            )
            .unwrap();
        assert!(revoked.effects.is_empty());
        assert_eq!(
            control.admission().observe(next_ticket, next, at(1)),
            AdmissionTicketObservation::Closed
        );
        let expiry = control
            .handle(
                at(121),
                ControlInput::ParticipationExpired {
                    participation: c,
                    retirement,
                },
                &mut port,
            )
            .unwrap();
        assert!(
            expiry
                .effects
                .contains(&ControlEffect::RemoveHost { participation: c })
        );
        let removed = control
            .handle(
                at(121),
                ControlInput::HostRemoved { participation: c },
                &mut port,
            )
            .unwrap();
        assert_eq!(
            removed.effects,
            vec![ControlEffect::Route {
                participation: c,
                state: ParticipationState::Gone,
                generation: Generation::new(1).unwrap(),
            },]
        );
        assert_eq!(control.route(c), ParticipationState::Absent);
    }
}

#[test]
fn succeeded_proposal_requires_actual_stop_and_complete_output_before_handoff() {
    use novarocks_worker_decisions::participation::CoreError;
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    for complete_output in [false, true] {
        core.handle(
            at(0),
            ParticipationInput::OutputFacts {
                task: task(1),
                facts: TaskOutputFacts::new(complete_output),
            },
            &mut port,
        )
        .unwrap();
        assert_eq!(
            core.handle(
                at(0),
                ParticipationInput::Proposal {
                    task: task(1),
                    proposal: proposal(TaskConclusion::Succeeded),
                },
                &mut port
            )
            .unwrap_err(),
            CoreError::IllegalFact
        );
        assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
        assert!(!core.task(task(1)).unwrap().actual_stopped);
    }
    let stopped = core
        .handle(
            at(0),
            ParticipationInput::Physical {
                task: task(1),
                fact: PhysicalFact::ActualStopped,
            },
            &mut port,
        )
        .unwrap();
    assert!(stopped.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    let accepted = core
        .handle(
            at(0),
            ParticipationInput::Proposal {
                task: task(1),
                proposal: proposal(TaskConclusion::Succeeded),
            },
            &mut port,
        )
        .unwrap();
    assert!(accepted.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    core.handle(
        at(0),
        ParticipationInput::Adjudicate { task: task(1) },
        &mut port,
    )
    .unwrap();
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.accepted,
        Some(TaskConclusion::Succeeded)
    );
}

fn completion_fixture() -> (ParticipationCore, Port) {
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    for input in [
        ParticipationInput::Installed { task: task(1) },
        ParticipationInput::Running { task: task(1) },
    ] {
        completion_step(&mut core, &mut port, input);
    }
    (core, port)
}
fn completion_step(
    core: &mut ParticipationCore,
    port: &mut Port,
    input: impl Into<FixtureInput>,
) -> novarocks_worker_decisions::participation::ParticipationStep {
    let input = input.into();
    let label = format!("{input:?}");
    let step = core.apply_fixture(at(0), input, port).unwrap();
    assert!(
        step.charged_work() <= ParticipationCore::MAX_BODY_WORK,
        "{label}: actual charged work {} exceeds {}: {:?}",
        step.charged_work(),
        ParticipationCore::MAX_STEP_WORK,
        step.effects
    );
    step
}
fn completion_failure(source: u64) -> Proposal {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure,
        failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::SourceId;
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(51).unwrap()),
            ),
            SafeDetail::truncating("original completion failure"),
        ))),
        evidence: Some(FailureEvidence::Originating),
        source: Some(SourceId(source)),
        diagnostic: None,
    }
}

#[test]
fn completion_intent_waits_for_the_original_action_and_fact_exit_without_waiting_for_preparation() {
    let (mut core, mut port) = completion_fixture();
    let admitted = port.calls.len();
    let intent = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    assert!(intent.effects.is_empty());
    let record = core.task(task(1)).unwrap();
    assert!(record.completion_success_pending);
    assert!(record.conclusion.accepted.is_none());
    assert!(!record.actual_stopped);
    assert!(!record.resources_converged);
    assert!(!record.preparation_body_exited);
    assert!(!record.preparation_exited);
    let exited = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Finished);
    assert_eq!(record.conclusion.accepted, Some(TaskConclusion::Succeeded));
    assert!(record.actual_stopped && record.resources_converged);
    assert!(!record.completion_success_pending);
    assert!(!record.preparation_exited);
    assert!(!record.output_released && !record.root_idle);
    assert!(
        !exited
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::RetireTask { .. }))
    );
    let published = record.published.clone();
    assert!(
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default()
            }
        )
        .effects
        .is_empty()
    );
    assert_eq!(core.task(task(1)).unwrap().published, published);
    assert_eq!(
        port.calls.len(),
        admitted,
        "completion uses originally admitted responsibility"
    );
}

#[test]
fn completion_exit_can_precede_success_intent_and_later_output_facts_close_it() {
    use novarocks_worker_decisions::participation::CoreError;
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
    assert_eq!(
        core.handle(
            at(0),
            ParticipationInput::Proposal {
                task: task(1),
                proposal: proposal(TaskConclusion::Succeeded),
            },
            &mut port
        )
        .unwrap_err(),
        CoreError::IllegalFact,
        "actual stop still does not grant missing output responsibility",
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    assert!(core.task(task(1)).unwrap().completion_success_pending);
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Running);
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::OutputFacts {
            task: task(1),
            facts: TaskOutputFacts::new(true),
        },
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Finished);
    assert!(!core.task(task(1)).unwrap().preparation_exited);
}

#[test]
fn a_true_actual_stop_fact_closes_the_intent_without_inventing_resource_convergence() {
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::ActualStopped,
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Finished);
    assert!(record.actual_stopped);
    assert!(!record.resources_converged);
}

#[test]
fn the_last_original_publication_hold_retries_success_without_waiting_for_whole_preparation() {
    use novarocks_worker_decisions::participation::PreparationExitOwner;
    let (mut core, mut port) = completion_fixture();
    for preparation_exit_owner in [
        PreparationExitOwner::Admission,
        PreparationExitOwner::Preparation,
    ] {
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::PreparationExitHold {
                task: task(1),
                preparation_exit_owner,
                held: true,
            },
        );
    }
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::PreparationBodyExited,
        },
    );
    assert!(core.task(task(1)).unwrap().runtime_actual_stopped_received);
    assert!(!core.task(task(1)).unwrap().actual_stopped);
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::PreparationExitHold {
            task: task(1),
            preparation_exit_owner: PreparationExitOwner::Admission,
            held: false,
        },
    );
    assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::PreparationExitHold {
            task: task(1),
            preparation_exit_owner: PreparationExitOwner::Preparation,
            held: false,
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Finished);
    assert!(record.actual_stopped && record.resources_converged);
    assert!(!record.preparation_exited);
}

#[test]
fn successful_root_production_waits_for_output_and_drain_reply_follows_the_terminal_publication() {
    use novarocks_worker_decisions::participation::RootDrainVerdict;
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Flushing { task: task(1) },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Flushing);
    assert!(core.task(task(1)).unwrap().completion_success_pending);
    // The channel fact keeps the same original correlation even after the
    // data wait deadline. It does not re-enter business RPC admission.
    port.next_participation_input += 1;
    let token = InputId::new(1_000_000 + port.next_participation_input).unwrap();
    port.participation_tokens.insert(operation(10), token);
    let drained = core
        .handle_root_end_acknowledged(
            at(0),
            RequestReplyTag {
                author: model_request_author(token),
                token,
                operation: operation(10),
                deadline: at(0),
            },
            task(1),
            &mut port,
        )
        .unwrap();
    assert!(drained.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Finished);
    let terminal_version = drained
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::PublishTask {
                state: TaskState::Finished,
                snapshot,
                version,
                ..
            } if snapshot.output().responsibility_complete() => Some(*version),
            _ => None,
        })
        .expect("the original terminal publication is still a real ordered effect");
    assert_eq!(terminal_version, record.version);
    let reply = drained
        .requests
        .iter()
        .find(|reply| reply.request.token == port.request_token(operation(10)))
        .expect("the original drain request settled in this atomic step");
    assert_eq!(reply.task, Some(task(1)));
    assert_eq!(
        reply.result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(
        matches!(reply.body.as_ref(), ParticipationReplyBody::RootDrain(RootDrainVerdict::Published(version)) if *version == terminal_version)
    );
    assert!(record.output.responsibility_complete());
    assert!(
        !record.output_released,
        "consumer ACK is separate from output ownership release"
    );
}

#[test]
fn a_cancellation_between_success_intent_and_exit_keeps_its_conclusion_and_independent_output() {
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(10),
            ParticipationCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
        ),
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Canceling);
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Canceled);
    assert!(record.output.responsibility_complete());
    assert!(!record.completion_success_pending);
}

#[test]
fn a_stopped_root_success_intent_is_completed_as_the_later_cancellation_without_drain() {
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Running);
    completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(10),
            ParticipationCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
        ),
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Canceled);
    assert!(!record.output.responsibility_complete());
    assert!(!record.completion_success_pending);
}

#[test]
fn a_cancel_seal_wait_replays_only_after_resume_and_keeps_the_original_terminal_status() {
    use novarocks_worker_decisions::participation::TaskReadCommand;
    let (mut core, mut port) = completion_fixture();
    let command = TaskReadCommand::Cancel {
        reason: CancelReason::UpstreamNoLongerNeeded,
    };
    assert!(matches!(
        command.into_command(task(1)),
        ParticipationCommand::Cancel { task: identity, reason: CancelReason::UpstreamNoLongerNeeded }
            if identity == task(1)
    ));
    let token = InputId::new(9_000_020).unwrap();
    let original = RequestReplyTag {
        author: model_request_author(token),
        token,
        operation: operation(197),
        deadline: at(2),
    };
    let admissions = port.calls.len();
    let running = core.status(task(1)).unwrap().clone();
    let waiting = core
        .handle_request(
            at(0),
            original,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command,
            },
            &mut port,
        )
        .unwrap();
    assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
    assert_eq!(core.status(task(1)).unwrap(), &running);
    assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
    assert_eq!(port.calls.len(), admissions);
    let wrong = core
        .handle(
            at(0),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(2),
            },
            &mut port,
        )
        .unwrap();
    assert!(wrong.requests.is_empty() && wrong.effects.is_empty());
    assert_eq!(core.status(task(1)).unwrap(), &running);

    // Independent original completion wins while Cancel still awaits its seal.
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    let terminal = core.status(task(1)).unwrap().clone();
    assert_eq!(terminal.state(), TaskState::Finished);
    let resumed = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(resumed.requests.len(), 1);
    assert_eq!(resumed.requests[0].request, original);
    assert!(matches!(
        resumed.requests[0].body.as_ref(),
        ParticipationReplyBody::Task { outcome: OperationOutcome::Accepted, status }
            if status.as_ref() == &terminal
    ));
    assert!(resumed.effects.is_empty());
    assert_eq!(core.status(task(1)).unwrap(), &terminal);
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.accepted,
        Some(TaskConclusion::Succeeded)
    );
    assert_eq!(port.calls.len(), admissions);
    let repeated = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(repeated.requests.is_empty() && repeated.effects.is_empty());

    let expiring_token = InputId::new(9_000_021).unwrap();
    let expiring = RequestReplyTag {
        author: model_request_author(expiring_token),
        token: expiring_token,
        operation: operation(198),
        deadline: at(2),
    };
    let waiting = core
        .handle_request(
            at(1),
            expiring,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command,
            },
            &mut port,
        )
        .unwrap();
    assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
    let expired = core
        .handle(at(2), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(expired.requests.len(), 1);
    assert_eq!(expired.requests[0].request, expiring);
    assert_eq!(
        expired.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    let late = core
        .handle(
            at(3),
            ParticipationInput::ResumeTaskRead {
                request: expiring_token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(late.requests.is_empty() && late.effects.is_empty());
    assert_eq!(core.status(task(1)).unwrap(), &terminal);
    assert_eq!(port.calls.len(), admissions);
}

#[test]
fn a_read_seal_wait_keeps_its_original_deadline_and_late_resume_cannot_revive_it() {
    use novarocks_worker_decisions::participation::TaskReadCommand;
    let (mut core, mut port) = completion_fixture();
    let token = InputId::new(9_000_001).unwrap();
    let original = RequestReplyTag {
        author: model_request_author(token),
        token,
        operation: operation(190),
        deadline: at(2),
    };
    let waiting = core
        .handle_request(
            at(0),
            original,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command: TaskReadCommand::DynamicFilters { acknowledged: None },
            },
            &mut port,
        )
        .unwrap();
    assert!(waiting.requests.is_empty());
    assert!(
        waiting.effects.is_empty(),
        "Await never selects a business read or causal cut"
    );
    let wrong = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(2),
            },
            &mut port,
        )
        .unwrap();
    assert!(wrong.requests.is_empty() && wrong.effects.is_empty());
    let resumed = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(resumed.requests.len(), 1);
    assert_eq!(resumed.requests[0].request, original);
    assert_eq!(
        resumed.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent),
        "resume reads the original frozen DynamicFilters command"
    );
    let repeated = core
        .handle(
            at(1),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(repeated.requests.is_empty() && repeated.effects.is_empty());

    let token = InputId::new(9_000_002).unwrap();
    let expiring = RequestReplyTag {
        author: model_request_author(token),
        token,
        operation: operation(191),
        deadline: at(2),
    };
    let waiting = core
        .handle_request(
            at(1),
            expiring,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(1),
                command: TaskReadCommand::FinalInfo {
                    stop_version: novarocks_execution_types::TaskConvergenceVersion::FIRST,
                },
            },
            &mut port,
        )
        .unwrap();
    assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
    let expired = core
        .handle(at(2), ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(expired.requests.len(), 1);
    assert_eq!(expired.requests[0].request, expiring);
    assert_eq!(
        expired.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    let late = core
        .handle(
            at(3),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(
        late.requests.is_empty() && late.effects.is_empty(),
        "a later seal cannot revive the expired R or select its read"
    );

    let token = InputId::new(9_000_003).unwrap();
    let completed = RequestReplyTag {
        author: model_request_author(token),
        token,
        operation: operation(192),
        deadline: at(5),
    };
    core.handle_request(
        at(3),
        completed,
        ParticipationCommand::AwaitTaskReadSeal {
            task: task(1),
            command: TaskReadCommand::FinalInfo {
                stop_version: novarocks_execution_types::TaskConvergenceVersion::FIRST,
            },
        },
        &mut port,
    )
    .unwrap();
    let closed = core
        .handle(
            at(3),
            ParticipationInput::RequestCompleted {
                operation: token,
                outcome: OperationOutcome::ParticipationTerminalReceipt,
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(closed.requests.len(), 1);
    assert_eq!(closed.requests[0].request, completed);
    let late = core
        .handle(
            at(3),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(1),
            },
            &mut port,
        )
        .unwrap();
    assert!(late.requests.is_empty() && late.effects.is_empty());
    let token = InputId::new(9_000_004).unwrap();
    let unknown = RequestReplyTag {
        author: model_request_author(token),
        token,
        operation: operation(195),
        deadline: at(5),
    };
    let refused = core
        .handle_request(
            at(3),
            unknown,
            ParticipationCommand::AwaitTaskReadSeal {
                task: task(2),
                command: TaskReadCommand::FinalInfo {
                    stop_version: novarocks_execution_types::TaskConvergenceVersion::FIRST,
                },
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(refused.requests.len(), 1);
    assert_eq!(refused.requests[0].request, unknown);
    assert_eq!(
        refused.requests[0].result,
        RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest),
        "an unknown Task cannot establish a deferred business read"
    );
    let late = core
        .handle(
            at(3),
            ParticipationInput::ResumeTaskRead {
                request: token,
                task: task(2),
            },
            &mut port,
        )
        .unwrap();
    assert!(late.requests.is_empty() && late.effects.is_empty());
}

#[test]
fn a_peer_placeholder_refines_to_the_original_failure_before_completion_exit_and_cannot_refine_after_sealing()
 {
    use novarocks_worker_decisions::proposal_summary::{ProposalSummary, SourceId};
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Aborted(
                AbortCause::PeerTaskFailed,
            ))),
        },
    );
    let stopping = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Adjudicate { task: task(1) },
    );
    assert_eq!(
        stopping
            .effects
            .iter()
            .filter(|effect| matches!(effect, ParticipationEffect::StopTask { .. }))
            .count(),
        1
    );
    let first = completion_failure(17);
    let expected = first.conclusion.clone();
    let mut summary = ProposalSummary::default();
    summary.push(first);
    let refined = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Summary {
            task: task(1),
            generation: Generation::new(1).unwrap(),
            cut: None,
            summary,
        },
    );
    assert!(
        !refined
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::StopTask { .. })),
        "the original stop call remains once-only while its conclusion refines"
    );
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.source,
        Some(SourceId(17))
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Failing);
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Failed);
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.accepted,
        Some(expected.clone())
    );
    let mut late = ProposalSummary::default();
    late.push(completion_failure(18));
    let discarded = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Summary {
            task: task(1),
            generation: Generation::new(1).unwrap(),
            cut: None,
            summary: late,
        },
    );
    assert!(
        discarded
            .effects
            .contains(&ParticipationEffect::DisposeSource {
                task: task(1),
                source: SourceId(18)
            })
    );
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.source,
        Some(SourceId(17))
    );
    assert_eq!(
        core.task(task(1)).unwrap().conclusion.accepted,
        Some(expected)
    );
}

#[test]
fn both_predecessor_summaries_are_adjudicated_before_a_pending_completion_can_seal_the_result() {
    use novarocks_worker_decisions::proposal_summary::{ProposalSummary, SourceId};
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Aborted(
                AbortCause::PeerTaskFailed,
            ))),
        },
    );
    let mut summary = ProposalSummary::default();
    summary.push(completion_failure(19));
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Summary {
            task: task(1),
            generation: Generation::new(1).unwrap(),
            cut: None,
            summary,
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Failed);
    assert_eq!(record.conclusion.source, Some(SourceId(19)));
    assert_eq!(record.conclusion.generation, 2);
}

#[test]
fn finishing_a_prior_termination_clears_the_waiting_intent_and_late_success_never_reopens_it() {
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(10),
            ParticipationCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
        ),
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Finish { task: task(1) },
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Canceled);
    assert!(!core.task(task(1)).unwrap().actual_stopped);
    assert!(!core.task(task(1)).unwrap().completion_success_pending);
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    assert_eq!(core.task(task(1)).unwrap().state, TaskState::Canceled);
}

#[test]
fn completion_intent_rejects_unowned_uninstalled_or_incomplete_positive_output_facts() {
    use novarocks_worker_decisions::participation::CoreError;
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    for input in [
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    ] {
        assert_eq!(
            core.handle(at(0), input, &mut port).unwrap_err(),
            CoreError::IllegalFact
        );
    }
    loaded(&mut core, &mut port, 1);
    assert_eq!(
        core.handle(
            at(0),
            ParticipationInput::CompletionIntent {
                task: task(1),
                completed_output: None
            },
            &mut port
        )
        .unwrap_err(),
        CoreError::IllegalFact
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Installed { task: task(1) },
    );
    assert_eq!(
        core.handle(
            at(0),
            ParticipationInput::CompletionIntent {
                task: task(1),
                completed_output: Some(TaskOutputFacts::new(false))
            },
            &mut port
        )
        .unwrap_err(),
        CoreError::IllegalFact
    );
    assert!(!core.task(task(1)).unwrap().completion_success_pending);
    assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
}

#[test]
fn completion_summary_with_lease_expiry_source_release_and_task_retirement_stays_in_the_fifteen_unit_budget()
 {
    use novarocks_execution_types::failure::FailureEvidence;
    use novarocks_worker_decisions::proposal_summary::ProposalSummary;
    let candidate = |kind, source| match kind {
        0 => None,
        1 => Some(proposal(TaskConclusion::Terminated(
            TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
        ))),
        2 => Some(proposal(TaskConclusion::Terminated(
            TerminationDetail::Canceled(CancelReason::UpstreamNoLongerNeeded),
        ))),
        3 => Some(completion_failure(source)),
        4 => {
            let mut failure = completion_failure(source);
            failure.evidence = Some(FailureEvidence::StopObservation);
            Some(failure)
        }
        _ => unreachable!(),
    };
    let mut maximum = 0;
    for a in 0..5 {
        for b in 0..5 {
            for c in 0..5 {
                for d in 0..5 {
                    let (mut core, mut port) = completion_fixture();
                    completion_step(
                        &mut core,
                        &mut port,
                        ParticipationInput::CompletionIntent {
                            task: task(1),
                            completed_output: None,
                        },
                    );
                    completion_step(
                        &mut core,
                        &mut port,
                        ParticipationInput::CompletionExited {
                            task: task(1),
                            operators: None,
                            counters: novarocks_execution_types::TaskExecutionCounters::default(),
                        },
                    );
                    for fact in [
                        PhysicalFact::LoaderExited,
                        PhysicalFact::PreparationBodyExited,
                        PhysicalFact::PreparationExited,
                        PhysicalFact::OutputReleased,
                        PhysicalFact::RootIdle,
                    ] {
                        completion_step(
                            &mut core,
                            &mut port,
                            ParticipationInput::Physical {
                                task: task(1),
                                fact,
                            },
                        );
                    }
                    for (kind, source) in [(a, 1), (b, 2)] {
                        if let Some(proposal) = candidate(kind, source) {
                            completion_step(
                                &mut core,
                                &mut port,
                                ParticipationInput::Proposal {
                                    task: task(1),
                                    proposal,
                                },
                            );
                        }
                    }
                    let mut summary = ProposalSummary::default();
                    for (kind, source) in [(c, 3), (d, 4)] {
                        if let Some(proposal) = candidate(kind, source) {
                            summary.push(proposal);
                        }
                    }
                    let step = core
                        .handle(
                            at(31),
                            ParticipationInput::Summary {
                                task: task(1),
                                generation: Generation::new(1).unwrap(),
                                cut: None,
                                summary,
                            },
                            &mut port,
                        )
                        .unwrap();
                    maximum = maximum.max(step.charged_work());
                    assert!(
                        step.charged_work() <= ParticipationCore::MAX_BODY_WORK,
                        "candidate sequence {a},{b},{c},{d} charges {}: {:?}",
                        step.charged_work(),
                        step.effects
                    );
                    let record = core.task(task(1)).unwrap();
                    if a + b + c + d != 0 {
                        assert!(record.state.is_terminal());
                        assert_eq!(
                            record.phase,
                            novarocks_worker_decisions::task::CreationPhase::Retained
                        );
                        assert!(!record.completion_success_pending);
                    }
                }
            }
        }
    }
    assert!(
        maximum >= 10,
        "the matrix reaches combined publication and source-release work"
    );
}

#[test]
fn task_close_retries_a_stopped_pending_success_as_the_existing_abort() {
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(10),
            ParticipationCommand::Abort {
                cause: AbortCause::PeerTaskFailed,
            },
        ),
    );
    completion_step(&mut core, &mut port, ParticipationInput::ContinueClose);
    let closed = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::ApplyTaskClose {
            task: task(1),
            generation: Generation::new(2).unwrap(),
            intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                novarocks_execution_types::AbortCause::PeerTaskFailed,
            ),
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Aborted);
    assert!(!record.completion_success_pending);
    assert!(!record.output.responsibility_complete());
    assert!(closed.effects.iter().any(|effect| matches!(
        effect,
        ParticipationEffect::PublishTask {
            state: TaskState::Aborted,
            ..
        }
    )));
}

#[test]
fn a_root_drain_applies_its_positive_output_before_finishing_a_buffered_peer_abort() {
    use novarocks_worker_decisions::participation::RootDrainVerdict;
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: None,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Proposal {
            task: task(1),
            proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Aborted(
                AbortCause::PeerTaskFailed,
            ))),
        },
    );
    // The channel fact keeps the same original correlation even after the
    // data wait deadline. It does not re-enter business RPC admission.
    port.next_participation_input += 1;
    let token = InputId::new(1_000_000 + port.next_participation_input).unwrap();
    port.participation_tokens.insert(operation(10), token);
    let drained = core
        .handle_root_end_acknowledged(
            at(0),
            RequestReplyTag {
                author: model_request_author(token),
                token,
                operation: operation(10),
                deadline: at(0),
            },
            task(1),
            &mut port,
        )
        .unwrap();
    assert!(drained.charged_work() <= ParticipationCore::MAX_BODY_WORK);
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Aborted);
    assert!(
        record.published.output().responsibility_complete(),
        "the same operation's positive output must be in its terminal publication"
    );
    let reply = drained
        .requests
        .iter()
        .find(|reply| reply.request.token == port.request_token(operation(10)))
        .expect("the original drain token settled");
    assert_eq!(reply.task, Some(task(1)));
    assert_eq!(
        reply.result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(
        matches!(reply.body.as_ref(), ParticipationReplyBody::RootDrain(RootDrainVerdict::Published(version)) if *version == record.version)
    );
}

#[test]
fn one_finish_with_output_event_preserves_its_causal_failure_source_and_positive_output_without_claiming_exit()
 {
    use novarocks_worker_decisions::proposal_summary::SourceId;
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Proposal {
            task: task(1),
            proposal: completion_failure(77),
        },
    );
    let finish = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::FinishWithOutput {
            task: task(1),
            output: Some(TaskOutputFacts::new(true)),
        },
    );
    let record = core.task(task(1)).unwrap();
    assert_eq!(record.state, TaskState::Failed);
    assert_eq!(record.conclusion.source, Some(SourceId(77)));
    assert!(record.published.output().responsibility_complete());
    assert!(!record.actual_stopped && !record.resources_converged && !record.output_released);
    let published = finish.effects.iter().position(|effect| matches!(effect,
        ParticipationEffect::PublishTask { task: original, state: TaskState::Failed, snapshot, .. }
            if *original == task(1) && *snapshot == record.published
    )).expect("the original failure and output are published together");
    let finalized = finish
        .effects
        .iter()
        .position(|effect| {
            matches!(effect,
                ParticipationEffect::FinalizeTaskExecution { task: original, normally_stopped: false }
                    if *original == task(1)
            )
        })
        .expect("the same failed Task still owes real execution finalization");
    assert!(
        published < finalized,
        "terminal publication precedes actual execution finalization"
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::FinishWithOutput {
            task: task(1),
            output: None,
        },
    );
    assert!(
        core.task(task(1)).unwrap().output.responsibility_complete(),
        "absence of new output evidence cannot revoke a completed handoff"
    );
}

#[test]
fn summary_consumed_contains_the_actual_bounded_diagnostics_author_view() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailurePhase,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_worker_decisions::proposal_summary::{Diagnostic, ProposalSummary};
    let (mut core, mut port) = completion_fixture();
    let mut summary = ProposalSummary::default();
    for i in 0..7 {
        summary.cleanup(Diagnostic {
            phase: TaskFailurePhase::Execution,
            fact: FailureFact::new(
                FailureClass::Unexpected,
                FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(60001).unwrap()),
            ),
            detail: SafeDetail::truncating(&format!("cleanup {i}")),
            cleanup: true,
        });
    }
    let consumed = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Summary {
            task: task(1),
            generation: Generation::new(1).unwrap(),
            cut: None,
            summary,
        },
    );
    let actual = consumed
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::SummaryConsumed { diagnostics, .. } => Some(diagnostics),
            _ => None,
        })
        .expect("the existing summary receipt carries the author's bounded view");
    assert_eq!(actual, &core.task(task(1)).unwrap().diagnostics);
    assert_eq!(actual.entries.len(), 4);
    assert_eq!(actual.dropped, 3);
}

#[test]
fn the_exact_stop_snapshot_survives_later_convergence_and_compaction() {
    use novarocks_execution_types::{OperatorStatistics, SafeDetail};
    let (mut core, mut port) = completion_fixture();
    let statistics = |rows| {
        vec![OperatorStatistics::new(1, SafeDetail::truncating("scan")).with_output_rows(rows)]
    };
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::OperatorStatistics {
            task: task(1),
            statistics: statistics(10),
            truncated: true,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::OperatorStatistics {
            task: task(1),
            statistics: statistics(2),
            truncated: false,
        },
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    let stopped = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: Some(
                novarocks_worker_decisions::participation::TerminalStatistics {
                    statistics: statistics(7),
                    truncated: false,
                },
            ),
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        },
    );
    let stop_version = actual_stop_version(&stopped);
    let read = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(11),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version,
            },
        ),
    );
    let info = final_info_reply(&read, port.request_token(operation(11)));
    assert_eq!(info.operator_statistics(), statistics(7));
    assert!(!info.operator_statistics_truncated());
    // Late producer observations cannot rewrite the immutable final export.
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::OperatorStatistics {
            task: task(1),
            statistics: statistics(99),
            truncated: false,
        },
    );
    for fact in [
        PhysicalFact::LoaderExited,
        PhysicalFact::PreparationBodyExited,
        PhysicalFact::PreparationExited,
        PhysicalFact::OutputReleased,
        PhysicalFact::RootIdle,
    ] {
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::Physical {
                task: task(1),
                fact,
            },
        );
    }
    let task_record = core.task(task(1)).unwrap();
    let advanced = task_record.convergence.snapshot();
    assert!(advanced.retired() && advanced.version() > stop_version.get());
    let wrong_version =
        novarocks_execution_types::TaskConvergenceVersion::new(advanced.version()).unwrap();
    let payload = task_record.payload;
    let close_epoch = task_record.applied_close_generation;
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::TaskExecutionCustodyRetired {
            task: task(1),
            payload,
            close_epoch,
        },
    );
    for _ in 0..16 {
        if core.decided_task(task(1)).is_some() {
            break;
        }
        completion_step(&mut core, &mut port, ParticipationInput::NextInternal);
    }
    assert!(core.task(task(1)).is_none());
    assert!(core.decided_task(task(1)).is_some());
    let mismatched = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(13),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version: wrong_version,
            },
        ),
    );
    assert_eq!(
        mismatched.requests[0].result,
        RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest),
    );
    let reread = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(12),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version,
            },
        ),
    );
    let later = final_info_reply(&reread, port.request_token(operation(12)));
    assert!(std::sync::Arc::ptr_eq(&later, &info));
}

fn selector_participation(query: u64, coordinator: u8) -> ParticipationRef {
    ParticipationRef::new(
        QueryExecutionId::new(
            QueryId::new(
                i64::try_from(query).unwrap(),
                i64::try_from(query + 1).unwrap(),
            ),
            AttemptId::new(1).unwrap(),
        )
        .unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(coordinator)).unwrap(),
        participation().worker_process_id(),
    )
}

fn selector_grant(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
    participation: ParticipationRef,
    base: u8,
    valid_for: u64,
) -> AdmissionTicketId {
    use novarocks_worker_decisions::control::ControlInput;
    let ticket = AdmissionTicketId::try_from_bytes([base; 16]).unwrap();
    let request = AcquireParticipationAdmissionTicket::new(
        operation(base),
        participation,
        LeaseValidFor::new(Duration::from_secs(valid_for)).unwrap(),
        control.admission().capability(),
    );
    let granted = control
        .handle(at(0), ControlInput::Acquire { request, ticket }, port)
        .unwrap();
    assert!(granted.charged_work() <= control.max_step_work());
    ticket
}

fn selector_establish(
    control: &mut novarocks_worker_decisions::control::ControlCore,
    port: &mut Port,
    participation: ParticipationRef,
    base: u8,
) -> novarocks_worker_decisions::control::ControlStep {
    use novarocks_worker_decisions::control::ControlInput;
    let ticket = selector_grant(control, port, participation, base, 5);
    let step = control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(u64::from(base) * 10 + 1).unwrap()),
                token: InputId::new(u64::from(base) * 10 + 1).unwrap(),
                operation: operation(base + 1),
                deadline: at(100),
            },
            ControlInput::Establish {
                request: operation(base + 1),
                participation,
                ticket,
                payload: PayloadId(u64::from(base)),
                semantics: semantics(),
                generation: Generation::new(1).unwrap(),
            },
            port,
        )
        .unwrap();
    assert!(step.requests.is_empty());
    assert!(step.charged_work() <= control.max_step_work());
    step
}

#[test]
fn next_internal_fairly_services_fences_and_due_maintenance_without_taking_routed_replies() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut control = control();
    let mut port = Port::default();
    let participations = [
        selector_participation(8101, 1),
        selector_participation(8201, 1),
    ];
    let mut routes = Vec::new();
    for (index, identity) in participations.into_iter().enumerate() {
        let base = 10 + index as u8 * 10;
        selector_establish(&mut control, &mut port, identity, base);
        let replay = control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(u64::from(base) * 10 + 2).unwrap()),
                    token: InputId::new(u64::from(base) * 10 + 2).unwrap(),
                    operation: operation(base + 1),
                    deadline: at(100),
                },
                ControlInput::Establish {
                    request: operation(base + 1),
                    participation: identity,
                    ticket: AdmissionTicketId::try_from_bytes([base; 16]).unwrap(),
                    payload: PayloadId(999),
                    semantics: semantics(),
                    generation: Generation::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        routed_establish_request(&replay);
        routes.push(replay);
    }
    control
        .handle(
            at(0),
            ControlInput::FenceCoordinator {
                coordinator: participations[0].coordinator_process_id(),
            },
            &mut port,
        )
        .unwrap();
    selector_grant(
        &mut control,
        &mut port,
        selector_participation(8301, 2),
        30,
        1,
    );
    let initial_live_grants = control.admission().logical_live_grants();
    let mut expiration_position = None;
    let calls = port.calls.len();
    let mut steps = Vec::new();
    for _ in 0..16 {
        let next = control
            .handle(at(1), ControlInput::NextInternal, &mut port)
            .unwrap();
        assert!(
            next.charged_work() + usize::from(control.has_internal_work())
                <= control.max_step_work()
        );
        assert!(
            next.requests.is_empty(),
            "the selector cannot decide a pending routed R"
        );
        if control.admission().logical_live_grants() < initial_live_grants {
            expiration_position.get_or_insert(steps.len());
        }
        steps.push(next);
        if !control.has_internal_work() {
            break;
        }
    }
    assert!(!control.has_internal_work());
    assert!(
        expiration_position.expect("the original ticket expiration was committed") < 4,
        "due maintenance gets a turn while the fence still has members"
    );
    for identity in participations {
        assert_eq!(steps.iter().flat_map(|step|&step.effects).filter(|effect|matches!(effect,ControlEffect::AbortParticipation {participation,..} if *participation==identity)).count(),1);
    }
    for route in &routes {
        let reply = finish_routed_establish(
            &mut control,
            &mut port,
            route,
            1,
            1,
            Ok(OperationOutcome::InvalidStateOrRequest),
        );
        assert_eq!(reply.requests.len(), 1);
        assert_eq!(
            reply.requests[0].request,
            routed_establish_request(route).1.request
        );
    }
    assert_eq!(port.calls.len(), calls);
    for _ in 0..3 {
        let idle = control
            .handle(at(1), ControlInput::NextInternal, &mut port)
            .unwrap();
        assert!(idle.effects.is_empty());
        assert!(idle.requests.is_empty());
        assert!(!control.has_internal_work());
    }
}

#[test]
fn a_routed_deadline_cancels_only_that_route_without_a_reply_selector_loop() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut f = ActiveControlFixture::new(4, 100);
    let route = f.request(2, 1, active_establish_input(f.ticket, 2));
    let original = routed_establish_request(&route).1.request;
    let timed = f
        .control
        .handle(at(1), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert_eq!(timed.requests.len(), 1);
    assert_eq!(timed.requests[0].request, original);
    assert_eq!(
        timed.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert_eq!(timed.effects.iter().filter(|effect|matches!(effect,ControlEffect::CancelEstablishRoute{participation:target,request} if *target==participation() && *request==original)).count(),1);
    assert!(!f.control.has_internal_work());
    let idle = f
        .control
        .handle(at(1), ControlInput::NextInternal, &mut f.port)
        .unwrap();
    assert!(idle.effects.is_empty());
    assert!(idle.requests.is_empty());
    let late = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        1,
        0,
        Ok(OperationOutcome::Idempotent),
    );
    assert!(late.requests.is_empty());
    assert_eq!(
        f.control.route(participation()),
        ParticipationState::Establishing
    );
}

#[test]
fn next_internal_serializes_two_coordinator_fences_without_restarting_duplicates() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut control = control();
    let mut port = Port::default();
    let participations = [
        selector_participation(9101, 3),
        selector_participation(9201, 3),
        selector_participation(9301, 4),
    ];
    let mut materializations = Vec::new();
    for (i, participation) in participations.into_iter().enumerate() {
        let base = 40 + i as u8 * 3;
        let ticket = selector_grant(&mut control, &mut port, participation, base, 5);
        let original = control
            .handle(
                at(0),
                ControlInput::Establish {
                    request: operation(base + 1),
                    participation,
                    ticket,
                    payload: PayloadId(u64::from(base)),
                    semantics: semantics(),
                    generation: Generation::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        materializations.push(active_decision_from_original_materialization(&original));
    }
    // Both ordinary FE loss facts can arrive before the first scan starts.
    for coordinator in [
        participations[0].coordinator_process_id(),
        participations[2].coordinator_process_id(),
    ] {
        let queued = control
            .handle(
                at(0),
                ControlInput::FenceCoordinator { coordinator },
                &mut port,
            )
            .unwrap();
        assert_eq!(queued.effects, vec![ControlEffect::ContinueFence]);
        assert!(queued.charged_work() <= control.max_step_work());
    }
    let mut effects = Vec::new();
    for _ in 0..8 {
        let duplicate = control
            .handle(
                at(0),
                ControlInput::FenceCoordinator {
                    coordinator: participations[0].coordinator_process_id(),
                },
                &mut port,
            )
            .unwrap();
        assert!(duplicate.effects.is_empty());
        if !control.has_internal_work() {
            break;
        }
        let step = control
            .handle(at(0), ControlInput::NextInternal, &mut port)
            .unwrap();
        assert!(
            step.charged_work() + usize::from(control.has_internal_work())
                <= control.max_step_work()
        );
        effects.extend(step.effects);
    }
    assert!(!control.has_internal_work());
    for (i, (participation, decision)) in materializations.into_iter().enumerate() {
        assert_eq!(control.route(participation), ParticipationState::Aborting);
        assert_eq!(
            effects
                .iter()
                .filter(|effect| matches!(effect,
                    ControlEffect::AbortParticipation { participation: original, generation }
                        if *original == participation && *generation == Generation::new(2).unwrap()
                ))
                .count(),
            1
        );
        let materialized = control
            .handle(
                at(0),
                ControlInput::EstablishmentDecided {
                    participation,
                    decision,
                },
                &mut port,
            )
            .unwrap();
        assert!(materialized.effects.iter().any(|effect| matches!(effect,
            ControlEffect::Reply { request, outcome: OperationOutcome::ParticipationTerminalReceipt }
                if *request == operation(41 + i as u8 * 3)
        )));
        assert_eq!(control.route(participation), ParticipationState::Aborting);
        assert!(materialized.charged_work() <= control.max_step_work());
    }
    let calls = port.calls.len();
    let refused_participation = selector_participation(9401, 4);
    let request = AcquireParticipationAdmissionTicket::new(
        operation(60),
        refused_participation,
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        control.admission().capability(),
    );
    let refused = control
        .handle(
            at(0),
            ControlInput::Acquire {
                request,
                ticket: AdmissionTicketId::try_from_bytes([60; 16]).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    assert!(refused.effects.iter().any(|effect| matches!(
        effect,
        ControlEffect::AdmissionReply {
            result: Err(OperationOutcome::Gone),
            ..
        }
    )));
    assert_eq!(port.calls.len(), calls);
}

#[test]
fn next_internal_empty_coordinator_fences_each_take_one_step_without_a_global_fence_cap() {
    use novarocks_worker_decisions::control::{
        ControlConfig, ControlCore, ControlEffect, ControlInput,
    };
    let mut control = ControlCore::new(
        participation().worker_process_id(),
        ControlConfig {
            max_pending_requests: 2,
            step_budget: ControlCore::MAX_STEP_WORK,
        },
        AdmissionTicketConfig::DEFAULT,
        [1; 8],
        at(0),
    )
    .unwrap();
    let mut port = Port::default();
    let coordinators = [3, 4, 5].map(|id| CoordinatorProcessId::try_from_bytes(bytes(id)).unwrap());
    for coordinator in &coordinators[..2] {
        control
            .handle(
                at(0),
                ControlInput::FenceCoordinator {
                    coordinator: *coordinator,
                },
                &mut port,
            )
            .unwrap();
    }
    let first = control
        .handle(at(0), ControlInput::NextInternal, &mut port)
        .unwrap();
    assert_eq!(first.effects, vec![ControlEffect::ContinueFence]);
    assert!(control.has_internal_work());
    let second = control
        .handle(at(0), ControlInput::NextInternal, &mut port)
        .unwrap();
    assert!(second.effects.is_empty());
    assert!(!control.has_internal_work());
    let duplicate = control
        .handle(
            at(0),
            ControlInput::FenceCoordinator {
                coordinator: coordinators[0],
            },
            &mut port,
        )
        .unwrap();
    assert!(duplicate.effects.is_empty());
    assert!(!control.has_internal_work());
    let third = control
        .handle(
            at(0),
            ControlInput::FenceCoordinator {
                coordinator: coordinators[2],
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(third.effects, vec![ControlEffect::ContinueFence]);
    let finished = control
        .handle(at(0), ControlInput::NextInternal, &mut port)
        .unwrap();
    assert!(finished.effects.is_empty());
    assert!(!control.has_internal_work());
    assert!(port.calls.is_empty());
    for step in [first, second, duplicate, third, finished] {
        assert!(step.charged_work() <= control.max_step_work());
    }
}

#[test]
fn a_routed_decision_uses_its_participation_time_instead_of_root_delivery_time() {
    let mut f = ActiveControlFixture::new(4, 1);
    let route = f.request(2, 1, active_establish_input(f.ticket, 2));
    let first = f.materialized();
    assert_eq!(first.requests[0].request.token, InputId::new(1).unwrap());
    let late = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        2,
        0,
        Ok(OperationOutcome::Idempotent),
    );
    assert_eq!(late.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        late.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Idempotent)
    );
    assert!(!f.control.has_internal_work());
}

fn materialization_refusal() -> AdmissionRefusal {
    use novarocks_execution_types::{
        OperationDomainFailure, SafeDetail,
        failure::{FailureClass, FailureFact, FailureReason, domain},
        operation::DomainFailureOutcome,
    };
    AdmissionRefusal::Domain(
        DomainFailureOutcome::InvalidStateOrRequest,
        OperationDomainFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(91).unwrap()),
            ),
            SafeDetail::truncating("participation shared facts materialization rejected"),
        ),
    )
}

#[test]
fn typed_materialization_failure_is_original_and_does_not_decide_a_routed_request() {
    use novarocks_worker_decisions::{
        control::{ControlInput, ControlReplyBody},
        participation::DomainRefusal,
    };
    let refusal = materialization_refusal();
    let AdmissionRefusal::Domain(outcome, failure) = refusal.clone() else {
        unreachable!()
    };
    let expected = DomainRefusal { outcome, failure };
    let mut f = ActiveControlFixture::new(4, 1);
    let route = f.request(2, 1, active_establish_input(f.ticket, 2));
    let mut participation_core = core(1);
    let finished = participation_core
        .handle(
            at(0),
            ParticipationInput::MaterializationFinished {
                result: Err(refusal),
            },
            &mut f.port,
        )
        .unwrap();
    let (close_epoch, decision) = establishment_decision(&finished);
    assert_eq!(close_epoch, Generation::new(2).unwrap());
    assert_eq!(decision.outcome, Err(expected.clone()));
    let first = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision,
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(first.requests.len(), 1);
    assert_eq!(first.requests[0].request.token, InputId::new(1).unwrap());
    assert_eq!(first.requests[0].body, ControlReplyBody::Domain(expected));
    let duplicate = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: active_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert!(duplicate.effects.is_empty());
    assert!(duplicate.requests.is_empty());
    let second = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        2,
        0,
        Ok(OperationOutcome::InvalidStateOrRequest),
    );
    assert_eq!(second.requests.len(), 1);
    assert_eq!(second.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        second.requests[0].result,
        RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
    );
    assert_eq!(
        f.control.route(participation()),
        ParticipationState::Aborting
    );
}

#[test]
fn materialization_quiesce_completion_keeps_its_won_fence_until_a_tick_upgrades_it() {
    for failed in [false, true] {
        for now in [2, 30] {
            for tick_first in [false, true] {
                let mut participation_core = core(1);
                let mut port = Port::default();
                participation_core
                    .apply_fixture(
                        at(1),
                        rpc(operation(2), ParticipationCommand::Quiesce),
                        &mut port,
                    )
                    .unwrap();
                if tick_first {
                    participation_core
                        .handle(at(now), ParticipationInput::Tick, &mut port)
                        .unwrap();
                }
                let finished = participation_core
                    .handle(
                        at(now),
                        ParticipationInput::MaterializationFinished {
                            result: if failed {
                                Err(materialization_refusal())
                            } else {
                                Ok(ParticipationMaterialized {
                                    initial_credential_resource: 101,
                                })
                            },
                        },
                        &mut port,
                    )
                    .unwrap();
                let (_, decision) = establishment_decision(&finished);
                let expired = tick_first && now == 30;
                assert_eq!(
                    decision.state,
                    if expired {
                        ParticipationState::Aborting
                    } else {
                        ParticipationState::Quiescing
                    }
                );
                if expired && failed {
                    let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal()
                    else {
                        unreachable!()
                    };
                    assert_eq!(
                        decision.outcome,
                        Err(novarocks_worker_decisions::participation::DomainRefusal {
                            outcome,
                            failure
                        })
                    );
                } else {
                    assert_eq!(
                        decision.outcome,
                        Ok(if expired {
                            OperationOutcome::LeaseExpired
                        } else {
                            OperationOutcome::ParticipationTerminalReceipt
                        })
                    );
                }
                assert!(!finished.effects.iter().any(|effect| matches!(
                    effect,
                    ParticipationEffect::EstablishmentDecided {
                        decision: ParticipationEstablishmentDecision {
                            state: ParticipationState::Active,
                            ..
                        },
                        ..
                    }
                )));
                if !expired {
                    // Finishing does not renew the lease. A following actual
                    // timer at its old deadline still upgrades the live fence.
                    assert_eq!(participation_core.next_deadline(), Some(at(30)));
                    let tick = participation_core
                        .handle(at(30), ParticipationInput::Tick, &mut port)
                        .unwrap();
                    assert!(tick.charged_work() <= ParticipationCore::MAX_BODY_WORK);
                    assert_eq!(participation_core.state(), ParticipationState::Aborting);
                }
            }
        }
    }
}

#[test]
fn materialization_host_error_preserves_domain_facts_without_replacing_the_first_close_cause() {
    for expired in [false, true] {
        let mut participation_core = core(1);
        let mut port = Port::default();
        let now = if expired { 30 } else { 1 };
        if !expired {
            participation_core
                .apply_fixture(
                    at(now),
                    rpc(
                        operation(2),
                        ParticipationCommand::Abort {
                            cause: AbortCause::QueryFailed,
                        },
                    ),
                    &mut port,
                )
                .unwrap();
        }
        let error = participation_core
            .handle(
                at(now),
                ParticipationInput::MaterializationFinished {
                    result: Err(materialization_refusal()),
                },
                &mut port,
            )
            .unwrap();
        let (_, decision) = establishment_decision(&error);
        let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
            unreachable!()
        };
        assert_eq!(
            decision.outcome,
            Err(novarocks_worker_decisions::participation::DomainRefusal { outcome, failure })
        );
        assert_eq!(decision.state, ParticipationState::Aborting);
        let later = participation_core
            .handle(
                at(31),
                ParticipationInput::MaterializationFinished {
                    result: Ok(ParticipationMaterialized {
                        initial_credential_resource: 101,
                    }),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(
            establishment_decision(&later).1.outcome,
            Ok(if expired {
                OperationOutcome::LeaseExpired
            } else {
                OperationOutcome::ParticipationTerminalReceipt
            })
        );
    }
}

#[test]
fn root_fence_blocks_late_active_without_erasing_typed_failure_or_lease_expiry() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
    for (branch, scanned) in
        (0..3).flat_map(|branch| [false, true].map(|scanned| (branch, scanned)))
    {
        let mut f = ActiveControlFixture::new(4, 100);
        f.control
            .handle(
                at(0),
                ControlInput::FenceCoordinator {
                    coordinator: participation().coordinator_process_id(),
                },
                &mut f.port,
            )
            .unwrap();
        if scanned {
            f.control
                .handle(at(0), ControlInput::ContinueFence, &mut f.port)
                .unwrap();
        }
        let mut participation_core = core(1);
        let now = if branch == 2 { 30 } else { 0 };
        let finished = participation_core
            .handle(
                at(now),
                ParticipationInput::MaterializationFinished {
                    result: if branch == 1 {
                        Err(materialization_refusal())
                    } else {
                        Ok(ParticipationMaterialized {
                            initial_credential_resource: 101,
                        })
                    },
                },
                &mut f.port,
            )
            .unwrap();
        let result = f
            .control
            .handle(
                at(now),
                ControlInput::EstablishmentDecided {
                    participation: participation(),
                    decision: establishment_decision(&finished).1,
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(
            f.control.route(participation()),
            ParticipationState::Aborting
        );
        assert_eq!(result.requests.len(), 1);
        assert_eq!(
            result.requests[0].result,
            RequestResult::Outcome(match branch {
                0 => OperationOutcome::ParticipationTerminalReceipt,
                1 => OperationOutcome::InvalidStateOrRequest,
                _ => OperationOutcome::LeaseExpired,
            })
        );
        assert_eq!(
            matches!(result.requests[0].body, ControlReplyBody::Domain(_)),
            branch == 1
        );
        assert!(!result.effects.iter().any(|effect| matches!(
            effect,
            ControlEffect::Route {
                state: ParticipationState::Active,
                ..
            }
        )));
        assert!(result.charged_work() <= f.control.max_step_work());
    }
}

fn release_while_materialization_is_outstanding(core: &mut ParticipationCore, port: &mut Port) {
    core.apply_fixture(
        at(0),
        rpc(operation(70), ParticipationCommand::Quiesce),
        port,
    )
    .unwrap();
    core.handle(at(0), ParticipationInput::ContinueQuiesce, port)
        .unwrap();
    let releasing = core
        .apply_fixture(
            at(0),
            rpc(operation(71), ParticipationCommand::Release),
            port,
        )
        .unwrap();
    assert_eq!(core.state(), ParticipationState::Releasing);
    assert!(
        releasing
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::ReleaseHost { .. }))
    );
}

#[test]
fn late_materialization_error_reports_actual_releasing_or_terminal_state_without_rollback() {
    use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
    for host_released in [false, true] {
        let mut f = ActiveControlFixture::new(4, 100);
        let mut participation_core = core(1);
        release_while_materialization_is_outstanding(&mut participation_core, &mut f.port);
        if host_released {
            // Logical host release is an environment fact. It does not assert
            // that the separate materialization Work/report has retired.
            participation_core
                .handle(at(0), ParticipationInput::HostReleased, &mut f.port)
                .unwrap();
            assert!(!participation_core.is_compact_retained());
            let rejected = participation_core
                .handle(
                    at(0),
                    ParticipationInput::ExecutionCustodyRetired {
                        participation: participation(),
                        close_epoch: participation_core.generation(),
                        origin: RetentionOrigin::new(at(0), RequestHorizon::DEFAULT),
                    },
                    &mut f.port,
                )
                .unwrap_err();
            assert_eq!(
                rejected,
                novarocks_worker_decisions::participation::CoreError::IllegalFact,
                "HostReleased cannot invent the original unfinished M decision"
            );
        }
        let error = participation_core
            .handle(
                at(1),
                ParticipationInput::MaterializationFinished {
                    result: Err(materialization_refusal()),
                },
                &mut f.port,
            )
            .unwrap();
        let (_, decision) = establishment_decision(&error);
        let state = if host_released {
            ParticipationState::TerminalRetained
        } else {
            ParticipationState::Releasing
        };
        assert_eq!(decision.state, state);
        assert_eq!(participation_core.state(), state);
        assert!(!error.effects.iter().any(|effect| matches!(
            effect,
            ParticipationEffect::CloseExternalAdmission { .. }
                | ParticipationEffect::ReleaseHost { .. }
        )));
        let result = f
            .control
            .handle(
                at(1),
                ControlInput::EstablishmentDecided {
                    participation: participation(),
                    decision,
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(f.control.route(participation()), state);
        assert_eq!(result.requests.len(), 1);
        assert!(matches!(
            result.requests[0].body,
            ControlReplyBody::Domain(_)
        ));
        assert!(result.charged_work() <= f.control.max_step_work());
    }
}

#[test]
fn original_participation_materialization_failure_keeps_its_reply_and_a_pending_route_is_independent()
 {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
    let mut f = ActiveControlFixture::new(4, 100);
    let route = f.request(2, 100, active_establish_input(f.ticket, 2));
    let calls = f.port.calls.len();
    let mut participation_core = core(1);
    let original_m = participation_core
        .handle(
            at(0),
            ParticipationInput::MaterializationFinished {
                result: Err(materialization_refusal()),
            },
            &mut f.port,
        )
        .unwrap();
    let decision = establishment_decision(&original_m).1;
    let failure = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: decision.clone(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(failure.requests.len(), 1);
    let original = failure.requests[0].body.clone();
    assert!(matches!(original, ControlReplyBody::Domain(_)));
    let duplicate = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision,
            },
            &mut f.port,
        )
        .unwrap();
    assert!(duplicate.effects.is_empty());
    assert!(duplicate.requests.is_empty());
    assert!(f.flush().requests.is_empty());
    let refused = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        0,
        0,
        Ok(OperationOutcome::OwnerFailed),
    );
    assert_eq!(refused.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        refused.requests[0].result,
        RequestResult::Outcome(OperationOutcome::OwnerFailed)
    );
    assert_eq!(failure.requests[0].body, original);
    assert_eq!(f.port.calls.len(), calls);
    assert!(!failure.effects.iter().any(|effect| matches!(
        effect,
        ControlEffect::Route {
            state: ParticipationState::Active,
            ..
        }
    )));
}

#[test]
fn a_routed_typed_decision_keeps_its_own_time_without_reusing_the_creation_body() {
    use novarocks_worker_decisions::{
        control::{ControlInput, ControlReplyBody},
        participation::DomainRefusal,
    };
    let mut f = ActiveControlFixture::new(4, 1);
    let route = f.request(2, 1, active_establish_input(f.ticket, 2));
    let first = f.materialized();
    let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
        unreachable!()
    };
    let expected = DomainRefusal { outcome, failure };
    let second = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        2,
        0,
        Err(expected.clone()),
    );
    assert_eq!(second.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(second.requests[0].body, ControlReplyBody::Domain(expected));
    assert_eq!(
        first.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(
        f.control
            .handle(at(2), ControlInput::Tick, &mut f.port)
            .unwrap()
            .requests
            .is_empty()
    );
}

#[test]
fn original_participation_expiry_and_execution_retirement_keep_one_horizon_in_either_root_order() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    for execution_first in [false, true] {
        let mut f = ActiveControlFixture::new(4, 200);
        let mut participation_core = core(1);
        release_while_materialization_is_outstanding(&mut participation_core, &mut f.port);
        participation_core
            .handle(at(0), ParticipationInput::HostReleased, &mut f.port)
            .unwrap();
        let finished = participation_core
            .handle(
                at(0),
                ParticipationInput::MaterializationFinished {
                    result: Err(materialization_refusal()),
                },
                &mut f.port,
            )
            .unwrap();
        let decision = establishment_decision(&finished).1;
        let close_epoch = participation_core.generation();
        let compact = participation_core
            .handle(
                at(1),
                ParticipationInput::ExecutionCustodyRetired {
                    participation: participation(),
                    close_epoch,
                    origin: RetentionOrigin::new(at(1), RequestHorizon::DEFAULT),
                },
                &mut f.port,
            )
            .unwrap();
        assert!(participation_core.is_compact_retained());
        assert!(
            !compact
                .effects
                .iter()
                .any(|e| matches!(e, ParticipationEffect::Expired { .. }))
        );
        let decided = ControlInput::EstablishmentDecided {
            participation: participation(),
            decision,
        };
        let retired = ControlInput::ExecutionRetired {
            participation: participation(),
            retirement:
                novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                    close_epoch,
                },
        };
        let (first, second) = if execution_first {
            (retired, decided)
        } else {
            (decided, retired)
        };
        let first = f.control.handle(at(1), first, &mut f.port).unwrap();
        let second = f.control.handle(at(2), second, &mut f.port).unwrap();
        assert_eq!(first.requests.len() + second.requests.len(), 1);
        assert_eq!(
            first
                .effects
                .iter()
                .chain(&second.effects)
                .filter(|e| matches!(e, ControlEffect::RetireReservation(_)))
                .count(),
            1
        );
        assert!(
            !first
                .effects
                .iter()
                .chain(&second.effects)
                .any(|e| matches!(e, ControlEffect::RemoveHost { .. }))
        );
        assert_eq!(
            f.control.route(participation()),
            ParticipationState::TerminalRetained
        );
        participation_core
            .handle(
                at(2),
                ParticipationInput::ExecutionCustodyRetired {
                    participation: participation(),
                    close_epoch,
                    origin: RetentionOrigin::new(at(1), RequestHorizon::DEFAULT),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(participation_core.next_deadline(), Some(at(121)));
        let no_root_ttl = f
            .control
            .handle(at(120), ControlInput::Tick, &mut f.port)
            .unwrap();
        assert!(
            !no_root_ttl
                .effects
                .iter()
                .any(|e| matches!(e, ControlEffect::RemoveHost { .. }))
        );
        let before = participation_core
            .handle(at(120), ParticipationInput::Tick, &mut f.port)
            .unwrap();
        assert!(
            !before
                .effects
                .iter()
                .any(|e| matches!(e, ParticipationEffect::Expired { .. }))
        );
        let due = participation_core
            .handle(at(121), ParticipationInput::Tick, &mut f.port)
            .unwrap();
        assert_eq!(due.effects.iter().filter(|e| matches!(e, ParticipationEffect::Expired { participation: original, close_epoch: epoch } if *original == participation() && *epoch == close_epoch)).count(), 1);
        let removal = f
            .control
            .handle(
                at(121),
                ControlInput::ParticipationExpired {
                    participation: participation(),
                    retirement:
                        novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                            close_epoch,
                        },
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(removal.effects.iter().filter(|e| matches!(e, ControlEffect::RemoveHost { participation: original } if *original == participation())).count(), 1);
        let duplicate = f
            .control
            .handle(
                at(121),
                ControlInput::ParticipationExpired {
                    participation: participation(),
                    retirement:
                        novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                            close_epoch,
                        },
                },
                &mut f.port,
            )
            .unwrap();
        assert!(duplicate.effects.is_empty());
        let removed = f
            .control
            .handle(
                at(121),
                ControlInput::HostRemoved {
                    participation: participation(),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(f.control.route(participation()), ParticipationState::Absent);
        assert!(removed.effects.contains(&ControlEffect::Route {
            participation: participation(),
            state: ParticipationState::Gone,
            generation: Generation::new(1).unwrap()
        }));
        for step in [first, second, no_root_ttl, removal, duplicate, removed] {
            assert!(step.charged_work() <= f.control.max_step_work());
        }
    }
}

#[test]
fn materialization_decisions_reject_impossible_shapes_and_unknown_participations() {
    use novarocks_worker_decisions::{control::ControlInput, participation::CoreError};
    let mut f = ActiveControlFixture::new(4, 100);
    let unknown = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: another_control_participation(),
                decision: active_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap_err();
    assert_eq!(unknown, CoreError::WrongIdentity);
    for (state, outcome) in [
        (
            ParticipationState::Establishing,
            Ok(OperationOutcome::Accepted),
        ),
        (
            ParticipationState::Active,
            Ok(OperationOutcome::ParticipationTerminalReceipt),
        ),
        (ParticipationState::Aborting, Ok(OperationOutcome::Accepted)),
    ] {
        assert_eq!(
            f.control
                .handle(
                    at(0),
                    ControlInput::EstablishmentDecided {
                        participation: participation(),
                        decision: ParticipationEstablishmentDecision {
                            state,
                            outcome,
                            acknowledgement: None,
                            decided_at: at(0)
                        },
                    },
                    &mut f.port
                )
                .unwrap_err(),
            CoreError::IllegalFact
        );
        assert_eq!(
            f.control.route(participation()),
            ParticipationState::Establishing
        );
    }
    f.finish_original();
}

#[test]
fn a_quiesced_participation_does_not_accept_a_success_disguised_as_host_refusal() {
    use novarocks_worker_decisions::participation::CoreError;
    for outcome in [OperationOutcome::Accepted, OperationOutcome::Idempotent] {
        let mut participation_core = core(1);
        let mut port = Port::default();
        participation_core
            .apply_fixture(
                at(1),
                rpc(operation(2), ParticipationCommand::Quiesce),
                &mut port,
            )
            .unwrap();
        assert_eq!(
            participation_core
                .handle(
                    at(2),
                    ParticipationInput::MaterializationFinished {
                        result: Err(AdmissionRefusal::Verdict(outcome)),
                    },
                    &mut port
                )
                .unwrap_err(),
            CoreError::IllegalFact
        );
        assert_eq!(participation_core.state(), ParticipationState::Quiescing);
        assert!(port.calls.is_empty());
    }
}

#[test]
fn original_execution_retirement_does_not_backdate_a_delayed_materialization_reply() {
    use novarocks_worker_decisions::control::ControlInput;
    let mut f = ActiveControlFixture::new(4, 1);
    let mut participation_core = core(1);
    release_while_materialization_is_outstanding(&mut participation_core, &mut f.port);
    participation_core
        .handle(at(0), ParticipationInput::HostReleased, &mut f.port)
        .unwrap();
    let finished = participation_core
        .handle(
            at(2),
            ParticipationInput::MaterializationFinished {
                result: Err(materialization_refusal()),
            },
            &mut f.port,
        )
        .unwrap();
    let close_epoch = participation_core.generation();
    participation_core
        .handle(
            at(2),
            ParticipationInput::ExecutionCustodyRetired {
                participation: participation(),
                close_epoch,
                origin: RetentionOrigin::new(at(2), RequestHorizon::DEFAULT),
            },
            &mut f.port,
        )
        .unwrap();
    let retired = f
        .control
        .handle(
            at(2),
            ControlInput::ExecutionRetired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch,
                    },
            },
            &mut f.port,
        )
        .unwrap();
    assert!(retired.requests.is_empty());
    let late = f
        .control
        .handle(
            at(3),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: establishment_decision(&finished).1,
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(late.requests.len(), 1);
    assert_eq!(
        late.requests[0].result,
        RequestResult::TimeoutWhileAccepted,
        "execution retirement cannot backdate the original M decision at two"
    );
    assert_eq!(
        f.control.route(participation()),
        ParticipationState::TerminalRetained
    );
    assert!(late.charged_work() <= f.control.max_step_work());
}

fn creation_and_routed_request_with_deadlines(first: u64, second: u64) -> ActiveControlFixture {
    use novarocks_worker_decisions::control::ControlInput;
    let mut f = ActiveControlFixture::new(8, first);
    let mut input = active_establish_input(f.ticket, 2);
    let ControlInput::Establish { request, .. } = &mut input else {
        unreachable!()
    };
    *request = operation(3);
    let route = f
        .control
        .handle_request(
            at(0),
            RequestReplyTag {
                author: model_request_author(InputId::new(2).unwrap()),
                token: InputId::new(2).unwrap(),
                operation: operation(3),
                deadline: at(second),
            },
            input,
            &mut f.port,
        )
        .unwrap();
    routed_establish_request(&route);
    f
}

fn terminal_typed_establishment_decision() -> ParticipationEstablishmentDecision {
    use novarocks_worker_decisions::participation::DomainRefusal;
    let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
        unreachable!()
    };
    ParticipationEstablishmentDecision {
        state: ParticipationState::TerminalRetained,
        outcome: Err(DomainRefusal { outcome, failure }),
        acknowledgement: None,
        decided_at: at(0),
    }
}

#[test]
fn retained_host_removal_preserves_an_independent_routed_reply_without_restarting_retention() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput, ControlReplyBody};
    let mut f = ActiveControlFixture::new(8, 200);
    let route = f.request(2, 200, active_establish_input(f.ticket, 2));
    let first = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: terminal_typed_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(first.requests.len(), 1);
    assert!(matches!(
        first.requests[0].body,
        ControlReplyBody::Domain(_)
    ));
    let retained = f
        .control
        .handle(
            at(0),
            ControlInput::ExecutionRetired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch: Generation::new(2).unwrap(),
                    },
            },
            &mut f.port,
        )
        .unwrap();
    let due = f
        .control
        .handle(
            at(120),
            ControlInput::ParticipationExpired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch: Generation::new(2).unwrap(),
                    },
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(due.effects.iter().filter(|effect|matches!(effect,ControlEffect::RemoveHost{participation:target} if *target==participation())).count(),1);
    // A known original Participation expiry projects Gone immediately for new R,
    // while the independently routed original token keeps its frozen result.
    for (token, input) in [
        (
            3,
            ControlInput::CreateWithoutParticipationAddress {
                participation: participation(),
                task: task(1),
            },
        ),
        (4, active_establish_input(f.ticket, 9)),
    ] {
        let request = RequestReplyTag {
            author: model_request_author(InputId::new(token).unwrap()),
            token: InputId::new(token).unwrap(),
            operation: operation(2),
            deadline: at(200),
        };
        let reply = f
            .control
            .handle_request(at(120), request, input, &mut f.port)
            .unwrap();
        assert_eq!(reply.requests.len(), 1);
        assert_eq!(reply.requests[0].request, request);
        assert_eq!(
            reply.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Gone)
        );
        assert!(reply.effects.is_empty());
    }
    // The model reports actual Participation physical removal only after its own
    // route leg exited; a Root backchannel may still be awaiting delivery.
    let gone = f
        .control
        .handle(
            at(120),
            ControlInput::HostRemoved {
                participation: participation(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(f.control.route(participation()), ParticipationState::Absent);
    let second = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        121,
        1,
        Ok(OperationOutcome::ParticipationTerminalReceipt),
    );
    assert_eq!(second.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        second.requests[0].result,
        RequestResult::Outcome(OperationOutcome::ParticipationTerminalReceipt)
    );
    assert!(matches!(
        first.requests[0].body,
        ControlReplyBody::Domain(_)
    ));
    for step in [first, retained, due, gone, second] {
        assert!(step.charged_work() <= f.control.max_step_work());
    }
}

#[test]
fn an_expired_new_r_cannot_copy_a_creation_domain_body_or_consume_another_route() {
    use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
    let mut f = ActiveControlFixture::new(8, 100);
    let route = f.request(2, 100, active_establish_input(f.ticket, 2));
    let first = f
        .control
        .handle(
            at(0),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: terminal_typed_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    let expired = f
        .control
        .handle_request(
            at(2),
            RequestReplyTag {
                author: model_request_author(InputId::new(3).unwrap()),
                token: InputId::new(3).unwrap(),
                operation: operation(2),
                deadline: at(1),
            },
            active_establish_input(f.ticket, 3),
            &mut f.port,
        )
        .unwrap();
    assert_eq!(expired.requests.len(), 1);
    assert_eq!(expired.requests[0].request.token, InputId::new(3).unwrap());
    assert_eq!(
        expired.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert!(expired.effects.is_empty());
    let original = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        2,
        0,
        Ok(OperationOutcome::ParticipationTerminalReceipt),
    );
    assert_eq!(original.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        original.requests[0].result,
        RequestResult::Outcome(OperationOutcome::ParticipationTerminalReceipt)
    );
    assert!(matches!(
        first.requests[0].body,
        ControlReplyBody::Domain(_)
    ));
}

#[test]
fn pending_retained_removal_and_a_routed_deadline_keep_separate_obligations() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut f = ActiveControlFixture::new(8, 200);
    let route = f.request(2, 121, active_establish_input(f.ticket, 2));
    let original = routed_establish_request(&route).1.request;
    f.control
        .handle(
            at(0),
            ControlInput::ExecutionRetired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch: Generation::new(2).unwrap(),
                    },
            },
            &mut f.port,
        )
        .unwrap();
    // Advance only the independent ticket metadata deadline. It cannot
    // substitute for ParticipationCore's explicit expiry notification.
    let ticket_maintenance = f
        .control
        .handle(at(120), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert!(
        !ticket_maintenance
            .effects
            .iter()
            .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
    );
    let due = f
        .control
        .handle(
            at(120),
            ControlInput::ParticipationExpired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch: Generation::new(2).unwrap(),
                    },
            },
            &mut f.port,
        )
        .unwrap();
    assert!(
        !due.effects
            .iter()
            .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
    );
    assert!(!f.control.has_internal_work());
    let decided = f
        .control
        .handle(
            at(121),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: terminal_typed_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(decided.requests[0].request.token, InputId::new(1).unwrap());
    assert_eq!(decided.effects.iter().filter(|effect|matches!(effect,ControlEffect::RemoveHost{participation:target} if *target==participation())).count(),1);
    let timed = f
        .control
        .handle(at(121), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert_eq!(timed.requests[0].request, original);
    assert_eq!(
        timed.requests[0].result,
        RequestResult::TimeoutWhileAccepted
    );
    assert!(timed.effects.iter().any(|effect|matches!(effect,ControlEffect::CancelEstablishRoute{request,..} if *request==original)));
    assert!(
        !timed
            .effects
            .iter()
            .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
    );
    assert!(
        f.control
            .next_deadline()
            .is_none_or(|deadline| deadline > at(241)),
        "neither M nor routed timeout creates another Participation deadline"
    );
    let idle = f
        .control
        .handle(at(121), ControlInput::NextInternal, &mut f.port)
        .unwrap();
    assert!(idle.effects.is_empty());
    let late = finish_routed_establish(
        &mut f.control,
        &mut f.port,
        &route,
        121,
        120,
        Ok(OperationOutcome::ParticipationTerminalReceipt),
    );
    assert!(late.requests.is_empty());
}

#[test]
fn a_retained_directory_with_no_waiters_still_waits_for_its_real_materialization_decision() {
    use novarocks_worker_decisions::control::{ControlEffect, ControlInput};
    let mut f = creation_and_routed_request_with_deadlines(1, 1);
    let retained = f
        .control
        .handle(
            at(0),
            ControlInput::ExecutionRetired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch: Generation::new(2).unwrap(),
                    },
            },
            &mut f.port,
        )
        .unwrap();
    let first_timeout = f
        .control
        .handle(at(1), ControlInput::Tick, &mut f.port)
        .unwrap();
    let last_timeout = f
        .control
        .handle(at(1), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert_eq!(first_timeout.requests.len(), 1);
    assert_eq!(last_timeout.requests.len(), 1);
    assert_eq!(
        first_timeout.requests[0].request.token,
        InputId::new(1).unwrap()
    );
    assert_eq!(
        last_timeout.requests[0].request.token,
        InputId::new(2).unwrap()
    );
    for result in [&first_timeout.requests[0], &last_timeout.requests[0]] {
        assert_eq!(result.result, RequestResult::TimeoutWhileAccepted);
    }
    // Advance only the independent ticket metadata deadline. It cannot
    // substitute for ParticipationCore's explicit expiry notification.
    let ticket_maintenance = f
        .control
        .handle(at(120), ControlInput::Tick, &mut f.port)
        .unwrap();
    assert!(
        !ticket_maintenance
            .effects
            .iter()
            .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. }))
    );
    let due = f
        .control
        .handle(
            at(120),
            ControlInput::ParticipationExpired {
                participation: participation(),
                retirement:
                    novarocks_worker_decisions::retention::ParticipationRetirementIdentity::Protocol {
                        close_epoch: Generation::new(2).unwrap(),
                    },
            },
            &mut f.port,
        )
        .unwrap();
    assert!(
        !due.effects
            .iter()
            .any(|effect| matches!(effect, ControlEffect::RemoveHost { .. })),
        "timeout is not a Participation materialization completion"
    );
    assert!(!f.control.has_internal_work());
    for _ in 0..2 {
        let idle = f
            .control
            .handle(at(120), ControlInput::NextInternal, &mut f.port)
            .unwrap();
        assert!(idle.effects.is_empty());
        assert!(idle.requests.is_empty());
        assert!(
            !f.control.has_internal_work(),
            "unknown completion must not self-spin"
        );
        assert!(idle.charged_work() <= f.control.max_step_work());
    }
    let decided = f
        .control
        .handle(
            at(121),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: terminal_typed_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert!(
        decided.requests.is_empty(),
        "both original RPC roles already timed out"
    );
    assert_eq!(decided.effects.iter().filter(|effect| matches!(effect, ControlEffect::RemoveHost { participation: original } if *original == participation())).count(), 1);
    assert!(!f.control.has_internal_work());
    let idle = f
        .control
        .handle(at(121), ControlInput::NextInternal, &mut f.port)
        .unwrap();
    assert!(idle.effects.is_empty());
    let gone = f
        .control
        .handle(
            at(121),
            ControlInput::HostRemoved {
                participation: participation(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(f.control.route(participation()), ParticipationState::Absent);
    for step in [
        retained,
        first_timeout,
        last_timeout,
        due,
        decided,
        idle,
        gone,
    ] {
        assert!(
            step.charged_work() + usize::from(f.control.has_internal_work())
                <= f.control.max_step_work()
        );
    }
}

#[test]
fn an_ingress_owner_failure_settles_only_its_original_token_without_business_admission() {
    use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
    let mut control = control();
    let mut port = Port::default();
    control
        .handle(
            at(0),
            ControlInput::FenceCoordinator {
                coordinator: participation().coordinator_process_id(),
            },
            &mut port,
        )
        .unwrap();
    control
        .handle(at(0), ControlInput::NextInternal, &mut port)
        .unwrap();
    let request = RequestReplyTag {
        author: model_request_author(InputId::new(1).unwrap()),
        token: InputId::new(1).unwrap(),
        operation: operation(90),
        deadline: at(0),
    };
    port.reject = Some(OperationOutcome::ResourceExhausted);
    let failed = control
        .handle_request(
            at(5),
            request,
            ControlInput::IngressOwnerFailed {
                request: request.operation,
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(failed.records_visited, 1);
    assert!(failed.effects.is_empty());
    assert_eq!(failed.requests.len(), 1);
    assert_eq!(failed.requests[0].request, request);
    assert_eq!(
        failed.requests[0].body,
        ControlReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::OwnerFailed))
    );
    assert!(port.calls.is_empty());
    assert!(!control.has_internal_work());
    assert_eq!(control.route(participation()), ParticipationState::Absent);

    // The failed ingress did not leave an operation shape or directory row.
    // This other unfenced participation can use the same operation for a genuine
    // independently paid acquisition, rather than joining a phantom failure.
    port.reject = None;
    let other = selector_participation(15001, 2);
    let acquire = AcquireParticipationAdmissionTicket::new(
        request.operation,
        other,
        LeaseValidFor::new(Duration::from_secs(5)).unwrap(),
        control.admission().capability(),
    );
    let accepted = control
        .handle_request(
            at(5),
            RequestReplyTag {
                author: model_request_author(InputId::new(2).unwrap()),
                token: InputId::new(2).unwrap(),
                operation: request.operation,
                deadline: at(100),
            },
            ControlInput::Acquire {
                request: acquire,
                ticket: AdmissionTicketId::try_from_bytes([90; 16]).unwrap(),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(accepted.requests.len(), 1);
    assert!(matches!(
        accepted.requests[0].body,
        ControlReplyBody::Admission(Ok(_))
    ));
    assert!(port.calls.is_empty());
    assert!(failed.charged_work() <= control.max_step_work());
    assert!(accepted.charged_work() <= control.max_step_work());
}

#[test]
fn an_ingress_failure_cannot_consume_an_original_creation_or_independent_routed_result() {
    use novarocks_worker_decisions::control::{ControlInput, ControlReplyBody};
    for phase in 0..3 {
        let mut f = ActiveControlFixture::new(8, 100);
        let route = f.request(2, 1, active_establish_input(f.ticket, 2));
        let mut first = if phase == 0 {
            None
        } else {
            Some(
                f.control
                    .handle(
                        at(0),
                        ControlInput::EstablishmentDecided {
                            participation: participation(),
                            decision: terminal_typed_establishment_decision(),
                        },
                        &mut f.port,
                    )
                    .unwrap(),
            )
        };
        let calls = f.port.calls.len();
        let failed = f
            .control
            .handle_request(
                at(2),
                RequestReplyTag {
                    author: model_request_author(InputId::new(3).unwrap()),
                    token: InputId::new(3).unwrap(),
                    operation: operation(2),
                    deadline: at(0),
                },
                ControlInput::IngressOwnerFailed {
                    request: operation(2),
                },
                &mut f.port,
            )
            .unwrap();
        assert_eq!(failed.records_visited, 1);
        assert!(failed.effects.is_empty());
        assert_eq!(failed.requests.len(), 1);
        assert_eq!(failed.requests[0].request.token, InputId::new(3).unwrap());
        assert_eq!(
            failed.requests[0].body,
            ControlReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::OwnerFailed))
        );
        assert_eq!(f.port.calls.len(), calls);
        if phase == 0 {
            assert_eq!(
                f.control.route(participation()),
                ParticipationState::Establishing
            );
            first = Some(
                f.control
                    .handle(
                        at(2),
                        ControlInput::EstablishmentDecided {
                            participation: participation(),
                            decision: active_establishment_decision(),
                        },
                        &mut f.port,
                    )
                    .unwrap(),
            );
        }
        let first = first.unwrap();
        assert_eq!(first.requests.len(), 1);
        assert_eq!(first.requests[0].request.token, InputId::new(1).unwrap());
        let original_body = first.requests[0].body.clone();
        let routed_result = if phase == 0 {
            Ok(OperationOutcome::Idempotent)
        } else if phase == 1 {
            let AdmissionRefusal::Domain(outcome, failure) = materialization_refusal() else {
                unreachable!()
            };
            Err(novarocks_worker_decisions::participation::DomainRefusal { outcome, failure })
        } else {
            Ok(OperationOutcome::ParticipationTerminalReceipt)
        };
        let second = finish_routed_establish(
            &mut f.control,
            &mut f.port,
            &route,
            2,
            0,
            routed_result.clone(),
        );
        assert_eq!(second.requests.len(), 1);
        assert_eq!(second.requests[0].request.token, InputId::new(2).unwrap());
        let expected = match routed_result {
            Ok(outcome) => ControlReplyBody::Verdict(RequestResult::Outcome(outcome)),
            Err(refusal) => ControlReplyBody::Domain(refusal),
        };
        assert_eq!(second.requests[0].body, expected);
        assert_eq!(first.requests[0].body, original_body);
        assert!(
            f.control
                .handle(at(2), ControlInput::Tick, &mut f.port)
                .unwrap()
                .requests
                .is_empty()
        );
    }
}

#[test]
fn an_ingress_failure_requires_a_valid_unique_rpc_token_and_monotonic_time() {
    use novarocks_worker_decisions::{control::ControlInput, participation::CoreError};
    let mut f = ActiveControlFixture::new(4, 100);
    let calls = f.port.calls.len();
    assert_eq!(
        f.control
            .handle(
                at(0),
                ControlInput::IngressOwnerFailed {
                    request: operation(2),
                },
                &mut f.port
            )
            .unwrap_err(),
        CoreError::WrongIdentity
    );
    for (token, candidate_operation) in [(1, operation(2)), (2, operation(3))] {
        assert_eq!(
            f.control
                .handle_request(
                    at(0),
                    RequestReplyTag {
                        author: model_request_author(InputId::new(token).unwrap()),
                        token: InputId::new(token).unwrap(),
                        operation: candidate_operation,
                        deadline: at(100),
                    },
                    ControlInput::IngressOwnerFailed {
                        request: operation(2)
                    },
                    &mut f.port
                )
                .unwrap_err(),
            CoreError::WrongIdentity
        );
    }
    let failed = f
        .control
        .handle_request(
            at(1),
            RequestReplyTag {
                author: model_request_author(InputId::new(2).unwrap()),
                token: InputId::new(2).unwrap(),
                operation: operation(2),
                deadline: at(0),
            },
            ControlInput::IngressOwnerFailed {
                request: operation(2),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(failed.requests[0].request.token, InputId::new(2).unwrap());
    assert_eq!(
        f.control
            .handle_request(
                at(0),
                RequestReplyTag {
                    author: model_request_author(InputId::new(3).unwrap()),
                    token: InputId::new(3).unwrap(),
                    operation: operation(2),
                    deadline: at(100),
                },
                ControlInput::IngressOwnerFailed {
                    request: operation(2)
                },
                &mut f.port
            )
            .unwrap_err(),
        CoreError::TimeRegressed
    );
    assert_eq!(f.port.calls.len(), calls);
    let original = f
        .control
        .handle(
            at(1),
            ControlInput::EstablishmentDecided {
                participation: participation(),
                decision: active_establishment_decision(),
            },
            &mut f.port,
        )
        .unwrap();
    assert_eq!(original.requests.len(), 1);
    assert_eq!(original.requests[0].request.token, InputId::new(1).unwrap());
    assert_eq!(
        original.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
}

#[test]
fn an_rpc_transport_wrapper_cannot_bypass_the_actual_request_envelope() {
    use novarocks_worker_decisions::participation::CoreError;
    let mut core = core(1);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let command = || ParticipationCommand::Create {
        task: task(1),
        payload: PayloadId(1),
    };
    let refused = core.handle(at(0), ParticipationInput::Request(command()), &mut port);
    assert_eq!(refused.unwrap_err(), CoreError::WrongIdentity);
    assert!(port.calls.is_empty());
    assert!(core.task(task(1)).is_none());
    let request = RequestReplyTag {
        author: model_request_author(InputId::new(71).unwrap()),
        token: InputId::new(71).unwrap(),
        operation: operation(9),
        deadline: at(100),
    };
    let admitted = core
        .handle_request(at(0), request, command(), &mut port)
        .unwrap();
    assert!(admitted.requests.is_empty());
    assert!(port.calls.is_empty());
    let loaded = core
        .handle(
            at(0),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(loaded.requests.len(), 1);
    assert_eq!(loaded.requests[0].request, request);
    assert_eq!(loaded.requests[0].task, Some(task(1)));
    assert!(loaded.requests[0].body.matches(loaded.requests[0].result));
}

#[test]
fn the_same_wire_operation_does_not_join_distinct_tasks_or_replace_a_settled_body() {
    let mut core = core(2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let requests = [
        RequestReplyTag {
            author: model_request_author(InputId::new(81).unwrap()),
            token: InputId::new(81).unwrap(),
            operation: operation(9),
            deadline: at(100),
        },
        RequestReplyTag {
            author: model_request_author(InputId::new(82).unwrap()),
            token: InputId::new(82).unwrap(),
            operation: operation(9),
            deadline: at(100),
        },
    ];
    for (index, request) in requests.into_iter().enumerate() {
        let n = index as u32 + 1;
        core.handle_request(
            at(0),
            request,
            ParticipationCommand::Create {
                task: task(n),
                payload: PayloadId(u64::from(n)),
            },
            &mut port,
        )
        .unwrap();
    }
    assert!(port.calls.is_empty());
    assert!(core.task(task(1)).is_some());
    assert!(core.task(task(2)).is_some());
    let first = core
        .handle(
            at(0),
            ParticipationInput::Loaded {
                task: task(1),
                result: Ok(cost()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(first.requests.len(), 1);
    assert_eq!(first.requests[0].request, requests[0]);
    assert_eq!(first.requests[0].task, Some(task(1)));
    let original_body = first.requests[0].body.clone();
    let second = core
        .handle(
            at(0),
            ParticipationInput::Loaded {
                task: task(2),
                result: Err(OperationOutcome::ResourceExhausted.into()),
            },
            &mut port,
        )
        .unwrap();
    assert_eq!(second.requests.len(), 1);
    assert_eq!(second.requests[0].request, requests[1]);
    assert_eq!(second.requests[0].task, Some(task(2)));
    assert_eq!(
        first.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert_eq!(
        second.requests[0].result,
        RequestResult::Outcome(OperationOutcome::ResourceExhausted)
    );
    assert!(std::sync::Arc::ptr_eq(
        &original_body,
        &first.requests[0].body
    ));
    assert!(!std::sync::Arc::ptr_eq(
        &original_body,
        &second.requests[0].body
    ));
    for reply in [&first.requests[0], &second.requests[0]] {
        assert!(reply.body.matches(reply.result));
    }
}
