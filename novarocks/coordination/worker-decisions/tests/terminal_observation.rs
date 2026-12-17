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

//! Pure protocol sequences supply explicit model facts. They do not prove
//! physical host/capture exit, backend transfer, or real failure-owner cleanup.

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_control_runtime_core::identity::{
    Generation, InputId, ReservationId, ScopeId, ScopedWorkRef, WorkId,
};
use novarocks_execution_types::{
    AbortCause, AdmissionTicketId, CancelReason, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, FinalTaskInfo, LeaseValidFor, OperatorStatistics,
    ParticipationConvergenceReceipt, ParticipationConvergenceState,
    ParticipationConvergenceVersion, ParticipationRef, SafeDetail, TaskConclusion, TaskFailure,
    TaskIdentity, TaskOperationId, TaskOutputFacts, TaskState, TerminationDetail,
    failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_worker_decisions::{
    control::EstablishSemanticFacts,
    creation::{
        AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId, RequestReplyTag,
    },
    lease::{LeaseBounds, MonotonicInstant},
    participation::{
        CoreError, ParticipationAbortOrigin, ParticipationClose, ParticipationCommand,
        ParticipationConfig, ParticipationCore, ParticipationEffect, ParticipationEstablishment,
        ParticipationInput, ParticipationMaterialized, ParticipationReplyBody, ParticipationStep,
        PhysicalFact, TerminalIntent, TerminalObservation, TerminalStatistics,
    },
    proposal_summary::{Proposal, SourceId},
};
use std::{num::NonZeroU16, sync::Arc, time::Duration};

fn bytes(n: u8) -> [u8; 16] {
    let mut value = [n; 16];
    value[6] = 0x70;
    value[8] = 0x80;
    value
}
fn operation(n: u8) -> TaskOperationId {
    TaskOperationId::try_from_bytes(bytes(n)).unwrap()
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

fn at(seconds: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(seconds))
}
fn participation() -> ParticipationRef {
    ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(7303, 7304), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
fn task() -> TaskIdentity {
    let participation = participation();
    TaskIdentity::new(
        participation.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        participation.worker_process_id(),
    )
}
#[derive(Default)]
struct Port {
    next: u64,
}
impl AdmissionPort for Port {
    fn try_reserve(&mut self, _: AdmissionNeed) -> Result<ReservationId, AdmissionRefusal> {
        self.next += 1;
        Ok(ReservationId::new(self.next).unwrap())
    }
}
struct Model {
    core: ParticipationCore,
    port: Port,
    now: MonotonicInstant,
    next_request: u64,
    stop_version: Option<novarocks_execution_types::TaskConvergenceVersion>,
}
impl Model {
    fn new() -> Self {
        let semantics = EstablishSemanticFacts {
            requires_task_catalogs: false,
            catalog: ContentFingerprint::from_bytes([1; 16]),
            shared_filter: ContentFingerprint::from_bytes([2; 16]),
            identity: novarocks_execution_types::operation_identity_fingerprint(
                &novarocks_execution_types::OperationIdentity::Background,
            ),
            query_options: ContentFingerprint::from_bytes([3; 16]),
            credential_domain_id: CredentialDomainId::new(1),
            credential_epoch: CredentialEpoch::FIRST,
            initial_lease_valid_for: LeaseValidFor::new(Duration::from_secs(30)).unwrap(),
        };
        let core = ParticipationCore::new(
            participation(),
            Generation::new(1).unwrap(),
            ParticipationEstablishment {
                operation: operation(2),
                ticket: AdmissionTicketId::try_from_bytes([4; 16]).unwrap(),
                payload: PayloadId(1),
                semantics,
                elected_at: at(0),
            },
            ParticipationConfig {
                step_budget: ParticipationCore::MAX_STEP_WORK,
                lease_bounds: LeaseBounds::DEFAULT,
                metric_publish_interval: Duration::from_millis(100),
                request_horizon: novarocks_worker_decisions::lease::RequestHorizon::DEFAULT,
            },
        )
        .unwrap();
        let mut model = Self {
            core,
            port: Port::default(),
            now: at(0),
            next_request: 1,
            stop_version: None,
        };
        model.apply(ParticipationInput::MaterializationFinished {
            result: Ok(ParticipationMaterialized {
                initial_credential_resource: 101,
            }),
        });
        model.request(
            operation(3),
            ParticipationCommand::Create {
                task: task(),
                payload: PayloadId(3),
            },
        );
        let mut loaded = model.apply(ParticipationInput::Loaded {
            task: task(),
            result: Ok(CreationCost {
                input_retained_bytes: 1,
                ingress_retained_bytes: 1,
                structural_bytes: 1,
            }),
        });
        while loaded
            .effects
            .iter()
            .any(|effect| matches!(effect, ParticipationEffect::ContinueReplies { .. }))
        {
            loaded = model.apply(ParticipationInput::ContinueReplies { task: task() });
        }
        model.apply(ParticipationInput::Installed { task: task() });
        model.apply(ParticipationInput::Running { task: task() });
        model
    }
    fn request(
        &mut self,
        operation: TaskOperationId,
        command: ParticipationCommand,
    ) -> ParticipationStep {
        let token = InputId::new(self.next_request).unwrap();
        self.next_request += 1;
        let step = self
            .core
            .handle_request(
                self.now,
                RequestReplyTag {
                    author: model_request_author(token),
                    token,
                    operation,
                    deadline: at(10_000),
                },
                command,
                &mut self.port,
            )
            .unwrap();
        assert!(step.charged_work() <= ParticipationCore::MAX_BODY_WORK);
        step
    }
    fn apply(&mut self, input: ParticipationInput) -> ParticipationStep {
        let label = format!("{input:?}");
        let step = self.core.handle(self.now, input, &mut self.port).unwrap();
        assert!(
            step.charged_work() <= ParticipationCore::MAX_BODY_WORK,
            "{label}: charged {}: {:?}",
            step.charged_work(),
            step.effects
        );
        for effect in &step.effects {
            if let ParticipationEffect::PublishTaskConvergence {
                version,
                first_actual_stop: true,
                ..
            } = effect
            {
                assert!(
                    self.stop_version
                        .replace(
                            novarocks_execution_types::TaskConvergenceVersion::new(*version)
                                .unwrap()
                        )
                        .is_none()
                );
            }
        }
        step
    }
    fn observe(&mut self, observation: TerminalObservation) -> ParticipationStep {
        self.apply(ParticipationInput::TerminalObservation {
            task: task(),
            observation,
        })
    }
    fn physical(&mut self, fact: PhysicalFact) -> ParticipationStep {
        self.apply(ParticipationInput::Physical { task: task(), fact })
    }
    fn complete(&mut self, operators: Option<TerminalStatistics>) -> ParticipationStep {
        self.apply(ParticipationInput::CompletionExited {
            task: task(),
            operators,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        })
    }
    fn final_info(&mut self, request: u8) -> Arc<FinalTaskInfo> {
        let stop_version = self
            .stop_version
            .expect("the original completion issued an actual-stop receipt");
        self.request(
            operation(request),
            ParticipationCommand::GetFinalInfo {
                task: task(),
                stop_version,
            },
        )
        .requests
        .into_iter()
        .find_map(|reply| match reply.body.as_ref() {
            ParticipationReplyBody::FinalInfo(info) => {
                assert_eq!(reply.request.operation, operation(request));
                assert_eq!(reply.task, Some(task()));
                assert!(reply.body.matches(reply.result));
                Some(info.clone())
            }
            _ => None,
        })
        .expect("the model's terminal status froze final information")
    }
    fn other_physical_gates(&mut self) {
        // Explicit pure-world facts, not observations of any host work.
        for fact in [
            PhysicalFact::LoaderExited,
            PhysicalFact::PreparationBodyExited,
            PhysicalFact::PreparationExited,
            PhysicalFact::RootIdle,
        ] {
            self.physical(fact);
        }
    }
}
fn statistics(rows: u64) -> Vec<OperatorStatistics> {
    vec![OperatorStatistics::new(1, SafeDetail::truncating("scan")).with_output_rows(rows)]
}
fn success(output_released: bool) -> TerminalObservation {
    TerminalObservation {
        intent: TerminalIntent::SuccessfulProduction {
            completed_output: Some(TaskOutputFacts::new(true)),
        },
        normal_close_validated: false,
        output_released,
        final_memory: None,
        final_split_progress: Default::default(),
        final_statistics: Some(TerminalStatistics {
            statistics: statistics(7),
            truncated: false,
        }),
    }
}
fn finish(output_released: bool) -> TerminalObservation {
    TerminalObservation {
        intent: TerminalIntent::FinishExistingTermination {
            output: Some(TaskOutputFacts::new(true)),
        },
        normal_close_validated: false,
        output_released,
        final_memory: None,
        final_split_progress: Default::default(),
        final_statistics: Some(TerminalStatistics {
            statistics: statistics(7),
            truncated: true,
        }),
    }
}
fn failure(source: u64, evidence: FailureEvidence) -> Proposal {
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::EXECUTION, NonZeroU16::new(51).unwrap()),
            ),
            SafeDetail::truncating("original terminal failure"),
        ))),
        evidence: Some(evidence),
        source: Some(SourceId(source)),
        diagnostic: None,
    }
}
fn cancel() -> Proposal {
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        evidence: None,
        source: None,
        diagnostic: None,
    }
}
fn has_retire(step: &ParticipationStep) -> bool {
    step.effects
        .iter()
        .any(|effect| matches!(effect, ParticipationEffect::RetireTask { .. }))
}

#[test]
fn a_grouped_success_waits_for_independent_exit_output_and_original_physical_gates() {
    let mut model = Model::new();
    let observed = model.observe(success(false));
    let record = model.core.task(task()).unwrap();
    assert_eq!(record.state, TaskState::Running);
    assert!(record.completion_success_pending);
    assert!(record.conclusion.accepted.is_none());
    assert!(!record.actual_stopped && !record.resources_converged && !record.output_released);
    assert!(!has_retire(&observed));
    assert!(!observed.effects.iter().any(|effect| matches!(
        effect,
        ParticipationEffect::PublishTask {
            state: TaskState::Finished,
            ..
        }
    )));
    let exited = model.apply(ParticipationInput::CompletionExited {
        task: task(),
        operators: None,
        counters: novarocks_execution_types::TaskExecutionCounters::default(),
    });
    let record = model.core.task(task()).unwrap();
    assert_eq!(record.state, TaskState::Finished);
    assert!(record.actual_stopped && record.resources_converged);
    assert!(!record.output_released);
    assert!(!has_retire(&exited));
    model.other_physical_gates();
    assert!(
        !model
            .core
            .task(task())
            .unwrap()
            .convergence
            .snapshot()
            .retired()
    );
    let output = model.physical(PhysicalFact::OutputReleased);
    assert!(has_retire(&output));
    assert!(
        model
            .core
            .task(task())
            .unwrap()
            .convergence
            .snapshot()
            .retired()
    );
}

#[test]
fn pending_terminal_samples_cannot_replace_the_actual_stop_measurements() {
    let mut model = Model::new();
    model.apply(ParticipationInput::OperatorStatistics {
        task: task(),
        statistics: statistics(3),
        truncated: true,
    });
    model.observe(success(true));
    assert_eq!(model.core.task(task()).unwrap().state, TaskState::Running);
    assert!(model.core.task(task()).unwrap().statistics_sealed);
    model.apply(ParticipationInput::OperatorStatistics {
        task: task(),
        statistics: statistics(99),
        truncated: false,
    });
    assert_eq!(
        model.core.task(task()).unwrap().operator_statistics,
        statistics(7)
    );
    model.complete(success(true).final_statistics);
    let info = model.final_info(10);
    assert_eq!(info.operator_statistics(), statistics(7));
    assert!(!info.operator_statistics_truncated());
    model.apply(ParticipationInput::OperatorStatistics {
        task: task(),
        statistics: statistics(123),
        truncated: false,
    });
    assert_eq!(model.final_info(11), info);
}

#[test]
fn one_observation_finishes_the_existing_cancel_or_original_failure_and_keeps_final_statistics() {
    for originating in [false, true] {
        let mut model = Model::new();
        let proposed = if originating {
            failure(77, FailureEvidence::Originating)
        } else {
            cancel()
        };
        let expected = proposed.conclusion.clone();
        model.apply(ParticipationInput::Proposal {
            task: task(),
            proposal: proposed,
        });
        let observed = model.observe(finish(true));
        let record = model.core.task(task()).unwrap();
        assert_eq!(record.conclusion.accepted.as_ref(), Some(&expected));
        assert_eq!(
            record.state,
            if originating {
                TaskState::Failed
            } else {
                TaskState::Canceled
            }
        );
        assert!(record.output_released);
        assert!(!record.actual_stopped && !record.resources_converged);
        assert!(!has_retire(&observed));
        if originating {
            assert_eq!(record.conclusion.source, Some(SourceId(77)));
        }
        let terminal = observed
            .effects
            .iter()
            .position(|effect| {
                matches!(
                    effect,
                    ParticipationEffect::PublishTask {
                        state: TaskState::Failed | TaskState::Canceled,
                        ..
                    }
                )
            })
            .unwrap();
        let output = observed.effects.iter().position(|effect| matches!(effect, ParticipationEffect::PublishTaskConvergence {snapshot, ..} if snapshot.output_released())).unwrap();
        assert!(terminal < output);
        model.complete(finish(true).final_statistics);
        let info = model.final_info(10);
        assert_eq!(info.operator_statistics(), statistics(7));
        assert!(info.operator_statistics_truncated());
    }
}

#[test]
fn incomplete_positive_output_and_finish_without_a_prior_termination_are_rejected() {
    for intent in [
        TerminalIntent::SuccessfulProduction {
            completed_output: Some(TaskOutputFacts::new(false)),
        },
        TerminalIntent::FinishExistingTermination {
            output: Some(TaskOutputFacts::new(false)),
        },
        TerminalIntent::FinishExistingTermination { output: None },
    ] {
        let mut model = Model::new();
        let refused = model.core.handle(
            at(0),
            ParticipationInput::TerminalObservation {
                task: task(),
                observation: TerminalObservation {
                    intent,
                    normal_close_validated: false,
                    output_released: true,
                    final_memory: None,
                    final_split_progress: Default::default(),
                    final_statistics: None,
                },
            },
            &mut model.port,
        );
        assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
        let record = model.core.task(task()).unwrap();
        assert!(!record.terminal_observation_received);
        assert!(!record.statistics_sealed);
        assert!(!record.output_released && !record.actual_stopped);
    }
}

#[test]
fn an_original_terminal_observation_cannot_be_registered_twice() {
    let mut model = Model::new();
    model.observe(success(true));
    let refused = model.core.handle(
        at(0),
        ParticipationInput::TerminalObservation {
            task: task(),
            observation: success(true),
        },
        &mut model.port,
    );
    assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
    assert_eq!(model.core.task(task()).unwrap().state, TaskState::Running);
    assert!(
        model
            .core
            .task(task())
            .unwrap()
            .conclusion
            .accepted
            .is_none()
    );
}

#[test]
fn lease_expiry_and_two_failure_candidates_remain_inside_the_actual_step_budget() {
    for prior_cancel in [false, true] {
        for lease_expired in [false, true] {
            let mut model = Model::new();
            if prior_cancel {
                model.apply(ParticipationInput::Proposal {
                    task: task(),
                    proposal: cancel(),
                });
                model.apply(ParticipationInput::Adjudicate { task: task() });
            }
            model.other_physical_gates();
            model.complete(finish(true).final_statistics);
            model.apply(ParticipationInput::Proposal {
                task: task(),
                proposal: failure(11, FailureEvidence::StopObservation),
            });
            model.apply(ParticipationInput::Proposal {
                task: task(),
                proposal: failure(12, FailureEvidence::Originating),
            });
            assert_eq!(
                model.core.task(task()).unwrap().proposals.candidate_count(),
                2
            );
            if lease_expired {
                model.now = at(30);
            }
            let observed = model.observe(finish(true));
            assert!(has_retire(&observed));
            if lease_expired {
                assert!(observed.effects.iter().any(|effect| matches!(
                    effect,
                    ParticipationEffect::CloseExternalAdmission { .. }
                )));
            }
            let released = observed
                .effects
                .iter()
                .filter(|effect| matches!(effect, ParticipationEffect::DisposeSource { .. }))
                .count();
            assert!(released >= 1);
            if prior_cancel {
                assert_eq!(released, 2);
            }
            assert_eq!(model.final_info(20).operator_statistics(), statistics(7));
        }
    }
}

#[test]
fn the_last_retirement_requests_host_release_without_inventing_exit_in_the_group() {
    for origin in [
        ParticipationAbortOrigin::RequestOrPolicy {
            cause: AbortCause::PeerTaskFailed,
        },
        ParticipationAbortOrigin::RequestOrPolicy {
            cause: AbortCause::LeaseExpired,
        },
        ParticipationAbortOrigin::LocalLeaseExpiry,
    ] {
        let mut model = Model::new();
        let close = if origin == ParticipationAbortOrigin::LocalLeaseExpiry {
            model.now = at(30);
            model.apply(ParticipationInput::OwnerFenced)
        } else {
            model.request(
                operation(30),
                ParticipationCommand::Abort {
                    cause: origin.cause(),
                },
            )
        };
        let generation = model.core.generation();
        assert!(
            close
                .effects
                .contains(&ParticipationEffect::CloseExternalAdmission {
                    participation: participation(),
                    generation,
                    close: ParticipationClose::Abort(origin),
                })
        );
        assert!(close.effects.iter().all(|effect| !matches!(
            effect,
            ParticipationEffect::ReleaseHost { .. }
                | ParticipationEffect::PublishParticipationConvergence { .. }
        )));
        model.now = at(30);
        assert!(
            model
                .apply(ParticipationInput::Tick)
                .effects
                .iter()
                .all(|effect| {
                    !matches!(effect, ParticipationEffect::CloseExternalAdmission { .. })
                })
        );

        model.apply(ParticipationInput::ApplyTaskClose {
            task: task(),
            generation,
            intent: novarocks_worker_decisions::participation::TaskCloseIntent::Abort(
                origin.cause(),
            ),
        });
        model.other_physical_gates();
        model.physical(PhysicalFact::ActualStopped);
        let still_held = model.observe(finish(true));
        assert!(!has_retire(&still_held));
        assert!(still_held.effects.iter().all(|effect| !matches!(
            effect,
            ParticipationEffect::ReleaseHost { .. }
                | ParticipationEffect::PublishParticipationConvergence { .. }
        )));
        assert_eq!(
            model
                .core
                .handle(model.now, ParticipationInput::HostReleased, &mut model.port)
                .unwrap_err(),
            CoreError::IllegalFact,
        );

        let observed = model.physical(PhysicalFact::ResourcesConverged);
        let retire = observed
            .effects
            .iter()
            .position(|effect| matches!(effect, ParticipationEffect::RetireTask { .. }))
            .unwrap();
        let release = observed
            .effects
            .iter()
            .position(|effect| matches!(effect, ParticipationEffect::ReleaseHost { .. }))
            .unwrap();
        assert!(retire < release);
        assert!(observed.effects.iter().all(|effect| !matches!(
            effect,
            ParticipationEffect::PublishParticipationConvergence { .. }
        )));
        assert!(
            model
                .core
                .task(task())
                .unwrap()
                .convergence
                .snapshot()
                .retired()
        );

        let released = model.apply(ParticipationInput::HostReleased);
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
                close_epoch: generation,
                receipt: ParticipationConvergenceReceipt::new(
                    participation(),
                    ParticipationConvergenceVersion::FIRST,
                    ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
                ),
                abort_observation: Some(origin),
            }],
        );
        let replay = model.request(
            operation(31),
            ParticipationCommand::Abort {
                cause: AbortCause::LeaseExpired,
            },
        );
        assert!(replay.effects.iter().all(|effect| !matches!(
            effect,
            ParticipationEffect::CloseExternalAdmission { .. }
                | ParticipationEffect::PublishParticipationConvergence { .. }
        )));
    }
}

#[test]
fn cancellation_between_the_grouped_success_intent_and_exit_keeps_its_winning_conclusion() {
    let mut model = Model::new();
    model.observe(success(true));
    model.apply(ParticipationInput::Proposal {
        task: task(),
        proposal: cancel(),
    });
    model.apply(ParticipationInput::Adjudicate { task: task() });
    assert_eq!(model.core.task(task()).unwrap().state, TaskState::Canceling);
    model.complete(success(true).final_statistics);
    let record = model.core.task(task()).unwrap();
    assert_eq!(record.state, TaskState::Canceled);
    assert!(matches!(
        record.conclusion.accepted,
        Some(TaskConclusion::Terminated(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded
        )))
    ));
    assert!(!record.completion_success_pending);
    assert_eq!(model.final_info(40).operator_statistics(), statistics(7));
}

#[test]
fn oversized_final_statistics_are_rejected_before_observation_or_output_release() {
    let mut model = Model::new();
    let mut observation = success(true);
    observation.final_statistics = Some(TerminalStatistics {
        statistics: vec![
            OperatorStatistics::new(1, SafeDetail::truncating("scan"));
            novarocks_execution_types::FINAL_TASK_INFO_MAX_OPERATORS + 1
        ],
        truncated: true,
    });
    let refused = model.core.handle(
        at(0),
        ParticipationInput::TerminalObservation {
            task: task(),
            observation,
        },
        &mut model.port,
    );
    assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
    let record = model.core.task(task()).unwrap();
    assert!(!record.terminal_observation_received && !record.statistics_sealed);
    assert!(!record.output_released && !record.actual_stopped);
    assert!(record.conclusion.accepted.is_none());
}
