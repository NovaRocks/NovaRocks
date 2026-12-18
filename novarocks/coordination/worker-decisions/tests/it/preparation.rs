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

use super::fixtures::*;
use novarocks_execution_types::OperationOutcome;
use novarocks_worker_decisions::{
    creation::{AdmissionNeed, PayloadId, RequestReplyTag},
    participation::{
        ParticipationCommand, ParticipationEffect, ParticipationInput, PhysicalFact, RequestResult,
    },
};
use std::num::NonZeroU64;

#[test]
fn exact_create_replays_share_one_loader_and_reserve_the_complete_preparation_cost() {
    let mut core = core();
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
fn additional_creations_are_accepted_before_and_after_actual_exit() {
    let mut core = core();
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
        && reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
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
fn expired_creation_replies_release_each_waiter_without_canceling_the_loader() {
    let mut core = core();
    let mut port = Port::default();
    activate(&mut core, &mut port);
    core.handle_request(
        at(0),
        RequestReplyTag {
            token: NonZeroU64::new(1).unwrap(),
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
                    token: NonZeroU64::new(u64::from(n) + 2).unwrap(),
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
            token: NonZeroU64::new(100).unwrap(),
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
fn simultaneous_create_waiters_share_one_loader_and_receive_each_reply_in_order() {
    let mut core = core();
    let mut port = Port::default();
    activate(&mut core, &mut port);
    let mut requests = Vec::new();
    let mut loaders = Vec::new();
    for ordinal in 1..=65 {
        let token = NonZeroU64::new(ordinal).unwrap();
        let request = RequestReplyTag {
            token,
            operation: operation(1),
            deadline: at(30),
        };
        let step = core
            .handle_request(
                at(0),
                request,
                ParticipationCommand::Create {
                    task: task(1),
                    payload: PayloadId(ordinal),
                },
                &mut port,
            )
            .unwrap();
        assert!(step.requests.is_empty());
        for effect in step.effects {
            if let ParticipationEffect::LoadInput { task, payload, .. } = effect {
                loaders.push((task, payload));
            }
        }
        requests.push(request);
    }
    assert_eq!(loaders, [(task(1), PayloadId(1))]);
    let steps = loaded(&mut core, &mut port, 1);
    assert_eq!(
        steps
            .requests()
            .map(|reply| reply.request)
            .collect::<Vec<_>>(),
        requests
    );
    assert!(steps.requests().all(|reply| {
        reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
            && reply.body.matches(reply.result)
    }));
    assert!(core.task(task(1)).unwrap().waiting_replies.is_empty());
    assert_eq!(core.task(task(1)).unwrap().payload, PayloadId(1));
}

mod withdrawal {
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_execution_types::{
        ContentFingerprint, CredentialDomainId, CredentialEpoch, OperationOutcome,
        ParticipationRef, ParticipationState, TaskOperationId,
    };
    use novarocks_worker_decisions::{
        control::HeaderFacts,
        creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, PayloadId, RequestReplyTag},
        domain::CredentialState,
        participation::{
            CoreError, HeaderClaim, ParticipationCommand, ParticipationConfig, ParticipationCore,
            ParticipationEffect, ParticipationInput, ParticipationMaterialized, ParticipationStep,
        },
        retention::MonotonicInstant,
    };
    use std::num::NonZeroU64;
    use std::time::Duration;

    fn at(seconds: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_secs(seconds))
    }
    fn operation(value: u8) -> TaskOperationId {
        let mut bytes = [value; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        TaskOperationId::try_from_bytes(bytes).unwrap()
    }
    fn core() -> ParticipationCore {
        let mut process = [1; 16];
        process[6] = 0x70;
        process[8] = 0x80;
        let identity = ParticipationRef::new(
            QueryExecutionId::new(QueryId::new(100, 101), AttemptId::new(1).unwrap()).unwrap(),
            CoordinatorProcessId::try_from_bytes(process).unwrap(),
            WorkerProcessId::try_from_bytes(process).unwrap(),
        );
        ParticipationCore::new(
            identity,
            NonZeroU64::new(1).unwrap(),
            HeaderClaim {
                operation: operation(10),
                payload: PayloadId(30),
                semantics: HeaderFacts {
                    requires_task_catalogs: false,
                    catalog: ContentFingerprint::from_bytes([40; 16]),
                    shared_filter: ContentFingerprint::from_bytes([41; 16]),
                    identity: novarocks_execution_types::operation_identity_fingerprint(
                        &novarocks_execution_types::OperationIdentity::Background,
                    ),
                    query_options: ContentFingerprint::from_bytes([42; 16]),
                    credential_domain_id: CredentialDomainId::new(43),
                    credential_epoch: CredentialEpoch::FIRST,
                },
                elected_at: at(0),
            },
            ParticipationConfig {
                client_timeout: Duration::from_secs(30),
                metric_publish_interval: Duration::from_millis(100),
                info_max_age: Duration::from_secs(120),
            },
        )
        .unwrap()
    }

    fn command_step(
        core: &mut ParticipationCore,
        now: u64,
        token: u64,
        operation: TaskOperationId,
        command: ParticipationCommand,
    ) -> ParticipationStep {
        core.handle_request(
            at(now),
            RequestReplyTag {
                token: NonZeroU64::new(token).unwrap(),
                operation,
                deadline: at(10_000),
            },
            command,
            &mut NoAdmission,
        )
        .unwrap()
    }

    struct NoAdmission;
    impl AdmissionPort for NoAdmission {
        fn try_reserve(&mut self, _: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
            panic!("withdrawal and closing decisions cannot acquire capacity");
        }
    }
    fn step(
        core: &mut ParticipationCore,
        now: u64,
        input: ParticipationInput,
    ) -> ParticipationStep {
        core.handle(at(now), input, &mut NoAdmission).unwrap()
    }
    fn assert_decision(
        core: &ParticipationCore,
        step: &ParticipationStep,
        expected: OperationOutcome,
    ) {
        let decisions: Vec<_> = step
            .effects
            .iter()
            .filter_map(|effect| match effect {
                ParticipationEffect::HeaderDecided {
                    participation,
                    close_epoch,
                    decision,
                } => Some((*participation, *close_epoch, decision)),
                _ => None,
            })
            .collect();
        assert_eq!(decisions.len(), 1);
        let (participation, generation, decision) = decisions[0];
        assert_eq!(participation, core.identity());
        assert_eq!(generation, core.generation());
        assert_eq!(decision.state, core.state());
        assert_eq!(decision.outcome, Ok(expected));
        assert!(step.requests.is_empty());
        assert_ne!(core.state(), ParticipationState::Active);
    }

    #[test]
    fn withdrawal_preserves_the_original_lease_expiry_instead_of_a_host_guessed_terminal_verdict() {
        {
            let mut core = core();
            assert_eq!(core.current_credential(), None);
            assert_eq!(core.next_deadline(), Some(at(30)));
            step(&mut core, 30, ParticipationInput::Tick);
            assert_eq!(core.state(), ParticipationState::Aborting);

            let established = core.header();
            let returned = step(&mut core, 31, ParticipationInput::MaterializationWithdrawn);
            assert_decision(
                &core,
                &returned,
                OperationOutcome::ParticipationTerminalReceipt,
            );
            assert_eq!(core.current_credential(), None);
            assert_eq!(core.header(), established);
            assert_eq!(core.next_deadline(), Some(at(150)));
        }
    }

    #[test]
    fn release_during_preparation_is_final_across_timeout() {
        let mut core = core();
        let seen = command_step(&mut core, 1, 2, operation(2), ParticipationCommand::Release);
        assert_eq!(seen.requests.len(), 1);
        assert_eq!(core.state(), ParticipationState::Releasing);
        step(&mut core, 31, ParticipationInput::Tick);
        let returned = step(&mut core, 32, ParticipationInput::MaterializationWithdrawn);
        assert_decision(
            &core,
            &returned,
            OperationOutcome::ParticipationTerminalReceipt,
        );
        assert_eq!(core.current_credential(), None);
    }
    #[test]
    fn an_establishing_or_really_materialized_active_participation_rejects_withdrawal() {
        for materialized in [false, true] {
            let mut core = core();
            if materialized {
                let installed = step(
                    &mut core,
                    1,
                    ParticipationInput::MaterializationFinished {
                        result: Ok(ParticipationMaterialized {
                            initial_credential_resource: 700,
                        }),
                    },
                );
                assert_eq!(core.state(), ParticipationState::Active);
                assert_eq!(
                    core.current_credential(),
                    Some(CredentialState {
                        credential_domain_id: core.header().semantics.credential_domain_id,
                        epoch: core.header().semantics.credential_epoch,
                        resource: 700,
                    })
                );
                assert!(installed.effects.iter().any(|effect| matches!(
                    effect,
                    ParticipationEffect::HeaderDecided { decision, .. }
                        if decision.outcome == Ok(OperationOutcome::Accepted)
                )));
            }
            let original_credential = core.current_credential();
            if !materialized {
                assert_eq!(original_credential, None);
            }
            let original_state = core.state();
            let original_record = core.header();
            let original_deadline = core.next_deadline();
            let error = core
                .handle(
                    at(2),
                    ParticipationInput::MaterializationWithdrawn,
                    &mut NoAdmission,
                )
                .err();
            assert_eq!(error, Some(CoreError::IllegalFact));
            assert_eq!(core.current_credential(), original_credential);
            assert_eq!(core.state(), original_state);
            assert_eq!(core.header(), original_record);
            assert_eq!(core.next_deadline(), original_deadline);
        }
    }
}

mod sequences {
    use crate::fixtures::*;
    use novarocks_execution_types::CancelReason;
    use novarocks_worker_decisions::participation::{ParticipationClose, ParticipationReplyBody};

    use novarocks_execution_types::{
        AbortCause, OperationOutcome, ParticipationState, TaskConclusion, TerminationDetail,
    };
    use novarocks_worker_decisions::{
        creation::{AdmissionRefusal, PayloadId, RequestReplyTag},
        participation::{
            ParticipationCommand, ParticipationEffect, ParticipationInput, PhysicalFact,
            RequestResult,
        },
        proposal_summary::Proposal,
        retention::MonotonicInstant,
    };
    use std::{num::NonZeroU64, time::Duration};

    #[test]
    fn accepted_initial_domains_wait_for_installation_and_preserve_rollback() {
        use novarocks_execution_types::{
            ContentFingerprint, DomainConflict, DomainProgression, DomainVersion,
        };
        use novarocks_worker_decisions::{domain::TaskDomainInput, participation::TaskShape};
        let update = |n| TaskDomainInput::Filter {
            version: DomainVersion::FIRST,
            fingerprint: ContentFingerprint::from_bytes([n; 16]),
        };
        for conflict in [false, true] {
            let mut c = core();
            let mut port = Port::default();
            activate(&mut c, &mut port);
            create(&mut c, &mut port, 1);
            let initial_domains = if conflict {
                vec![update(1), update(2)]
            } else {
                vec![update(1)]
            };
            let ready = c
                .handle(
                    at(0),
                    ParticipationInput::LoadedTask {
                        task: task(1),
                        result: Ok(cost()),
                        shape: TaskShape::default(),
                        initial_domains,
                    },
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                ready.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Accepted)
            );
            let queue = ready
                .effects
                .iter()
                .position(|e| {
                    matches!(
                        e,
                        ParticipationEffect::EnqueuePreparation {
                            initial_pending: true,
                            ..
                        }
                    )
                })
                .unwrap();
            let (at_ready, projection, refusal) = ready
                .effects
                .iter()
                .enumerate()
                .find_map(|(i, e)| match e {
                    ParticipationEffect::InitialPreparationReady {
                        progressions,
                        refusal,
                        ..
                    } => Some((i, progressions, *refusal)),
                    _ => None,
                })
                .unwrap();
            assert!(queue < at_ready);
            assert!(!c.status(task(1)).unwrap().installed());
            if conflict {
                assert_eq!(refusal, Some(DomainConflict::SameTokenDifferentContent));
                assert!(projection.is_empty());
                c.handle(
                    at(1),
                    ParticipationInput::Physical {
                        task: task(1),
                        fact: PhysicalFact::PreparationExited,
                    },
                    &mut port,
                )
                .unwrap();
                assert!(!c.status(task(1)).unwrap().installed());
            } else {
                assert_eq!(refusal, None);
                assert_eq!(projection.as_slice(), [DomainProgression::Apply]);
                let pending = c
                    .apply_fixture(
                        at(1),
                        rpc(
                            operation(3),
                            ParticipationCommand::UpdateTask {
                                task: task(1),
                                payload: PayloadId(3),
                                updates: vec![update(1)],
                            },
                        ),
                        &mut port,
                    )
                    .unwrap();
                assert!(pending.requests.is_empty());
                assert!(
                    pending
                        .effects
                        .iter()
                        .any(|e| matches!(e, ParticipationEffect::WaitTaskDomain { .. }))
                );
                let installed = c
                    .handle(
                        at(2),
                        ParticipationInput::InstalledTask {
                            task: task(1),
                            initial_queued: vec![None],
                            split_progress: Default::default(),
                        },
                        &mut port,
                    )
                    .unwrap();
                assert!(c.status(task(1)).unwrap().installed());
                assert!(installed.effects.iter().any(|e| matches!(
                    e,
                    ParticipationEffect::ApplyTaskDomains { progressions, .. }
                        if progressions.as_slice() == [DomainProgression::Idempotent]
                )));
            }
        }
    }
    #[test]
    fn all_and_partial_refusal_leave_the_original_participation_responsible() {
        for all in [true, false] {
            let mut c = core();
            let mut port = Port::default();
            activate(&mut c, &mut port);
            for n in [1, 2] {
                create(&mut c, &mut port, n);
                let rejected = all || n == 2;
                port.reject = rejected.then_some(OperationOutcome::ResourceExhausted);
                let step = loaded(&mut c, &mut port, n);
                assert_eq!(
                    step.requests().next().unwrap().result,
                    RequestResult::Outcome(if rejected {
                        OperationOutcome::ResourceExhausted
                    } else {
                        OperationOutcome::Accepted
                    })
                );
                assert_eq!(
                    step.iter()
                        .any(|e| matches!(e, ParticipationEffect::EnqueuePreparation { .. })),
                    !rejected
                );
                assert_eq!(c.status(task(n.into())).is_some(), !rejected);
            }
            assert_eq!(c.state(), ParticipationState::Active);
            let closing = c
                .apply_fixture(
                    at(1),
                    rpc(
                        operation(4),
                        ParticipationCommand::Abort {
                            cause: AbortCause::QueryFailed,
                        },
                    ),
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                closing.requests[0].result,
                RequestResult::Outcome(OperationOutcome::Accepted)
            );
            assert!(
                !closing
                    .effects
                    .iter()
                    .any(|e| matches!(e, ParticipationEffect::ReleaseHost { .. }))
            );
            assert_eq!(
                closing
                    .effects
                    .iter()
                    .any(|e| matches!(e, ParticipationEffect::SealRuntimeFilters { .. })),
                all
            );
        }
    }

    #[test]
    fn release_waits_for_each_physical_fact_and_for_actual_host_release() {
        let mut core = core();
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
        let closing = core
            .apply_fixture(
                at(0),
                rpc(operation(6), ParticipationCommand::Release),
                &mut port,
            )
            .unwrap();
        assert!(
            closing
                .effects
                .contains(&ParticipationEffect::CloseExternalAdmission {
                    participation: participation(),
                    generation: core.generation(),
                    close: ParticipationClose::Release,
                })
        );
        assert_eq!(
            closing.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert!(
            closing
                .effects
                .iter()
                .any(|e| matches!(e, ParticipationEffect::SealRuntimeFilters { .. }))
        );
        let sealed = core
            .handle(
                at(0),
                ParticipationInput::RuntimeFiltersSealed {
                    participation: participation(),
                },
                &mut port,
            )
            .unwrap();
        assert!(
            !sealed
                .effects
                .iter()
                .any(|e| matches!(e, ParticipationEffect::ReleaseHost { .. }))
        );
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
            RequestResult::Outcome(OperationOutcome::ParticipationTerminalReceipt)
        );
        assert_eq!(
            original.body.as_ref(),
            &ParticipationReplyBody::Release {
                participation: participation(),
                release: novarocks_execution_types::ReleaseOutcome::AlreadyTerminal,
                state: ParticipationState::Releasing,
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
        let releasing = &exited;
        assert!(
            releasing
                .effects
                .iter()
                .any(|e| matches!(e, ParticipationEffect::ReleaseHost { .. }))
        );
        assert!(releasing.requests.is_empty());
        let released = core
            .handle(at(0), ParticipationInput::HostReleased, &mut port)
            .unwrap();
        assert_eq!(core.state(), ParticipationState::TerminalRetained);
        assert!(released.requests.is_empty());
        assert_eq!(
            released.effects,
            vec![ParticipationEffect::LocalHostReleased {
                participation: participation(),
                close_epoch: core.generation(),
                abort_observation: None
            }]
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
        let waiting_token = NonZeroU64::new(9_000_010).unwrap();
        let waiting_read = RequestReplyTag {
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
                    command:
                        novarocks_worker_decisions::participation::TaskReadCommand::FinalInfo {
                            stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
                        },
                },
                &mut port,
            )
            .unwrap();
        assert!(
            waiting.requests.is_empty() && waiting.effects.is_empty(),
            "a decided Task still waits for the actual read seal"
        );
        core.handle(
            at(1),
            ParticipationInput::ExecutionCustodyRetired {
                participation: participation(),
                close_epoch: core.generation(),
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
        }
        let retained_token = NonZeroU64::new(9_000_011).unwrap();
        let retained_read = RequestReplyTag {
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
        let cancel_token = NonZeroU64::new(9_000_012).unwrap();
        let cancel_request = RequestReplyTag {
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
                },
                &mut port,
            )
            .unwrap();
        assert!(duplicate.effects.is_empty());
        assert_eq!(core.next_deadline(), Some(at(120)));
        assert!(
            core.handle(at(119), ParticipationInput::Tick, &mut port)
                .unwrap()
                .effects
                .is_empty()
        );
        let expired = core
            .handle(at(120), ParticipationInput::Tick, &mut port)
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
                stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
            },
            ParticipationCommand::GetDynamicFilters {
                task: task(1),
                acknowledged: None,
            },
            ParticipationCommand::Subscribe {
                generation: 7,
                resume_revision: 0,
            },
            ParticipationCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
            ParticipationCommand::Release,
            ParticipationCommand::InspectTaskUpdate { task: task(1) },
        ]
    }

    #[test]
    fn abort_predecessor_is_applied_before_a_late_loader_result() {
        let mut core = core();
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
                | ParticipationEffect::LocalTaskProgress { .. }
        )));
        assert!(core.status(task(1)).is_none());
        assert!(effects.requests().any(|reply| reply.request.token
            == port.request_token(operation(1))
            && reply.result
                == RequestResult::Outcome(OperationOutcome::ParticipationTerminalReceipt)
            && reply.body.matches(reply.result)));
        assert!(!core.task(task(1)).unwrap().loader_exited);
        assert!(
            !effects
                .iter()
                .any(|e| matches!(e, ParticipationEffect::RetireTask { .. }))
        );
        for input in [
            ParticipationInput::ApplyTaskClose {
                task: task(1),
                generation: NonZeroU64::new(2).unwrap(),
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
                    | ParticipationEffect::LocalTaskProgress { .. }
            )));
        }
        assert!(core.status(task(1)).is_none());
    }
    #[test]
    fn absolute_request_deadline_settles_only_reply_and_keeps_accepted_loader_owned() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        let request = RequestReplyTag {
            token: NonZeroU64::new(1).unwrap(),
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
        let mut core = core();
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
                    token: NonZeroU64::new(1).unwrap(),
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
                    token: NonZeroU64::new(token).unwrap(),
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
        let replies = ready.requests;
        assert_eq!(replies.len(), 2);
        assert_eq!(
            replies
                .iter()
                .map(|reply| reply.request.token)
                .collect::<Vec<_>>(),
            vec![NonZeroU64::new(2).unwrap(), NonZeroU64::new(3).unwrap()],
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
    fn preparation_publication_hold_defers_runtime_exit_without_requiring_the_normal_tail_to_exit()
    {
        use novarocks_worker_decisions::participation::PreparationExitOwner;
        let mut core = core();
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
                .any(|effect| matches!(effect, ParticipationEffect::LocalTaskProgress { .. }))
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
            let mut core = core();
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
        let mut core = core();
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
    fn pending_task_close_cuts_do_not_keep_an_unhandled_metric_timer_due() {
        use novarocks_execution_types::TaskResourceFacts;
        let mut core = core();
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
            token: NonZeroU64::new(77).unwrap(),
            operation: operation(8),
            deadline: at(5),
        };
        let scheduled = core
            .handle_request(
                at(0),
                request,
                ParticipationCommand::Abort {
                    cause: AbortCause::QueryFailed,
                },
                &mut port,
            )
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
            Some(at(120)),
            "only the original retention horizon remains"
        );
        assert_eq!(
            core.task(task(1)).unwrap().applied_close_generation,
            NonZeroU64::new(1).unwrap()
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
        assert!(applied.requests.is_empty());
        assert_eq!(scheduled.requests.len(), 1);
        assert_eq!(scheduled.requests[0].request, request);
        assert_eq!(
            scheduled.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert_eq!(
            core.task(task(1)).unwrap().applied_close_generation,
            close_generation
        );
        assert_eq!(core.next_deadline(), Some(at(120)));
    }
    #[test]
    fn a_creation_wait_position_survives_until_its_last_real_reply_token_exits() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        for (token, deadline) in [(1, 1), (2, 10)] {
            core.handle_request(
                at(0),
                RequestReplyTag {
                    token: NonZeroU64::new(token).unwrap(),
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
        assert_eq!(
            expired.requests[0].request.token,
            NonZeroU64::new(1).unwrap()
        );
        assert!(
            core.task(task(1))
                .unwrap()
                .waiting_replies
                .contains(&NonZeroU64::new(2).unwrap())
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
        assert_eq!(ready.requests[0].request.token, NonZeroU64::new(2).unwrap());
        assert_eq!(
            ready.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Accepted)
        );
        assert!(core.task(task(1)).unwrap().waiting_replies.is_empty());
        assert_eq!(port.calls.len(), 1);
    }
    #[test]
    fn typed_admission_refusal_survives_loader_exit_and_exact_entity_replay() {
        use novarocks_worker_decisions::participation::DomainRefusal;
        let refusal = typed_resource_refusal();
        let AdmissionRefusal::Domain(outcome, failure) = refusal.clone() else {
            unreachable!();
        };
        let expected = DomainRefusal { outcome, failure };
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        core.handle_request(
            at(0),
            RequestReplyTag {
                token: NonZeroU64::new(1).unwrap(),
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
        assert_domain_reply(&rejected.requests, NonZeroU64::new(1).unwrap(), &refusal);
        assert_eq!(
            rejected.requests[0].result,
            RequestResult::Outcome(outcome.outcome())
        );
        assert!(!rejected.effects.iter().any(|effect| matches!(
            effect,
            ParticipationEffect::EnqueuePreparation { .. }
                | ParticipationEffect::RetireTask { .. }
                | ParticipationEffect::PublishTask { .. }
                | ParticipationEffect::LocalTaskProgress { .. }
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
                        token: NonZeroU64::new(token).unwrap(),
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
                NonZeroU64::new(token).unwrap()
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
        let mut core = core();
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
    fn unrepresentable_input_size_refuses_only_the_overflowing_creation() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        loaded(&mut core, &mut port, 1);
        create(&mut core, &mut port, 2);
        let mut oversized = cost();
        oversized.input_retained_bytes = u64::MAX;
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
        assert!(full.requests().any(|reply| reply.request.token
            == port.request_token(operation(3))
            && reply.result == RequestResult::Outcome(OperationOutcome::Accepted)
            && reply.body.matches(reply.result)));
    }
    #[test]
    fn actual_storage_refusal_preserves_resource_exhaustion_without_enqueuing() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        port.reject = Some(OperationOutcome::ResourceExhausted);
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
            OperationOutcome::ResourceExhausted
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
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        // The earlier issued role 10 belongs to another source. Runtime fairness
        // may consume role 20 first; neither token has been retired or reused.
        for (token, op, number) in [(20, 1, 1), (10, 2, 2)] {
            let step = core
                .handle_request(
                    at(0),
                    RequestReplyTag {
                        token: NonZeroU64::new(token).unwrap(),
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
                    token: NonZeroU64::new(20).unwrap(),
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
                    token: NonZeroU64::new(30).unwrap(),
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
        assert_eq!(replies[0].request.token, NonZeroU64::new(20).unwrap());
        assert_eq!(replies[1].request.token, NonZeroU64::new(10).unwrap());
        assert_eq!(replies[2].request.token, NonZeroU64::new(30).unwrap());
        assert_eq!(replies[2].request.operation, operation(4));
        assert_eq!(
            replies[2].result,
            RequestResult::Outcome(OperationOutcome::Accepted),
            "the independent third loader is also accepted"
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
}
mod terminal_observation {
    use crate::fixtures::terminal::*;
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
    fn the_last_retirement_requests_host_release_without_inventing_exit_in_the_group() {
        for origin in [
            ParticipationAbortOrigin::RequestOrPolicy {
                cause: AbortCause::PeerTaskFailed,
            },
            ParticipationAbortOrigin::RequestOrPolicy {
                cause: AbortCause::Abandoned,
            },
            ParticipationAbortOrigin::LocalAbandonment,
        ] {
            let mut model = Model::new();
            let close = if origin == ParticipationAbortOrigin::LocalAbandonment {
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
            assert!(
                close
                    .effects
                    .iter()
                    .all(|effect| !matches!(effect, ParticipationEffect::ReleaseHost { .. }))
            );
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
            model.apply(ParticipationInput::RuntimeFiltersSealed {
                participation: participation(),
            });
            let still_held = model.observe(finish(true));
            assert!(!has_retire(&still_held));
            assert!(
                still_held
                    .effects
                    .iter()
                    .all(|effect| !matches!(effect, ParticipationEffect::ReleaseHost { .. }))
            );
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
                released.effects,
                vec![ParticipationEffect::LocalHostReleased {
                    participation: participation(),
                    close_epoch: model.core.generation(),
                    abort_observation: Some(origin)
                }]
            );
            assert_eq!(model.core.close(), Some(ParticipationClose::Abort(origin)));
            let replay = model.request(
                operation(31),
                ParticipationCommand::Abort {
                    cause: AbortCause::Abandoned,
                },
            );
            assert!(replay.effects.iter().all(|effect| !matches!(
                effect,
                ParticipationEffect::CloseExternalAdmission { .. }
            )));
        }
    }
}
