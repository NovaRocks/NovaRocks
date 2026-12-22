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
    node_execution::{
        NodeExecutionCommand, NodeExecutionEffect, NodeExecutionInput, PhysicalFact, RequestResult,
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
            NodeExecutionCommand::Create {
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
            .filter(|e| matches!(e, NodeExecutionEffect::EnqueuePreparation { .. }))
            .count(),
        1
    );
    let published = effects
        .iter()
        .position(|e| matches!(e, NodeExecutionEffect::PublishTask { .. }))
        .unwrap();
    let enqueue = effects
        .iter()
        .position(|effect| matches!(effect, NodeExecutionEffect::EnqueuePreparation { .. }))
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
                .any(|effect| matches!(effect, NodeExecutionEffect::EnqueuePreparation { .. }))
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
        NodeExecutionInput::Installed { task: task(1) },
        &mut port,
    )
    .unwrap();
    core.handle(
        at(0),
        NodeExecutionInput::Physical {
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
        NodeExecutionInput::Physical {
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
        NodeExecutionCommand::Create {
            task: task(1),
            payload: PayloadId(1),
        },
        &mut port,
    )
    .unwrap();
    core.handle(at(1), NodeExecutionInput::Tick, &mut port)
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
                NodeExecutionCommand::Create {
                    task: task(1),
                    payload: PayloadId(99),
                },
                &mut port,
            )
            .unwrap();
        assert!(admitted.requests.is_empty());
        core.handle(at(now + 1), NodeExecutionInput::Tick, &mut port)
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
        NodeExecutionCommand::Create {
            task: task(1),
            payload: PayloadId(99),
        },
        &mut port,
    )
    .unwrap();
    let loaded = core
        .handle(
            at(20),
            NodeExecutionInput::Loaded {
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
                NodeExecutionCommand::Create {
                    task: task(1),
                    payload: PayloadId(ordinal),
                },
                &mut port,
            )
            .unwrap();
        assert!(step.requests.is_empty());
        for effect in step.effects {
            if let NodeExecutionEffect::LoadInput { task, payload, .. } = effect {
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
        ContentFingerprint, CredentialDomainId, CredentialEpoch, NodeExecutionRef,
        NodeExecutionState, OperationOutcome, TaskOperationId,
    };
    use novarocks_worker_decisions::{
        control::HeaderFacts,
        creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, PayloadId, RequestReplyTag},
        domain::CredentialState,
        node_execution::{
            CoreError, HeaderClaim, NodeExecutionCommand, NodeExecutionConfig, NodeExecutionCore,
            NodeExecutionEffect, NodeExecutionInput, NodeExecutionMaterialized, NodeExecutionStep,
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
    fn core() -> NodeExecutionCore {
        let mut process = [1; 16];
        process[6] = 0x70;
        process[8] = 0x80;
        let identity = NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(100, 101), AttemptId::new(1).unwrap()).unwrap(),
            CoordinatorProcessId::try_from_bytes(process).unwrap(),
            WorkerProcessId::try_from_bytes(process).unwrap(),
        );
        NodeExecutionCore::new(
            identity,
            NonZeroU64::new(1).unwrap(),
            HeaderClaim {
                operation: operation(10),
                payload: PayloadId(30),
                semantics: HeaderFacts {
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
            NodeExecutionConfig {
                client_timeout: Duration::from_secs(30),
                metric_publish_interval: Duration::from_millis(100),
                info_max_age: Duration::from_secs(120),
            },
        )
        .unwrap()
    }

    fn command_step(
        core: &mut NodeExecutionCore,
        now: u64,
        token: u64,
        operation: TaskOperationId,
        command: NodeExecutionCommand,
    ) -> NodeExecutionStep {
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
        core: &mut NodeExecutionCore,
        now: u64,
        input: NodeExecutionInput,
    ) -> NodeExecutionStep {
        core.handle(at(now), input, &mut NoAdmission).unwrap()
    }
    fn assert_decision(
        core: &NodeExecutionCore,
        step: &NodeExecutionStep,
        expected: OperationOutcome,
    ) {
        let decisions: Vec<_> = step
            .effects
            .iter()
            .filter_map(|effect| match effect {
                NodeExecutionEffect::HeaderDecided {
                    node_execution,
                    close_epoch,
                    decision,
                } => Some((*node_execution, *close_epoch, decision)),
                _ => None,
            })
            .collect();
        assert_eq!(decisions.len(), 1);
        let (node_execution, generation, decision) = decisions[0];
        assert_eq!(node_execution, core.identity());
        assert_eq!(generation, core.generation());
        assert_eq!(decision.state, core.state());
        assert_eq!(decision.outcome, Ok(expected));
        assert!(step.requests.is_empty());
        assert_ne!(core.state(), NodeExecutionState::Active);
    }

    #[test]
    fn withdrawal_preserves_the_original_lease_expiry_instead_of_a_host_guessed_terminal_verdict() {
        {
            let mut core = core();
            assert_eq!(core.current_credential(), None);
            assert_eq!(core.next_deadline(), Some(at(30)));
            step(&mut core, 30, NodeExecutionInput::Tick);
            assert_eq!(core.state(), NodeExecutionState::Aborting);

            let established = core.header();
            let returned = step(&mut core, 31, NodeExecutionInput::MaterializationWithdrawn);
            assert_decision(
                &core,
                &returned,
                OperationOutcome::NodeExecutionTerminalReceipt,
            );
            assert_eq!(core.current_credential(), None);
            assert_eq!(core.header(), established);
            assert_eq!(core.next_deadline(), Some(at(150)));
        }
    }

    #[test]
    fn release_during_preparation_is_final_across_timeout() {
        let mut core = core();
        let seen = command_step(&mut core, 1, 2, operation(2), NodeExecutionCommand::Release);
        assert_eq!(seen.requests.len(), 1);
        assert_eq!(core.state(), NodeExecutionState::Releasing);
        step(&mut core, 31, NodeExecutionInput::Tick);
        let returned = step(&mut core, 32, NodeExecutionInput::MaterializationWithdrawn);
        assert_decision(
            &core,
            &returned,
            OperationOutcome::NodeExecutionTerminalReceipt,
        );
        assert_eq!(core.current_credential(), None);
    }
    #[test]
    fn an_establishing_or_really_materialized_active_node_execution_rejects_withdrawal() {
        for materialized in [false, true] {
            let mut core = core();
            if materialized {
                let installed = step(
                    &mut core,
                    1,
                    NodeExecutionInput::MaterializationFinished {
                        result: Ok(NodeExecutionMaterialized {
                            initial_credential_resource: 700,
                        }),
                    },
                );
                assert_eq!(core.state(), NodeExecutionState::Active);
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
                    NodeExecutionEffect::HeaderDecided { decision, .. }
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
                    NodeExecutionInput::MaterializationWithdrawn,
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
    use novarocks_worker_decisions::node_execution::{
        NodeExecutionAcknowledgement, NodeExecutionClose, NodeExecutionReplyBody,
    };

    use novarocks_execution_types::{
        AbortCause, NodeExecutionState, OperationOutcome, TaskConclusion, TerminationDetail,
    };
    use novarocks_worker_decisions::{
        creation::{AdmissionRefusal, PayloadId, RequestReplyTag},
        node_execution::{
            NodeExecutionCommand, NodeExecutionEffect, NodeExecutionInput, PhysicalFact,
            RequestResult,
        },
        proposal_summary::Proposal,
        retention::MonotonicInstant,
    };
    use std::{num::NonZeroU64, time::Duration};

    #[test]
    fn acceptance_allows_cancellation_but_only_installation_allows_updates() {
        use novarocks_execution_types::{ContentFingerprint, DomainVersion};
        use novarocks_worker_decisions::{domain::TaskDomainInput, node_execution::TaskShape};
        let update = |n| TaskDomainInput::Filter {
            version: DomainVersion::FIRST,
            fingerprint: ContentFingerprint::from_bytes([n; 16]),
        };
        for canceled in [false, true] {
            let mut c = core();
            let mut port = Port::default();
            activate(&mut c, &mut port);
            create(&mut c, &mut port, 1);
            let cancel = || NodeExecutionCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            };
            let early = c
                .apply_fixture(at(0), rpc(operation(2), cancel()), &mut port)
                .unwrap();
            assert_eq!(
                early.requests[0].result,
                RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
            );
            let ready = c
                .handle(
                    at(0),
                    NodeExecutionInput::LoadedTask {
                        task: task(1),
                        result: Ok(cost()),
                        shape: TaskShape::default(),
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
                .position(|e| matches!(e, NodeExecutionEffect::EnqueuePreparation { .. }))
                .unwrap();
            let published = ready
                .effects
                .iter()
                .position(|e| {
                    matches!(
                        e,
                        NodeExecutionEffect::PublishTask {
                            installed: false,
                            ..
                        }
                    )
                })
                .unwrap();
            assert!(published < queue);
            assert!(!c.status(task(1)).unwrap().installed());
            let pending = c
                .apply_fixture(
                    at(1),
                    rpc(
                        operation(3),
                        NodeExecutionCommand::UpdateTask {
                            task: task(1),
                            payload: PayloadId(3),
                            update: update(1),
                        },
                    ),
                    &mut port,
                )
                .unwrap();
            assert_eq!(
                pending.requests[0].result,
                RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
            );
            assert!(pending.effects.iter().all(|e| !matches!(
                e,
                NodeExecutionEffect::WaitTaskDomain { .. }
                    | NodeExecutionEffect::ApplyTaskDomain { .. }
            )));
            if canceled {
                let accepted = c
                    .apply_fixture(at(2), rpc(operation(4), cancel()), &mut port)
                    .unwrap();
                assert_eq!(
                    accepted.requests[0].result,
                    RequestResult::Outcome(OperationOutcome::Accepted)
                );
                let late = c
                    .handle(
                        at(2),
                        NodeExecutionInput::InstalledTask {
                            withdrawable_edges: Default::default(),
                            task: task(1),
                            split_progress: Default::default(),
                        },
                        &mut port,
                    )
                    .unwrap();
                assert!(late.effects.iter().all(|e| !matches!(
                    e,
                    NodeExecutionEffect::PublishTask {
                        installed: true,
                        ..
                    }
                )));
                assert!(!c.status(task(1)).unwrap().installed());
                continue;
            }
            let installed = c
                .handle(
                    at(2),
                    NodeExecutionInput::InstalledTask {
                        withdrawable_edges: Default::default(),
                        task: task(1),
                        split_progress: Default::default(),
                    },
                    &mut port,
                )
                .unwrap();
            assert!(c.status(task(1)).unwrap().installed());
            assert!(installed.effects.iter().any(|e| matches!(
                e,
                NodeExecutionEffect::PublishTask {
                    installed: true,
                    ..
                }
            )));
            let accepted = c
                .apply_fixture(
                    at(3),
                    rpc(
                        operation(4),
                        NodeExecutionCommand::UpdateTask {
                            task: task(1),
                            payload: PayloadId(4),
                            update: update(1),
                        },
                    ),
                    &mut port,
                )
                .unwrap();
            assert!(accepted.effects.iter().any(|e| matches!(e,
                NodeExecutionEffect::ApplyTaskDomain{change,..} if **change==update(1)
            )));
        }
    }
    #[test]
    fn all_and_partial_refusal_leave_the_original_node_execution_responsible() {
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
                        .any(|e| matches!(e, NodeExecutionEffect::EnqueuePreparation { .. })),
                    !rejected
                );
                assert_eq!(c.status(task(n.into())).is_some(), !rejected);
            }
            assert_eq!(c.state(), NodeExecutionState::Active);
            let closing = c
                .apply_fixture(
                    at(1),
                    rpc(
                        operation(4),
                        NodeExecutionCommand::Abort {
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
                    .any(|e| matches!(e, NodeExecutionEffect::ReleaseHost { .. }))
            );
            assert_eq!(
                closing
                    .effects
                    .iter()
                    .any(|e| matches!(e, NodeExecutionEffect::SealRuntimeFilters { .. })),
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
            NodeExecutionInput::Proposal {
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
            NodeExecutionInput::Adjudicate { task: task(1) },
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
                NodeExecutionInput::Physical {
                    task: task(1),
                    fact,
                },
                &mut port,
            )
            .unwrap();
        }
        core.handle(
            at(0),
            NodeExecutionInput::Finish { task: task(1) },
            &mut port,
        )
        .unwrap();
        let closing = core
            .apply_fixture(
                at(0),
                rpc(operation(6), NodeExecutionCommand::Release),
                &mut port,
            )
            .unwrap();
        assert!(
            closing
                .effects
                .contains(&NodeExecutionEffect::CloseExternalAdmission {
                    node_execution: node_execution(),
                    generation: core.generation(),
                    close: NodeExecutionClose::Release,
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
                .any(|e| matches!(e, NodeExecutionEffect::SealRuntimeFilters { .. }))
        );
        let sealed = core
            .handle(
                at(0),
                NodeExecutionInput::RuntimeFiltersSealed {
                    node_execution: node_execution(),
                },
                &mut port,
            )
            .unwrap();
        assert!(
            !sealed
                .effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::ReleaseHost { .. }))
        );
        let refused = core
            .apply_fixture(
                at(0),
                rpc(operation(7), NodeExecutionCommand::Release),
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
            RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
        );
        assert_eq!(
            original.body.as_ref(),
            &NodeExecutionReplyBody::NodeExecution(NodeExecutionAcknowledgement {
                outcome: novarocks_execution_types::OperationOutcome::NodeExecutionTerminalReceipt,
                receipt: std::sync::Arc::new(novarocks_execution_types::NodeExecutionReceipt::new(
                    node_execution(),
                    NodeExecutionState::Releasing
                ))
            })
        );
        let exited = core
            .handle(
                at(0),
                NodeExecutionInput::Physical {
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
                .any(|e| matches!(e, NodeExecutionEffect::RetireTask { .. }))
        );
        let releasing = &exited;
        assert!(
            releasing
                .effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::ReleaseHost { .. }))
        );
        assert!(releasing.requests.is_empty());
        let released = core
            .handle(at(0), NodeExecutionInput::HostReleased, &mut port)
            .unwrap();
        assert_eq!(core.state(), NodeExecutionState::TerminalRetained);
        assert!(released.requests.is_empty());
        assert_eq!(
            released.effects,
            vec![NodeExecutionEffect::LocalHostReleased {
                node_execution: node_execution(),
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
            OperationOutcome::NodeExecutionTerminalReceipt,
            OperationOutcome::NodeExecutionTerminalReceipt,
            OperationOutcome::Idempotent,
            OperationOutcome::Idempotent,
            OperationOutcome::Accepted,
            OperationOutcome::NodeExecutionTerminalReceipt,
            OperationOutcome::NodeExecutionTerminalReceipt,
            OperationOutcome::NodeExecutionTerminalReceipt,
        ];
        let mut bodies = Vec::new();
        for (index, command) in terminal_node_execution_commands().into_iter().enumerate() {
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
            NodeExecutionInput::TaskExecutionCustodyRetired {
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
            "Task custody does not prove original NodeExecution custody exit"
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
                NodeExecutionCommand::AwaitTaskReadSeal {
                    task: task(1),
                    command:
                        novarocks_worker_decisions::node_execution::TaskReadCommand::FinalInfo {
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
            NodeExecutionInput::ExecutionCustodyRetired {
                node_execution: node_execution(),
                close_epoch: core.generation(),
            },
            &mut port,
        )
        .unwrap();
        assert!(core.is_compact_retained());
        for (index, command) in terminal_node_execution_commands().into_iter().enumerate() {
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
                NodeExecutionReplyBody::FinalInfo(original),
                NodeExecutionReplyBody::FinalInfo(same),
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
                NodeExecutionCommand::AwaitTaskReadSeal {
                    task: task(1),
                    command:
                        novarocks_worker_decisions::node_execution::TaskReadCommand::DynamicFilters {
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
                NodeExecutionInput::ResumeTaskRead {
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
                NodeExecutionCommand::AwaitTaskReadSeal {
                    task: task(1),
                    command: novarocks_worker_decisions::node_execution::TaskReadCommand::Cancel {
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
                NodeExecutionInput::ResumeTaskRead {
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
            NodeExecutionReplyBody::Task { outcome: OperationOutcome::Accepted, status }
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
            .handle(at(2), NodeExecutionInput::Tick, &mut port)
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
                NodeExecutionInput::ResumeTaskRead {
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
                NodeExecutionInput::ExecutionCustodyRetired {
                    node_execution: node_execution(),
                    close_epoch: core.generation(),
                },
                &mut port,
            )
            .unwrap();
        assert!(duplicate.effects.is_empty());
        assert_eq!(core.next_deadline(), Some(at(120)));
        assert!(
            core.handle(at(119), NodeExecutionInput::Tick, &mut port)
                .unwrap()
                .effects
                .is_empty()
        );
        let expired = core
            .handle(at(120), NodeExecutionInput::Tick, &mut port)
            .unwrap();
        assert_eq!(
            expired.effects,
            vec![NodeExecutionEffect::Expired {
                decision: core.close().unwrap(),
                node_execution: node_execution(),
                close_epoch: core.generation()
            }]
        );
        assert!(
            core.handle(at(121), NodeExecutionInput::Tick, &mut port)
                .unwrap()
                .effects
                .is_empty()
        );
        let gone = core
            .apply_fixture(
                at(121),
                rpc(operation(150), NodeExecutionCommand::Release),
                &mut port,
            )
            .unwrap();
        let reply = gone
            .requests
            .iter()
            .find(|reply| reply.request.token == port.request_token(operation(150)))
            .unwrap();
        assert_eq!(
            reply.body.as_ref(),
            &NodeExecutionReplyBody::NodeExecution(NodeExecutionAcknowledgement {
                outcome: OperationOutcome::Gone,
                receipt: std::sync::Arc::new(novarocks_execution_types::NodeExecutionReceipt::new(
                    node_execution(),
                    NodeExecutionState::Gone
                ))
            })
        );
    }
    fn terminal_node_execution_commands() -> Vec<NodeExecutionCommand> {
        vec![
            NodeExecutionCommand::Create {
                task: task(1),
                payload: PayloadId(99),
            },
            NodeExecutionCommand::InspectCreation { task: task(1) },
            NodeExecutionCommand::Cancel {
                task: task(1),
                reason: CancelReason::UpstreamNoLongerNeeded,
            },
            NodeExecutionCommand::UpdateTask {
                task: task(1),
                payload: PayloadId(99),
                update: novarocks_worker_decisions::domain::TaskDomainInput::Filter {
                    version: novarocks_execution_types::DomainVersion::FIRST,
                    fingerprint: novarocks_execution_types::ContentFingerprint::from_bytes([7; 16]),
                },
            },
            NodeExecutionCommand::UpdateNodeExecution {
                payload: PayloadId(99),
                update: novarocks_worker_decisions::domain::NodeExecutionDomainInput::Filter {
                    version: novarocks_execution_types::DomainVersion::FIRST,
                    fingerprint: novarocks_execution_types::ContentFingerprint::from_bytes([2; 16]),
                },
            },
            NodeExecutionCommand::GetFinalInfo {
                task: task(1),
                stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
            },
            NodeExecutionCommand::GetDynamicFilters {
                task: task(1),
                acknowledged: None,
            },
            NodeExecutionCommand::Subscribe {
                generation: 7,
                resume_revision: 0,
            },
            NodeExecutionCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
            NodeExecutionCommand::Release,
            NodeExecutionCommand::InspectTaskUpdate { task: task(1) },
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
                NodeExecutionCommand::Abort {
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
                .any(|effect| matches!(effect, NodeExecutionEffect::CancelLoader { .. })),
            "only the Task's ordered close cut cancels its loader"
        );
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            NodeExecutionEffect::PublishTask { .. }
                | NodeExecutionEffect::PublishConclusion { .. }
                | NodeExecutionEffect::LocalTaskProgress { .. }
        )));
        assert!(core.status(task(1)).is_none());
        assert!(effects.requests().any(|reply| reply.request.token
            == port.request_token(operation(1))
            && reply.result
                == RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
            && reply.body.matches(reply.result)));
        assert!(!core.task(task(1)).unwrap().loader_exited);
        assert!(
            !effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::RetireTask { .. }))
        );
        for input in [
            NodeExecutionInput::ApplyTaskClose {
                task: task(1),
                generation: NonZeroU64::new(2).unwrap(),
                intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
                    novarocks_execution_types::AbortCause::QueryFailed,
                ),
            },
            NodeExecutionInput::Physical {
                task: task(1),
                fact: PhysicalFact::LoaderExited,
            },
        ] {
            let step = core.handle(at(0), input, &mut port).unwrap();
            assert!(!step.effects.iter().any(|effect| matches!(
                effect,
                NodeExecutionEffect::PublishTask { .. }
                    | NodeExecutionEffect::PublishConclusion { .. }
                    | NodeExecutionEffect::LocalTaskProgress { .. }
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
                NodeExecutionCommand::Create {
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
            .handle(at(2), NodeExecutionInput::Tick, &mut port)
            .unwrap();
        assert_eq!(timeout.requests.len(), 1);
        assert_eq!(timeout.requests[0].request, request);
        assert_eq!(
            timeout.requests[0].result,
            RequestResult::TimeoutWhileAccepted
        );
        assert_eq!(core.state(), NodeExecutionState::Active);
        assert!(!core.task(task(1)).unwrap().loader_exited);
        assert!(
            !timeout
                .effects
                .iter()
                .any(|effect| matches!(effect, NodeExecutionEffect::RetireTask { .. }))
        );
        let loaded = core
            .handle(
                at(3),
                NodeExecutionInput::Loaded {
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
        let command = || NodeExecutionCommand::Create {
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
                NodeExecutionInput::Loaded {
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
        use novarocks_worker_decisions::node_execution::PreparationExitOwner;
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        loaded(&mut core, &mut port, 1);
        core.handle(
            at(0),
            NodeExecutionInput::PreparationExitHold {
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
                NodeExecutionInput::Physical {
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
                NodeExecutionInput::PreparationExitHold {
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
                .any(|effect| matches!(effect, NodeExecutionEffect::LocalTaskProgress { .. }))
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
                    NodeExecutionInput::Installed { task: task(1) },
                    &mut port,
                )
                .unwrap();
            }
            core.handle(
                at(1),
                NodeExecutionInput::PreparationBodyFailure {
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
                NodeExecutionInput::Physical {
                    task: task(1),
                    fact: PhysicalFact::ResourcesConverged
                },
                &mut port
            )
            .unwrap_err(),
            novarocks_worker_decisions::node_execution::CoreError::IllegalFact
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
                NodeExecutionInput::Metrics {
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
                NodeExecutionCommand::Abort {
                    cause: AbortCause::QueryFailed,
                },
                &mut port,
            )
            .unwrap();
        let close_generation = scheduled
            .effects
            .iter()
            .find_map(|effect| match effect {
                NodeExecutionEffect::ApplyTaskClose {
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
            .handle(due, NodeExecutionInput::Tick, &mut port)
            .unwrap();
        assert!(
            tick.effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::PublishMetrics { .. }))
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
                NodeExecutionInput::ApplyTaskClose {
                    task: task(1),
                    generation: close_generation,
                    intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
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
                NodeExecutionCommand::Create {
                    task: task(1),
                    payload: PayloadId(1),
                },
                &mut port,
            )
            .unwrap();
        }
        let expired = core
            .handle(at(1), NodeExecutionInput::Tick, &mut port)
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
                NodeExecutionInput::Loaded {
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
        use novarocks_worker_decisions::node_execution::DomainRefusal;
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
            NodeExecutionCommand::Create {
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
                NodeExecutionInput::Loaded {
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
            NodeExecutionEffect::EnqueuePreparation { .. }
                | NodeExecutionEffect::RetireTask { .. }
                | NodeExecutionEffect::PublishTask { .. }
                | NodeExecutionEffect::LocalTaskProgress { .. }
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
                NodeExecutionInput::Physical {
                    task: task(1),
                    fact: PhysicalFact::LoaderExited,
                },
                &mut port,
            )
            .unwrap();
        assert!(exited.effects.iter().any(|effect| matches!(
            effect,
            NodeExecutionEffect::RetireTask {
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
                    NodeExecutionCommand::Create {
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
            novarocks_worker_decisions::node_execution::NodeExecutionReplyBody::Domain(actual) if actual == &expected));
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
                NodeExecutionInput::Loaded {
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
                NodeExecutionInput::Loaded {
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
                NodeExecutionInput::Loaded {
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
                .any(|effect| matches!(effect, NodeExecutionEffect::EnqueuePreparation { .. }))
        );
        assert!(!core.task(task(1)).unwrap().loader_exited);
        assert_eq!(port.calls.len(), 1);
    }
    #[test]
    fn independent_creation_reply_tokens_follow_runtime_consumption_order_not_numeric_order() {
        use novarocks_worker_decisions::node_execution::CoreError;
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
                    NodeExecutionCommand::Create {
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
                NodeExecutionCommand::Create {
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
                NodeExecutionCommand::Create {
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
                    NodeExecutionInput::Loaded {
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
            core.handle(at(0), NodeExecutionInput::Tick, &mut port)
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
            NodeExecutionEffect::PublishTask {
                state: TaskState::Finished,
                ..
            }
        )));
        let exited = model.apply(NodeExecutionInput::CompletionExited {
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
            NodeExecutionAbortOrigin::RequestOrPolicy {
                cause: AbortCause::PeerTaskFailed,
            },
            NodeExecutionAbortOrigin::RequestOrPolicy {
                cause: AbortCause::Abandoned,
            },
            NodeExecutionAbortOrigin::LocalAbandonment,
        ] {
            let mut model = Model::new();
            let close = if origin == NodeExecutionAbortOrigin::LocalAbandonment {
                model.now = at(30);
                model.apply(NodeExecutionInput::OwnerFenced)
            } else {
                model.request(
                    operation(30),
                    NodeExecutionCommand::Abort {
                        cause: origin.cause(),
                    },
                )
            };
            let generation = model.core.generation();
            assert!(
                close
                    .effects
                    .contains(&NodeExecutionEffect::CloseExternalAdmission {
                        node_execution: node_execution(),
                        generation,
                        close: NodeExecutionClose::Abort(origin),
                    })
            );
            assert!(
                close
                    .effects
                    .iter()
                    .all(|effect| !matches!(effect, NodeExecutionEffect::ReleaseHost { .. }))
            );
            model.now = at(30);
            assert!(
                model
                    .apply(NodeExecutionInput::Tick)
                    .effects
                    .iter()
                    .all(|effect| {
                        !matches!(effect, NodeExecutionEffect::CloseExternalAdmission { .. })
                    })
            );

            model.apply(NodeExecutionInput::ApplyTaskClose {
                task: task(),
                generation,
                intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
                    origin.cause(),
                ),
            });
            model.other_physical_gates();
            model.physical(PhysicalFact::ActualStopped);
            model.apply(NodeExecutionInput::RuntimeFiltersSealed {
                node_execution: node_execution(),
            });
            let still_held = model.observe(finish(true));
            assert!(!has_retire(&still_held));
            assert!(
                still_held
                    .effects
                    .iter()
                    .all(|effect| !matches!(effect, NodeExecutionEffect::ReleaseHost { .. }))
            );
            assert_eq!(
                model
                    .core
                    .handle(model.now, NodeExecutionInput::HostReleased, &mut model.port)
                    .unwrap_err(),
                CoreError::IllegalFact,
            );

            let observed = model.physical(PhysicalFact::ResourcesConverged);
            let retire = observed
                .effects
                .iter()
                .position(|effect| matches!(effect, NodeExecutionEffect::RetireTask { .. }))
                .unwrap();
            let release = observed
                .effects
                .iter()
                .position(|effect| matches!(effect, NodeExecutionEffect::ReleaseHost { .. }))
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

            let released = model.apply(NodeExecutionInput::HostReleased);
            assert_eq!(
                released.effects,
                vec![NodeExecutionEffect::LocalHostReleased {
                    node_execution: node_execution(),
                    close_epoch: model.core.generation(),
                    abort_observation: Some(origin)
                }]
            );
            assert_eq!(model.core.close(), Some(NodeExecutionClose::Abort(origin)));
            let replay = model.request(
                operation(31),
                NodeExecutionCommand::Abort {
                    cause: AbortCause::Abandoned,
                },
            );
            assert!(replay.effects.iter().all(|effect| !matches!(
                effect,
                NodeExecutionEffect::CloseExternalAdmission { .. }
            )));
        }
    }
}
