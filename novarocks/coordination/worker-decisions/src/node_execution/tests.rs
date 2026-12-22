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

//! Inspect private journals and pending close identities before the host completes.
use super::*;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use std::time::Duration;

fn at(seconds: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(seconds))
}
fn bytes(n: u8) -> [u8; 16] {
    let mut bytes = [n; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes
}
fn identity() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9121, 9122), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
fn task(n: u32) -> TaskIdentity {
    TaskIdentity::new(
        identity().query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        identity().worker_process_id(),
    )
}
#[derive(Default)]
struct Port(u64);
impl AdmissionPort for Port {
    fn try_reserve(&mut self, _: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
        self.0 += 1;
        Ok(NonZeroU64::new(self.0).unwrap())
    }
}
struct Model {
    core: NodeExecutionCore,
    port: Port,
    now: u64,
    token: u64,
}
impl Model {
    fn new() -> Self {
        let mut m = Self {
            core: NodeExecutionCore::new(
                identity(),
                NonZeroU64::new(1).unwrap(),
                HeaderClaim {
                    operation: TaskOperationId::try_from_bytes(bytes(3)).unwrap(),
                    payload: PayloadId(1),
                    elected_at: at(0),
                    semantics: HeaderFacts {
                        catalog: novarocks_execution_types::ContentFingerprint::from_bytes([1; 16]),
                        shared_filter: novarocks_execution_types::ContentFingerprint::from_bytes(
                            [2; 16],
                        ),
                        identity: novarocks_execution_types::operation_identity_fingerprint(
                            &novarocks_execution_types::OperationIdentity::Background,
                        ),
                        query_options: novarocks_execution_types::ContentFingerprint::from_bytes(
                            [3; 16],
                        ),
                        credential_domain_id: novarocks_execution_types::CredentialDomainId::new(1),
                        credential_epoch: novarocks_execution_types::CredentialEpoch::FIRST,
                    },
                },
                NodeExecutionConfig {
                    client_timeout: Duration::from_secs(30),
                    metric_publish_interval: Duration::from_millis(100),
                    info_max_age: Duration::from_secs(120),
                },
            )
            .unwrap(),
            port: Port::default(),
            now: 0,
            token: 0,
        };
        m.fact(NodeExecutionInput::MaterializationFinished {
            result: Ok(NodeExecutionMaterialized {
                initial_credential_resource: 101,
            }),
        });
        m
    }
    fn fact(&mut self, input: NodeExecutionInput) -> NodeExecutionStep {
        self.core
            .handle(at(self.now), input, &mut self.port)
            .unwrap()
    }
    fn command(&mut self, command: NodeExecutionCommand) -> (NonZeroU64, NodeExecutionStep) {
        self.token += 1;
        let token = NonZeroU64::new(self.token).unwrap();
        let step = self
            .core
            .handle_request(
                at(self.now),
                RequestReplyTag {
                    token,
                    operation: TaskOperationId::try_from_bytes(bytes(
                        u8::try_from(self.token + 10).unwrap(),
                    ))
                    .unwrap(),
                    deadline: at(100),
                },
                command,
                &mut self.port,
            )
            .unwrap();

        (token, step)
    }
    fn create(&mut self, id: TaskIdentity) -> NonZeroU64 {
        self.command(NodeExecutionCommand::Create {
            task: id,
            payload: PayloadId(2),
        })
        .0
    }
    fn load(&mut self, id: TaskIdentity) -> NodeExecutionStep {
        self.fact(NodeExecutionInput::Loaded {
            task: id,
            result: Ok(CreationCost {
                input_retained_bytes: 1,
                ingress_retained_bytes: 1,
                structural_bytes: 1,
            }),
        })
    }
    fn accepted(&mut self, id: TaskIdentity) {
        self.create(id);
        self.fact(NodeExecutionInput::BindTaskShape {
            task: id,
            shape: TaskShape::default(),
        });
        self.load(id);
    }
    fn update(&mut self, id: TaskIdentity) -> (NonZeroU64, NodeExecutionStep) {
        self.command(NodeExecutionCommand::UpdateTask {
            task: id,
            payload: PayloadId(3),
            update: TaskDomainInput::Filter {
                version: DomainVersion::FIRST,
                fingerprint: novarocks_execution_types::ContentFingerprint::from_bytes([7; 16]),
            },
        })
    }
}

#[test]
fn replay_does_not_rewrite_a_published_version_with_pending_output() {
    let mut m = Model::new();
    let id = task(1);
    m.accepted(id);
    let published = m.core.status(id).unwrap().clone();
    m.fact(NodeExecutionInput::OutputFacts {
        task: id,
        facts: TaskOutputFacts::new(true),
    });
    assert_ne!(m.core.tasks[&id].compose_status().unwrap(), published);
    let (_, replay) = m.command(NodeExecutionCommand::Create {
        task: id,
        payload: PayloadId(3),
    });
    let NodeExecutionReplyBody::Create {
        receipt,
        outcome: OperationOutcome::Idempotent,
    } = replay.requests[0].body.as_ref()
    else {
        panic!("expected original creation receipt")
    };
    assert_eq!(receipt.current_status(), &published);
}

#[test]
fn original_terminal_wins_a_pending_domain_application() {
    let mut m = Model::new();
    let id = task(1);
    m.accepted(id);
    m.fact(NodeExecutionInput::Installed { task: id });
    let (request, _) = m.update(id);
    m.command(NodeExecutionCommand::Abort {
        cause: AbortCause::QueryFailed,
    });
    m.fact(NodeExecutionInput::TerminalObservation {
        task: id,
        observation: rollback_terminal_observation(),
    });
    let generation = original_abort_cut(&mut m, id);
    m.fact(NodeExecutionInput::ApplyTaskClose {
        task: id,
        generation,
        intent: TaskCloseIntent::Abort(AbortCause::QueryFailed),
    });
    let completed = m.fact(NodeExecutionInput::TaskUpdateApplied {
        request,
        task: id,
        result: Err(TaskUpdateRefusal::Terminal),
    });
    assert!(completed.requests.iter().any(|r| r.request.token == request
        && matches!(
            r.body.as_ref(),
            NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::TerminalRejected
            ))
        )));
    assert_eq!(m.core.tasks[&id].state, TaskState::Aborted);
    assert!(!m.core.pending_task_updates.contains_key(&id));
    assert!(completed.effects.iter().any(|e| matches!(e,
        NodeExecutionEffect::DomainRequestCompleted { request: original, task: Some(identity), payload: PayloadId(3) }
            if *original == request && *identity == id)));
}

#[test]
fn domain_authors_park_at_the_host_boundary_and_resume_only_from_the_original_result() {
    let mut m = Model::new();
    m.accepted(task(1));
    m.fact(NodeExecutionInput::Installed { task: task(1) });
    let (request, step) = m.update(task(1));
    assert!(step.effects.iter().any(|effect| {
        matches!(effect,
            NodeExecutionEffect::ApplyTaskDomain { request: token, task: id, .. }
                if *token == request && *id == task(1))
    }));
    let (_, node_execution_update) = m.command(NodeExecutionCommand::UpdateNodeExecution {
        payload: PayloadId(4),
        update: NodeExecutionDomainInput::Filter {
            version: DomainVersion::new(2).unwrap(),
            fingerprint: novarocks_execution_types::ContentFingerprint::from_bytes([8; 16]),
        },
    });
    assert!(
        node_execution_update
            .effects
            .iter()
            .any(|e| matches!(e, NodeExecutionEffect::ApplyNodeExecutionDomain { .. }))
    );
    assert!(m.fact(NodeExecutionInput::Tick).effects.is_empty());
    let completed = m.fact(NodeExecutionInput::TaskUpdateApplied {
        request,
        task: task(1),
        result: Ok(TaskDomainApplication::Applied),
    });
    assert!(
        completed
            .requests
            .iter()
            .any(|r| r.request.token == request)
    );
    assert!(completed.effects.iter().any(|effect| matches!(effect,
        NodeExecutionEffect::DomainRequestCompleted { request: original, task: Some(identity), payload: PayloadId(3) }
            if *original == request && *identity == task(1))));
}

#[test]
fn independent_domains_and_create_waiters_advance_on_their_own_facts() {
    let mut m = Model::new();
    let slow = m.create(task(1));
    let fast = m.create(task(2));
    let duplicate = m.create(task(2));
    for n in [1, 2] {
        m.fact(NodeExecutionInput::BindTaskShape {
            task: task(n),
            shape: TaskShape::default(),
        });
    }
    let step = m.load(task(2));
    assert_eq!(
        step.requests
            .iter()
            .map(|r| r.request.token)
            .collect::<Vec<_>>(),
        vec![fast, duplicate]
    );
    assert_eq!(m.load(task(1)).requests[0].request.token, slow);
    for n in [1, 2] {
        m.fact(NodeExecutionInput::Installed { task: task(n) });
        let (token, apply) = m.update(task(n));
        assert!(apply.effects.iter().any(|effect| matches!(
            effect,
            NodeExecutionEffect::ApplyTaskDomain { request, .. }
                if *request == token
        )));
    }
    let (_, close) = m.command(NodeExecutionCommand::Release);
    assert_eq!(close.requests.len(), 1);
    assert_eq!(
        close
            .effects
            .iter()
            .filter(|effect| matches!(effect, NodeExecutionEffect::ApplyTaskClose { .. }))
            .count(),
        2
    );
}

fn rollback_terminal_observation() -> TerminalObservation {
    TerminalObservation {
        intent: TerminalIntent::FinishExistingTermination { output: None },
        normal_close_validated: false,
        output_released: true,
        final_memory: None,
        final_split_progress: Default::default(),
        final_statistics: None,
    }
}

fn original_abort_cut(m: &mut Model, id: TaskIdentity) -> NonZeroU64 {
    m.core.tasks[&id].scheduled_close_generation.unwrap()
}

#[test]
fn rollback_terminal_before_abort_cut_waits_without_selecting_success_in_both_exit_orders() {
    for exit_before_close in [false, true] {
        let mut m = Model::new();
        let id = task(1);
        m.accepted(id);
        m.command(NodeExecutionCommand::Abort {
            cause: AbortCause::QueryFailed,
        });
        let mut observation = rollback_terminal_observation();
        if exit_before_close {
            // Even an independently complete output cannot turn this
            // termination-only observation into a success intent.
            observation.intent = TerminalIntent::FinishExistingTermination {
                output: Some(TaskOutputFacts::new(true)),
            };
        }
        let observed = m.fact(NodeExecutionInput::TerminalObservation {
            task: id,
            observation,
        });
        let record = &m.core.tasks[&id];
        assert!(record.accepted() && record.terminal_observation_received);
        assert!(!record.installed && !record.state.is_terminal());
        assert!(record.conclusion.accepted.is_none());
        assert!(record.output_released && record.statistics_sealed);
        assert_eq!(record.output.responsibility_complete(), exit_before_close);
        assert!(!record.actual_stopped && !record.resources_converged);
        assert!(!observed.effects.iter().any(|effect| matches!(
            effect,
            NodeExecutionEffect::PublishConclusion { .. }
                | NodeExecutionEffect::FinalizeTaskExecution { .. }
                | NodeExecutionEffect::RetireTask { .. }
        )));
        if exit_before_close {
            m.fact(NodeExecutionInput::CompletionExited {
                task: id,
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            });
            let record = &m.core.tasks[&id];
            assert!(record.actual_stopped && record.resources_converged);
            assert!(!record.state.is_terminal());
            assert!(record.conclusion.accepted.is_none());
        }
        let generation = original_abort_cut(&mut m, id);
        let finished = m.fact(NodeExecutionInput::ApplyTaskClose {
            task: id,
            generation,
            intent: TaskCloseIntent::Abort(AbortCause::QueryFailed),
        });
        assert_eq!(m.core.tasks[&id].state, TaskState::Aborted);
        assert_eq!(
            m.core.tasks[&id].conclusion.accepted,
            Some(TaskConclusion::Terminated(TerminationDetail::Aborted(
                AbortCause::QueryFailed
            )))
        );
        assert_eq!(m.core.tasks[&id].conclusion.source, None);
        assert!(finished.effects.iter().any(|effect| matches!(effect,
            NodeExecutionEffect::FinalizeTaskExecution { task, .. } if *task == id)));
        assert!(
            !finished
                .effects
                .iter()
                .any(|effect| matches!(effect, NodeExecutionEffect::RetireTask { .. })),
            "business completion cannot sign loader, preparation or Root exit"
        );
        if !exit_before_close {
            assert!(!m.core.tasks[&id].actual_stopped);
            m.fact(NodeExecutionInput::CompletionExited {
                task: id,
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            });
        }
        assert!(!m.core.tasks[&id].loader_exited);
        assert!(!m.core.tasks[&id].preparation_exited);
        assert!(!m.core.tasks[&id].physical_exit_ready());
    }
}

#[test]
fn rollback_terminal_pending_close_keeps_the_original_generation_and_release_verdict() {
    for wrong_close in [true, false] {
        let mut m = Model::new();
        let id = task(1);
        m.accepted(id);
        m.command(NodeExecutionCommand::Abort {
            cause: AbortCause::QueryFailed,
        });
        m.fact(NodeExecutionInput::TerminalObservation {
            task: id,
            observation: rollback_terminal_observation(),
        });
        let (_, release) = m.command(NodeExecutionCommand::Release);
        assert!(matches!(
            release.requests[0].body.as_ref(),
            NodeExecutionReplyBody::NodeExecution(ack) if matches!(ack.outcome,novarocks_execution_types::OperationOutcome::NodeExecutionTerminalReceipt)
        ));
        assert!(
            !release
                .effects
                .iter()
                .any(|effect| matches!(effect, NodeExecutionEffect::ReleaseHost { .. }))
        );
        let generation = original_abort_cut(&mut m, id);
        if wrong_close {
            let wrong = m.core.handle(
                at(m.now),
                NodeExecutionInput::ApplyTaskClose {
                    task: id,
                    generation: generation.checked_add(1).unwrap(),
                    intent: TaskCloseIntent::Abort(AbortCause::QueryFailed),
                },
                &mut m.port,
            );
            assert_eq!(wrong.unwrap_err(), CoreError::WrongIdentity);
            assert!(m.core.tasks[&id].conclusion.accepted.is_none());
            // An illegal input ends this model branch. Normal convergence
            // below uses a fresh Core, never a resumed failed owner.
            continue;
        }
        m.fact(NodeExecutionInput::CompletionExited {
            task: id,
            operators: None,
            counters: novarocks_execution_types::TaskExecutionCounters::default(),
        });
        assert!(m.core.tasks[&id].conclusion.accepted.is_none());
        m.fact(NodeExecutionInput::ApplyTaskClose {
            task: id,
            generation,
            intent: TaskCloseIntent::Abort(AbortCause::QueryFailed),
        });
        assert_eq!(m.core.tasks[&id].state, TaskState::Aborted);
        assert_eq!(m.core.tasks[&id].applied_close_generation, generation);
    }
}

#[test]
fn rollback_terminal_pending_close_preserves_the_original_termination_and_failure_source() {
    use novarocks_execution_types::failure::{
        FailureClass, FailureEvidence, FailureFact, FailureReason, domain,
    };
    use novarocks_execution_types::{SafeDetail, TaskFailure};
    use std::num::NonZeroU16;
    let failure = TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::EXECUTION, NonZeroU16::new(51).unwrap()),
        ),
        SafeDetail::truncating("original preparation failure"),
    )));
    for original in [
        TaskConclusion::Terminated(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        failure,
    ] {
        let mut m = Model::new();
        let id = task(1);
        m.accepted(id);
        m.command(NodeExecutionCommand::Abort {
            cause: AbortCause::QueryFailed,
        });
        m.fact(NodeExecutionInput::TerminalObservation {
            task: id,
            observation: rollback_terminal_observation(),
        });
        let source = matches!(
            &original,
            TaskConclusion::Terminated(TerminationDetail::Failed(_))
        )
        .then_some(SourceId(41));
        let mut summary = ProposalSummary::default();
        summary.push(Proposal {
            conclusion: original.clone(),
            evidence: source.map(|_| FailureEvidence::Originating),
            source,
            diagnostic: None,
        });
        m.fact(NodeExecutionInput::Summary {
            task: id,
            generation: NonZeroU64::new(1).unwrap(),
            cut: None,
            summary,
        });
        assert_eq!(
            m.core.tasks[&id].conclusion.accepted,
            Some(original.clone())
        );
        assert!(!m.core.tasks[&id].state.is_terminal());
        let generation = original_abort_cut(&mut m, id);
        m.fact(NodeExecutionInput::ApplyTaskClose {
            task: id,
            generation,
            intent: TaskCloseIntent::Abort(AbortCause::QueryFailed),
        });
        let record = &m.core.tasks[&id];
        assert!(record.state.is_terminal());
        assert_eq!(record.conclusion.accepted, Some(original));
        assert_eq!(record.conclusion.source, source);
        assert!(!record.actual_stopped && !record.resources_converged);
    }
}

#[test]
fn rollback_terminal_without_a_real_unapplied_abort_remains_illegal() {
    for mode in 0..4 {
        let mut m = Model::new();
        let id = task(1);
        m.accepted(id);
        match mode {
            0 => {}
            1 => {
                m.command(NodeExecutionCommand::Release);
            }
            2 => {
                m.command(NodeExecutionCommand::Abort {
                    cause: AbortCause::QueryFailed,
                });
                // Isolate the guard with an already-applied generation and
                // no conclusion. This is an invalid neutral model state,
                // never an actual runtime close or exit observation.
                m.core.tasks.get_mut(&id).unwrap().applied_close_generation = m.core.generation;
            }
            _ => {
                m.fact(NodeExecutionInput::Installed { task: id });
                m.fact(NodeExecutionInput::CompletionIntent {
                    task: id,
                    completed_output: Some(TaskOutputFacts::new(true)),
                });
                m.fact(NodeExecutionInput::CompletionExited {
                    task: id,
                    operators: None,
                    counters: novarocks_execution_types::TaskExecutionCounters::default(),
                });
                assert_eq!(
                    m.core.tasks[&id].conclusion.accepted,
                    Some(TaskConclusion::Succeeded)
                );
                m.command(NodeExecutionCommand::Abort {
                    cause: AbortCause::QueryFailed,
                });
            }
        }
        let before = m.core.tasks[&id].conclusion.clone();
        let refused = m.core.handle(
            at(m.now),
            NodeExecutionInput::TerminalObservation {
                task: id,
                observation: rollback_terminal_observation(),
            },
            &mut m.port,
        );
        if mode == 1 {
            // A normal closure now also owns a real, pending causal cut.
            refused.unwrap();
            assert!(m.core.tasks[&id].terminal_observation_received);
            assert_eq!(m.core.tasks[&id].conclusion, before);
            let generation = original_abort_cut(&mut m, id);
            m.fact(NodeExecutionInput::ApplyTaskClose {
                task: id,
                generation,
                intent: TaskCloseIntent::Release,
            });
            assert_eq!(m.core.tasks[&id].state, TaskState::Canceled);
            continue;
        }
        assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
        assert!(!m.core.tasks[&id].terminal_observation_received);
        assert_eq!(m.core.tasks[&id].conclusion, before);
    }
}

#[test]
fn rollback_terminal_keeps_original_acceptance_output_statistics_and_once_only_guards() {
    for mode in 0..4 {
        let mut m = Model::new();
        let id = task(1);
        if mode == 0 {
            m.create(id);
        } else {
            m.accepted(id);
        }
        m.command(NodeExecutionCommand::Abort {
            cause: AbortCause::QueryFailed,
        });
        let mut observation = rollback_terminal_observation();
        match mode {
            1 => {
                observation.intent = TerminalIntent::FinishExistingTermination {
                    output: Some(TaskOutputFacts::new(false)),
                }
            }
            2 => {
                observation.final_statistics = Some(TerminalStatistics {
                    statistics: vec![
                        OperatorStats::new(
                            1,
                            novarocks_execution_types::SafeDetail::truncating(
                                "original bounded sample"
                            )
                        );
                        FINAL_TASK_INFO_MAX_OPERATORS + 1
                    ],
                    truncated: true,
                })
            }
            3 => {
                m.fact(NodeExecutionInput::TerminalObservation {
                    task: id,
                    observation: observation.clone(),
                });
            }
            _ => {}
        }
        let refused = m.core.handle(
            at(m.now),
            NodeExecutionInput::TerminalObservation {
                task: id,
                observation,
            },
            &mut m.port,
        );
        assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
        assert_eq!(m.core.tasks[&id].terminal_observation_received, mode == 3);
        assert!(m.core.tasks[&id].conclusion.accepted.is_none());
        assert!(!m.core.tasks[&id].actual_stopped && !m.core.tasks[&id].resources_converged);
    }
}

#[test]
fn abort_during_release_does_not_issue_a_second_root_seal() {
    let mut model = Model::new();
    let (_, release) = model.command(NodeExecutionCommand::Release);
    assert_eq!(
        release
            .effects
            .iter()
            .filter(|effect| matches!(effect, NodeExecutionEffect::SealRoot { .. }))
            .count(),
        1
    );
    let (_, abort) = model.command(NodeExecutionCommand::Abort {
        cause: AbortCause::QueryFailed,
    });
    assert!(
        !abort
            .effects
            .iter()
            .any(|effect| matches!(effect, NodeExecutionEffect::CloseExternalAdmission { .. }))
    );
    assert!(!abort.effects.iter().any(|effect| matches!(
        effect,
        NodeExecutionEffect::SealRoot { .. } | NodeExecutionEffect::ReleaseHost { .. }
    )));
    model.fact(NodeExecutionInput::RuntimeFiltersSealed {
        node_execution: identity(),
    });
    model.fact(NodeExecutionInput::HostReleased);
    assert_eq!(model.core.state, NodeExecutionState::TerminalRetained);
}

#[test]
fn exchange_updates_validate_the_whole_set_then_apply_only_new_members_in_order() {
    use novarocks_execution_types::TaskDomainReceipt;
    let mut m = Model::new();
    let id = task(1);
    let [a, b, strict] = [1, 2, 3].map(|n| ExchangeEdgeId::new(n).unwrap());
    let x = (b, task(2));
    let y = (b, task(3));
    m.create(id);
    m.fact(NodeExecutionInput::BindTaskShape {
        task: id,
        shape: TaskShape {
            edges: [a, b, strict].into(),
            destinations: [x, y, (strict, task(3))].into(),
        },
    });
    m.load(id);
    m.fact(NodeExecutionInput::InstalledTask {
        task: id,
        split_progress: Default::default(),
        withdrawable_edges: [a, b].into(),
    });
    let open = |edges| TaskDomainInput::Open { edges };
    let close = |destinations| TaskDomainInput::Close { destinations };
    let send = |update| NodeExecutionCommand::UpdateTask {
        task: id,
        payload: PayloadId(3),
        update,
    };
    let finish = |request| NodeExecutionInput::TaskUpdateApplied {
        request,
        task: id,
        result: Ok(TaskDomainApplication::Applied),
    };
    for bad in [
        open(vec![a, ExchangeEdgeId::new(9).unwrap()]),
        close(vec![x, (strict, task(3))]),
        close(vec![x, (b, task(4))]),
    ] {
        let (_, step) = m.command(send(bad));
        assert!(matches!(
            step.requests[0].body.as_ref(),
            NodeExecutionReplyBody::Domain(DomainRefusal {
                outcome: DomainFailureOutcome::DomainConflict,
                ..
            })
        ));
        assert!(
            !step
                .effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::ApplyTaskDomain { .. }))
        );
    }
    let check = |step: &NodeExecutionStep, expected: TaskDomainInput| {
        assert!(step.effects.iter().any(
            |e| matches!(e,NodeExecutionEffect::ApplyTaskDomain{change,..} if **change==expected)
        ));
    };
    let (first, step) = m.command(send(open(vec![a])));
    check(&step, open(vec![a]));
    let (second, waiting) = m.command(send(close(vec![x])));
    assert!(
        waiting
            .effects
            .iter()
            .any(|e| matches!(e, NodeExecutionEffect::WaitTaskDomain { .. }))
    );
    check(&m.fact(finish(first)), close(vec![x]));
    m.fact(finish(second));
    for (request, delta, expected) in [
        (
            open(vec![a, b]),
            open(vec![b]),
            TaskDomainReceipt::OpenExchangeEdges { opened: vec![a, b] },
        ),
        (
            close(vec![x, y]),
            close(vec![y]),
            TaskDomainReceipt::CloseExchangeDestination {
                destinations: vec![x, y],
            },
        ),
    ] {
        let (token, step) = m.command(send(request.clone()));
        check(&step, delta);
        for (answer, outcome) in [
            (m.fact(finish(token)), OperationOutcome::Accepted),
            (m.command(send(request)).1, OperationOutcome::Idempotent),
        ] {
            assert!(
                matches!(answer.requests[0].body.as_ref(),NodeExecutionReplyBody::TaskDomain{outcome:result,receipt} if *result==outcome&&**receipt==expected)
            );
            assert!(
                !answer
                    .effects
                    .iter()
                    .any(|e| matches!(e, NodeExecutionEffect::ApplyTaskDomain { .. }))
            );
        }
    }
}

#[test]
fn filter_replay_conflict_and_older_receipts_retain_the_last_applied_content() {
    let mut m = Model::new();
    let id = task(1);
    m.accepted(id);
    m.fact(NodeExecutionInput::Installed { task: id });
    let send = |version, byte| NodeExecutionCommand::UpdateTask {
        task: id,
        payload: PayloadId(3),
        update: TaskDomainInput::Filter {
            version: DomainVersion::new(version).unwrap(),
            fingerprint: novarocks_execution_types::ContentFingerprint::from_bytes([byte; 16]),
        },
    };
    let (token, _) = m.command(send(7, 4));
    m.fact(NodeExecutionInput::TaskUpdateApplied {
        task: id,
        request: token,
        result: Ok(TaskDomainApplication::Applied),
    });
    for (version, want) in [
        (7, DomainProgression::Idempotent),
        (5, DomainProgression::Older),
    ] {
        let (_, step) = m.command(send(version, 4));
        assert!(
            matches!(step.requests[0].body.as_ref(),NodeExecutionReplyBody::TaskDomain{receipt,..}
            if matches!(receipt.as_ref(),novarocks_execution_types::TaskDomainReceipt::TaskDynamicFilter{accepted_version,progression}
            if accepted_version.get()==7&&*progression==want))
        );
        assert!(
            !step
                .effects
                .iter()
                .any(|e| matches!(e, NodeExecutionEffect::ApplyTaskDomain { .. }))
        );
    }
    assert!(matches!(
        m.command(send(7, 5)).1.requests[0].body.as_ref(),
        NodeExecutionReplyBody::Domain(_)
    ));
}

#[test]
fn closure_acknowledges_the_first_decision_at_its_actual_state_through_expiry() {
    use NodeExecutionState::{Aborting, Gone, Releasing};
    use OperationOutcome::{Accepted, NodeExecutionTerminalReceipt};
    for abort_first in [false, true] {
        let mut model = Model::new();
        let release = || NodeExecutionCommand::Release;
        let abort = |cause| NodeExecutionCommand::Abort { cause };
        let cause = abort_first.then_some(AbortCause::PeerTaskFailed);
        let state = if abort_first { Aborting } else { Releasing };
        let mut horizon = None;
        for (now, command, expected, status) in [
            (
                1,
                if abort_first {
                    abort(AbortCause::PeerTaskFailed)
                } else {
                    release()
                },
                Accepted,
                state,
            ),
            (2, release(), NodeExecutionTerminalReceipt, state),
            (
                3,
                abort(AbortCause::QueryFailed),
                NodeExecutionTerminalReceipt,
                state,
            ),
            (121, release(), OperationOutcome::Gone, Gone),
            (
                122,
                abort(AbortCause::QueryFailed),
                OperationOutcome::Gone,
                Gone,
            ),
        ] {
            model.now = now;
            model.token += 1;
            let request = RequestReplyTag {
                token: NonZeroU64::new(model.token).unwrap(),
                operation: TaskOperationId::try_from_bytes(bytes(30 + model.token as u8)).unwrap(),
                deadline: at(200),
            };
            let step = model
                .core
                .handle_request(at(now), request, command, &mut model.port)
                .unwrap();
            assert_eq!(step.requests.len(), 1);
            let reply = &step.requests[0];
            assert_eq!(reply.request, request);
            assert_eq!(reply.result, RequestResult::Outcome(expected));
            let NodeExecutionReplyBody::NodeExecution(ack) = reply.body.as_ref() else {
                panic!("missing original decision")
            };
            assert_eq!(ack.receipt.node_execution(), identity());
            assert_eq!(ack.receipt.state(), status);
            assert_eq!(ack.receipt.termination_cause(), cause);
            assert!(ack.receipt.domains().is_empty());
            assert_eq!(
                step.effects
                    .iter()
                    .filter(|e| matches!(e, NodeExecutionEffect::CloseExternalAdmission { .. }))
                    .count(),
                usize::from(now == 1)
            );
            let origin = model.core.retention_origin().expect("original horizon");
            assert_eq!(*horizon.get_or_insert(origin), origin);
            assert_eq!(origin.expires_at(), at(121));
        }
    }
}
