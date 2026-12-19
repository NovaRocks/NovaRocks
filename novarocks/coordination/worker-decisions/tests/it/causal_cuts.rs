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

use novarocks_execution_types::{
    AbortCause, CancelReason, SafeDetail, TaskConclusion, TaskFailure, TaskFailurePhase,
    TerminationDetail,
    failure::{FailureClass, FailureEvidence, FailureFact, FailureReason, domain},
};
use novarocks_worker_decisions::proposal_summary::{
    CausalSegments, ConclusionState, CutError, CutId, Diagnostic, Diagnostics, Proposal, SourceId,
};
use std::num::NonZeroU16;

fn diagnostic(ordinal: u16, cleanup: bool) -> Diagnostic {
    Diagnostic {
        phase: TaskFailurePhase::Execution,
        fact: FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::EXECUTION, NonZeroU16::new(ordinal).unwrap()),
        ),
        detail: SafeDetail::truncating(&format!("failure {ordinal}")),
        cleanup,
    }
}

fn termination(detail: TerminationDetail) -> Proposal {
    Proposal {
        conclusion: TaskConclusion::Terminated(detail),
        evidence: None,
        source: None,
        diagnostic: None,
    }
}

fn failure(ordinal: u16) -> Proposal {
    let diagnostic = diagnostic(ordinal, false);
    Proposal {
        conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(TaskFailure::new(
            diagnostic.fact,
            diagnostic.detail.clone(),
        ))),
        evidence: Some(FailureEvidence::Originating),
        source: Some(SourceId(u64::from(ordinal))),
        diagnostic: Some(diagnostic),
    }
}

fn assert_segment_bound(cuts: &CausalSegments) {
    assert!(cuts.resident_segments() <= cuts.resident_cuts() + 2);
}

#[test]
fn reservation_precheck_does_not_publish_a_cell_or_advance_its_identity() {
    let mut cuts = CausalSegments::default();
    assert_eq!(
        cuts.check_reserve_cut(CutId(0)),
        Err(CutError::IdentityOrder)
    );
    cuts.check_reserve_cut(CutId(1)).unwrap();
    assert_eq!(cuts.resident_cuts(), 0);
    assert_eq!(cuts.next_cut(), None);
    cuts.reserve_cut(CutId(1), 1).unwrap();
    cuts.check_reserve_cut(CutId(2)).unwrap();
    assert_eq!(cuts.resident_cuts(), 1);
    cuts.seal_cut(CutId(1)).unwrap();
    cuts.begin_consume(CutId(1)).unwrap();
    cuts.finish_consume(CutId(1)).unwrap();
    cuts.observe_captures_exit(CutId(1)).unwrap();
    cuts.observe_effects_exit(CutId(1)).unwrap();
    cuts.consume(CutId(1), 0).unwrap();
    cuts.retire(CutId(1)).unwrap();
    cuts.check_reserve_cut(CutId(2)).unwrap();
    assert_eq!(cuts.resident_cuts(), 0);
    cuts.reserve_cut(CutId(2), 0).unwrap();
    cuts.seal_cut(CutId(2)).unwrap();
    cuts.begin_abandon(CutId(2)).unwrap();
    assert_eq!(cuts.check_reserve_cut(CutId(3)), Err(CutError::NotReady));
}

#[test]
fn cut_reuse_waits_for_consumption_effects_and_capture_exit() {
    let mut cuts = CausalSegments::default();
    cuts.reserve_cut(CutId(1), 3).unwrap();
    cuts.push(termination(TerminationDetail::Aborted(
        AbortCause::PeerTaskFailed,
    )));
    cuts.seal_cut(CutId(1)).unwrap();
    cuts.reserve_cut(CutId(2), 1).unwrap();
    assert_eq!(cuts.resident_cuts(), 2);
    assert_eq!(cuts.resident_segments(), 2);
    let summary = cuts.begin_consume(CutId(1)).unwrap();
    cuts.push(failure(2));
    assert_eq!(cuts.resident_segments(), 2);
    assert!(
        summary
            .apply(ConclusionState::default(), Diagnostics::default())
            .state
            .accepted
            .is_some()
    );
    cuts.finish_consume(CutId(1)).unwrap();
    cuts.observe_effects_exit(CutId(1)).unwrap();
    cuts.consume(CutId(1), 0).unwrap();
    cuts.observe_captures_exit(CutId(1)).unwrap();
    assert_eq!(cuts.retire(CutId(1)), Err(CutError::ExitUnobserved));
    cuts.consume(CutId(1), 1).unwrap();
    cuts.retire(CutId(1)).unwrap();
    assert_eq!(cuts.resident_cuts(), 1);
    assert_eq!(cuts.reserve_cut(CutId(1), 1), Err(CutError::IdentityOrder));
}

#[test]
fn open_core_ack_unblocks_a_prepaid_cut_without_reusing_original_source_custody() {
    use novarocks_worker_decisions::proposal_summary::CutConsumption as Consumption;
    let input = [
        failure(1),
        failure(2),
        termination(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        failure(4),
    ];
    let mut cuts = CausalSegments::default();
    cuts.reserve_cut(CutId(1), 1).unwrap();
    assert_eq!(cuts.push(input[0].clone()), None);
    cuts.cleanup(diagnostic(100, true));
    assert_eq!(cuts.push(input[1].clone()), Some(SourceId(2)));
    let open = cuts.begin_open().unwrap();
    assert_segment_bound(&cuts);
    cuts.push(input[2].clone());
    cuts.cleanup(diagnostic(102, true));
    assert_eq!(cuts.push(input[3].clone()), Some(SourceId(4)));
    cuts.seal_cut(CutId(1)).unwrap();
    assert_eq!(cuts.resident_segments(), 3);
    assert_segment_bound(&cuts);
    assert!(matches!(
        cuts.begin_consume(CutId(1)),
        Err(CutError::Consuming)
    ));
    assert_eq!(cuts.core_consumption(CutId(1)), Some(Consumption::Pending));
    let open_result = open.apply(ConclusionState::default(), Diagnostics::default());
    cuts.observe_open_consumed().unwrap();
    assert_eq!(cuts.observe_open_consumed(), Err(CutError::NotReady));
    let closing = cuts.begin_consume(CutId(1)).unwrap();
    assert_eq!(
        cuts.resident_segments(),
        3,
        "open custody and current cut occupy different slots"
    );
    assert_segment_bound(&cuts);
    let result = closing.apply(open_result.state, open_result.diagnostics);
    assert_eq!(
        (result.state, result.diagnostics),
        (
            ConclusionState {
                accepted: Some(input[0].conclusion.clone()),
                source: Some(SourceId(1)),
                generation: 1,
                sealed: false,
            },
            Diagnostics {
                entries: vec![
                    diagnostic(100, true),
                    diagnostic(2, false),
                    diagnostic(102, true),
                    diagnostic(4, false),
                ],
                dropped: 0,
            }
        )
    );
    assert!(
        result.released.is_empty(),
        "the same-segment definite loser was returned at handoff"
    );
    cuts.finish_consume(CutId(1)).unwrap();
    assert_eq!(cuts.core_consumption(CutId(1)), Some(Consumption::Consumed));
    assert!(matches!(cuts.begin_open(), Err(CutError::Consuming)));
    cuts.reserve_cut(CutId(2), 1).unwrap();
    assert_eq!(cuts.resident_cuts(), 2);
    assert_eq!(cuts.retire(CutId(1)), Err(CutError::ExitUnobserved));
    cuts.observe_captures_exit(CutId(1)).unwrap();
    cuts.observe_effects_exit(CutId(1)).unwrap();
    assert_eq!(cuts.retire(CutId(1)), Err(CutError::ExitUnobserved));
    cuts.consume(CutId(1), 0).unwrap();
    cuts.retire(CutId(1)).unwrap();
    assert_eq!(
        cuts.resident_segments(),
        2,
        "the slow original source still occupies the open custody slot"
    );
    assert_segment_bound(&cuts);
    assert_eq!(cuts.resident_cuts(), 1);
    cuts.push(failure(5));
    assert!(matches!(cuts.begin_open(), Err(CutError::Consuming)));
    cuts.finish_open().unwrap();
    cuts.begin_open().unwrap();
    cuts.finish_open().unwrap();
    assert_segment_bound(&cuts);
}

mod sequences {
    use crate::fixtures::*;

    use novarocks_execution_types::{
        AbortCause, CancelReason, NodeExecutionState, OperationOutcome, TaskConclusion,
        TaskOutputFacts, TaskState, TerminationDetail,
    };
    use novarocks_worker_decisions::{
        creation::RequestReplyTag,
        node_execution::{
            NodeExecutionCommand, NodeExecutionEffect, NodeExecutionInput, NodeExecutionReplyBody,
            PhysicalFact, RequestResult,
        },
        proposal_summary::Proposal,
    };
    use std::num::NonZeroU64;
    #[test]
    fn settlement_flushes_its_predecessors_without_freezing_later_conclusions_or_claiming_exit() {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        loaded(&mut core, &mut port, 1);
        let admission_calls = port.calls.len();
        let first = core
            .handle(
                at(0),
                NodeExecutionInput::Settle {
                    task: task(1),
                    work: NonZeroU64::new(1).unwrap(),
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(
            first.effects,
            [NodeExecutionEffect::SettlementBarrier {
                task: task(1),
                work: NonZeroU64::new(1).unwrap(),
            }]
        );
        assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
        let cancellation = TaskConclusion::Terminated(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        ));
        let queued = core
            .handle(
                at(1),
                NodeExecutionInput::Proposal {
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
                NodeExecutionInput::Settle {
                    task: task(1),
                    work: NonZeroU64::new(2).unwrap(),
                },
                &mut port,
            )
            .unwrap();

        let publication = second
            .effects
            .iter()
            .position(|effect| {
                matches!(effect,
        NodeExecutionEffect::PublishConclusion { conclusion, .. } if conclusion == &cancellation)
            })
            .unwrap();
        let barrier = second
            .effects
            .iter()
            .position(|effect| {
                matches!(effect,
        NodeExecutionEffect::SettlementBarrier { work, .. } if *work == NonZeroU64::new(2).unwrap())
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
    fn a_losing_summary_releases_its_source_without_republishing_the_accepted_generation() {
        use novarocks_execution_types::{
            SafeDetail, TaskFailure,
            failure::{FailureClass, FailureFact, FailureReason, domain},
        };
        use novarocks_worker_decisions::proposal_summary::SourceId;
        use std::num::NonZeroU16;
        let mut core = core();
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
            NodeExecutionInput::Proposal {
                task: task(1),
                proposal: proposal(1),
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
        let version = core.task(task(1)).unwrap().version;
        core.handle(
            at(1),
            NodeExecutionInput::Proposal {
                task: task(1),
                proposal: proposal(2),
            },
            &mut port,
        )
        .unwrap();
        let keep = core
            .handle(
                at(1),
                NodeExecutionInput::Adjudicate { task: task(1) },
                &mut port,
            )
            .unwrap();
        assert_eq!(core.task(task(1)).unwrap().version, version);
        assert_eq!(
            keep.effects,
            vec![NodeExecutionEffect::DisposeSource {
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
        let mut core = core();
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
                        NodeExecutionInput::Summary {
                            task: task(u32::from(number)),
                            generation: NonZeroU64::new(1).unwrap(),
                            cut: None,
                            summary,
                        },
                        &mut port,
                    )
                    .unwrap();
                let disposed: Vec<_> = step
                    .effects
                    .into_iter()
                    .filter(|effect| matches!(effect, NodeExecutionEffect::DisposeSource { .. }))
                    .collect();
                if occurrence == 1 {
                    assert!(disposed.is_empty());
                } else {
                    assert_eq!(
                        disposed,
                        vec![NodeExecutionEffect::DisposeSource {
                            task: task(u32::from(number)),
                            source: SourceId(2),
                        }]
                    );
                }
            }
        }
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
            let mut core = core();
            let mut port = Port::default();
            activate(&mut core, &mut port);
            for n in [1, 2] {
                create(&mut core, &mut port, n);
                loaded(&mut core, &mut port, n);
                core.handle(
                    at(0),
                    NodeExecutionInput::Installed {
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
            // not reached the core yet. The node execution close only schedules its cut.
            let begin = core
                .apply_fixture(
                    at(0),
                    rpc(
                        operation(5),
                        NodeExecutionCommand::Abort {
                            cause: AbortCause::QueryFailed,
                        },
                    ),
                    &mut port,
                )
                .unwrap();
            assert!(
                begin
                    .requests
                    .iter()
                    .any(|reply| reply.request.token == port.request_token(operation(5)))
            );
            let a = &begin;
            assert!(a.effects.contains(&NodeExecutionEffect::ApplyTaskClose {
                task: task(1),
                generation: NonZeroU64::new(2).unwrap(),
                intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
                    novarocks_execution_types::AbortCause::QueryFailed
                ),
            }));
            assert_eq!(
                core.task(task(1)).unwrap().applied_close_generation.get(),
                1
            );
            let b = &begin;
            assert!(b.effects.contains(&NodeExecutionEffect::ApplyTaskClose {
                task: task(2),
                generation: NonZeroU64::new(2).unwrap(),
                intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
                    novarocks_execution_types::AbortCause::QueryFailed
                ),
            }));
            let another_abort = core
                .apply_fixture(
                    at(0),
                    rpc(
                        operation(6),
                        NodeExecutionCommand::Abort {
                            cause: AbortCause::QueryFailed,
                        },
                    ),
                    &mut port,
                )
                .unwrap();
            assert_eq!(another_abort.requests.len(), 1);
            let b_applied = core
                .handle(
                    at(0),
                    NodeExecutionInput::ApplyTaskClose {
                        task: task(2),
                        generation: NonZeroU64::new(2).unwrap(),
                        intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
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
                NodeExecutionInput::Summary {
                    task: task(1),
                    generation: NonZeroU64::new(1).unwrap(),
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
            let _a_applied = core
                .handle(
                    at(0),
                    NodeExecutionInput::ApplyTaskClose {
                        task: task(1),
                        generation: NonZeroU64::new(2).unwrap(),
                        intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
                            novarocks_execution_types::AbortCause::QueryFailed,
                        ),
                    },
                    &mut port,
                )
                .unwrap();
            assert_eq!(core.task(task(1)).unwrap().conclusion.accepted, Some(first));
            assert_node_execution_acknowledgement(
                &begin.requests,
                port.request_token(operation(5)),
                OperationOutcome::Accepted,
                NodeExecutionState::Aborting,
                Some(AbortCause::QueryFailed),
            );
            assert!(!core.task(task(1)).unwrap().loader_exited);
            assert!(!core.task(task(1)).unwrap().actual_stopped);
            assert_node_execution_acknowledgement(
                &another_abort.requests,
                port.request_token(operation(6)),
                OperationOutcome::NodeExecutionTerminalReceipt,
                NodeExecutionState::Aborting,
                Some(AbortCause::QueryFailed),
            );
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
                NodeExecutionInput::Summary {
                    task: task(1),
                    generation: NonZeroU64::new(2).unwrap(),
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
    fn a_preparation_failure_before_its_ordered_close_is_not_preempted_by_node_execution_abort() {
        use novarocks_execution_types::{
            SafeDetail, TaskFailure, TaskFailurePhase,
            failure::{FailureClass, FailureFact, FailureReason, domain},
        };
        use novarocks_worker_decisions::proposal_summary::SourceId;
        use std::num::NonZeroU16;
        let mut core = core();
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
                NodeExecutionCommand::Abort {
                    cause: AbortCause::QueryFailed,
                },
            ),
            &mut port,
        )
        .unwrap();

        core.handle(
            at(0),
            NodeExecutionInput::PreparationBodyFailure {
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
            NodeExecutionInput::ApplyTaskClose {
                task: task(1),
                generation: NonZeroU64::new(2).unwrap(),
                intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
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
        let mut core = core();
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
        let begin = core
            .apply_fixture(
                at(0),
                rpc(
                    operation(5),
                    NodeExecutionCommand::Abort {
                        cause: AbortCause::QueryFailed,
                    },
                ),
                &mut port,
            )
            .unwrap();

        core.handle(
            at(0),
            NodeExecutionInput::Summary {
                task: task(1),
                generation: NonZeroU64::new(1).unwrap(),
                cut: None,
                summary: preceding,
            },
            &mut port,
        )
        .unwrap();
        let closed = core
            .handle(
                at(0),
                NodeExecutionInput::ApplyTaskClose {
                    task: task(1),
                    generation: NonZeroU64::new(2).unwrap(),
                    intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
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
                .contains(&NodeExecutionEffect::DisposeSource {
                    task: task(1),
                    source: SourceId(17)
                })
        );
        assert_node_execution_acknowledgement(
            &begin.requests,
            port.request_token(operation(5)),
            OperationOutcome::Accepted,
            NodeExecutionState::Aborting,
            Some(AbortCause::QueryFailed),
        );
        assert!(!core.task(task(1)).unwrap().actual_stopped);
        assert!(!core.task(task(1)).unwrap().resources_converged);
    }
    #[test]
    fn succeeded_proposal_requires_actual_stop_and_complete_output_before_handoff() {
        use novarocks_worker_decisions::node_execution::CoreError;
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        loaded(&mut core, &mut port, 1);
        for complete_output in [false, true] {
            core.handle(
                at(0),
                NodeExecutionInput::OutputFacts {
                    task: task(1),
                    facts: TaskOutputFacts::new(complete_output),
                },
                &mut port,
            )
            .unwrap();
            assert_eq!(
                core.handle(
                    at(0),
                    NodeExecutionInput::Proposal {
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
        let _stopped = core
            .handle(
                at(0),
                NodeExecutionInput::Physical {
                    task: task(1),
                    fact: PhysicalFact::ActualStopped,
                },
                &mut port,
            )
            .unwrap();

        let _accepted = core
            .handle(
                at(0),
                NodeExecutionInput::Proposal {
                    task: task(1),
                    proposal: proposal(TaskConclusion::Succeeded),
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
        assert_eq!(
            core.task(task(1)).unwrap().conclusion.accepted,
            Some(TaskConclusion::Succeeded)
        );
    }
    #[test]
    fn completion_intent_waits_for_the_original_action_and_fact_exit_without_waiting_for_preparation()
     {
        let (mut core, mut port) = completion_fixture();
        let admitted = port.calls.len();
        let intent = completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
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
            NodeExecutionInput::CompletionExited {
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
                .any(|effect| matches!(effect, NodeExecutionEffect::RetireTask { .. }))
        );
        let published = record.published.clone();
        assert!(
            completion_step(
                &mut core,
                &mut port,
                NodeExecutionInput::CompletionExited {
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
        use novarocks_worker_decisions::node_execution::CoreError;
        let (mut core, mut port) = completion_fixture();
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
        assert_eq!(
            core.handle(
                at(0),
                NodeExecutionInput::Proposal {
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
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        assert!(core.task(task(1)).unwrap().completion_success_pending);
        assert_eq!(core.task(task(1)).unwrap().state, TaskState::Running);
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::OutputFacts {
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
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: Some(TaskOutputFacts::new(true)),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Physical {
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
        use novarocks_worker_decisions::node_execution::PreparationExitOwner;
        let (mut core, mut port) = completion_fixture();
        for preparation_exit_owner in [
            PreparationExitOwner::Admission,
            PreparationExitOwner::Preparation,
        ] {
            completion_step(
                &mut core,
                &mut port,
                NodeExecutionInput::PreparationExitHold {
                    task: task(1),
                    preparation_exit_owner,
                    held: true,
                },
            );
        }
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: Some(TaskOutputFacts::new(true)),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Physical {
                task: task(1),
                fact: PhysicalFact::PreparationBodyExited,
            },
        );
        assert!(core.task(task(1)).unwrap().runtime_actual_stopped_received);
        assert!(!core.task(task(1)).unwrap().actual_stopped);
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::PreparationExitHold {
                task: task(1),
                preparation_exit_owner: PreparationExitOwner::Admission,
                held: false,
            },
        );
        assert!(core.task(task(1)).unwrap().conclusion.accepted.is_none());
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::PreparationExitHold {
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
    fn successful_root_production_waits_for_output_and_drain_reply_follows_the_terminal_publication()
     {
        use novarocks_worker_decisions::node_execution::RootDrainVerdict;
        let (mut core, mut port) = completion_fixture();
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Flushing { task: task(1) },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        assert_eq!(core.task(task(1)).unwrap().state, TaskState::Flushing);
        assert!(core.task(task(1)).unwrap().completion_success_pending);
        // The channel fact keeps the same original correlation even after the
        // data wait deadline. It does not re-enter business RPC admission.
        port.next_node_execution_input += 1;
        let token = NonZeroU64::new(1_000_000 + port.next_node_execution_input).unwrap();
        port.node_execution_tokens.insert(operation(10), token);
        let drained = core
            .handle_root_end_acknowledged(
                at(0),
                RequestReplyTag {
                    token,
                    operation: operation(10),
                    deadline: at(0),
                },
                task(1),
                &mut port,
            )
            .unwrap();

        let record = core.task(task(1)).unwrap();
        assert_eq!(record.state, TaskState::Finished);
        let terminal_version = drained
            .effects
            .iter()
            .find_map(|effect| match effect {
                NodeExecutionEffect::PublishTask {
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
            matches!(reply.body.as_ref(), NodeExecutionReplyBody::RootDrain(RootDrainVerdict::Published(version)) if *version == terminal_version)
        );
        assert!(record.output.responsibility_complete());
        assert!(
            !record.output_released,
            "consumer ACK is separate from output ownership release"
        );
    }
    #[test]
    fn a_cancellation_between_success_intent_and_exit_keeps_its_conclusion_and_independent_output()
    {
        let (mut core, mut port) = completion_fixture();
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: Some(TaskOutputFacts::new(true)),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(10),
                NodeExecutionCommand::Cancel {
                    task: task(1),
                    reason: CancelReason::UpstreamNoLongerNeeded,
                },
            ),
        );
        assert_eq!(core.task(task(1)).unwrap().state, TaskState::Canceling);
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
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
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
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
                NodeExecutionCommand::Cancel {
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
        use novarocks_worker_decisions::node_execution::TaskReadCommand;
        let (mut core, mut port) = completion_fixture();
        let command = TaskReadCommand::Cancel {
            reason: CancelReason::UpstreamNoLongerNeeded,
        };
        assert!(matches!(
            command.into_command(task(1)),
            NodeExecutionCommand::Cancel { task: identity, reason: CancelReason::UpstreamNoLongerNeeded }
                if identity == task(1)
        ));
        let token = NonZeroU64::new(9_000_020).unwrap();
        let original = RequestReplyTag {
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
                NodeExecutionCommand::AwaitTaskReadSeal {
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
                NodeExecutionInput::ResumeTaskRead {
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
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: Some(TaskOutputFacts::new(true)),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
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
                NodeExecutionInput::ResumeTaskRead {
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
            NodeExecutionReplyBody::Task { outcome: OperationOutcome::Accepted, status }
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
                NodeExecutionInput::ResumeTaskRead {
                    request: token,
                    task: task(1),
                },
                &mut port,
            )
            .unwrap();
        assert!(repeated.requests.is_empty() && repeated.effects.is_empty());

        let expiring_token = NonZeroU64::new(9_000_021).unwrap();
        let expiring = RequestReplyTag {
            token: expiring_token,
            operation: operation(198),
            deadline: at(2),
        };
        let waiting = core
            .handle_request(
                at(1),
                expiring,
                NodeExecutionCommand::AwaitTaskReadSeal {
                    task: task(1),
                    command,
                },
                &mut port,
            )
            .unwrap();
        assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
        let expired = core
            .handle(at(2), NodeExecutionInput::Tick, &mut port)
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
                NodeExecutionInput::ResumeTaskRead {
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
        use novarocks_worker_decisions::node_execution::TaskReadCommand;
        let (mut core, mut port) = completion_fixture();
        let token = NonZeroU64::new(9_000_001).unwrap();
        let original = RequestReplyTag {
            token,
            operation: operation(190),
            deadline: at(2),
        };
        let waiting = core
            .handle_request(
                at(0),
                original,
                NodeExecutionCommand::AwaitTaskReadSeal {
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
                NodeExecutionInput::ResumeTaskRead {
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
                NodeExecutionInput::ResumeTaskRead {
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
                NodeExecutionInput::ResumeTaskRead {
                    request: token,
                    task: task(1),
                },
                &mut port,
            )
            .unwrap();
        assert!(repeated.requests.is_empty() && repeated.effects.is_empty());

        let token = NonZeroU64::new(9_000_002).unwrap();
        let expiring = RequestReplyTag {
            token,
            operation: operation(191),
            deadline: at(2),
        };
        let waiting = core
            .handle_request(
                at(1),
                expiring,
                NodeExecutionCommand::AwaitTaskReadSeal {
                    task: task(1),
                    command: TaskReadCommand::FinalInfo {
                        stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
                    },
                },
                &mut port,
            )
            .unwrap();
        assert!(waiting.requests.is_empty() && waiting.effects.is_empty());
        let expired = core
            .handle(at(2), NodeExecutionInput::Tick, &mut port)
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
                NodeExecutionInput::ResumeTaskRead {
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

        let token = NonZeroU64::new(9_000_003).unwrap();
        let completed = RequestReplyTag {
            token,
            operation: operation(192),
            deadline: at(5),
        };
        core.handle_request(
            at(3),
            completed,
            NodeExecutionCommand::AwaitTaskReadSeal {
                task: task(1),
                command: TaskReadCommand::FinalInfo {
                    stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
                },
            },
            &mut port,
        )
        .unwrap();
        let closed = core
            .handle(
                at(3),
                NodeExecutionInput::RequestCompleted {
                    operation: token,
                    outcome: OperationOutcome::NodeExecutionTerminalReceipt,
                },
                &mut port,
            )
            .unwrap();
        assert_eq!(closed.requests.len(), 1);
        assert_eq!(closed.requests[0].request, completed);
        let late = core
            .handle(
                at(3),
                NodeExecutionInput::ResumeTaskRead {
                    request: token,
                    task: task(1),
                },
                &mut port,
            )
            .unwrap();
        assert!(late.requests.is_empty() && late.effects.is_empty());
        let token = NonZeroU64::new(9_000_004).unwrap();
        let unknown = RequestReplyTag {
            token,
            operation: operation(195),
            deadline: at(5),
        };
        let refused = core
            .handle_request(
                at(3),
                unknown,
                NodeExecutionCommand::AwaitTaskReadSeal {
                    task: task(2),
                    command: TaskReadCommand::FinalInfo {
                        stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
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
                NodeExecutionInput::ResumeTaskRead {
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
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Proposal {
                task: task(1),
                proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Aborted(
                    AbortCause::PeerTaskFailed,
                ))),
            },
        );
        let stopping = completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Adjudicate { task: task(1) },
        );
        assert_eq!(
            stopping
                .effects
                .iter()
                .filter(|effect| matches!(effect, NodeExecutionEffect::StopTask { .. }))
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
            NodeExecutionInput::Summary {
                task: task(1),
                generation: NonZeroU64::new(1).unwrap(),
                cut: None,
                summary,
            },
        );
        assert!(
            !refined
                .effects
                .iter()
                .any(|effect| matches!(effect, NodeExecutionEffect::StopTask { .. })),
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
            NodeExecutionInput::CompletionExited {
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
            NodeExecutionInput::Summary {
                task: task(1),
                generation: NonZeroU64::new(1).unwrap(),
                cut: None,
                summary: late,
            },
        );
        assert!(
            discarded
                .effects
                .contains(&NodeExecutionEffect::DisposeSource {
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
    fn both_predecessor_summaries_are_adjudicated_before_a_pending_completion_can_seal_the_result()
    {
        use novarocks_worker_decisions::proposal_summary::{ProposalSummary, SourceId};
        let (mut core, mut port) = completion_fixture();
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Proposal {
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
            NodeExecutionInput::Summary {
                task: task(1),
                generation: NonZeroU64::new(1).unwrap(),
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
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(10),
                NodeExecutionCommand::Cancel {
                    task: task(1),
                    reason: CancelReason::UpstreamNoLongerNeeded,
                },
            ),
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Finish { task: task(1) },
        );
        assert_eq!(core.task(task(1)).unwrap().state, TaskState::Canceled);
        assert!(!core.task(task(1)).unwrap().actual_stopped);
        assert!(!core.task(task(1)).unwrap().completion_success_pending);
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        assert_eq!(core.task(task(1)).unwrap().state, TaskState::Canceled);
    }
    #[test]
    fn completion_intent_rejects_unowned_uninstalled_or_incomplete_positive_output_facts() {
        use novarocks_worker_decisions::node_execution::CoreError;
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        for input in [
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
            NodeExecutionInput::CompletionExited {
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
                NodeExecutionInput::CompletionIntent {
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
            NodeExecutionInput::Installed { task: task(1) },
        );
        assert_eq!(
            core.handle(
                at(0),
                NodeExecutionInput::CompletionIntent {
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
        for a in 0..5 {
            for b in 0..5 {
                for c in 0..5 {
                    for d in 0..5 {
                        let (mut core, mut port) = completion_fixture();
                        completion_step(
                            &mut core,
                            &mut port,
                            NodeExecutionInput::CompletionIntent {
                                task: task(1),
                                completed_output: None,
                            },
                        );
                        completion_step(
                            &mut core,
                            &mut port,
                            NodeExecutionInput::CompletionExited {
                                task: task(1),
                                operators: None,
                                counters: novarocks_execution_types::TaskExecutionCounters::default(
                                ),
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
                                NodeExecutionInput::Physical {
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
                                    NodeExecutionInput::Proposal {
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
                                NodeExecutionInput::Summary {
                                    task: task(1),
                                    generation: NonZeroU64::new(1).unwrap(),
                                    cut: None,
                                    summary,
                                },
                                &mut port,
                            )
                            .unwrap();
                        let (generation, intent) = step
                            .effects
                            .iter()
                            .find_map(|effect| match effect {
                                NodeExecutionEffect::ApplyTaskClose {
                                    generation, intent, ..
                                } => Some((*generation, *intent)),
                                _ => None,
                            })
                            .unwrap();
                        core.handle(
                            at(31),
                            NodeExecutionInput::ApplyTaskClose {
                                task: task(1),
                                generation,
                                intent,
                            },
                            &mut port,
                        )
                        .unwrap();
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
    }
    #[test]
    fn task_close_retries_a_stopped_pending_success_as_the_existing_abort() {
        let (mut core, mut port) = completion_fixture();
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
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
                NodeExecutionCommand::Abort {
                    cause: AbortCause::PeerTaskFailed,
                },
            ),
        );

        let closed = completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::ApplyTaskClose {
                task: task(1),
                generation: NonZeroU64::new(2).unwrap(),
                intent: novarocks_worker_decisions::node_execution::TaskCloseIntent::Abort(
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
            NodeExecutionEffect::PublishTask {
                state: TaskState::Aborted,
                ..
            }
        )));
    }
    #[test]
    fn a_root_drain_applies_its_positive_output_before_finishing_a_buffered_peer_abort() {
        use novarocks_worker_decisions::node_execution::RootDrainVerdict;
        let (mut core, mut port) = completion_fixture();
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionIntent {
                task: task(1),
                completed_output: None,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::CompletionExited {
                task: task(1),
                operators: None,
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::Proposal {
                task: task(1),
                proposal: proposal(TaskConclusion::Terminated(TerminationDetail::Aborted(
                    AbortCause::PeerTaskFailed,
                ))),
            },
        );
        // The channel fact keeps the same original correlation even after the
        // data wait deadline. It does not re-enter business RPC admission.
        port.next_node_execution_input += 1;
        let token = NonZeroU64::new(1_000_000 + port.next_node_execution_input).unwrap();
        port.node_execution_tokens.insert(operation(10), token);
        let drained = core
            .handle_root_end_acknowledged(
                at(0),
                RequestReplyTag {
                    token,
                    operation: operation(10),
                    deadline: at(0),
                },
                task(1),
                &mut port,
            )
            .unwrap();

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
            matches!(reply.body.as_ref(), NodeExecutionReplyBody::RootDrain(RootDrainVerdict::Published(version)) if *version == record.version)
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
            NodeExecutionInput::Proposal {
                task: task(1),
                proposal: completion_failure(77),
            },
        );
        let finish = completion_step(
            &mut core,
            &mut port,
            NodeExecutionInput::FinishWithOutput {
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
        NodeExecutionEffect::PublishTask { task: original, state: TaskState::Failed, snapshot, .. }
            if *original == task(1) && *snapshot == record.published
    )).expect("the original failure and output are published together");
        let finalized = finish
        .effects
        .iter()
        .position(|effect| {
            matches!(effect,
                NodeExecutionEffect::FinalizeTaskExecution { task: original, normally_stopped: false }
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
            NodeExecutionInput::FinishWithOutput {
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
            NodeExecutionInput::Summary {
                task: task(1),
                generation: NonZeroU64::new(1).unwrap(),
                cut: None,
                summary,
            },
        );
        let actual = consumed
            .effects
            .iter()
            .find_map(|effect| match effect {
                NodeExecutionEffect::SummaryConsumed { diagnostics, .. } => Some(diagnostics),
                _ => None,
            })
            .expect("the existing summary receipt carries the author's bounded view");
        assert_eq!(actual, &core.task(task(1)).unwrap().diagnostics);
        assert_eq!(actual.entries.len(), 4);
        assert_eq!(actual.dropped, 3);
    }
}
mod terminal_observation {
    use crate::fixtures::terminal::*;
    #[test]
    fn one_observation_finishes_the_existing_cancel_or_original_failure_and_keeps_final_statistics()
    {
        for originating in [false, true] {
            let mut model = Model::new();
            let proposed = if originating {
                failure(77, FailureEvidence::Originating)
            } else {
                cancel()
            };
            let expected = proposed.conclusion.clone();
            model.apply(NodeExecutionInput::Proposal {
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
                        NodeExecutionEffect::PublishTask {
                            state: TaskState::Failed | TaskState::Canceled,
                            ..
                        }
                    )
                })
                .unwrap();
            let output = observed.effects.iter().position(|effect| matches!(effect, NodeExecutionEffect::LocalTaskProgress {snapshot, ..} if snapshot.output_released())).unwrap();
            assert!(terminal < output);
            model.complete(finish(true).final_statistics);
            let info = model.final_info(10);
            assert_eq!(info.operator_stats(), statistics(7));
            assert!(info.operator_stats_truncated());
        }
    }
    #[test]
    fn lease_expiry_and_two_failure_candidates_remain_inside_the_actual_step_budget() {
        for prior_cancel in [false, true] {
            for lease_expired in [false, true] {
                let mut model = Model::new();
                if prior_cancel {
                    model.apply(NodeExecutionInput::Proposal {
                        task: task(),
                        proposal: cancel(),
                    });
                    model.apply(NodeExecutionInput::Adjudicate { task: task() });
                }
                model.other_physical_gates();
                model.complete(finish(true).final_statistics);
                model.apply(NodeExecutionInput::Proposal {
                    task: task(),
                    proposal: failure(11, FailureEvidence::StopObservation),
                });
                model.apply(NodeExecutionInput::Proposal {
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
                if !lease_expired {
                    assert!(has_retire(&observed));
                }
                if lease_expired {
                    let (generation, intent) = observed
                        .effects
                        .iter()
                        .find_map(|effect| match effect {
                            NodeExecutionEffect::ApplyTaskClose {
                                generation, intent, ..
                            } => Some((*generation, *intent)),
                            _ => None,
                        })
                        .unwrap();
                    assert!(has_retire(&model.apply(
                        NodeExecutionInput::ApplyTaskClose {
                            task: task(),
                            generation,
                            intent
                        }
                    )));
                    assert!(observed.effects.iter().any(|effect| matches!(
                        effect,
                        NodeExecutionEffect::CloseExternalAdmission { .. }
                    )));
                }
                let released = observed
                    .effects
                    .iter()
                    .filter(|effect| matches!(effect, NodeExecutionEffect::DisposeSource { .. }))
                    .count();
                assert!(released >= 1);
                if prior_cancel {
                    assert_eq!(released, 2);
                }
                assert_eq!(model.final_info(20).operator_stats(), statistics(7));
            }
        }
    }
    #[test]
    fn cancellation_between_the_grouped_success_intent_and_exit_keeps_its_winning_conclusion() {
        let mut model = Model::new();
        model.observe(success(true));
        model.apply(NodeExecutionInput::Proposal {
            task: task(),
            proposal: cancel(),
        });
        model.apply(NodeExecutionInput::Adjudicate { task: task() });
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
        assert_eq!(model.final_info(40).operator_stats(), statistics(7));
    }
}
