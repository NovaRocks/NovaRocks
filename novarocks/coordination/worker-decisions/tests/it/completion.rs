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

use super::node_support::*;
use novarocks_execution_types::TaskFailurePhase;
use novarocks_worker_decisions::proposal_summary::Diagnostic;

fn failure(n: u64) -> Proposal {
    let mut proposal = completion_failure(n);
    let TaskConclusion::Terminated(TerminationDetail::Failed(failure)) = &proposal.conclusion
    else {
        unreachable!()
    };
    proposal.diagnostic = Some(Diagnostic {
        phase: failure.phase(),
        fact: failure.fact(),
        detail: failure.detail().clone(),
        cleanup: false,
    });
    proposal
}

fn cleanup(n: u64) -> Proposal {
    let mut proposal = failure(n);
    proposal.cleanup = true;
    proposal.diagnostic.as_mut().unwrap().cleanup = true;
    proposal
}

fn peer() -> Proposal {
    proposal(TaskConclusion::Terminated(TerminationDetail::Aborted(
        AbortCause::PeerTaskFailed,
    )))
}

#[test]
fn original_failure_survives_cancel_abort_and_drivers_stopped() {
    let mut m = Model::running();
    let failed = m.send(propose([failure(1)]));
    assert!(matches!(&failed[..], [
        Effect::PublishConclusion { source: Some(SourceId(1)), .. },
        Effect::PublishTask { snapshot, .. }, Effect::StopTask { .. }
    ] if snapshot.state() == TaskState::Failing));
    let canceled = m.command(cancel());
    expect(&canceled, OperationOutcome::Accepted);
    assert!(
        matches!(reply(&canceled).body.as_ref(), Body::Task { status, .. } if status.state() == TaskState::Failing)
    );
    expect(&m.command(abort()), OperationOutcome::Accepted);
    let stopped = m.send(Input::DriversStopped { task: task(1) });
    assert!(matches!(
        stopped.as_slice(),
        [Effect::AcknowledgeStopped { .. }]
    ));
    assert_eq!(m.state(1), TaskState::Failing);
    let terminal = m.send(outcome(false));
    assert_eq!(
        retirement(&terminal),
        Some(TaskIngressRetirement::FailureStop)
    );
    assert_eq!(m.state(1), TaskState::Failed);
    m.send(exited(1));
    assert_eq!(
        m.core.decided_task(task(1)).unwrap().source(),
        Some(SourceId(1))
    );
}

#[test]
fn a_later_failure_is_diagnostic_after_abort_and_its_source_is_disposed() {
    let mut m = Model::running();
    m.command(abort());
    let effects = m.send(propose([failure(9)]));
    assert!(
        matches!(effects.as_slice(), [Effect::PublishDiagnostics { diagnostics, .. }, Effect::DisposeSource { task: t, source: SourceId(9) }] if *t == task(1) && diagnostics.entries.len() == 1)
    );
    assert_eq!(
        retirement(&m.finish(false)),
        Some(TaskIngressRetirement::FailureStop)
    );
    m.send(exited(1));
    let decided = m.core.decided_task(task(1)).unwrap();
    assert_eq!(decided.status().state(), TaskState::Aborted);
    assert_eq!(
        decided.diagnostics().entries,
        vec![failure(9).diagnostic.unwrap()]
    );
}

#[test]
fn a_peer_abort_refines_once_without_reissuing_stop_and_never_after_sealing() {
    let mut m = Model::running();
    m.command(Command::Abort {
        cause: AbortCause::PeerTaskFailed,
        retention: retention(120),
    });
    let replacement = m.send(propose([failure(10)]));
    assert!(matches!(
        replacement.as_slice(),
        [
            Effect::PublishConclusion {
                generation: 2,
                source: Some(SourceId(10)),
                ..
            },
            Effect::PublishTask { .. }
        ]
    ));
    m.send(propose([failure(11)]));
    m.finish(false);
    m.send(exited(1));
    let late = m.send(propose([failure(12)]));
    assert!(matches!(
        late.as_slice(),
        [
            Effect::PublishDiagnostics { .. },
            Effect::DisposeSource {
                source: SourceId(12),
                ..
            }
        ]
    ));
    let decided = m.core.decided_task(task(1)).unwrap();
    assert_eq!(decided.source(), Some(SourceId(10)));
    assert_eq!(decided.diagnostics().entries.len(), 2);

    let mut sealed = Model::running();
    sealed.send(propose([peer()]));
    sealed.finish(false);
    sealed.send(propose([failure(13)]));
    assert_eq!(sealed.state(1), TaskState::Aborted);
}

#[test]
fn a_cleanup_error_fails_only_a_task_without_a_conclusion() {
    let mut m = Model::running();
    let effects = m.send(propose([cleanup(1)]));
    assert!(matches!(effects.as_slice(), [
        Effect::PublishConclusion { source: Some(SourceId(1)), cleanup: true, .. },
        Effect::PublishTask { snapshot, .. }, Effect::StopTask { .. }
    ] if snapshot.state() == TaskState::Failing));
    m.finish(false);
    m.send(exited(1));
    let record = m.core.decided_task(task(1)).unwrap();
    assert_eq!(record.status().state(), TaskState::Failed);
    assert!(record.diagnostics().entries.is_empty());
}

#[test]
fn adjacent_proposals_match_individual_decisions_and_expected_first_cause() {
    let canceled = proposal(TaskConclusion::Terminated(TerminationDetail::Canceled(
        CancelReason::UpstreamNoLongerNeeded,
    )));
    for (proposals, expected, source, count) in [
        (
            vec![peer(), failure(1), failure(2)],
            TaskState::Failed,
            Some(SourceId(1)),
            1,
        ),
        (
            vec![canceled.clone(), failure(1), failure(2)],
            TaskState::Canceled,
            None,
            2,
        ),
        (
            vec![failure(7), canceled.clone(), failure(8)],
            TaskState::Failed,
            Some(SourceId(7)),
            1,
        ),
        // A cleanup error never replaces an earlier conclusion, including
        // the abort derived from a failed peer. A real failure still does.
        (vec![peer(), cleanup(3)], TaskState::Aborted, None, 1),
        (
            vec![peer(), cleanup(3), failure(4)],
            TaskState::Failed,
            Some(SourceId(4)),
            1,
        ),
        (vec![canceled, cleanup(3)], TaskState::Canceled, None, 1),
        (
            vec![failure(1), cleanup(3)],
            TaskState::Failed,
            Some(SourceId(1)),
            1,
        ),
        (
            vec![cleanup(3), failure(1), peer()],
            TaskState::Failed,
            Some(SourceId(3)),
            1,
        ),
    ] {
        for merge in [false, true] {
            let mut m = Model::running();
            if merge {
                m.send(propose(proposals.clone()));
            } else {
                for proposal in proposals.clone() {
                    m.send(propose([proposal]));
                }
            }
            m.finish(false);
            m.send(exited(1));
            let record = m.core.decided_task(task(1)).unwrap();
            assert_eq!(record.status().state(), expected);
            assert_eq!(record.source(), source);
            assert_eq!(record.diagnostics().entries.len(), count);
        }
    }
}

#[test]
fn success_is_published_before_retirement_and_another_cancel_reads_that_version() {
    let mut m = Model::running();
    let effects = m.finish(true);
    assert!(matches!(effects.as_slice(), [
        Effect::PublishConclusion { conclusion: TaskConclusion::Succeeded, .. },
        Effect::PublishTask { snapshot, .. }, Effect::PermitRetirement { mode: TaskIngressRetirement::NormalClose, .. }
    ] if snapshot.state() == TaskState::Finished));
    let terminal = m.core.status(task(1)).unwrap().clone();
    for after_join in [false, true] {
        if after_join {
            m.send(exited(1));
        }
        let effects = m.command(cancel());
        assert!(
            matches!(reply(&effects).body.as_ref(), Body::Task { status, .. } if status.as_ref() == &terminal)
        );
    }
}

#[test]
fn success_requires_stopped_drivers_and_positive_production_facts() {
    let mut m = Model::running();
    m.reject(outcome(true));
    let mut m = Model::running();
    m.reject(propose([proposal(TaskConclusion::Succeeded)]));
    let mut m = Model::running();
    m.send(Input::DriversStopped { task: task(1) });
    m.reject(outcome(false));
    let mut m = Model::running();
    m.send(Input::DriversStopped { task: task(1) });
    let mut input = outcome(true);
    if let Input::ExecutionOutcome { outcome, .. } = &mut input {
        outcome.intent = TerminalIntent::SuccessfulProduction {
            completed_output: TaskOutputFacts::new(false),
        };
    }
    m.reject(input);
}

#[test]
fn a_canceled_task_closes_normally_only_when_it_was_installed_and_may_withdraw() {
    for (installed, must_drain, aborting, mode) in [
        (true, false, false, TaskIngressRetirement::NormalClose),
        (true, true, false, TaskIngressRetirement::FailureStop),
        (true, false, true, TaskIngressRetirement::FailureStop),
        (false, false, false, TaskIngressRetirement::FailureStop),
    ] {
        let mut m = Model::active();
        let mut creation = create(1);
        if let Command::Create {
            must_drain: strict, ..
        } = &mut creation
        {
            *strict = must_drain;
        }
        m.command(creation);
        if installed {
            m.send(install(1));
        }
        m.command(cancel());
        if aborting {
            m.command(abort());
        }
        m.send(Input::DriversStopped { task: task(1) });
        assert_eq!(retirement(&m.send(outcome(false))), Some(mode));
    }
}

#[test]
fn delivery_failure_targets_each_live_phase_or_fails_the_empty_node() {
    let mut m = Model::running();
    m.command(create(2));
    let failed = m.send(Input::DeliveryFailed {
        failure: Box::new(failure(1)),
    });
    assert_eq!(
        failed
            .iter()
            .filter(|effect| matches!(effect, Effect::StopTask { .. }))
            .count(),
        2
    );
    for (n, phase) in [
        (1, TaskFailurePhase::Execution),
        (2, TaskFailurePhase::Preparation),
    ] {
        assert!(
            matches!(m.core.status(task(n)).unwrap().termination(), Some(TerminationDetail::Failed(error)) if error.phase() == phase)
        );
    }
    assert_eq!(m.core.state(), NodeExecutionState::Active);
    m.finish(false);
    m.send(exited(1));
    m.send(exited(2));
    let empty = m.send(Input::DeliveryFailed {
        failure: Box::new(failure(2)),
    });
    assert!(matches!(empty.first(), Some(Effect::AssignDeliverySource {
        source: SourceId(2), tasks
    }) if tasks.is_empty()));
    assert_eq!(m.core.state(), NodeExecutionState::Aborting);
}

#[test]
fn job_panic_is_a_task_failure_and_a_real_join_without_overwriting_the_first_cause() {
    for stopped in [false, true] {
        let mut m = Model::running();
        if stopped {
            m.command(cancel());
        }
        let counters = novarocks_execution_types::TaskExecutionCounters {
            committed_write_rows: Some(5),
            unknown_write_rows: Some(1),
            ..Default::default()
        };
        let exit = m.send(Input::JobPanicked(JobPanic::Execute {
            task: task(1),
            failure: Box::new(failure(1)),
            counters: Box::new(counters),
        }));
        assert!(exit.iter().any(|effect| matches!(effect,
            Effect::PublishFinalCounters(receipt) if receipt.final_counters() == counters
        )));
        assert_eq!(
            m.state(1),
            if stopped {
                TaskState::Canceled
            } else {
                TaskState::Failed
            }
        );
        assert!(
            m.core
                .decided_task(task(1))
                .unwrap()
                .convergence()
                .actual_stopped()
        );
        assert_eq!(m.core.state(), NodeExecutionState::Active);
    }
}

#[test]
fn delivery_uses_the_roster_after_earlier_decisions_in_the_same_batch() {
    let mut m = Model::running();
    m.command(create(3));
    m.send(install(3));
    m.send(Input::ReadyToRun { task: task(3) });
    // Keep all effects pending, exactly as in a writer turn.
    let mut effects = m.command(cancel());
    effects.extend(m.command(create(2)));
    let delivery = m.send(Input::DeliveryFailed {
        failure: Box::new(failure(27)),
    });
    assert!(
        matches!(delivery.first(), Some(Effect::AssignDeliverySource {
        source: SourceId(27), tasks
    }) if tasks.len() == 3 && (1..=3).all(|n| tasks.contains(&task(n))))
    );
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Accept { task: id, .. } if *id == task(2)))
    );
    assert!(delivery.iter().any(
        |e| matches!(e, Effect::DisposeSource { task: id, source: SourceId(27) } if *id == task(1))
    ));
    assert!(matches!(
        m.core.status(task(1)).unwrap().termination(),
        Some(TerminationDetail::Canceled(_))
    ));
    for (n, phase) in [
        (2, TaskFailurePhase::Preparation),
        (3, TaskFailurePhase::Execution),
    ] {
        assert!(
            delivery
                .iter()
                .any(|e| matches!(e, Effect::PublishConclusion {
            task: id, source: Some(SourceId(27)),
            conclusion: TaskConclusion::Terminated(TerminationDetail::Failed(f)), ..
        } if *id == task(n) && f.phase() == phase))
        );
    }
}
