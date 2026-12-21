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

//! Only accepted stop events on the current stream may move a Task counter.

use super::*;
use novarocks_execution_types::{
    TaskExecutionCounters, TaskFinalCounters, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion, TaskStopVersion,
};
fn observe(core: &mut Core, p: Part, fact: ObservationFact) -> Result<(), Error> {
    core.observe(
        ObservationBatch::new(vec![ReceivedObservation {
            node_execution: p,
            generation: id(1),
            received_at: core.now,
            opening: ObservationOpening {
                started_at: core.now,
                opened_at: Some(core.now),
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact,
            },
        }])
        .unwrap(),
    )
}
fn active() -> (Core, Part, Task) {
    let (mut core, step) = boot(start());
    let (send, batch) = batches(&step).next().unwrap();
    let header = batch.header().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let task = core.execution.tasks_for_node_execution(p)[0];
    let result = submit(&mut core, send, confirmed(header));
    assert!(
        result
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::OpenSubscription(_)))
    );
    (core, p, task)
}
#[test]
fn convergence_protocol_errors_leave_the_cursor_unchanged() {
    let (mut core, p, _) = active();
    let foreign = core
        .execution
        .graph()
        .tasks()
        .find(|node| node.node_execution() != p)
        .unwrap()
        .identity();
    let counters = TaskFinalCounters::actual_stopped(
        foreign,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    assert!(observe(&mut core, p, ObservationFact::FinalCounters(counters)).is_err());
    assert!(core.execution.take_counter_changes().is_empty());
    assert_eq!(
        core.execution
            .begin_covered_subscription(p, id(2))
            .unwrap()
            .resume,
        0
    );
}
#[test]
fn late_status_publication_allows_prior_cleanup_receipts_to_retire() {
    let (mut core, p, task) = active();
    core.stop_business(true).unwrap();
    core.begin_convergence(core.now.saturating_add(core.budget))
        .unwrap();
    core.drive_convergence().unwrap();
    let request = core
        .effects
        .iter()
        .find_map(|effect| match effect.body {
            EffectBody::ObserveProcess {
                request,
                node_execution,
            } if node_execution == p => Some(request),
            _ => None,
        })
        .unwrap();
    let status = TaskStatus::try_new_with_installed(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
        true,
    )
    .unwrap();
    observe(&mut core, p, ObservationFact::Status(status)).unwrap();
    let step = core
        .handle(core.now, claim(core.sources.actor), AttemptInput::Timer)
        .unwrap();
    let cut = step
        .effects
        .iter()
        .find(|e| matches!(e.body, EffectBody::Publish(Publication::ProtocolBatch(_))))
        .unwrap()
        .id;
    assert_eq!(
        step.selection,
        InputSelection::Prefer(core.sources.publication)
    );
    let step = core
        .handle(
            core.now,
            claim(core.sources.process),
            AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
                request,
                node_execution: p,
                sampled_at: core.now,
                observation: MembershipObservation::ExactOriginal,
            }),
        )
        .unwrap();
    assert!(!core.convergence.requests.contains_key(&request));
    assert_eq!(
        step.selection,
        InputSelection::Prefer(core.sources.publication)
    );
    assert_eq!(core.publishing.unwrap().0, cut);
    core.handle(
        core.now,
        claim(core.sources.publication),
        AttemptInput::Executor(ExecutorFact::PublicationApplied {
            effect: cut,
            result: Ok(PublicationApplied::ProtocolBatch { published: true }),
        }),
    )
    .unwrap();
    assert!(core.publishing.is_none());
}

#[test]
fn covered_convergence_publishes_final_counters_after_the_terminal_status() {
    let (mut core, p, task) = active();
    let status = TaskStatus::try_new_with_installed(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
        true,
    )
    .unwrap();
    observe(&mut core, p, ObservationFact::Status(status)).unwrap();
    assert!(core.execution.take_counter_changes().is_empty());
    let counters = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    for _ in 0..2 {
        observe(&mut core, p, ObservationFact::FinalCounters(counters)).unwrap();
    }
    core.counters().unwrap();
    assert_eq!(core.effects.iter().filter(|e|matches!(&e.body,EffectBody::Publish(Publication::Counter(CounterObservation::Stopped(fact))) if *fact==counters)).count(),1);
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .counts
            .is_empty()
    );
}

#[test]
fn computation_ready_starts_normal_drain_without_a_root_seal() {
    use novarocks_coordination_types::{AttemptComputationCut, LogicalToAttempt};
    use novarocks_execution_types::{
        NodeExecutionReceipt, NodeExecutionState, ReleaseOutcome, root_result::RootResultEnd,
    };
    let mut input = start();
    for h in input.plan.headers.values_mut() {
        h.has_runtime_filter = true;
    }
    let (mut core, step) = boot(input);
    let mut members = Vec::new();
    for (send, batch) in batches(&step) {
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        submit(&mut core, send, confirmed(batch.header().unwrap()));
        members.push((p, core.execution.tasks_for_node_execution(p)[0]));
    }
    let root = core.execution.graph().root_identity();
    members.sort_by_key(|(_, t)| *t != root);
    let end = core.now.saturating_add(Duration::from_secs(3));
    let cut = AttemptComputationCut {
        activation: core.activation,
        root,
        cut: core.now,
        diagnostic_deadline: core.now.saturating_add(Duration::from_secs(1)),
        convergence_deadline: end,
        end: RootResultEnd {
            sequence: id(1),
            output_rows: 1,
        },
    };
    let finish = |task| {
        TaskStatus::try_new_with_installed(
            task,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
            true,
        )
        .unwrap()
    };
    observe(
        &mut core,
        members[0].0,
        ObservationFact::Status(finish(root)),
    )
    .unwrap();
    let msg = LogicalToAttempt {
        activation: core.activation,
        body: Command::BeginConvergence {
            mode: Mode::Normal,
            remote_deadline: end,
            computation_ready: Some(cut),
            retain_diagnostics: true,
        },
    };
    let step = core
        .handle(core.now, claim(core.sources.owner), AttemptInput::Port(msg))
        .unwrap();
    assert!(!step.stop_producing);
    assert!(!core.root.sealed());
    assert!(!core.execution.normal_drain_started());
    for &(p, t) in &members[1..] {
        observe(&mut core, p, ObservationFact::Status(finish(t))).unwrap();
    }
    core.execution.try_begin_normal_drain();
    assert!(core.execution.normal_drain_started());
    assert!(core.execution.diagnostics().requires_snapshot());
    // An internal execution has no client counter consumer.
    core.close_counter_observation().unwrap();
    core.stop_business(true).unwrap();
    core.drive_observation().unwrap();
    assert!(members.iter().all(|(p, task)| {
        core.execution
            .remote_node_execution(*p)
            .unwrap()
            .counts
            .contains(task)
    }));
    let releases = core
        .effects
        .iter()
        .filter_map(|e| match &e.body {
            EffectBody::SendBatch { batch }
                if batch.items()[0].kind() == Kind::ReleaseNodeExecution =>
            {
                Some((e.id, batch.items()[0].clone()))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(releases.len(), 3);
    let (send, op) = &releases[0];
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(op.worker_process_id())
        .unwrap();
    let t = core.execution.tasks_for_node_execution(p)[0];
    let accepted = worker(
        op,
        OperationOutcome::Accepted,
        AckPayload::Release {
            receipt: NodeExecutionReceipt::new(p, NodeExecutionState::Releasing),
            outcome: ReleaseOutcome::Released,
        },
    );
    core.receive(*send, op.operation_id(), Some(accepted))
        .unwrap();
    core.drive_observation().unwrap();
    assert!(core.info_requests.is_empty());
    let fact = TaskFinalCounters::actual_stopped(
        t,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    observe(&mut core, p, ObservationFact::FinalCounters(fact)).unwrap();
    core.drive_observation().unwrap();
    core.drive_observation().unwrap();
    assert_eq!(core.info_requests.len(), 1);
    core.now = cut.diagnostic_deadline;
    core.drive_observation().unwrap();
    assert!(
        core.execution
            .remote_node_execution(members[1].0)
            .unwrap()
            .observation_lost
    );
    assert_eq!(core.effects.iter().filter(|effect|matches!(effect.body,EffectBody::CollectNodeExecutionInfo{node_execution,deadline,..} if node_execution==p&&deadline<=cut.diagnostic_deadline)).count(),1);
}

#[test]
fn diagnostic_snapshot_keeps_early_data_and_excludes_late_data_until_actual_exit() {
    let (mut core, _) = boot(start());
    let (original, _) = core.issue().unwrap();
    core.diagnostic_publication = Some(original);
    let (foreign, _) = core.issue().unwrap();
    for (id, expected) in [(foreign, false), (original, true), (original, false)] {
        let step = core
            .handle(
                core.now,
                claim(core.sources.publication),
                AttemptInput::Executor(ExecutorFact::PublicationApplied {
                    effect: id,
                    result: Ok(PublicationApplied::Diagnostics),
                }),
            )
            .unwrap();
        assert_eq!(step.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::DiagnosticsPublished))),expected);
    }
}

#[test]
fn split_installation_and_catch_up_use_original_nodes_and_released_ranges() {
    use novarocks_coordination_types::StatusObservation;
    use novarocks_execution_types::{
        PlanNodeId, SplitOffer, SplitProgress, SplitSequence, TaskState, TaskStatusVersion,
    };
    let node = PlanNodeId::new(1).unwrap();
    let offer = |n| {
        let seq = SplitSequence::new(n).unwrap();
        SplitOffer::batch(seq, seq, false).unwrap()
    };
    let mut remote = crate::test_support::remote_with_scans(1, Box::new([node]));
    let identity = remote.identity();
    let running = |version| {
        TaskStatus::try_new(
            identity,
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Running,
            None,
            Default::default(),
        )
        .unwrap()
    };
    let snapshot = |version, received, dequeued| {
        running(version).with_split_progress(std::sync::Arc::from([SplitProgress {
            plan_node_id: node,
            received_through: received,
            dequeued_through: dequeued,
            queued_items: u64::from(received != dequeued),
            queued_bytes: if received == dequeued { 0 } else { 8 },
            window_bytes: 64 << 20,
            closed: false,
        }]))
    };
    assert!(remote.observe_status(&running(2)).is_err());
    assert!(remote.observe_status(&snapshot(2, Some(1), None)).is_err());
    assert_eq!(
        remote.observe_status(&snapshot(2, None, None)).unwrap(),
        StatusObservation::Accept
    );
    remote.note_split_release(node, offer(1));
    let first = snapshot(3, Some(1), None);
    assert_eq!(
        remote.observe_status(&first).unwrap(),
        StatusObservation::Accept
    );
    assert_eq!(
        remote.observe_status(&first).unwrap(),
        StatusObservation::Idempotent
    );
    assert!(
        remote
            .observe_status(&snapshot(3, Some(1), Some(1)))
            .is_err()
    );
    let catchup = snapshot(8, Some(2), Some(1));
    assert!(remote.observe_status(&catchup).is_err());
    remote.note_split_release(node, offer(2));
    assert_eq!(
        remote.observe_status(&catchup).unwrap(),
        StatusObservation::Accept
    );
    assert_eq!(
        remote.observe_status(&first).unwrap(),
        StatusObservation::Ignore
    );
    assert!(remote.observe_status(&snapshot(9, Some(1), None)).is_err());
    assert!(remote.observe_status(&running(9)).is_err());
    let mut successor = crate::test_support::remote_with_scans(2, Box::new([node]));
    assert!(successor.observe_status(&catchup).is_err());
    let mut empty = crate::test_support::remote_with_scans(1, Box::new([node]));
    assert_eq!(
        empty.observe_status(&snapshot(6, None, None)).unwrap(),
        StatusObservation::Accept
    );
}

#[test]
fn lifecycle_snapshot_does_not_report_local_exit_until_original_info_read_exits() {
    let mut input = start();
    input.observe_lifecycle_diagnostics = true;
    let (mut core, _) = boot(input);
    let (effect, _) = core.issue().unwrap();
    core.info_flights.insert(effect);
    core.stop_business(true).unwrap();
    core.begin_convergence(core.now.saturating_add(Duration::from_secs(1)))
        .unwrap();
    core.drive_convergence().unwrap();
    core.convergence.local_exited = true;
    core.drive_convergence().unwrap();
    assert!(!core.convergence.local_reported);
    let step = core
        .handle(
            core.now,
            claim(core.sources.actor),
            AttemptInput::Executor(ExecutorFact::ActualExit { effect }),
        )
        .unwrap();
    assert!(core.convergence.local_reported);
    assert!(step.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::ConvergenceProgress{local_exited:true,..}))));
}

#[test]
fn completed_attempt_keeps_task_stops_until_the_requested_profile_cut() {
    for requested in [false, true] {
        let mut input = start();
        input.activation.policy.retain_diagnostics = requested;
        for header in input.plan.headers.values_mut() {
            header.has_runtime_filter = false;
        }
        let (mut core, step) = boot(input);
        let (send, batch) = batches(&step).next().unwrap();
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        submit(&mut core, send, confirmed(batch.header().unwrap()));
        core.close_counter_observation().unwrap();
        core.terminal
            .poll(
                core.now,
                TerminalFacts {
                    success_ready: true,
                    wake: TerminalWake::Round,
                    selected_task: None,
                    horizon: None,
                },
                None,
            )
            .unwrap();
        core.stop_business(true).unwrap();
        core.drive_observation().unwrap();
        let row = core.execution.remote_node_execution(p).unwrap();
        assert_eq!(row.observation_lost, !requested);
        assert_eq!(row.counts.is_empty(), !requested);
        assert!(core.info_requests.is_empty());
        if requested {
            let task = core.execution.tasks_for_node_execution(p)[0];
            let counters = TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                TaskExecutionCounters::no_work(),
            );
            observe(&mut core, p, ObservationFact::FinalCounters(counters)).unwrap();
            core.drive_observation().unwrap();
            assert!(
                !core
                    .execution
                    .remote_node_execution(p)
                    .unwrap()
                    .observation_lost
            );
            assert!(
                core.execution
                    .remote_node_execution(p)
                    .unwrap()
                    .counts
                    .is_empty()
            );
            assert!(!core.execution.diagnostics().read_ready());
        }
    }
}

#[test]
fn stop_before_the_lifecycle_deadline_keeps_only_requested_rf_sources() {
    for (requested, has_rf) in [(true, true), (false, true), (true, false)] {
        let mut input = start();
        input.observe_lifecycle_diagnostics = requested;
        for h in input.plan.headers.values_mut() {
            h.has_runtime_filter = has_rf;
        }
        let (mut core, step) = boot(input);
        let (send, batch) = batches(&step).next().unwrap();
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        submit(&mut core, send, confirmed(batch.header().unwrap()));
        core.stop_business(false).unwrap();
        core.drive_observation().unwrap();
        let keep = requested && has_rf;
        let remote_node_execution = core.execution.remote_node_execution(p).unwrap();
        assert_eq!(remote_node_execution.observation_lost, !keep);
        assert_eq!(remote_node_execution.counts.is_empty(), !keep);
        assert!(core.info_requests.is_empty());
        let deadline = core.now.saturating_add(Duration::from_secs(1));
        core.begin_convergence(deadline).unwrap();
        core.drive_observation().unwrap();
        assert_eq!(
            core.execution
                .remote_node_execution(p)
                .unwrap()
                .observation_lost,
            !keep
        );
        core.now = deadline;
        core.drive_observation().unwrap();
        assert!(
            core.execution
                .remote_node_execution(p)
                .unwrap()
                .observation_lost
        );
        assert!(core.info_requests.is_empty());
    }
}

#[test]
fn retained_failure_counters_end_with_the_original_cleanup_or_earlier_history_release() {
    for release_history in [true, false] {
        let mut input = start();
        input.activation.policy.observe_task_summaries = true;
        input.observe_lifecycle_diagnostics = true;
        for header in input.plan.headers.values_mut() {
            header.has_runtime_filter = true;
        }
        let (mut core, step) = boot(input);
        let (send, batch) = batches(&step).next().unwrap();
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        submit(&mut core, send, confirmed(batch.header().unwrap()));
        core.stop_business(false).unwrap();
        let deadline = core.now.saturating_add(Duration::from_secs(1));
        core.begin_convergence(deadline).unwrap();
        core.drive_observation().unwrap();
        assert!(
            !core
                .execution
                .remote_node_execution(p)
                .unwrap()
                .counts
                .is_empty()
        );
        if release_history {
            core.close_counter_observation().unwrap();
        } else {
            core.now = deadline;
        }
        core.drive_observation().unwrap();
        assert!(
            core.execution
                .remote_node_execution(p)
                .unwrap()
                .observation_lost
        );
        assert!(core.info_requests.is_empty());
        assert!(!core.failure_counters);
    }
}

#[test]
fn root_publication_accepts_read_receipts_without_advancing_the_publication() {
    let (mut core, node_execution, _) = active();
    let opened = core.now;
    let generation = id(1);
    let source = core.sources.subscription;
    core.handle(
        opened,
        claim(source),
        AttemptInput::Executor(ExecutorFact::SubscriptionProgress(
            SubscriptionPhaseSnapshot {
                node_execution,
                generation,
                opening_started_at: opened,
                opened_at: Some(opened),
            },
        )),
    )
    .unwrap();
    let due = core.subscriptions.next_deadline().unwrap();
    core.now = due;
    core.drive_observation().unwrap();
    let request = core
        .effects
        .drain(..)
        .find_map(|effect| match effect.body {
            EffectBody::ConfirmReadState { token, .. } => Some(token),
            _ => None,
        })
        .expect("the earlier publication requested read confirmation");

    // Earlier input batches can still own both publication positions.
    // Servicing their read replies must not acknowledge this RootStatus.
    let (root, _) = core.issue().unwrap();
    core.publishing = Some((root, PublicationApplied::RootStatus));
    let waiting = core
        .handle(due, claim(core.sources.actor), AttemptInput::Timer)
        .unwrap();
    assert_eq!(
        waiting.selection,
        InputSelection::Prefer(core.sources.publication)
    );
    let step = core
        .handle(
            due,
            claim(source),
            AttemptInput::Executor(ExecutorFact::ReadState(ReadStateSnapshot {
                request,
                node_execution,
                generation,
                snapshot_at: due,
                opening_started_at: Some(opened),
                opened_at: Some(opened),
                had_liveness: true,
                last_liveness_at: due,
                pauses: ReadPauseCoverage {
                    from: due,
                    through: due,
                    paused: Duration::ZERO,
                },
                reading_paused: false,
                resume_revision: 0,
                closed: false,
                received_through_snapshot: ReceptionCoverage::Complete,
            })),
        )
        .unwrap();
    assert!(core.subscriptions.next_deadline().unwrap() > due);
    assert!(step.effects.is_empty());
    assert_eq!(core.publishing.unwrap().0, root);
    core.handle(
        due,
        claim(core.sources.publication),
        AttemptInput::Executor(ExecutorFact::PublicationApplied {
            effect: root,
            result: Ok(PublicationApplied::RootStatus),
        }),
    )
    .unwrap();
    assert!(core.publishing.is_none());
}
