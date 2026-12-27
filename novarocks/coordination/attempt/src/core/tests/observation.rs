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
use crate::publication::NodeInfo;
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
    let step = core.turn(core.now, AttemptInput::Timer).unwrap();
    let cut = step
        .effects
        .iter()
        .find(|e| matches!(e.body, EffectBody::Publish(Publication::ProtocolBatch(_))))
        .unwrap()
        .id;
    core.turn(
        core.now,
        AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
            request,
            node_execution: p,
            sampled_at: core.now,
            observation: MembershipObservation::ExactOriginal,
        }),
    )
    .unwrap();
    assert!(!core.convergence.requests.contains_key(&request));
    assert!(core.publication.has_pending_apply());
    core.turn(
        core.now,
        AttemptInput::Executor(ExecutorFact::PublicationApplied {
            effect: cut,
            result: Ok(PublicationApplied::ProtocolBatch { published: true }),
        }),
    )
    .unwrap();
    assert!(!core.publication.has_pending_apply());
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
    use novarocks_coordination_types::LogicalToAttempt;
    use novarocks_execution_types::{NodeExecutionReceipt, NodeExecutionState};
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
        },
    };
    let step = core.turn(core.now, AttemptInput::Port(msg)).unwrap();
    assert!(!step.stop_producing);
    assert!(!core.root.sealed());
    assert!(!core.execution.normal_drain_started());
    for &(p, t) in &members[1..] {
        observe(&mut core, p, ObservationFact::Status(finish(t))).unwrap();
    }
    core.execution.try_begin_normal_drain();
    assert!(core.execution.normal_drain_started());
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
        AckPayload::NodeExecution(NodeExecutionReceipt::new(p, NodeExecutionState::Releasing)),
    );
    core.receive(*send, op.operation_id(), Some(accepted))
        .unwrap();
    core.drive_observation().unwrap();
    assert!(node_facts(&core.effects).is_empty());
    let fact = TaskFinalCounters::actual_stopped(
        t,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    observe(&mut core, p, ObservationFact::FinalCounters(fact)).unwrap();
    core.drive_observation().unwrap();
    core.drive_observation().unwrap();
    // Closed and counted: this node alone can be read, and it is told once.
    assert_eq!(node_facts(&core.effects), [(p, NodeInfo::Readable)]);
    core.now = end;
    core.drive_observation().unwrap();
    let facts = node_facts(&core.effects);
    assert_eq!(facts.len(), 3);
    assert!(
        facts[1..]
            .iter()
            .all(|&(node, info)| node != p && info == NodeInfo::Unreadable)
    );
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

fn node_facts(effects: &[AttemptEffect]) -> Vec<(Part, NodeInfo)> {
    effects
        .iter()
        .filter_map(|effect| match &effect.body {
            EffectBody::Publish(Publication::Node(fact)) => Some((fact.node, fact.info)),
            _ => None,
        })
        .collect()
}
fn lost_counters(effects: &[AttemptEffect]) -> Vec<Task> {
    effects
        .iter()
        .filter_map(|effect| match &effect.body {
            EffectBody::Publish(Publication::Counter(CounterObservation::Unavailable(task))) => {
                Some(*task)
            }
            _ => None,
        })
        .collect()
}
fn closes_observations(effects: &[AttemptEffect]) -> bool {
    effects
        .iter()
        .any(|effect| matches!(effect.body, EffectBody::CloseObservations))
}

#[derive(Clone, Copy)]
struct Demand {
    profile: bool,
    details: bool,
    rollup: bool,
    filters: bool,
}

/// Every node execution is confirmed and streaming. Each owns one Task.
fn streaming(demand: Demand) -> (Core, Vec<(Part, Task)>) {
    let mut input = start();
    input.activation.policy.retain_diagnostics = demand.profile;
    input.activation.policy.observe_task_summaries = demand.details;
    input.observe_lifecycle_diagnostics = demand.rollup;
    for header in input.plan.headers.values_mut() {
        header.has_runtime_filter = demand.filters;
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
        let tasks = core.execution.tasks_for_node_execution(p);
        assert_eq!(tasks.len(), 1);
        members.push((p, tasks[0]));
    }
    (core, members)
}

/// End the business and begin cleanup with a one second budget.
fn finish(core: &mut Core, success: bool) -> (Time, AttemptStep) {
    core.stop_business(success).unwrap();
    let end = core.now.saturating_add(Duration::from_secs(1));
    core.begin_convergence(end).unwrap();
    (end, core.turn(core.now, AttemptInput::Timer).unwrap())
}
fn stopped(core: &mut Core, p: Part, task: Task) -> AttemptStep {
    let counters = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    observe(core, p, ObservationFact::FinalCounters(counters)).unwrap();
    acknowledged_turn(core)
}
/// The host applies a protocol batch at once, and the core then continues.
fn acknowledged_turn(core: &mut Core) -> AttemptStep {
    let mut step = core.turn(core.now, AttemptInput::Timer).unwrap();
    while let Some(effect) = step
        .effects
        .iter()
        .find(|effect| core.publication.is_applying(effect.id))
        .map(|effect| effect.id)
    {
        let applied = ExecutorFact::PublicationApplied {
            effect,
            result: Ok(PublicationApplied::ProtocolBatch { published: true }),
        };
        let next = core
            .turn(core.now, AttemptInput::Executor(applied))
            .unwrap();
        step.effects.extend(next.effects);
    }
    step
}

const EXPLAIN: Demand = Demand {
    profile: true,
    details: false,
    rollup: false,
    filters: true,
};
const PLAIN: Demand = Demand {
    profile: false,
    details: false,
    rollup: false,
    filters: true,
};

#[test]
fn a_successful_explain_keeps_streams_until_late_stops_arrive() {
    let (mut core, members) = streaming(EXPLAIN);
    core.close_counter_observation().unwrap();
    let (_, step) = finish(&mut core, true);
    assert!(lost_counters(&step.effects).is_empty());
    assert!(!closes_observations(&step.effects));
    for &(p, task) in &members {
        let step = stopped(&mut core, p, task);
        assert!(step.effects.iter().any(|effect| matches!(
            &effect.body,
            EffectBody::Publish(Publication::Counter(CounterObservation::Stopped(fact)))
                if fact.identity() == task
        )));
        assert!(
            !core
                .execution
                .remote_node_execution(p)
                .unwrap()
                .observation_lost
        );
    }
}

#[test]
fn success_without_a_snapshot_gives_up_with_the_counter_window() {
    let (mut core, members) = streaming(PLAIN);
    let (_, step) = finish(&mut core, true);
    assert!(lost_counters(&step.effects).is_empty());
    let step = core
        .turn(
            core.now,
            AttemptInput::Executor(ExecutorFact::CounterObservationClosed),
        )
        .unwrap();
    assert_eq!(lost_counters(&step.effects).len(), members.len());
    assert!(closes_observations(&step.effects));
    assert!(node_facts(&step.effects).is_empty());
}

#[test]
fn a_failed_explain_has_no_snapshot_to_keep_streams_for() {
    let (mut core, members) = streaming(EXPLAIN);
    let (_, step) = finish(&mut core, false);
    assert_eq!(lost_counters(&step.effects).len(), members.len());
    assert!(node_facts(&step.effects).is_empty());
    assert!(closes_observations(&step.effects));

    // Statement details still want the stops, up to the cleanup deadline.
    let (mut core, members) = streaming(Demand {
        details: true,
        ..EXPLAIN
    });
    let (end, step) = finish(&mut core, false);
    assert!(lost_counters(&step.effects).is_empty());
    assert!(!closes_observations(&step.effects));
    let step = core.turn(end, AttemptInput::Timer).unwrap();
    assert_eq!(lost_counters(&step.effects).len(), members.len());
    assert!(node_facts(&step.effects).is_empty());
    assert!(closes_observations(&step.effects));
}

#[test]
fn the_cleanup_deadline_ends_every_observation_once() {
    for success in [true, false] {
        for profile in [true, false] {
            let (mut core, members) = streaming(Demand {
                profile,
                details: true,
                rollup: true,
                filters: true,
            });
            let (first, first_task) = members[0];
            let (end, _) = finish(&mut core, success);
            stopped(&mut core, first, first_task);
            // Nothing else has to happen for the core to wake up in time.
            assert!(core.next_deadline().is_some_and(|wake| wake <= end));
            let step = core.turn(end, AttemptInput::Timer).unwrap();
            let lost = lost_counters(&step.effects);
            assert_eq!(lost.len(), members.len() - 1);
            assert!(!lost.contains(&first_task));
            let facts = node_facts(&step.effects);
            assert_eq!(facts.len(), members.len());
            assert!(facts.iter().all(|(_, info)| *info == NodeInfo::Unreadable));
            assert!(closes_observations(&step.effects));
            let again = core.turn(end, AttemptInput::Timer).unwrap();
            assert!(lost_counters(&again.effects).is_empty());
            assert!(node_facts(&again.effects).is_empty());
            assert!(!closes_observations(&again.effects));
            // A deadline already served must not keep the writer spinning.
            assert_ne!(core.next_deadline(), Some(end));
        }
    }
}

#[test]
fn observation_closes_with_its_last_fact() {
    let (mut core, members) = streaming(Demand {
        filters: false,
        ..EXPLAIN
    });
    let (end, _) = finish(&mut core, true);
    let (last, rest) = members.split_last().unwrap();
    for &(p, task) in rest {
        assert!(!closes_observations(&stopped(&mut core, p, task).effects));
    }
    let step = stopped(&mut core, last.0, last.1);
    assert!(closes_observations(&step.effects));
    assert!(node_facts(&step.effects).is_empty());
    // Only the unconfirmed closures still need the cleanup deadline.
    assert!(!core.convergence.reported);
    core.turn(end, AttemptInput::Timer).unwrap();
    assert_ne!(core.next_deadline(), Some(end));
}

#[test]
fn a_node_reports_its_information_once() {
    let rollup = Demand {
        rollup: true,
        ..PLAIN
    };
    // A lost stream leaves nothing to read.
    let (mut core, members) = streaming(rollup);
    let (p, _) = members[0];
    core.unavailable(p).unwrap();
    let step = core.turn(core.now, AttemptInput::Timer).unwrap();
    assert_eq!(node_facts(&step.effects), [(p, NodeInfo::Unreadable)]);
    core.info_candidates.insert(p);
    let step = core.turn(core.now, AttemptInput::Timer).unwrap();
    assert!(node_facts(&step.effects).is_empty());

    // An attempt that never started has no record to miss.
    for (demand, reported) in [(rollup, true), (PLAIN, false)] {
        let mut input = start();
        input.activation.policy.retain_diagnostics = false;
        input.observe_lifecycle_diagnostics = demand.rollup;
        for header in input.plan.headers.values_mut() {
            header.has_runtime_filter = true;
        }
        let mut core = Core::new(input, crate::test_support::test_budget().price).unwrap();
        converge(&mut core, Mode::Cleanup);
        let step = core.turn(core.now, AttemptInput::Timer).unwrap();
        let facts = node_facts(&step.effects);
        assert_eq!(facts.len(), if reported { core.headers.len() } else { 0 });
        assert!(
            facts
                .iter()
                .all(|(_, info)| *info == NodeInfo::NeverEstablished)
        );
        assert!(closes_observations(&step.effects));
    }
}

#[test]
fn a_rollup_keeps_only_the_nodes_it_covers_until_cleanup_ends() {
    for (requested, filters) in [(true, true), (false, true), (true, false)] {
        let (mut core, members) = streaming(Demand {
            rollup: requested,
            filters,
            ..PLAIN
        });
        let (p, _) = members[0];
        core.stop_business(false).unwrap();
        core.drive_observation().unwrap();
        let keep = requested && filters;
        let row = core.execution.remote_node_execution(p).unwrap();
        assert_eq!(row.observation_lost, !keep);
        assert_eq!(row.counts.is_empty(), !keep);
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
    }
}

#[test]
fn a_closed_counter_window_ends_details_and_rollup_together() {
    let (mut core, members) = streaming(Demand {
        details: true,
        rollup: true,
        ..PLAIN
    });
    let (_, step) = finish(&mut core, false);
    assert!(lost_counters(&step.effects).is_empty());
    let step = core
        .turn(
            core.now,
            AttemptInput::Executor(ExecutorFact::CounterObservationClosed),
        )
        .unwrap();
    assert_eq!(lost_counters(&step.effects).len(), members.len());
}
