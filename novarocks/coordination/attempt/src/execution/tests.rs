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

//! Exact drain membership and immutable publication cuts are internal execution facts.

use super::*;
mod publication;
mod split;
mod status;
#[test]
fn normal_drain_waits_for_both_sides_of_the_strict_input() {
    let mut e = crate::test_support::execution_with_strict_input();
    assert!(!e.strict_pending.is_empty());
    e.begin_normal_drain();
    assert!(!e.normal_drain_started());
    assert!(!e.root_seal_facts(false).normal_drain_can_start);
}

use crate::start::{FrozenCreation, FrozenExchangeEdge, FrozenTask, FrozenTaskGraph};
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, PlanNodeId, TaskOutputFacts, TaskStatusVersion,
    descriptor::FragmentNodeId,
};
fn many_tasks(count: u32) -> QueryTaskExecution {
    many_tasks_with_split_node(count, None)
}
fn many_tasks_with_split_node(count: u32, node: Option<PlanNodeId>) -> QueryTaskExecution {
    let seed = crate::test_support::remote(1);
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::new();
    let mut identities = Vec::new();
    for n in 1..=count {
        let id = TaskId::new(n).unwrap();
        let stage = StageId::new(n).unwrap();
        let identity = TaskIdentity::new(
            seed.identity().query_execution_id(),
            stage,
            id,
            seed.identity().worker_process_id(),
        );
        tasks.insert(
            id,
            FrozenTask {
                identity,
                node_execution: seed.node_execution(),
                task_key: UniqueId::new(i64::from(n), 1),
                fragment_id: n,
                initial_splits: Box::new([]),
                split_plan_nodes: node.into_iter().collect(),
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(u64::from(n)).unwrap()),
                    size: crate::start::OperationSize {
                        request: 256,
                        reply: 256,
                    },
                },
            },
        );
        stages.insert(stage, Box::from([identity]));
        identities.push(identity);
    }
    let edges = if count >= 2 {
        let edge = ExchangeEdgeId::new(1).unwrap();
        BTreeMap::from([(
            edge,
            FrozenExchangeEdge {
                edge,
                producer_stage: identities[1].stage_id(),
                consumer_stage: identities[0].stage_id(),
                destination_node: FragmentNodeId::new(1),
                delivery: ExchangeDeliveryRequirement::DemandDriven,
                producers: Box::from([identities[1]]),
                destinations: Box::from([identities[0]]),
            },
        )])
    } else {
        BTreeMap::new()
    };
    crate::test_support::execution_with_graph(
        TaskGraph::from_frozen(FrozenTaskGraph {
            root: identities[0],
            tasks,
            stages,
            edges,
        })
        .unwrap(),
    )
}
fn identity(execution: &QueryTaskExecution, value: u32) -> TaskIdentity {
    execution
        .task(TaskId::new(value).unwrap())
        .unwrap()
        .identity()
}
fn finish(execution: &mut QueryTaskExecution, identity: TaskIdentity) {
    let status = TaskStatus::try_new(
        identity,
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    execution
        .apply_published(&status, &mut StatusReport::default())
        .unwrap();
}
#[test]
fn final_counters_before_a_required_task_terminal_keep_status_observation_live() {
    use novarocks_execution_types::{TaskExecutionCounters, TaskFinalCounters, TaskStopVersion};
    for required in [false, true] {
        let mut execution = many_tasks(2);
        if required {
            execution.require_all_task_terminals();
        }
        let p = *execution.graph().node_executions().next().unwrap();
        execution
            .begin_covered_subscription(p, NonZeroU64::MIN)
            .unwrap();
        let root = identity(&execution, 1);
        let peer = identity(&execution, 2);
        if required {
            execution.stand_down_task_normally(peer).unwrap();
            assert!(
                !execution
                    .task(peer.task_id())
                    .unwrap()
                    .normally_stood_down()
            );
        }
        apply(&mut execution, peer, 1, TaskState::Running);
        finish(&mut execution, root);
        execution.stand_down_task_normally(peer).unwrap();
        assert!(
            execution
                .task(peer.task_id())
                .unwrap()
                .normally_stood_down()
        );
        let counters = TaskFinalCounters::actual_stopped(
            peer,
            TaskStopVersion::FIRST,
            TaskExecutionCounters::no_work(),
        );
        execution
            .apply_covered_frame(
                p,
                1,
                CoveredStatusStreamEvent {
                    source_revision: None,
                    fact: CoveredStatusStreamFact::FinalCounters(counters),
                },
                &mut StatusReport::default(),
            )
            .unwrap();
        assert_eq!(execution.take_counter_changes(), vec![counters]);
        execution.begin_normal_drain();
        assert_eq!(execution.normal_drain_started(), !required);
        assert_eq!(execution.requires_task_observation(p), required);
        finish(&mut execution, peer);
        execution.try_begin_normal_drain();
        assert!(execution.normal_drain_started());
        assert!(!execution.requires_task_observation(p));
    }
}

#[test]
fn resume_uses_only_the_current_generation_applied_bookmark() {
    let mut execution = many_tasks(1);
    let node_execution = *execution.graph().node_executions().next().unwrap();
    let generation = |n| NonZeroU64::new(n).unwrap();
    let request = execution
        .begin_covered_subscription(node_execution, generation(1))
        .unwrap();
    assert_eq!(request.resume, 0);

    let complete = |generation, initial_cut| CoveredStatusStreamFact::CatchUpComplete {
        generation,
        initial_cut,
    };
    let bookmark =
        |generation, sequence, covered_prefix, source_cut| CoveredStatusStreamFact::Bookmark {
            generation,
            sequence,
            covered_prefix,
            source_cut,
        };
    let apply = |execution: &mut QueryTaskExecution, generation, fact| {
        execution.apply_covered_frame(
            node_execution,
            generation,
            CoveredStatusStreamEvent {
                source_revision: None,
                fact,
            },
            &mut StatusReport::default(),
        )
    };
    apply(&mut execution, 1, complete(1, 5)).unwrap();
    assert_eq!(
        execution.covered_observation[&node_execution].applied_prefix,
        0
    );
    apply(&mut execution, 1, bookmark(1, 1, 5, 7)).unwrap();
    let request = execution
        .begin_covered_subscription(node_execution, generation(2))
        .unwrap();
    assert_eq!(request.resume, 5);
    apply(&mut execution, 1, bookmark(1, 2, 7, 7)).unwrap();
    apply(&mut execution, 2, bookmark(2, 1, 5, 10)).unwrap();
    assert!(apply(&mut execution, 2, bookmark(2, 2, 6, 10)).is_err());
    apply(&mut execution, 2, complete(2, 8)).unwrap();
    assert_eq!(
        execution.covered_observation[&node_execution].applied_prefix,
        5
    );
    assert!(apply(&mut execution, 2, bookmark(2, 2, 8, 9)).is_err());
    apply(&mut execution, 2, bookmark(2, 2, 8, 10)).unwrap();
    assert_eq!(
        execution
            .begin_covered_subscription(node_execution, generation(3))
            .unwrap()
            .resume,
        8,
    );
}

#[test]
fn bookmark_cannot_cover_rejected_entity_fact() {
    let mut execution = many_tasks(1);
    let node_execution = *execution.graph().node_executions().next().unwrap();
    execution
        .begin_covered_subscription(node_execution, NonZeroU64::MIN)
        .unwrap();
    execution
        .apply_covered_frame(
            node_execution,
            1,
            CoveredStatusStreamEvent {
                source_revision: None,
                fact: CoveredStatusStreamFact::CatchUpComplete {
                    generation: 1,
                    initial_cut: 1,
                },
            },
            &mut StatusReport::default(),
        )
        .unwrap();
    let bookmark = |sequence| CoveredStatusStreamEvent {
        source_revision: None,
        fact: CoveredStatusStreamFact::Bookmark {
            generation: 1,
            sequence,
            covered_prefix: sequence,
            source_cut: sequence,
        },
    };
    execution
        .apply_covered_frame(node_execution, 1, bookmark(1), &mut StatusReport::default())
        .unwrap();

    let original = identity(&execution, 1);
    let foreign_task = TaskIdentity::new(
        original.query_execution_id(),
        original.stage_id(),
        TaskId::new(2).unwrap(),
        original.worker_process_id(),
    );
    assert!(matches!(
        execution.apply_covered_frame(
            node_execution,
            1,
            CoveredStatusStreamEvent {
                source_revision: Some(2),
                fact: CoveredStatusStreamFact::Status(TaskStatus::created(foreign_task)),
            },
            &mut StatusReport::default(),
        ),
        Err(TaskExecutionError::UnknownOperation)
    ));
    execution
        .apply_covered_frame(node_execution, 1, bookmark(2), &mut StatusReport::default())
        .unwrap();
    let request = execution
        .begin_covered_subscription(node_execution, NonZeroU64::new(2).unwrap())
        .unwrap();
    assert_eq!(request.resume, 1);
}

#[test]
fn required_split_pump_keeps_eof_delivery_live_after_task_terminals() {
    let mut execution = many_tasks(1);
    let pump = PayloadRef(NonZeroU64::MIN);
    execution.bind_split_pump(Some(pump));
    execution.require_split_completion();
    assert!(matches!(
        execution.split_pump_lifecycle(true),
        Some(crate::effect::EffectBody::StartPump { .. })
    ));

    // The last Worker can publish its terminal before the Coordinator
    // receives the original split EOF acknowledgement.
    let task = identity(&execution, 1);
    finish(&mut execution, task);
    assert!(!execution.root_seal_facts(false).normal_drain_can_start);
    execution.begin_normal_drain();
    assert!(!execution.normal_drain_started());

    assert!(!execution.split_pump_lifecycle_due(!execution.normal_drain_started()));

    // The original split pump reports completion after settling delivery.
    assert!(execution.finish_split_pump(pump));
    assert!(execution.root_seal_facts(false).normal_drain_can_start);
    execution.try_begin_normal_drain();
    assert!(execution.normal_drain_started());
}

#[test]
fn strict_live_gate_waits_for_actual_primary_terminals_without_empty_timer_continuation() {
    let mut execution = crate::test_support::execution_with_strict_input();
    execution.begin_normal_drain();
    assert!(!execution.normal_drain_started());

    let strict = identity(&execution, 2);

    execution.stand_down_task_normally(strict).unwrap();
    assert!(
        !execution
            .task(strict.task_id())
            .unwrap()
            .normally_stood_down()
    );
    assert!(
        execution
            .task(strict.task_id())
            .unwrap()
            .creation_size()
            .is_some()
    );
    let other = identity(&execution, 3);
    finish(&mut execution, strict);
    execution.try_begin_normal_drain();
    assert!(!execution.normal_drain_started());
    finish(&mut execution, other);
    let root = identity(&execution, 1);
    finish(&mut execution, root);
    execution.try_begin_normal_drain();
    assert!(execution.normal_drain_started());
}

use novarocks_execution_types::AbortCause;
fn stage(n: u32) -> StageId {
    StageId::new(n).unwrap()
}
fn apply(execution: &mut QueryTaskExecution, task: TaskIdentity, version: u64, state: TaskState) {
    let termination = match state {
        TaskState::Aborting | TaskState::Aborted => {
            Some(TerminationDetail::Aborted(AbortCause::QueryFailed))
        }
        TaskState::Canceling | TaskState::Canceled => Some(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        _ => None,
    };
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(version).unwrap(),
        state,
        termination,
        TaskOutputFacts::new(state == TaskState::Finished),
    )
    .unwrap();
    execution
        .apply_published(&status, &mut StatusReport::default())
        .unwrap();
}
fn proof(execution: &QueryTaskExecution, producer: u32) {
    execution.stage_demand.begin(stage(producer)).unwrap();
    while let Some(consumer) = execution.stage_demand.next_consumer() {
        let released = execution.stages[&consumer].released_children();
        assert!(
            execution
                .stage_demand
                .check_next(consumer, released)
                .unwrap()
        );
    }
}
#[test]
fn original_stage_counts_keep_already_checked_consumer_truth_current() {
    let mut execution =
        crate::test_support::execution_with_graph(crate::stage::demand::tests::graph());
    let first = identity(&execution, 1);
    let other = identity(&execution, 3);
    execution.stage_demand.begin(stage(2)).unwrap();
    execution.stage_demand.check_next(stage(1), false).unwrap();
    apply(&mut execution, first, 2, TaskState::Flushing);
    apply(&mut execution, other, 2, TaskState::Flushing);
    execution.stage_demand.check_next(stage(3), true).unwrap();
    assert_eq!(execution.stage_demand.all_consumers_released(), Some(true));
    apply(&mut execution, first, 3, TaskState::Canceling);
    assert_eq!(execution.stage_demand.all_consumers_released(), Some(false));
    execution.stage_demand.finish();
}
#[test]
fn multiple_task_guards_report_current_stage_predicate_at_their_actual_drop_order() {
    let mut execution = crate::test_support::execution_with_graph(
        crate::stage::demand::tests::graph_two_task_consumer(),
    );
    let first = identity(&execution, 1);
    let sibling = identity(&execution, 5);
    let other = identity(&execution, 3);
    apply(&mut execution, first, 2, TaskState::Flushing);
    apply(&mut execution, sibling, 2, TaskState::Running);
    apply(&mut execution, other, 2, TaskState::Flushing);
    proof(&execution, 2);
    assert_eq!(execution.stage_demand.all_consumers_released(), Some(false));
    let observations = &execution.stage_demand;
    let mut guards = execution
        .stages
        .get_mut(&stage(1))
        .unwrap()
        .tasks_mut_observed(observations);
    let (_, mut first_guard) = guards.next().unwrap();
    let (_, mut sibling_guard) = guards.next().unwrap();
    let failed = TaskStatus::try_new(
        first,
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Aborting,
        Some(TerminationDetail::Aborted(AbortCause::QueryFailed)),
        TaskOutputFacts::default(),
    )
    .unwrap();
    first_guard.observe_status(&failed).unwrap();
    let flushing = TaskStatus::try_new(
        sibling,
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Flushing,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    sibling_guard.observe_status(&flushing).unwrap();
    drop(sibling_guard); // Counts still contain the first guard's old Flushing.
    assert_eq!(observations.all_consumers_released(), Some(true));
    drop(first_guard); // Current counts true -> false, although this guard was created while false.
    assert_eq!(observations.all_consumers_released(), Some(false));
}
#[test]
fn upstream_stage_waits_for_actual_derived_flushing_instead_of_cancel_or_cancel_ack() {
    use crate::input::{OperationReply, OperationReplyResult};
    use novarocks_execution_types::{OperationOutcome, operation::OperationResult};
    let mut execution =
        crate::test_support::execution_with_graph(crate::stage::demand::tests::graph_chain());
    let root = identity(&execution, 1);
    let middle = identity(&execution, 2);
    let upstream = identity(&execution, 3);
    apply(&mut execution, middle, 2, TaskState::Running);
    apply(&mut execution, upstream, 2, TaskState::Running);
    apply(&mut execution, root, 2, TaskState::Flushing);
    execution.propagate_demand().unwrap();
    assert!(
        execution
            .task(middle.task_id())
            .unwrap()
            .normally_stood_down()
    );
    assert!(
        !execution
            .task(upstream.task_id())
            .unwrap()
            .normally_stood_down()
    );
    let operation = execution
        .next_intents(middle)
        .unwrap()
        .first()
        .unwrap()
        .operation_id();
    let reply = OperationReply {
        operation_id: operation,
        kind: OperationKind::CancelTask,
        result: OperationReplyResult::Worker(OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: None,
        }),
    };
    execution
        .acknowledge_task_reply(middle.stage_id(), middle.task_id(), &reply, false)
        .unwrap();
    execution.propagate_demand().unwrap();
    assert_eq!(
        execution.task(middle.task_id()).unwrap().task_state(),
        TaskState::Running
    );
    assert!(
        !execution
            .task(upstream.task_id())
            .unwrap()
            .normally_stood_down()
    );
    apply(&mut execution, middle, 3, TaskState::Flushing);
    execution.propagate_demand().unwrap();
    assert!(
        execution
            .task(upstream.task_id())
            .unwrap()
            .normally_stood_down()
    );
}
#[test]
fn observed_task_mutation_rejects_foreign_original_stage_binding_before_mutating_any_row() {
    let graph = crate::stage::demand::tests::graph();
    let mut execution = crate::test_support::execution_with_graph(graph);
    let foreign = crate::test_support::execution_with_graph(crate::stage::demand::tests::graph());
    let task = identity(&execution, 1);
    let source = &execution.stage_demand;
    assert!(
        execution
            .stages
            .get_mut(&stage(1))
            .unwrap()
            .task_mut_observed(task.task_id(), source)
            .is_some()
    );
    let foreign_stage = novarocks_execution_types::StageRef::new(
        novarocks_execution_types::QueryExecutionId::new(
            novarocks_execution_types::QueryId::new(99, 100),
            novarocks_execution_types::AttemptId::new(1).unwrap(),
        )
        .unwrap(),
        stage(1),
    );
    assert!(!foreign.stage_demand.binds_stage(foreign_stage));
    let mut tasks = BTreeMap::new();
    tasks.insert(task.task_id(), crate::test_support::remote(1));
    let mut owner = StageExecution::new(foreign_stage, None, tasks).unwrap();
    assert!(
        owner
            .task_mut_observed(task.task_id(), &execution.stage_demand)
            .is_none()
    );
    assert_eq!(
        owner.task(task.task_id()).unwrap().task_state(),
        TaskState::Planned
    );
}
