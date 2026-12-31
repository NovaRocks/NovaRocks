// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Immediate publication is idempotent and preserves the original typed failure.

use super::*;
use crate::task_execution::{
    send::tests::action,
    statement::tests::fixtures::{with_retained_attempt, with_statement, with_statement_owner},
    tests::{chain_numbers, start, unstarted_chain_graph, unstarted_multicast_graph},
};
use novarocks_attempt::publication::{ProtocolPublication, ProtocolTaskChange};
use novarocks_coordination::PlanSeal;
use novarocks_coordination_types::{AttemptComputationCut, CounterObservation, MonotonicInstant};
use novarocks_execution_types::{
    TaskExecutionCounters, TaskFinalCounters, TaskIdentity, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion, TaskStopVersion, root_result::RootResultEnd,
};
use novarocks_physical_plan::PlanVersionId;
use novarocks_query::{
    preparation::manifest_projection::UnobservedAttempt, query_control::RefusedStages,
};

fn fixture() -> (
    Publications,
    AttemptProtocolFactsReceiver,
    TaskIdentity,
    PlanSeal,
) {
    fixture_for(&unstarted_chain_graph())
}

fn fixture_for(
    graph: &novarocks_coordination::graph::TaskGraph,
) -> (
    Publications,
    AttemptProtocolFactsReceiver,
    TaskIdentity,
    PlanSeal,
) {
    let root = graph.root_identity();
    let plan = PlanSeal::Version(PlanVersionId::try_new([192; 16]).unwrap());
    let (protocol, receiver) = AttemptProtocolFactsPublisher::for_graph(
        plan,
        graph,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    let activation = start().activation.identity;
    assert_eq!(activation.execution(), root.query_execution_id());
    let publications = Publications::new(
        OriginalAttemptObservation::new(activation),
        ManifestPublications {
            #[cfg(novarocks_dev_controls)]
            usage_observation: None,
            protocol,
            protocol_facts: None,
            unobserved_statement: None,
        },
        #[cfg(novarocks_dev_controls)]
        None,
        #[cfg(novarocks_dev_controls)]
        None,
    );
    (publications, receiver, root, plan)
}
fn batch(revision: u64, changes: Vec<ProtocolTaskChange>) -> Publication {
    Publication::ProtocolBatch(ProtocolPublication {
        owner_revision: revision,
        initial_membership: (revision == 0).then(|| std::sync::Arc::new(Default::default())),
        changes,
        selected_failure: None,
        root_success_sealed: false,
    })
}

/// The original frozen slot author must reject a Task it does not know.
fn unknown_task(root: TaskIdentity) -> Publication {
    let foreign = TaskIdentity::new(
        root.query_execution_id(),
        root.stage_id(),
        novarocks_execution_types::TaskId::new(u32::MAX).unwrap(),
        root.worker_process_id(),
    );
    batch(
        1,
        vec![ProtocolTaskChange {
            counters: None,
            identity: foreign,
            create_ownership_proven: false,
            create_rejected: false,
            status: None,
            first_writer_witness: None,
        }],
    )
}

#[test]
fn protocol_publication_preserves_actual_publish_and_noop_receipts() {
    let (mut record, mut receiver, root, plan) = fixture();
    let activation = record.activation();
    assert_eq!(
        record.apply_for_test(&batch(0, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: true }
    );
    let initial = receiver
        .take_changes(activation, root, plan)
        .unwrap()
        .unwrap();
    assert!(initial.is_initial());
    let initial_revision = initial.revision();
    assert_eq!(
        record.apply_for_test(&batch(0, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: false }
    );
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_none()
    );

    let status = TaskStatus::try_new(
        root,
        TaskStatusVersion::new(1).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    assert_eq!(
        record
            .apply_for_test(&batch(
                1,
                vec![ProtocolTaskChange {
                    counters: None,
                    identity: root,
                    create_ownership_proven: false,
                    create_rejected: false,
                    status: Some(status.clone()),
                    first_writer_witness: None,
                }]
            ))
            .unwrap(),
        PublicationApplied::ProtocolBatch { published: true }
    );
    let delta = receiver
        .take_changes(activation, root, plan)
        .unwrap()
        .unwrap();
    assert!(!delta.is_initial());
    assert_eq!(delta.revision(), initial_revision + 1);
    assert_eq!(delta.tasks().len(), 1);
    assert_eq!(delta.tasks()[0].identity(), root);
    assert_eq!(delta.tasks()[0].status(), Some(&status));
    assert_eq!(
        record.apply_for_test(&batch(1, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: false }
    );
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_none()
    );
}

#[test]
fn protocol_publication_preserves_typed_error_without_readmodel_mutation() {
    let (mut record, mut receiver, root, plan) = fixture();
    let activation = record.activation();
    record.apply_for_test(&batch(0, Vec::new())).unwrap();
    receiver
        .take_changes(activation, root, plan)
        .unwrap()
        .unwrap();
    let result = record.apply_for_test(&unknown_task(root));
    assert!(matches!(
        result,
        Err(PublicationError::Protocol(original)) if matches!(*original, TaskExecutionError::Schedule(_))
    ));
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        record.apply_for_test(&batch(1, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: true }
    );
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_some()
    );
}

#[test]
fn writer_returns_the_exact_publication_action_and_rich_failure() {
    let (mut record, _, root, _) = fixture();
    let result = record.publish(action(34), &batch(0, Vec::new()));
    assert!(result.cause.is_none());
    assert!(matches!(result.fact,ExecutorFact::PublicationApplied {
        effect,result:Ok(PublicationApplied::ProtocolBatch{published:true})
    } if effect == action(34)));
    let result = record.publish(action(35), &unknown_task(root));
    let Some((id, PublicationError::Protocol(original))) = result.cause else {
        panic!("expected the original typed failure")
    };
    assert!(matches!(*original, TaskExecutionError::Schedule(_)));
    assert_eq!(id.0.get(), 35);
    assert!(matches!(result.fact,ExecutorFact::PublicationApplied {
        effect,result:Err(AttemptFailure::Host(HostProjectedFailure{original,kind:HostFailureKind::Execution,site:AttemptFailureSite::Attempt,..}))
    } if effect==action(35) && original==id));
}

#[test]
fn stopped_counters_reach_the_statement_and_only_the_original_cut_registers() {
    let (mut record, _, root, _) = fixture();
    let cut = AttemptComputationCut {
        activation: record.activation(),
        root,
        cut: MonotonicInstant::ORIGIN,
        convergence_deadline: MonotonicInstant::ORIGIN
            .saturating_add(std::time::Duration::from_secs(60)),
        end: RootResultEnd {
            sequence: NonZeroU64::MIN,
            output_rows: 0,
        },
    };
    let ready = ComputationReadyToken::from_runtime_cut(cut);
    let receipt = TaskFinalCounters::actual_stopped(
        root,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    let snapshot = with_statement(root, |writer| {
        record
            .protocol_mut()
            .bind_statement_execution(writer.clone());
        assert!(record.writer().is_some());
        for _ in 0..2 {
            assert_eq!(
                record
                    .apply_for_test(&Publication::Counter(CounterObservation::Stopped(receipt)))
                    .unwrap(),
                PublicationApplied::Counter
            );
        }
        record.register_computation_cut(ready).unwrap();
        record.register_computation_cut(ready).unwrap();
        let foreign = ComputationReadyToken::from_runtime_cut(AttemptComputationCut {
            end: RootResultEnd {
                output_rows: 1,
                ..cut.end
            },
            ..cut
        });
        assert!(matches!(
            record.register_computation_cut(foreign),
            Err(PublicationError::ForeignOriginalComputationCut)
        ));
    });
    assert_eq!(snapshot.counters.physical_written_bytes, Some(0));
}

#[test]
fn unobserved_attempt_is_recorded_only_when_started() {
    let (mut record, _, root, _) = fixture();
    let snapshot = with_statement(root, |writer| {
        novarocks_coordination::runtime::statement::close_unstarted(
            root.query_execution_id(),
            writer,
        );
        *record.unobserved_mut() = Some(UnobservedAttempt {
            writer: writer.clone(),
            execution: root.query_execution_id(),
            stages: RefusedStages::Output([root.stage_id()].into()),
        });
        record.attempt_started();
        record.attempt_started();
        assert!(record.unobserved_mut().is_none());
    });
    assert_eq!(snapshot.nodes, None);
}

use novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver;
fn counters(cpu: u64, input: u64) -> TaskExecutionCounters {
    TaskExecutionCounters {
        cpu_time_nanos: Some(cpu),
        physical_input_bytes: Some(input),
        ..Default::default()
    }
}

fn sample(task: TaskIdentity, version: u64, counters: TaskExecutionCounters) -> ProtocolTaskChange {
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap()
    .with_execution_counters(counters);
    ProtocolTaskChange {
        identity: task,
        create_ownership_proven: true,
        create_rejected: false,
        status: Some(status),
        counters: None,
        first_writer_witness: None,
    }
}

fn stop(task: TaskIdentity, counters: TaskExecutionCounters) -> Publication {
    Publication::Counter(CounterObservation::Stopped(
        TaskFinalCounters::actual_stopped(task, TaskStopVersion::FIRST, counters),
    ))
}

#[test]
fn usage_without_details_keeps_missing_values_until_the_original_stop() {
    let graph = unstarted_chain_graph();
    let (mut record, _, root, _) = fixture_for(&graph);
    let mut other = graph
        .tasks()
        .map(|node| node.identity())
        .filter(|&task| task != root);
    let unknown = other.next().unwrap();
    let rejected = other.next().unwrap();
    with_statement_owner(|owner, _| {
        let reader = owner.decision().usage_reader();
        record
            .protocol_mut()
            .bind_statement_usage(owner.decision().usage_writer(), &Default::default());
        let check = |cpu, input| {
            let usage = reader.read();
            assert_eq!(
                (usage.cpu_time_millis, usage.physical_input_bytes),
                (cpu, input)
            );
        };
        let replacement = TaskIdentity::new(
            root.query_execution_id(),
            root.stage_id(),
            root.task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        for foreign in [
            batch(0, vec![sample(replacement, 1, counters(1_000_000, 1))]),
            stop(replacement, counters(1_000_000, 1)),
        ] {
            assert!(matches!(
                record.apply_for_test(&foreign),
                Err(PublicationError::Protocol(_))
            ));
        }
        for observation in [
            CounterObservation::Expected([root, unknown, rejected].into()),
            CounterObservation::NotTaken(rejected),
        ] {
            record
                .apply_for_test(&Publication::Counter(observation))
                .unwrap();
        }
        record
            .apply_for_test(&stop(unknown, TaskExecutionCounters::default()))
            .unwrap();
        check(0, 0);
        let first = batch(
            0,
            vec![
                sample(root, 1, counters(1_000_000, 10)),
                sample(unknown, 1, counters(1_000_000, 20)),
            ],
        );
        record.apply_for_test(&first).unwrap();
        assert_eq!(
            record.apply_for_test(&first).unwrap(),
            PublicationApplied::ProtocolBatch { published: false }
        );
        check(1, 10);
        let mut partial = counters(2_000_000, 0);
        partial.physical_input_bytes = None;
        record
            .apply_for_test(&batch(1, vec![sample(root, 2, partial)]))
            .unwrap();
        check(2, 10);
        record
            .apply_for_test(&Publication::Counter(CounterObservation::Unavailable(root)))
            .unwrap();
        partial = counters(0, 14);
        partial.cpu_time_nanos = None;
        record
            .apply_for_test(&batch(2, vec![sample(root, 3, partial)]))
            .unwrap();
        check(2, 14);
        let mut change = sample(root, 4, counters(3_000_000, 15));
        let receipt = TaskFinalCounters::actual_stopped(
            root,
            TaskStopVersion::FIRST,
            TaskExecutionCounters {
                cpu_time_nanos: Some(4_000_000),
                ..Default::default()
            },
        );
        change.counters = Some(receipt);
        record.apply_for_test(&batch(3, vec![change])).unwrap();
        check(3, 15);
        record
            .apply_for_test(&Publication::Counter(CounterObservation::Stopped(receipt)))
            .unwrap();
        record
            .apply_for_test(&batch(4, vec![sample(root, 5, counters(5_000_000, 17))]))
            .unwrap();
        check(4, 15);
    });
}

#[test]
fn saturation_keeps_the_shared_stage_slots_monotonic_and_the_batch_atomic() {
    let graph = unstarted_multicast_graph();
    let (mut record, mut receiver, root, plan) = fixture_for(&graph);
    let stages =
        novarocks_query::preparation::statement_plan::statement_stages(&graph, &chain_numbers());
    let [a, b] = *stages.iter().find(|stage| stage.table_scan).unwrap().tasks else {
        panic!("two Tasks in the shared leaf stage");
    };
    with_retained_attempt(root, stages, |owner, writer| {
        let reader = owner.decision().usage_reader();
        record
            .protocol_mut()
            .bind_statement_usage(owner.decision().usage_writer(), &Default::default());
        record
            .protocol_mut()
            .bind_statement_execution(writer.clone());
        let first = batch(
            0,
            vec![
                sample(a, 1, counters(u64::MAX - 2, 10)),
                sample(b, 1, counters(3, 7)),
            ],
        );
        assert!(record.publish(action(1), &first).cause.is_none());
        let check = |input| {
            let usage = reader.read();
            assert_eq!(
                (usage.cpu_time_millis, usage.physical_input_bytes),
                (18_446_744_073_710, input)
            );
        };
        check(17);
        assert!(
            receiver
                .take_changes(record.activation(), root, plan)
                .unwrap()
                .is_some()
        );
        // A valid increase precedes a failing member. Neither a real
        // regression nor a conflicting detail version may leak that increase.
        for invalid in [
            sample(b, 2, counters(2, 8)),
            sample(b, 2, counters(4, 6)),
            sample(b, 1, counters(4, 8)),
        ] {
            let rejected = batch(1, vec![sample(a, 2, counters(u64::MAX, 11)), invalid]);
            assert!(matches!(
                record.apply_for_test(&rejected),
                Err(PublicationError::Protocol(_))
            ));
            check(17);
            assert!(
                receiver
                    .take_changes(record.activation(), root, plan)
                    .unwrap()
                    .is_none()
            );
        }
        record
            .apply_for_test(&batch(1, vec![sample(b, 2, counters(5, 9))]))
            .unwrap();
        check(19);
        assert!(matches!(
            record.apply_for_test(&stop(b, counters(4, 10))),
            Err(PublicationError::Protocol(_))
        ));
        record.apply_for_test(&stop(b, counters(6, 10))).unwrap();
        check(20);
    });
}

#[test]
fn saturating_stops_reach_details_and_close_the_original_slots() {
    let graph = unstarted_multicast_graph();
    let (mut record, _, root, _) = fixture_for(&graph);
    let stages =
        novarocks_query::preparation::statement_plan::statement_stages(&graph, &chain_numbers());
    let [a, b] = *stages.iter().find(|stage| stage.table_scan).unwrap().tasks else {
        panic!("two Tasks in the shared leaf stage");
    };
    with_retained_attempt(root, stages, |owner, writer| {
        let reader = owner.decision().usage_reader();
        record
            .protocol_mut()
            .bind_statement_usage(owner.decision().usage_writer(), &Default::default());
        record
            .protocol_mut()
            .bind_statement_execution(writer.clone());
        for (id, receipt) in [
            (1, stop(a, counters(u64::MAX - 2, 10))),
            (2, stop(b, counters(3, 7))),
        ] {
            // The writer forwards the original counter to the collector only
            // on successful publication.
            let result = record.publish(action(id), &receipt);
            assert!(result.cause.is_none());
            assert!(matches!(
                result.fact,
                ExecutorFact::PublicationApplied {
                    result: Ok(PublicationApplied::Counter),
                    ..
                }
            ));
        }
        let expected = novarocks_query::statement_usage::StatementUsage {
            cpu_time_millis: 18_446_744_073_710,
            physical_input_bytes: 17,
        };
        assert_eq!(reader.read(), expected);
        assert!(matches!(record.apply_for_test(&stop(b, counters(4, 8))),
            Err(PublicationError::Statement(StatementExecutionError::ConflictingFinalCounters(task))) if task == b));
        record.apply_for_test(&stop(b, counters(3, 7))).unwrap();
        record
            .apply_for_test(&batch(
                0,
                vec![sample(a, 1, counters(1, 1)), sample(b, 1, counters(4, 12))],
            ))
            .unwrap();
        assert_eq!(reader.read(), expected);
    });
}
