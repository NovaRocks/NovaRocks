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

//! Check private publication cursors and original ownership at the statement boundary.

use super::*;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{
    AbortCause, TaskOutputFacts, TaskState, TaskStatusVersion, TaskWriterFacts, TerminationDetail,
};
use novarocks_execution_types::{AttemptId, QueryId, StageId};
use novarocks_physical_plan::PlanVersionId;
fn identity(task: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(91, 7), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(task).unwrap(),
        WorkerProcessId::try_from_bytes([1, 1, 1, 1, 1, 1, 0x71, 1, 0x81, 1, 1, 1, 1, 1, 1, 1])
            .unwrap(),
    )
}
fn plan() -> PlanSeal {
    PlanSeal::Version(PlanVersionId::try_new([2; 16]).unwrap())
}
fn activation(generation: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(71, identity(1).query_execution_id(), generation)
}
fn status(task: u32, version: u64) -> TaskStatus {
    TaskStatus::try_new(
        identity(task),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap()
}
fn running(task: u32, version: u64) -> TaskStatus {
    TaskStatus::try_new(
        identity(task),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap()
}
fn pair(writers: &[u32]) -> (AttemptProtocolFactsPublisher, AttemptProtocolFactsReceiver) {
    pair_with_summary_sources(writers, &[])
}
fn pair_with_summary_sources(
    writers: &[u32],
    summary_sources: &[u32],
) -> (AttemptProtocolFactsPublisher, AttemptProtocolFactsReceiver) {
    AttemptProtocolFactsPublisher::pair(
        FrozenAttemptProtocol::from_tasks(
            plan(),
            identity(1),
            [identity(1), identity(2), identity(3)].into(),
            writers.iter().map(|task| identity(*task)).collect(),
            PerKind {
                write_counts: (!summary_sources.is_empty())
                    .then(|| summary_sources.iter().map(|task| identity(*task)).collect()),
                delete_verification: None,
            },
        )
        .unwrap(),
    )
}
fn update(task: u32, status: TaskStatus) -> Update {
    let status = Arc::new(status);
    Update {
        index: task as usize - 1,
        next_usage: None,
        writer_witness: status.writer().map(|_| Arc::clone(&status)),
        status: Some(status),
    }
}
fn take(receiver: &mut AttemptProtocolFactsReceiver) -> AcceptedAttemptProtocolChanges {
    receiver
        .take_changes(activation(1), identity(1), plan())
        .unwrap()
        .unwrap()
}
#[test]
fn summary_sources_are_an_independent_frozen_task_obligation() {
    let (mut publisher, mut receiver) = pair_with_summary_sources(&[2], &[3]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher
        .publish_updates(
            1,
            vec![update(1, status(1, 2)), update(2, status(2, 2))],
            None,
            false,
        )
        .unwrap();
    let mut tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
    assert_eq!(
        tracker.execution_verdict(),
        WriteVerdict::TaskNotFinished {
            task: identity(3),
            state: TaskState::Planned,
            summary_kind: Some(SummaryKind::WriteCounts),
        }
    );
    publisher
        .publish_updates(2, vec![update(3, running(3, 2))], None, false)
        .unwrap();
    publisher
        .publish_updates(3, vec![update(3, status(3, 3))], None, false)
        .unwrap();
    tracker.observe(&take(&mut receiver)).unwrap();
    assert_eq!(tracker.execution_verdict(), WriteVerdict::Complete);
}

#[test]
fn summary_source_membership_does_not_authorize_writer_facts() {
    let (mut publisher, mut receiver) = pair_with_summary_sources(&[2], &[3]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher
        .publish_updates(
            1,
            vec![
                update(1, status(1, 2)),
                update(2, status(2, 2)),
                update(3, running(3, 2).with_writer(TaskWriterFacts::empty())),
            ],
            None,
            false,
        )
        .unwrap();
    publisher
        .publish_updates(2, vec![update(3, status(3, 3))], None, false)
        .unwrap();
    let tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
    assert_eq!(
        tracker.execution_verdict(),
        WriteVerdict::UndeclaredWriter(identity(3))
    );
}

#[test]
fn frozen_summary_sources_must_belong_to_the_exact_task_graph() {
    assert!(
        FrozenAttemptProtocol::from_tasks(
            plan(),
            identity(1),
            [identity(1), identity(2)].into(),
            [identity(2)].into(),
            PerKind {
                write_counts: Some([identity(3)].into()),
                delete_verification: None
            },
        )
        .is_err()
    );
    let original = identity(2);
    let foreign = TaskIdentity::new(
        original.query_execution_id(),
        original.stage_id(),
        original.task_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    assert!(
        FrozenAttemptProtocol::from_tasks(
            plan(),
            identity(1),
            [identity(1), identity(2)].into(),
            [identity(2)].into(),
            PerKind {
                write_counts: None,
                delete_verification: Some([foreign].into())
            },
        )
        .is_err()
    );
}

#[test]
fn stale_binding_cannot_rebind_or_consume_the_current_dirty_frontier() {
    let (mut publisher, mut receiver) = pair(&[2]);
    assert!(publisher.publish_updates(0, vec![], None, false).is_err());
    publisher.bind_identity(activation(1)).unwrap();
    publisher.publish_updates(0, vec![], None, false).unwrap();
    assert!(
        receiver
            .take_changes(activation(2), identity(1), plan())
            .is_err()
    );
    assert!(
        receiver
            .take_changes(activation(1), identity(2), plan())
            .is_err()
    );
    assert!(
        receiver
            .take_changes(
                activation(1),
                identity(1),
                PlanSeal::Version(PlanVersionId::try_new([3; 16]).unwrap())
            )
            .is_err()
    );
    assert_eq!(take(&mut receiver).tasks.len(), 3);
    assert!(publisher.bind_identity(activation(2)).is_err());
}
#[test]
fn first_read_covers_missing_writers_and_deltas_preserve_undeclared_evidence() {
    let (mut publisher, mut receiver) = pair(&[2]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher
        .publish_updates(1, vec![update(1, status(1, 2))], None, false)
        .unwrap();
    let initial = take(&mut receiver);
    let mut tracker = WriteProtocolTracker::from_initial(&initial).unwrap();
    assert_eq!(
        tracker.execution_verdict(),
        WriteVerdict::TaskNotFinished {
            task: identity(2),
            state: TaskState::Planned,
            summary_kind: None,
        }
    );
    publisher
        .publish_updates(
            2,
            vec![
                update(2, status(2, 2)),
                update(3, running(3, 2).with_writer(TaskWriterFacts::empty())),
            ],
            None,
            false,
        )
        .unwrap();
    // Coalescing cannot erase the exact accepted writer witness.
    publisher
        .publish_updates(3, vec![update(3, status(3, 3))], None, false)
        .unwrap();
    let delta = take(&mut receiver);
    assert_eq!(delta.tasks.len(), 2);
    tracker.observe(&delta).unwrap();
    assert_eq!(
        tracker.execution_verdict(),
        WriteVerdict::UndeclaredWriter(identity(3))
    );
    let (mut publisher, mut receiver) = pair(&[]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher.publish_updates(0, vec![], None, false).unwrap();
    assert!(WriteProtocolTracker::from_initial(&take(&mut receiver)).is_err());
}
#[test]
fn failure_only_refinement_and_true_seal_are_in_the_same_revision_as_changes() {
    let (mut publisher, mut receiver) = pair(&[2]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher
        .publish_updates(
            1,
            vec![update(1, status(1, 2)), update(2, status(2, 2))],
            None,
            false,
        )
        .unwrap();
    let mut tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
    assert!(tracker.execution_verdict() == WriteVerdict::Complete);
    publisher.publish_updates(1, vec![], None, true).unwrap();
    let sealed = take(&mut receiver);
    assert!(sealed.tasks.is_empty());
    assert!(sealed.root_success_sealed());
    let derived = SelectedTaskTermination::new(
        identity(3),
        TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
    );
    publisher
        .publish_updates(2, vec![], Some(&derived), true)
        .unwrap();
    let origin = SelectedTaskTermination::new(
        identity(3),
        TerminationDetail::Aborted(AbortCause::QueryFailed),
    );
    publisher
        .publish_updates(3, vec![], Some(&origin), true)
        .unwrap();
    let delta = take(&mut receiver);
    assert!(delta.tasks.is_empty());
    assert_eq!(delta.selected_failure(), Some(&origin));
    assert!(delta.root_success_sealed());
    tracker.observe(&delta).unwrap();
    assert_eq!(tracker.execution_verdict(), WriteVerdict::AttemptFailed);
}
#[test]
fn idle_has_no_slot_copy_and_many_changes_coalesce_to_one_latest_slot() {
    let (mut publisher, mut receiver) = pair(&[2]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher.publish_updates(0, vec![], None, false).unwrap();
    take(&mut receiver);
    assert!(!publisher.publish_updates(0, vec![], None, false).unwrap());
    assert!(
        receiver
            .take_changes(activation(1), identity(1), plan())
            .unwrap()
            .is_none()
    );
    for revision in 1..=10 {
        publisher
            .publish_updates(
                revision,
                vec![update(2, running(2, revision + 1))],
                None,
                false,
            )
            .unwrap();
    }
    let delta = take(&mut receiver);
    assert_eq!(delta.tasks.len(), 1);
    assert_eq!(
        delta.tasks[0].status().unwrap().version(),
        TaskStatusVersion::new(11).unwrap()
    );
    assert!(publisher.shared.store.lock().unwrap().dirty.is_empty());
}
#[test]
fn statistics_observer_keeps_complete_frontier_and_original_success_rules() {
    use crate::query_execution::statistics::completion::StatisticsProtocolTracker;
    use novarocks_execution_types::CancelReason;
    let (mut publisher, mut receiver) = pair(&[]);
    publisher.bind_identity(activation(1)).unwrap();
    publisher
        .publish_updates(1, vec![update(1, status(1, 2))], None, false)
        .unwrap();
    let initial = take(&mut receiver);
    let mut tracker = StatisticsProtocolTracker::from_initial(&initial).unwrap();
    assert!(!tracker.all_terminal());
    assert!(!tracker.all_success_compatible());
    let canceling = TaskStatus::try_new(
        identity(2),
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Canceling,
        Some(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        TaskOutputFacts::default(),
    )
    .unwrap();
    publisher
        .publish_updates(
            2,
            vec![update(2, canceling), update(3, status(3, 2))],
            None,
            false,
        )
        .unwrap();
    tracker.observe(&take(&mut receiver)).unwrap();
    assert!(!tracker.all_terminal());
    let cancelled = TaskStatus::try_new(
        identity(2),
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Canceled,
        Some(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        TaskOutputFacts::default(),
    )
    .unwrap();
    publisher
        .publish_updates(3, vec![update(2, cancelled)], None, false)
        .unwrap();
    let compatible = take(&mut receiver);
    tracker.observe(&compatible).unwrap();
    tracker.observe(&compatible).unwrap();
    assert!(tracker.all_terminal());
    assert!(tracker.all_success_compatible());
    assert!(tracker.observe(&initial).is_err());
    let failure = SelectedTaskTermination::new(
        identity(3),
        TerminationDetail::Aborted(AbortCause::QueryFailed),
    );
    publisher
        .publish_updates(4, vec![], Some(&failure), false)
        .unwrap();
    tracker.observe(&take(&mut receiver)).unwrap();
    assert!(tracker.all_terminal());
    assert!(!tracker.all_success_compatible());
    assert_eq!(tracker.selected_failure(), Some(&failure));
    let (mut foreign, mut foreign_receiver) = pair(&[]);
    foreign.bind_identity(activation(1)).unwrap();
    foreign.publish_updates(0, vec![], None, false).unwrap();
    assert!(tracker.observe(&take(&mut foreign_receiver)).is_err());
}

#[test]
fn statistics_incompatible_terminal_tasks_refuse_without_a_selected_failure() {
    use crate::query_execution::statistics::completion::StatisticsProtocolTracker;
    use novarocks_execution_types::{SafeDetail, TaskFailure};

    for termination in [
        TerminationDetail::Aborted(AbortCause::QueryFailed),
        TerminationDetail::Failed(TaskFailure::new(
            novarocks_execution_types::failure::FailureFact::new(
                novarocks_execution_types::failure::FailureClass::Resource,
                novarocks_execution_types::failure::FailureReason::new(
                    std::num::NonZeroU16::new(u16::MAX).unwrap(),
                    std::num::NonZeroU16::new(5).unwrap(),
                ),
            ),
            SafeDetail::new("memory pool exhausted").unwrap(),
        )),
    ] {
        let (mut publisher, mut receiver) = pair(&[]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher
            .publish_updates(
                1,
                vec![
                    update(1, status(1, 2)),
                    update(2, running(2, 2)),
                    update(3, status(3, 2)),
                ],
                None,
                false,
            )
            .unwrap();
        let mut tracker = StatisticsProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
        assert!(!tracker.all_terminal());
        assert!(!tracker.all_success_compatible());

        let state = match &termination {
            TerminationDetail::Aborted(_) => TaskState::Aborted,
            TerminationDetail::Failed(_) => TaskState::Failed,
            _ => unreachable!("only incompatible terminal cases"),
        };
        let terminal = TaskStatus::try_new(
            identity(2),
            TaskStatusVersion::new(3).unwrap(),
            state,
            Some(termination.clone()),
            TaskOutputFacts::default(),
        )
        .unwrap();
        publisher
            .publish_updates(2, vec![update(2, terminal)], None, false)
            .unwrap();
        let terminal = take(&mut receiver);
        assert_eq!(terminal.tasks().len(), 1);
        assert_eq!(terminal.tasks()[0].identity(), identity(2));
        assert_eq!(
            terminal.tasks()[0].status().unwrap().termination(),
            Some(&termination),
        );
        tracker.observe(&terminal).unwrap();
        assert!(tracker.all_terminal());
        assert_eq!(tracker.selected_failure(), None);
        assert!(!tracker.all_success_compatible());
    }
}

#[test]
fn replacement_pair_cannot_update_an_original_consumer_tracker() {
    let (mut first, mut original) = pair(&[2]);
    first.bind_identity(activation(1)).unwrap();
    first.publish_updates(0, vec![], None, false).unwrap();
    let mut tracker = WriteProtocolTracker::from_initial(&take(&mut original)).unwrap();
    let (mut next, mut replacement) = pair(&[2]);
    next.bind_identity(activation(1)).unwrap();
    next.publish_updates(0, vec![], None, false).unwrap();
    assert!(tracker.observe(&take(&mut replacement)).is_err());
}

#[test]
fn frozen_protocol_keeps_kind_specific_sources_through_delta_coalescing() {
    use novarocks_attempt::publication::{
        ProtocolMembership, ProtocolPublication, ProtocolTaskChange,
    };
    let sources = PerKind {
        write_counts: Some([identity(2)].into()),
        delete_verification: Some([identity(3)].into()),
    };
    let (mut publisher, mut receiver) = AttemptProtocolFactsPublisher::pair(
        FrozenAttemptProtocol::from_tasks(
            plan(),
            identity(1),
            [identity(1), identity(2), identity(3)].into(),
            [identity(2)].into(),
            sources.clone(),
        )
        .unwrap(),
    );
    let batch = |summary_sources| ProtocolPublication {
        owner_revision: 1,
        initial_membership: Some(Arc::new(ProtocolMembership {
            writers: [identity(2)].into(),
            summary_sources,
        })),
        changes: [identity(1), identity(2)]
            .into_iter()
            .map(|identity| ProtocolTaskChange {
                counters: None,
                identity,
                create_ownership_proven: false,
                create_rejected: false,
                status: Some(status(identity.task_id().get(), 2)),
                first_writer_witness: None,
            })
            .collect(),
        selected_failure: None,
        root_success_sealed: false,
    };
    let swapped = PerKind {
        write_counts: sources.delete_verification.clone(),
        delete_verification: sources.write_counts.clone(),
    };
    assert!(
        publisher
            .publish_core_batch(activation(1), &batch(swapped))
            .is_err()
    );
    assert!(
        receiver
            .take_changes(activation(1), identity(1), plan())
            .unwrap()
            .is_none()
    );
    publisher
        .publish_core_batch(activation(1), &batch(sources))
        .unwrap();
    let mut tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
    assert_eq!(
        tracker.execution_verdict(),
        WriteVerdict::TaskNotFinished {
            task: identity(3),
            state: TaskState::Planned,
            summary_kind: Some(SummaryKind::DeleteVerification),
        }
    );
    publisher
        .publish_updates(2, vec![update(3, running(3, 2))], None, false)
        .unwrap();
    publisher
        .publish_updates(3, vec![update(3, status(3, 3))], None, false)
        .unwrap();
    tracker.observe(&take(&mut receiver)).unwrap();
    assert_eq!(tracker.execution_verdict(), WriteVerdict::Complete);
}

#[test]
fn frozen_protocol_refuses_a_kind_with_no_source_instead_of_vacuous_completion() {
    for kind in SummaryKind::ALL {
        let mut sources = PerKind::empty();
        sources.insert(kind, BTreeSet::new());
        assert!(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                identity(1),
                [identity(1), identity(2)].into(),
                [identity(2)].into(),
                sources,
            )
            .is_err()
        );
    }
    assert!(
        FrozenAttemptProtocol::from_tasks(
            plan(),
            identity(1),
            [identity(1), identity(2)].into(),
            [identity(2)].into(),
            PerKind::empty(),
        )
        .is_ok()
    );
}
#[test]
fn core_publication_rejects_duplicate_and_foreign_slots_before_atomic_transfer() {
    use novarocks_attempt::publication::{
        ProtocolMembership, ProtocolPublication, ProtocolTaskChange,
    };
    let (mut publisher, mut receiver) = pair(&[2]);
    let batch = |changes| ProtocolPublication {
        owner_revision: 1,
        initial_membership: None,
        changes,
        selected_failure: None,
        root_success_sealed: false,
    };
    publisher
        .publish_core_batch(
            activation(1),
            &ProtocolPublication {
                owner_revision: 0,
                initial_membership: Some(Arc::new(ProtocolMembership {
                    writers: [identity(2)].into(),
                    ..Default::default()
                })),
                changes: Vec::new(),
                selected_failure: None,
                root_success_sealed: false,
            },
        )
        .unwrap();
    take(&mut receiver);
    let original_revision = *publisher.revisions.borrow();
    for bad in [
        vec![
            ProtocolTaskChange {
                counters: None,
                identity: identity(1),
                create_ownership_proven: false,
                create_rejected: false,
                status: Some(status(1, 2)),
                first_writer_witness: None,
            },
            ProtocolTaskChange {
                counters: None,
                identity: identity(1),
                create_ownership_proven: false,
                create_rejected: false,
                status: Some(status(1, 3)),
                first_writer_witness: None,
            },
        ],
        vec![
            ProtocolTaskChange {
                counters: None,
                identity: identity(1),
                create_ownership_proven: false,
                create_rejected: false,
                status: Some(status(1, 2)),
                first_writer_witness: None,
            },
            ProtocolTaskChange {
                counters: None,
                identity: identity(4),
                create_ownership_proven: false,
                create_rejected: false,
                status: Some(status(4, 2)),
                first_writer_witness: None,
            },
        ],
        vec![ProtocolTaskChange {
            counters: None,
            identity: identity(1),
            create_ownership_proven: false,
            create_rejected: false,
            status: Some(status(2, 2)),
            first_writer_witness: None,
        }],
    ] {
        assert!(
            publisher
                .publish_core_batch(activation(1), &batch(bad))
                .is_err()
        );
        assert_eq!(*publisher.revisions.borrow(), original_revision);
        assert!(
            receiver
                .take_changes(activation(1), identity(1), plan())
                .unwrap()
                .is_none()
        );
    }
    assert!(
        publisher
            .publish_core_batch(activation(2), &batch(Vec::new()))
            .is_err()
    );
    assert_eq!(*publisher.revisions.borrow(), original_revision);
    assert_eq!(publisher.activation, Some(activation(1)));
}

#[test]
fn core_publication_transfers_status_failure_witness_and_seal_in_one_revision() {
    use novarocks_attempt::publication::{
        ProtocolMembership, ProtocolPublication, ProtocolTaskChange,
    };
    let (mut publisher, mut receiver) = pair(&[2]);
    publisher
        .publish_core_batch(
            activation(1),
            &ProtocolPublication {
                owner_revision: 0,
                initial_membership: Some(Arc::new(ProtocolMembership {
                    writers: [identity(2)].into(),
                    ..Default::default()
                })),
                changes: Vec::new(),
                selected_failure: None,
                root_success_sealed: false,
            },
        )
        .unwrap();
    take(&mut receiver);
    let previous = *publisher.revisions.borrow();
    let witness = running(2, 2).with_writer(TaskWriterFacts::empty());
    let failure = SelectedTaskTermination::new(
        identity(3),
        TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
    );
    publisher
        .publish_core_batch(
            activation(1),
            &ProtocolPublication {
                owner_revision: 1,
                initial_membership: None,
                changes: vec![
                    ProtocolTaskChange {
                        counters: None,
                        identity: identity(1),
                        create_ownership_proven: false,
                        create_rejected: false,
                        status: Some(status(1, 2)),
                        first_writer_witness: None,
                    },
                    ProtocolTaskChange {
                        counters: None,
                        identity: identity(2),
                        create_ownership_proven: false,
                        create_rejected: false,
                        status: Some(status(2, 3)),
                        first_writer_witness: Some(witness.clone()),
                    },
                ],
                selected_failure: Some(failure.clone()),
                root_success_sealed: true,
            },
        )
        .unwrap();
    assert_eq!(*publisher.revisions.borrow(), previous + 1);
    let delta = take(&mut receiver);
    assert_eq!(delta.tasks.len(), 2);
    assert_eq!(delta.selected_failure(), Some(&failure));
    assert!(delta.root_success_sealed());
    let writer = delta
        .tasks
        .iter()
        .find(|task| task.identity == identity(2))
        .unwrap();
    assert_eq!(writer.status.as_deref(), Some(&status(2, 3)));
    assert_eq!(writer.writer_witness.as_deref(), Some(&witness));
    assert!(
        receiver
            .take_changes(activation(1), identity(1), plan())
            .unwrap()
            .is_none()
    );
}

#[test]
fn output_and_auxiliary_attempts_add_only_their_accepted_deltas() {
    use crate::query_execution::logical_execution::OriginalComputationStart;
    use crate::task_execution::statement::tests::fixtures::with_statement_owner;
    use novarocks_execution_types::TaskStopVersion;
    use novarocks_query::statement_usage::StatementUsage;

    const MIB: u64 = 1 << 20;
    let counters = |cpu: u64, input: u64| TaskExecutionCounters {
        cpu_time_nanos: Some(cpu * 1_000_000),
        physical_input_bytes: Some(input * MIB),
        ..Default::default()
    };
    let sample = |slot, task, version, cpu, input| {
        update(
            slot,
            TaskStatus::try_new(
                task,
                TaskStatusVersion::new(version).unwrap(),
                TaskState::Running,
                None,
                TaskOutputFacts::default(),
            )
            .unwrap()
            .with_execution_counters(counters(cpu, input)),
        )
    };
    let stop = |task, cpu, input| {
        TaskFinalCounters::actual_stopped(task, TaskStopVersion::FIRST, counters(cpu, input))
    };
    let task = |execution, id| {
        TaskIdentity::new(
            execution,
            identity(1).stage_id(),
            TaskId::new(id).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    };
    let a = task(identity(1).query_execution_id(), 1);
    let b = task(a.query_execution_id(), 2);
    let c = task(
        QueryExecutionId::new(QueryId::new(91, 8), AttemptId::new(1).unwrap()).unwrap(),
        1,
    );
    with_statement_owner(|statement, _| {
        let reader = statement.decision().usage_reader();
        let check = |cpu_time_millis, input: u64| {
            assert_eq!(
                reader.read(),
                StatementUsage {
                    cpu_time_millis,
                    physical_input_bytes: input * MIB,
                }
            )
        };
        let mut bind = |root: TaskIdentity, tasks, auxiliary| {
            let mut start = OriginalComputationStart::default();
            if auxiliary {
                start.use_as_auxiliary();
            }
            let context = statement.action_context(None);
            assert!(context.statement_execution_writer().is_none());
            start.bind_statement_execution(&context);
            let (mut publisher, _) = AttemptProtocolFactsPublisher::pair(
                FrozenAttemptProtocol::from_tasks(
                    plan(),
                    root,
                    tasks,
                    Default::default(),
                    Default::default(),
                )
                .unwrap(),
            );
            publisher
                .bind_identity(AttemptActivationIdentity::from_parts(
                    71,
                    root.query_execution_id(),
                    1,
                ))
                .unwrap();
            publisher.bind_statement_usage(start.statement_usage().unwrap());
            publisher
        };
        let mut output = bind(a, [a, b].into(), false);
        let mut auxiliary = bind(c, [c].into(), true);
        check(0, 0);
        output
            .publish_updates(
                1,
                vec![sample(1, a, 1, 12, 8), sample(2, b, 1, 5, 4)],
                None,
                false,
            )
            .unwrap();
        check(17, 12);
        output
            .publish_updates(
                2,
                vec![sample(1, a, 1, 12, 8), sample(2, b, 2, 7, 6)],
                None,
                false,
            )
            .unwrap();
        check(19, 14);
        output.observe_stop(stop(a, 15, 9)).unwrap();
        check(22, 15);
        output
            .publish_updates(3, vec![sample(1, a, 2, 14, 9)], None, false)
            .unwrap();
        check(22, 15);
        auxiliary
            .publish_updates(1, vec![sample(1, c, 1, 6, 3)], None, false)
            .unwrap();
        check(28, 18);
        output.observe_stop(stop(b, 10, 7)).unwrap();
        drop(output);
        auxiliary.observe_stop(stop(c, 8, 3)).unwrap();
        check(33, 19);
    });
}
