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

use novarocks_physical_plan::PlanVersionId;

use super::testing::*;
use super::*;
use novarocks_execution_types::{
    AbortCause, TaskState, TaskStatusVersion, TaskWriterFacts, TerminationDetail,
};
use novarocks_execution_types::{AttemptId, QueryId, TaskOutputFacts};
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
    let (mut publisher, mut receiver) = AttemptProtocolFactsPublisher::<Unbound>::pair(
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
    assert!(matches!(
        publisher.publish_core_batch(activation(1),&batch(swapped)),
        Err(TaskExecutionError::Schedule(detail)) if detail=="core publication differs from the frozen writer or summary membership"
    ));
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
        .publish_updates(3, vec![update(3, running(3, 3))], None, false)
        .unwrap();
    let delta = take(&mut receiver);
    assert_eq!(delta.tasks().len(), 1);
    tracker.observe(&delta).unwrap();
    assert_eq!(
        tracker.execution_verdict(),
        WriteVerdict::TaskNotFinished {
            task: identity(3),
            state: TaskState::Running,
            summary_kind: Some(SummaryKind::DeleteVerification),
        }
    );
    publisher
        .publish_updates(4, vec![update(3, status(3, 4))], None, false)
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
    use novarocks_execution_types::{TaskExecutionCounters, TaskFinalCounters, TaskStopVersion};
    use novarocks_statement_context::statement_usage::StatementUsage;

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
        CounterObservation::Stopped(TaskFinalCounters::actual_stopped(
            task,
            TaskStopVersion::FIRST,
            counters(cpu, input),
        ))
    };
    let task = |execution, id| {
        TaskIdentity::new(
            execution,
            identity(1).stage_id(),
            TaskId::new(id).unwrap(),
            identity(1).worker_process_id(),
        )
    };
    let a = task(identity(1).query_execution_id(), 1);
    let b = task(a.query_execution_id(), 2);
    let c = task(
        QueryExecutionId::new(QueryId::new(91, 8), AttemptId::new(1).unwrap()).unwrap(),
        1,
    );
    {
        let writer = StatementUsageWriter::new();
        let reader = writer.reader();
        let check = |cpu_time_millis, input: u64| {
            assert_eq!(
                reader.read(),
                StatementUsage {
                    cpu_time_millis,
                    physical_input_bytes: input * MIB,
                }
            )
        };
        let bind = |root: TaskIdentity, tasks| {
            let (mut publisher, _) = AttemptProtocolFactsPublisher::<Unbound>::pair(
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
            publisher.bind_statement_usage(writer.clone(), &CountedStages::default());
            publisher
        };
        let mut output = bind(a, [a, b].into());
        let mut auxiliary = bind(c, [c].into());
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
        output.observe_counter(&stop(a, 15, 9)).unwrap();
        check(22, 15);
        output
            .publish_updates(3, vec![sample(1, a, 2, 14, 9)], None, false)
            .unwrap();
        check(22, 15);
        auxiliary
            .publish_updates(1, vec![sample(1, c, 1, 6, 3)], None, false)
            .unwrap();
        check(28, 18);
        output.observe_counter(&stop(b, 10, 7)).unwrap();
        drop(output);
        auxiliary.observe_counter(&stop(c, 8, 3)).unwrap();
        check(33, 19);
    }
}

mod usage {
    use super::*;
    use novarocks_execution_types::{
        StageId, TaskExecutionCounters, TaskFinalCounters, TaskResourceFacts, TaskStopVersion,
    };
    use novarocks_statement_context::statement_usage::{QueryWork, StatementSample};

    const MIB: u64 = 1 << 20;

    fn task(stage: u32, id: u32) -> TaskIdentity {
        TaskIdentity::new(
            identity(1).query_execution_id(),
            StageId::new(stage).unwrap(),
            TaskId::new(id).unwrap(),
            identity(1).worker_process_id(),
        )
    }

    fn publisher(
        writer: &StatementUsageWriter,
        tasks: &[TaskIdentity],
        counted: &CountedStages,
        writers: &[TaskIdentity],
    ) -> AttemptProtocolFactsPublisher<Unbound> {
        let (mut publisher, _) = AttemptProtocolFactsPublisher::pair(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                tasks[0],
                tasks.into(),
                writers.iter().copied().collect(),
                Default::default(),
            )
            .unwrap(),
        );
        publisher.bind_identity(activation(1)).unwrap();
        publisher.bind_statement_usage(writer.clone(), counted);
        publisher
    }

    fn status(task: TaskIdentity, version: u64, state: TaskState) -> TaskStatus {
        TaskStatus::try_new(
            task,
            TaskStatusVersion::new(version).unwrap(),
            state,
            None,
            TaskOutputFacts::new(state == TaskState::Finished),
        )
        .unwrap()
    }

    fn holding(status: TaskStatus, memory: u64, counters: TaskExecutionCounters) -> TaskStatus {
        status
            .with_resources(
                TaskResourceFacts::empty()
                    .with_memory_reservation_bytes(memory * MIB)
                    .try_with_cumulative_user_memory_byte_millis(memory as f64)
                    .unwrap(),
            )
            .with_execution_counters(counters)
    }

    fn drivers(queued: u64, started: u64, blocked: u64) -> TaskExecutionCounters {
        TaskExecutionCounters {
            total_drivers: Some(4),
            completed_drivers: Some(4 - queued - started),
            queued_drivers: Some(queued),
            running_drivers: Some(started),
            blocked_drivers: Some(blocked),
            waiting_for_memory: Some(false),
            processed_rows: Some(100),
            internal_network_input_bytes: Some(MIB),
            ..Default::default()
        }
    }

    fn stopped(task: TaskIdentity, counters: TaskExecutionCounters) -> CounterObservation {
        CounterObservation::Stopped(TaskFinalCounters::actual_stopped(
            task,
            TaskStopVersion::FIRST,
            counters,
        ))
    }

    /// Publishes each batch under the next owner revision.
    struct Statement {
        reader: novarocks_statement_context::statement_usage::StatementUsageReader,
        publisher: AttemptProtocolFactsPublisher<Unbound>,
        revision: u64,
    }

    impl Statement {
        fn new(tasks: &[TaskIdentity]) -> Self {
            Self::with_writers(tasks, &[])
        }

        fn with_writers(tasks: &[TaskIdentity], writers: &[TaskIdentity]) -> Self {
            Self::counting(
                &StatementUsageWriter::new(),
                tasks,
                Default::default(),
                writers,
            )
        }

        fn counting(
            writer: &StatementUsageWriter,
            tasks: &[TaskIdentity],
            counted: CountedStages,
            writers: &[TaskIdentity],
        ) -> Self {
            Self {
                reader: writer.reader(),
                publisher: publisher(writer, tasks, &counted, writers),
                revision: 0,
            }
        }

        fn publish(&mut self, statuses: Vec<TaskStatus>) -> StatementSample {
            self.try_publish(statuses).unwrap();
            self.reader.sample()
        }

        fn try_publish(&mut self, statuses: Vec<TaskStatus>) -> Result<bool, TaskExecutionError> {
            self.revision += 1;
            let updates = statuses
                .into_iter()
                .map(|status| {
                    let index = self.publisher.shared.frozen.index(status.identity())?;
                    Ok(update(index as u32 + 1, status))
                })
                .collect::<Result<_, TaskExecutionError>>()?;
            self.publisher
                .publish_updates(self.revision, updates, None, false)
        }
    }

    #[test]
    fn write_effects_survive_replay_stop_and_lost_tasks_without_a_receipt() {
        use novarocks_statement_context::statement_usage::StatementWriteEffects;
        let (root, a, b) = (task(1, 1), task(2, 2), task(2, 3));
        let mut statement = Statement::with_writers(&[root, a, b], &[a, b]);
        let counts = |committed, unknown| TaskExecutionCounters {
            committed_write_rows: Some(committed),
            unknown_write_rows: Some(unknown),
            ..Default::default()
        };
        let running = |task, version, counters| {
            status(task, version, TaskState::Running).with_execution_counters(counters)
        };
        statement.publish(vec![
            running(a, 1, counts(2, 3)),
            running(b, 1, counts(1, 2)),
        ]);
        statement.publish(vec![running(a, 2, counts(2, 3))]);
        assert_eq!(
            statement.reader.write_effects(),
            StatementWriteEffects {
                committed_rows: 3,
                unknown_rows: 5,
                lost_tasks: 0
            }
        );

        // The abort reports A's changes without any writer receipt. B's
        // intervening sample has no write counters and then observation ends.
        let aborted = TaskStatus::try_new(
            a,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Aborted,
            Some(TerminationDetail::Aborted(AbortCause::PeerTaskFailed)),
            TaskOutputFacts::default(),
        )
        .unwrap()
        .with_execution_counters(counts(5, 0));
        statement.publish(vec![aborted, running(b, 2, Default::default())]);
        assert_eq!(
            statement.reader.write_effects(),
            StatementWriteEffects {
                committed_rows: 6,
                unknown_rows: 2,
                lost_tasks: 0
            }
        );
        for _ in 0..2 {
            statement
                .publisher
                .observe_counter(&stopped(a, counts(6, 1)))
                .unwrap();
            statement
                .publisher
                .observe_counter(&CounterObservation::Unavailable(b))
                .unwrap();
        }
        // Losing a task outside the writer cohort has no destination effect.
        statement
            .publisher
            .observe_counter(&CounterObservation::Unavailable(root))
            .unwrap();
        let facts = StatementWriteEffects {
            committed_rows: 7,
            unknown_rows: 3,
            lost_tasks: 1,
        };
        assert_eq!(statement.reader.write_effects(), facts);
        drop(statement.publisher);
        assert_eq!(statement.reader.write_effects(), facts);
    }

    #[test]
    fn losing_a_live_writer_before_its_first_sample_differs_from_a_terminal_rollback() {
        let (root, live, rolled_back, planned) = (task(1, 1), task(2, 2), task(2, 3), task(2, 4));
        let mut statement = Statement::with_writers(
            &[root, live, rolled_back, planned],
            &[live, rolled_back, planned],
        );
        let aborted = TaskStatus::try_new(
            rolled_back,
            TaskStatusVersion::new(1).unwrap(),
            TaskState::Aborted,
            Some(TerminationDetail::Aborted(AbortCause::PeerTaskFailed)),
            TaskOutputFacts::default(),
        )
        .unwrap()
        .with_execution_counters(TaskExecutionCounters {
            committed_write_rows: Some(0),
            unknown_write_rows: Some(0),
            ..Default::default()
        });
        statement.publish(vec![status(live, 1, TaskState::Running), aborted]);
        statement
            .publisher
            .observe_counter(&CounterObservation::Unavailable(rolled_back))
            .unwrap();
        assert_eq!(statement.reader.write_effects(), Default::default());
        drop(statement.publisher);
        assert_eq!(statement.reader.write_effects().lost_tasks, 1);
    }

    #[test]
    fn a_terminal_writer_awaiting_its_stop_sample_is_not_lost_on_drop() {
        let (root, writer) = (task(1, 1), task(2, 2));
        let mut statement = Statement::with_writers(&[root, writer], &[writer]);
        statement.publisher.start_statement_usage();
        statement.publish(vec![
            status(writer, 1, TaskState::Finished).with_execution_counters(TaskExecutionCounters {
                committed_write_rows: Some(5),
                unknown_write_rows: Some(0),
                ..Default::default()
            }),
        ]);
        drop(statement.publisher);
        let effects = statement.reader.write_effects();
        assert_eq!(effects.committed_rows, 5);
        assert_eq!(effects.lost_tasks, 0);
    }

    #[test]
    fn held_resources_leave_with_each_task_and_the_rest_with_the_attempt() {
        use TaskState::{Finished, Planned, Running};
        let (a, b) = (task(1, 1), task(2, 2));
        let mut statement = Statement::new(&[a, b]);
        assert_eq!(
            statement.reader.sample().cumulative_user_memory_byte_millis,
            Some(0.0),
            "a prepared attempt is not yet work"
        );
        statement.publisher.start_statement_usage();
        let sample = statement.reader.sample();
        assert!(!sample.scheduled && !sample.fully_blocked && !sample.advanced);
        assert_eq!(sample.cumulative_user_memory_byte_millis, None);

        let sample = statement.publish(vec![TaskStatus::created(a), TaskStatus::created(b)]);
        assert!(!sample.scheduled && !sample.advanced);
        let installed = |task| status(task, 2, Planned).with_installed();
        let sample = statement.publish(vec![installed(a), installed(b)]);
        assert!(sample.scheduled && !sample.advanced, "installed only");
        assert_eq!(sample.progress_percentage, None);

        let mut both = |version, first, second| {
            statement.publish(vec![
                holding(status(a, version, Running), 64, first),
                holding(status(b, version, Running), 32, second),
            ])
        };
        let sample = both(3, drivers(0, 2, 2), TaskExecutionCounters::default());
        assert!(sample.advanced && !sample.fully_blocked, "b has no counts");
        assert_eq!(sample.running_percentage, None);
        let sample = both(4, drivers(0, 2, 2), drivers(1, 1, 1));
        assert!(!sample.fully_blocked, "b still has a queued driver");
        assert_eq!(sample.queued_drivers, 1);
        let sample = both(5, drivers(0, 2, 2), drivers(0, 2, 1));
        assert!(!sample.fully_blocked, "b can still run one");
        assert_eq!((sample.runnable_drivers, sample.blocked_drivers), (1, 3));
        assert_eq!(sample.progress_percentage, Some(50.0));
        assert_eq!(sample.running_percentage, Some(12.5));
        let unknown = TaskExecutionCounters {
            blocked_drivers: None,
            ..drivers(0, 2, 2)
        };
        assert!(!both(6, drivers(0, 2, 2), unknown).fully_blocked);
        let sample = both(7, drivers(0, 2, 2), drivers(0, 2, 2));
        assert!(sample.fully_blocked);
        assert_eq!(sample.user_memory_bytes, 96 * MIB);
        assert_eq!(sample.cumulative_user_memory_byte_millis, Some(96.0));
        assert_eq!(sample.work.processed_rows, 200, "readings replace");

        // The last status of an ended Task can still name its reservation.
        let sample = statement.publish(vec![holding(status(a, 8, Finished), 64, drivers(0, 0, 0))]);
        assert_eq!(sample.user_memory_bytes, 32 * MIB);
        assert_eq!(sample.peak_user_memory_bytes, 96 * MIB);
        assert_eq!(sample.completed_drivers, 6);
        assert!(sample.fully_blocked, "only b is left");

        // Its actual stop can add what the last status had not seen.
        let last = TaskExecutionCounters {
            processed_rows: Some(130),
            ..drivers(0, 0, 0)
        };
        statement
            .publisher
            .observe_counter(&stopped(a, last))
            .unwrap();
        statement
            .publisher
            .observe_counter(&stopped(a, last))
            .unwrap();
        assert_eq!(statement.reader.sample().work.processed_rows, 230);

        let before = statement.reader.sample();
        let Statement {
            reader, publisher, ..
        } = statement;
        drop(publisher);
        let after = reader.sample();
        assert_eq!(after.user_memory_bytes, 0);
        assert_eq!((after.runnable_drivers, after.blocked_drivers), (0, 0));
        assert!(!after.fully_blocked);
        assert_eq!(after.work, before.work);
        assert_eq!(after.completed_drivers, before.completed_drivers);
        assert_eq!(after.peak_user_memory_bytes, before.peak_user_memory_bytes);
    }

    #[test]
    fn a_stop_before_the_terminal_status_closes_measurements_but_not_progress() {
        let a = task(1, 1);
        let mut statement = Statement::new(&[a]);
        statement
            .publisher
            .observe_counter(&stopped(a, drivers(0, 0, 0)))
            .unwrap();
        let sample = statement.reader.sample();
        assert!(!sample.advanced, "no status was accepted yet");
        assert_eq!(sample.work.processed_rows, 100);

        let late = TaskExecutionCounters {
            processed_rows: Some(90),
            ..drivers(0, 1, 1)
        };
        let sample = statement.publish(vec![holding(status(a, 1, TaskState::Finished), 64, late)]);
        assert!(sample.advanced && sample.scheduled);
        assert_eq!(sample.work.processed_rows, 100);
        assert_eq!((sample.user_memory_bytes, sample.blocked_drivers), (0, 0));
    }

    /// Every cumulative reading of one Task, each a different multiple of `n`.
    fn volumes(n: u64) -> TaskExecutionCounters {
        TaskExecutionCounters {
            cpu_time_nanos: Some(n),
            physical_input_bytes: Some(2 * n),
            internal_network_input_bytes: Some(3 * n),
            processed_rows: Some(4 * n),
            physical_written_bytes: Some(5 * n),
            scheduled_nanos: Some(6 * n),
            physical_input_read_nanos: Some(7 * n),
            physical_input_rows: Some(8 * n),
            internal_network_input_rows: Some(9 * n),
            processed_bytes: Some(10 * n),
            output_rows: Some(11 * n),
            output_bytes: Some(12 * n),
            written_rows: Some(13 * n),
            logical_written_bytes: Some(14 * n),
            ..Default::default()
        }
    }

    fn query(all: u64, scans: u64, root: u64) -> QueryWork {
        QueryWork {
            planning_cpu_nanos: 0,
            scheduled_nanos: 6 * all,
            physical_input_read_nanos: 7 * all,
            physical_input_rows: 8 * all,
            network_input_rows: 9 * all,
            scanned_rows: 4 * scans,
            scanned_bytes: 10 * scans,
            output_rows: 11 * root,
            output_bytes: 12 * root,
            written_rows: 13 * all,
            logical_written_bytes: 14 * all,
            physical_written_bytes: 5 * all,
        }
    }

    #[test]
    fn a_query_counts_input_of_its_scans_and_output_of_its_client_root() {
        let (root, scan, idle_scan) = (task(1, 1), task(2, 2), task(2, 3));
        let stage = |task: TaskIdentity| task.stage_id();
        let writer = StatementUsageWriter::new();
        let mut client = Statement::counting(
            &writer,
            &[root, scan, idle_scan],
            CountedStages {
                scanning: [stage(scan)].into(),
                client_output: Some(stage(root)),
            },
            &[],
        );
        let running = |task, version, n| {
            status(task, version, TaskState::Running).with_execution_counters(volumes(n))
        };
        let sample = client.publish(vec![
            running(root, 1, 1),
            running(scan, 1, 100),
            running(idle_scan, 1, 1000),
        ]);
        assert_eq!(sample.query, query(1101, 1100, 1));
        assert_eq!(sample.work.processed_rows, 4 * 1101, "all stages");

        // A later partial report keeps what it does not repeat.
        let partial = TaskExecutionCounters {
            processed_rows: Some(4 * 150),
            ..Default::default()
        };
        let sample = client.publish(vec![
            status(scan, 2, TaskState::Running).with_execution_counters(partial),
        ]);
        assert_eq!(sample.query.scanned_rows, 4 * 1150);
        assert_eq!(sample.query.scanned_bytes, 10 * 1100);

        // An internal execution of the same statement delivers no client rows.
        let mut internal = Statement::counting(
            &writer,
            &[root],
            CountedStages {
                scanning: [stage(root)].into(),
                client_output: None,
            },
            &[],
        );
        let before = client.reader.sample().query;
        let after = internal.publish(vec![running(root, 1, 10)]).query;
        assert_eq!(
            (after.output_rows, after.output_bytes),
            (before.output_rows, before.output_bytes)
        );
        assert_eq!(after.scanned_rows, before.scanned_rows + 40);
        assert_eq!(after.written_rows, before.written_rows + 130);
    }

    #[test]
    fn every_cumulative_reading_refuses_to_go_back() {
        type Field = fn(&mut TaskExecutionCounters) -> &mut Option<u64>;
        let fields: [Field; 14] = [
            |c| &mut c.cpu_time_nanos,
            |c| &mut c.physical_input_bytes,
            |c| &mut c.internal_network_input_bytes,
            |c| &mut c.processed_rows,
            |c| &mut c.physical_written_bytes,
            |c| &mut c.scheduled_nanos,
            |c| &mut c.physical_input_read_nanos,
            |c| &mut c.physical_input_rows,
            |c| &mut c.internal_network_input_rows,
            |c| &mut c.processed_bytes,
            |c| &mut c.output_rows,
            |c| &mut c.output_bytes,
            |c| &mut c.written_rows,
            |c| &mut c.logical_written_bytes,
        ];
        let a = task(1, 1);
        for field in fields {
            let mut statement = Statement::new(&[a]);
            let running = |version, counters| {
                status(a, version, TaskState::Running).with_execution_counters(counters)
            };
            let kept = statement.publish(vec![running(1, volumes(10))]);
            let mut less = volumes(20);
            *field(&mut less).as_mut().unwrap() = 1;
            assert!(statement.try_publish(vec![running(2, less)]).is_err());
            assert_eq!(statement.reader.sample(), kept, "nothing of it was added");
        }
    }

    #[test]
    fn only_facts_about_final_counters_settle_what_is_awaited() {
        let tasks = [1, 2, 3, 4, 5].map(|id| task(1, id));
        let [stops, refused, lost, silent, untaken] = tasks;
        let mut statement = Statement::new(&tasks);
        let awaited = |statement: &Statement| statement.reader.sample().awaited_tasks;
        assert_eq!(awaited(&statement), 0, "a plan awaits nothing");
        statement.publisher.start_statement_usage();
        assert_eq!(awaited(&statement), 5);

        // A logical end is not the final count.
        let finished =
            |task| status(task, 1, TaskState::Finished).with_execution_counters(volumes(1));
        statement.publish(vec![finished(stops), finished(lost), finished(silent)]);
        assert_eq!(awaited(&statement), 5);

        let mut observe = |fact: CounterObservation| {
            // A repeated fact changes nothing.
            for _ in 0..2 {
                statement.publisher.observe_counter(&fact).unwrap();
            }
            statement.reader.sample()
        };
        assert_eq!(
            observe(CounterObservation::NotTaken(refused)).awaited_tasks,
            4
        );
        let sample = observe(stopped(stops, volumes(2)));
        assert_eq!(sample.awaited_tasks, 3);
        assert_eq!(
            sample.work.cpu_time_nanos, 4,
            "counted with the same change"
        );
        let sample = observe(CounterObservation::Unavailable(lost));
        assert_eq!((sample.awaited_tasks, sample.work.cpu_time_nanos), (2, 4));
        // It arrives after a stop and cannot open that Task again.
        let expected = CounterObservation::Expected([stops, lost, silent].into());
        assert_eq!(observe(expected).awaited_tasks, 1);
        let _ = untaken;

        let Statement {
            reader, publisher, ..
        } = statement;
        drop(publisher);
        let sample = reader.sample();
        assert_eq!(sample.awaited_tasks, 0, "also for a Task that had ended");
        assert_eq!(sample.work.cpu_time_nanos, 4);
    }

    #[test]
    fn untaken_tasks_leave_the_statement_and_lost_counters_prove_nothing() {
        let (a, b, c) = (task(1, 1), task(1, 2), task(1, 3));
        let mut statement = Statement::new(&[a, b, c]);
        statement
            .publisher
            .observe_counter(&CounterObservation::Expected([a, b].into()))
            .unwrap();
        let blocked = |task, version| {
            holding(
                status(task, version, TaskState::Running),
                8,
                drivers(0, 1, 1),
            )
        };
        assert!(
            !statement.publish(vec![blocked(a, 1)]).fully_blocked,
            "b has not reported"
        );
        statement
            .publisher
            .observe_counter(&CounterObservation::Unavailable(b))
            .unwrap();
        assert!(!statement.reader.sample().fully_blocked);
        statement
            .publisher
            .observe_counter(&CounterObservation::NotTaken(b))
            .unwrap();
        let sample = statement.reader.sample();
        assert!(sample.fully_blocked && sample.scheduled);
        assert_eq!(sample.progress_percentage, Some(75.0));

        // A conflict leaves the whole batch, and the summary, as they were.
        let regressed = TaskExecutionCounters {
            processed_rows: Some(99),
            ..drivers(0, 1, 0)
        };
        let regressed = holding(status(a, 2, TaskState::Running), 512, regressed);
        assert!(statement.try_publish(vec![regressed]).is_err());
        assert!(
            statement
                .try_publish(vec![blocked(a, 2), status(b, 1, TaskState::Finished)])
                .is_err(),
            "b was never taken"
        );
        assert_eq!(statement.reader.sample(), sample);
    }
}
