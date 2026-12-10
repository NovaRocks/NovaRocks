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

use super::*;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::{AttemptConvergenceClosure, AttemptParticipationConvergence};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    ParticipationRef, TaskConvergenceReceipt, TaskConvergenceVersion, TaskExecutionCounters,
    TaskIdentity, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
};

fn task(attempt: u64, stage: u32, task: u32, backend: WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(attempt).unwrap()).unwrap(),
        StageId::new(stage).unwrap(),
        TaskId::new(task).unwrap(),
        backend,
    )
}

fn terminal(task: TaskIdentity, counters: TaskExecutionCounters) -> TaskStatus {
    TaskStatus::try_new(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap()
    .with_execution_counters(counters)
}

fn convergence(task: TaskIdentity, counters: TaskExecutionCounters) -> TaskConvergenceReceipt {
    TaskConvergenceReceipt::actual_stopped(task, TaskConvergenceVersion::FIRST, counters)
}

fn counters(input_mib: u64, rows: u64) -> TaskExecutionCounters {
    TaskExecutionCounters {
        completed_drivers: Some(1),
        total_drivers: Some(1),
        physical_input_bytes: Some(input_mib << 20),
        processed_rows: Some(rows),
        ..TaskExecutionCounters::no_work()
    }
}

fn one_stage(tasks: &[TaskIdentity], table_scan: bool) -> Vec<StatementStagePlan> {
    vec![StatementStagePlan {
        stage: tasks[0].stage_id(),
        tasks: tasks.into(),
        upstream: Box::new([]),
        table_scan,
    }]
}

#[test]
fn history_adopts_open_diagnostics_then_prunes_the_finalized_output_stage() {
    use novarocks_execution_types::{FinalTaskInfo, FinalTaskInfoKey};
    use novarocks_workload_control::{ResultCapacityConfig, ResultWindowClass};

    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(10),
    }));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let workload = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    workload
        .configure_result_capacity(ResultCapacityConfig::V1)
        .unwrap();
    workload.mark_ready().unwrap();
    let statement = fixture
        .service
        .begin_governed_statement_with_result(
            session.token(),
            &workload.root_admission(),
            WorkClass::Management,
            None,
            None,
            None,
            ResultWindowClass::Internal,
        )
        .unwrap();
    let window = statement.result_window_alias().unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let root = task(1, 7, 1, backend);
    let upstream = task(1, u32::MAX, 2, backend);
    let bytes = StatementExecutionWriter::attempt_retention_bytes(2, [(1, 0), (1, 1)]).unwrap();
    writer
        .register_retained_attempt(
            root,
            vec![
                StatementStagePlan {
                    stage: upstream.stage_id(),
                    tasks: Box::new([upstream]),
                    upstream: Box::default(),
                    table_scan: false,
                },
                StatementStagePlan {
                    stage: root.stage_id(),
                    tasks: Box::new([root]),
                    upstream: Box::new([upstream.stage_id()]),
                    table_scan: true,
                },
            ],
            true,
            None,
            window.reserve_payload_bytes(bytes).unwrap(),
        )
        .unwrap();
    let final_counters = counters(4, 20);
    writer
        .observe_status(terminal(root, final_counters))
        .unwrap();
    assert_eq!(window.retained_payload_bytes(), bytes);
    let upstream_counters = TaskExecutionCounters::no_work();
    writer
        .observe_status(terminal(upstream, upstream_counters))
        .unwrap();
    writer
        .observe_convergence(convergence(upstream, upstream_counters))
        .unwrap();
    writer
        .observe_missing_task_info(upstream, StatementDetailMissingReason::Unavailable)
        .unwrap();

    let settle = fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Failed(USER_CANCELED),
        fixture.at(4),
    );
    assert_eq!(settle, Some(ClientQueryConclusion::Failed(USER_CANCELED)));
    assert_eq!(
        window.retained_payload_bytes(),
        0,
        "history owns its own capacity"
    );
    let detail = |pruned, at| {
        let result = fixture.service.observe_client_query_detail(
            "root",
            registration.id().as_str(),
            pruned,
            fixture.at(at),
        );
        let ClientQueryDetailLookup::Found(detail) = result else {
            panic!("history row should be visible")
        };
        detail
    };
    let request_pruned = detail(true, 5);
    assert!(request_pruned.pruned);
    assert_eq!(request_pruned.attempts[0].stages[0].output_number, 1);
    drop(request_pruned);
    let original = detail(false, 5);
    assert!(!original.pruned);
    assert_eq!(original.attempts.len(), 1);
    let full_stages = &original.attempts[0].stages;
    assert_eq!(
        (full_stages[0].id, full_stages[0].output_number),
        (root.stage_id(), 1)
    );
    assert_eq!(
        (full_stages[1].id, full_stages[1].output_number),
        (upstream.stage_id(), 0)
    );
    assert_eq!(full_stages[0].upstream.as_ref(), &[upstream.stage_id()]);
    let stop = convergence(root, final_counters);
    writer.observe_convergence(stop).unwrap();
    writer
        .close_local_observation(root.query_execution_id())
        .unwrap();
    assert!(matches!(
        &detail(false, 5).attempts[0].stages[0].tasks[0].operators,
        StatementDetailOperators::Missing(StatementDetailMissingReason::Pending),
    ));
    assert_eq!(
        fixture
            .service
            .evict_client_query_history(fixture.at(5).monotonic)
            .rows,
        1
    );
    assert!(!detail(false, 5).pruned);
    let info = Arc::new(
        FinalTaskInfo::try_new(
            FinalTaskInfoKey::new(root, stop.version()),
            Vec::new(),
            false,
        )
        .unwrap(),
    );
    writer.observe_final_task_info(Arc::clone(&info)).unwrap();
    let before = fixture.history_account.committed_bytes();
    let retained = fixture
        .service
        .client_query_history_status()
        .unwrap()
        .retained_bytes as u64;
    let domain_metadata = before - retained;
    assert_eq!(
        fixture
            .service
            .evict_client_query_history(fixture.at(6).monotonic)
            .rows,
        1
    );
    assert_eq!(
        fixture.history_account.committed_bytes(),
        before,
        "the original full reader still pins graph backing"
    );
    let pruned = detail(false, 7);
    assert!(pruned.pruned);
    assert!(!pruned.storage_unavailable);
    assert!(pruned.attempts.is_empty());
    let graph = pruned.execution.output_stage.as_ref().unwrap();
    assert_eq!(graph.stages.len(), 1);
    assert_eq!(graph.stages[graph.root].counters.processed_rows, Some(20));
    assert_eq!(
        pruned.pruned_output_stage.as_ref().unwrap().id,
        root.stage_id()
    );
    assert_eq!(
        pruned.pruned_output_stage.as_ref().unwrap().output_number,
        1
    );
    assert_eq!(
        fixture
            .service
            .evict_client_query_history(fixture.at(14).monotonic)
            .rows,
        0
    );
    writer.observe_final_task_info(info).unwrap();
    assert!(matches!(
        fixture.service.observe_client_query_detail(
            "root",
            registration.id().as_str(),
            false,
            fixture.at(15)
        ),
        ClientQueryDetailLookup::Missing
    ));
    assert!(fixture.history_account.committed_bytes() > 0);
    registration.release_execution_delivery();
    drop(original);
    drop(pruned);
    drop(registration);
    drop(writer);
    assert_eq!(fixture.history_account.committed_bytes(), domain_metadata);
}

#[test]
fn stage_preserves_flushing_and_known_failure_while_peers_exit() {
    use novarocks_execution_types::{
        AbortCause, SafeDetail, TaskFailure, TerminationDetail,
        failure::{FailureClass, FailureFact, FailureReason},
    };
    use std::num::NonZeroU16;

    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let first = task(1, 1, 1, backend);
    let peer = task(1, 1, 2, backend);
    writer
        .register_attempt(first, one_stage(&[first, peer], false), true, None)
        .unwrap();

    let observe = |task, version, state, termination| {
        writer
            .observe_status(
                TaskStatus::try_new(
                    task,
                    TaskStatusVersion::new(version).unwrap(),
                    state,
                    termination,
                    TaskOutputFacts::default(),
                )
                .unwrap(),
            )
            .unwrap();
    };
    let stage_state = || {
        let graph = registration.execution_snapshot().output_stage.unwrap();
        let stage = &graph.stages[graph.root];
        (stage.state, stage.done)
    };

    observe(first, 2, TaskState::Flushing, None);
    observe(peer, 2, TaskState::Running, None);
    assert_eq!(stage_state(), (StatementStageState::Running, false));
    observe(peer, 3, TaskState::Flushing, None);
    assert_eq!(stage_state(), (StatementStageState::Flushing, false));
    observe(
        first,
        3,
        TaskState::Aborting,
        Some(TerminationDetail::Aborted(AbortCause::PeerTaskFailed)),
    );
    assert_eq!(stage_state(), (StatementStageState::Aborting, false));
    let failure = TaskFailure::new(
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(
                NonZeroU16::new(u16::MAX).unwrap(),
                NonZeroU16::new(1).unwrap(),
            ),
        ),
        SafeDetail::new("original task failure").unwrap(),
    );
    observe(
        peer,
        4,
        TaskState::Failed,
        Some(TerminationDetail::Failed(failure)),
    );
    assert_eq!(stage_state(), (StatementStageState::Failed, true));

    writer
        .close_local_observation(first.query_execution_id())
        .unwrap();
    let conclusion = ClientQueryConclusion::Failed(USER_CANCELED);
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, conclusion.clone(), fixture.at(4)),
        Some(conclusion)
    );
    assert_eq!(stage_state(), (StatementStageState::Failed, true));
}

#[test]
fn success_compatible_task_cancellation_preserves_the_actual_stage_state() {
    use novarocks_execution_types::{CancelReason, TerminationDetail};

    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let first = task(1, 1, 1, backend);
    let peer = task(1, 1, 2, backend);
    writer
        .register_attempt(first, one_stage(&[first, peer], true), true, None)
        .unwrap();
    writer
        .observe_status(
            TaskStatus::try_new(
                first,
                TaskStatusVersion::new(2).unwrap(),
                TaskState::Flushing,
                None,
                TaskOutputFacts::default(),
            )
            .unwrap(),
        )
        .unwrap();
    let canceled = TaskStatus::try_new(
        peer,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Canceled,
        Some(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        TaskOutputFacts::default(),
    )
    .unwrap();
    assert!(canceled.is_success_compatible_terminal());
    writer.observe_status(canceled).unwrap();

    let stage_state = || {
        let graph = registration.execution_snapshot().output_stage.unwrap();
        let stage = &graph.stages[graph.root];
        (stage.state, stage.done)
    };
    assert_eq!(stage_state(), (StatementStageState::Flushing, false));
    writer
        .observe_status(
            TaskStatus::try_new(
                first,
                TaskStatusVersion::new(3).unwrap(),
                TaskState::Finished,
                None,
                TaskOutputFacts::new(true),
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(stage_state(), (StatementStageState::Canceled, true));
}

#[tokio::test]
async fn success_waits_for_receipt_and_combines_actual_replacement_work_once() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let first = task(1, 1, 1, backend);
    let replacement = task(2, 1, 1, backend);
    writer
        .register_attempt(first, one_stage(&[first], true), true, None)
        .unwrap();
    writer
        .observe_status(terminal(first, counters(10, 100)))
        .unwrap();
    let old_final = convergence(first, counters(10, 100));
    writer.observe_convergence(old_final).unwrap();
    writer.observe_convergence(old_final).unwrap();

    writer
        .register_attempt(replacement, one_stage(&[replacement], false), true, None)
        .unwrap();
    writer
        .observe_status(terminal(replacement, counters(11, 220)))
        .unwrap();
    // Original Worker stop/fencing can reach FE before its retained Task
    // receipt. The original observation still has a publisher.
    writer
        .close_attempt(
            replacement.query_execution_id(),
            Arc::new(AttemptConvergenceClosure::Evidence(vec![(
                ParticipationRef::new(
                    replacement.query_execution_id(),
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                    backend,
                ),
                AttemptParticipationConvergence::WorkerStoppedAndParticipationFenced,
            )])),
        )
        .unwrap();
    let running = registration.execution_snapshot();
    assert_eq!(running.nodes, Some(1));
    assert_eq!(running.counters.processed_rows, Some(320));
    assert_eq!(running.counters.physical_input_bytes, Some(21 << 20));

    assert_eq!(
        fixture.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(4)
        ),
        Some(ClientQueryConclusion::Finished)
    );
    let page = registration.finished_execution_snapshot();
    tokio::pin!(page);
    assert!(
        futures::poll!(page.as_mut()).is_pending(),
        "terminal TaskStatus does not seal counters"
    );

    writer
        .observe_convergence(convergence(replacement, counters(12, 220)))
        .unwrap();
    let page = page.await.unwrap();
    assert_eq!(page.nodes, Some(1));
    assert_eq!(page.counters.total_drivers, Some(2));
    assert_eq!(page.counters.physical_input_bytes, Some(22 << 20));
    assert_eq!(
        page.counters.processed_rows,
        Some(100),
        "terminal query rows come from scan stages"
    );
    assert_eq!(page.scheduled, Some(true));
    let stage = page.output_stage.unwrap();
    assert_eq!(stage.stages[stage.root].stage_id, "2.1");
    assert_eq!(stage.stages[stage.root].counters.processed_rows, Some(220));
    assert_eq!(
        writer.register_attempt(
            task(3, 1, 1, backend),
            one_stage(&[task(3, 1, 1, backend)], true),
            true,
            None
        ),
        Err(StatementExecutionError::RegistrationClosed)
    );
}

#[tokio::test]
async fn error_snapshot_preserves_exact_nodes_without_waiting_for_writer_exit() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let writing = task(1, 1, 1, backend);
    let unresolved = task(1, 1, 2, backend);
    writer
        .register_attempt(writing, one_stage(&[writing, unresolved], true), true, None)
        .unwrap();
    writer
        .observe_status(terminal(writing, counters(5, 15)))
        .unwrap();

    let original = ClientQueryConclusion::Failed(ABANDONED_QUERY);
    assert_eq!(
        fixture
            .service
            .settle_client_query(&registration, original.clone(), fixture.at(4)),
        Some(original)
    );
    let page = registration.execution_snapshot();
    assert_eq!(
        page.nodes,
        Some(1),
        "uncertainty on a known BE cannot increase nodes"
    );
    assert_eq!(page.counters.physical_input_bytes, None);
    assert!(registration.finished_execution_snapshot().await.is_none());
    registration.release_execution_delivery();

    writer.reject_create(unresolved).unwrap();
    let late = convergence(writing, counters(6, 15));
    writer.observe_convergence(late).unwrap();
    assert_eq!(registration.observed_task_convergence(writing), Some(late));
    let unchanged = registration.execution_snapshot();
    assert_eq!(unchanged.nodes, page.nodes);
    assert_eq!(unchanged.counters, page.counters);
    assert_eq!(
        unchanged.output_stage.unwrap().stages[0]
            .counters
            .physical_input_bytes,
        None
    );
    drop(writer);
    assert_eq!(registration.observed_task_convergence(writing), None);
}

#[tokio::test]
async fn successful_observation_closure_preserves_missing_fields_and_known_zero() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let prepared = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let rejected = task(
        1,
        1,
        2,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let without_io_measurement = task(
        1,
        1,
        3,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    writer
        .register_attempt(
            prepared,
            one_stage(&[prepared, rejected, without_io_measurement], true),
            true,
            None,
        )
        .unwrap();
    assert_eq!(registration.execution_snapshot().nodes, None);
    writer.reject_create(rejected).unwrap();
    writer
        .observe_convergence(convergence(prepared, TaskExecutionCounters::no_work()))
        .unwrap();
    writer
        .observe_convergence(convergence(
            without_io_measurement,
            TaskExecutionCounters {
                physical_input_bytes: None,
                ..TaskExecutionCounters::no_work()
            },
        ))
        .unwrap();
    writer
        .close_attempt(
            prepared.query_execution_id(),
            Arc::new(AttemptConvergenceClosure::RemoteTrackingEnded {
                exact_participations: Arc::from([]),
            }),
        )
        .unwrap();
    fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Finished,
        fixture.at(4),
    );

    let page = registration.finished_execution_snapshot().await.unwrap();
    assert_eq!(page.nodes, Some(2));
    assert_eq!(page.counters.total_drivers, Some(0));
    assert_eq!(page.counters.physical_input_bytes, None);
    assert_eq!(page.counters.physical_written_bytes, Some(0));
    assert_eq!(page.scheduled, None);
    assert!(
        page.output_stage.is_none(),
        "receipt alone carried no stage status"
    );
}

#[tokio::test(start_paused = true)]
async fn expiry_uses_the_existing_observation_deadline_after_success_settlement() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let lost = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let original_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    writer
        .register_attempt(
            lost,
            one_stage(&[lost], true),
            true,
            Some(original_deadline.into_std()),
        )
        .unwrap();
    writer
        .observe_status(terminal(lost, counters(2, 16)))
        .unwrap();

    tokio::time::advance(Duration::from_secs(4)).await;
    fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Finished,
        fixture.at(4),
    );
    let page = registration.finished_execution_snapshot();
    tokio::pin!(page);
    assert!(futures::poll!(page.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    let snapshot = page.await.unwrap();
    assert_eq!(tokio::time::Instant::now(), original_deadline);
    assert_eq!(snapshot.nodes, Some(1));
    assert_eq!(snapshot.counters.physical_input_bytes, None);
}

#[tokio::test]
async fn installed_attempt_without_retention_keeps_success_and_omits_unavailable_stats() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let earlier = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    writer
        .register_attempt(earlier, one_stage(&[earlier], true), true, None)
        .unwrap();
    writer
        .observe_status(terminal(earlier, counters(10, 100)))
        .unwrap();
    writer
        .observe_convergence(convergence(earlier, counters(10, 100)))
        .unwrap();
    assert!(registration.execution_snapshot().output_stage.is_some());

    // The final output graph installed despite declining the observed backing.
    writer.note_unobserved_attempt(true);
    assert_eq!(
        fixture.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(4)
        ),
        Some(ClientQueryConclusion::Finished)
    );
    let snapshot = registration.finished_execution_snapshot();
    tokio::pin!(snapshot);
    let std::task::Poll::Ready(Some(snapshot)) = futures::poll!(snapshot.as_mut()) else {
        panic!("unavailable statistics must not add a wait to successful delivery");
    };
    assert_eq!(snapshot.nodes, None);
    assert_eq!(snapshot.scheduled, None);
    assert_eq!(snapshot.counters, TaskExecutionCounters::default());
    assert!(snapshot.output_stage.is_none());
}

#[tokio::test]
async fn administrator_can_win_before_client_success_and_read_the_original_error_cut() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let writing = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    writer
        .register_attempt(writing, one_stage(&[writing], true), true, None)
        .unwrap();
    writer
        .observe_status(terminal(writing, counters(8, 64)))
        .unwrap();

    let receipt = fixture
        .service
        .kill_client_query(
            fixture.requester("root"),
            registration.id().as_str(),
            Some("original administrative cancellation"),
            fixture.at(3),
        )
        .unwrap();
    assert_eq!(
        receipt.cut(),
        ManagementCancellationCut::Statement(statement.token())
    );
    assert_eq!(
        fixture.service.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(4)
        ),
        Some(ClientQueryConclusion::AdministrativelyKilled(receipt))
    );
    assert!(registration.finished_execution_snapshot().await.is_none());
    let page = registration.execution_snapshot();
    assert_eq!(page.nodes, Some(1));
    assert_eq!(page.counters.physical_written_bytes, None);

    let last = convergence(
        writing,
        TaskExecutionCounters {
            physical_written_bytes: Some(32_768),
            ..counters(8, 64)
        },
    );
    writer.observe_convergence(last).unwrap();
    assert_eq!(registration.observed_task_convergence(writing), Some(last));
    assert_eq!(
        registration
            .execution_snapshot()
            .counters
            .physical_written_bytes,
        None
    );
}

#[test]
fn refusal_before_original_startup_release_proves_no_worker_work() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let task = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    writer
        .register_attempt(task, one_stage(&[task], true), true, None)
        .unwrap();
    writer
        .close_unstarted_attempt(task.query_execution_id())
        .unwrap();
    fixture
        .service
        .settle_client_query(&registration, user_canceled(), fixture.at(3));
    let page = registration.execution_snapshot();
    assert_eq!(page.nodes, Some(0));
    assert_eq!(page.scheduled, Some(false));
    assert_eq!(page.counters, TaskExecutionCounters::no_work());
    assert!(page.output_stage.is_none());
}
