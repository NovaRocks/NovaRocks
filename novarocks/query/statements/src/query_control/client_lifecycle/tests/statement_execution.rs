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
use novarocks_coordination_types::{
    AttemptConvergenceClosure, AttemptNodeExecutionConvergence, CounterObservation,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    NodeExecutionRef, TaskExecutionCounters, TaskFinalCounters, TaskIdentity, TaskOutputFacts,
    TaskState, TaskStatus, TaskStatusVersion, TaskStopVersion,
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

fn publish_stop(
    writer: &StatementExecutionWriter,
    stop: TaskFinalCounters,
) -> Result<(), StatementExecutionError> {
    writer.observe_counter(
        stop.identity().query_execution_id(),
        &CounterObservation::Stopped(stop),
    )
}

fn stopped(task: TaskIdentity, counters: TaskExecutionCounters) -> TaskFinalCounters {
    TaskFinalCounters::actual_stopped(task, TaskStopVersion::FIRST, counters)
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
        fragment: 0,
        number: 0,
        tasks: tasks.into(),
        upstream: Box::new([]),
        table_scan,
    }]
}

#[test]
fn history_adopts_open_diagnostics_then_prunes_the_finalized_output_stage() {
    use novarocks_execution_types::{FinalTaskInfo, FinalTaskInfoKey};
    use novarocks_query_results::ResultWindowClass;

    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(10),
        ..Default::default()
    }));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let workload =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();

    workload.admission.open();
    let statement = fixture
        .service
        .begin_governed_statement_with_result(
            session.token(),
            &workload.clone(),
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
                    fragment: 0,
                    number: 1,
                    tasks: Box::new([upstream]),
                    upstream: Box::default(),
                    table_scan: false,
                },
                StatementStagePlan {
                    stage: root.stage_id(),
                    fragment: 1,
                    number: 0,
                    tasks: Box::new([root]),
                    upstream: Box::new([upstream.stage_id()]),
                    table_scan: true,
                },
            ],
            true,
            None,
            window.track_payload_bytes(bytes).unwrap(),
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
    publish_stop(&writer, stopped(upstream, upstream_counters)).unwrap();
    writer
        .observe_missing_task_info(upstream, StatementDetailMissingReason::Unavailable)
        .unwrap();

    let settle = fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Failed(USER_CANCELED),
        fixture.at(4),
    );
    assert_eq!(settle, Some(ClientQueryConclusion::Failed(USER_CANCELED)));
    registration.retain_public_failure(USER_CANCELED, "original public message");
    assert_eq!(
        window.retained_payload_bytes(),
        0,
        "settlement releases the active result window"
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
    // The page reads the current output alone and learns whether to ask again.
    let page = |at| {
        fixture
            .service
            .describe_query_output(
                &description::find(&fixture, &registration, at),
                fixture.at(at),
            )
            .unwrap()
    };
    let request_pruned = detail(true, 5);
    assert!(request_pruned.pruned);
    assert_eq!(request_pruned.attempts[0].stages[0].output_number, 0);
    drop(request_pruned);
    let original = detail(false, 5);
    assert_eq!(
        original.failure_message.as_ref().unwrap().as_str(),
        "original public message"
    );
    assert!(!original.pruned);
    assert_eq!(original.attempts.len(), 1);
    let full_stages = &original.attempts[0].stages;
    assert_eq!(
        (full_stages[0].id, full_stages[0].output_number),
        (root.stage_id(), 0)
    );
    assert_eq!(
        (full_stages[1].id, full_stages[1].output_number),
        (upstream.stage_id(), 1)
    );
    assert_eq!(full_stages[0].upstream.as_ref(), &[upstream.stage_id()]);
    let stop = stopped(root, final_counters);
    publish_stop(&writer, stop).unwrap();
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
    let (query, output) = page(5);
    assert!(!query.finalized && !query.pruned);
    assert_eq!(output.unwrap().root, root.stage_id());
    let info = Arc::new(FinalTaskInfo::new(
        FinalTaskInfoKey::new(root, stop.version()),
        Vec::new(),
        false,
    ));
    writer.observe_final_task_info(Arc::clone(&info)).unwrap();
    let ready = detail(false, 6);
    let profile = &ready.attempts[0].stages[0].tasks[0].operators;
    assert!(
        matches!(profile, StatementDetailOperators::Available(backing) if Arc::ptr_eq(backing, &info))
    );
    let (query, output) = page(6);
    assert!(query.finalized && output.is_some());
    drop(output);
    let backing = Arc::downgrade(&info);
    assert_eq!(
        fixture
            .service
            .evict_client_query_history(fixture.at(6).monotonic)
            .rows,
        1
    );
    assert_eq!(
        original
            .execution
            .output_stage
            .as_ref()
            .unwrap()
            .stages
            .len(),
        2
    );
    let pruned = detail(false, 7);
    assert_eq!(pruned.observation.error, Some(USER_CANCELED));
    assert!(pruned.failure_message.is_none());
    assert!(pruned.pruned);
    assert!(!pruned.storage_unavailable);
    assert!(pruned.attempts.is_empty());
    let (query, output) = page(7);
    assert!(query.finalized && query.pruned && output.is_none());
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
    assert_eq!(
        backing.strong_count(),
        1,
        "the full detail still owns the profile"
    );
    registration.release_execution_delivery();
    drop(original);
    drop(pruned);
    drop(registration);
    drop(writer);
    assert_eq!(backing.strong_count(), 1);
    drop(ready);
    assert!(backing.upgrade().is_none());
}

#[test]
fn closing_operator_details_concludes_only_tasks_without_a_result() {
    use StatementDetailMissingReason as Missing;
    use novarocks_execution_types::{FinalTaskInfo, FinalTaskInfoKey};
    use novarocks_query_results::ResultWindowClass;

    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let workload =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    workload.admission.open();
    let statement = fixture
        .service
        .begin_governed_statement_with_result(
            session.token(),
            &workload.clone(),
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
    let read = task(1, 1, 1, backend);
    let failed = task(1, 1, 2, backend);
    let stopped_only = task(1, 1, 3, backend);
    let running = task(1, 1, 4, backend);
    let never_taken = task(1, 1, 5, backend);
    let attempt = read.query_execution_id();
    // An attempt that was never registered has nothing to conclude.
    writer.close_operator_details(attempt);
    let bytes = StatementExecutionWriter::attempt_retention_bytes(1, [(5, 0)]).unwrap();
    writer
        .register_retained_attempt(
            read,
            one_stage(&[read, failed, stopped_only, running, never_taken], true),
            true,
            None,
            window.track_payload_bytes(bytes).unwrap(),
        )
        .unwrap();
    let observe = |fact| writer.observe_counter(attempt, &fact).unwrap();
    observe(CounterObservation::Expected(
        [read, failed, stopped_only, running].into(),
    ));
    let work = TaskExecutionCounters::no_work();
    for task in [read, failed, stopped_only] {
        observe(CounterObservation::Stopped(stopped(task, work)));
    }
    let info = |task| {
        let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
        Arc::new(FinalTaskInfo::new(key, Vec::new(), false))
    };
    let original = info(read);
    writer.observe_final_task_info(original.clone()).unwrap();
    writer
        .observe_missing_task_info(failed, Missing::StorageUnavailable)
        .unwrap();
    let operators = || {
        let ClientQueryDetailLookup::Found(detail) = fixture.service.observe_client_query_detail(
            "root",
            registration.id().as_str(),
            false,
            fixture.at(1),
        ) else {
            panic!("the live query is visible")
        };
        detail.attempts[0].stages[0]
            .tasks
            .iter()
            .map(|row| (row.identity, row.operators.clone()))
            .collect::<Vec<_>>()
    };
    let assert_missing = |expected: [(TaskIdentity, Missing); 4]| {
        let rows = operators();
        assert_eq!(rows.len(), 5);
        assert!(rows.iter().any(|(task, row)| *task == read
            && matches!(row, StatementDetailOperators::Available(info) if Arc::ptr_eq(info, &original))));
        for (task, reason) in expected {
            assert!(
                rows.iter().any(|(row, operators)| *row == task
                    && matches!(operators, StatementDetailOperators::Missing(found) if *found == reason)),
                "{task}: {reason:?}"
            );
        }
    };
    assert_missing([
        (failed, Missing::StorageUnavailable),
        (stopped_only, Missing::Pending),
        (running, Missing::Pending),
        (never_taken, Missing::Unavailable),
    ]);
    let concluded = [
        (failed, Missing::StorageUnavailable),
        (stopped_only, Missing::Lost),
        (running, Missing::Lost),
        (never_taken, Missing::Unavailable),
    ];
    writer.close_operator_details(attempt);
    assert_missing(concluded);
    writer.close_operator_details(attempt);
    assert_missing(concluded);

    observe(CounterObservation::Stopped(stopped(running, work)));
    writer.observe_final_task_info(info(running)).unwrap();
    writer.observe_final_task_info(info(stopped_only)).unwrap();
    writer
        .observe_missing_task_info(running, Missing::Unavailable)
        .unwrap();
    assert_missing(concluded);
}

#[test]
fn local_memory_history_retains_only_the_authorized_original_public_message() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(5),
        ..Default::default()
    }));
    let failure = ClientQueryFailure {
        code: 131079,
        name: "EXCEEDED_LOCAL_MEMORY_LIMIT",
        error_type: "INSUFFICIENT_RESOURCES",
    };
    let query = "Query exceeded per-node memory limit of 100kB [Allocated: 90kB, Delta: 20kB]";
    let process =
        "Worker process reached its memory limit of 16GB (jemalloc resident after purge 17GB)";
    for (original, late) in [(query, process), (process, query)] {
        let registration = fixture.post(None);
        let id = registration.id().as_str();
        let conclusion = ClientQueryConclusion::Failed(failure);
        assert_eq!(
            fixture
                .service
                .settle_client_query(&registration, conclusion.clone(), fixture.at(1)),
            Some(conclusion)
        );
        registration.retain_public_failure(failure, original);
        registration.retain_public_failure(failure, late);
        let read = |user, pruned, at| {
            fixture
                .service
                .visible_query_detail(&restricted(user), id, pruned, fixture.at(at))
                .now_or_never()
                .unwrap()
                .unwrap()
        };
        assert!(matches!(
            read("guest", false, 2),
            ClientQueryDetailLookup::Forbidden
        ));
        for pruned in [false, true] {
            let ClientQueryDetailLookup::Found(row) = read("monitor", pruned, 2) else {
                panic!("authorized reader lost the original detail");
            };
            assert_eq!(row.observation.error, Some(failure));
            assert_eq!(
                row.failure_message.as_ref().map(ClientQueryText::as_str),
                (!pruned).then_some(original)
            );
        }
        let expired = fixture
            .service
            .evict_client_query_history(fixture.at(6).monotonic);
        assert_eq!(expired.rows, 0);
        assert!(matches!(
            read("root", false, 7),
            ClientQueryDetailLookup::Missing
        ));
        assert_eq!(
            fixture
                .service
                .client_query_history_status()
                .unwrap()
                .failure_messages
                .backings,
            0
        );
    }
}

#[test]
fn query_memory_uses_accepted_task_versions_across_attempts_and_history() {
    use novarocks_execution_types::{
        SafeDetail, TaskFailure, TaskResourceFacts, TerminationDetail,
        failure::{FailureClass, FailureFact, FailureReason},
    };
    use std::num::NonZeroU16;

    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(20),
        ..Default::default()
    }));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let a = task(1, 1, 1, backend);
    let b = task(2, 1, 1, backend);
    let stats = || registration.execution_snapshot().memory;
    assert_eq!(stats(), StatementMemoryStatistics::no_work());
    for identity in [a, b] {
        writer
            .register_attempt(identity, one_stage(&[identity], false), true, None)
            .unwrap();
    }
    assert_eq!(stats(), StatementMemoryStatistics::default());

    let resources = |current: Option<u64>, peak, cumulative| {
        let facts = TaskResourceFacts::empty().with_peak_memory_reservation_bytes(peak);
        let facts = match current {
            Some(current) => facts.with_memory_reservation_bytes(current),
            None => facts,
        };
        facts
            .try_with_cumulative_user_memory_byte_millis(cumulative)
            .unwrap()
    };
    let running = |task, version, current, peak, cumulative| {
        TaskStatus::try_new(
            task,
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::default(),
        )
        .unwrap()
        .with_resources(resources(current, peak, cumulative))
    };
    let observe = |status: TaskStatus| StatementTaskObservation {
        identity: status.identity(),
        acceptance: None,
        status: Some(Arc::new(status)),
    };
    let a1 = running(a, 1, Some(8), 8, 0.0);
    let b1 = running(b, 1, Some(0), 0, 0.0);
    writer
        .observe_tasks(vec![observe(a1.clone()), observe(b1.clone())])
        .unwrap();
    assert_eq!(stats().user_reservation_bytes, Some(8));

    // B grows from 0 to 4 bytes over 2 ms, contributing 4 byte-ms.
    let b2 = running(b, 2, Some(4), 4, 4.0);
    writer.observe_status(b2.clone()).unwrap();
    let overlap = stats();
    assert_eq!(overlap.user_reservation_bytes, Some(12));
    assert_eq!(overlap.peak_user_reservation_bytes, Some(12));
    assert_eq!(overlap.peak_task_user_memory_bytes, Some(8));
    assert_eq!(overlap.cumulative_user_memory_byte_millis, Some(4.0));
    writer
        .observe_tasks(vec![observe(a1), observe(b1)])
        .unwrap();
    writer.observe_status(b2).unwrap();
    let conflict = writer.observe_tasks(vec![
        observe(running(a, 2, Some(99), 99, 99.0)),
        observe(running(b, 2, Some(6), 6, 6.0)),
    ]);
    assert_eq!(conflict, Err(StatementExecutionError::ConflictingStatus(b)));
    assert_eq!(stats(), overlap);

    // A drops from 8 to 0 bytes by its terminal sample at 3 ms.
    let failure = TaskFailure::new(
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(NonZeroU16::MAX, NonZeroU16::MIN),
        ),
        SafeDetail::new("original task failure").unwrap(),
    );
    writer
        .observe_status(
            TaskStatus::try_new(
                a,
                TaskStatusVersion::new(3).unwrap(),
                TaskState::Failed,
                Some(TerminationDetail::Failed(failure)),
                TaskOutputFacts::default(),
            )
            .unwrap()
            .with_resources(resources(Some(0), 8, 12.0)),
        )
        .unwrap();
    assert_eq!(stats().user_reservation_bytes, Some(4));
    assert_eq!(stats().cumulative_user_memory_byte_millis, Some(16.0));
    assert_eq!(
        stats().failed_cumulative_user_memory_byte_millis,
        Some(12.0)
    );

    // A missing current measurement makes the query current unknown.
    writer.observe_status(running(b, 3, None, 4, 4.0)).unwrap();
    assert_eq!(stats().user_reservation_bytes, None);
    assert_eq!(stats().peak_user_reservation_bytes, Some(12));

    // A coalesced version retains B's 30 byte-ms through t=6:
    // 4 from the first interval and (4 + 9) / 2 * 4 from the second.
    writer
        .observe_status(running(b, 7, Some(9), 9, 30.0))
        .unwrap();
    let expected = StatementMemoryStatistics {
        user_reservation_bytes: Some(9),
        peak_user_reservation_bytes: Some(12),
        peak_task_user_memory_bytes: Some(9),
        cumulative_user_memory_byte_millis: Some(42.0),
        failed_cumulative_user_memory_byte_millis: Some(12.0),
    };
    assert_eq!(stats(), expected);
    fixture
        .service
        .settle_client_query(
            &registration,
            ClientQueryConclusion::Failed(USER_CANCELED),
            fixture.at(8),
        )
        .unwrap();

    // A late status and later retirement leave the original terminal cut intact.
    writer
        .observe_status(
            TaskStatus::try_new(
                b,
                TaskStatusVersion::new(8).unwrap(),
                TaskState::Finished,
                None,
                TaskOutputFacts::new(true),
            )
            .unwrap()
            .with_resources(resources(Some(19), 19, 50.0)),
        )
        .unwrap();
    for identity in [a, b] {
        publish_stop(&writer, stopped(identity, TaskExecutionCounters::no_work())).unwrap();
        writer
            .observe_missing_task_info(identity, StatementDetailMissingReason::Unavailable)
            .unwrap();
    }
    let detail = |pruned| {
        let ClientQueryDetailLookup::Found(detail) = fixture.service.observe_client_query_detail(
            "root",
            registration.id().as_str(),
            pruned,
            fixture.at(10),
        ) else {
            panic!("settlement retained the original history row");
        };
        detail
    };
    assert_eq!(stats(), expected);
    assert_eq!(detail(false).execution.memory, expected);
    assert_eq!(detail(true).execution.memory, expected);
    fixture
        .service
        .evict_client_query_history(fixture.at(10).monotonic);
    let compact = detail(false);
    assert!(compact.pruned);
    assert!(compact.attempts.is_empty());
    assert_eq!(compact.execution.memory, expected);
}

#[test]
fn stage_reports_an_abort_and_keeps_a_known_failure_while_peers_exit() {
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

    observe(first, 2, TaskState::Running, None);
    observe(peer, 2, TaskState::Running, None);
    assert_eq!(stage_state(), (StatementStageState::Running, false));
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
        3,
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
                TaskState::Running,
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
    assert_eq!(stage_state(), (StatementStageState::Running, false));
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
    let old_final = stopped(first, counters(10, 100));
    publish_stop(&writer, old_final).unwrap();
    publish_stop(&writer, old_final).unwrap();

    writer
        .register_attempt(replacement, one_stage(&[replacement], false), true, None)
        .unwrap();
    writer
        .observe_status(terminal(replacement, counters(11, 220)))
        .unwrap();
    // A closure acknowledgment is independent of the Task stop version.
    writer
        .close_attempt(
            replacement.query_execution_id(),
            Arc::new(AttemptConvergenceClosure::Evidence(vec![(
                NodeExecutionRef::new(
                    replacement.query_execution_id(),
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                    backend,
                ),
                AttemptNodeExecutionConvergence::ClosureAcknowledged,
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

    publish_stop(&writer, stopped(replacement, counters(12, 220))).unwrap();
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
    assert_eq!(stage.stages[stage.root].stage_id, "1");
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

    let graph = writing.query_execution_id();
    writer
        .observe_counter(
            graph,
            &CounterObservation::Expected(vec![writing, unresolved].into()),
        )
        .unwrap();
    writer.reject_create(unresolved).unwrap();
    {
        let closed = writer.counter_observation_closed(graph);
        tokio::pin!(closed);
        assert!(futures::poll!(closed.as_mut()).is_pending());
    }
    let late = stopped(writing, counters(6, 15));
    publish_stop(&writer, late).unwrap();
    assert_eq!(
        registration.observed_task_final_counters(writing),
        Some(late)
    );
    assert!(futures::poll!(Box::pin(writer.counter_observation_closed(graph))).is_ready());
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
    assert_eq!(registration.observed_task_final_counters(writing), None);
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
    publish_stop(&writer, stopped(prepared, TaskExecutionCounters::no_work())).unwrap();
    publish_stop(
        &writer,
        stopped(
            without_io_measurement,
            TaskExecutionCounters {
                physical_input_bytes: None,
                ..TaskExecutionCounters::no_work()
            },
        ),
    )
    .unwrap();
    writer
        .close_attempt(
            prepared.query_execution_id(),
            Arc::new(AttemptConvergenceClosure::RemoteTrackingEnded {
                resolved: Default::default(),
                exact_node_executions: Arc::from([]),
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
        "stop counters alone carry no stage status"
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
    publish_stop(&writer, stopped(earlier, counters(10, 100))).unwrap();
    assert!(registration.execution_snapshot().output_stage.is_some());

    // The final output graph installed despite declining the observed backing.
    let last = task(2, 1, 1, earlier.worker_process_id());
    writer.note_unobserved_attempt(
        last.query_execution_id(),
        RefusedStages::output(&one_stage(&[last], true)),
    );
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
        Some(ClientQueryConclusion::ManagementCancellation(receipt))
    );
    assert!(registration.finished_execution_snapshot().await.is_none());
    let page = registration.execution_snapshot();
    assert_eq!(page.nodes, Some(1));
    assert_eq!(page.counters.physical_written_bytes, None);

    let last = stopped(
        writing,
        TaskExecutionCounters {
            physical_written_bytes: Some(32_768),
            ..counters(8, 64)
        },
    );
    publish_stop(&writer, last).unwrap();
    assert_eq!(
        registration.observed_task_final_counters(writing),
        Some(last)
    );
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

// The private fixture registers original and auxiliary graphs without a live
// transport. The writer still validates every identity and stop version.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn expected_contributors_include_auxiliary_work_and_only_proven_exclusions() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let root = task(1, 1, 1, backend);
    let auxiliary = task(2, 1, 1, backend);
    let uncertain = task(2, 1, 2, backend);
    let unsent = task(2, 1, 3, backend);
    writer
        .register_attempt(root, one_stage(&[root], true), true, None)
        .unwrap();
    writer
        .register_attempt(
            auxiliary,
            one_stage(&[auxiliary, uncertain, unsent], true),
            false,
            None,
        )
        .unwrap();
    let graph = auxiliary.query_execution_id();
    let root_stop = stopped(root, counters(11, 10));
    assert_eq!(
        writer.observe_counter(graph, &CounterObservation::Stopped(root_stop)),
        Err(StatementExecutionError::UnknownTask(root))
    );
    publish_stop(&writer, root_stop).unwrap();
    let root_closed = writer.counter_observation_closed(root.query_execution_id());
    tokio::pin!(root_closed);
    assert!(futures::poll!(root_closed.as_mut()).is_pending());
    let conflict = TaskFinalCounters::actual_stopped(
        root,
        TaskStopVersion::FIRST.next().unwrap(),
        counters(12, 10),
    );
    assert_eq!(
        publish_stop(&writer, conflict),
        Err(StatementExecutionError::ConflictingFinalCounters(root))
    );
    writer
        .observe_counter(
            root.query_execution_id(),
            &CounterObservation::Expected(Arc::from([root])),
        )
        .unwrap();
    assert!(futures::poll!(root_closed.as_mut()).is_ready());
    let expected = CounterObservation::Expected(Arc::from([auxiliary, uncertain]));
    writer.observe_counter(graph, &expected).unwrap();
    assert_eq!(
        writer.observe_counter(graph, &CounterObservation::Expected(Arc::from([auxiliary]))),
        Err(StatementExecutionError::ConflictingClosure(graph))
    );
    writer
        .observe_status(terminal(auxiliary, counters(10, 100)))
        .unwrap();
    assert_eq!(
        registration
            .execution_snapshot()
            .counters
            .physical_input_bytes,
        None
    );
    fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Finished,
        fixture.at(1),
    );
    let finished = registration.finished_execution_snapshot();
    let closed = writer.counter_observation_closed(graph);
    tokio::pin!(finished, closed);
    publish_stop(&writer, stopped(auxiliary, counters(11, 110))).unwrap();
    assert!(futures::poll!(finished.as_mut()).is_pending());
    assert!(futures::poll!(closed.as_mut()).is_pending());
    writer
        .observe_counter(graph, &CounterObservation::NotTaken(uncertain))
        .unwrap();
    writer.observe_counter(graph, &expected).unwrap();
    let snapshot = finished.await.unwrap();
    assert_eq!(snapshot.counters.physical_input_bytes, Some(22 << 20));
    assert_eq!(snapshot.counters.processed_rows, Some(120));
    assert!(futures::poll!(closed.as_mut()).is_ready());
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn remote_cleanup_exhaustion_does_not_end_the_counter_window() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let root = task(1, 1, 1, backend);
    let lost = task(1, 1, 2, backend);
    let graph = root.query_execution_id();
    writer
        .register_attempt(root, one_stage(&[root, lost], true), true, None)
        .unwrap();
    writer
        .observe_counter(graph, &CounterObservation::Unavailable(lost))
        .unwrap();
    writer
        .observe_counter(
            graph,
            &CounterObservation::Expected(Arc::from([root, lost])),
        )
        .unwrap();
    writer
        .close_attempt(
            graph,
            Arc::new(AttemptConvergenceClosure::RemoteTrackingEnded {
                resolved: Default::default(),
                exact_node_executions: Arc::from([NodeExecutionRef::new(
                    graph,
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                    backend,
                )]),
            }),
        )
        .unwrap();
    fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Finished,
        fixture.at(2),
    );
    let page = registration.finished_execution_snapshot();
    tokio::pin!(page);
    assert!(futures::poll!(page.as_mut()).is_pending());
    let now = tokio::time::Instant::now();
    publish_stop(&writer, stopped(root, counters(22, 10))).unwrap();
    let snapshot = page.await.unwrap();
    assert_eq!(tokio::time::Instant::now(), now);
    assert_eq!(snapshot.counters.physical_input_bytes, None);
    assert_eq!(snapshot.counters.processed_rows, None);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn first_poll_after_settlement_cannot_extend_the_original_window() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let root = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    writer
        .register_attempt(root, one_stage(&[root], true), true, None)
        .unwrap();
    writer
        .observe_status(terminal(root, counters(21, 10)))
        .unwrap();
    fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Finished,
        fixture.at(2),
    );
    tokio::time::advance(fixture.service.termination_timeout()).await;
    let late = stopped(root, counters(22, 10));
    publish_stop(&writer, late).unwrap();
    assert_eq!(registration.observed_task_final_counters(root), Some(late));
    let page = registration.finished_execution_snapshot().await.unwrap();
    assert_eq!(page.counters.physical_input_bytes, None);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn replacement_ends_only_the_matching_process_observation() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let replaced = task(
        1,
        1,
        1,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let live = task(
        1,
        1,
        2,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let graph = live.query_execution_id();
    writer
        .register_attempt(live, one_stage(&[replaced, live], true), true, None)
        .unwrap();
    writer
        .observe_counter(
            graph,
            &CounterObservation::Expected(Arc::from([live, replaced])),
        )
        .unwrap();
    let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
    let evidence = |execution| {
        Arc::new(AttemptConvergenceClosure::Evidence(vec![
            (
                NodeExecutionRef::new(execution, coordinator, replaced.worker_process_id()),
                AttemptNodeExecutionConvergence::WorkerProcessReplaced,
            ),
            (
                NodeExecutionRef::new(execution, coordinator, live.worker_process_id()),
                AttemptNodeExecutionConvergence::ClosureAcknowledged,
            ),
        ]))
    };
    let other = task(2, 1, 1, replaced.worker_process_id()).query_execution_id();
    assert_eq!(
        writer.close_attempt(graph, evidence(other)),
        Err(StatementExecutionError::ConflictingClosure(graph))
    );
    writer.close_attempt(graph, evidence(graph)).unwrap();
    fixture.service.settle_client_query(
        &registration,
        ClientQueryConclusion::Finished,
        fixture.at(1),
    );
    let page = registration.finished_execution_snapshot();
    tokio::pin!(page);
    assert!(futures::poll!(page.as_mut()).is_pending());
    let now = tokio::time::Instant::now();
    publish_stop(&writer, stopped(live, counters(22, 110))).unwrap();
    let snapshot = page.await.unwrap();
    assert_eq!(tokio::time::Instant::now(), now);
    assert_eq!(snapshot.counters.physical_input_bytes, None);
    assert_eq!(snapshot.nodes, None);
}

#[tokio::test(start_paused = true)]
async fn deadline_returns_only_the_usage_already_observed_on_the_original_statement() {
    use crate::statement_usage::StatementUsage;
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture
        .service
        .begin_queued_governed_query_statement(
            session.token(),
            &fixture.workload,
            Some(tokio::time::Instant::now() + Duration::from_secs(5)),
            Some(5000),
            None,
        )
        .await
        .unwrap();
    let decision = statement.decision();
    let (sender, received) = std::sync::mpsc::channel();
    decision.observe_permit_return(move |value| sender.send(value).unwrap());
    let writer = decision.usage_writer();
    let reader = decision.usage_reader();
    writer.add(28_000_000, 18 << 20);
    // This fixture has no service deadline loop. Let due() observe the
    // original expired deadline on its first poll.
    tokio::time::advance(Duration::from_secs(5)).await;
    decision.due().await;
    fixture.service.cut_statement(decision, None).unwrap();
    assert_eq!(*decision.settlement_results.lock().unwrap(), [true]);
    writer.add(5_000_000, 1 << 20);
    fixture
        .service
        .settle_client_query(&registration, user_canceled(), fixture.at(6000))
        .unwrap();
    assert_eq!(*decision.settlement_results.lock().unwrap(), [true, false]);
    assert_eq!(
        received.try_iter().collect::<Vec<_>>(),
        [StatementUsage {
            cpu_time_millis: 28,
            physical_input_bytes: 18 << 20
        }]
    );
    assert_eq!(
        reader.read(),
        StatementUsage {
            cpu_time_millis: 33,
            physical_input_bytes: 19 << 20
        }
    );
}

#[tokio::test(start_paused = true)]
async fn withdrawing_an_unclaimed_place_returns_only_an_existing_grant() {
    for granted in [false, true] {
        let fixture = Fixture::with_workload(
            None,
            AdmissionConfig {
                query_concurrency_limit: 1,
                waiting_limit: 1,
            },
        );
        let first = fixture.post(None);
        let holder = fixture.session(&first);
        let second = fixture.post(None);
        let next = fixture.session(&second);
        let admission = &fixture.workload;
        let _running = fixture
            .service
            .begin_queued_governed_query_statement(holder.token(), admission, None, None, None)
            .await
            .unwrap();
        let mut waiting = Box::pin(fixture.service.begin_queued_governed_query_statement(
            next.token(),
            admission,
            None,
            None,
            None,
        ));
        assert!(futures::poll!(&mut waiting).is_pending());
        let decision = second.decision().unwrap();
        let (sender, received) = std::sync::mpsc::channel();
        decision.observe_permit_return(move |value| sender.send(value).unwrap());
        tokio::time::advance(Duration::from_secs(5)).await;
        if granted {
            fixture
                .service
                .settle_client_query(&first, user_canceled(), fixture.at(1))
                .unwrap();
        }
        let facts = decision.place.observation();
        assert_eq!(facts.granted_at().is_some(), granted);
        assert!(facts.released_at().is_none());
        tokio::time::advance(Duration::from_secs(1)).await;
        // The outstanding claim owns withdrawal. No execution has started,
        // so later publication cannot settle it again or report Task usage.
        drop(waiting);
        tokio::time::advance(Duration::from_secs(2)).await;
        let now = tokio::time::Instant::now();
        let snapshot = facts.snapshot();
        assert!(snapshot.claimed_at().is_none());
        assert_eq!(snapshot.queued_duration(now), Duration::from_secs(6));
        assert_eq!(
            snapshot.wait_duration(now),
            Duration::from_secs(if granted { 5 } else { 6 })
        );
        let released = facts.released_at();
        assert_eq!(released.is_some(), granted);
        assert!(!decision.settle_admission());
        assert_eq!(facts.released_at(), released);
        assert_eq!(received.try_iter().count(), 0);
    }
}

// Exercise private decision settlement with one intervening Task update.
// The pre-return observer is delivered later, but its sample was read first.
#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn quota_return_keeps_the_actual_read_separate_from_the_pre_return_sample() {
    use crate::statement_usage::{StatementUsage, StatementUsageWriter};
    use novarocks_query_admission::{
        QuotaEventKind, ResourceGroup, StatementScheduling, Usage, UsageSource,
    };
    use novarocks_query_results::ResultWindowClass;

    struct LastUpdate(StatementUsageWriter);
    impl UsageSource for LastUpdate {
        fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
            0
        }

        fn read_usage(&self) -> Usage {
            self.0.add(5_000_000, 7);
            self.0.reader().read_usage()
        }
    }
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let owner = fixture
        .service
        .begin_governed_query_session_preparation(
            session.token(),
            &fixture.workload,
            "SELECT 1".into(),
            ResultWindowClass::Client,
            ResourceGroup::Default,
        )
        .unwrap();
    let decision = owner.decision();
    let writer = decision.usage_writer();
    writer.add(28_000_000, 18);
    decision
        .place
        .submit(
            StatementScheduling::for_default_group(),
            None,
            Arc::new(LastUpdate(writer)),
        )
        .unwrap()
        .await
        .unwrap();
    let (pre, before) = std::sync::mpsc::channel();
    decision.observe_permit_return(move |value| pre.send(value).unwrap());
    let (send, received) = std::sync::mpsc::channel();
    decision.observe_quotas(move |event| {
        if let QuotaEventKind::Returned(sample) = event.kind {
            send.send(sample).unwrap();
        }
    });
    fixture
        .service
        .settle_client_query(&registration, user_canceled(), fixture.at(1))
        .unwrap();
    assert_eq!(
        before.try_recv().unwrap(),
        StatementUsage {
            cpu_time_millis: 28,
            physical_input_bytes: 18,
        }
    );
    let sample = received.try_recv().unwrap();
    assert_eq!(
        sample.read,
        Usage {
            cpu_ms: 33,
            physical_bytes: 25
        }
    );
    assert_eq!(sample.previous, Usage::default());
    assert_eq!(sample.delta, sample.read);
    assert!(!decision.settle_admission());
    assert!(received.try_recv().is_err() && before.try_recv().is_err());
}

/// A root on the last fragment of its plan that reads a stage on the first.
/// Neither the fragments nor the native stage ids follow the public numbers.
fn two_stages(attempt: u64) -> (TaskIdentity, [TaskIdentity; 2], Vec<StatementStagePlan>) {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let root = task(attempt, 9, 1, backend);
    // Instance order, which is not the order of the Task ids.
    let upstream = [task(attempt, 4, 8, backend), task(attempt, 4, 3, backend)];
    let plan = vec![
        StatementStagePlan {
            stage: root.stage_id(),
            fragment: 1,
            number: 0,
            tasks: Box::new([root]),
            upstream: Box::new([upstream[0].stage_id()]),
            table_scan: false,
        },
        StatementStagePlan {
            stage: upstream[0].stage_id(),
            fragment: 0,
            number: 1,
            tasks: upstream.into(),
            upstream: Box::default(),
            table_scan: true,
        },
    ];
    (root, upstream, plan)
}

fn attempts(
    fixture: &Fixture,
    registration: &ClientQueryRegistration,
) -> Vec<StatementDetailAttempt> {
    let ClientQueryDetailLookup::Found(detail) = fixture.service.observe_client_query_detail(
        "root",
        registration.id().as_str(),
        false,
        fixture.at(5),
    ) else {
        panic!("the statement is visible")
    };
    detail.attempts.to_vec()
}

fn output_numbers(attempt: &StatementDetailAttempt) -> Vec<(u32, u32)> {
    attempt
        .stages
        .iter()
        .map(|stage| (stage.fragment, stage.output_number))
        .collect()
}

#[test]
fn successive_outputs_continue_the_public_stage_numbers() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let page = || {
        let graph = registration.execution_snapshot().output_stage.unwrap();
        let ids = graph.stages.iter().map(|stage| stage.stage_id.clone());
        (graph.root, ids.collect::<Vec<_>>())
    };

    // An execution beside the output takes no number.
    let (auxiliary, _, plan) = two_stages(1);
    writer
        .register_attempt(auxiliary, plan, false, None)
        .unwrap();
    let (first, _, plan) = two_stages(2);
    writer.register_attempt(first, plan, true, None).unwrap();
    assert_eq!(page(), (0, vec!["0".to_owned(), "1".to_owned()]));

    // An output that never started returns its numbers, once.
    let (refused, _, plan) = two_stages(3);
    writer.register_attempt(refused, plan, true, None).unwrap();
    for _ in 0..2 {
        writer
            .close_unstarted_attempt(refused.query_execution_id())
            .unwrap();
    }

    let (second, upstream, plan) = two_stages(4);
    writer.register_attempt(second, plan, true, None).unwrap();
    assert_eq!(page(), (0, vec!["2".to_owned(), "3".to_owned()]));

    // The replaced output reports last and does not move anything.
    for root in [second, first] {
        writer
            .observe_status(terminal(root, counters(1, 1)))
            .unwrap();
    }
    assert_eq!(page(), (0, vec!["2".to_owned(), "3".to_owned()]));

    let detail = attempts(&fixture, &registration);
    let find = |root: TaskIdentity| {
        detail
            .iter()
            .find(|row| row.execution == root.query_execution_id())
            .unwrap()
    };
    let bases = [auxiliary, first, second].map(|root| {
        let row = find(root);
        (row.output, row.output_base)
    });
    assert_eq!(bases, [(false, None), (false, Some(0)), (true, Some(2))]);
    assert_eq!(output_numbers(find(first)), [(0, 1), (1, 0)]);
    assert_eq!(output_numbers(find(second)), [(0, 3), (1, 2)]);
    // The partition is the instance index, bound to its exact Task.
    let mut partitions: Vec<_> = find(second).stages[0]
        .tasks
        .iter()
        .map(|task| (task.partition, task.identity))
        .collect();
    partitions.sort_unstable_by_key(|(partition, _)| *partition);
    assert_eq!(partitions, [(0, upstream[0]), (1, upstream[1])]);
}

#[test]
fn an_output_without_retained_detail_still_takes_its_numbers() {
    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture.begin(session.token()).unwrap();
    let writer = fixture
        .service
        .statement_execution_writer(statement.token())
        .unwrap();
    let number = |task: TaskIdentity| {
        registration.stage_output_number(task.query_execution_id(), task.stage_id())
    };
    let (first, _, plan) = two_stages(1);
    writer.register_attempt(first, plan, true, None).unwrap();
    // Work beside the output leaves the current output alone and shows its
    // native stage ids.
    let (auxiliary, inputs, _) = two_stages(2);
    writer.note_unobserved_attempt(auxiliary.query_execution_id(), RefusedStages::Auxiliary);
    assert!(registration.execution_snapshot().output_stage.is_some());
    assert_eq!([auxiliary, inputs[0]].map(number), [Some(9), Some(4)]);

    let (refused, inputs, plan) = two_stages(3);
    assert_eq!(number(refused), None);
    writer.note_unobserved_attempt(refused.query_execution_id(), RefusedStages::output(&plan));
    // A failure of the refused output still names its stages.
    assert_eq!([refused, inputs[0]].map(number), [Some(2), Some(3)]);
    let foreign = task(3, 5, 1, refused.worker_process_id());
    assert_eq!(number(foreign), None);
    assert!(registration.execution_snapshot().output_stage.is_none());
    assert!(
        attempts(&fixture, &registration)
            .iter()
            .all(|attempt| !attempt.output),
        "the graph of the replaced output is not the current one"
    );

    let (third, _, plan) = two_stages(4);
    writer.register_attempt(third, plan, true, None).unwrap();
    let detail = attempts(&fixture, &registration);
    let current = detail.iter().find(|attempt| attempt.output).unwrap();
    assert_eq!(current.output_base, Some(4));
    assert_eq!(output_numbers(current), [(0, 5), (1, 4)]);
}

#[tokio::test]
async fn plan_descriptions_are_charged_to_the_original_detail_budget() {
    use novarocks_query_results::ResultWindowClass;

    let completed = crate::completed_plan_fixture::completed_values_plan([31; 16]).await;
    let draft = completed.candidate().display().unwrap();
    draft.allow();
    let display = draft.publish();
    assert_ne!(display, display.restricted());

    let fixture = Fixture::new(None);
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let statement = fixture
        .service
        .begin_governed_statement_with_result(
            session.token(),
            &fixture.workload,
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
    let charged = task(1, 1, 1, backend);
    let bytes = StatementExecutionWriter::attempt_retention_bytes(1, [(1, 0)]).unwrap();
    writer
        .register_retained_attempt(
            charged,
            one_stage(&[charged], false),
            true,
            None,
            window.track_payload_bytes(bytes).unwrap(),
        )
        .unwrap();
    let shown = |execution: QueryExecutionId| {
        attempts(&fixture, &registration)
            .into_iter()
            .find(|attempt| attempt.execution == execution)
            .unwrap()
            .display
    };
    let execution = charged.query_execution_id();
    assert_eq!(
        shown(execution),
        Err(StatementDetailMissingReason::Unavailable)
    );
    writer
        .register_plan_display(execution, display.clone(), Vec::new())
        .unwrap();
    assert_eq!(shown(execution).as_ref(), Ok(&display));
    assert_eq!(
        window.retained_payload_bytes(),
        bytes + display.retained_bytes() as u64
    );

    // Without detail storage the graph stays, and the plan says why it is gone.
    let unretained = task(2, 1, 1, backend);
    writer
        .register_attempt(unretained, one_stage(&[unretained], false), true, None)
        .unwrap();
    let execution = unretained.query_execution_id();
    writer
        .register_plan_display(execution, display, Vec::new())
        .unwrap();
    assert_eq!(
        shown(execution),
        Err(StatementDetailMissingReason::StorageUnavailable)
    );
}
