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
use crate::delivery::{FirstDelivery, GetError, ResultRequest};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    TaskExecutionCounters, TaskFinalCounters, TaskOutputFacts, TaskResourceFacts, TaskState,
    TaskStatus, TaskStatusVersion, TaskStopVersion, identity::TaskIdentity,
};
use novarocks_query::query_control::{
    CounterObservation, RefusedStages, StatementExecutionWriter, StatementStagePlan,
    StatementTaskAcceptance, StatementTaskObservation,
};
use novarocks_query::session_error::QueryServiceError;
use novarocks_query_results::ResultWindowAlias;

fn capture_observation_window(
    fixture: &Fixture,
) -> tokio::sync::oneshot::Receiver<ResultWindowAlias> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    *fixture.state.observation_window.lock().unwrap() = Some(sender);
    receiver
}

fn accept_observed_task(
    fixture: &Fixture,
    window: ResultWindowAlias,
    state: TaskState,
) -> (StatementExecutionWriter, TaskIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(29, 31), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    (observe_task(fixture, window, state, task), task)
}

fn observe_task(
    fixture: &Fixture,
    window: ResultWindowAlias,
    state: TaskState,
    task: TaskIdentity,
) -> StatementExecutionWriter {
    let writer = fixture
        .state
        .control
        .statement_execution_writer(fixture.captured().statement)
        .expect("original session owns its execution observation");
    let retention_bytes = StatementExecutionWriter::attempt_retention_bytes(1, [(1, 0)]).unwrap();
    let charge = window.track_payload_bytes(retention_bytes).unwrap();
    writer
        .register_retained_attempt(
            task,
            vec![StatementStagePlan {
                stage: task.stage_id(),
                // The last fragment of its plan delivers the rows.
                fragment: 1,
                number: 0,
                tasks: Box::new([task]),
                upstream: Box::new([]),
                table_scan: true,
            }],
            true,
            None,
            charge,
        )
        .unwrap();
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::FIRST,
        state,
        None,
        TaskOutputFacts::new(state == TaskState::Finished),
    )
    .unwrap()
    .with_resources(
        TaskResourceFacts::empty()
            .with_memory_reservation_bytes(1_537)
            .with_peak_memory_reservation_bytes(2_049)
            .try_with_cumulative_user_memory_byte_millis(12.5)
            .unwrap(),
    )
    .with_execution_counters(TaskExecutionCounters {
        total_drivers: Some(2),
        completed_drivers: Some(1),
        processed_rows: Some(3),
        physical_input_bytes: Some(11),
        internal_network_input_bytes: Some(2),
        physical_written_bytes: Some(4),
        ..TaskExecutionCounters::no_work()
    });
    writer
        .observe_tasks(vec![StatementTaskObservation {
            identity: task,
            acceptance: Some(StatementTaskAcceptance::Accepted),
            status: Some(Arc::new(status)),
        }])
        .unwrap();
    writer
}

fn process_memory_limit_error(task: TaskIdentity) -> QueryServiceError {
    use novarocks_execution_types::SafeDetail;
    use novarocks_execution_types::failure::{
        FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope, memory_reason,
    };
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    let failure = FailureFact::new(
        FailureClass::Resource,
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
    )
    .with_resource(ResourceFacts {
        request_scope: None,
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Bytes,
        requested: None,
        required_growth: None,
        limit: Some(16 << 30),
        live: Some(17 << 30),
        committed: None,
    });
    QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
        failure,
        SafeDetail::truncating("Worker process reached its memory limit"),
        ExecutionFailureSite::Task {
            identity: task,
            phase: novarocks_execution_types::TaskFailurePhase::Execution,
        },
    ))
}

fn publish_stop(writer: &StatementExecutionWriter, task: TaskIdentity) {
    let receipt = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        TaskExecutionCounters {
            total_drivers: Some(2),
            completed_drivers: Some(2),
            processed_rows: Some(5),
            physical_input_bytes: Some(20),
            internal_network_input_bytes: Some(5),
            physical_written_bytes: Some(9),
            ..TaskExecutionCounters::no_work()
        },
    );
    writer
        .observe_counter(
            task.query_execution_id(),
            &CounterObservation::Stopped(receipt),
        )
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn original_success_waits_for_complete_receipt_and_terminal_readers_share_one_page() {
    let fixture = Fixture::configured(true, false, OutputMode::Rows, Duration::from_secs(60), None);
    let window = capture_observation_window(&fixture);
    let (entry, _) = fixture.register();
    let pending = get(&fixture.registry, &entry, 0).await;
    let (writer, task) = accept_observed_task(&fixture, window.await.unwrap(), TaskState::Finished);
    let data_token = next(&pending);
    drop(pending);
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, data_token).await;
    fixture.outcome(&entry).await;
    let progress = json(&data);
    assert_eq!(progress["stats"]["nodes"], 1);
    assert_eq!(progress["stats"]["completedSplits"], 1);
    assert_eq!(progress["stats"]["physicalWrittenBytes"], 4);
    assert_eq!(progress["stats"]["peakMemoryBytes"], 1_537);
    assert_eq!(progress["stats"]["rootStage"]["processedRows"], 3);
    assert!(progress["stats"].get("cpuTimeMillis").is_none());
    let terminal_token = next(&data);
    fixture.assert_decided();
    let retry_data = get(&fixture.registry, &entry, data_token).await;
    assert!(Arc::ptr_eq(&retry_data, &data));
    drop(retry_data);
    drop(data);

    let request = |registry: Arc<TrinoQueryRegistry>, entry: Arc<QueryEntry>| {
        tokio::spawn(async move { get(&registry, &entry, terminal_token).await })
    };
    let first = request(Arc::clone(&fixture.registry), Arc::clone(&entry));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = entry.state.lock().await;
            if matches!(state.phase, Phase::Finishing { .. }) && state.retained.is_none() {
                break;
            }
            drop(state);
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("original success reached its statistics wait");
    let retry = request(Arc::clone(&fixture.registry), Arc::clone(&entry));
    assert_eq!(
        fixture.observe(entry.id.as_str(), false).unwrap().state,
        ClientQueryState::Finished
    );
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    assert!(fixture.registry.heartbeat(&entry, terminal_token).await);
    assert!(fixture.registry.cancel(&entry).await);
    assert!(entry.command.borrow().is_none());
    assert!(!first.is_finished());
    assert!(!retry.is_finished());
    assert_eq!(
        fixture.registry.get(&entry, data_token).await.err(),
        Some(crate::delivery::GetError::Status(StatusCode::GONE))
    );
    first.abort();
    assert!(first.await.err().unwrap().is_cancelled());
    let another_retry = request(Arc::clone(&fixture.registry), Arc::clone(&entry));

    publish_stop(&writer, task);
    publish_stop(&writer, task);
    let terminal = retry.await.unwrap();
    let duplicate = another_retry.await.unwrap();
    assert!(Arc::ptr_eq(&terminal, &duplicate));
    let wire = json(&terminal);
    assert_eq!(wire["stats"]["state"], "FINISHED");
    assert_eq!(wire["stats"]["nodes"], 1);
    assert_eq!(wire["stats"]["completedSplits"], 2);
    assert_eq!(wire["stats"]["physicalInputBytes"], 20);
    assert_eq!(wire["stats"]["internalNetworkInputBytes"], 5);
    assert_eq!(wire["stats"]["processedBytes"], 25);
    assert_eq!(wire["stats"]["physicalWrittenBytes"], 9);
    assert_eq!(wire["stats"]["rootStage"]["processedRows"], 5);
    assert_eq!(wire["stats"]["rootStage"]["state"], "FINISHED");
    assert_eq!(
        wire["stats"]["rootStage"]["subStages"],
        serde_json::json!([])
    );
    assert!(
        wire["stats"]["rootStage"]
            .get("physicalWrittenBytes")
            .is_none()
    );
    assert!(wire.get("nextUri").is_none());
    assert!(wire.get("error").is_none());
    assert_eq!(wire["stats"]["peakMemoryBytes"], 1_537);
    for pruned in [false, true] {
        let detail = crate::query_detail::response(
            &fixture.state.control,
            &crate::fixtures::access("root"),
            entry.id.as_str(),
            pruned,
        )
        .await;
        assert_eq!(detail.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(detail.into_body(), usize::MAX)
            .await
            .unwrap();
        let detail: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let memory = &detail["queryStats"];
        assert_eq!(memory["userMemoryReservation"], "1537B");
        assert_eq!(memory["totalMemoryReservation"], "1537B");
        assert_eq!(memory["revocableMemoryReservation"], "0B");
        assert_eq!(memory["peakUserMemoryReservation"], "1537B");
        assert_eq!(memory["peakTotalMemoryReservation"], "1537B");
        assert_eq!(memory["peakTaskUserMemory"], "2049B");
        assert_eq!(memory["cumulativeUserMemory"], 12.5);
        assert_eq!(memory["failedCumulativeUserMemory"], 0.0);
    }
    assert_eq!(
        crate::query_detail::response(
            &fixture.state.control,
            &crate::fixtures::access("other-user"),
            entry.id.as_str(),
            false
        )
        .await
        .status(),
        StatusCode::OK
    );
    let replay = get(&fixture.registry, &entry, terminal_token).await;
    assert!(Arc::ptr_eq(&replay, &terminal));
    drop(replay);
    drop(writer);
    // Replay still owns paid tree bytes when the original Root and its
    // complete result position exit.
    fixture.assert_released().await;
    drop((terminal, duplicate));
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn local_memory_limit_uses_the_original_query_detail_stage_number() {
    // `replaced` counts the stages of an earlier output of the statement.
    for (raised, expected, replaced, number) in [
        (false, "Allocated: 1.50kB, Delta: 512B", None, 0),
        (true, "Allocated: -264B, Delta: 896B", Some(3), 3),
    ] {
        let task = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(29, 31), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(u32::MAX).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let fixture = Fixture::configured(
            true,
            false,
            OutputMode::LocalMemoryLimit(task, raised),
            Duration::from_secs(60),
            None,
        );
        let window = capture_observation_window(&fixture);
        let (entry, _) = fixture.register();
        let pending = get(&fixture.registry, &entry, 0).await;
        let window = window.await.unwrap();
        if let Some(replaced) = replaced {
            let stages = (1..=replaced).map(|id| StageId::new(id).unwrap()).collect();
            fixture
                .state
                .control
                .statement_execution_writer(fixture.captured().statement)
                .unwrap()
                .note_unobserved_attempt(
                    QueryExecutionId::new(QueryId::new(29, 30), AttemptId::new(1).unwrap())
                        .unwrap(),
                    RefusedStages::Output(stages),
                );
        }
        let writer = observe_task(&fixture, window, TaskState::Running, task);
        let terminal_token = next(&pending);
        drop(pending);
        fixture.release_execute();

        let terminal = get(&fixture.registry, &entry, terminal_token).await;
        let wire = json(&terminal);
        assert_eq!(wire["error"]["errorCode"], 131_079);
        assert_eq!(wire["error"]["errorName"], "EXCEEDED_LOCAL_MEMORY_LIMIT");
        assert_eq!(wire["error"]["errorType"], "INSUFFICIENT_RESOURCES");
        assert_eq!(
            wire["error"]["message"],
            format!(
                "Query exceeded per-node memory limit of 1kB [{expected}, Top Consumers: {{Stage {number}=1.25kB, RuntimeFilter=256B}}]"
            )
        );
        let detail = crate::query_detail::response(
            &fixture.state.control,
            &crate::fixtures::access("root"),
            entry.id.as_str(),
            false,
        )
        .await;
        let detail = axum::body::to_bytes(detail.into_body(), usize::MAX)
            .await
            .unwrap();
        let detail: serde_json::Value = serde_json::from_slice(&detail).unwrap();
        let stage = format!("{}.{number}", entry.id);
        assert_eq!(detail["stages"]["outputStageId"], stage);
        assert_eq!(detail["stages"]["stages"][0]["stageId"], stage);
        assert_eq!(wire["id"], entry.id.to_string());
        assert_eq!(
            wire["stats"]["rootStage"]["stageId"],
            number.to_string(),
            "the page and the error name one stage"
        );
        assert_eq!(detail["errorCode"]["code"], 131_079);
        assert_eq!(detail["failureInfo"]["message"], wire["error"]["message"]);
        assert_eq!(detail["failureInfo"]["errorCode"], detail["errorCode"]);
        assert_eq!(detail["failureInfo"]["type"], "EXCEEDED_LOCAL_MEMORY_LIMIT");
        assert_eq!(detail["failureInfo"]["stack"], serde_json::json!([]));
        assert_eq!(detail["failureInfo"]["suppressed"], serde_json::json!([]));
        let replay = get(&fixture.registry, &entry, terminal_token).await;
        assert!(Arc::ptr_eq(&replay, &terminal));
        assert_eq!(json(&replay)["error"], wire["error"]);
        drop((writer, terminal, replay));
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

/// The statistics of an output are optional. The error of its memory limit is
/// the same without them and still names the public stage.
#[tokio::test(start_paused = true)]
async fn local_memory_limit_names_a_stage_whose_statistics_were_refused() {
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(29, 31), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(u32::MAX).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let fixture = Fixture::configured(
        true,
        false,
        OutputMode::LocalMemoryLimit(task, false),
        Duration::from_secs(60),
        None,
    );
    let window = capture_observation_window(&fixture);
    let (entry, _) = fixture.register();
    let pending = get(&fixture.registry, &entry, 0).await;
    drop(window.await.unwrap());
    let root = StageId::new(7).unwrap();
    fixture
        .state
        .control
        .statement_execution_writer(fixture.captured().statement)
        .unwrap()
        .note_unobserved_attempt(
            task.query_execution_id(),
            RefusedStages::Output([root, task.stage_id()].into()),
        );
    let terminal_token = next(&pending);
    drop(pending);
    fixture.release_execute();

    let terminal = get(&fixture.registry, &entry, terminal_token).await;
    let wire = json(&terminal);
    assert_eq!(wire["error"]["errorName"], "EXCEEDED_LOCAL_MEMORY_LIMIT");
    let message = wire["error"]["message"].as_str().unwrap();
    assert!(message.contains("{Stage 1=1.25kB, "), "{message}");
    drop(terminal);
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn failure_and_management_kill_freeze_unknown_fields_before_a_late_receipt() {
    for managed in [false, true] {
        let fixture = Fixture::configured(
            true,
            true,
            if managed {
                OutputMode::Rows
            } else {
                OutputMode::Failure(QueryFailureReason::BackendLost)
            },
            Duration::from_secs(60),
            None,
        );
        let window = capture_observation_window(&fixture);
        let (entry, _) = fixture.register();
        let pending = get(&fixture.registry, &entry, 0).await;
        let (writer, task) =
            accept_observed_task(&fixture, window.await.unwrap(), TaskState::Running);
        let terminal_token = next(&pending);
        drop(pending);
        if managed {
            let (requester, owner) = fixture.management_requester();
            crate::fixtures::kill(
                &fixture.state.control,
                requester.token(),
                entry.id.as_str(),
                Some("stop while the original task is closing"),
            )
            .await
            .unwrap();
            drop(owner);
            drop(requester);
        }
        fixture.release_execute();
        let terminal = get(&fixture.registry, &entry, terminal_token).await;
        let frozen = bytes(&terminal);
        let wire = json(&terminal);
        assert_eq!(
            wire["error"]["errorName"],
            if managed {
                ADMINISTRATIVELY_KILLED.name
            } else {
                "REMOTE_HOST_GONE"
            }
        );
        assert_eq!(wire["stats"]["state"], "FAILED");
        assert_eq!(wire["stats"]["nodes"], 1);
        assert!(wire["stats"].get("physicalWrittenBytes").is_none());
        assert!(wire["stats"].get("processedBytes").is_none());
        assert!(wire.get("nextUri").is_none());
        assert_eq!(fixture.protocol_metrics(), (0, 1));

        publish_stop(&writer, task);
        let replay = get(&fixture.registry, &entry, terminal_token).await;
        assert!(Arc::ptr_eq(&terminal, &replay));
        assert_eq!(bytes(&replay), frozen);
        drop(writer);
        fixture.assert_released().await;
        drop((terminal, replay));
        fixture.registry.finalize().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn terminal_ack_delete_and_finalize_race_settles_original_owner_only_once() {
    // The two existing data owners have different funding: ordinary local
    // result windows consume a position; counted completion rows retain their
    // same Internal Root budget. Do not relabel the latter as a Client window.
    for (mode, flush, class) in [
        (OutputMode::Rows, false, ResultWindowClass::Local),
        (OutputMode::Counted(0), true, ResultWindowClass::Internal),
    ] {
        let fixture = Fixture::configured(false, false, mode, Duration::from_secs(60), None);
        let (entry, _) = fixture.register();
        let page = get(&fixture.registry, &entry, 0).await;
        fixture.outcome(&entry).await;
        fixture.assert_decided();
        let wire = json(&page);
        assert_eq!(
            wire["data"],
            if flush {
                serde_json::json!([[0]])
            } else {
                serde_json::json!([["row-one"], ["row-two"]])
            }
        );
        let original = fixture.captured();
        let window = page
            ._window
            .as_ref()
            .expect("real data retains its original window");
        assert_eq!(window.class(), class);
        assert!(window.belongs_to(original.scope.results()));
        let held_positions = fixture.state.capacity.snapshot().held_positions;
        let expected_bytes = bytes(&page);
        let weak_page = Arc::downgrade(&page);
        let token = next(&page);
        let deadlines = WriteDeadlines::new(Duration::from_secs(30));
        let mut body = deadlines
            .wrap(body::response(page.clone(), entry.progress.clone()))
            .into_body();
        let mut transported = Vec::new();
        let mut frames = Vec::new();
        while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
            let frame = frame.unwrap();
            transported.extend_from_slice(frame.data_ref().expect("original HTTP data frame"));
            // These are actual original transport Frames, including row
            // backing. Retain them across logical ACK beside QueryResultsResponse custody.
            frames.push(frame);
        }
        assert_eq!(transported, expected_bytes);
        drop(body);
        drop(page);
        assert!(deadlines.has_pending());
        assert!(weak_page.upgrade().is_some());

        let barrier = Arc::new(Barrier::new(3));
        let ack = {
            let registry = fixture.registry.clone();
            let entry = entry.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                registry.get(&entry, token).await.unwrap()
            })
        };
        let cancel = {
            let registry = fixture.registry.clone();
            let entry = entry.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                registry.cancel(&entry).await;
            })
        };
        let finalize = {
            let registry = fixture.registry.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                registry.finalize().await;
            })
        };
        let terminal = tokio::time::timeout(Duration::from_secs(5), ack)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), cancel)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), finalize)
            .await
            .unwrap()
            .unwrap();
        assert!(json(&terminal).get("nextUri").is_none());
        assert!(terminal._window.is_none());
        assert_eq!(fixture.state.completed.load(Ordering::Acquire), 1);
        assert_eq!(fixture.state.terminal_drops.load(Ordering::Acquire), 1);
        assert_eq!(fixture.protocol_metrics(), (0, 1));
        assert_eq!(fixture.captured().cancellation.reason(), None);
        // ACK, DELETE and finalize cannot settle again or refund the
        // backing still held by the old HTTP write.
        assert!(weak_page.upgrade().is_some());
        assert_eq!(
            fixture.state.capacity.snapshot().held_positions,
            held_positions
        );
        let repeated = get(&fixture.registry, &entry, token).await;
        assert!(Arc::ptr_eq(&terminal, &repeated));
        assert_eq!(bytes(&terminal), bytes(&repeated));
        fixture.registry.cancel(&entry).await;
        fixture.registry.finalize().await;
        assert_eq!(fixture.state.completed.load(Ordering::Acquire), 1);
        assert_eq!(fixture.state.terminal_drops.load(Ordering::Acquire), 1);
        assert_eq!(fixture.protocol_metrics(), (0, 1));
        assert!(weak_page.upgrade().is_some());
        assert_eq!(
            fixture.state.capacity.snapshot().held_positions,
            held_positions
        );
        drop(repeated);
        drop(terminal);

        // Actual transport Frames exit before an actual successful flush or
        // failed-connection custody Drop can refund their original backing.
        drop(frames);
        assert!(weak_page.upgrade().is_some());
        assert_eq!(
            fixture.state.capacity.snapshot().held_positions,
            held_positions
        );
        if flush {
            deadlines.flushed();
            assert!(!deadlines.has_pending());
        } else {
            // The original failed/closed connection retires its actual write
            // custody. Dropping the earlier body alone did not do that.
            drop(deadlines);
        }
        assert!(weak_page.upgrade().is_none());
        fixture.assert_released().await;
        assert_eq!(fixture.protocol_metrics(), (0, 1));
        fixture.registry.cancel(&entry).await;
        fixture.registry.finalize().await;
        fixture.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn originating_governed_failure_survives_late_commands_before_and_after_driver_publication() {
    for (reason, expected_name, expected_code) in [
        (
            QueryFailureReason::CommitUnknown,
            "GENERIC_INTERNAL_ERROR",
            65536,
        ),
        (
            QueryFailureReason::TransportCapacity,
            "GENERIC_INSUFFICIENT_RESOURCES",
            131072,
        ),
        (QueryFailureReason::BackendLost, "REMOTE_HOST_GONE", 65558),
    ] {
        for published in [false, true] {
            for command in [LateCommand::Delete, LateCommand::IdleAbandon] {
                let fixture = Fixture::configured(
                    true,
                    true,
                    OutputMode::Failure(reason),
                    Duration::from_secs(3600),
                    None,
                );
                let (entry, _) = fixture.register();
                let empty = get(&fixture.registry, &entry, 0).await;
                let token = next(&empty);
                drop(empty);
                fixture.assert_live_original();
                let captured = fixture.captured();
                let selected = captured
                    .selected_error
                    .as_ref()
                    .expect("executor selected a typed originating failure");
                assert_eq!(
                    selected.execution_failure().unwrap().fact(),
                    reason.failure_fact()
                );
                if published {
                    fixture.release_execute();
                    fixture.outcome(&entry).await;
                    fixture.assert_decided();
                    if matches!(command, LateCommand::Delete) {
                        assert!(fixture.registry.cancel(&entry).await);
                    }
                    assert!(entry.command.borrow().is_none());
                } else {
                    let join = begin_late_command(&fixture, &entry, command).await;
                    assert_eq!(fixture.state.completed.load(Ordering::Acquire), 0);
                    fixture.release_execute();
                    if let Some(join) = join {
                        join.await.unwrap();
                    }
                }
                wait_settled(&entry).await;
                let terminal = get(&fixture.registry, &entry, token).await;
                let wire = json(&terminal);
                assert_eq!(
                    wire["error"]["errorName"], expected_name,
                    "{reason:?} {command:?} published={published}"
                );
                assert_eq!(
                    wire["error"]["errorCode"], expected_code,
                    "{reason:?} {command:?} published={published}"
                );
                assert_eq!(wire["error"]["message"], selected.message());
                assert!(wire.get("updateType").is_none());
                assert!(terminal.headers.is_empty());
                if reason == QueryFailureReason::CommitUnknown {
                    let message = wire["error"]["message"].as_str().unwrap();
                    assert!(message.contains("[query.execution.commit_unknown]"));
                    assert!(message.contains("CommitUnknown"));
                    assert!(message.contains("do_not_retry=true"));
                    assert!(message.contains("do not retry statement"));
                }
                if published {
                    assert_eq!(
                        captured.cancellation.reason(),
                        None,
                        "a completed driver cannot invent a new scope cancellation"
                    );
                }
                assert!(!matches!(
                    entry.state.lock().await.phase,
                    Phase::Settled {
                        abandoned: true,
                        ..
                    }
                ));
                assert_eq!(fixture.settlement_count("failed"), 1);
                assert_eq!(fixture.settlement_count("client_cancel"), 0);
                assert_eq!(fixture.settlement_count("abandoned"), 0);
                assert_eq!(fixture.protocol_metrics(), (0, 1));
                assert_eq!(
                    bytes(&terminal),
                    bytes(get(&fixture.registry, &entry, token).await.as_ref())
                );
                if published && matches!(command, LateCommand::IdleAbandon) {
                    expire_replay(&fixture, &entry).await;
                    assert!(entry.command.borrow().is_none());
                    assert_eq!(
                        fixture
                            .observe(entry.id.as_str(), false)
                            .unwrap()
                            .error
                            .unwrap()
                            .name,
                        expected_name
                    );
                }
                fixture.assert_released().await;
                fixture.registry.finalize().await;
            }
        }
    }
}

#[tokio::test]
async fn delete_after_last_page_preserves_success_and_original_history() {
    let fixture = Fixture::standard();
    let (entry, _) = fixture.register();
    let data = get(&fixture.registry, &entry, 0).await;
    fixture.outcome(&entry).await;
    let cancellation = fixture.captured().cancellation;
    let token = next(&data);
    assert_eq!(cancellation.reason(), None);
    assert_eq!(
        fixture.observe(entry.id.as_str(), false).unwrap().state,
        ClientQueryState::Finished
    );
    let (requester, requester_owner) = fixture.management_requester();
    assert_eq!(
        crate::fixtures::kill(
            &fixture.state.control,
            requester.token(),
            entry.id.as_str(),
            None
        )
        .await,
        Err(KillClientQueryError::NotRunning)
    );
    drop(requester_owner);
    drop(requester);
    drop(data);
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        1
    );
    fixture.registry.cancel(&entry).await;
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        0
    );
    assert_eq!(
        cancellation.reason(),
        None,
        "success seal blocks later workload cancellation"
    );
    assert_eq!(
        json(get(&fixture.registry, &entry, token).await.as_ref())["stats"]["state"],
        "FINISHED"
    );
    let history = fixture.observe(entry.id.as_str(), false).unwrap();
    assert_eq!(history.state, ClientQueryState::Finished);
    assert_eq!(history.error, None);
    fixture.assert_released().await;
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    fixture.registry.finalize().await;
}

async fn expire_replay(fixture: &Fixture, entry: &Arc<QueryEntry>) {
    tokio::time::advance(2 * fixture.idle_timeout).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(entry.state.lock().await.phase, Phase::Expired) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the replay URI must expire without another GET");
}

#[tokio::test(start_paused = true)]
async fn abandonment_settles_live_work_and_expiry_keeps_frozen_success() {
    for held in [true, false] {
        let fixture = Fixture::new(held, false, Duration::from_millis(80));
        let (entry, _) = fixture.register();
        let page = get(&fixture.registry, &entry, 0).await;
        let old_token = next(&page);
        let cancellation = fixture.captured().cancellation;
        drop(page);
        if !held {
            fixture.assert_decided();
            expire_replay(&fixture, &entry).await;
            assert_eq!(cancellation.reason(), None);
            assert_eq!(
                fixture.observe(entry.id.as_str(), false).unwrap().state,
                ClientQueryState::Finished
            );
            assert_eq!(
                fixture.registry.get(&entry, old_token).await.err(),
                Some(crate::delivery::GetError::Status(StatusCode::NOT_FOUND))
            );
            fixture.assert_released().await;
            fixture.registry.finalize().await;
            continue;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let notified = entry.progress.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if matches!(entry.state.lock().await.phase, Phase::Settled { .. }) { break; }
                tokio::select! { _ = notified => {}, _ = tokio::time::sleep(Duration::from_millis(5)) => {} }
            }
        }).await.expect("abandon timer must settle the original");
        let terminal = get(&fixture.registry, &entry, old_token).await;
        assert_eq!(json(&terminal)["error"]["errorName"], "ABANDONED_QUERY");
        assert_eq!(
            cancellation.reason(),
            Some(QueryCancellationReason::ClientDisconnected)
        );
        let old_replay = get(&fixture.registry, &entry, 0).await;
        assert_eq!(bytes(&old_replay), bytes(&terminal));
        fixture.assert_released().await;
        assert_eq!(fixture.protocol_metrics(), (0, 1));
        fixture.registry.finalize().await;
    }
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_last_page_publication_and_end_take_one_original_outcome() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    use crate::entry::{EntryState, Outcome, Production};
    use loom::sync::{Arc as ModelArc, Mutex as ModelMutex};

    for fail in [false, true] {
        loom::model(move || {
            let fixture = Fixture::standard();
            let lease = fixture
                .state
                .control
                .register_session(SessionIdentity::client_statement(
                    fixture.state.control.mint_client_query_id(),
                    novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
                ))
                .unwrap();
            let owner = futures::FutureExt::now_or_never(
                fixture
                    .state
                    .control
                    .begin_queued_governed_query_statement_with_result(
                        lease.token(),
                        &fixture.state.host,
                        None,
                        None,
                        None,
                        ResultWindowClass::Client,
                        novarocks_query_admission::StatementScheduling::for_default_group(),
                    ),
            )
            .expect("available statement slot")
            .unwrap();
            let mut pipeline = PagePipeline::new(
                owner.result_window_alias().unwrap(),
                Arc::new(Notify::new()),
            );
            pipeline
                .append(BorrowedPayloadSpan {
                    starts_row: NonZeroU32::new(3),
                    bytes: b"[7]",
                    completes_row: true,
                })
                .unwrap();
            let decision = owner.decision().clone();
            let production = ModelArc::new(ModelMutex::new(Production {
                stream: Some(crate::entry::StreamProgress {
                    decision: decision.clone(),
                    seen_end: false,
                    finished: false,
                }),
                outcome: Some(Outcome {
                    settlement: None,
                    error: None,
                    disposition: Disposition::Complete,
                    replay_usage: None,
                    effects: SessionEffects::default(),
                }),
                pipeline: Some(pipeline),
                ..Production::default()
            }));
            let state = ModelArc::new(ModelMutex::new(EntryState {
                phase: Phase::Executing,
                next_token: 0,
                retained: None,
            }));
            // Instrument the real first-cause read and write as one decision cell.
            // The production lock never excludes an independent execution failure.
            let first = ModelArc::new(ModelMutex::new(false));
            let competing = {
                let production = production.clone();
                let state = state.clone();
                let first = first.clone();
                loom::thread::spawn(move || {
                    if fail {
                        let mut recorded = first.lock().unwrap();
                        assert!(decision.fail(crate::fixtures::originating_error(
                            QueryFailureReason::ResultProtocol
                        )));
                        *recorded = true;
                    } else {
                        let mut original = production.lock().unwrap();
                        let stream = original.stream.as_mut().unwrap();
                        stream.seen_end = true;
                        stream.finished = true;
                    }
                    let state = state.lock().unwrap();
                    let took = production.lock().unwrap().take_terminal().is_some();
                    if took && !fail {
                        assert!(state.retained.is_some());
                    }
                    took
                })
            };
            let (published, settled) = {
                let mut state = state.lock().unwrap();
                let mut original = production.lock().unwrap();
                let mut published = false;
                if !original.closed {
                    let pipeline = original.pipeline.as_mut().unwrap();
                    let data = pipeline.take_rows().unwrap();
                    let page = Arc::new(QueryResultsResponse {
                        chunks: vec![data.rows],
                        headers: HeaderMap::new(),
                        status: StatusCode::OK,
                        wire: None,
                        _window: Some(pipeline.window.clone()),
                    });
                    let blocked = {
                        let recorded = first.lock().unwrap();
                        let blocked = original.stream_failed();
                        assert_eq!(blocked, *recorded);
                        blocked
                    };
                    if !blocked {
                        state.publish_page(&mut original, 1, page);
                        published = true;
                    }
                }
                drop(original);
                let settled = production.lock().unwrap().take_terminal().is_some();
                (published, settled)
            };
            assert_ne!(settled, competing.join().unwrap());
            let state = state.lock().unwrap();
            assert_eq!(state.next_token, u64::from(published));
            if published {
                let (token, page) = state.retained.as_ref().unwrap();
                assert_eq!(*token, 0);
                assert_eq!(bytes(page), b"[7]");
            } else {
                assert!(fail && state.retained.is_none());
            }
            assert!(production.lock().unwrap().take_terminal().is_none());
        });
    }
}

#[tokio::test(start_paused = true)]
async fn counted_insert_wakes_queued_query_before_terminal_get_or_body_exit() {
    let fixture = Fixture::configured_with_history(
        true,
        false,
        OutputMode::Counted(1),
        Duration::from_secs(60),
        None,
        ClientQueryHistoryConfig::default(),
        1,
    );
    let (entry, _) = fixture.register_sql("INSERT INTO fixture VALUES (91)".into(), None);
    let observation = &fixture.registry.observation;
    let mut changes = observation.subscribe_terminal_deliveries();
    assert_eq!(observation.pending_terminal_deliveries(), 0);
    let pending = get(&fixture.registry, &entry, 0).await;
    fixture.assert_live_original();
    let control = &fixture.state.control;
    let second = control
        .register_session(SessionIdentity::client_statement(
            control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let admission = fixture.state.host.clone();
    let waiter =
        control.begin_queued_governed_query_statement(second.token(), &admission, None, None, None);
    tokio::pin!(waiter);
    assert!(futures::poll!(&mut waiter).is_pending());
    assert_eq!(fixture.state.host.admission.snapshot().queued_queries, 1);
    let token = next(&pending);
    assert!(fixture.registry.heartbeat(&entry, token).await);
    assert!(Arc::ptr_eq(
        &pending,
        &get(&fixture.registry, &entry, 0).await
    ));
    assert!(futures::poll!(&mut waiter).is_pending());
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&data)["updateCount"], 1);
    assert_eq!(json(&data)["data"], serde_json::json!([[1]]));
    let owner = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fixture.observe(entry.id.as_str(), false).unwrap().state,
        ClientQueryState::Finished
    );
    assert_eq!(fixture.state.host.admission.snapshot().admitted_queries, 1);
    assert!(fixture.registry.heartbeat(&entry, token).await);
    assert!(Arc::ptr_eq(
        &data,
        &get(&fixture.registry, &entry, token).await
    ));
    drop(owner);
    drop(second);
    fixture.assert_decided();
    assert_eq!(observation.pending_terminal_deliveries(), 1);
    assert!(changes.has_changed().unwrap());
    changes.borrow_and_update();
    let terminal = fixture
        .registry
        .get_response(&entry, next(&data), None, |page| {
            assert_eq!(observation.pending_terminal_deliveries(), 1);
            let response = body::response(Arc::clone(&page), Arc::clone(&entry.progress));
            (response, page)
        })
        .await
        .unwrap();
    assert_eq!(observation.pending_terminal_deliveries(), 0);
    assert!(changes.has_changed().unwrap());
    let (response, terminal) = terminal;
    let replay = get(&fixture.registry, &entry, next(&data)).await;
    assert!(Arc::ptr_eq(&terminal, &replay));
    assert_eq!(observation.pending_terminal_deliveries(), 0);
    drop(response);
    assert_eq!(json(&terminal)["updateCount"], 1);
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
    drop(data);
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

async fn wait_for_driver_outcome(entry: &QueryEntry) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let progress = entry.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            if entry.production.lock().unwrap().outcome.is_some() {
                return;
            }
            progress.await;
        }
    })
    .await
    .expect("the driver must hand off its original outcome");
}

#[tokio::test(start_paused = true)]
async fn management_kill_before_empty_drop_confirmation_preserves_commit_on_replay() {
    use crate::diagnostics::MAX_MESSAGE_JSON_BYTES;
    use novarocks_query::api::{
        PublicationFacts, StatementExternalEffectDisposition::KnownCommitted,
    };

    let unit = "中😀\"\\\n";
    let long_reason = unit.repeat(MAX_MESSAGE_JSON_BYTES / unit.len());
    assert!(serde_json::to_string(&long_reason).unwrap().len() > MAX_MESSAGE_JSON_BYTES);
    for (sql, reason, effect) in [
        ("DROP CATALOG IF EXISTS absent", "stop", None),
        (
            "DROP CATALOG warehouse",
            long_reason.as_str(),
            Some(KnownCommitted),
        ),
    ] {
        let fixture = Fixture::configured(
            true,
            false,
            OutputMode::DropCatalog,
            Duration::from_secs(60),
            None,
        );
        let (entry, _) = fixture.register_sql(sql.into(), None);
        let pending = get(&fixture.registry, &entry, 0).await;
        let token = next(&pending);
        drop(pending);
        let decision = entry.registration().decision().unwrap();
        if let Some(committed) = effect {
            let operation = decision.operation().unwrap();
            assert!(operation.authorize());
            operation.observe(
                PublicationFacts {
                    disposition: Some(committed),
                    confirmed_deletion: false,
                },
                true,
            );
        }
        // The driver can transfer the empty command result while the registry
        // waits for this lock to seal its success on the original statement.
        let state = entry.state.lock().await;
        fixture.release_execute();
        wait_for_driver_outcome(&entry).await;
        assert!(decision.first().is_none());
        assert_eq!(decision.facts().disposition, effect);
        assert_eq!(entry.external_effect_disposition(), effect);
        fixture.assert_live_original();
        let (requester, owner) = fixture.management_requester();
        crate::fixtures::kill(
            &fixture.state.control,
            requester.token(),
            entry.id.as_str(),
            Some(reason),
        )
        .await
        .unwrap();
        drop((owner, requester, state));

        let terminal = get(&fixture.registry, &entry, token).await;
        let frozen = bytes(&terminal);
        let wire = json(&terminal);
        assert_eq!(wire["stats"]["state"], "FAILED");
        assert!(wire.get("nextUri").is_none());
        assert!(wire.get("data").is_none());
        assert!(wire.get("updateCount").is_none());
        assert_eq!(wire["error"]["errorCode"], 38);
        assert_eq!(wire["error"]["errorName"], ADMINISTRATIVELY_KILLED.name);
        assert_eq!(wire["error"]["errorType"], "USER_ERROR");
        let message = wire["error"]["message"].as_str().unwrap();
        let body = format!("Query killed by user 'root'. Message: {reason}");
        if effect.is_some() {
            let suffix = " (external effect disposition=KnownCommitted do_not_retry=true; do not retry statement)";
            let prefix = message
                .strip_suffix(suffix)
                .expect("complete commit warning");
            assert!(prefix.starts_with("Query killed by user 'root'. Message: 中😀"));
            assert!(body.starts_with(prefix));
            assert_eq!(message.matches("do_not_retry=true").count(), 1);
            assert!(serde_json::to_string(message).unwrap().len() <= MAX_MESSAGE_JSON_BYTES);
        } else {
            assert_eq!(message, body);
        }
        let replay = get(&fixture.registry, &entry, token).await;
        assert_eq!(bytes(&replay), frozen);
        assert_eq!(fixture.state.opened.load(Ordering::Acquire), 1);
        fixture.assert_decided();
        drop((terminal, replay));
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[tokio::test(start_paused = true)]
async fn interrupted_get_observes_empty_completion_or_cancellation_after_buffered_end() {
    for empty in [true, false] {
        let mode = if empty {
            OutputMode::Completion
        } else {
            OutputMode::InternalRows
        };
        let fixture = Fixture::configured(true, false, mode, Duration::from_secs(60), None);
        let (entry, _) = fixture.register();
        let registry = fixture.registry.clone();
        let query = entry.clone();
        let poll = tokio::spawn(async move { registry.get(&query, 0).await });
        fixture.started().await;
        poll.abort();
        assert!(poll.await.err().unwrap().is_cancelled());
        fixture.release_execute();
        if !empty {
            // End alone does not publish any row. A stopped client cannot
            // prevent an original cancellation from ending this wait.
            wait_for_driver_outcome(&entry).await;
            assert!(fixture.registry.heartbeat(&entry, 0).await);
            assert!(entry.state.lock().await.retained.is_none());
            fixture.assert_live_original();
            let (requester, owner) = fixture.management_requester();
            crate::fixtures::kill(
                &fixture.state.control,
                requester.token(),
                entry.id.as_str(),
                None,
            )
            .await
            .unwrap();
            drop(owner);
            drop(requester);
        }
        wait_settled(&entry).await;
        fixture.assert_decided();
        assert_eq!(
            fixture.registry.observation.pending_terminal_deliveries(),
            1
        );
        let terminal = get(&fixture.registry, &entry, 0).await;
        assert_eq!(
            fixture.registry.observation.pending_terminal_deliveries(),
            0
        );
        let wire = json(&terminal);
        assert!(wire.get("data").is_none());
        assert!(wire.get("nextUri").is_none());
        if empty {
            assert_eq!(wire["stats"]["state"], "FINISHED");
            assert_eq!(wire["updateType"], "USE");
        } else {
            assert_eq!(wire["error"]["errorName"], ADMINISTRATIVELY_KILLED.name);
        }
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[tokio::test(start_paused = true)]
async fn head_and_replay_do_not_delay_original_deadline_or_require_live_history() {
    let fixture = Fixture::configured_with_history(
        true,
        false,
        OutputMode::InternalRows,
        Duration::from_secs(60),
        Some(2500),
        ClientQueryHistoryConfig {
            max_history: 0,
            min_expire_age: Duration::from_secs(1),
            ..Default::default()
        },
        1,
    );
    let (entry, _) = fixture.register();
    let page = get(&fixture.registry, &entry, 0).await;
    let token = next(&page);
    assert!(fixture.registry.heartbeat(&entry, token).await);
    assert!(Arc::ptr_eq(&page, &get(&fixture.registry, &entry, 0).await));
    fixture.assert_live_original();
    tokio::time::advance(Duration::from_secs(3)).await;
    fixture.state.host.expire_deadlines();
    wait_settled(&entry).await;
    fixture.assert_decided();
    let history = fixture.observe(entry.id.as_str(), false).unwrap();
    assert_eq!(history.error.unwrap().name, "EXCEEDED_TIME_LIMIT");
    fixture
        .state
        .control
        .evict_client_query_history(std::time::Instant::now() + Duration::from_secs(2));
    assert!(fixture.observe(entry.id.as_str(), false).is_none());
    assert!(Arc::ptr_eq(&page, &get(&fixture.registry, &entry, 0).await));
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["error"]["errorCode"], 131075);
    assert!(Arc::ptr_eq(
        &terminal,
        &get(&fixture.registry, &entry, token).await
    ));
    assert!(!fixture.registry.heartbeat(&entry, 0).await);
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn memory_delivery_cut_freezes_the_first_cause_before_the_driver_exits() {
    use novarocks_query::api::{PublicationFacts, StatementExternalEffectDisposition::*};
    use novarocks_query::execution_error::ClusterMemoryFailure;
    use novarocks_query::session_control::QueryCancelOutcome;

    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(29, 31), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    for (process_first, effect, code, name, message) in [
        (
            true,
            KnownCommitted,
            131_079,
            "EXCEEDED_LOCAL_MEMORY_LIMIT",
            "Worker process reached its memory limit of 16GB (jemalloc resident after purge 17GB)",
        ),
        (
            false,
            CommitUnknown,
            131_076,
            "CLUSTER_OUT_OF_MEMORY",
            "Query killed because the cluster is out of memory.",
        ),
    ] {
        let fixture = Fixture::configured_with_history(
            true,
            true,
            OutputMode::Rows,
            Duration::from_secs(120),
            None,
            ClientQueryHistoryConfig::default(),
            1,
        );
        let (entry, _) = fixture.register();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        *entry.delivery_panic.lock().unwrap() = Some((entered.clone(), release.clone()));
        // Publish a real nonterminal page while the application holds its return.
        let prefix = get(&fixture.registry, &entry, 0).await;
        let prefix_bytes = bytes(&prefix);
        let token = next(&prefix);
        let first = fixture.captured().scope.observation().admission;
        let control = &fixture.state.control;
        let second = control
            .register_session(SessionIdentity::client_statement(
                control.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let admission = fixture.state.host.clone();
        let waiter = control.begin_queued_governed_query_statement(
            second.token(),
            &admission,
            None,
            None,
            None,
        );
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(fixture.state.host.admission.snapshot().queued_queries, 1);
        let decision = entry.registration().decision().unwrap();
        let operation = decision.operation().unwrap();
        assert!(operation.authorize());
        fixture.release_execute();
        entered.wait().await;
        {
            let production = entry.production.lock().unwrap();
            assert!(production.delivering && !production.closed && production.outcome.is_none());
        }
        let pressure = || {
            fixture.state.control.cancel_session_statement(
                fixture.captured().session,
                QueryCancellationReason::ClusterMemory(ClusterMemoryFailure::Pressure),
            )
        };
        let process = process_memory_limit_error(task);
        if process_first {
            assert!(decision.fail(process));
            assert!(matches!(
                pressure(),
                QueryCancelOutcome::AlreadyRequested(_)
            ));
        } else {
            assert_eq!(pressure(), QueryCancelOutcome::Requested);
            assert!(!decision.fail(process));
        }
        // The effect is learned after failure selection but before the cut.
        operation.observe(
            PublicationFacts {
                disposition: Some(effect),
                confirmed_deletion: false,
            },
            true,
        );
        let cut = tokio::time::Instant::now() + Duration::from_millis(20);
        decision.shorten_cleanup(cut);
        tokio::time::advance(Duration::from_millis(19)).await;
        fixture.assert_retained_original();
        assert!(!decision.is_frozen());
        assert_eq!(first.released_at(), None);
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(fixture.state.host.admission.snapshot().queued_queries, 1);
        assert!(Arc::ptr_eq(
            &prefix,
            &get(&fixture.registry, &entry, 0).await
        ));
        tokio::time::advance(Duration::from_millis(1)).await;
        let terminal = get(&fixture.registry, &entry, token).await;
        assert_eq!(tokio::time::Instant::now(), cut);
        assert!(decision.is_frozen());
        assert_eq!(decision.facts().disposition, Some(effect));
        assert_eq!(first.released_at(), Some(cut));
        let std::task::Poll::Ready(Ok(owner)) = futures::poll!(&mut waiter) else {
            panic!("the original cut must wake Q2");
        };
        let snapshot = fixture.state.host.admission.snapshot();
        assert_eq!((snapshot.admitted_queries, snapshot.queued_queries), (1, 0));
        let wire = json(&terminal);
        assert!(wire.get("nextUri").is_none());
        assert_eq!(wire["error"]["errorCode"], code);
        assert_eq!(wire["error"]["errorName"], name);
        assert_eq!(wire["error"]["errorType"], "INSUFFICIENT_RESOURCES");
        assert_eq!(
            wire["error"]["message"],
            format!(
                "{message} (external effect disposition={effect:?} do_not_retry=true; do not retry statement)"
            )
        );
        assert!(!decision.protocol_fail(crate::fixtures::local_memory_limit_error(task, false)));
        for exited in [false, true] {
            if exited {
                release.wait().await;
                fixture.wait_for_terminal_drop().await;
            }
            assert_eq!(bytes(&prefix), prefix_bytes);
            assert!(Arc::ptr_eq(
                &terminal,
                &get(&fixture.registry, &entry, token).await
            ));
            assert_eq!(json(&terminal), wire);
            let reply = crate::query_detail::response(
                &fixture.state.control,
                &crate::fixtures::access("root"),
                entry.id.as_str(),
                false,
            )
            .await;
            let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
                .await
                .unwrap();
            let detail: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(detail["errorCode"]["code"], code);
            assert_eq!(detail["failureInfo"]["type"], name);
            assert_eq!(detail["failureInfo"]["message"], wire["error"]["message"]);
        }
        assert_eq!(fixture.state.opened.load(Ordering::Acquire), 1);
        assert_eq!(first.released_at(), Some(cut));
        assert_eq!(fixture.state.host.admission.snapshot().admitted_queries, 1);
        drop(owner);
        drop(second);
        assert_eq!(fixture.state.host.admission.snapshot().admitted_queries, 0);
        drop((prefix, terminal));
        fixture.registry.finalize().await;
    }
}

#[tokio::test(start_paused = true)]
async fn cluster_memory_settlement_retains_the_winning_message_and_replay() {
    use novarocks_query::execution_error::ClusterMemoryFailure::*;
    for (reason, expected_code, expected_message) in [
        (
            UserLimit(1024),
            131073,
            "Query exceeded distributed user memory limit of 1kB",
        ),
        (
            TotalLimit(1024),
            131073,
            "Query exceeded distributed total memory limit of 1kB",
        ),
        (
            Pressure,
            131076,
            "Query killed because the cluster is out of memory. Please try again in a few minutes.",
        ),
    ] {
        let fixture =
            Fixture::configured(true, true, OutputMode::Rows, Duration::from_secs(60), None);
        let (entry, _) = fixture.register();
        let token = next(get(&fixture.registry, &entry, 0).await.as_ref());
        let captured = fixture.captured();
        let outcome = fixture.state.control.cancel_session_statement(
            captured.session,
            QueryCancellationReason::ClusterMemory(reason),
        );
        assert_eq!(
            outcome,
            novarocks_query::session_control::QueryCancelOutcome::Requested
        );
        fixture.release_execute();
        let terminal = get(&fixture.registry, &entry, token).await;
        let wire = json(&terminal);
        assert_eq!(wire["error"]["errorCode"], expected_code);
        assert_eq!(wire["error"]["message"], expected_message);
        for pruned in [false, true] {
            let response = crate::query_detail::response(
                &fixture.state.control,
                &crate::fixtures::access("root"),
                entry.id.as_str(),
                pruned,
            )
            .await;
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let detail: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(detail["errorCode"]["code"], expected_code);
            if pruned {
                assert!(detail.get("failureInfo").is_none())
            } else {
                assert_eq!(detail["failureInfo"]["message"], expected_message);
            }
        }
        assert!(Arc::ptr_eq(
            &terminal,
            &get(&fixture.registry, &entry, token).await
        ));
        drop(terminal);
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[tokio::test]
async fn cluster_memory_wakes_append_without_changing_the_published_prefix() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::Backpressure,
        Duration::from_secs(60),
        None,
    );
    let (entry, _) = fixture.register();
    let page = get(&fixture.registry, &entry, 0).await;
    let token = next(&page);
    assert_eq!(
        json(&page)["data"],
        serde_json::json!([["x".repeat(crate::paging::PAGE_TARGET)]])
    );
    assert!(
        !entry
            .production
            .lock()
            .unwrap()
            .pipeline
            .as_ref()
            .unwrap()
            .can_append(true)
    );
    let captured = fixture.captured();
    let reason = QueryCancellationReason::ClusterMemory(
        novarocks_query::execution_error::ClusterMemoryFailure::Pressure,
    );
    assert_eq!(
        fixture
            .state
            .control
            .cancel_session_statement(captured.session, reason.clone()),
        novarocks_query::session_control::QueryCancelOutcome::Requested
    );
    assert_eq!(captured.cancellation.reason(), Some(reason));
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(Arc::ptr_eq(&page, &replay));
    drop((page, replay));
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["error"]["errorCode"], 131076);
    drop(terminal);
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

// Retain the actual last data page while the terminal owner runs independently
// of client traffic. The fixture only publishes facts from the original graph.
async fn finish_with_missing_stop(
    fixture: &Fixture,
) -> (Arc<QueryEntry>, u64, StatementExecutionWriter, TaskIdentity) {
    let window = capture_observation_window(fixture);
    let (entry, _) = fixture.register();
    let pending = get(&fixture.registry, &entry, 0).await;
    let (writer, task) = accept_observed_task(fixture, window.await.unwrap(), TaskState::Finished);
    writer
        .observe_counter(
            task.query_execution_id(),
            &CounterObservation::Expected(Arc::from([task])),
        )
        .unwrap();
    let token = next(&pending);
    drop(pending);
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, token).await;
    let terminal = next(&data);
    fixture.outcome(&entry).await;
    fixture.assert_decided();
    assert!(matches!(
        entry.state.lock().await.phase,
        Phase::Finishing { .. }
    ));
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        1
    );
    (entry, terminal, writer, task)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn successful_counter_cutoff_wakes_without_get_and_late_stop_only_updates_info() {
    for original_ms in [None, Some(10_000)] {
        let fixture = Fixture::configured(
            true,
            false,
            OutputMode::Rows,
            Duration::from_secs(180),
            original_ms,
        );
        let (entry, token, writer, task) = finish_with_missing_stop(&fixture).await;
        let limit = match original_ms {
            Some(_) => {
                tokio::time::Instant::from_std(fixture.captured().cancellation.deadline().unwrap())
            }
            None => tokio::time::Instant::now() + fixture.state.control.termination_timeout(),
        };
        let closed = writer.counter_observation_closed(task.query_execution_id());
        tokio::pin!(closed);
        assert!(futures::poll!(closed.as_mut()).is_pending());
        tokio::time::advance(limit - tokio::time::Instant::now() - Duration::from_millis(1)).await;
        assert!(matches!(
            entry.state.lock().await.phase,
            Phase::Finishing { .. }
        ));
        assert!(fixture.registry.heartbeat(&entry, token).await);
        tokio::time::advance(Duration::from_millis(1)).await;
        wait_settled(&entry).await;
        assert_eq!(tokio::time::Instant::now(), limit);
        assert!(futures::poll!(closed.as_mut()).is_ready());
        let page = get(&fixture.registry, &entry, token).await;
        let original = bytes(&page);
        let stats = &json(&page)["stats"];
        assert_eq!(stats["state"], "FINISHED");
        for field in [
            "physicalInputBytes",
            "processedBytes",
            "physicalWrittenBytes",
            "completedSplits",
        ] {
            assert!(stats.get(field).is_none(), "unexpected terminal {field}");
        }

        publish_stop(&writer, task);
        let detail = crate::query_detail::response(
            &fixture.state.control,
            &crate::fixtures::access("root"),
            entry.id.as_str(),
            false,
        )
        .await;
        assert_eq!(detail.status(), StatusCode::OK);
        let raw = axum::body::to_bytes(detail.into_body(), usize::MAX)
            .await
            .unwrap();
        let info: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(info["queryStats"]["physicalInputDataSize"], "20B");
        let row = &info["stages"]["stages"][0]["tasks"][0]["nova"];
        assert_eq!(row["taskCounters"]["physicalInputDataSize"], "11B");
        assert_eq!(row["exitCounters"]["physicalInputDataSize"], "20B");
        let replay = get(&fixture.registry, &entry, token).await;
        assert!(Arc::ptr_eq(&page, &replay));
        assert_eq!(bytes(&replay), original);
        drop((page, replay));
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn irreversible_loss_finishes_early_and_drain_releases_open_observers() {
    for drain in [false, true] {
        let fixture = Fixture::new(true, false, Duration::from_secs(180));
        let (entry, token, writer, task) = finish_with_missing_stop(&fixture).await;
        let before = tokio::time::Instant::now();
        let closed = writer.counter_observation_closed(task.query_execution_id());
        tokio::pin!(closed);
        assert!(futures::poll!(closed.as_mut()).is_pending());
        if drain {
            fixture.registry.finalize().await;
            assert!(matches!(entry.state.lock().await.phase, Phase::Expired));
        } else {
            writer
                .observe_counter(
                    task.query_execution_id(),
                    &CounterObservation::Unavailable(task),
                )
                .unwrap();
            wait_settled(&entry).await;
            let page = get(&fixture.registry, &entry, token).await;
            let stats = &json(&page)["stats"];
            assert_eq!(stats["state"], "FINISHED");
            assert!(stats.get("physicalInputBytes").is_none());
            drop(page);
            fixture.registry.finalize().await;
        }
        assert!(futures::poll!(closed.as_mut()).is_ready());
        assert_eq!(tokio::time::Instant::now(), before);
        fixture.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn idle_without_a_get_closes_first_delivery_but_does_not_truncate_statistics() {
    let fixture = Fixture::new(true, false, Duration::from_secs(2));
    let (entry, token, writer, task) = finish_with_missing_stop(&fixture).await;
    let observation = &fixture.registry.observation;
    let mut changes = observation.subscribe_terminal_deliveries();
    let last = entry.delivery.lock().unwrap().activity;
    fixture.registry.begin_drain();
    let drain_end = last + Duration::from_secs(30);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!fixture.registry.heartbeat(&entry, token + 1).await);
    assert_eq!(
        fixture.registry.get(&entry, token + 1).await.err(),
        Some(GetError::Status(StatusCode::NOT_FOUND))
    );
    assert_eq!(entry.delivery.lock().unwrap().activity, last);
    tokio::time::advance(Duration::from_secs(1)).await;
    changes.changed().await.unwrap();
    assert_eq!(tokio::time::Instant::now(), last + Duration::from_secs(2));
    assert_eq!(observation.pending_terminal_deliveries(), 0);
    assert_eq!(
        entry.delivery.lock().unwrap().first,
        FirstDelivery::Abandoned
    );
    assert!(matches!(
        entry.state.lock().await.phase,
        Phase::Finishing { .. }
    ));
    tokio::time::advance(Duration::from_secs(8)).await;
    assert!(tokio::time::Instant::now() < drain_end);
    publish_stop(&writer, task);
    wait_settled(&entry).await;
    assert_eq!(entry.delivery.lock().unwrap().activity, last);
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["stats"]["completedSplits"], 2);
    assert_eq!(observation.pending_terminal_deliveries(), 0);
    assert_eq!(
        entry.delivery.lock().unwrap().first,
        FirstDelivery::Abandoned
    );
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn last_waiting_get_rechecks_original_activity_without_renewing_it() {
    for keep in [true, false] {
        let fixture = Fixture::new(true, false, Duration::from_secs(2));
        let (entry, token, writer, task) = finish_with_missing_stop(&fixture).await;
        fixture.registry.begin_drain();
        let observation = &fixture.registry.observation;
        let mut changes = observation.subscribe_terminal_deliveries();
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut first = Box::pin(fixture.registry.get(&entry, token));
        let mut second = Box::pin(fixture.registry.get(&entry, token));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(entry.waiting_gets(), 2);
        let activity = tokio::time::Instant::now();
        assert_eq!(entry.delivery.lock().unwrap().activity, activity);
        tokio::time::advance(Duration::from_secs(3)).await;
        drop(first);
        tokio::task::yield_now().await;
        assert_eq!(entry.waiting_gets(), 1);
        assert_eq!(observation.pending_terminal_deliveries(), 1);
        assert_eq!(
            entry
                .delivery
                .lock()
                .unwrap()
                .deadline(fixture.idle_timeout),
            None
        );
        if keep {
            tokio::time::advance(Duration::from_secs(6)).await;
            publish_stop(&writer, task);
            let terminal = second.await.unwrap();
            assert_eq!(json(&terminal)["stats"]["completedSplits"], 2);
            assert_eq!(
                entry.delivery.lock().unwrap().first,
                FirstDelivery::Delivered
            );
        } else {
            let departure = tokio::time::Instant::now();
            drop(second);
            changes.changed().await.unwrap();
            assert_eq!(tokio::time::Instant::now(), departure);
            assert_eq!(
                entry.delivery.lock().unwrap().first,
                FirstDelivery::Abandoned
            );
            publish_stop(&writer, task);
            wait_settled(&entry).await;
        }
        assert_eq!(entry.delivery.lock().unwrap().activity, activity);
        assert_eq!(entry.waiting_gets(), 0);
        assert_eq!(observation.pending_terminal_deliveries(), 0);
        fixture.registry.finalize().await;
    }
}

#[tokio::test(start_paused = true)]
async fn accepted_get_tracks_a_no_row_statement_across_execution_and_statistics() {
    let fixture = Fixture::new(true, true, Duration::from_secs(2));
    let capture = capture_observation_window(&fixture);
    let (entry, _) = fixture.register();
    let marker = ResultRequest::default();
    let mut request = Box::pin(fixture.registry.get_response(
        &entry,
        0,
        Some(&marker),
        std::convert::identity,
    ));
    assert!(futures::poll!(&mut request).is_pending());
    assert!(marker.registered());
    let (writer, task) =
        accept_observed_task(&fixture, capture.await.unwrap(), TaskState::Finished);
    writer
        .observe_counter(
            task.query_execution_id(),
            &CounterObservation::Expected(Arc::from([task])),
        )
        .unwrap();
    let arrival = entry.delivery.lock().unwrap().activity;
    assert_eq!(entry.waiting_gets(), 1);
    tokio::time::advance(Duration::from_millis(500)).await;
    fixture.release_execute();
    fixture.outcome(&entry).await;
    assert!(futures::poll!(&mut request).is_pending());
    assert_eq!(entry.waiting_gets(), 1);
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        1
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(entry.delivery.lock().unwrap().activity, arrival);
    publish_stop(&writer, task);
    let terminal = request.await.unwrap();
    assert_eq!(json(&terminal)["updateType"], "USE");
    assert_eq!(entry.waiting_gets(), 0);
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        0
    );
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn drain_interrupts_pending_statistics_and_does_not_change_the_original_success() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let (entry, token, writer, task) = finish_with_missing_stop(&fixture).await;
    let marker = ResultRequest::default();
    let request =
        fixture
            .registry
            .get_response(&entry, token, Some(&marker), std::convert::identity);
    tokio::pin!(request);
    assert!(futures::poll!(&mut request).is_pending());
    assert!(marker.registered());
    fixture.registry.begin_drain();
    fixture.registry.close_result_requests();
    let rejected = ResultRequest::default();
    assert_eq!(
        fixture
            .registry
            .get_response(&entry, token, Some(&rejected), std::convert::identity)
            .await
            .err(),
        Some(GetError::Interrupt)
    );
    assert!(!rejected.registered());
    let cut = tokio::time::Instant::now();
    let ((), result) = tokio::join!(fixture.registry.drain_readers(cut), request);
    assert_eq!(result.err(), Some(GetError::Interrupt));
    assert_eq!(tokio::time::Instant::now(), cut);
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        0
    );
    assert_eq!(entry.delivery.lock().unwrap().first, FirstDelivery::Stopped);
    assert!(matches!(
        entry.state.lock().await.phase,
        Phase::Finishing { .. }
    ));
    assert_eq!(
        fixture.observe(entry.id.as_str(), false).unwrap().state,
        ClientQueryState::Finished
    );
    assert_eq!(fixture.captured().cancellation.reason(), None);
    publish_stop(&writer, task);
    wait_settled(&entry).await;
    assert_eq!(entry.delivery.lock().unwrap().first, FirstDelivery::Stopped);
    fixture.registry.finalize().await;
}
