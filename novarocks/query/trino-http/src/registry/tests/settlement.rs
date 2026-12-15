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
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    TaskExecutionCounters, TaskOutputFacts, TaskResourceFacts, TaskState, TaskStatus,
    TaskStatusVersion,
    identity::TaskIdentity,
    task_execution::task_convergence::{TaskConvergenceReceipt, TaskConvergenceVersion},
};
use novarocks_query::query_control::{
    StatementExecutionWriter, StatementStagePlan, StatementTaskAcceptance, StatementTaskObservation,
};
use novarocks_workload_control::ResultWindowAlias;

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
    let charge = window.reserve_payload_bytes(retention_bytes).unwrap();
    writer
        .register_retained_attempt(
            task,
            vec![StatementStagePlan {
                stage: task.stage_id(),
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
            convergence: None,
        }])
        .unwrap();
    writer
}

pub(super) fn local_memory_limit_error(task: TaskIdentity) -> QueryServiceError {
    use novarocks_execution_types::{
        TaskFailurePhase,
        failure::{
            FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
            memory_reason,
        },
        local_memory::{LocalMemoryConsumer, LocalMemoryConsumerBytes, LocalMemoryConsumers},
    };
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};

    let failure = FailureFact::new(
        FailureClass::Resource,
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Query),
        dimension: ResourceDimension::Bytes,
        requested: Some(512),
        required_growth: None,
        limit: Some(1_024),
        live: None,
        committed: Some(1_536),
    });
    let consumers = LocalMemoryConsumers::encode(&[
        LocalMemoryConsumerBytes {
            consumer: LocalMemoryConsumer::Stage(task.stage_id()),
            bytes: 1_280,
        },
        LocalMemoryConsumerBytes {
            consumer: LocalMemoryConsumer::Named("RuntimeFilter"),
            bytes: 256,
        },
    ])
    .unwrap();
    QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
        failure,
        consumers,
        ExecutionFailureSite::Task {
            identity: task,
            phase: TaskFailurePhase::Execution,
        },
    ))
}

fn observe_complete_receipt(writer: &StatementExecutionWriter, task: TaskIdentity) {
    let receipt = TaskConvergenceReceipt::actual_stopped(
        task,
        TaskConvergenceVersion::FIRST,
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
        .observe_tasks(vec![StatementTaskObservation {
            identity: task,
            acceptance: None,
            status: None,
            convergence: Some(receipt),
        }])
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
    drop(data);

    let request = |registry: Arc<TrinoQueryRegistry>, entry: Arc<QueryEntry>| {
        tokio::spawn(async move { get(&registry, &entry, terminal_token).await })
    };
    let first = request(Arc::clone(&fixture.registry), Arc::clone(&entry));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(entry.state.lock().await.phase, Phase::Finishing { .. }) {
                break;
            }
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
    assert!(fixture.registry.heartbeat(&entry).await);
    assert!(fixture.registry.cancel(&entry).await);
    assert!(entry.command.borrow().is_none());
    assert!(!first.is_finished());
    assert!(!retry.is_finished());
    assert_eq!(
        fixture.registry.get(&entry, data_token).await.err(),
        Some(StatusCode::GONE)
    );
    first.abort();
    assert!(first.await.err().unwrap().is_cancelled());
    let another_retry = request(Arc::clone(&fixture.registry), Arc::clone(&entry));

    observe_complete_receipt(&writer, task);
    observe_complete_receipt(&writer, task);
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
            "root",
            entry.id.as_str(),
            pruned,
        );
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
            "other-user",
            entry.id.as_str(),
            false,
        )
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
    let task = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(29, 31), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(u32::MAX).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let fixture = Fixture::configured(
        true,
        false,
        OutputMode::LocalMemoryLimit(task),
        Duration::from_secs(60),
        None,
    );
    let window = capture_observation_window(&fixture);
    let (entry, _) = fixture.register();
    let pending = get(&fixture.registry, &entry, 0).await;
    let writer = observe_task(&fixture, window.await.unwrap(), TaskState::Running, task);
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
        "Query exceeded per-node memory limit of 1kB [Allocated: 1.50kB, Delta: 512B, Top Consumers: {Stage 0=1.25kB, RuntimeFilter=256B}]"
    );
    let detail =
        crate::query_detail::response(&fixture.state.control, "root", entry.id.as_str(), false);
    let detail = axum::body::to_bytes(detail.into_body(), usize::MAX)
        .await
        .unwrap();
    let detail: serde_json::Value = serde_json::from_slice(&detail).unwrap();
    assert_eq!(detail["stages"]["outputStageId"], format!("{}.0", entry.id));
    assert_eq!(
        detail["stages"]["stages"][0]["stageId"],
        wire["id"].as_str().unwrap().to_owned() + ".0"
    );
    assert_eq!(detail["errorCode"]["code"], 131_079);
    let replay = get(&fixture.registry, &entry, terminal_token).await;
    assert!(Arc::ptr_eq(&replay, &terminal));
    drop((writer, terminal, replay));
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
            fixture
                .state
                .control
                .kill_client_query(
                    requester.token(),
                    entry.id.as_str(),
                    Some("stop while the original task is closing"),
                    ClientQueryTime::now(),
                )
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

        observe_complete_receipt(&writer, task);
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
        fixture.assert_live_original();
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
        assert!(window.is_for_scope(&original.scope));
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
            // backing. Retain them across logical ACK beside Page custody.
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
        // Logical ACK/DELETE/finalize have settled the original protocol once,
        // but cannot refund the real backing still held by the old HTTP write.
        assert!(weak_page.upgrade().is_some());
        assert_eq!(
            fixture
                .state
                .host
                .observation()
                .snapshot()
                .root_responsibilities,
            1
        );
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
            fixture
                .state
                .host
                .observation()
                .snapshot()
                .root_responsibilities,
            1
        );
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
            fixture
                .state
                .host
                .observation()
                .snapshot()
                .root_responsibilities,
            1
        );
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

#[tokio::test]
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
                    fixture.assert_live_original();
                }
                let join = begin_late_command(&fixture, &entry, command).await;
                if !published {
                    assert_eq!(
                        fixture
                            .state
                            .host
                            .observation()
                            .snapshot()
                            .root_responsibilities,
                        1
                    );
                    assert_eq!(fixture.state.completed.load(Ordering::Acquire), 0);
                    fixture.release_execute();
                }
                if let Some(join) = join {
                    join.await.unwrap();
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
                fixture.assert_released().await;
                fixture.registry.finalize().await;
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn public_uris_exhaust_the_original_result_budget_and_settle_once() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let window = capture_observation_window(&fixture);
    let base = format!("https://example.org/{}", "p".repeat(128 * 1024));
    let (entry, _) = fixture.register_at(&base, "SELECT fixture".into(), None);
    let pending = get(&fixture.registry, &entry, 0).await;
    let token = next(&pending);
    let window = window.await.unwrap();
    // Keep enough for the source, scratch and old fixed framing. The two
    // full URI-bearing slots cannot fit, even after the heartbeat exits.
    let remaining = 512 * 1024;
    let blocker = window
        .reserve_payload_bytes(window.payload_capacity_bytes() - remaining)
        .unwrap();
    drop(pending);
    fixture.release_execute();
    let terminal = get(&fixture.registry, &entry, token).await;
    let wire = json(&terminal);
    assert_eq!(wire["error"]["errorName"], "GENERIC_INSUFFICIENT_RESOURCES");
    assert_eq!(wire["infoUri"], format!("{base}/v1/query/{}", entry.id));
    assert!(wire.get("nextUri").is_none());
    assert!(wire.get("data").is_none());
    let replay = get(&fixture.registry, &entry, token).await;
    assert!(Arc::ptr_eq(&replay, &terminal));
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    assert_eq!(
        fixture.observe(entry.id.as_str(), false).unwrap().state,
        ClientQueryState::Failed
    );
    drop((blocker, window));
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}
