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

use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
use novarocks_execution_types::task_execution::task_stop::{TaskFinalCounters, TaskStopVersion};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    FinalTaskInfo, OperatorCounter, OperatorStats, SafeDetail, TaskExecutionCounters,
    TaskOutputFacts, TaskResourceFacts, TaskState, TaskStatus, TaskStatusVersion,
};
use novarocks_proto::novarocks::task_status_stream_event::Event;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{
    CoveredCatchUpComplete, CoveredObservationBookmark, CoveredStatusStreamEvent,
    CoveredStatusStreamFact, RevisionStatusSubscription, decode_revision_status_event,
    decode_revision_status_subscription, encode_revision_status_event,
    encode_revision_status_subscription,
};
use novarocks_rpc_codec::status::{
    decode_final_task_info, decode_task_status, encode_final_task_info, encode_task_status,
};
use prost::Message;
use std::num::NonZeroU64;

fn node_execution_and_task() -> (NodeExecutionRef, TaskIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(13, 14), AttemptId::new(1).unwrap()).unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    (
        NodeExecutionRef::new(
            execution,
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        ),
        TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(2).unwrap(),
            backend,
        ),
    )
}

#[test]
fn task_resource_memory_round_trip_preserves_presence() {
    let (_, task) = node_execution_and_task();
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(15).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    for (current, peak, cumulative) in [
        (None, None, None),
        (Some(0), Some(0), Some(0.0)),
        (Some(9), Some(27), Some(57.5)),
        (None, Some(27), Some(57.5)),
    ] {
        let mut facts = TaskResourceFacts::empty();
        if let Some(value) = current {
            facts = facts.with_memory_reservation_bytes(value);
        }
        if let Some(value) = peak {
            facts = facts.with_peak_memory_reservation_bytes(value);
        }
        if let Some(value) = cumulative {
            facts = facts
                .try_with_cumulative_user_memory_byte_millis(value)
                .unwrap();
        }
        let expected = status.clone().with_resources(facts).with_split_progress(
            vec![novarocks_execution_types::SplitProgress {
                plan_node_id: novarocks_execution_types::PlanNodeId::new(4).unwrap(),
                received_through: Some(0),
                dequeued_through: None,
                queued_items: 1,
                queued_bytes: 70 << 20,
                window_bytes: 64 << 20,
                closed: false,
            }]
            .into(),
        );
        let wire = encode_task_status(&expected);
        let encoded = wire.encode_to_vec();
        let decoded = novarocks_proto::novarocks::TaskStatus::decode(encoded.as_slice()).unwrap();
        let resources = decoded.resources.as_ref().unwrap();
        assert_eq!(resources.memory_reservation_bytes, current);
        assert_eq!(resources.peak_memory_reservation_bytes, peak);
        assert_eq!(resources.cumulative_user_memory_byte_millis, cumulative);
        assert_eq!(
            decode_task_status(&decoded, FieldPath::root("task")).unwrap(),
            expected
        );
    }
    for invalid in [-1.0, f64::INFINITY, f64::NAN] {
        let mut wire = encode_task_status(&status);
        wire.resources
            .as_mut()
            .unwrap()
            .cumulative_user_memory_byte_millis = Some(invalid);
        let error = decode_task_status(&wire, FieldPath::root("task")).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cumulative_user_memory_byte_millis")
        );
    }
}

#[test]
fn running_and_stopped_cpu_distinguish_unavailable_from_no_work() {
    let (_, task) = node_execution_and_task();
    let running = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    for (counters, expected) in [
        (TaskExecutionCounters::default(), None),
        (TaskExecutionCounters::no_work(), Some(0)),
    ] {
        let status = running.clone().with_execution_counters(counters);
        let wire = encode_task_status(&status).encode_to_vec();
        let decoded = novarocks_proto::novarocks::TaskStatus::decode(wire.as_slice()).unwrap();
        assert_eq!(
            decoded.execution_counters.as_ref().unwrap().cpu_time_nanos,
            expected
        );
        assert_eq!(
            decode_task_status(&decoded, FieldPath::root("task")).unwrap(),
            status
        );

        let frame = CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                counters,
            )),
            source_revision: Some(3),
        };
        let wire = encode_revision_status_event(&frame)
            .unwrap()
            .encode_to_vec();
        let decoded =
            novarocks_proto::novarocks::TaskStatusStreamEvent::decode(wire.as_slice()).unwrap();
        let Some(Event::FinalCounters(receipt)) = &decoded.event else {
            panic!("expected actual-stop counters");
        };
        assert_eq!(
            receipt.final_counters.as_ref().unwrap().cpu_time_nanos,
            expected
        );
        assert_eq!(
            decode_revision_status_event(&decoded, FieldPath::root("frame")).unwrap(),
            frame
        );
    }
}

#[test]
fn blocked_driver_facts_keep_their_presence_in_statuses_and_stop_receipts() {
    let (_, task) = node_execution_and_task();
    let status = |state| {
        TaskStatus::try_new(
            task,
            TaskStatusVersion::new(2).unwrap(),
            state,
            None,
            TaskOutputFacts::new(state == TaskState::Finished),
        )
        .unwrap()
    };
    for (blocked_drivers, waiting_for_memory) in [
        (None, None),
        (Some(0), Some(false)),
        (Some(3), None),
        (None, Some(true)),
        (Some(3), Some(true)),
        (Some(u64::MAX), Some(false)),
    ] {
        let counters = TaskExecutionCounters {
            running_drivers: Some(4),
            blocked_drivers,
            waiting_for_memory,
            ..TaskExecutionCounters::default()
        };
        let facts = [
            CoveredStatusStreamFact::Status(
                status(TaskState::Running).with_execution_counters(counters),
            ),
            CoveredStatusStreamFact::Status(
                status(TaskState::Finished).with_execution_counters(counters),
            ),
            CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                counters,
            )),
        ];
        for (index, fact) in facts.into_iter().enumerate() {
            let frame = CoveredStatusStreamEvent {
                fact,
                source_revision: Some(index as u64 + 1),
            };
            let wire = encode_revision_status_event(&frame)
                .unwrap()
                .encode_to_vec();
            let decoded =
                novarocks_proto::novarocks::TaskStatusStreamEvent::decode(wire.as_slice()).unwrap();
            let counters = match decoded.event.as_ref().unwrap() {
                Event::TaskStatus(status) => status.execution_counters.as_ref(),
                Event::FinalCounters(receipt) => receipt.final_counters.as_ref(),
                _ => None,
            }
            .unwrap();
            assert_eq!(counters.running_drivers, Some(4));
            assert_eq!(counters.blocked_drivers, blocked_drivers);
            assert_eq!(counters.waiting_for_memory, waiting_for_memory);
            assert_eq!(
                decode_revision_status_event(&decoded, FieldPath::root("frame")).unwrap(),
                frame
            );
        }
    }
}

/// Both carriers keep unknown, known zero and full-width measurements apart.
#[test]
fn execution_measurements_keep_their_presence_in_statuses_and_stop_receipts() {
    let (_, task) = node_execution_and_task();
    let full = TaskExecutionCounters {
        scheduled_nanos: Some(u64::MAX),
        physical_input_read_nanos: Some(u64::MAX - 1),
        physical_input_rows: Some(u64::MAX - 2),
        internal_network_input_rows: Some(u64::MAX - 3),
        processed_bytes: Some(u64::MAX - 4),
        output_rows: Some(u64::MAX - 5),
        output_bytes: Some(u64::MAX - 6),
        written_rows: Some(u64::MAX - 7),
        logical_written_bytes: Some(u64::MAX - 8),
        ..TaskExecutionCounters::no_work()
    };
    let partial = TaskExecutionCounters {
        physical_input_rows: Some(7),
        output_bytes: Some(0),
        logical_written_bytes: Some(13),
        ..TaskExecutionCounters::default()
    };
    for counters in [
        full,
        partial,
        TaskExecutionCounters::no_work(),
        TaskExecutionCounters::default(),
    ] {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::new(false),
        )
        .unwrap()
        .with_execution_counters(counters);
        for fact in [
            CoveredStatusStreamFact::Status(status),
            CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                counters,
            )),
        ] {
            let frame = CoveredStatusStreamEvent {
                fact,
                source_revision: Some(1),
            };
            let bytes = encode_revision_status_event(&frame)
                .unwrap()
                .encode_to_vec();
            let wire = novarocks_proto::novarocks::TaskStatusStreamEvent::decode(bytes.as_slice())
                .unwrap();
            let sent = match wire.event.as_ref().unwrap() {
                Event::TaskStatus(status) => status.execution_counters.as_ref(),
                Event::FinalCounters(receipt) => receipt.final_counters.as_ref(),
                _ => None,
            }
            .unwrap();
            assert_eq!(
                [
                    sent.scheduled_nanos,
                    sent.physical_input_read_nanos,
                    sent.physical_input_rows,
                    sent.internal_network_input_rows,
                    sent.processed_bytes,
                    sent.output_rows,
                    sent.output_bytes,
                    sent.written_rows,
                    sent.logical_written_bytes,
                ],
                [
                    counters.scheduled_nanos,
                    counters.physical_input_read_nanos,
                    counters.physical_input_rows,
                    counters.internal_network_input_rows,
                    counters.processed_bytes,
                    counters.output_rows,
                    counters.output_bytes,
                    counters.written_rows,
                    counters.logical_written_bytes,
                ]
            );
            assert_eq!(
                decode_revision_status_event(&wire, FieldPath::root("frame")).unwrap(),
                frame
            );
        }
    }
}

#[test]
fn terminal_progress_and_final_counters_use_independent_versions_and_presence() {
    let (_, task) = node_execution_and_task();
    let progress = TaskExecutionCounters {
        completed_drivers: Some(1),
        physical_written_bytes: Some(0),
        committed_write_rows: Some(10),
        unknown_write_rows: Some(3),
        cpu_time_nanos: Some(1_500_001),
        ..TaskExecutionCounters::default()
    };
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(15).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap()
    .with_execution_counters(progress);
    let stopped = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        TaskExecutionCounters {
            physical_written_bytes: Some(24),
            committed_write_rows: Some(13),
            unknown_write_rows: Some(0),
            cpu_time_nanos: Some(1_500_002),
            ..progress
        },
    );
    let frames = [
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(status),
            source_revision: Some(100),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::FinalCounters(stopped),
            source_revision: Some(101),
        },
    ];
    let path = FieldPath::root("frame");
    for frame in &frames {
        let wire = encode_revision_status_event(frame).unwrap();
        let payload = wire.encode_to_vec();
        let wire =
            novarocks_proto::novarocks::TaskStatusStreamEvent::decode(payload.as_slice()).unwrap();
        let decoded = decode_revision_status_event(&wire, path.clone()).unwrap();
        assert_eq!(&decoded, frame);
    }

    let replay = CoveredStatusStreamEvent {
        source_revision: None,
        ..frames[1].clone()
    };
    let mut wire = encode_revision_status_event(&replay).unwrap();
    assert_eq!(
        decode_revision_status_event(&wire, path.clone()).unwrap(),
        replay
    );

    let Some(Event::FinalCounters(receipt)) = wire.event.as_mut() else {
        panic!("expected actual-stop counters");
    };
    receipt.version = 0;
    assert!(decode_revision_status_event(&wire, path.clone()).is_err());
    let Some(Event::FinalCounters(receipt)) = wire.event.as_mut() else {
        unreachable!()
    };
    receipt.version = TaskStopVersion::FIRST.get();
    receipt.final_counters = None;
    let error = decode_revision_status_event(&wire, path).unwrap_err();
    assert!(error.to_string().contains("final_counters"));
}

#[test]
fn actual_stop_summary_retains_measured_zero_and_explicit_truncation() {
    let (_, task) = node_execution_and_task();
    let receipt = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::new(7).unwrap(),
        TaskExecutionCounters {
            processed_rows: Some(14),
            ..TaskExecutionCounters::default()
        },
    );
    let key = receipt.final_info_key();
    let operator = OperatorStats::new(9, SafeDetail::new("Scan").unwrap())
        .with_lane_inputs(novarocks_execution_types::LaneInputStats::NotApplicable)
        .with_output_rows(0)
        .with_counters(vec![OperatorCounter::new(
            SafeDetail::new("readerCloses").unwrap(),
            0,
        )])
        .with_counters_truncated();
    let summary = FinalTaskInfo::new(key, vec![operator], true);
    let bytes = encode_final_task_info(&summary).encode_to_vec();
    let wire = novarocks_proto::novarocks::FinalTaskInfo::decode(bytes.as_slice()).unwrap();
    let decoded = decode_final_task_info(key, &wire, FieldPath::root("info")).unwrap();
    assert_eq!(decoded, summary);
    assert_eq!(decoded.operator_stats()[0].input_rows(), None);
    assert_eq!(decoded.operator_stats()[0].output_rows(), Some(0));
    assert_eq!(decoded.operator_stats()[0].counters()[0].value(), 0);
    assert!(decoded.operator_stats()[0].counters_truncated());
    assert!(decoded.operator_stats_truncated());
    assert_eq!(receipt.final_counters().processed_rows, Some(14));
}

#[test]
fn covered_frame_roundtrip_and_nonzero_rejections() {
    let (_, task) = node_execution_and_task();
    let frames = [
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(TaskStatus::created(task)),
            source_revision: Some(1),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            )),
            source_revision: Some(2),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation: 7,
                initial_cut: 4,
            }),
            source_revision: None,
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: 7,
                sequence: 1,
                covered_prefix: 4,
                source_cut: 5,
            }),
            source_revision: None,
        },
    ];
    for frame in &frames {
        let wire = encode_revision_status_event(frame).unwrap();
        let decoded = decode_revision_status_event(&wire, FieldPath::root("frame")).unwrap();
        assert_eq!(&decoded, frame);
    }
    let mut zero_revision = encode_revision_status_event(&frames[0]).unwrap();
    zero_revision.source_revision = Some(0);
    assert!(decode_revision_status_event(&zero_revision, FieldPath::root("zero_rev")).is_err());
    let mut bad_bookmark = encode_revision_status_event(frames.last().unwrap()).unwrap();
    bad_bookmark.source_revision = Some(6);
    assert!(decode_revision_status_event(&bad_bookmark, FieldPath::root("bad_bookmark")).is_err());
    let bad_prefix = CoveredStatusStreamEvent {
        fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
            generation: 7,
            sequence: 1,
            covered_prefix: 6,
            source_cut: 5,
        }),
        source_revision: None,
    };
    assert!(encode_revision_status_event(&bad_prefix).is_err());
}

#[test]
fn revision_subscription_is_exactly_node_execution_generation_and_revision() {
    use novarocks_proto::novarocks as wire;

    // Derive an independent encoding for just the three permitted fields.
    #[derive(Clone, PartialEq, Message)]
    struct Subscription {
        #[prost(message, optional, tag = "1")]
        node_execution: Option<wire::NodeExecutionRef>,
        #[prost(uint64, tag = "4")]
        generation: u64,
        #[prost(uint64, tag = "8")]
        resume_revision: u64,
    }

    let (node_execution, _) = node_execution_and_task();
    let path = FieldPath::root("subscribe");
    for resume_revision in [0, 127, 128, u64::MAX] {
        let request = RevisionStatusSubscription {
            node_execution,
            generation: NonZeroU64::new(10).unwrap(),
            resume_revision,
        };
        let wire = encode_revision_status_subscription(request);
        let bytes = wire.encode_to_vec();
        let independent = Subscription {
            node_execution: Some(novarocks_rpc_codec::identity::encode_node_execution_ref(
                node_execution,
            )),
            generation: 10,
            resume_revision,
        };
        assert_eq!(bytes, independent.encode_to_vec());
        let mut decoded = wire::SubscribeTaskStatusRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_revision_status_subscription(&decoded, path.clone()).unwrap(),
            request
        );
        decoded.generation = 0;
        assert!(decode_revision_status_subscription(&decoded, path.clone()).is_err());
    }
}

#[test]
fn local_memory_limit_round_trip_keeps_signed_detail_target_and_delta() {
    use novarocks_execution_types::task_execution::status::{TaskFailure, TerminationDetail};

    use novarocks_execution_types::{
        failure::{
            FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
            memory_reason,
        },
        local_memory::{LocalMemoryConsumers, LocalMemoryLimitFacts},
    };

    fn limit_fact(
        requested: u64,
        growth: Option<u64>,
        committed: Option<u64>,
        request: bool,
    ) -> FailureFact {
        FailureFact::new(
            FailureClass::Resource,
            memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
        )
        .with_resource(ResourceFacts {
            request_scope: request.then_some(ResourceScope::Request),
            constraint_scope: Some(ResourceScope::Query),
            dimension: ResourceDimension::Bytes,
            requested: Some(requested),
            required_growth: growth,
            limit: Some(1024),
            live: None,
            committed,
        })
    }

    let (_, task) = node_execution_and_task();
    let fact = limit_fact(1152, Some(896), None, true);
    let detail = SafeDetail::new("local-memory-consumers-v1;-264;s1:256;").unwrap();
    let original = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Failed,
        Some(TerminationDetail::Failed(TaskFailure::new(fact, detail))),
        TaskOutputFacts::default(),
    )
    .unwrap();
    let bytes = encode_task_status(&original).encode_to_vec();
    let wire = novarocks_proto::novarocks::TaskStatus::decode(bytes.as_slice()).unwrap();
    let status = decode_task_status(&wire, FieldPath::root("task")).unwrap();
    assert_eq!(original, status);
    let Some(TerminationDetail::Failed(error)) = status.termination() else {
        panic!("missing failure")
    };
    let detail = error.detail().as_str();
    assert_eq!(
        LocalMemoryLimitFacts::from_failure(error.fact(), detail),
        Some(LocalMemoryLimitFacts {
            limit_bytes: 1024,
            allocated_bytes: -264,
            delta_bytes: 896,
        })
    );
    assert_eq!(LocalMemoryConsumers::decode(detail).unwrap()[0].bytes, 256);
}

#[test]
fn process_limit_round_trip_keeps_the_process_bound_and_post_purge_resident() {
    use novarocks_execution_types::{
        failure::{
            FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope,
            memory_reason,
        },
        local_memory::{LocalMemoryLimitFacts, ProcessMemoryLimitFacts},
        task_execution::status::{TaskFailure, TerminationDetail},
    };

    let (_, task) = node_execution_and_task();
    let fact = FailureFact::new(
        FailureClass::Resource,
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
    )
    .with_resource(ResourceFacts {
        request_scope: None,
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Bytes,
        requested: None,
        required_growth: None,
        limit: Some(1024),
        live: Some(1152),
        committed: None,
    });
    let detail = SafeDetail::new("Worker process reached its memory limit").unwrap();
    let original = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Failed,
        Some(TerminationDetail::Failed(TaskFailure::new(fact, detail))),
        TaskOutputFacts::default(),
    )
    .unwrap();
    let bytes = encode_task_status(&original).encode_to_vec();
    let wire = novarocks_proto::novarocks::TaskStatus::decode(bytes.as_slice()).unwrap();
    let status = decode_task_status(&wire, FieldPath::root("task")).unwrap();
    assert_eq!(original, status);
    let Some(TerminationDetail::Failed(error)) = status.termination() else {
        panic!("missing process failure")
    };
    let detail = error.detail().as_str();
    assert_eq!(
        ProcessMemoryLimitFacts::from_failure(error.fact(), detail),
        Some(ProcessMemoryLimitFacts {
            limit_bytes: 1024,
            resident_after_purge_bytes: 1152
        })
    );
    assert_eq!(
        LocalMemoryLimitFacts::from_failure(error.fact(), detail),
        None
    );
}

#[test]
fn task_diagnostics_tell_unobserved_from_zero() {
    use novarocks_execution_types::{TaskDiagnostics, UnixMillis};
    let (_, task) = node_execution_and_task();
    let path = || FieldPath::root("status");
    let silent = encode_task_status(&TaskStatus::created(task));
    assert_eq!(
        decode_task_status(&silent, path()).unwrap().diagnostics(),
        None
    );
    for diagnostics in [
        TaskDiagnostics::default(),
        TaskDiagnostics {
            created_at: Some(UnixMillis(0)),
            first_start_at: Some(UnixMillis(10)),
            last_start_at: Some(UnixMillis(20)),
            last_end_at: Some(UnixMillis(90)),
            ended_at: Some(UnixMillis(120)),
            blocked: Some(std::time::Duration::from_nanos(7)),
            buffered_bytes: Some(0),
        },
    ] {
        let status = TaskStatus::created(task).with_diagnostics(diagnostics);
        let bytes = encode_task_status(&status).encode_to_vec();
        let wire = novarocks_proto::novarocks::TaskStatus::decode(bytes.as_slice()).unwrap();
        assert_eq!(decode_task_status(&wire, path()).unwrap(), status);
    }
}

#[test]
fn operator_positions_and_nanoseconds_survive_both_task_reads() {
    use novarocks_execution_types::{
        DriverStats, FinalTaskInfoKey, OperatorPosition, OperatorTime, OperatorTimes, TaskInfo,
        TaskInfoUnavailable, UnixMillis,
    };
    use novarocks_rpc_codec::status::{decode_task_info_response, encode_task_info_response};
    use std::time::Duration;
    let (_, task) = node_execution_and_task();
    let time = |cpu, wall| OperatorTime {
        cpu: Duration::from_nanos(cpu),
        wall: Duration::from_nanos(wall),
    };
    let row = OperatorStats::new(9, SafeDetail::new("scan").unwrap())
        .with_position(OperatorPosition {
            pipeline_id: 4 * i32::MAX as u64 + 2,
            operator_id: 0,
        })
        .with_input_bytes(0)
        .with_output_bytes(72_008)
        .with_instances(3)
        .with_times(OperatorTimes {
            add_input: time(1, 2),
            get_output: time(3, 4),
            finish: time(5, 6),
            blocked: Duration::from_nanos(7),
        });
    assert_eq!(row.times().unwrap().execution(), time(9, 12));

    let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
    let last = FinalTaskInfo::new(key, vec![row.clone()], false);
    let mut wire = encode_final_task_info(&last);
    let path = || FieldPath::root("info");
    assert_eq!(decode_final_task_info(key, &wire, path()).unwrap(), last);
    wire.operator_stats[0].operator_id = None;
    assert!(decode_final_task_info(key, &wire, path()).is_err());

    let info = TaskInfo {
        status: TaskStatus::created(task),
        operators: vec![row.clone()],
        drivers: vec![DriverStats {
            pipeline_id: 2,
            started_at: Some(UnixMillis(10)),
            cpu: Duration::from_nanos(5),
            scheduled: Duration::from_nanos(6),
            blocked: Duration::ZERO,
            operators: vec![row],
        }],
    };
    let wire = encode_task_info_response(Ok(&info));
    assert_eq!(
        decode_task_info_response(task, &wire, path()).unwrap(),
        Ok(info)
    );
    // A reply about another Task is a protocol error, never an answer.
    let other = TaskIdentity::new(
        task.query_execution_id(),
        task.stage_id(),
        TaskId::new(task.task_id().get() + 1).unwrap(),
        task.worker_process_id(),
    );
    assert!(decode_task_info_response(other, &wire, path()).is_err());
    for reason in [
        TaskInfoUnavailable::NotFound,
        TaskInfoUnavailable::NotReadable,
        TaskInfoUnavailable::ReplyCapacityExceeded,
    ] {
        let wire = encode_task_info_response(Err(reason));
        assert_eq!(
            decode_task_info_response(task, &wire, path()).unwrap(),
            Err(reason)
        );
    }
}
