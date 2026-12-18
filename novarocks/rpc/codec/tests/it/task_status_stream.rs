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

use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
use novarocks_execution_types::task_execution::operation::QuiesceParticipationReceipt;
use novarocks_execution_types::task_execution::participation_convergence::{
    ParticipationConvergenceReceipt, ParticipationConvergenceState, ParticipationConvergenceVersion,
};
use novarocks_execution_types::task_execution::task_convergence::{
    TaskConvergenceReceipt, TaskConvergenceVersion,
};
use novarocks_execution_types::task_execution::transition::ParticipationState;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    FinalTaskInfo, OperatorCounter, OperatorStatistics, SafeDetail, TaskExecutionCounters,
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

fn participation_and_task() -> (ParticipationRef, TaskIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(13, 14), AttemptId::new(1).unwrap()).unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    (
        ParticipationRef::new(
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
fn task_resource_memory_round_trip_preserves_presence_and_other_metrics() {
    let (_, task) = participation_and_task();
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(15).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    let original = TaskResourceFacts::empty()
        .with_running_drivers(3)
        .with_cpu_time(std::time::Duration::from_millis(4));
    for (current, peak, cumulative) in [
        (None, None, None),
        (Some(0), Some(0), Some(0.0)),
        (Some(9), Some(27), Some(57.5)),
        (None, Some(27), Some(57.5)),
    ] {
        let mut facts = original;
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
fn terminal_progress_and_final_counters_use_independent_versions_and_presence() {
    let (_, task) = participation_and_task();
    let progress = TaskExecutionCounters {
        completed_drivers: Some(1),
        physical_written_bytes: Some(0),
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
    let stopped = TaskConvergenceReceipt::actual_stopped(
        task,
        TaskConvergenceVersion::FIRST,
        TaskExecutionCounters {
            physical_written_bytes: Some(24),
            ..progress
        },
    );
    let frames = [
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(status),
            source_revision: Some(100),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::TaskConvergence(stopped),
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

    let Some(Event::TaskConvergence(receipt)) = wire.event.as_mut() else {
        panic!("expected task convergence");
    };
    receipt.final_counters = None;
    let error = decode_revision_status_event(&wire, path).unwrap_err();
    assert!(error.to_string().contains("final_counters"));
}

#[test]
fn actual_stop_summary_retains_measured_zero_and_explicit_truncation() {
    let (_, task) = participation_and_task();
    let receipt = TaskConvergenceReceipt::actual_stopped(
        task,
        TaskConvergenceVersion::new(7).unwrap(),
        TaskExecutionCounters {
            processed_rows: Some(14),
            ..TaskExecutionCounters::default()
        },
    );
    let key = receipt.final_info_key();
    let operator = OperatorStatistics::new(9, SafeDetail::new("Scan").unwrap())
        .with_output_rows(0)
        .with_counters(vec![OperatorCounter::new(
            SafeDetail::new("readerCloses").unwrap(),
            0,
        )])
        .with_counters_truncated();
    let summary = FinalTaskInfo::try_new(key, vec![operator], true).unwrap();
    let bytes = encode_final_task_info(&summary).encode_to_vec();
    let wire = novarocks_proto::novarocks::FinalTaskInfo::decode(bytes.as_slice()).unwrap();
    let decoded = decode_final_task_info(key, &wire, FieldPath::root("info")).unwrap();
    assert_eq!(decoded, summary);
    assert_eq!(decoded.operator_statistics()[0].input_rows(), None);
    assert_eq!(decoded.operator_statistics()[0].output_rows(), Some(0));
    assert_eq!(decoded.operator_statistics()[0].counters()[0].value(), 0);
    assert!(decoded.operator_statistics()[0].counters_truncated());
    assert!(decoded.operator_statistics_truncated());
    assert_eq!(receipt.final_counters().processed_rows, Some(14));
}

#[test]
fn covered_frame_roundtrip_and_nonzero_rejections() {
    let (participation, task) = participation_and_task();
    let frames = [
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(TaskStatus::created(task)),
            source_revision: Some(1),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::TaskConvergence(TaskConvergenceReceipt::actual_stopped(
                task,
                TaskConvergenceVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            )),
            source_revision: Some(2),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::ParticipationConvergence(
                ParticipationConvergenceReceipt::new(
                    participation,
                    ParticipationConvergenceVersion::FIRST,
                    ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
                ),
            ),
            source_revision: Some(3),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Quiesce(QuiesceParticipationReceipt::new_with_fence(
                participation,
                NonZeroU64::new(4).unwrap(),
                1,
                ParticipationState::Quiescing,
            )),
            source_revision: Some(4),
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
fn revision_subscription_is_exactly_participation_generation_and_revision() {
    use novarocks_proto::novarocks as wire;

    // Derive an independent encoding for just the three permitted fields.
    #[derive(Clone, PartialEq, Message)]
    struct Subscription {
        #[prost(message, optional, tag = "1")]
        participation: Option<wire::ParticipationRef>,
        #[prost(uint64, tag = "4")]
        generation: u64,
        #[prost(uint64, tag = "8")]
        resume_revision: u64,
    }

    let (participation, _) = participation_and_task();
    let path = FieldPath::root("subscribe");
    for resume_revision in [0, 127, 128, u64::MAX] {
        let request = RevisionStatusSubscription {
            participation,
            generation: NonZeroU64::new(10).unwrap(),
            resume_revision,
        };
        let wire = encode_revision_status_subscription(request);
        let bytes = wire.encode_to_vec();
        let independent = Subscription {
            participation: Some(novarocks_rpc_codec::identity::encode_participation_ref(
                participation,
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
fn revision_quiesce_frames_preserve_the_original_fence_on_state_changes() {
    use novarocks_proto::novarocks as wire;

    let (participation, _) = participation_and_task();
    let path = FieldPath::root("frame");
    let fence_revision = NonZeroU64::new(41).unwrap();
    let receipt = QuiesceParticipationReceipt::new_with_fence(
        participation,
        fence_revision,
        u64::MAX,
        ParticipationState::Releasing,
    );
    // Catch-up has no live revision. A live state change occurs after the fence.
    for source_revision in [None, Some(41), Some(43)] {
        let frame = CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Quiesce(receipt.clone()),
            source_revision,
        };
        let encoded = encode_revision_status_event(&frame).unwrap();
        let bytes = encoded.encode_to_vec();
        let mut decoded = wire::TaskStatusStreamEvent::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_revision_status_event(&decoded, path.clone()).unwrap(),
            frame
        );
        decoded.source_revision = Some(40);
        assert!(decode_revision_status_event(&decoded, path.clone()).is_err());
        decoded.source_revision = source_revision;
        let Some(Event::Quiesce(mut observation)) = decoded.event.take() else {
            panic!("expected a Quiesce observation");
        };
        assert_eq!(observation.fence_revision, 41);
        assert_eq!(observation.accepted_count, u64::MAX);
        observation.fence_revision = 0;
        decoded.event = Some(Event::Quiesce(observation));
        assert!(decode_revision_status_event(&decoded, path.clone()).is_err());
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

    let (_, task) = participation_and_task();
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

    let (_, task) = participation_and_task();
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
