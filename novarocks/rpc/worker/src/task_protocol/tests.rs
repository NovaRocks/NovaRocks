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

//! Check private request timing, response capacity and status framing before ingress.

use std::num::NonZeroU64;

use super::proto;
use crate::worker_node_projection::{encode_frame, observation_projection};
use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};

use novarocks_execution_types::task_execution::status::TaskStatus;

use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{
    CoveredObservationBookmark, CoveredStatusStreamEvent, CoveredStatusStreamFact,
    RPC_GRPC_DECODED_MESSAGE_MAX_BYTES, RevisionStatusSubscription, decode_revision_status_event,
    decode_revision_status_subscription, encode_revision_status_event,
    encode_revision_status_subscription,
};
use novarocks_rpc_codec::resource_preflight::check_root_result_reply;
use novarocks_worker_decisions::observation::{
    CoveredObservationFact, CoveredObservationFrame, ObservationSource, SubscriptionId,
};

use prost::Message;

#[test]
fn rpc_root_payload_ceiling_fits_the_actual_grpc_response_envelope() {
    let payload_bytes = novarocks_result_types::RootProfileV1::SEGMENT_BYTES;
    let response = proto::FetchRootResultResponse {
        root_task: Some(novarocks_rpc_codec::identity::encode_task_identity(
            TaskIdentity::new(
                QueryExecutionId::new(
                    QueryId::new(i64::MIN, i64::MIN),
                    AttemptId::new(u64::MAX).unwrap(),
                )
                .unwrap(),
                StageId::new(u32::MAX).unwrap(),
                TaskId::new(u32::MAX).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
        )),
        profile_id: novarocks_result_types::RootProfileId::V1.get(),
        output_kind: Some(novarocks_rpc_codec::root_result::encode_kind(
            novarocks_result_types::RootOutputKind::ClientRows,
        )),
        result: Some(proto::fetch_root_result_response::Result::Reply(
            proto::RootReadReceipt {
                accepted_consumed_sequence: u64::MAX,
                outcome: Some(proto::root_read_receipt::Outcome::Data(
                    novarocks_proto::result::RootData {
                        sequence: u64::MAX,
                        body: bytes::Bytes::from(vec![0_u8; payload_bytes]),
                        end_after_data: Some(novarocks_proto::result::RootEnd {
                            sequence: u64::MAX,
                            output_rows: u64::MAX,
                        }),
                    },
                )),
            },
        )),
    };
    check_root_result_reply(&response.encode_to_vec()).unwrap();
}

struct CoveredFixture {
    node_execution: NodeExecutionRef,
    source: ObservationSource,
    next_subscription: u64,
}

impl CoveredFixture {
    fn publish(&mut self, status: TaskStatus) {
        let fact = CoveredObservationFact::Status(status);
        let bytes = (observation_projection().fact_bytes)(&fact).expect("bounded neutral fact");
        self.source.publish(fact, bytes).expect("valid publication");
    }

    // The wire oracle uses the production decoder, pure source and actual
    // RPC projection. It creates no second production subscription port.
    fn subscribe(
        &mut self,
        request: proto::SubscribeTaskStatusRequest,
    ) -> Result<SubscriptionId, tonic::Status> {
        let decoded =
            decode_revision_status_subscription(&request, FieldPath::root("subscribe_task_status"))
                .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        let id = SubscriptionId(self.next_subscription);
        self.next_subscription += 1;
        self.source
            .begin_covered_subscription(id, decoded.generation.get(), decoded.resume_revision)
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        Ok(id)
    }

    fn next(&mut self, id: SubscriptionId) -> CoveredStatusStreamEvent {
        let selected = self
            .source
            .select_next(id)
            .expect("source selection")
            .expect("owed frame");
        let wire = encode_frame(&selected.frame, 7).expect("actual projection");
        check_exact_frame(&wire);
        let event = decode_revision_status_event(&wire, FieldPath::root("covered_stream"))
            .expect("the RPC stream emits a valid covered frame");
        // Selection alone does not advance the source's delivered prefix.
        self.source
            .note_delivered(id, selected.delivery_id)
            .expect("ordered delivery");
        event
    }
}

fn check_exact_frame(wire: &proto::TaskStatusStreamEvent) {
    use crate::worker_node_observation::check_status_frame;
    check_status_frame(wire, wire.encoded_len()).unwrap();
    assert_eq!(
        check_status_frame(wire, wire.encoded_len() - 1)
            .unwrap_err()
            .code(),
        tonic::Code::OutOfRange
    );
}

fn covered_fixture() -> (CoveredFixture, TaskIdentity, TaskIdentity) {
    let execution = QueryExecutionId::new(
        QueryId::new(31, 32),
        AttemptId::new(1).expect("nonzero attempt"),
    )
    .expect("nonzero query");
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );
    let identity = |task| {
        TaskIdentity::new(
            execution,
            StageId::new(1).expect("nonzero stage"),
            TaskId::new(task).expect("nonzero task"),
            backend,
        )
    };
    let projection = observation_projection();
    (
        CoveredFixture {
            node_execution,
            source: ObservationSource::new(node_execution, projection.max_frame_bytes.get()),
            next_subscription: 1,
        },
        identity(1),
        identity(2),
    )
}

fn revision_request(
    node_execution: NodeExecutionRef,
    resume_revision: u64,
) -> proto::SubscribeTaskStatusRequest {
    encode_revision_status_subscription(RevisionStatusSubscription {
        node_execution,
        generation: NonZeroU64::new(7).unwrap(),
        resume_revision,
    })
}

#[test]
fn revision_stream_catches_up_and_reconnects_from_the_applied_bookmark() {
    let (mut fixture, a, b) = covered_fixture();
    fixture.publish(TaskStatus::created(a));
    let id = fixture
        .subscribe(revision_request(fixture.node_execution, 0))
        .expect("covered subscription opens");
    let mut saw_status = false;
    for _ in 0..2 {
        let frame = fixture.next(id);
        match frame.fact {
            CoveredStatusStreamFact::Status(status) => {
                assert_eq!(status.identity(), a);
                assert_eq!(frame.source_revision, None);
                saw_status = true;
            }
            CoveredStatusStreamFact::CatchUpComplete(complete) => {
                assert_eq!(complete.generation, 7);
                assert_eq!(complete.initial_cut, 1);
                assert!(saw_status);
            }
            other => panic!("unexpected catch-up fact: {other:?}"),
        }
    }
    fixture.publish(TaskStatus::created(b));
    let live = fixture.next(id);
    assert!(
        matches!(&live.fact, CoveredStatusStreamFact::Status(status) if status.identity() == b)
    );
    assert_eq!(live.source_revision, Some(2));
    assert!(
        fixture
            .source
            .select_next(id)
            .expect("quiet source")
            .is_none()
    );
    let bookmark = fixture
        .source
        .bookmark(id)
        .expect("same-source quiet bookmark");
    let wire = encode_revision_status_event(&CoveredStatusStreamEvent {
        fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
            generation: bookmark.generation,
            sequence: bookmark.sequence,
            covered_prefix: bookmark.covered_prefix,
            source_cut: bookmark.source_cut,
        }),
        source_revision: None,
    })
    .expect("RPC bookmark projection");
    check_exact_frame(&wire);
    let frame = decode_revision_status_event(&wire, FieldPath::root("covered_stream"))
        .expect("valid bookmark wire");
    let CoveredStatusStreamFact::Bookmark(bookmark) = frame.fact else {
        panic!("expected same-source bookmark");
    };
    assert_eq!(bookmark.generation, 7);
    assert!(bookmark.sequence > 0);
    assert_eq!(bookmark.covered_prefix, 2);
    assert_eq!(bookmark.source_cut, 2);
    let mut resume = revision_request(fixture.node_execution, bookmark.covered_prefix);
    resume.generation = 8;
    let next = fixture.subscribe(resume).unwrap();
    assert!(
        matches!(fixture.next(next).fact, CoveredStatusStreamFact::CatchUpComplete(complete)
        if complete.initial_cut == 2)
    );
    assert!(fixture.source.select_next(next).unwrap().is_none());
}

#[test]
fn revision_subscription_refuses_future_cut_and_invalid_generation() {
    let (mut fixture, a, _) = covered_fixture();
    fixture.publish(TaskStatus::created(a));
    let future = revision_request(fixture.node_execution, 2);
    let mut missing = revision_request(fixture.node_execution, 0);
    missing.generation = 0;
    for request in [future, missing] {
        assert_eq!(
            fixture.subscribe(request).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn revision_final_counters_stay_within_one_frame_at_maximum_width() {
    use novarocks_execution_types::{TaskExecutionCounters, TaskFinalCounters, TaskStopVersion};
    let (_, task, _) = covered_fixture();
    let receipt = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::new(u64::MAX).unwrap(),
        TaskExecutionCounters {
            total_drivers: Some(u64::MAX),
            queued_drivers: Some(u64::MAX),
            running_drivers: Some(u64::MAX),
            completed_drivers: Some(u64::MAX),
            processed_rows: Some(u64::MAX),
            physical_input_bytes: Some(u64::MAX),
            internal_network_input_bytes: Some(u64::MAX),
            physical_written_bytes: Some(u64::MAX),
            committed_write_rows: Some(u64::MAX),
            unknown_write_rows: Some(u64::MAX),
            cpu_time_nanos: Some(u64::MAX),
            blocked_drivers: Some(u64::MAX),
            waiting_for_memory: Some(true),
            scheduled_nanos: Some(u64::MAX),
            physical_input_read_nanos: Some(u64::MAX),
            physical_input_rows: Some(u64::MAX),
            internal_network_input_rows: Some(u64::MAX),
            processed_bytes: Some(u64::MAX),
            output_rows: Some(u64::MAX),
            output_bytes: Some(u64::MAX),
            written_rows: Some(u64::MAX),
            logical_written_bytes: Some(u64::MAX),
        },
    );
    let expected =
        (observation_projection().fact_bytes)(&CoveredObservationFact::FinalCounters(receipt))
            .unwrap();
    let wire = encode_frame(
        &CoveredObservationFrame::Live {
            revision: u64::MAX,
            fact: CoveredObservationFact::FinalCounters(receipt),
        },
        7,
    )
    .unwrap();
    check_exact_frame(&wire);
    assert_eq!(wire.encoded_len(), expected);
    assert!(expected <= RPC_GRPC_DECODED_MESSAGE_MAX_BYTES);
    let decoded = decode_revision_status_event(&wire, FieldPath::root("revision")).unwrap();
    assert!(
        matches!(decoded.fact, CoveredStatusStreamFact::FinalCounters(actual) if actual == receipt)
    );
}

mod batch;
