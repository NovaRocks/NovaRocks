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

use arrow::datatypes::{DataType, Field};
use novarocks_execution_types::{AttemptId, QueryId};
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::ResultWindowClass;
use novarocks_statement_context::deadlines::StatementService;

use super::*;

fn client_body_error(error: novarocks_result_types::ClientBodyError) -> QueryExecutionError {
    use novarocks_coordination_types::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        SafeDetail::truncating(error.safe_detail()),
        ExecutionFailureSite::Coordinator,
    ))
}

fn execution_id(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(17, 23), AttemptId::new(attempt).unwrap()).unwrap()
}

fn result_schema() -> ResultSchema {
    ResultSchema::new(vec![ResultField::new(
        "value",
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )])
}

#[test]
fn result_field_clone_preserves_recursive_binding_and_final_creator_lifetime() {
    use novarocks_scalar_types::{
        ValueKind, ValueLayout, ValueLogicalType as L, ValueTypeRef, ValueTypeStorageHold,
        ValueTypeStorageLifetime as S,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Hold(Arc<AtomicUsize>);
    impl ValueTypeStorageHold for Hold {}
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let exits = Arc::new(AtomicUsize::new(0));
    let storage = S::held(Arc::new(Hold(exits.clone())));
    let child = ValueTypeRef::try_new(ValueKind::Nominal(L::Json), true, storage.clone()).unwrap();
    let value = ValueTypeRef::try_new(ValueKind::List(child), false, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(
        &DataType::LargeList(Arc::new(Field::new(
            "anonymous",
            DataType::LargeBinary,
            true,
        ))),
        storage.clone(),
    )
    .unwrap();
    let ty = FunctionValueType::try_from_value(value, layout).unwrap();
    let original = ResultField::new("source", ty);
    let retained = ResultField::new("alias", original.value_type().clone());
    drop(original);
    drop(storage);
    assert_eq!(exits.load(Ordering::SeqCst), 0);
    assert_eq!(retained.name(), "alias");
    let ValueKind::List(item) = retained.value_type().value_type().kind() else {
        panic!("full list declaration lost");
    };
    assert_eq!(item.kind(), &ValueKind::Nominal(L::Json));
    assert!(item.nullable());
    assert!(matches!(retained.data_type(), DataType::LargeList(_)));
    drop(retained);
    assert_eq!(exits.load(Ordering::SeqCst), 1);
}

fn workload() -> (StatementService, novarocks_query_results::QueryResults) {
    let control =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    let capacity = control.results.clone();
    control.admission.open();
    (control, capacity)
}

fn carrier() -> ResultRowCarrier {
    ResultRowCarrier::relayed(
        RootOutputKind::ClientRows,
        Some(
            ClientRowProfile::try_new(
                novarocks_result_types::RootProfileV1::SEGMENT_BYTES,
                novarocks_result_types::RootProfileV1::ROW_PAYLOAD_BYTES,
            )
            .unwrap(),
        ),
    )
    .unwrap()
}

#[tokio::test]
async fn schema_disposition_distinguishes_complete_failure_and_drop() {
    let id = execution_id(1);

    let (complete, complete_receipt) =
        SchemaDelivery::new(id.query_id(), result_schema(), carrier());
    complete.complete();
    assert_eq!(
        complete_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );

    let expected = client_body_error(novarocks_result_types::ClientBodyError::InvalidRowLength);
    let (failed, failed_receipt) = SchemaDelivery::new(id.query_id(), result_schema(), carrier());
    failed.fail(expected.clone());
    assert_eq!(
        failed_receipt.await.unwrap(),
        ResultDeliveryDisposition::Failed(Box::new(expected))
    );

    let (dropped, dropped_receipt) = SchemaDelivery::new(id.query_id(), result_schema(), carrier());
    drop(dropped);
    assert_eq!(
        dropped_receipt.await.unwrap(),
        ResultDeliveryDisposition::Dropped
    );
}

#[tokio::test]
async fn stream_transport_only_moves_actor_authorized_deliveries() {
    let (control, capacity) = workload();
    let (root, window) = control.test_window(ResultWindowClass::Client);
    let id = execution_id(2);
    let (transport, schema_receipt, _failure_sender, mut stream) =
        QueryResultStream::try_channel(id.query_id(), result_schema(), carrier(), 1).unwrap();

    let error = match stream.next().await {
        Err(error) => error,
        Ok(_) => panic!("result batches must not precede the schema"),
    };
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    let input = error.execution_failure().unwrap();
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(
        input.fact(),
        novarocks_coordination_types::QueryFailureReason::ResultProtocol.failure_fact()
    );
    assert_eq!(
        input.detail().as_str(),
        "result schema must begin before reading result batches"
    );
    assert_eq!(
        input.site(),
        novarocks_coordination_types::ExecutionFailureSite::Coordinator
    );
    let delivered_schema = stream.begin_schema().unwrap();
    assert_eq!(delivered_schema.query_id(), id.query_id());
    delivered_schema.complete();
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );

    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_execution_types::{
        TaskIdentity,
        root_result::{RootReadOutcome, RootResultData, RootResultReply},
    };
    use novarocks_result_types::{ClientRowStreamCursor, RootProfileId};

    let reply = RetainedRootReply::try_new(
        novarocks_execution_types::root_result::RootReadResponse::Reply(RootResultReply {
            root_task: TaskIdentity::new(
                id,
                StageId::new(1).unwrap(),
                TaskId::new(1).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            profile: RootProfileId::V1,
            kind: RootOutputKind::ClientRows,
            accepted_consumed: 0,
            outcome: RootReadOutcome::Data(
                RootResultData::try_new(
                    RootOutputKind::ClientRows,
                    std::num::NonZeroU64::new(1).unwrap(),
                    bytes::Bytes::from_static(&[2, 0, 0, 0, 1, b'7']),
                    None,
                )
                .unwrap(),
            ),
        }),
        window.retain_alias(),
        4096,
    )
    .unwrap();
    drop(window);
    let segment = RootSegment::admit(
        Arc::new(reply),
        Some((
            match carrier() {
                ResultRowCarrier::Relayed {
                    client_rows: Some(profile),
                    ..
                } => profile,
                _ => unreachable!(),
            },
            ClientRowStreamCursor::default(),
        )),
    )
    .unwrap();
    assert_eq!(segment.rows(), 1);
    let (delivery, receipt) = RootSegmentDelivery::new(id, ResultPacketSequence::new(0), segment);
    let slot = transport.reserve_owned().await.unwrap();
    transport.enqueue(slot, ResultDelivery::Segment(delivery));
    let ResultDelivery::Segment(delivery) = stream.next().await.unwrap().unwrap() else {
        panic!("expected batch delivery");
    };
    assert_eq!(delivery.execution_id(), id);
    assert_eq!(delivery.sequence(), ResultPacketSequence::new(0));
    assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
    let original = client_body_error(novarocks_result_types::ClientBodyError::InvalidRowLength);
    delivery.fail(original.clone());
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    assert_eq!(
        receipt.await.unwrap(),
        ResultDeliveryDisposition::Failed(Box::new(original))
    );

    let (eof, eof_receipt) = EndDelivery::success_eof(id, ResultPacketSequence::new(1));
    let slot = transport.reserve_owned().await.unwrap();
    transport.enqueue(slot, ResultDelivery::End(eof));
    let ResultDelivery::End(eof) = stream.next().await.unwrap().unwrap() else {
        panic!("expected EOF delivery");
    };
    assert_eq!(eof.execution_id(), id);
    assert_eq!(eof.sequence(), ResultPacketSequence::new(1));
    eof.complete();
    assert_eq!(
        eof_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );
    drop(transport);
    assert!(stream.next().await.unwrap().is_none());
    drop(root);
}

#[test]
fn rejected_root_segment_keeps_body_facts_and_releases_its_actual_retained_owner() {
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_execution_types::{
        TaskIdentity,
        failure::FailureProjection,
        root_result::{
            RootReadOutcome, RootReadResponse, RootResultData, RootResultEnd, RootResultReply,
        },
    };
    use novarocks_result_types::{ClientBodyError, ClientRowStreamCursor, RootProfileId};
    let (control, capacity) = workload();
    let id = execution_id(5);
    let task = TaskIdentity::new(
        id,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let mut observations = Vec::new();
    for case in 0..4 {
        let profile = ClientRowProfile::try_new(if case == 1 { 5 } else { 16 }, 64).unwrap();
        let body: &[u8] = if case == 0 {
            &[0, 0, 0, 0, 1]
        } else {
            &[2, 0, 0, 0, 1, 7]
        };
        let outcome = if case == 3 {
            RootReadOutcome::End(RootResultEnd {
                sequence: std::num::NonZeroU64::new(1).unwrap(),
                output_rows: 0,
            })
        } else {
            RootReadOutcome::Data(
                RootResultData::try_new(
                    RootOutputKind::ClientRows,
                    std::num::NonZeroU64::new(1).unwrap(),
                    bytes::Bytes::copy_from_slice(body),
                    None,
                )
                .unwrap(),
            )
        };
        let (root, window) = control.test_window(ResultWindowClass::Client);
        let retained = Arc::new(
            RetainedRootReply::try_new(
                RootReadResponse::Reply(RootResultReply {
                    root_task: task,
                    profile: RootProfileId::V1,
                    kind: RootOutputKind::ClientRows,
                    accepted_consumed: 0,
                    outcome,
                }),
                window.retain_alias(),
                4096,
            )
            .unwrap(),
        );
        let last_owner = Arc::downgrade(&retained);
        drop(window);
        let row_profile = (case != 2).then_some((profile, ClientRowStreamCursor::default()));
        let error = RootSegment::admit(retained, row_profile).err();
        root.statement.settle();
        observations.push((
            case,
            error,
            last_owner.upgrade().is_none(),
            capacity.snapshot().held_positions,
        ));
    }
    for (case, error, owner_exited, held) in observations {
        assert!(
            owner_exited,
            "the original retained reply must really drop on refusal"
        );
        assert_eq!(held, [0; 4]);
        let error = error.expect("the exact original segment guard must reject");
        let (fact, detail) = match case {
            0 => (
                ClientBodyError::InvalidRowLength.failure_fact(),
                ClientBodyError::InvalidRowLength.safe_detail(),
            ),
            1 => (
                ClientBodyError::SegmentTooLarge.failure_fact(),
                ClientBodyError::SegmentTooLarge.safe_detail(),
            ),
            2 | 3 => (
                novarocks_coordination_types::QueryFailureReason::ResultProtocol.failure_fact(),
                "root reply outcome does not answer its read",
            ),
            _ => unreachable!(),
        };
        assert_eq!(error.failure_fact(), fact);
        assert_eq!(error.safe_detail().as_str(), detail);
        assert_eq!(fact.resource(), None);
        assert_eq!(fact.representation(), None);
    }
}

#[test]
fn a_resident_segment_and_its_delivery_read_one_response_until_the_last_owner_exits() {
    use novarocks_execution_types::{
        StageId, TaskId, TaskIdentity,
        root_result::{RootReadOutcome, RootReadResponse, RootResultData, RootResultReply},
    };
    use novarocks_result_types::{ClientRowStreamCursor, RootProfileId};
    let (control, capacity) = workload();
    let (root, window) = control.test_window(ResultWindowClass::Client);
    let id = execution_id(8);
    let reply = Arc::new(
        RetainedRootReply::try_new(
            RootReadResponse::Reply(RootResultReply {
                root_task: TaskIdentity::new(
                    id,
                    StageId::new(1).unwrap(),
                    TaskId::new(1).unwrap(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                profile: RootProfileId::V1,
                kind: RootOutputKind::ClientRows,
                accepted_consumed: 0,
                outcome: RootReadOutcome::Data(
                    RootResultData::try_new(
                        RootOutputKind::ClientRows,
                        std::num::NonZeroU64::new(1).unwrap(),
                        bytes::Bytes::from_static(&[1, 0, 0, 0, b'7', 2, 0, 0, 0, b'8']),
                        None,
                    )
                    .unwrap(),
                ),
            }),
            window.retain_alias(),
            4096,
        )
        .unwrap(),
    );
    drop(window);
    let last_owner = Arc::downgrade(&reply);
    let profile = ClientRowProfile::try_new(16, 64).unwrap();
    let segment =
        RootSegment::admit(reply, Some((profile, ClientRowStreamCursor::default()))).unwrap();
    let resident = crate::delivery::RootRelayResidentWindow::default();
    assert!(resident.publish(segment));
    let (delivery, _receipt) =
        RootSegmentDelivery::new(id, ResultPacketSequence::new(0), resident.take().unwrap());
    let [Some(shared), None] = resident.freeze() else {
        panic!("the window keeps the segment being delivered");
    };
    assert_eq!(delivery.rows(), 1);
    let expected = [(&b"7"[..], true), (&b"8"[..], false)];
    for _ in 0..2 {
        let read = delivery.client_rows().unwrap();
        assert!(std::ptr::eq(
            read.body(),
            shared.client_rows().unwrap().body()
        ));
        assert_eq!(
            read.payload_spans()
                .map(|span| (span.bytes, span.completes_row))
                .collect::<Vec<_>>(),
            expected
        );
    }
    delivery.complete();
    root.statement.settle();
    assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
    assert_eq!(shared.client_rows().unwrap().payload_spans().count(), 2);
    drop(shared);
    assert!(last_owner.upgrade().is_none());
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}

#[tokio::test]
async fn queue_and_consumer_closure_are_distinct_local_stop_observations() {
    use novarocks_coordination_types::AttemptFailureClass;
    use novarocks_coordination_types::ExecutionFailureSite;
    use novarocks_execution_types::failure::{FailureClass, FailureEvidence};
    let id = execution_id(6);
    let (transport, schema_receipt, failure_sender, mut stream) =
        QueryResultStream::try_channel(id.query_id(), result_schema(), carrier(), 1).unwrap();
    stream.begin_schema().unwrap().complete();
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );
    drop(transport);
    let queue_error = match stream.next().await {
        Err(error) => error,
        Ok(_) => panic!("queue closure without End must be observed"),
    };
    assert_eq!(
        queue_error,
        ResultOwnerObservation::QueueClosedBeforeEnd.into_error()
    );
    assert!(stream.next().await.unwrap().is_none());
    drop(failure_sender);

    let (transport, schema_receipt, _failure_sender, stream) =
        QueryResultStream::try_channel(id.query_id(), result_schema(), carrier(), 1).unwrap();
    drop(stream);
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Dropped
    );
    let consumer_error = match transport.reserve_owned().await {
        Err(error) => error,
        Ok(_) => panic!("a closed consumer cannot receive a new queue permit"),
    };
    assert_eq!(
        consumer_error,
        ResultOwnerObservation::ConsumerClosed.into_error()
    );
    for error in [
        queue_error,
        consumer_error,
        ResultOwnerObservation::FailureOwnerClosed.into_error(),
    ] {
        let input = error.execution_failure().unwrap();
        assert_eq!(input.fact().class(), FailureClass::Control);
        assert_eq!(input.fact().evidence(), FailureEvidence::StopObservation);
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert_eq!(input.attempt_class(), AttemptFailureClass::ExecutionFailure);
        assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    }
}

#[test]
fn invalid_channel_configuration_stays_an_application_precondition() {
    let error = match QueryResultStream::try_channel(
        execution_id(7).query_id(),
        result_schema(),
        carrier(),
        0,
    ) {
        Err(error) => error,
        Ok(_) => panic!("zero channel capacity violates its constructor contract"),
    };
    assert_eq!(error.kind(), QueryExecutionErrorKind::InvalidRequest);
    assert_eq!(error.execution_failure(), None);
    assert_eq!(error.message(), "result delivery capacity must be nonzero");
}

#[tokio::test]
async fn stream_failure_is_terminal_without_success_eof() {
    let id = execution_id(3);
    let (_transport, schema_receipt, failure_sender, mut stream) =
        QueryResultStream::try_channel(id.query_id(), result_schema(), carrier(), 1).unwrap();
    stream.begin_schema().unwrap().complete();
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );

    let expected = client_body_error(novarocks_result_types::ClientBodyError::InvalidRowLength);
    failure_sender.send_replace(Some(expected.clone()));
    let actual = match stream.next().await {
        Err(error) => error,
        Ok(_) => panic!("failed stream must return its terminal error"),
    };
    assert_eq!(actual, expected);
    assert!(stream.next().await.unwrap().is_none());
}

#[tokio::test]
async fn owner_loss_drops_queued_success_eof() {
    let id = execution_id(4);
    let (transport, schema_receipt, failure_sender, mut stream) =
        QueryResultStream::try_channel(id.query_id(), result_schema(), carrier(), 1).unwrap();
    stream.begin_schema().unwrap().complete();
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );

    let (eof, eof_receipt) = EndDelivery::success_eof(id, ResultPacketSequence::new(0));
    let slot = transport.reserve_owned().await.unwrap();
    transport.enqueue(slot, ResultDelivery::End(eof));
    drop(failure_sender);
    drop(transport);

    let error = match stream.next().await {
        Err(error) => error,
        Ok(_) => panic!("owner loss must preempt a queued success EOF"),
    };
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    assert_eq!(
        error,
        ResultOwnerObservation::FailureOwnerClosed.into_error()
    );
    assert_eq!(
        eof_receipt.await.unwrap(),
        ResultDeliveryDisposition::Dropped
    );
    assert!(stream.next().await.unwrap().is_none());
}

#[tokio::test]
async fn already_waiting_failure_view_closes_only_after_consuming_original_end() {
    let id = execution_id(4);
    let (transport, schema_receipt, failure_sender, mut stream) =
        QueryResultStream::try_channel(id.query_id(), result_schema(), carrier(), 1).unwrap();
    stream.begin_schema().unwrap().complete();
    assert_eq!(
        schema_receipt.await.unwrap(),
        ResultDeliveryDisposition::Completed
    );
    let mut view = stream.failure_view().unwrap();
    let mut pending = Box::pin(view.wait());
    assert!(futures::poll!(&mut pending).is_pending());
    let (end, receipt) = EndDelivery::success_eof_with_root_rows(
        id,
        ResultPacketSequence::new(0),
        0,
        failure_sender,
    );
    let slot = transport.reserve_owned().await.unwrap();
    transport.enqueue(slot, ResultDelivery::End(end));
    drop(transport);
    let Some(ResultDelivery::End(end)) = stream.next().await.unwrap() else {
        panic!("lost End")
    };
    assert!(futures::poll!(&mut pending).is_pending());
    end.complete();
    assert_eq!(receipt.await.unwrap(), ResultDeliveryDisposition::Completed);
    assert_eq!(
        pending.await,
        ResultOwnerObservation::FailureOwnerClosed.into_error()
    );
    assert!(stream.next().await.unwrap().is_none());
}
