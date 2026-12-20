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

//! Exercise the private response projection and the original activity guard.

use super::*;
use bytes::Bytes;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime::task::io::exchange_unit::{
    ExchangeCallActivity, ExchangeCallOutcome, ExchangeUnitFrame, ExchangeUnitReceiverFrame,
};
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeStreamFacts, ExchangeUnitCloseDisposition,
    ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    ExchangeSource, ExchangeStreamIdentity, FragmentNodeId, TaskIdentity,
};
use novarocks_rpc_codec::exchange_unit_codec as codec;

#[test]
fn checked_envelope_uses_the_runtime_request_limit() {
    use novarocks_execution_types::failure::FailureClass;
    let source = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let destination = TaskIdentity::new(
        source.query_execution_id(),
        StageId::new(2).unwrap(),
        TaskId::new(2).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(source, UniqueId::new(1, 1), 0),
        destination,
        UniqueId::new(2, 2),
        FragmentNodeId::new(1),
    )
    .unwrap();
    let mut limits = crate::TransportMessageLimits::DEFAULT;
    limits.ordinary_request_max_bytes = 4096;
    let make = |payload: Bytes| {
        codec::encode_delivery_request(codec::DecodedExchangeUnitFrame {
            stream,
            sender_count: 1,
            sender_id: 0,
            backend_number: 0,
            units: vec![codec::DecodedExchangeUnit {
                range: ExchangeUnitRange {
                    sequence: ExchangeUnitSequence::FIRST,
                    start_offset: 0,
                    wire_bytes: payload.len() as u64,
                },
                payload,
            }],
            terminal_end: None,
            backlog: None,
        })
    };
    assert!(checked_envelope(&make(Bytes::from_static(b"abc")), limits).is_ok());
    let large = make(Bytes::from(vec![9u8; 5000]));
    let error = checked_envelope(&large, limits).expect_err("over the request limit");
    assert_eq!(error.class(), FailureClass::Resource);
    assert_eq!(error.reason().code(), 463);
}

fn task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
pub(crate) fn unit_frame() -> ExchangeUnitFrame {
    let destination = task();
    let source = TaskIdentity::new(
        destination.query_execution_id(),
        StageId::new(2).unwrap(),
        TaskId::new(2).unwrap(),
        destination.worker_process_id(),
    );
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(source, UniqueId::new(21, 22), 1),
        destination,
        UniqueId::new(11, 12),
        FragmentNodeId::new(7),
    )
    .unwrap();
    ExchangeUnitFrame {
        destination: novarocks_execution::runtime::endpoint::RuntimeEndpoint::new(
            "127.0.0.1",
            9090,
        )
        .unwrap(),
        receiver: ExchangeUnitReceiverFrame::test_single_unit(
            stream,
            2,
            4,
            15,
            Bytes::from_static(b"abc"),
            true,
        ),
    }
}

pub(crate) fn unit_frame_descriptor(
    stream: ExchangeStreamIdentity,
) -> novarocks_execution_types::TaskDescriptor {
    use novarocks_execution_types::{
        ExchangeDeliveryRequirement, ExchangeInbound, ExchangeTopology, TaskDescriptor,
    };
    let other = TaskIdentity::new(
        stream.source().task().query_execution_id(),
        stream.source().task().stage_id(),
        TaskId::new(3).unwrap(),
        stream.source().task().worker_process_id(),
    );
    let input = ExchangeInbound::try_new(
        stream.destination_node(),
        vec![
            ExchangeSource::new(other, UniqueId::new(31, 32), 0),
            stream.source(),
        ],
        ExchangeDeliveryRequirement::MustDrain,
    )
    .unwrap();
    TaskDescriptor::try_new(
        stream.destination(),
        stream.destination_task_key(),
        std::num::NonZeroUsize::MIN,
        Vec::new(),
        ExchangeTopology::try_new(Vec::new(), vec![input]).unwrap(),
    )
    .unwrap()
}
fn response(
    frame: &ExchangeUnitFrame,
    closed: ExchangeUnitCloseDisposition,
) -> proto::DeliverExchangeUnitResponse {
    let observed_end_sequence = match closed {
        ExchangeUnitCloseDisposition::Withdrawn => None,
        ExchangeUnitCloseDisposition::Consumed { final_sequence } => Some(final_sequence),
    };
    codec::encode_delivery_response(
        frame.receiver.stream,
        frame.receiver.request_range().unwrap(),
        codec::DecodedExchangeDeliveryOutcome::Observed {
            verdict: ExchangeAdmissionVerdict::Idempotent,
            facts: ExchangeStreamFacts {
                custody_through: observed_end_sequence.map_or(0, ExchangeUnitSequence::get),
                observed_end_sequence,
                receiver_closed: Some(closed),
                ..Default::default()
            },
        },
    )
}
fn state(reply: &mut proto::DeliverExchangeUnitResponse) -> &mut proto::ExchangeStreamState {
    let proto::deliver_exchange_unit_response::Outcome::Observed(observed) =
        reply.outcome.as_mut().unwrap()
    else {
        panic!("observed reply")
    };
    observed.state.as_mut().unwrap()
}
fn decode(
    frame: &ExchangeUnitFrame,
    reply: &proto::DeliverExchangeUnitResponse,
) -> Result<codec::DecodedExchangeDeliveryOutcome, novarocks_rpc_codec::ProtocolError> {
    codec::decode_delivery_response(
        reply,
        frame.receiver.stream,
        frame.receiver.request_range().unwrap(),
        FieldPath::root("test"),
    )
}

#[test]
fn malformed_success_cannot_confirm_or_retry_delivery_or_control() {
    use novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandCallOutcome;
    use novarocks_execution_types::failure::FailureClass;
    let frame = unit_frame();
    let stream = frame.receiver.stream;
    let mut reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
    state(&mut reply).stream = None;
    assert!(
        matches!(delivery_outcome(&reply,stream,frame.receiver.request_range().unwrap()),
        ExchangeCallOutcome::Refused(fact) if fact.class()==FailureClass::Invariant)
    );
    // Register and Stop share this response and must both be correlated.
    assert!(
        matches!(demand_outcome(&proto::RegisterExchangeDemandResponse::default(), &[stream]),
        ExchangeDemandCallOutcome::Refused(fact) if fact.class()==FailureClass::Invariant)
    );
}

struct ExitCapture(Arc<std::sync::Mutex<Vec<&'static str>>>);
impl Drop for ExitCapture {
    fn drop(&mut self) {
        self.0.lock().unwrap().push("capture");
    }
}

struct ReadyCall(ExitCapture);
impl Future for ReadyCall {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        // Keep the capture in the completed future until its real Drop.
        let _ = &self.0;
        Poll::Ready(())
    }
}

#[test]
fn completed_exchange_call_drops_captures_before_its_activity() {
    let runtime = crate::worker_test_support::test_worker_data_runtime();
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let activity_events = events.clone();
    let job = spawn_exchange_call(
        &runtime,
        ExchangeCallActivity::for_test(move || activity_events.lock().unwrap().push("activity")),
        ReadyCall(ExitCapture(events.clone())),
    );
    runtime.block_on(job).unwrap();
    assert_eq!(*events.lock().unwrap(), ["capture", "activity"]);
}

#[test]
fn exchange_poll_and_capture_drop_use_the_original_task_scope() {
    use novarocks_memory::attribution::AttributingAllocator;
    use novarocks_memory::lane::RecordRef;
    use std::alloc::{GlobalAlloc, Layout, System};

    fn origin() -> RecordRef {
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1024, 8).unwrap();
        // SAFETY: a valid nonzero layout with the exact paired release.
        let block = unsafe { allocator.alloc(layout) };
        assert!(!block.is_null());
        // SAFETY: this allocator initialized the source tail for the tagged block.
        let source = unsafe { RecordRef::read(block.add(layout.size())) };
        // SAFETY: release the original block under its original allocator and layout.
        unsafe { allocator.dealloc(block, layout) };
        source
    }

    #[derive(Default)]
    struct WorkFacts {
        polls: Vec<RecordRef>,
        capture: Option<RecordRef>,
        activity: Option<RecordRef>,
    }
    struct PendingCall(Arc<std::sync::Mutex<WorkFacts>>);
    impl Future for PendingCall {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            self.0.lock().unwrap().polls.push(origin());
            Poll::Pending
        }
    }
    impl Drop for PendingCall {
        fn drop(&mut self) {
            self.0.lock().unwrap().capture = Some(origin());
        }
    }

    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    let manager = LocalMemoryManager::for_worker(1 << 20, 0, 1 << 19).unwrap();
    let query = manager.open_query(ExternalRef::new(81, 93), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let owner = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let outer = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(2))
        .unwrap();
    let expected_owner = owner.record_ref();
    let expected_outer = outer.record_ref();

    for attempted_poll in [true, false] {
        let facts = Arc::new(std::sync::Mutex::new(WorkFacts::default()));
        let activity_facts = facts.clone();
        let mut call = ExchangeCallFuture {
            future: Some(Box::pin(PendingCall(facts.clone()))),
            activity: Some(ExchangeCallActivity::for_test_with_task_memory(
                owner.clone(),
                move || {
                    let mut facts = activity_facts.lock().unwrap();
                    assert_eq!(facts.capture, Some(expected_owner));
                    facts.activity = Some(origin());
                },
            )),
        };
        outer
            .run(|| {
                if attempted_poll {
                    let mut context = Context::from_waker(std::task::Waker::noop());
                    assert_eq!(Pin::new(&mut call).poll(&mut context), Poll::Pending);
                    assert_eq!(origin(), expected_outer);
                }
                drop(call);
                assert_eq!(origin(), expected_outer);
            })
            .unwrap();
        assert_eq!(query.accounted_bytes(), 0);
        let facts = facts.lock().unwrap();
        assert_eq!(facts.polls.len(), usize::from(attempted_poll));
        assert!(facts.polls.iter().all(|record| *record == expected_owner));
        assert_eq!(facts.activity, Some(expected_outer));
    }
}

#[test]
fn a_panicking_capture_destructor_does_not_report_activity_exit() {
    struct PanickingCapture;
    impl Future for PanickingCapture {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Pending
        }
    }
    impl Drop for PanickingCapture {
        fn drop(&mut self) {
            panic!("capture destruction failed");
        }
    }
    let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let exit = exited.clone();
    let call = ExchangeCallFuture {
        future: Some(Box::pin(PanickingCapture)),
        activity: Some(ExchangeCallActivity::for_test(move || {
            exit.store(true, std::sync::atomic::Ordering::Release);
        })),
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(call)));
    assert!(outcome.is_err());
    assert!(!exited.load(std::sync::atomic::Ordering::Acquire));
}
#[test]
fn runtime_shutdown_drops_a_sleeping_retry_capture_before_its_activity() {
    let carrier = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let runtime = WorkerDataRuntime::new(
        carrier.handle().clone(),
        crate::worker_test_support::test_backend_rpc_trust(),
        crate::WorkerRpcTransport::Plaintext,
        crate::TransportMessageLimits::DEFAULT,
    );
    let transmitter = grpc_exchange_transmitter(
        runtime,
        Duration::from_secs(1),
        novarocks_worker::TaskInboundCapabilities::new(),
        #[cfg(novarocks_dev_controls)]
        None,
    );
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let activity_events = events.clone();
    let capture = ExitCapture(events.clone());
    transmitter
        .schedule_unit_retry(
            Duration::from_secs(3600),
            ExchangeCallActivity::for_test(move || {
                activity_events.lock().unwrap().push("activity")
            }),
            Box::new(move || {
                drop(capture);
                panic!("shutdown must cancel the sleeping retry");
            }),
        )
        .unwrap();
    carrier.block_on(async {
        tokio::task::yield_now().await;
    });
    assert!(events.lock().unwrap().is_empty());
    drop(carrier);
    assert_eq!(*events.lock().unwrap(), ["capture", "activity"]);
}
#[test]
fn missing_frozen_sender_process_is_refused_before_tcp_dial() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut frame = unit_frame();
    frame.destination = novarocks_execution::runtime::endpoint::RuntimeEndpoint::from_socket_addr(
        listener.local_addr().unwrap(),
    );
    let transmitter = grpc_exchange_transmitter(
        crate::worker_test_support::test_worker_data_runtime(),
        Duration::from_secs(1),
        novarocks_worker::TaskInboundCapabilities::new(),
        #[cfg(novarocks_dev_controls)]
        None,
    );
    let (tx, rx) = std::sync::mpsc::channel();
    let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let exit = exited.clone();
    transmitter.deliver_unit(
        frame,
        CancellationToken::new(),
        ExchangeCallActivity::for_test(move || {
            exit.store(true, std::sync::atomic::Ordering::Release);
        }),
        Box::new(move |outcome| tx.send(outcome).unwrap()),
    );
    assert!(matches!(
        rx.recv_timeout(Duration::from_secs(1)).unwrap(),
        ExchangeCallOutcome::Refused(_)
    ));
    assert!(exited.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
#[test]
fn stalled_control_cancellation_keeps_activity_until_callback_and_capture_exit() {
    use novarocks_execution::runtime::task::io::exchange_unit::{
        ExchangeDemandCallOutcome, ExchangeDemandEntry, ExchangeDemandOperation,
    };
    use std::io::{Read, Write};
    use std::sync::mpsc;
    use std::time::Instant;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let frame = unit_frame();
    let stream = frame.receiver.stream;
    let runtime = crate::worker_test_support::test_worker_data_runtime();
    runtime
        .rpc_trust()
        .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Worker(
            stream.source().task().worker_process_id(),
        ))
        .unwrap();
    let transmitter = grpc_exchange_transmitter(
        runtime,
        Duration::from_secs(3),
        novarocks_worker::TaskInboundCapabilities::new(),
        #[cfg(novarocks_dev_controls)]
        None,
    );
    let (outcome_tx, outcome_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let (exit_tx, exit_rx) = mpsc::sync_channel(1);
    let stop = CancellationToken::new();
    transmitter.register_unit_demands(
        novarocks_execution::runtime::endpoint::RuntimeEndpoint::from_socket_addr(
            listener.local_addr().unwrap(),
        ),
        vec![ExchangeDemandEntry {
            stream,
            operation: ExchangeDemandOperation::StopSender,
        }],
        stop.clone(),
        ExchangeCallActivity::for_test(move || {
            exit_tx.send(()).unwrap();
        }),
        Box::new(move |outcome| {
            outcome_tx.send(outcome).unwrap();
            // Keep this actual callback/capture alive after reporting its
            // outcome. The activity must still belong to this same call.
            release_rx.recv().unwrap();
        }),
    );
    let accept_deadline = Instant::now() + Duration::from_secs(1);
    let mut accepted = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < accept_deadline, "control did not connect");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("control blackhole accept failed: {error}"),
        }
    };
    accepted
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut preface = [0; 24];
    accepted.read_exact(&mut preface).unwrap();
    assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    accepted.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
    // Use the existing RPC client's H2 request barrier: a connected
    // socket alone would still permit pre-send cancellation.
    loop {
        let mut header = [0; 9];
        accepted.read_exact(&mut header).unwrap();
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        let mut payload = vec![0; length as usize];
        accepted.read_exact(&mut payload).unwrap();
        let stream_id = u32::from_be_bytes(header[5..9].try_into().unwrap()) & 0x7fff_ffff;
        if header[3] == 1 && stream_id != 0 {
            break;
        }
    }
    stop.cancel();
    let outcome = outcome_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(
        matches!(outcome, ExchangeDemandCallOutcome::Unknown(_)),
        "{outcome:?}"
    );
    assert!(matches!(exit_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
    release_tx.send(()).unwrap();
    exit_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    drop(accepted);
}

#[test]
fn only_the_exact_local_destination_abort_fence_retires_stop_without_dialing() {
    use novarocks_execution::runtime::task::io::exchange_unit::{
        ExchangeDemandCallOutcome, ExchangeDemandEntry, ExchangeDemandOperation,
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut frame = unit_frame();
    frame.destination = novarocks_execution::runtime::endpoint::RuntimeEndpoint::from_socket_addr(
        listener.local_addr().unwrap(),
    );
    let stream = frame.receiver.stream;
    let runtime = crate::worker_test_support::test_worker_data_runtime();
    runtime
        .rpc_trust()
        .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Worker(
            stream.source().task().worker_process_id(),
        ))
        .unwrap();
    let capabilities = novarocks_worker::TaskInboundCapabilities::new();
    let transmitter = grpc_exchange_transmitter(
        runtime,
        Duration::from_secs(1),
        capabilities.clone(),
        #[cfg(novarocks_dev_controls)]
        None,
    );
    let call = |stream, operation| {
        let stop = CancellationToken::new();
        stop.cancel();
        let (tx, rx) = std::sync::mpsc::channel();
        transmitter.register_unit_demands(
            frame.destination.clone(),
            vec![ExchangeDemandEntry { stream, operation }],
            stop,
            ExchangeCallActivity::for_test(|| {}),
            Box::new(move |outcome| tx.send(outcome).unwrap()),
        );
        rx.recv_timeout(Duration::from_secs(2)).unwrap()
    };
    let node_execution = novarocks_execution_types::NodeExecutionRef::new(
        stream.destination().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        stream.destination().worker_process_id(),
    );
    // Missing metadata and normal release provide no retirement proof.
    assert!(matches!(
        call(stream, ExchangeDemandOperation::StopSender),
        ExchangeDemandCallOutcome::NotProcessed(_)
    ));
    let descriptor = unit_frame_descriptor(stream);
    capabilities.install(Arc::new(descriptor.clone())).unwrap();
    capabilities.close_node_execution(node_execution);
    assert!(matches!(
        call(stream, ExchangeDemandOperation::StopSender),
        ExchangeDemandCallOutcome::NotProcessed(_)
    ));
    let other_execution = QueryExecutionId::new(
        node_execution.query_execution_id().query_id(),
        AttemptId::new(2).unwrap(),
    )
    .unwrap();
    capabilities.abort_node_execution(novarocks_execution_types::NodeExecutionRef::new(
        other_execution,
        node_execution.coordinator_process_id(),
        node_execution.worker_process_id(),
    ));
    assert!(matches!(
        call(stream, ExchangeDemandOperation::StopSender),
        ExchangeDemandCallOutcome::NotProcessed(_)
    ));
    // The original positive abort fences all routes and late installation
    // even after their receiver descriptors have actually been removed.
    capabilities.abort_node_execution(node_execution);
    capabilities.remove(&descriptor);
    assert!(
        matches!(call(stream, ExchangeDemandOperation::StopSender), ExchangeDemandCallOutcome::RouteRetired(actual) if actual == stream)
    );
    let remote = TaskIdentity::new(
        stream.destination().query_execution_id(),
        stream.destination().stage_id(),
        stream.destination().task_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let remote_stream = ExchangeStreamIdentity::try_new(
        stream.source(),
        remote,
        stream.destination_task_key(),
        stream.destination_node(),
    )
    .unwrap();
    assert!(matches!(
        call(remote_stream, ExchangeDemandOperation::StopSender),
        ExchangeDemandCallOutcome::NotProcessed(_)
    ));
    let demand = ExchangeBacklog {
        next_sequence: ExchangeUnitSequence::FIRST,
        start_offset: 0,
        pending_wire_bytes: 1,
        head_wire_bytes: 1,
        following_wire_lengths: Vec::new(),
    };
    assert!(matches!(
        call(stream, ExchangeDemandOperation::Register(demand)),
        ExchangeDemandCallOutcome::NotProcessed(_)
    ));
    capabilities.forget_node_execution(node_execution);
    assert!(matches!(
        call(stream, ExchangeDemandOperation::StopSender),
        ExchangeDemandCallOutcome::NotProcessed(_)
    ));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn exact_normal_close_names_only_one_destination_stream() {
    let frame = unit_frame();
    let reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
    assert!(
        matches!(decode(&frame,&reply).unwrap(),codec::DecodedExchangeDeliveryOutcome::Observed {facts,..} if facts.receiver_closed==Some(ExchangeUnitCloseDisposition::Withdrawn))
    );
    let mut other = frame.clone();
    other.receiver.stream = ExchangeStreamIdentity::try_new(
        frame.receiver.stream.source(),
        task(),
        UniqueId::new(31, 32),
        frame.receiver.stream.destination_node(),
    )
    .unwrap();
    assert!(decode(&other, &reply).is_err());
}
#[test]
fn stale_process_wrong_sender_and_wrong_request_sequence_never_become_normal_close() {
    let frame = unit_frame();
    for mutation in 0..4 {
        let mut reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
        match mutation {
            0 => {
                state(&mut reply).stream.as_mut().unwrap().destination_task =
                    Some(novarocks_rpc_codec::identity::encode_task_identity(task()))
            }
            1 => state(&mut reply).stream.as_mut().unwrap().sender_ordinal += 1,
            2 => {
                state(&mut reply)
                    .stream
                    .as_mut()
                    .unwrap()
                    .source_task_key_lo += 1
            }
            _ => reply.last_sequence += 1,
        }
        assert!(decode(&frame, &reply).is_err());
    }
}
#[test]
fn missing_or_unfrozen_destination_proof_fails_closed() {
    let frame = unit_frame();
    for missing in 0..3 {
        let mut reply = response(&frame, ExchangeUnitCloseDisposition::Withdrawn);
        match missing {
            0 => state(&mut reply).stream.as_mut().unwrap().destination_task = None,
            1 => state(&mut reply).stream = None,
            _ => reply.outcome = None,
        }
        assert!(decode(&frame, &reply).is_err());
    }
}
#[test]
fn normal_close_requires_disposition_and_preserves_consumed_final_sequence() {
    let frame = unit_frame();
    let final_sequence = ExchangeUnitSequence::try_new(5).unwrap();
    let valid = response(
        &frame,
        ExchangeUnitCloseDisposition::Consumed { final_sequence },
    );
    assert!(
        matches!(decode(&frame,&valid).unwrap(),codec::DecodedExchangeDeliveryOutcome::Observed{facts,..} if facts.receiver_closed==Some(ExchangeUnitCloseDisposition::Consumed{final_sequence}))
    );
    let mut missing = valid.clone();
    state(&mut missing)
        .receiver_closed
        .as_mut()
        .unwrap()
        .disposition = None;
    assert!(decode(&frame, &missing).is_err());
    let mut zero = valid;
    state(&mut zero)
        .receiver_closed
        .as_mut()
        .unwrap()
        .disposition = Some(proto::exchange_unit_receiver_closed::Disposition::Consumed(
        proto::ExchangeUnitConsumed { final_sequence: 0 },
    ));
    assert!(decode(&frame, &zero).is_err());
}
