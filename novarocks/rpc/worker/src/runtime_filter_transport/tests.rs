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

//! Observe payload copies, per-route retry state and completion channel ownership.

use super::*;
use novarocks_proto::filter::{
    RuntimeFilterAcceptStatus, RuntimeFilterContributionRouteIdentity,
    RuntimeFilterEnvelopeResponse, RuntimeFilterRouteIdentity,
    runtime_filter_route_identity::Value,
};
use novarocks_worker_execution::runtime_filter::domain::BackendAcceptStatus;
use novarocks_worker_execution::runtime_filter_sender::WorkerRuntimeFilterRetryPolicy;
use std::future::Future;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Poll, Waker};

fn contribution_route() -> RuntimeFilterRouteIdentity {
    RuntimeFilterRouteIdentity {
        value: Some(Value::Contribution(
            RuntimeFilterContributionRouteIdentity {
                producer_binding_id: 17,
                task_key: Some(novarocks_proto::common::UniqueId { hi: 18, lo: 19 }),
                partition_id: 0,
                sequence: 0,
            },
        )),
    }
}

#[test]
fn unary_ack_decode_retains_rpc_route_and_strict_status() {
    let ack = decode_runtime_filter_unary_ack(RuntimeFilterEnvelopeResponse {
        acked_route_identity: Some(contribution_route()),
        accept_status: RuntimeFilterAcceptStatus::Duplicate as i32,
        rejection_reason: String::new(),
    })
    .unwrap();
    assert_eq!(ack.status(), BackendAcceptStatus::Duplicate);
    assert!(ack.identity().as_contribution().is_some());
}

#[test]
fn unary_ack_decode_rejects_success_with_rejection_reason() {
    let error = decode_runtime_filter_unary_ack(RuntimeFilterEnvelopeResponse {
        acked_route_identity: Some(contribution_route()),
        accept_status: RuntimeFilterAcceptStatus::Accepted as i32,
        rejection_reason: "unexpected".to_string(),
    })
    .unwrap_err();
    assert!(matches!(
        error,
        super::WorkerRuntimeFilterUnaryError::Contract(_)
    ));
}

struct ScriptedClient {
    failure: Option<WorkerRuntimeFilterUnaryError>,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl WorkerRuntimeFilterEnvelopeUnaryClient for ScriptedClient {
    async fn transmit(
        &self,
        _: BackendRemoteRoute,
        envelope: Arc<WorkerRuntimeFilterEnvelope>,
        _: Duration,
    ) -> Result<WorkerRuntimeFilterUnaryAck, WorkerRuntimeFilterUnaryError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(failure) = &self.failure {
            Err(failure.clone())
        } else {
            Ok(WorkerRuntimeFilterUnaryAck::new(
                *envelope.route_identity(),
                BackendAcceptStatus::Accepted,
            ))
        }
    }
}

fn request() -> SinkRequest {
    use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
    use novarocks_worker_execution::runtime_filter::domain::{
        BackendEnvelopeKind, BackendRouteEdgeId, BackendRouteEndpoint, BackendRoutePeer,
        BackendRouteRole, BackendRoutingChannel, BackendRoutingEdge, BackendRoutingShard,
    };
    let fixture =
        novarocks_worker_execution::runtime_filter::fixture::WorkerRuntimeFilterFixture::membership(
        );
    let producer = fixture.producer_contract();
    let task = novarocks_cluster_types::UniqueId::new(18, 19);
    let source = BackendRouteRole::Producer(producer.binding_id());
    let edge = BackendRoutingEdge::new(
        BackendRouteEdgeId::new(1),
        BackendRouteEndpoint::new(1, source).unwrap(),
        BackendRouteEndpoint::new(2, BackendRouteRole::Aggregator).unwrap(),
        BackendRoutePeer::Remote {
            worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
            participant_id: 2,
            endpoint: RuntimeEndpoint::new("127.0.0.1", 9072).unwrap(),
        },
        [BackendEnvelopeKind::TaskMembership],
    )
    .unwrap();
    let routing = BackendRoutingShard::new(
        fixture.identity(),
        1,
        [BackendRoutingChannel::new(
            producer.channel_id(),
            [source],
            [],
            [edge],
            [((producer.binding_id(), task), 1)],
        )
        .unwrap()],
    )
    .unwrap();
    let decision = routing
        .route_producer(
            producer.channel_id(),
            producer.binding_id(),
            BackendEnvelopeKind::TaskMembership,
        )
        .unwrap();
    let contribution = fixture.membership_contribution();
    let envelope = WorkerRuntimeFilterEnvelope::new(
        BackendEnvelopeKind::TaskMembership,
        fixture.identity(),
        producer.channel_id(),
        WorkerRpcRouteIdentity::producer_instance(
            novarocks_worker_execution::runtime_filter_envelope::BackendRpcProducerInstanceRouteIdentity::new(producer.binding_id(),task),
        ),
        None,None,
        contribution.contract_digest(),
        novarocks_execution::runtime_filter::feedback_domain::RuntimeFilterFeedbackDomain::All.encode_task_result(4096).unwrap(),
    )
    .unwrap();
    SinkRequest {
        route: decision.remote_routes()[0].clone(),
        envelope: BackendRpcRuntimeFilterTransportEnvelope::new(
            Arc::new(envelope),
            WorkerRuntimeFilterRetryPolicy::new(
                Duration::from_millis(1),
                3,
                Duration::from_secs(10),
            )
            .unwrap(),
        )
        .unwrap(),
    }
}

#[test]
fn runtime_filter_checks_exact_bytes_before_copying() {
    use prost::Message;
    let item = request();
    let envelope = item.envelope.envelope();
    let actual = encode_runtime_filter_envelope(envelope).encoded_len();
    let mut copies = 0;
    for limit in [actual - 1, actual] {
        let result = checked_request(envelope, limit, |e| {
            copies += 1;
            encode_runtime_filter_envelope(e)
        });
        if limit == actual {
            assert_eq!(result.unwrap().encoded_len(), actual);
            assert_eq!(copies, 1);
        } else {
            assert!(matches!(
                result,
                Err(WorkerRuntimeFilterUnaryError::Contract(_))
            ));
            assert_eq!(copies, 0);
        }
    }
}

#[tokio::test]
async fn runtime_filter_exhausts_only_transient_retries_on_the_original_route() {
    use WorkerRuntimeFilterSinkCompletion::{Retried, TransportFailure};
    use WorkerRuntimeFilterTransportFailureReason::{AttemptsExhausted, ContractRejected};
    use novarocks_rpc_transport::ingress::IngressRejection;
    for (status, reason, calls) in [
        (tonic::Status::unavailable("same"), AttemptsExhausted, 3),
        (
            IngressRejection::DataJobsFull.status("same"),
            AttemptsExhausted,
            3,
        ),
        (
            IngressRejection::BodyLimit.status("same"),
            ContractRejected,
            1,
        ),
        (
            tonic::Status::resource_exhausted("same"),
            ContractRejected,
            1,
        ),
        (tonic::Status::out_of_range("same"), ContractRejected, 1),
    ] {
        let item = request();
        let identity = *item.envelope.envelope().route_identity();
        let error = unary_failure(PeerRpcFailure::from_status(&AtomicBool::new(true), status));
        let client = Arc::new(ScriptedClient {
            failure: Some(error.clone()),
            calls: AtomicUsize::new(0),
        });
        let (send, mut receive) = mpsc::channel(4);
        let completion = process_request(item, client.clone(), &send, &Notify::new())
            .await
            .unwrap();
        assert_eq!(completion, TransportFailure(identity, error, reason));
        assert_eq!(client.calls.load(Ordering::SeqCst), calls);
        for _ in 1..calls {
            assert_eq!(receive.try_recv().unwrap(), Retried(identity));
        }
        assert!(receive.try_recv().is_err());
    }
}

#[tokio::test]
async fn a_retry_stops_at_the_original_deadline() {
    let SinkRequest { route, envelope } = request();
    let (envelope, _) = envelope.into_parts();
    let identity = *envelope.route_identity();
    let envelope = BackendRpcRuntimeFilterTransportEnvelope::new(
        envelope,
        WorkerRuntimeFilterRetryPolicy::new(
            Duration::from_millis(100),
            3,
            Duration::from_millis(50),
        )
        .unwrap(),
    )
    .unwrap();
    let client = Arc::new(ScriptedClient {
        failure: Some(WorkerRuntimeFilterUnaryError::transport("scripted")),
        calls: AtomicUsize::new(0),
    });
    let (send, mut receive) = mpsc::channel(4);
    let item = SinkRequest { route, envelope };
    let completion = process_request(item, client.clone(), &send, &Notify::new())
        .await
        .unwrap();
    assert!(matches!(
        completion,
        WorkerRuntimeFilterSinkCompletion::TransportFailure(
            failed,
            _,
            WorkerRuntimeFilterTransportFailureReason::Deadline,
        ) if failed == identity
    ));
    assert_eq!(client.calls.load(Ordering::SeqCst), 1);
    assert!(receive.try_recv().is_err());
}

#[tokio::test]
async fn an_ack_for_another_message_is_rejected() {
    struct WrongAck(WorkerRpcRouteIdentity, AtomicUsize);
    #[async_trait::async_trait]
    impl WorkerRuntimeFilterEnvelopeUnaryClient for WrongAck {
        async fn transmit(
            &self,
            _: BackendRemoteRoute,
            _: Arc<WorkerRuntimeFilterEnvelope>,
            _: Duration,
        ) -> Result<WorkerRuntimeFilterUnaryAck, WorkerRuntimeFilterUnaryError> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(WorkerRuntimeFilterUnaryAck::new(
                self.0,
                BackendAcceptStatus::Accepted,
            ))
        }
    }
    let item = request();
    let identity = *item.envelope.envelope().route_identity();
    let other = decode_runtime_filter_unary_ack(RuntimeFilterEnvelopeResponse {
        acked_route_identity: Some(contribution_route()),
        accept_status: RuntimeFilterAcceptStatus::Accepted as i32,
        rejection_reason: String::new(),
    })
    .unwrap()
    .identity();
    assert_ne!(identity, other);
    let client = Arc::new(WrongAck(other, AtomicUsize::new(0)));
    let (send, mut receive) = mpsc::channel(4);
    let completion = process_request(item, client.clone(), &send, &Notify::new())
        .await
        .unwrap();
    assert!(matches!(
        completion,
        WorkerRuntimeFilterSinkCompletion::TransportFailure(
            failed,
            WorkerRuntimeFilterUnaryError::Contract(_),
            WorkerRuntimeFilterTransportFailureReason::ContractRejected,
        ) if failed == identity
    ));
    assert_eq!(client.1.load(Ordering::SeqCst), 1);
    assert!(receive.try_recv().is_err());
}

#[test]
fn stop_exits_a_worker_blocked_on_its_full_completion_channel() {
    full_completion_channel_stops(false);
}

#[test]
fn stop_exits_a_worker_blocked_on_its_full_retry_completion_channel() {
    full_completion_channel_stops(true);
}

fn poll_once<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn full_completion_channel_stops(retry: bool) {
    let runtime = test_worker_data_runtime();
    runtime.block_on(async move {
        let request = request();
        let identity = *request.envelope.envelope().route_identity();
        let (requests, receiver) = mpsc::channel(1);
        requests
            .try_send(request)
            .unwrap_or_else(|_| panic!("one paid request fits"));
        let (completions, _receiver) = mpsc::channel(1);
        completions
            .try_send(WorkerRuntimeFilterSinkCompletion::Retried(identity))
            .unwrap();
        let client = Arc::new(ScriptedClient {
            failure: retry.then(|| WorkerRuntimeFilterUnaryError::transport("scripted retry")),
            calls: AtomicUsize::new(0),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let mut future = Box::pin(run_worker(
            receiver,
            completions,
            client.clone(),
            shutdown.clone(),
            notify.clone(),
        ));
        assert!(poll_once(future.as_mut()).is_pending());
        if retry {
            // The first poll armed the retry timer. Once it is due, this
            // poll reaches the full retry-completion send, not the timer.
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert!(poll_once(future.as_mut()).is_pending());
        }
        assert_eq!(client.calls.load(Ordering::SeqCst), 1);
        shutdown.store(true, Ordering::Release);
        notify.notify_one();
        assert_eq!(poll_once(future.as_mut()), Poll::Ready(()));
        drop(future);
    });
}

#[cfg(novarocks_dev_controls)]
#[test]
fn scoped_sender_rejects_after_shutdown_and_waits_for_in_flight_rpc_drop() {
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use novarocks_worker_execution::runtime_filter::participant::RuntimeFilterMemoryDelivery;
    use std::sync::mpsc as sync;

    struct PendingClient {
        started: sync::Sender<()>,
        dropping: sync::Sender<()>,
        finish: Mutex<sync::Receiver<()>>,
    }
    struct InFlight<'a>(&'a PendingClient);
    impl Drop for InFlight<'_> {
        fn drop(&mut self) {
            let _ = self.0.dropping.send(());
            let _ = self
                .0
                .finish
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        }
    }
    #[async_trait::async_trait]
    impl WorkerRuntimeFilterEnvelopeUnaryClient for PendingClient {
        async fn transmit(
            &self,
            _: BackendRemoteRoute,
            _: Arc<WorkerRuntimeFilterEnvelope>,
            _: Duration,
        ) -> Result<WorkerRuntimeFilterUnaryAck, WorkerRuntimeFilterUnaryError> {
            let _rpc = InFlight(self);
            self.started.send(()).unwrap();
            std::future::pending().await
        }
    }

    let runtime = test_worker_data_runtime();
    let manager = LocalMemoryManager::for_worker(128 << 20, 32 << 20, 64 << 20).unwrap();
    let query = manager
        .open_query(ExternalRef::new(0x51, 0x53), None)
        .unwrap();
    let memory = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    let delivery = RuntimeFilterMemoryDelivery::for_context(memory.clone());
    let senders = novarocks_worker::FilterSenders::for_test();
    delivery.install_failure_reporter(senders.delivery_failure_reporter());
    let (started, entered) = sync::channel();
    let (dropping, exiting) = sync::channel();
    let (release, finish) = sync::channel();
    let client = Arc::new(PendingClient {
        started,
        dropping,
        finish: Mutex::new(finish),
    });
    let sink = GrpcRuntimeFilterEnvelopeSink::prepare_with_client_and_capacities(client, 1, 1)
        .start_with_memory(
            runtime.clone(),
            RuntimeFilterLaunch {
                senders: senders.clone(),
                memory,
            },
            delivery,
        );
    let item = request();
    assert_eq!(
        sink.try_send(item.route, item.envelope),
        WorkerRuntimeFilterSinkSubmitOutcome::Submitted
    );
    entered.recv_timeout(Duration::from_secs(10)).unwrap();
    sink.shutdown();
    let late = request();
    assert_eq!(
        sink.try_send(late.route, late.envelope),
        WorkerRuntimeFilterSinkSubmitOutcome::Shutdown
    );
    exiting.recv_timeout(Duration::from_secs(10)).unwrap();
    runtime.block_on(async {
        let mut joining = std::pin::pin!(senders.join());
        assert!(poll_once(joining.as_mut()).is_pending());
        release.send(()).unwrap();
        joining.await
    });
}

#[test]
fn a_full_task_result_queue_never_acknowledges_or_replaces_the_buffered_request() {
    let client = Arc::new(ScriptedClient {
        failure: None,
        calls: AtomicUsize::new(0),
    });
    let prepared =
        GrpcRuntimeFilterEnvelopeSink::prepare_with_client_and_capacities(client.clone(), 1, 1);
    let submit = || {
        let item = request();
        prepared.sink.try_send(item.route, item.envelope)
    };
    // The prepared sender has not been polled yet. Only the first request is owned.
    assert_eq!(submit(), WorkerRuntimeFilterSinkSubmitOutcome::Submitted);
    assert_eq!(submit(), WorkerRuntimeFilterSinkSubmitOutcome::QueueFull);
    assert_eq!(client.calls.load(Ordering::SeqCst), 0);
    assert!(prepared.sink.try_recv_completion().is_none());
    prepared.sink.shutdown();
    assert_eq!(submit(), WorkerRuntimeFilterSinkSubmitOutcome::Shutdown);
}
