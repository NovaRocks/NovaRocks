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

/// The change feed that this service's grant subscriptions read.
pub(crate) fn grant_publisher(
    service: &super::WorkerRpcService,
) -> std::sync::Arc<crate::exchange_grant_subscription::ExchangeGrantPublisher> {
    service
        .exchange_data_plane
        .initialize_unit_publications()
        .unwrap()
}

/// Saturate the Data listener's actual blocking pool. Demand, its grant
/// callback and replay must finish before that pool can deliver the unit.
#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn exchange_registration_and_grants_progress_while_data_is_blocked() {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::Int64Array;
    use bytes::Bytes;
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution::runtime::exchange::{EndpointClose, ExchangePopResult};
    use novarocks_execution_types::ExchangeDeliveryRequirement;
    use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict;
    use novarocks_resource_api::stop::StopSource;
    use novarocks_rpc_codec::{FieldPath, exchange_unit_codec as codec};

    use crate::exchange_grant_subscription::tests::{
        backlog, delivery, facts, real_unit_receiver_fixture, real_unit_schema, single_batch,
        start_real_unit_receiver_service, subscription, unit_range,
    };
    use novarocks_worker_execution::execution_fixture::encode_declared_exchange_unit;

    let fixture = real_unit_receiver_fixture(ExchangeDeliveryRequirement::MustDrain);
    let stream = fixture.stream;
    let receiver = fixture.endpoint.consumer().unwrap();
    let chunk = Chunk::try_new_with_columns(
        real_unit_schema(fixture.factory.as_ref(), arrow::datatypes::DataType::Int64),
        vec![Arc::new(Int64Array::from(vec![7, 42]))],
    )
    .unwrap();
    let payload = Bytes::from(encode_declared_exchange_unit(&chunk));
    let unit = unit_range(1, 0, payload.len() as u64);
    let (mut data, mut control, client) =
        start_real_unit_receiver_service(stream, &fixture.execution, fixture.endpoint.clone(), 1);
    let (entered, occupied) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let jobs = data.data_jobs.clone().unwrap();
    assert!(control.data_jobs.is_none());
    let job = {
        let handle = data.runtime_handle();
        let _entered = handle.enter();
        super::submit_data_job(
            &jobs,
            "exchange_unit",
            std::time::Instant::now() + Duration::from_secs(8),
            None,
            move || {
                entered.send(()).unwrap();
                // Dropping the sender on failure unblocks the listener's join.
                let _ = blocked.recv();
                Ok(())
            },
        )
        .unwrap()
    };
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        occupied.await.unwrap();
        use novarocks_rpc_codec::catalog_manifest::{
            CatalogManifestPageRequest, CatalogManifestPageResponse,
        };
        use novarocks_rpc_transport::generated::worker_service_client::WorkerServiceClient;
        use novarocks_rpc_transport::ingress::IngressRejection;
        use novarocks_rpc_trust::RpcProcessIdentity;
        let trust = crate::worker_test_support::test_backend_rpc_trust();
        trust
            .bind_process_identity(RpcProcessIdentity::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ))
            .unwrap();
        let connect = |addr| async move {
            tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect()
                .await
                .unwrap()
        };
        let mut fe = WorkerServiceClient::with_interceptor(
            connect(control.bound_addr()).await,
            trust.client_interceptor(),
        );
        assert!(
            fe.heartbeat(super::proto::HeartbeatRequest {})
                .await
                .unwrap()
                .into_inner()
                .descriptor
                .is_some()
        );
        let manifest = novarocks_execution_types::CatalogManifest::try_from_handles([]).unwrap();
        let page = CatalogManifestPageRequest::new(
            stream.destination().worker_process_id(),
            manifest.root(),
            0,
            std::num::NonZeroUsize::new(1024).unwrap(),
        );
        let reply = fe
            .fetch_catalog_manifest_page(page.to_proto())
            .await
            .unwrap()
            .into_inner();
        CatalogManifestPageResponse::parse_for_request(reply, page).unwrap();
        drop(fe);

        // This occupies a real executor position without taking an ordinary
        // body permit, so the other data handlers can reach their submit step.
        let mut fe = WorkerServiceClient::with_interceptor(
            connect(data.bound_addr()).await,
            trust.client_interceptor(),
        );
        let prune = novarocks_rpc_codec::catalog::PruneCatalogsRequest::new([]).unwrap();
        let error = fe
            .prune_catalogs(prune.as_proto().clone())
            .await
            .unwrap_err();
        assert_eq!(
            IngressRejection::from_status(&error),
            Some(IngressRejection::DataJobsFull)
        );
        drop(fe);
        let peer = crate::worker_test_support::test_backend_rpc_trust();
        peer.bind_process_identity(RpcProcessIdentity::Worker(
            stream.source().task().worker_process_id(),
        ))
        .unwrap();
        let mut sender = WorkerServiceClient::with_interceptor(
            connect(data.bound_addr()).await,
            peer.client_interceptor(),
        );
        let error = sender
            .transmit_runtime_filter_envelope(
                crate::runtime_filter_rpc::tests::valid_wire_envelope(
                    super::filter::RuntimeFilterEnvelopeKind::Contribution,
                ),
            )
            .await
            .unwrap_err();
        assert_eq!(
            IngressRejection::from_status(&error),
            Some(IngressRejection::DataJobsFull)
        );
        drop(sender);
        let subscription = subscription(stream, 1);
        let mut live = client
            .subscribe_exchange_grants_async(
                codec::encode_grant_subscription(subscription),
                Duration::from_secs(2),
                StopSource::new().view(),
            )
            .await
            .unwrap();
        let path = || FieldPath::root("blocked_data");
        let initial = live.message().await.unwrap().unwrap();
        assert_eq!(
            codec::decode_grant_batch(&initial, subscription, path())
                .unwrap()
                .states[0]
                .facts,
            facts(0, 0)
        );
        assert!(live.message().await.unwrap().unwrap().snapshot_complete);

        // The sender can lose the original reply after registration. Replay
        // the exact same backlog, including its already-granted unit.
        let demand = codec::encode_demand_request(
            &[codec::DecodedExchangeDemandEntry {
                stream,
                operation: codec::ExchangeDemandOperation::Backlog(backlog(unit)),
            }],
            path(),
        )
        .unwrap();
        for _ in 0..2 {
            let reply = client
                .register_exchange_demand_async(
                    demand.clone(),
                    Duration::from_secs(2),
                    StopSource::new().view(),
                )
                .await
                .unwrap();
            let state = codec::decode_demand_response(&reply, &[stream], path())
                .unwrap()
                .results;
            assert_eq!(state[0].outcome, Ok(facts(0, unit.wire_bytes)));
        }
        let delta = live.message().await.unwrap().unwrap();
        let credit = codec::decode_grant_batch(&delta, subscription, path()).unwrap();
        assert_eq!(credit.states[0].stream, stream);
        assert_eq!(credit.states[0].facts, facts(0, unit.wire_bytes));
        let flow = fixture
            .execution
            .exchange_endpoint_factory()
            .try_flow_snapshot()
            .unwrap();
        assert_eq!(flow.granted_not_received_bytes, unit.wire_bytes);
        assert!(!job.is_finished());
        // The actual data call has credit, but it cannot enter the handler.
        // Reuse the identical encoded request when the executor reopens.
        let request = codec::encode_delivery_request(delivery(stream, unit, payload));
        let busy = client
            .deliver_exchange_unit_async(
                request.clone(),
                Duration::from_secs(2),
                StopSource::new().view(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            busy,
            crate::rpc_client::PeerRpcFailure::Busy(IngressRejection::DataJobsFull)
        ));
        assert_eq!(
            fixture
                .execution
                .exchange_endpoint_factory()
                .try_flow_snapshot()
                .unwrap()
                .granted_not_received_bytes,
            unit.wire_bytes,
        );
        assert!(receiver.consume_unit_for_fixture().unwrap().is_none());
        release.send(()).unwrap();
        job.await.unwrap().unwrap();

        let reply = client
            .deliver_exchange_unit_async(request, Duration::from_secs(2), StopSource::new().view())
            .await
            .unwrap();
        assert_eq!(
            codec::decode_delivery_response(&reply, stream, single_batch(unit), path()).unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed {
                verdict: ExchangeAdmissionVerdict::Applied,
                facts: facts(1, unit.wire_bytes),
            }
        );
        let Some(ExchangePopResult::Chunk(chunk)) = receiver.consume_unit_for_fixture().unwrap()
        else {
            panic!("the granted unit must reach the receiver");
        };
        assert_eq!(
            chunk.columns()[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some(7), Some(42)]
        );
        assert!(receiver.consume_unit_for_fixture().unwrap().is_none());
    })
    .await;
    drop(release);
    fixture.endpoint.shut(EndpointClose::FailureStop);
    data.stop().unwrap();
    assert!(
        matches!(jobs.try_submit("exchange_unit",std::time::Instant::now()+Duration::from_secs(1)),Err(status) if status.code()==tonic::Code::Unavailable)
    );
    control.stop().unwrap();
    result.expect("blocked Data Exchange test exceeded the failure watchdog");
}

#[tokio::test]
async fn data_job_lives_through_a_dropped_rpc_and_only_full_returns_busy() {
    use super::{DataJobs, submit_data_job};
    use novarocks_rpc_transport::ingress::IngressRejection;
    use std::time::{Duration, Instant};
    let jobs = DataJobs::new(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let (finished, done) = tokio::sync::oneshot::channel();
    let first = submit_data_job(&jobs, "exchange_unit", deadline, None, move || {
        entered.send(()).unwrap();
        let _ = blocked.recv();
        finished.send(()).unwrap();
        Ok(())
    })
    .unwrap();
    waiting.await.unwrap();
    // The caller's wait expires after business entry. Its JoinHandle is
    // dropped with the timeout while the actual handler is still running.
    assert!(
        tokio::time::timeout(std::time::Duration::ZERO, first)
            .await
            .is_err()
    );
    let registry = prometheus::Registry::new();
    crate::metrics::register(&registry).unwrap();
    let metrics = || crate::metrics::render_metrics(&registry).unwrap();
    // Other RPC listeners may publish to this process registry too.
    // The admission checks below observe this specific listener.
    assert!(metrics().contains(r#"novarocks_rpc_data_jobs{method="exchange_unit"}"#));
    for method in ["exchange_unit", "runtime_filter", "prune_catalogs"] {
        let err =
            submit_data_job::<()>(&jobs, method, deadline, None, || panic!("busy handler ran"))
                .unwrap_err();
        assert_eq!(
            IngressRejection::from_status(&err),
            Some(IngressRejection::DataJobsFull)
        );
        let err = submit_data_job::<()>(&jobs, method, Instant::now(), None, || {
            panic!("expired handler ran")
        })
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(IngressRejection::from_status(&err), None);
    }
    assert!(
        metrics().contains(
            r#"novarocks_rpc_data_job_events_total{event="full",method="runtime_filter"}"#
        )
    );
    release.send(()).unwrap();
    done.await.unwrap();
    tokio::time::timeout_at(deadline.into(), async {
        loop {
            match submit_data_job(&jobs, "runtime_filter", deadline, None, || Ok(42)) {
                Ok(task) => {
                    assert_eq!(task.await.unwrap().unwrap(), 42);
                    assert!(metrics().contains(r#"novarocks_rpc_data_job_events_total{event="exited",method="exchange_unit"}"#));
                    break;
                }
                Err(error) => assert_eq!(
                    IngressRejection::from_status(&error),
                    Some(IngressRejection::DataJobsFull)
                ),
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn a_job_that_expires_on_the_executor_never_enters_the_handler() {
    use super::{DataJobs, submit_data_job};
    use std::time::{Duration, Instant};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let jobs = DataJobs::new(1);
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let first = super::serve_blocking(None, move || {
            entered.send(()).unwrap();
            let _ = blocked.recv();
        });
        waiting.await.unwrap();
        let deadline = Instant::now() + Duration::from_millis(100);
        let queued = submit_data_job::<()>(&jobs, "prune_catalogs", deadline, None, || {
            panic!("expired handler ran")
        })
        .unwrap();
        tokio::time::sleep_until(deadline.into()).await;
        release.send(()).unwrap();
        first.await.unwrap();
        assert_eq!(
            queued.await.unwrap().unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
        let next = submit_data_job(
            &jobs,
            "exchange_unit",
            Instant::now() + Duration::from_secs(2),
            None,
            || Ok(42),
        )
        .unwrap();
        assert_eq!(next.await.unwrap().unwrap(), 42);
    });
}

#[test]
fn decoded_catalog_prune_past_deadline_cannot_reach_the_authority() {
    let request = novarocks_rpc_codec::catalog::PruneCatalogsRequest::new([]).unwrap();
    let error = super::handle_prune_catalogs(
        &crate::exchange_grant_subscription::tests::UnusedIngress,
        request.as_proto().clone(),
        std::time::Instant::now(),
    )
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
}

/// Destruction of an unstarted dispatch runs inside the same position as
/// execution. Inspecting the captured handler requires the private dispatch.
#[test]
fn discarded_dispatch_holds_the_position_until_handler_destruction() {
    use super::{DataJobs, RpcBlockingDispatch};
    use novarocks_rpc_transport::ingress::IngressRejection;
    use std::time::{Duration, Instant};
    struct Capture(DataJobs, Instant);
    impl Drop for Capture {
        fn drop(&mut self) {
            let error = self.0.try_submit("exchange_unit", self.1).err().unwrap();
            assert_eq!(
                IngressRejection::from_status(&error),
                Some(IngressRejection::DataJobsFull)
            );
        }
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let jobs = DataJobs::new(1);
    let job = jobs.try_submit("runtime_filter", deadline).unwrap();
    let capture = Capture(jobs.clone(), deadline);
    let dispatch = RpcBlockingDispatch {
        _job: Some(job),
        observation: None,
        handler: Some(move || drop(capture)),
    };
    drop(dispatch);
    let _resumed = jobs.try_submit("prune_catalogs", deadline).unwrap();
    assert!(jobs.try_submit("prune_catalogs", deadline).is_err());
}
