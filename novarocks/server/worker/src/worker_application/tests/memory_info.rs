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

//! Exercise the actual authenticated listener, memory manager, task host
//! and node execution owner together. A small HTTP/2 receive window holds one
//! response open without installing a test hook in any production path.

use super::*;
use futures::FutureExt;
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, task_execution::identity::TaskIdentity,
};
use novarocks_memory::ExternalRef;
use novarocks_rpc_codec::node_status;
use novarocks_rpc_codec::{
    TransportMessageLimits,
    identity::{encode_node_execution_ref, encode_task_identity, encode_task_operation_id},
    memory_info::MemoryInfoRequest,
    rpc::RpcMethod,
};
use novarocks_rpc_trust::{RpcClientAuthInterceptor, RpcProcessIdentity, RpcTrust};
use novarocks_worker_execution::execution_fixture::creation_body::Body;
use prost::Message;
use protocol::{task_operation::Operation, task_operation_verdict::Ack};
use std::num::NonZeroUsize;
use tonic::service::interceptor::InterceptedService;

type Peer =
    tonic::client::Grpc<InterceptedService<tonic::transport::Channel, RpcClientAuthInterceptor>>;

fn prepare_memory_worker(
    configure: impl FnOnce(&mut WorkerServerConfig),
) -> (WorkerApplicationHost, u16) {
    // Keep all three ports distinct through configuration and runtime setup.
    // The host still binds its own listeners and reports any handoff conflict.
    let ports: [TcpListener; 3] =
        std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let [data, control, metrics] = ports
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let mut config = worker_config_with_ports(data, data, control, metrics);
    configure(&mut config);
    let runtime = test_data_runtime();
    drop(ports);
    let host = WorkerApplicationHost::prepare(config, runtime, None).unwrap();
    assert!(host.publish_ready());
    (host, metrics)
}

async fn send<T: Message + Send + 'static>(
    peer: &mut Peer,
    method: RpcMethod,
    request: T,
    max: usize,
) -> protocol::ApplyTaskOperationsResponse {
    use novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan;
    use novarocks_rpc_transport::rpc_codec::{RpcProstCodec, UnaryEncodingPlan};
    let reply = OperationReplyDecodePlan::for_response(1, max).unwrap();
    let encoding = UnaryEncodingPlan::for_original_operation(request.encoded_len()).unwrap();
    peer.ready().await.unwrap();
    peer.unary(
        tonic::Request::new(request),
        hyper::http::uri::PathAndQuery::from_static(method.contract().path),
        RpcProstCodec::with_original_operation_plans(reply, encoding),
    )
    .await
    .unwrap()
    .into_inner()
}

fn envelope() -> protocol::TaskOperationEnvelope {
    protocol::TaskOperationEnvelope {
        operation_id: Some(encode_task_operation_id(
            novarocks_execution_types::testkit::task_operation_id(),
        )),
        max_wait_millis: 5_000,
    }
}

fn ack(
    response: protocol::ApplyTaskOperationsResponse,
    envelope: protocol::TaskOperationEnvelope,
    expected: protocol::TaskOperationOutcome,
) -> Ack {
    let receipt = match (
        response.receipts.as_slice(),
        response.header_receipt.as_ref(),
    ) {
        ([receipt], None) | ([], Some(receipt)) => receipt,
        _ => panic!("unexpected receipts {response:?}"),
    };
    assert_eq!(receipt.operation_id, envelope.operation_id);
    let Some(protocol::task_operation_receipt::Result::Verdict(verdict)) = &receipt.result else {
        panic!("{receipt:?}")
    };
    assert_eq!(verdict.outcome(), expected, "{verdict:?}");
    verdict.ack.clone().unwrap()
}

async fn apply(
    data: &mut Peer,
    operation: Operation,
    expected: protocol::TaskOperationOutcome,
) -> Ack {
    let envelope = envelope();
    let response = send(
        data,
        RpcMethod::ApplyTaskOperations,
        protocol::ApplyTaskOperationsRequest {
            creation_header: None,
            response_max_bytes: TransportMessageLimits::DEFAULT.ordinary_response_max_bytes as u64,
            operations: vec![protocol::TaskOperation {
                envelope: Some(envelope.clone()),
                operation: Some(operation),
            }],
        },
        TransportMessageLimits::DEFAULT.ordinary_response_max_bytes,
    )
    .await;
    ack(response, envelope, expected)
}

pub(super) fn creation_header(
    node_execution: &protocol::NodeExecutionRef,
) -> protocol::NodeExecutionCreationHeader {
    protocol::NodeExecutionCreationHeader {
        query_credentials: vec![],
        envelope: Some(envelope()),
        identity: Some(
            protocol::node_execution_creation_header::Identity::Background(Default::default()),
        ),
        catalog_assignment: Some(
            novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment::Static(vec![])
                .into_proto(),
        ),
        node_execution: Some(node_execution.clone()),
        initial_runtime_filter: Some(Default::default()),
        initial_credential: Some(protocol::NodeExecutionCredentialDomain {
            credential_domain_id: 1,
            epoch: 1,
            descriptors: vec![],
        }),
        query_options: Some(protocol::QueryOptions {
            task_concurrency: Some(1),
            ..Default::default()
        }),
        query_deadline_remaining_ms: None,
        protocol_retention_millis: Some(60_000),
        task_info_update_interval_nanos: Some(3_000_000_000),
    }
}
async fn establish(data: &mut Peer, node_execution: &protocol::NodeExecutionRef) {
    let header = creation_header(node_execution);
    let envelope = header.envelope.clone().unwrap();
    let max = TransportMessageLimits::DEFAULT.ordinary_response_max_bytes;
    let reply = send(
        data,
        RpcMethod::ApplyTaskOperations,
        protocol::ApplyTaskOperationsRequest {
            operations: vec![],
            creation_header: Some(header),
            response_max_bytes: max as u64,
        },
        max,
    )
    .await;
    assert!(reply.receipts.is_empty());
    let Ack::NodeExecution(active) = ack(reply, envelope, protocol::TaskOperationOutcome::Accepted)
    else {
        panic!("missing node execution")
    };
    assert_eq!(active.node_execution.as_ref(), Some(node_execution));
}

async fn abort(
    control: &mut Peer,
    node_execution: &protocol::NodeExecutionRef,
    expected: protocol::TaskOperationOutcome,
) {
    let envelope = envelope();
    let command = protocol::task_control_operation::Control::AbortNodeExecution(
        protocol::AbortNodeExecutionRequest {
            node_execution: Some(node_execution.clone()),
            cause: protocol::NodeExecutionAbortCause::QueryFailed as i32,
            protocol_retention_millis: Some(75_000),
        },
    );
    let response = send(
        control,
        RpcMethod::ApplyTaskControlOperations,
        protocol::ApplyTaskControlOperationsRequest {
            response_max_bytes: TransportMessageLimits::DEFAULT.control_response_max_bytes as u64,
            operations: vec![protocol::TaskControlOperation {
                envelope: Some(envelope.clone()),
                control: Some(command),
            }],
        },
        TransportMessageLimits::DEFAULT.control_response_max_bytes,
    )
    .await;
    let Ack::NodeExecution(receipt) = ack(response, envelope, expected) else {
        panic!("missing abort receipt")
    };
    assert_eq!(receipt.node_execution.as_ref(), Some(node_execution));
    assert_eq!(
        receipt.termination_cause,
        Some(protocol::NodeExecutionAbortCause::QueryFailed as i32)
    );
}

fn root_task(node_execution: &protocol::NodeExecutionRef, task: TaskIdentity) -> Operation {
    let body = Body::bounded_root(
        novarocks_result_types::FrozenRootOutput::CountOnly,
        &[4, 5, 6],
    );
    let deployment = protocol::TaskDescriptor {
        identity: Some(encode_task_identity(task)),
        coordinator_process_id: node_execution.coordinator_process_id.clone(),
        width: Some(protocol::task_descriptor::Width::Bound(1)),
        topology: Some(Default::default()),
    };
    Operation::CreateTask(protocol::CreateTaskRequest {
        fragment_package: body.package,
        deployment: deployment.encode_to_vec().into(),
    })
}

/// Replays the original creation until its reported status is conclusive.
async fn await_root_status(
    data: &mut Peer,
    create: &Operation,
    task: TaskIdentity,
    mut expected: protocol::TaskOperationOutcome,
    mut concluded: impl FnMut(&protocol::TaskStatus) -> bool,
) {
    loop {
        let Ack::CreateTask(task_ack) = apply(data, create.clone(), expected).await else {
            panic!("missing task ack")
        };
        let status = task_ack.current_status.unwrap();
        assert_eq!(status.identity, Some(encode_task_identity(task)));
        if concluded(&status) {
            return;
        }
        expected = protocol::TaskOperationOutcome::Idempotent;
        tokio::task::yield_now().await;
    }
}

fn is_live(status: &protocol::TaskStatus) -> bool {
    matches!(
        status.state(),
        protocol::TaskState::Planned | protocol::TaskState::Running
    )
}

async fn run_root(
    data: &mut Peer,
    node_execution: &protocol::NodeExecutionRef,
    task: TaskIdentity,
) {
    let create = root_task(node_execution, task);
    let accepted = protocol::TaskOperationOutcome::Accepted;
    await_root_status(data, &create, task, accepted, |status| {
        if is_live(status) {
            return false;
        }
        assert_eq!(status.state(), protocol::TaskState::Finished, "{status:?}");
        assert_eq!(status.installed, Some(true));
        true
    })
    .await;
}

async fn while_memory_response_is_blocked(
    port: u16,
    trust: &RpcTrust,
    read: MemoryInfoRequest,
    work: impl Future<Output = ()>,
) {
    let socket = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let (mut sender, mut connection) = h2::client::Builder::new()
        .initial_window_size(1)
        .handshake::<_, bytes::Bytes>(socket)
        .await
        .unwrap();
    let mut ping = connection.ping_pong().unwrap();
    let exchange = async {
        let mut metadata = tonic::metadata::MetadataMap::new();
        trust.apply_client_authorization(&mut metadata).unwrap();
        let mut request = hyper::http::Request::post(format!(
            "http://127.0.0.1:{port}{}",
            RpcMethod::GetMemoryInfo.contract().path
        ))
        .body(())
        .unwrap();
        *request.headers_mut() = metadata.into_headers();
        request.headers_mut().insert(
            "content-type",
            hyper::http::HeaderValue::from_static("application/grpc"),
        );
        request
            .headers_mut()
            .insert("te", hyper::http::HeaderValue::from_static("trailers"));
        std::future::poll_fn(|cx| sender.poll_ready(cx))
            .await
            .unwrap();
        let (response, mut send) = sender.send_request(request, false).unwrap();
        let message = read.to_proto();
        let mut frame = vec![0];
        frame.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut frame).unwrap();
        send.send_data(frame.into(), true).unwrap();
        let mut receive = response.await.unwrap().into_body();
        assert_eq!(receive.data().await.unwrap().unwrap().len(), 1);
        tokio::select! {
            next = receive.data() => panic!("response advanced without window credit {next:?}"),
            () = work => {}
        }
        send.send_reset(h2::Reason::CANCEL);
        drop(receive);
        // Wait for the peer to process the reset before checking the next abort receipt.
        ping.ping(h2::Ping::opaque()).await.unwrap();
        drop(sender);
    };
    tokio::select! {
        result = connection => panic!("HTTP/2 exited before the controlled cancellation {result:?}"),
        () = exchange => {}
    }
}

fn reserve(
    manager: &novarocks_memory::LocalMemoryManager,
    id: ExternalRef,
    bytes: u64,
) -> novarocks_memory::MemoryGrowth {
    let query = manager.open_query(id, None).unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Stage(1),
        )
        .unwrap();
    let mut growth = context.growth();
    growth.set_bytes(bytes).unwrap();
    growth
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "Serialize real Worker hosts and listeners through shutdown."
)]
async fn real_control_enforces_the_smaller_encoded_budget_and_returns_the_entire_ledger() {
    let _live_host = LIVE_HOST_TEST.lock().unwrap();
    let entries = (1..=96)
        .map(|i| (QueryId::new(i64::MIN + i, i64::MAX - i), 64_i64 << 20))
        .collect::<Vec<_>>();
    // Worker process UUIDs have a fixed wire width. Measure the full encoding
    // before binding each listener, then check it against the live process.
    let request = |process, size| MemoryInfoRequest::new(process, NonZeroUsize::new(size).unwrap());
    let encoded = |process| {
        request(process, 1 << 20)
            .respond(6 << 30, 6 << 30, 0, entries.iter().copied())
            .unwrap()
    };
    let length = encoded(novarocks_cluster_types::testkit::worker_process_id()).encoded_len();
    assert!(length > 2048);

    for local_limit in [length - 1, length, length + 1] {
        let manager = Arc::new(
            novarocks_memory::LocalMemoryManager::for_worker(6 << 30, 0, 64 << 20).unwrap(),
        );
        let (host, _) = prepare_memory_worker(|config| {
            config.rpc_ingress.control_response_max_bytes = local_limit;
            config.local_memory = manager.clone();
            config.process_memory.memory_pool = Some(manager.clone());
        });
        let control_port = host.connectable_control_rpc_endpoint().port();
        let process = host.process_descriptor().process_id();
        let trust = test_backend_rpc_trust();
        trust
            .bind_process_identity(RpcProcessIdentity::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ))
            .unwrap();
        let mut control = WorkerServiceClient::with_interceptor(
            connect_live_channel(control_port).await,
            trust.client_interceptor(),
        );
        let small = request(process, 2048);
        let initial = control
            .get_memory_info(small.to_proto())
            .await
            .unwrap()
            .into_inner();
        assert!(small.decode(initial).unwrap().balances.is_empty());
        let held = entries
            .iter()
            .map(|(id, bytes)| {
                reserve(
                    &manager,
                    ExternalRef::new(id.high() as u64, id.low() as u64),
                    *bytes as u64,
                )
            })
            .collect::<Vec<_>>();
        assert!(manager.pool().unwrap().is_full());
        let full = encoded(process);
        assert_eq!(full.encoded_len(), length);
        for caller_limit in [2048, 2048, length - 1, length, length + 1] {
            let read = request(process, caller_limit);
            let result = control.get_memory_info(read.to_proto()).await;
            let allowed = caller_limit.min(local_limit);
            if allowed < length {
                let error = result.unwrap_err();
                assert_eq!(error.code(), tonic::Code::ResourceExhausted);
                assert!(
                    error
                        .message()
                        .contains(&format!("requires {length} bytes, allowed {allowed} bytes")),
                    "{error}"
                );
            } else {
                let response = result.unwrap().into_inner();
                assert_eq!(response, full);
                let report = read.decode(response).unwrap();
                assert_eq!(report.process_id, process);
                assert_eq!(report.capacity_bytes, 6 << 30);
                assert_eq!(report.accounted_bytes, 6 << 30);
                assert_eq!(report.residual_bytes, 0);
                assert_eq!(report.balances, entries.iter().copied().collect());
            }
        }
        drop(held);
        drop(control);
        host.shutdown().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "Serialize real Worker hosts and listeners through shutdown."
)]
async fn real_control_reads_allow_abort_receipts_and_installed_root_progress() {
    let _live_host = LIVE_HOST_TEST.lock().unwrap();
    let layout =
        novarocks_memory::protection::WorkerMemoryLayout::new(10 << 30, Some(0), Some(10 << 30))
            .unwrap();
    let manager =
        Arc::new(novarocks_memory::LocalMemoryManager::from_worker_layout(layout).unwrap());
    let pressure = crate::worker_metrics::WorkerPressureObservation::new(layout);
    let (host, metrics_port) = prepare_memory_worker(|config| {
        config.catalog_deployment = Some(super::super::BackendCatalogDeployment::Static(vec![]));
        config.local_memory = manager.clone();
        config.process_memory.memory_pool = Some(manager.clone());
        config.process_memory.pressure = Some(pressure.clone());
    });
    let port = host.connectable_rpc_endpoint().port();
    let control_port = host.connectable_control_rpc_endpoint().port();
    let process = host.process_descriptor().process_id();
    let test = async {
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let trust = test_backend_rpc_trust();
        trust
            .bind_process_identity(RpcProcessIdentity::Coordinator(coordinator))
            .unwrap();
        let control_channel = InterceptedService::new(
            connect_live_channel(control_port).await,
            trust.client_interceptor(),
        );
        let mut control = WorkerServiceClient::new(control_channel.clone());
        let mut mutations = Peer::new(control_channel);
        let data_channel =
            InterceptedService::new(connect_live_channel(port).await, trust.client_interceptor());
        let mut data = WorkerServiceClient::new(data_channel.clone());
        assert!(
            control
                .heartbeat(HeartbeatRequest {})
                .await
                .unwrap()
                .into_inner()
                .descriptor
                .is_some()
        );
        let small = MemoryInfoRequest::new(process, NonZeroUsize::new(2048).unwrap());
        assert_eq!(
            data.get_memory_info(small.to_proto())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
        let wrong = MemoryInfoRequest::new(
            novarocks_cluster_types::testkit::worker_process_id(),
            NonZeroUsize::new(2048).unwrap(),
        );
        assert_eq!(
            control
                .get_memory_info(wrong.to_proto())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let ask = node_status::request(process);
        let reading = control.get_node_status(ask.clone()).await.unwrap();
        assert_eq!(
            node_status::decode(process, reading.into_inner()).unwrap(),
            crate::worker_test_support::test_node_reader()()
        );
        let other = novarocks_cluster_types::testkit::worker_process_id();
        for (client, ask, refusal) in [
            (&mut data, ask, tonic::Code::Unimplemented),
            (
                &mut control,
                node_status::request(other),
                tonic::Code::FailedPrecondition,
            ),
        ] {
            let refused = client.get_node_status(ask).await.unwrap_err();
            assert_eq!(refused.code(), refusal);
        }
        let worker = test_backend_rpc_trust();
        worker
            .bind_process_identity(RpcProcessIdentity::Worker(process))
            .unwrap();
        let mut denied = WorkerServiceClient::with_interceptor(
            connect_live_channel(control_port).await,
            worker.client_interceptor(),
        );
        // Incoming head admission closes an authenticated connection whose
        // process cannot originate the requested Control traffic class.
        let refused = denied.get_memory_info(small.to_proto()).await.unwrap_err();
        assert!(
            matches!(
                refused.code(),
                tonic::Code::Unknown | tonic::Code::Unavailable
            ),
            "{refused}"
        );
        drop(denied);

        // These are the same held bytes throughout all four projections.
        let held = reserve(&manager, ExternalRef::new(11, 13), 19 << 29);
        let pool = manager.pool().unwrap();
        for capacity in [10_u64 << 30, 19 << 29, 17 << 29, 0] {
            pool.publish_capacity_bytes(capacity);
            let local = manager.pool_snapshot().unwrap();
            let worker = manager.worker_snapshot().unwrap();
            assert_eq!(local.capacity_bytes, capacity);
            assert_eq!(local.accounted_bytes, 19 << 29);
            assert_eq!(pool.is_full(), capacity <= (19 << 29));
            assert_eq!(worker.capacity_bytes, local.capacity_bytes);
            assert_eq!(worker.accounted_bytes, local.accounted_bytes);
            let response = control
                .get_memory_info(small.to_proto())
                .await
                .unwrap()
                .into_inner();
            let report = small.decode(response).unwrap();
            assert_eq!(report.capacity_bytes, worker.capacity_bytes);
            assert_eq!(report.accounted_bytes, worker.accounted_bytes);
            assert_eq!(report.residual_bytes, worker.residual_bytes);
            assert_eq!(report.balances[&QueryId::new(11, 13)], 19 << 29);
            let metrics = http_get(metrics_port, "/metrics").unwrap();
            assert!(metrics.contains(&format!(
                "novarocks_memory_pool_capacity_bytes {capacity}\n"
            )));
            assert!(metrics.contains("novarocks_memory_pool_accounted_bytes 10200547328\n"));
            assert!(
                metrics.contains("novarocks_memory_layout_bytes{component=\"pool\"} 10737418240\n")
            );
        }
        drop(held);
        let empty = control
            .get_memory_info(small.to_proto())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(empty.capacity_bytes, Some(0));
        assert!(empty.balances.is_empty());
        pool.publish_capacity_bytes(layout.pool_capacity_bytes());

        let execution =
            QueryExecutionId::new(QueryId::new(31, 37), AttemptId::new(1).unwrap()).unwrap();
        let node_execution =
            encode_node_execution_ref(NodeExecutionRef::new(execution, coordinator, process));
        let mut data = Peer::new(data_channel);
        establish(&mut data, &node_execution).await;
        // Keep the original Root running while control receipts for another execution flow.
        let aborted = encode_node_execution_ref(NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(31, 38), AttemptId::new(1).unwrap()).unwrap(),
            coordinator,
            process,
        ));
        use protocol::TaskOperationOutcome::{Accepted, NodeExecutionTerminalReceipt};
        let task = TaskIdentity::new(
            execution,
            StageId::new(7).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        );
        let contexts = (1..=256)
            .map(|i| manager.open_query(ExternalRef::new(93, i), None).unwrap())
            .collect::<Vec<_>>();
        let large = MemoryInfoRequest::new(process, NonZeroUsize::new(1 << 20).unwrap());
        let full = control
            .get_memory_info(large.to_proto())
            .await
            .unwrap()
            .into_inner();
        let bytes = full.encoded_len();
        // Publishing diagnostics changes the local count even when delivery
        // loses the race. The entire core response stays byte-for-byte stable.
        let sample = novarocks_memory::pressure::PressureSample {
            allocator: novarocks_memory::observe::AllocatorSample {
                sampled_at: std::time::SystemTime::now(),
                stats: Ok(novarocks_memory::observe::JemallocStats {
                    epoch: 3,
                    allocated_bytes: Ok(0),
                    active_bytes: Ok(0),
                    resident_bytes: Ok(layout.process_bound_bytes()),
                }),
            },
            accounted_bytes: Some(0),
            residual_bytes: Some(0),
            outstanding_growth_bytes: Some(0),
        };
        let now = std::time::Instant::now();
        let decision = novarocks_memory::pressure::decide(
            layout,
            layout.pool_capacity_bytes(),
            layout.pool_capacity_bytes(),
            None,
            now,
            sample.clone(),
            novarocks_memory::pressure::PurgeOutcome::Succeeded(sample),
        );
        pressure.publish(
            decision,
            process,
            Some(novarocks_worker::ProcessMemoryProtection {
                candidates: vec![],
                selected: None,
                outcome: novarocks_worker::ProcessMemoryOutcome::Submitted,
                submission: Some(novarocks_worker::ProcessMemorySubmission {
                    at: now,
                    transferred: false,
                    discarded: true,
                    error: false,
                }),
            }),
        );
        assert!(
            http_get(metrics_port, "/metrics")
                .unwrap()
                .contains("novarocks_memory_process_protection_submissions_total 1\n")
        );
        let repeated = control
            .get_memory_info(large.to_proto())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(repeated.encoded_len(), bytes);
        assert_eq!(repeated.encode_to_vec(), full.encode_to_vec());
        let report = large.decode(full).unwrap();
        assert_eq!(
            report.capacity_bytes,
            manager.worker_snapshot().unwrap().capacity_bytes
        );
        assert!(report.balances.contains_key(&QueryId::new(93, 256)));
        assert!(bytes > 2048);
        for _ in 0..2 {
            let error = control.get_memory_info(small.to_proto()).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::ResourceExhausted);
            assert!(error.message().contains("allowed 2048 bytes"));
        }
        abort(&mut mutations, &aborted, Accepted).await;
        while_memory_response_is_blocked(control_port, &trust, large, async {
            tokio::join!(
                abort(&mut mutations, &aborted, NodeExecutionTerminalReceipt),
                run_root(&mut data, &node_execution, task)
            );
        })
        .await;
        abort(&mut mutations, &aborted, NodeExecutionTerminalReceipt).await;
        let mut expired = tonic::Request::new(large.to_proto());
        expired
            .metadata_mut()
            .insert("grpc-timeout", "0m".parse().unwrap());
        let error = control.get_memory_info(expired).await.unwrap_err();
        assert!(
            matches!(
                error.code(),
                tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
            ),
            "{error}"
        );
        abort(&mut mutations, &aborted, NodeExecutionTerminalReceipt).await;
        drop(contexts);
        let recovered = small
            .decode(
                control
                    .get_memory_info(small.to_proto())
                    .await
                    .unwrap()
                    .into_inner(),
            )
            .unwrap();
        assert!(!recovered.balances.contains_key(&QueryId::new(93, 256)));
    };
    let result = std::panic::AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(20), test))
        .catch_unwind()
        .await;
    let exit = host.shutdown();
    match result {
        Ok(completed) => completed.expect("bounded control and task progress"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
    exit.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "Serialize real Worker hosts and listeners through shutdown."
)]
async fn an_announced_shutdown_keeps_process_memory_protection() {
    use novarocks_worker::ProcessMemoryOutcome;
    use protocol::TaskOperationOutcome::{Accepted, Idempotent};

    const HELD: u64 = 16 << 20;
    let _live_host = LIVE_HOST_TEST.lock().unwrap();
    let layout =
        novarocks_memory::protection::WorkerMemoryLayout::new(10 << 30, Some(0), Some(10 << 30))
            .unwrap();
    let manager =
        Arc::new(novarocks_memory::LocalMemoryManager::from_worker_layout(layout).unwrap());
    let (host, http_port) = prepare_memory_worker(|config| {
        config.catalog_deployment = Some(super::super::BackendCatalogDeployment::Static(vec![]));
        config.local_memory = manager.clone();
        config.process_memory.memory_pool = Some(manager.clone());
        super::allow_management_writes(config);
    });
    let process = host.process_descriptor().process_id();
    let worker = host.worker_node.task_control();
    let test = async {
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let trust = test_backend_rpc_trust();
        trust
            .bind_process_identity(RpcProcessIdentity::Coordinator(coordinator))
            .unwrap();
        let mut data = Peer::new(InterceptedService::new(
            connect_live_channel(host.connectable_rpc_endpoint().port()).await,
            trust.client_interceptor(),
        ));
        let query = QueryId::new(41, 43);
        let execution = QueryExecutionId::new(query, AttemptId::new(1).unwrap()).unwrap();
        let node_execution =
            encode_node_execution_ref(NodeExecutionRef::new(execution, coordinator, process));
        establish(&mut data, &node_execution).await;
        // The accepted Task waits in the preparation queue, so it stays live.
        worker.pause_preparation(true);
        let task = TaskIdentity::new(
            execution,
            StageId::new(7).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        );
        let create = root_task(&node_execution, task);
        await_root_status(&mut data, &create, task, Accepted, |status| {
            assert!(is_live(status), "{status:?}");
            true
        })
        .await;

        let announced = super::announce_shutdown(http_port).unwrap();
        assert!(announced.starts_with("HTTP/1.1 200"), "{announced}");

        let mut growth = reserve(&manager, ExternalRef::new(41, 43), HELD);
        let held = growth.run(|| vec![0_u8; HELD as usize]).unwrap();
        let limit = layout.process_bound_bytes();
        let protection =
            worker.protect_process_memory(process, &manager, limit, limit + HELD, || true);
        assert_eq!(protection.outcome, ProcessMemoryOutcome::Submitted);
        assert_eq!(protection.selected.expect("selected Task").task, task);
        await_root_status(&mut data, &create, task, Idempotent, |status| {
            // Failing is published first, while the Task still leaves.
            if is_live(status) || status.state() == protocol::TaskState::Failing {
                return false;
            }
            assert_eq!(status.state(), protocol::TaskState::Failed, "{status:?}");
            true
        })
        .await;
        drop((held, growth));
        worker.pause_preparation(false);
    };
    let result = std::panic::AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(20), test))
        .catch_unwind()
        .await;
    let exit = host.shutdown();
    match result {
        Ok(completed) => completed.expect("bounded protection of a live Task"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
    exit.unwrap();
}
