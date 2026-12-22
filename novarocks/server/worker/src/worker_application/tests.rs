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

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use super::{
    BackendExecutionRuntimeInput, CompiledStaticPlan, NodeExecutionRef, UnroutedNodeExecutionHost,
    UnroutedTaskExecutionHost, WorkerApplicationError, WorkerApplicationErrorKind,
    WorkerApplicationHost, WorkerServerConfig, combine_primary_and_shutdown,
    compose_worker_application_services,
};
use novarocks_cluster_types::AdvertiseEndpoint;
use novarocks_cluster_types::NodeVersion;
use novarocks_execution::runtime::execution_runtime::ExecutionRuntimeConfig;
use novarocks_proto::novarocks as protocol;
use novarocks_proto::novarocks::{HeartbeatRequest, HeartbeatResponse};
use novarocks_rpc_transport::generated::worker_service_client::WorkerServiceClient;
use novarocks_worker::{CatalogManagerConfig, WorkerResultRetainedLimits};
use novarocks_worker_execution::runtime_filter_envelope::WorkerRuntimeFilterEnvelopeIngress;
use novarocks_worker_rpc::worker_test_support::test_backend_rpc_trust;
use novarocks_worker_rpc::{WorkerDataRuntime, WorkerRpcTransport};

static LIVE_HOST_TEST: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

fn unused_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener
        .local_addr()
        .expect("read ephemeral address")
        .port();
    drop(listener);
    port
}

fn execution_runtime_config() -> ExecutionRuntimeConfig {
    ExecutionRuntimeConfig {
        driver_threads: 1,
        driver_time_slice:
            novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
        exchange_send_buffer_bytes: 1,
        partitioning_buffer_bytes:
            novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
        operator_buffer_chunks: 1,
        local_exchange_buffer_mem_limit_per_driver: 1,
        local_exchange_max_buffered_rows: -1,
        runtime_filter_scan_wait_time_ms_override: None,
        runtime_filter_wait_timeout_ms_override: None,
        sink_io_worker_threads: 1,
        sink_io_max_blocking_threads: 1,
    }
}

fn test_data_runtime() -> WorkerDataRuntime {
    novarocks_worker_rpc::worker_test_support::test_worker_data_runtime()
}

/// The production timer, without another protocol request or a sweep,
/// expires the original early abort record and returns its directory entry.
#[test]
fn the_production_timer_expires_the_original_early_abort() {
    use novarocks_execution_types::{AbortCause, AbortNodeExecution, OperationOutcome};
    use novarocks_execution_types::{QueryExecutionId, QueryId};
    use novarocks_worker::{WorkerAbortDelivery, WorkerControlReplyBody};
    use novarocks_worker_execution::worker_task_execution::node_test_support::{
        RpcNodeFixture, await_original, factory_from_host,
    };

    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let node = RpcNodeFixture::start_observed(
        backend,
        factory_from_host(Arc::new(UnroutedNodeExecutionHost)),
        Arc::new(UnroutedTaskExecutionHost),
        Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::default()),
        1,
        None,
        novarocks_worker_rpc::worker_node_projection::observation_projection(),
    );
    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(
            QueryId::new(5, 6),
            novarocks_execution_types::AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("nonzero query"),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );
    let request = AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        AbortCause::QueryFailed,
    );
    let WorkerAbortDelivery::Directory(delivery) =
        await_original(node.control.abort(request, node.deadline()))
            .expect("original abort delivery")
    else {
        panic!("no host exists")
    };
    assert!(
        matches!(delivery.body(),WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Accepted && ack.termination_cause==Some(AbortCause::QueryFailed))
    );
    drop(delivery);
    let initial_deadline = std::time::Instant::now() + Duration::from_secs(5);
    let initial = loop {
        if let Some(sample) = node.control.try_protocol_retention_snapshot() {
            break sample;
        }
        assert!(
            std::time::Instant::now() < initial_deadline,
            "early abort snapshot remained unavailable"
        );
        std::thread::yield_now();
    };
    assert_eq!(initial.control.directory_records, 1);

    node.advance_clock(Duration::from_secs(600));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if node
            .control
            .try_protocol_retention_snapshot()
            .is_some_and(|sample| sample.control.directory_records == 0)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "production timer did not expire the original early abort"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn http_get(port: u16, path: &str) -> std::io::Result<String> {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Trino-User: observer\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

fn worker_config(grpc_port: u16, advertise_port: u16) -> WorkerServerConfig {
    worker_config_with_ports(grpc_port, advertise_port, unused_port(), unused_port())
}

fn worker_config_with_ports(
    grpc_port: u16,
    advertise_port: u16,
    control_grpc_port: u16,
    http_port: u16,
) -> WorkerServerConfig {
    WorkerServerConfig {
        coordination: novarocks_coordination_runtime::CoordinationExecutor::for_test(
            test_data_runtime().handle().clone(),
        ),
        wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
        task_client_timeout: std::time::Duration::from_secs(30),
        task_info_max_age: std::time::Duration::from_secs(60),
        build_identity: "fixture-backend-build".to_owned(),
        started_at: std::time::Instant::now(),
        #[cfg(novarocks_dev_controls)]
        test_session: None,
        local_memory: novarocks_worker_execution::execution_test_support::test_local_memory(),
        bind_host: "127.0.0.1".to_string(),
        grpc_port,
        control_grpc_port,
        primary_http: novarocks_node_management::management_http::test_http(http_port),
        metrics_access: novarocks_http_access::HttpAccess::primary(
            novarocks_http_access::HttpRole::Worker,
            novarocks_http_access::ForwardedPolicy::Reject,
        ),
        installation_id: novarocks_cluster_types::InstallationNodeId::try_new("backend_test")
            .unwrap(),
        environment: "test".into(),
        rpc_ingress: novarocks_worker_rpc::rpc_server::RpcIngressConfig::default(),
        advertise_endpoint: AdvertiseEndpoint {
            host: "127.0.0.1".to_string(),
            port: advertise_port,
        },
        advertise_control_endpoint: AdvertiseEndpoint {
            host: "127.0.0.1".to_string(),
            port: control_grpc_port,
        },
        rpc_trust: novarocks_worker_rpc::worker_test_support::test_backend_rpc_trust(),
        node_version: NodeVersion::try_new("novarocks-test").unwrap(),
        function_set: novarocks_execution_testkit::execution_function_set(),
        rpc_transport: WorkerRpcTransport::Plaintext,
        announce: super::WorkerAnnounceConfig::prepare(&[]).expect("no announcement destinations"),
        result_retained_limits: WorkerResultRetainedLimits::try_new(
            16 * 1024 * 1024,
            novarocks_worker::root_result_channel::ROOT_PROCESS_BYTES as usize,
        )
        .expect("valid test result retained-byte limits"),
        termination_timeout:
            novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        root_producer_limits: super::RootProducerLimits::try_new(1, 64, 1024 * 1024)
            .expect("finite root producer limits"),

        preparation_limits: novarocks_worker::TaskPreparationLimits::default(),
        execution_runtime_config: execution_runtime_config(),
        exchange_flow_limits: super::ExchangeFlowLimits::default(),
        scan_preparation_config: novarocks_worker::ScanPreparationConfig::try_new(
            64 * 1024 * 1024,
            4,
            Duration::from_millis(500),
            Duration::from_millis(500),
            Duration::from_millis(100),
        )
        .expect("valid scan preparation configuration"),
        scan_stream_runtime:
            novarocks_worker_execution::execution_test_support::test_scan_stream_runtime(),
        catalog_manager_config: CatalogManagerConfig::default(),
        catalog_deployment: None,
        execution_role_binding_factories: Vec::new(),
        static_plan_interpreter: super::test_compiled_static_plan(),
        process_memory: crate::worker_test_support::test_process_memory(),
    }
}

async fn connect_live_channel(grpc_port: u16) -> tonic::transport::Channel {
    tonic::transport::Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .expect("construct backend test endpoint")
        .connect()
        .await
        .expect("connect backend gRPC")
}

/// Every cross-backend runtime-filter envelope arrives through the ingress
/// this composes, and a participant is reachable only through the owner
/// that installed it.
///
/// The task protocol installs its participant with
/// `NodeExecutionCreationHeader` and creates no `InitQuery` manifest, so the
/// fragment query lifecycle holds nothing for such an attempt. With only
/// that owner wired, every producer contribution and every materialized
/// artifact is refused at the peer as query-unavailable. Nothing fails --
/// a runtime filter is a conservative pre-filter -- so each consumer
/// simply waits out its whole wait cap and then scans unfiltered.
#[test]
fn the_composed_runtime_filter_ingress_reaches_a_task_protocol_participant() {
    use novarocks_execution_types::CredentialUpdate;
    use novarocks_execution_types::task_execution::domain::{
        CodecOwnedContent, CredentialDomainId, CredentialEpoch,
    };
    use novarocks_proto::filter;
    use novarocks_rpc_codec::FieldPath;
    use novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment;
    use novarocks_rpc_codec::domain::{WireContent, WireCredential};
    use novarocks_worker::SharedFactsRequest;
    use novarocks_worker::runtime_filter::domain::BackendEnvelopeKind;
    use novarocks_worker::{
        NodeExecutionHostFactory, NodeExecutionMaterializationControl, NodeExecutionWorkTestOwner,
    };
    use novarocks_worker_execution::runtime_filter_ingress::rpc_runtime_filter_envelope_ingress;
    use novarocks_worker_execution::runtime_filter_test_support::{
        delivery_envelope_for_test, participant_execution_id,
    };

    let exchange_flow_limits = super::ExchangeFlowLimits::try_new(
        4 * 1024,
        Duration::from_millis(71),
        std::num::NonZeroUsize::new(
            novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
        )
        .expect("unit bound"),
    )
    .expect("explicit exchange configuration is valid");
    let local_memory = novarocks_worker_execution::execution_test_support::test_local_memory();
    let services = compose_worker_application_services(
        test_data_runtime(),
        novarocks_cluster_types::testkit::worker_process_id(),
        BackendExecutionRuntimeInput::new(
            execution_runtime_config(),
            novarocks_execution_testkit::execution_function_set(),
            Arc::clone(&local_memory),
        )
        .with_exchange_flow_limits(exchange_flow_limits),
        WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, 32 * 1024 * 1024)
            .expect("valid test result retained-byte limits"),
        novarocks_worker::result_buffer::ResultRetainedBudget::new(
            std::num::NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
        ),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        novarocks_execution_types::OperationWaitCaps::DEFAULT,
        Duration::from_secs(30),
        Duration::from_secs(60),
        super::RootProducerLimits::try_new(1, 64, 1024 * 1024)
            .expect("finite root producer limits"),
        novarocks_worker::TaskPreparationLimits::default(),
        novarocks_worker::ScanStreamHost::new(
            novarocks_worker::ScanPreparationConfig::try_new(
                64 * 1024 * 1024,
                4,
                Duration::from_millis(500),
                Duration::from_millis(500),
                Duration::from_millis(100),
            )
            .expect("valid scan preparation configuration"),
            novarocks_worker_execution::execution_test_support::test_scan_stream_runtime(),
            local_memory.create_service_observation(),
        ),
        CatalogManagerConfig::default(),
        Some(super::BackendCatalogDeployment::Static(Vec::new())),
        &[],
        super::test_compiled_static_plan(),
        novarocks_worker_rpc::rpc_server::RpcIngressConfig::default(),
        #[cfg(novarocks_dev_controls)]
        None,
    )
    .expect("compose backend application services");
    assert_eq!(
        services.execution_runtime.exchange_flow_limits(),
        exchange_flow_limits
    );

    // The exact attempt the fixture envelope is addressed to, established
    // the way the task protocol establishes one.
    let envelope = delivery_envelope_for_test(BackendEnvelopeKind::CompletedWithoutArtifact);
    let node_execution = NodeExecutionRef::new(
        participant_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let catalogs: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        novarocks_rpc_codec::domain::MANAGED_CATALOG_DOMAIN_TAG,
        NodeExecutionCatalogAssignment::Static(Vec::new()).into_proto(),
    ));
    let filter: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        b"contribution",
        protocol::RuntimeFilterContribution {
            participant_id: 1,
            lifecycle: Some(filter::RuntimeFilterQueryLifecycleOptions {
                delivery_expire_ms: 1,
                query_expire_ms: 1,
                transport_retry_interval_ms: 1,
                transport_max_attempts: 1,
                transport_deadline_ms: 1,
                transport_max_pending_entries: 1,
                transport_max_pending_bytes: 1,
            }),
            install: Some(filter::RuntimeFilterParticipantInstall::default()),
        },
    ));
    let options: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        b"query-options",
        protocol::QueryOptions::default(),
    ));
    let credential = CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        Arc::new(
            WireCredential::decode(&[], FieldPath::root("credential"))
                .expect("an empty rotation is legal"),
        ),
    );
    let work_owner = NodeExecutionWorkTestOwner::new_for(node_execution);
    let instance = services
        .node_execution_host
        .clone()
        .create_instance(node_execution, work_owner.instance())
        .expect("the original NodeExecution grants its instance Work");
    struct Active;
    impl NodeExecutionMaterializationControl for Active {
        fn is_stopped(&self) -> bool {
            false
        }
    }
    let established = instance.materialize(
        SharedFactsRequest::new(
            node_execution,
            &catalogs,
            &filter,
            &options,
            &credential,
            &novarocks_worker_execution::connector_scan_test_support::test_support::operation_identity(),
        ),
        &Active,
    );

    let authority: Arc<dyn novarocks_worker_execution::runtime_filter_ingress::WorkerRuntimeFilterParticipantAuthority> =
        services.node_execution_host.clone();
    let ingress = rpc_runtime_filter_envelope_ingress(authority);
    let reason = established.map(|()| {
        ingress
            .accept(envelope)
            .rejection_reason()
            .map(str::to_string)
    });
    let _released = instance.release();
    drop(ingress);
    drop(instance);
    test_data_runtime().handle().block_on(work_owner.finish());
    let reason = reason
        .expect("establishing a node execution with a participant is legal")
        .expect("a channel-less participant refuses this delivery itself");
    // Reaching the participant is the whole claim: it refuses the delivery
    // on its own route authority, which no composition refusal can say.
    assert!(
        reason.contains("[artifact-delivery]"),
        "the envelope must be decided by the participant the node execution \
         installed, not refused for having no owner: {reason}"
    );
}

#[test]
fn insufficient_joint_root_process_capacity_refuses_before_listener_binds() {
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let data_port = unused_port();
    let mut config = worker_config(data_port, data_port);
    let control_port = config.control_grpc_port;
    let metrics_port = config.primary_http.http_port.unwrap();
    let required = novarocks_worker::root_result_channel::ROOT_PROCESS_BYTES as usize;
    config.result_retained_limits =
        WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, required - 1).unwrap();
    let error = WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap_err();
    assert_eq!(error.kind(), WorkerApplicationErrorKind::Configuration);
    assert!(
        error
            .to_string()
            .contains("cannot cover the frozen bounded root profile")
    );
    let _data = TcpListener::bind(("127.0.0.1", data_port)).unwrap();
    let _control = TcpListener::bind(("127.0.0.1", control_port)).unwrap();
    let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
}

#[test]
fn unallocatable_root_producer_pool_refuses_before_listener_binds() {
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let reservations: [TcpListener; 3] =
        std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let [data_port, control_port, metrics_port] = reservations
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    drop(reservations);
    let mut config = worker_config(data_port, data_port);
    config.control_grpc_port = control_port;
    config.advertise_control_endpoint.port = control_port;
    config.primary_http.http_port = Some(metrics_port);
    // The Rust layouts fit. The slot backing is still larger than the
    // usable address space of the supported worker platforms.
    config.root_producer_limits =
        super::RootProducerLimits::try_new(1, usize::MAX / 1024, 1024 * 1024).unwrap();
    let error = WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap_err();
    assert_eq!(error.kind(), WorkerApplicationErrorKind::Configuration);
    assert!(
        error
            .to_string()
            .contains("root producer slot allocation failed")
    );
    let _data = TcpListener::bind(("127.0.0.1", data_port)).unwrap();
    let _control = TcpListener::bind(("127.0.0.1", control_port)).unwrap();
    let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
}

#[test]
fn rpc_port_validation_precedes_rpc_budget_and_all_listener_binds() {
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let reservations: [TcpListener; 3] =
        std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let [data_port, control_port, metrics_port] = reservations
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    drop(reservations);

    for (configured_data_port, configured_control_port) in
        [(0, control_port), (data_port, 0), (data_port, data_port)]
    {
        let mut config = worker_config(data_port, data_port);
        config.advertise_control_endpoint.port = control_port;
        config.grpc_port = configured_data_port;
        config.control_grpc_port = configured_control_port;
        config.primary_http.http_port = Some(metrics_port);
        // An insufficient retained budget exposes validation moved behind
        // the bounded root capacity check.
        let required = config.result_retained_limits.per_process().get();
        config.result_retained_limits =
            WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, required - 1).unwrap();
        let error = WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap_err();
        assert_eq!(error.kind(), WorkerApplicationErrorKind::Configuration);
        assert!(
            error
                .to_string()
                .contains("Data and Control ports must be distinct and nonzero"),
            "data={configured_data_port}, control={configured_control_port}: {error}"
        );
        let _data = TcpListener::bind(("127.0.0.1", data_port)).unwrap();
        let _control = TcpListener::bind(("127.0.0.1", control_port)).unwrap();
        let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
    }
}

#[test]
fn rpc_bind_failure_joins_previously_started_listeners() {
    // Private host fixture binds normal listeners with a test compiled plan.
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    for (occupy_control, diagnostic) in [
        (true, "start backend control gRPC server"),
        (false, "start backend gRPC server"),
    ] {
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let occupied_port = occupied.local_addr().unwrap().port();
        let free_port = unused_port();
        let (data_port, control_port) = if occupy_control {
            (free_port, occupied_port)
        } else {
            (occupied_port, free_port)
        };
        let mut config = worker_config(data_port, data_port);
        let metrics_port = config.primary_http.http_port.unwrap();
        config.control_grpc_port = control_port;
        config.advertise_control_endpoint.port = control_port;
        let error = WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap_err();
        assert_eq!(error.kind(), WorkerApplicationErrorKind::Start);
        assert!(error.to_string().contains(diagnostic), "{error}");
        let _other = TcpListener::bind(("127.0.0.1", free_port)).unwrap();
        let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
        assert_eq!(occupied.local_addr().unwrap().port(), occupied_port);
        drop(occupied);
        let _released = TcpListener::bind(("127.0.0.1", occupied_port)).unwrap();
    }
}

#[test]
fn control_readiness_failure_joins_both_rpc_and_management_listeners() {
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let data_port = unused_port();
    let mut config = worker_config(data_port, data_port);
    let control_port = config.control_grpc_port;
    let metrics_port = config.primary_http.http_port.unwrap();
    config.advertise_control_endpoint.host = "127.0.0.2".to_string();
    let error = WorkerApplicationHost::prepare_with_readiness_timeout(
        config,
        test_data_runtime(),
        None,
        Duration::from_millis(25),
    )
    .unwrap_err();
    assert_eq!(error.kind(), WorkerApplicationErrorKind::Readiness);
    let _data = TcpListener::bind(("127.0.0.1", data_port)).unwrap();
    let _control = TcpListener::bind(("127.0.0.1", control_port)).unwrap();
    let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
}

#[test]
fn readiness_failure_stops_and_joins_started_listener() {
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let grpc_port = unused_port();
    let mut config = worker_config(grpc_port, grpc_port);
    let control_port = config.control_grpc_port;
    let metrics_port = config.primary_http.http_port.unwrap();
    config.advertise_endpoint.host = "127.0.0.2".to_string();
    let error = WorkerApplicationHost::prepare_with_readiness_timeout(
        config,
        test_data_runtime(),
        None,
        std::time::Duration::from_millis(25),
    )
    .expect_err("unreachable advertised endpoint must fail readiness");

    assert_eq!(error.kind(), WorkerApplicationErrorKind::Readiness);
    TcpListener::bind(("127.0.0.1", grpc_port))
        .expect("readiness cleanup must release the started listener");
    let _control = TcpListener::bind(("127.0.0.1", control_port)).unwrap();
    let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
}

#[test]
fn readiness_failure_to_publish_preserves_the_starting_fact_during_drain() {
    use novarocks_execution_types::OperationOutcome;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_worker::{WorkerControlReplyBody, WorkerRequestError};
    use novarocks_worker_execution::worker_task_execution::node_test_support::await_original;
    use std::time::Instant;

    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    for startup_wins in [false, true] {
        let grpc_port = unused_port();
        let mut config = worker_config(grpc_port, grpc_port);
        config.started_at = Instant::now() - Duration::from_secs(1);
        config.installation_id =
            novarocks_cluster_types::InstallationNodeId::try_new("be-deployment-id").unwrap();
        config.environment = "warehouse_a".into();
        config.catalog_deployment = Some(super::BackendCatalogDeployment::Static(vec![]));
        let expected_node_version = config.node_version.clone();
        let metrics_port = config.primary_http.http_port.unwrap();
        let (request, stop) = novarocks_node_management::role_stop::role_stop_channel();
        let host = WorkerApplicationHost::prepare(config, test_data_runtime(), Some(stop.clone()))
            .expect("all local components installed");
        let worker = host.worker_node.task_control();
        let node_execution = NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(5, 6), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            host.process_descriptor().process_id(),
        );
        let establish = || {
            let header = memory_info::creation_header(
                &novarocks_rpc_codec::identity::encode_node_execution_ref(node_execution),
            );
            let request = novarocks_rpc_codec::operation::decode_creation_header(
                &header,
                novarocks_rpc_codec::FieldPath::root("creation_header"),
                Instant::now(),
            )
            .unwrap()
            .as_neutral()
            .unwrap();
            await_original(
                worker.establish(request, worker.now().saturating_add(Duration::from_secs(2))),
            )
        };
        let info = || {
            let response = http_get(metrics_port, "/v1/info").expect("read backend info");
            assert!(response.starts_with("HTTP/1.1 200"));
            serde_json::from_str::<serde_json::Value>(response.split_once("\r\n\r\n").unwrap().1)
                .expect("backend info JSON")
        };
        let initial = info();
        assert_eq!(initial.as_object().unwrap().len(), 7);
        assert_eq!(initial["nodeId"], "be-deployment-id");
        assert_eq!(
            initial["nodeVersion"]["version"],
            expected_node_version.as_str()
        );
        assert_eq!(initial["environment"], "warehouse_a");
        assert_eq!(initial["coordinator"], false);
        assert_eq!(initial["starting"], true);
        assert_eq!(initial["state"], "ACTIVE");
        let uptime = initial["uptime"].as_str().unwrap();
        assert!(uptime.strip_suffix("ms").unwrap().parse::<u128>().unwrap() >= 1000);
        assert!(matches!(
            establish(),
            Err(WorkerRequestError::StartupIncomplete)
        ));

        if startup_wins {
            assert_eq!(stop.before_stop(|| host.publish_ready()), Some(true));
            assert_eq!(info()["starting"], false);
            let delivery = establish().expect("the Worker opens only after local publication");
            assert!(matches!(
                            delivery.body(),
            WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Accepted
                        ));
        }
        request.request();
        assert_eq!(stop.before_stop(|| host.publish_ready()), None);
        let decided_at = stop.requested_at().expect("accepted first stop");
        host.begin_drain(decided_at)
            .expect("close original Work admission");
        host.begin_drain(decided_at).expect("repeat original stop");
        let stopping = info();
        assert_eq!(stopping["starting"], !startup_wins);
        assert_eq!(stopping["state"], "SHUTTING_DOWN");
        assert!(
            establish().is_err(),
            "fresh Work cannot pass the draining Worker"
        );
        host.shutdown().expect("join all backend owners");
        TcpListener::bind(("127.0.0.1", metrics_port)).expect("management listener joined");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "The mutex serializes loopback backend tests that bind listeners and must remain held for the full test."
)]
async fn application_authenticates_complete_rpc_route_set_before_domain_or_fallback() {
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let grpc_port = unused_port();
    let metrics_port = unused_port();
    let mut config = worker_config(grpc_port, grpc_port);
    config.primary_http.http_port = Some(metrics_port);
    config.coordination = novarocks_coordination_runtime::CoordinationExecutor::for_test(
        tokio::runtime::Handle::current(),
    );
    assert_eq!(config.coordination.worker_threads(), 2);
    config.rpc_ingress.control_worker_threads = 3;
    let workers = super::node_workers(config.rpc_ingress, config.preparation_limits).unwrap();
    for count in [
        workers.node_execution_materialization,
        workers.node_execution_cleanup,
        workers.establish_cleanup,
        workers.lifecycle,
    ] {
        assert_eq!(count.get(), 3);
    }
    let host = WorkerApplicationHost::prepare(config, test_data_runtime(), None)
        .expect("backend host starts");

    assert_eq!(
        host.control_grpc_server
            .runtime_handle()
            .metrics()
            .num_workers(),
        3
    );
    let mut missing_auth = WorkerServiceClient::new(connect_live_channel(grpc_port).await);
    let error = missing_auth
        .heartbeat(HeartbeatRequest {})
        .await
        .expect_err("RPC without JWT must fail before domain validation");
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    assert_eq!(error.message(), "caller authentication failed");
    let mut wrong_data_domain = WorkerServiceClient::with_interceptor(
        connect_live_channel(grpc_port).await,
        test_backend_rpc_trust().client_interceptor(),
    );
    let error = wrong_data_domain
        .heartbeat(HeartbeatRequest::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unimplemented);
    let mut wrong_control_domain = WorkerServiceClient::with_interceptor(
        connect_live_channel(host.connectable_control_rpc_endpoint().port()).await,
        test_backend_rpc_trust().client_interceptor(),
    );
    let error = wrong_control_domain
        .apply_task_operations(protocol::ApplyTaskOperationsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unimplemented);
    let metrics = http_get(metrics_port, "/metrics").expect("read backend metrics");
    assert!(
        metrics
            .contains("novarocks_rpc_authentication_failures_total{reason=\"authentication\"} 1")
    );

    let coordinator_caller = test_backend_rpc_trust();
    coordinator_caller
        .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        ))
        .unwrap();
    let mut authenticated = WorkerServiceClient::with_interceptor(
        connect_live_channel(host.connectable_control_rpc_endpoint().port()).await,
        coordinator_caller.client_interceptor(),
    );
    let exact_heartbeat = HeartbeatRequest {};
    let before_ready = authenticated
        .heartbeat(exact_heartbeat)
        .await
        .expect_err("startup connections cannot attest a Running Worker");
    assert_eq!(before_ready.code(), tonic::Code::Unavailable);
    assert!(host.publish_ready(), "publish local startup");
    let heartbeat = authenticated
        .heartbeat(exact_heartbeat)
        .await
        .expect("authenticated heartbeat succeeds")
        .into_inner();
    assert_eq!(
        heartbeat
            .descriptor
            .as_ref()
            .unwrap()
            .process_id
            .as_ref()
            .unwrap()
            .value,
        host.process_descriptor().process_id().to_bytes()
    );
    assert_eq!(
        heartbeat.descriptor.as_ref().unwrap().node_id.as_deref(),
        Some("backend_test")
    );

    let channel = connect_live_channel(grpc_port).await;
    let service = tonic::service::interceptor::InterceptedService::new(
        channel,
        test_backend_rpc_trust().client_interceptor(),
    );
    let mut grpc = tonic::client::Grpc::new(service);
    grpc.ready()
        .await
        .expect("authenticated test client is ready");
    let result: Result<tonic::Response<HeartbeatResponse>, tonic::Status> = grpc
        .unary(
            tonic::Request::new(HeartbeatRequest {}),
            "/novarocks.WorkerService/Unknown"
                .parse()
                .expect("valid unknown RPC path"),
            tonic::codec::ProstCodec::default(),
        )
        .await;
    let error = result.expect_err("valid JWT must reach the RPC fallback");
    assert_eq!(error.code(), tonic::Code::Unimplemented);

    host.shutdown().expect("backend shutdown");
}

/// The probe is a family only the BE role registry holds, and one that
/// renders before any query runs: `..._tasks_created_total` is a counter,
/// so a freshly opened host already publishes it at zero. That makes an
/// empty result on the management port a real failure rather than an idle
/// process, and its presence on the RPC port a real leak.
#[test]
fn application_exposes_metrics_only_on_the_management_listener() {
    const BACKEND_OWNED_FAMILY: &str = "novarocks_task_execution_tasks_created_total";

    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let grpc_port = unused_port();
    let metrics_port = unused_port();
    let mut config = worker_config(grpc_port, grpc_port);
    config.primary_http.http_port = Some(metrics_port);
    let host = WorkerApplicationHost::prepare(config, test_data_runtime(), None)
        .expect("backend host starts");

    let mut marker = host.ready_marker().split_whitespace();
    assert_eq!(marker.next(), Some(novarocks_observation_markers::READY));
    let fields: std::collections::BTreeMap<_, _> =
        marker.map(|part| part.split_once('=').unwrap()).collect();
    let registered =
        novarocks_observation_markers::lookup(novarocks_observation_markers::READY).unwrap();
    assert!(fields.keys().all(|key| registered.keys.contains(key)));
    assert_eq!(fields.len(), 10);
    assert_eq!(fields["role"], "worker");
    assert_eq!(fields["pid"], std::process::id().to_string());
    assert_eq!(fields["node_id"], "backend_test");
    assert_eq!(fields["environment"], "test");
    assert_eq!(fields["advertise_host"], "127.0.0.1");
    assert_eq!(fields["http_port"], metrics_port.to_string());
    assert_eq!(fields["grpc_port"], grpc_port.to_string());
    assert_eq!(
        fields["control_grpc_port"],
        host.connectable_control_rpc_endpoint().port().to_string()
    );
    assert_eq!(
        fields["process_id"],
        host.process_descriptor().process_id().to_string()
    );
    assert_eq!(
        fields["control_endpoint"],
        host.process_descriptor()
            .control_endpoint()
            .rpc_endpoint()
            .to_string()
    );

    if let Ok(rpc_response) = http_get(grpc_port, "/metrics") {
        assert!(!rpc_response.contains(BACKEND_OWNED_FAMILY));
    }

    let management_response = http_get(metrics_port, "/metrics").expect("read management metrics");
    assert!(management_response.starts_with("HTTP/1.1 200"));
    assert!(management_response.contains(BACKEND_OWNED_FAMILY));
    assert!(management_response.contains("novarocks_process_allocator_info{allocator=\"test\"} 1"));
    assert!(management_response.contains("novarocks_process_counted_live_bytes{band=\"small\"} 0"));
    assert!(
        management_response.contains("novarocks_process_counted_live_bytes{band=\"tagged\"} 0")
    );
    assert!(
        management_response
            .contains("novarocks_task_preparation{dimension=\"used\",resource=\"positions\"} 0")
    );

    host.shutdown().expect("backend shutdown");
}

#[test]
fn supervision_error_remains_primary_when_shutdown_also_fails() {
    let error = combine_primary_and_shutdown(
        Err(WorkerApplicationError::new(
            WorkerApplicationErrorKind::Supervision,
            "gRPC server exited",
        )),
        Err(WorkerApplicationError::new(
            WorkerApplicationErrorKind::Shutdown,
            "gRPC join failed",
        )),
    )
    .expect_err("supervision failure must be returned");

    assert_eq!(error.kind(), WorkerApplicationErrorKind::Supervision);
    assert!(
        error
            .to_string()
            .contains("cleanup failed: Shutdown: gRPC join failed")
    );
}

/// Compiled-package composition: the host interpreter and the ingress
/// package gate come from one `CompiledStaticPlan`, so a create whose
/// package exceeds the receiver's own wire admission is refused at the
/// composed ingress before any owner classifies it.
#[test]
fn a_compiled_package_backend_gates_creates_with_its_receiver_admission() {
    use novarocks_connector_api::PureConnectorProgramCatalog;
    use novarocks_execution_types::task_execution::identity::TaskIdentity;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
    use novarocks_rpc_codec::identity::{
        encode_node_execution_ref, encode_task_identity, encode_task_operation_id,
    };
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use prost::Message;

    struct Unbounded;
    impl PureCompileControl for Unbounded {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    // Fixture inputs, not production sizing: the receiver's generous test
    // admission with a small package bound, and a sealed RAND-only subset.
    let mut limits = novarocks_plan_codec::physical_package_v2::testkit::decode_limits();
    limits.wire.max_input_bytes = 64;
    let metadata = novarocks_execution_testkit::execution_function_set();
    let functions = novarocks_execution_testkit::rand_subset();
    let connectors =
        PureConnectorProgramCatalog::<std::convert::Infallible>::try_new(&[], vec![], &Unbounded)
            .expect("empty connector catalog");
    let plan = CompiledStaticPlan::new(
        Arc::new(FragmentDecodeResourceModel::try_new(&Unbounded).expect("generated model")),
        limits,
        Arc::new(functions),
        Arc::new(connectors),
    );

    let local_memory = novarocks_worker_execution::execution_test_support::test_local_memory();
    let services = compose_worker_application_services(
        test_data_runtime(),
        novarocks_cluster_types::testkit::worker_process_id(),
        BackendExecutionRuntimeInput::new(
            execution_runtime_config(),
            metadata,
            Arc::clone(&local_memory),
        ),
        WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, 32 * 1024 * 1024)
            .expect("valid test result retained-byte limits"),
        novarocks_worker::result_buffer::ResultRetainedBudget::new(
            std::num::NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
        ),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        novarocks_execution_types::OperationWaitCaps::DEFAULT,
        Duration::from_secs(30),
        Duration::from_secs(60),
        super::RootProducerLimits::try_new(1, 64, 1024 * 1024)
            .expect("finite root producer limits"),
        novarocks_worker::TaskPreparationLimits::default(),
        novarocks_worker::ScanStreamHost::new(
            novarocks_worker::ScanPreparationConfig::try_new(
                64 * 1024 * 1024,
                4,
                Duration::from_millis(500),
                Duration::from_millis(500),
                Duration::from_millis(100),
            )
            .expect("valid scan preparation configuration"),
            novarocks_worker_execution::execution_test_support::test_scan_stream_runtime(),
            local_memory.create_service_observation(),
        ),
        CatalogManagerConfig::default(),
        None,
        &[],
        plan,
        novarocks_worker_rpc::rpc_server::RpcIngressConfig::default(),
        #[cfg(novarocks_dev_controls)]
        None,
    )
    .expect("compose compiled-package backend services");

    let execution = QueryExecutionId::new(
        QueryId::new(31, 37),
        AttemptId::new(1).expect("nonzero attempt"),
    )
    .expect("nonzero query");
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        services.worker_process_id,
    );
    let identity = TaskIdentity::new(
        execution,
        StageId::new(1).expect("nonzero stage"),
        TaskId::new(1).expect("nonzero task"),
        services.worker_process_id,
    );
    let metadata = protocol::CreationMetadata {
        node_execution: Some(encode_node_execution_ref(node_execution)),
        descriptor: Some(protocol::TaskDescriptor {
            identity: Some(encode_task_identity(identity)),
            task_key: Some(novarocks_proto::common::UniqueId { hi: 41, lo: 42 }),
            pipeline_dop: 1,
            split_plan_nodes: Vec::new(),
            topology: Some(protocol::TaskExchangeTopology::default()),
            catalog_handles: None,
        }),
        initial_domains: Vec::new(),
        assignment: Some(protocol::TaskAssignment::default()),
    };
    let carrier = protocol::FrozenFragment {
        package: vec![0; 65].into(),
    };
    // Exercise the composed decoder under an actual RPC ingress permit
    // and its original arrival deadline, as the production handler does.
    use tower::ServiceExt;
    let raw = protocol::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: novarocks_rpc_codec::TransportBudget::DEFAULT
            .message_limits()
            .ordinary_response_max_bytes as u64,
        operations: vec![protocol::TaskOperation {
            envelope: Some(protocol::TaskOperationEnvelope {
                operation_id: Some(encode_task_operation_id(
                    novarocks_execution_types::testkit::task_operation_id(),
                )),
                max_wait_millis: 5_000,
            }),
            operation: Some(protocol::task_operation::Operation::CreateTask(
                protocol::CreateTaskRequest {
                    frozen_fragment: carrier.encode_to_vec().into(),
                    creation_metadata: metadata.encode_to_vec().into(),
                },
            )),
        }],
    };
    let result = Arc::new(std::sync::Mutex::new(None));
    let observed = result.clone();
    let applier = services.task_execution_ingress.clone();
    let dispatch = tower::service_fn(move |request: axum::http::Request<axum::body::Body>| {
        let observed = observed.clone();
        let applier = applier.clone();
        let raw = raw.clone();
        async move {
            let ownership = request
                .extensions()
                .get::<Arc<novarocks_worker_rpc::rpc_ingress::RpcIngressOwnership>>()
                .expect("the original RPC gate supplied ownership")
                .clone();
            let timing = novarocks_worker_rpc::task_protocol::TaskIngressTiming::new(
                ownership.arrival(),
                ownership.deadline(),
            );
            let result = applier
                .apply_task_operations_at(raw, timing, ownership)
                .await;
            *observed.lock().unwrap() = Some(result);
            Ok::<_, std::convert::Infallible>(axum::http::Response::new(tonic::body::empty_body()))
        }
    });
    let ingress = novarocks_worker_rpc::rpc_ingress::RpcIngressService::new(
        dispatch,
        novarocks_worker_rpc::rpc_server::RpcIngressConfig::default(),
        "compiled-package-test",
        false,
        novarocks_rpc_codec::rpc::RpcEndpointDomain::WorkerData,
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the RPC gate uses its actual Tokio deadline");
    let response = runtime
        .block_on(
            ingress.oneshot(
                axum::http::Request::builder()
                    .uri(
                        novarocks_rpc_codec::rpc::RpcMethod::ApplyTaskOperations
                            .contract()
                            .path,
                    )
                    .body(axum::body::Body::empty())
                    .unwrap(),
            ),
        )
        .expect("the original ingress dispatch returns");
    drop(response);
    let error = result
        .lock()
        .unwrap()
        .take()
        .expect("the composed ingress was called")
        .expect_err("the composed ingress gates the package carrier");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error
            .message()
            .contains("create_task.frozen_fragment.package (out of range)"),
        "unexpected message: {}",
        error.message()
    );
    assert!(
        services
            .task_control
            .node_execution_for_task(identity)
            .is_none(),
        "a refused create leaves no task behind"
    );
    assert_eq!(
        services.task_control.metrics_snapshot().active_tasks,
        0,
        "the carrier refusal must not charge a creating or active Task"
    );
}

mod memory_info;

#[test]
fn worker_renews_during_drain_and_joins_announcements_before_listener_shutdown() {
    use std::time::Instant;
    let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let grpc_port = unused_port();
    let mut config = worker_config(grpc_port, grpc_port);
    config.announce =
        super::WorkerAnnounceConfig::prepare(&[format!("http://{address}/novarocks/v1/announce")
            .parse()
            .unwrap()])
        .unwrap();
    let host = WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap();
    let receive = || {
        let until = Instant::now() + Duration::from_secs(10);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(e) => panic!("worker did not announce: {e}"),
            }
        };
        // On macOS the accepted socket inherits the listener's nonblocking
        // mode. Wait for the request headers under the read timeout below.
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut input = Vec::new();
        let mut buf = [0; 1024];
        while !input.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            let len = stream.read(&mut buf).unwrap();
            assert!(len > 0);
            input.extend_from_slice(&buf[..len]);
        }
        assert!(input.starts_with(b"POST /novarocks/v1/announce "));
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .unwrap();
    };
    assert!(listener.accept().is_err());
    assert!(host.publish_ready());
    receive();
    host.begin_drain(Instant::now()).unwrap();
    receive();
    host.shutdown_before(Some(Instant::now() + Duration::from_secs(10)))
        .unwrap()
        .unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
