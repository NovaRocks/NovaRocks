use std::net::TcpListener;
use std::sync::Arc;

use super::{WorkerApplicationHost, WorkerServerConfig};
use novarocks_cluster_types::AdvertiseEndpoint;
use novarocks_execution::runtime::execution_runtime::ExecutionRuntimeConfig;
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use novarocks_worker_rpc::{WorkerDataRuntime, WorkerRpcTransport};

fn test_rpc_trust() -> Arc<RpcTrust> {
    Arc::new(RpcTrust::new(
        DeploymentId::parse("backend-test").expect("valid deployment"),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
            .expect("valid secret"),
        RpcCallerSubject::parse("be@127.0.0.1:9070").expect("valid subject"),
        RpcTransportMode::Disabled,
    ))
}

fn unused_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener
        .local_addr()
        .expect("read ephemeral address")
        .port();
    drop(listener);
    port
}

fn worker_config(
    grpc_port: u16,
    advertise_port: u16,
    runtime: &tokio::runtime::Runtime,
) -> WorkerServerConfig {
    let control_grpc_port = unused_port();
    WorkerServerConfig {
        coordination: novarocks_coordination_runtime::CoordinationExecutor::for_test(
            runtime.handle().clone(),
        ),
        wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
        task_client_timeout: std::time::Duration::from_secs(30),
        task_info_max_age: std::time::Duration::from_secs(60),
        exchange_flow_limits:
            novarocks_execution::runtime::execution_runtime::ExchangeFlowLimits::default(),
        build_identity: "fixture-backend-build".to_owned(),
        started_at: std::time::Instant::now(),
        #[cfg(novarocks_dev_controls)]
        test_session: None,
        local_memory: novarocks_worker_execution::execution_test_support::test_local_memory(),
        bind_host: "127.0.0.1".to_string(),
        grpc_port,
        control_grpc_port,
        primary_http: novarocks_node_management::management_http::test_http(unused_port()),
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
        rpc_trust: test_rpc_trust(),
        node_version: novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        function_set: novarocks_execution_testkit::execution_function_set(),
        rpc_transport: WorkerRpcTransport::Plaintext,
        announce: crate::worker_announce::WorkerAnnounceConfig::prepare(&[])
            .expect("no announcement destinations"),
        termination_timeout:
            novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        preparation_limits: novarocks_worker::TaskPreparationLimits::default(),
        execution_runtime_config: ExecutionRuntimeConfig {
            driver_threads: 1,
            task_concurrency: None,
            max_drivers_per_task: i32::MAX,
            driver_time_slice:
                novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
            exchange_send_buffer_bytes: 1,
            cpu_timers: Default::default(),
            partitioning_buffer_bytes:
                novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
            local_exchange_buffer_bytes: 1,
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            sink_io_worker_threads: 1,
            sink_io_max_blocking_threads: 1,
        },
        catalog_manager_config: novarocks_worker::CatalogManagerConfig::default(),
        catalog_deployment: None,
        scan_preparation_config: novarocks_worker_execution::ScanPreparationConfig::default(),
        scan_stream_runtime:
            novarocks_worker_execution::execution_test_support::test_scan_stream_runtime(),
        execution_role_binding_factories: Vec::new(),
        static_plan_interpreter: crate::worker_application::test_compiled_static_plan(),
        node_reader: crate::worker_test_support::test_node_reader(),
        process_memory: crate::worker_test_support::test_process_memory(),
    }
}

#[test]
fn host_accepts_an_empty_sealed_execution_role_binding_factory_set() {
    let grpc_port = unused_port();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(1)
        .build()
        .expect("build Backend application host runtime");
    let host = WorkerApplicationHost::prepare(
        worker_config(grpc_port, grpc_port, &runtime),
        WorkerDataRuntime::new(
            runtime.handle().clone(),
            test_rpc_trust(),
            WorkerRpcTransport::Plaintext,
            novarocks_rpc_codec::TransportMessageLimits::DEFAULT,
        ),
        None,
    )
    .expect("empty sealed catalog runtime set must start");
    host.shutdown()
        .expect("empty catalog runtime host shuts down");
}

#[cfg(novarocks_dev_controls)]
#[test]
fn a_scan_timer_exit_is_reported_while_the_worker_is_serving() {
    let grpc_port = unused_port();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(1)
        .build()
        .unwrap();
    let mut host = WorkerApplicationHost::prepare(
        worker_config(grpc_port, grpc_port, &runtime),
        WorkerDataRuntime::new(
            runtime.handle().clone(),
            test_rpc_trust(),
            WorkerRpcTransport::Plaintext,
            novarocks_rpc_codec::TransportMessageLimits::DEFAULT,
        ),
        None,
    )
    .unwrap();
    assert!(host.poll_failure().unwrap().is_none());
    host.scan_timer.interrupt_for_test();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let failure = loop {
        if let Some(error) = host.poll_failure().unwrap() {
            break error;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timer exit was not observed"
        );
        std::thread::yield_now();
    };
    assert_eq!(
        failure.kind(),
        super::WorkerApplicationErrorKind::Supervision
    );
    assert!(failure.to_string().contains("scan_preparation_timer"));
    host.shutdown().unwrap();
}
