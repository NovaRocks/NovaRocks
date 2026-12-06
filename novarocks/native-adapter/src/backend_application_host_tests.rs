use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use super::{BackendApplicationHost, BackendServerConfig};
use novarocks_execution::runtime::execution_runtime::ExecutionRuntimeConfig;
use novarocks_native_adapter::{BackendDataRuntime, BackendRpcTransport};
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use novarocks_types::AdvertiseEndpoint;
use novarocks_worker::WorkerResultRetainedLimits;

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

fn test_execution_function_set()
-> Arc<novarocks_execution::runtime::function_set::SealedExecutionFunctionSet> {
    let mut builder =
        novarocks_execution::runtime::function_set::ExecutionFunctionSetBuilder::new();
    novarocks_sql::compiler::contribute_builtin_functions(builder.catalog_builder_mut())
        .expect("builtin function metadata");
    Arc::new(builder.seal().expect("builtin execution function set"))
}

fn backend_config(grpc_port: u16, advertise_port: u16) -> BackendServerConfig {
    let control_grpc_port = unused_port();
    BackendServerConfig {
        exchange_flow_limits:
            novarocks_execution::runtime::execution_runtime::ExchangeFlowLimits::default(),
        build_identity: "fixture-backend-build".to_owned(),
        started_at: std::time::Instant::now(),
        #[cfg(novarocks_dev_controls)]
        test_session: None,
        memory_authority: novarocks_native_adapter::backend_test_support::test_memory_authority(),
        query_work_limit: None,
        node_query_limit: None,
        bind_host: "127.0.0.1".to_string(),
        grpc_port,
        control_grpc_port,
        metrics_http_port: unused_port(),
        metrics_bind_ip: std::net::Ipv4Addr::LOCALHOST.into(),
        metrics_access: novarocks_http_access::HttpAccess::primary(
            novarocks_http_access::HttpRole::Backend,
            novarocks_http_access::ForwardedPolicy::Reject,
            true,
        ),
        installation_id: "backend_test".into(),
        environment: "test".into(),
        rpc_ingress: crate::rpc_server::RpcIngressConfig::default(),
        advertise_endpoint: AdvertiseEndpoint {
            host: "127.0.0.1".to_string(),
            port: advertise_port,
        },
        advertise_control_endpoint: AdvertiseEndpoint {
            host: "127.0.0.1".to_string(),
            port: control_grpc_port,
        },
        native_trust: test_rpc_trust(),
        node_version: novarocks_execution_contract::membership::NodeVersion::try_new(
            "novarocks-test",
        )
        .unwrap(),
        function_set: test_execution_function_set(),
        rpc_transport: BackendRpcTransport::Plaintext,
        frontend_endpoint: novarocks_types::RpcEndpoint::from_host_port("127.0.0.1", unused_port())
            .expect("valid frontend endpoint"),
        announce_interval: Duration::from_secs(60),
        announce_initial_backoff: Duration::from_millis(100),
        announce_max_backoff: Duration::from_secs(2),
        result_retained_limits: WorkerResultRetainedLimits::try_new(
            16 * 1024 * 1024,
            novarocks_execution_contract::result_support::ResultSupportGeometry::V1
                .root_joint_retained_bytes_per_process as usize,
        )
        .expect("valid test result retained-byte limits"),
        root_producer_limits: crate::root_result_session::RootProducerLimits::try_new(
            1,
            64,
            1024 * 1024,
        )
        .expect("finite test root producer limits"),

        preparation_limits: novarocks_worker::TaskPreparationLimits::default(),
        execution_runtime_config: ExecutionRuntimeConfig {
            driver_threads: 1,
            driver_time_slice:
                novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
            exchange_io_max_inflight_bytes: 1,
            exchange_max_transmit_batched_bytes: 1,
            operator_buffer_chunks: 1,
            local_exchange_buffer_mem_limit_per_driver: 1,
            local_exchange_max_buffered_rows: -1,
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            sink_io_worker_threads: 1,
            sink_io_max_blocking_threads: 1,
        },
        catalog_manager_config: novarocks_worker::CatalogManagerConfig::default(),
        catalog_deployment: None,
        scan_preparation_config: novarocks_worker::ScanPreparationConfig::default(),
        scan_stream_runtime:
            novarocks_native_adapter::backend_test_support::test_scan_stream_runtime(),
        execution_role_binding_factories: Vec::new(),
        static_plan_interpreter: crate::backend_application::test_compiled_static_plan(),
        process_memory: novarocks_native_adapter::backend_test_support::test_process_memory(),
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
    let host = BackendApplicationHost::prepare(
        backend_config(grpc_port, grpc_port),
        BackendDataRuntime::new(
            runtime.handle().clone(),
            test_rpc_trust(),
            BackendRpcTransport::Plaintext,
            crate::TransportMessageLimits::DEFAULT,
        ),
        None,
    )
    .expect("empty sealed catalog runtime set must start");
    host.shutdown()
        .expect("empty catalog runtime host shuts down");
}
