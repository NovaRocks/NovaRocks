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

use super::{
    ClusterConfig, ClusterRole, CoordinationBudgets, DEFAULT_MEM_LIMIT_SPEC, MaxWait,
    RpcIngressRuntimeConfig, RuntimeConfig, validate_query_control_config,
    validate_result_retained_config, validate_root_producer_config, validate_task_execution_config,
};

#[test]
fn worker_memory_defaults_use_the_existing_process_bound() {
    let runtime = RuntimeConfig::default();
    let bound = runtime.effective_process_mem_limit_bytes().unwrap();
    let layout = runtime.effective_worker_memory_layout().unwrap();
    let thirty_percent = (u128::from(bound) * 30 / 100) as u64;

    assert_eq!(layout.process_bound_bytes(), bound);
    assert_eq!(layout.headroom_bytes(), thirty_percent);
    assert_eq!(
        layout.query_memory_limit_per_node_bytes().get(),
        thirty_percent
    );
    assert_eq!(layout.pool_capacity_bytes(), bound - thirty_percent);
}

#[test]
fn exchange_flow_defaults_resolve_to_the_execution_limits() {
    let runtime = RuntimeConfig::default();
    let resolved = runtime.exchange_flow_limits().expect("valid defaults");
    let fallback = super::ExchangeFlowLimits::default();
    assert_eq!(
        resolved.receive_window_bytes(),
        fallback.receive_window_bytes()
    );
    assert_eq!(resolved.transport_timeout(), fallback.transport_timeout());
    let envelope = novarocks_rpc_codec::exchange_unit_codec::max_delivery_non_payload_bytes();
    assert_eq!(
        resolved.max_unit_payload_bytes(),
        novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES - envelope
    );
    assert_ne!(
        resolved.max_unit_payload_bytes(),
        fallback.max_unit_payload_bytes()
    );
    assert_eq!(resolved.receive_window_bytes(), 33_554_432);
    assert_eq!(runtime.exchange_send_buffer_bytes, 33_554_432);
    assert_eq!(
        resolved.transport_timeout(),
        std::time::Duration::from_secs(30)
    );
}

#[test]
fn exchange_unit_bound_refuses_a_request_limit_that_cannot_hold_the_envelope() {
    let mut runtime = RuntimeConfig::default();
    runtime.native_ingress.ordinary_request_max_bytes = 128;
    runtime.native_ingress.ordinary_response_max_bytes = 128;
    runtime.native_ingress.control_request_max_bytes = 128;
    runtime.native_ingress.control_response_max_bytes = 128;
    runtime.native_ingress.validate().unwrap();
    runtime.exchange_flow_limits().unwrap();
    let envelope = novarocks_rpc_codec::exchange_unit_codec::max_delivery_non_payload_bytes();
    runtime.native_ingress.exchange.content_length = envelope + 1;
    assert_eq!(
        runtime
            .exchange_flow_limits()
            .unwrap()
            .max_unit_payload_bytes(),
        1
    );
    assert_eq!(
        runtime.native_ingress.exchange.target_bytes().get() as usize,
        envelope + 1
    );
    runtime.native_ingress.exchange.content_length = usize::MAX;
    assert!(runtime.native_ingress.validate().is_err());
    runtime.native_ingress.exchange.content_length = envelope;
    let error = runtime
        .exchange_flow_limits()
        .expect_err("the envelope must fit inside the request limit")
        .to_string();
    assert!(
        error.contains("exchange.http-client.max-response-content-length"),
        "{error}"
    );
}

#[test]
fn root_producer_defaults_are_explicit_and_independent_of_other_pools() {
    for runtime in [
        RuntimeConfig::default(),
        RuntimeConfig {
            pipeline_exec_thread_pool_thread_num: 96,
            data_runtime_worker_threads: 32,
            ..RuntimeConfig::default()
        },
    ] {
        assert_eq!(runtime.root_result_producer_threads, 1);
        assert_eq!(runtime.root_result_producer_positions, 648);
        assert_eq!(runtime.root_result_producer_stack_bytes, 1_048_576);
        validate_root_producer_config(&runtime).expect("finite root defaults are valid");
    }
}

#[test]
fn root_producer_settings_reject_invalid_layouts_and_small_stacks() {
    for (threads, positions, stack_bytes) in [
        (0, 648, 1_048_576),
        (usize::MAX, 648, 1_048_576),
        (1, 0, 1_048_576),
        (1, usize::MAX, 1_048_576),
        (1, 648, 0),
        (1, 648, 1_048_575),
        (1, 648, usize::MAX),
    ] {
        let runtime = RuntimeConfig {
            root_result_producer_threads: threads,
            root_result_producer_positions: positions,
            root_result_producer_stack_bytes: stack_bytes,
            ..Default::default()
        };
        let error = validate_root_producer_config(&runtime)
            .expect_err("invalid root pool settings must fail before composition");
        assert!(
            error.to_string().contains("root result producer"),
            "{threads}/{positions}/{stack_bytes}: {error}"
        );
    }
}

#[test]
fn root_producer_settings_accept_representable_layouts() {
    for (threads, positions, stack_bytes) in [
        (1, 1, 1_048_576),
        (65, 648, 1_048_576),
        (1, 4097, 1_048_576),
        (1, 648, 8_388_609),
    ] {
        let runtime = RuntimeConfig {
            root_result_producer_threads: threads,
            root_result_producer_positions: positions,
            root_result_producer_stack_bytes: stack_bytes,
            ..Default::default()
        };
        validate_root_producer_config(&runtime).expect("representable local layout");
    }
}

#[test]
fn query_control_config_defaults_are_fixed() {
    let runtime = RuntimeConfig::default();

    assert_eq!(
        runtime.connector_split_initial_dynamic_filter_wait_cap_ms,
        1_000
    );

    assert_eq!(runtime.catalog_prune_interval_ms, 30_000);
    assert_eq!(runtime.catalog_prune_rpc_timeout_ms, 5_000);
    assert_eq!(runtime.catalog_prune_max_inflight, 16);
    assert_eq!(runtime.catalog_materialization_attempt_timeout_ms, 10_000);
    assert_eq!(
        runtime.catalog_materialization_retry_initial_backoff_ms,
        100
    );
    assert_eq!(runtime.catalog_materialization_retry_max_backoff_ms, 5_000);
    assert_eq!(runtime.catalog_materialization_max_inflight, 64);
    assert_eq!(runtime.catalog_bind_max_failed, 64);
    assert_eq!(runtime.catalog_bind_failed_retention_ms, 60_000);
    assert_eq!(runtime.catalog_bind_transient_retry_cooldown_ms, 1_000);
    assert_eq!(runtime.catalog_bind_connector_max_concurrent, 4);
    assert_eq!(runtime.query_control_pre_start_timeout_ms, 30_000);
    assert_eq!(runtime.query_control_task_update_rpc_timeout_ms, 5_000);
    assert_eq!(
        runtime.query_control_task_update_retry_error_duration_ms,
        30_000
    );
    assert_eq!(
        runtime.query_control_task_update_retry_initial_backoff_ms,
        100
    );
    assert_eq!(
        runtime.query_control_task_update_retry_max_backoff_ms,
        1_000
    );
}

#[test]
#[expect(
    clippy::type_complexity,
    reason = "The table-driven validation fixture keeps each field mutator explicit."
)]
fn query_control_config_rejects_zero_values() {
    let cases: [(&str, fn(&mut RuntimeConfig)); 8] = [
        ("catalog_prune_interval_ms", |runtime| {
            runtime.catalog_prune_interval_ms = 0;
        }),
        ("catalog_prune_rpc_timeout_ms", |runtime| {
            runtime.catalog_prune_rpc_timeout_ms = 0;
        }),
        ("catalog_prune_max_inflight", |runtime| {
            runtime.catalog_prune_max_inflight = 0;
        }),
        ("query_control_pre_start_timeout_ms", |runtime| {
            runtime.query_control_pre_start_timeout_ms = 0;
        }),
        ("query_control_task_update_rpc_timeout_ms", |runtime| {
            runtime.query_control_task_update_rpc_timeout_ms = 0;
        }),
        (
            "query_control_task_update_retry_error_duration_ms",
            |runtime| {
                runtime.query_control_task_update_retry_error_duration_ms = 0;
            },
        ),
        (
            "query_control_task_update_retry_initial_backoff_ms",
            |runtime| {
                runtime.query_control_task_update_retry_initial_backoff_ms = 0;
            },
        ),
        (
            "query_control_task_update_retry_max_backoff_ms",
            |runtime| {
                runtime.query_control_task_update_retry_max_backoff_ms = 0;
            },
        ),
    ];

    for (field, mutate) in cases {
        let mut runtime = RuntimeConfig::default();
        mutate(&mut runtime);
        let error = validate_query_control_config(&runtime)
            .expect_err("zero query-control values must be rejected");
        assert!(
            error.to_string().contains(field),
            "error must identify {field}: {error}"
        );
    }
}

#[test]
fn task_execution_config_uses_operation_waits_and_independent_role_timeouts() {
    let runtime = RuntimeConfig::default();
    assert_eq!(runtime.remote_task_max_error_duration_ms, 60_000);
    assert_eq!(runtime.task_client_timeout_ms, 120_000);
    assert_eq!(runtime.task_info_max_age_ms, 300_000);
    assert_eq!(
        runtime.task_dispatch_control_permits,
        CoordinationBudgets::DEFAULT.control_permits
    );
    assert_eq!(
        runtime.task_operation_create_wait_cap_ms,
        MaxWait::DEFAULT_CREATE.as_millis() as u64
    );
    assert_eq!(
        runtime.task_operation_update_wait_cap_ms,
        MaxWait::DEFAULT_UPDATE.as_millis() as u64
    );
    assert!(runtime.task_status_subscription_error_budget > 0);
    validate_task_execution_config(&runtime).expect("the frozen defaults are valid");
    validate_result_retained_config(&runtime)
        .expect("the default result retained-byte hierarchy is valid");
}

#[test]
fn result_retained_config_rejects_zero_and_inverted_limits() {
    let defaults = RuntimeConfig::default();
    assert_eq!(defaults.result_retained_bytes_per_root, 16 * 1024 * 1024);
    assert_eq!(
        defaults.result_retained_bytes_per_process,
        4 * 1024 * 1024 * 1024
    );
    let mut runtime = RuntimeConfig {
        result_retained_bytes_per_root: 0,
        ..Default::default()
    };
    let error = validate_result_retained_config(&runtime)
        .expect_err("a zero per-root retained-byte cap must fail");
    assert!(format!("{error:#}").contains("per-root"));

    runtime = RuntimeConfig {
        result_retained_bytes_per_process: 0,
        ..Default::default()
    };
    let error = validate_result_retained_config(&runtime)
        .expect_err("a zero per-process retained-byte cap must fail");
    assert!(format!("{error:#}").contains("per-process"));

    runtime = RuntimeConfig {
        result_retained_bytes_per_root: 33,
        result_retained_bytes_per_process: 32,
        ..Default::default()
    };
    let error = validate_result_retained_config(&runtime)
        .expect_err("a per-root cap above the process cap must fail");
    assert!(format!("{error:#}").contains("must not exceed"));

    runtime = RuntimeConfig {
        result_retained_bytes_per_root: 256 * 1024 * 1024,
        ..Default::default()
    };
    validate_result_retained_config(&runtime)
        .expect("retained inputs and outputs are not one wire payload");
}

#[test]
#[expect(
    clippy::type_complexity,
    reason = "The table-driven validation fixture keeps each field mutator explicit."
)]
fn task_execution_config_rejects_zero_values() {
    let cases: [(&str, fn(&mut RuntimeConfig)); 8] = [
        ("task.info.max-age", |r| r.task_info_max_age_ms = 0),
        ("task.client.timeout", |r| r.task_client_timeout_ms = 0),
        ("query.remote-task.max-error-duration", |r| {
            r.remote_task_max_error_duration_ms = 0
        }),
        ("task_dispatch_control_permits", |runtime| {
            runtime.task_dispatch_control_permits = 0;
        }),
        ("task_preparation_max_workers", |runtime| {
            runtime.task_preparation_max_workers = 0;
        }),
        ("task_status_subscription_error_budget", |runtime| {
            runtime.task_status_subscription_error_budget = 0;
        }),
        ("task_operation_create_wait_cap_ms", |runtime| {
            runtime.task_operation_create_wait_cap_ms = 0;
        }),
        ("task_operation_update_wait_cap_ms", |runtime| {
            runtime.task_operation_update_wait_cap_ms = 0;
        }),
    ];

    for (field, mutate) in cases {
        let mut runtime = RuntimeConfig::default();
        mutate(&mut runtime);
        let error = validate_task_execution_config(&runtime)
            .expect_err("zero task-protocol values must be rejected");
        assert!(
            error.to_string().contains(field),
            "error must identify {field}: {error}"
        );
    }
}

#[test]
fn task_execution_config_rejects_inverted_bounds() {
    let mut runtime = RuntimeConfig::default();
    for age in [
        runtime.task_client_timeout_ms,
        runtime.task_client_timeout_ms - 1,
    ] {
        runtime.task_info_max_age_ms = age;
        assert!(
            validate_task_execution_config(&runtime)
                .unwrap_err()
                .to_string()
                .contains("task.info.max-age")
        );
    }
    let runtime = RuntimeConfig {
        task_operation_create_wait_cap_ms: MaxWait::MAX_REPRESENTABLE.as_millis() as u64 + 1,
        ..RuntimeConfig::default()
    };
    assert!(validate_task_execution_config(&runtime).is_err());
}

#[test]
fn catalog_materialization_config_rejects_invalid_bounds() {
    let runtime = RuntimeConfig {
        catalog_materialization_retry_initial_backoff_ms: 5_001,
        ..RuntimeConfig::default()
    };
    assert!(validate_query_control_config(&runtime).is_err());

    let runtime = RuntimeConfig {
        catalog_bind_connector_max_concurrent: 0,
        ..RuntimeConfig::default()
    };
    assert!(validate_query_control_config(&runtime).is_err());
}

#[test]
fn query_control_config_rejects_invalid_task_update_retry_relationships() {
    let runtime = RuntimeConfig {
        query_control_task_update_retry_initial_backoff_ms: 1_001,
        ..RuntimeConfig::default()
    };
    let error =
        validate_query_control_config(&runtime).expect_err("initial backoff above max must fail");
    assert!(
        error
            .to_string()
            .contains("query_control_task_update_retry_initial_backoff_ms")
    );

    let runtime = RuntimeConfig {
        query_control_task_update_rpc_timeout_ms: 30_001,
        ..RuntimeConfig::default()
    };
    let error = validate_query_control_config(&runtime)
        .expect_err("rpc timeout above retry duration must fail");
    assert!(
        error
            .to_string()
            .contains("query_control_task_update_rpc_timeout_ms")
    );

    let runtime = RuntimeConfig {
        query_control_task_update_retry_max_backoff_ms: 30_001,
        ..RuntimeConfig::default()
    };
    let error = validate_query_control_config(&runtime)
        .expect_err("max backoff above retry duration must fail");
    assert!(
        error
            .to_string()
            .contains("query_control_task_update_retry_max_backoff_ms")
    );
}

#[test]
fn scan_io_configuration_rejects_zero_capacity_and_coalesce_size() {
    let mut runtime = RuntimeConfig {
        scan_io_max_blocking_threads: 0,
        ..RuntimeConfig::default()
    };
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.scan_io_max_blocking_threads = 16;
    runtime.scan_range_process_window = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.scan_range_process_window = 16;
    runtime.scan_range_source_window = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.scan_range_source_window = 17;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.scan_range_source_window = 4;
    runtime.scan_range_queue_capacity = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.scan_range_queue_capacity = 128;
    runtime.prefetch_input_bytes_per_stream = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.prefetch_input_bytes_per_stream = 64 * 1024 * 1024;
    runtime.prefetch_max_candidates = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.prefetch_max_candidates = 4;
    runtime.prefetch_pause_release_ms = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.prefetch_pause_release_ms = 500;
    runtime.prefetch_rearm_ms = 150;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.prefetch_rearm_ms = 500;
    runtime.io_coalesce_read_max_buffer_size = 0;
    assert!(super::validate_scan_io_config(&runtime).is_err());
    runtime.io_coalesce_read_max_buffer_size = 1;
    super::validate_scan_io_config(&runtime).expect("valid scan I/O configuration");
}

#[test]
fn rpc_ingress_capacity_defaults_match_the_adapter() {
    let defaults = RpcIngressRuntimeConfig::default();
    assert_eq!(
        defaults.to_adapter_config(),
        novarocks_worker_rpc::rpc_server::RpcIngressConfig::default()
    );
    defaults.validate().expect("default RPC ingress capacity");
}

#[test]
fn rpc_ingress_capacity_rejects_invalid_relations_and_overflow() {
    let cfg = RpcIngressRuntimeConfig {
        worker_threads: 0,
        ..RpcIngressRuntimeConfig::default()
    };
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("worker_threads")
    );

    let cfg = RpcIngressRuntimeConfig {
        max_blocking_threads: usize::MAX,
        ..RpcIngressRuntimeConfig::default()
    };
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("semaphore capacity")
    );
    let cfg = RpcIngressRuntimeConfig {
        control_response_max_bytes: usize::MAX,
        ordinary_response_max_bytes: usize::MAX,
        ..RpcIngressRuntimeConfig::default()
    };
    assert!(
        cfg.validate()
            .unwrap_err()
            .to_string()
            .contains("4-byte length prefix")
    );
}

#[test]
fn rpc_ingress_accepts_message_lengths_above_the_old_ceiling() {
    let config = RpcIngressRuntimeConfig {
        ordinary_request_max_bytes: 64 * 1024 * 1024 + 1,
        ordinary_response_max_bytes: 128 * 1024 * 1024,
        ..RpcIngressRuntimeConfig::default()
    };
    assert!(config.validate().is_ok());
    assert_eq!(
        config.to_adapter_config().ordinary_request_max_bytes,
        64 * 1024 * 1024 + 1
    );
    let unrepresentable = RpcIngressRuntimeConfig {
        ordinary_request_max_bytes: u32::MAX as usize + 1,
        ..config
    };
    assert!(unrepresentable.validate().is_err());
}

#[test]
fn test_actual_data_runtime_threads_behavior() {
    let mut runtime = RuntimeConfig {
        data_runtime_worker_threads: 0,
        ..Default::default()
    };
    let expected = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    assert_eq!(runtime.actual_data_runtime_threads(), expected);
    runtime.data_runtime_worker_threads = 3;
    assert_eq!(runtime.actual_data_runtime_threads(), 3);
}

#[test]
fn test_runtime_mem_limit_defaults_to_starrocks_spec() {
    let runtime = RuntimeConfig::default();
    assert_eq!(runtime.mem_limit, DEFAULT_MEM_LIMIT_SPEC);
    assert_eq!(runtime.be_mem_limit_bytes, 0);
}

#[test]
fn test_runtime_be_mem_limit_bytes_override_wins() {
    let runtime = RuntimeConfig {
        mem_limit: "10%".into(),
        be_mem_limit_bytes: 34_359_738_368,
        ..Default::default()
    };
    assert_eq!(
        runtime
            .effective_be_mem_limit_bytes_for_visible_memory(128 * 1024 * 1024 * 1024)
            .expect("resolve mem limit"),
        32 * 1024 * 1024 * 1024
    );
}

#[test]
fn test_runtime_mem_limit_derives_starrocks_soft_limit_from_percentage() {
    let runtime = RuntimeConfig {
        mem_limit: "90%".into(),
        ..Default::default()
    };
    assert_eq!(
        runtime
            .effective_be_mem_limit_bytes_for_visible_memory(1000)
            .expect("resolve mem limit"),
        810
    );
}

#[test]
fn test_runtime_mem_limit_derives_starrocks_soft_limit_from_units_and_clamps() {
    let runtime = RuntimeConfig {
        mem_limit: "200G".into(),
        ..Default::default()
    };
    assert_eq!(
        runtime
            .effective_be_mem_limit_bytes_for_visible_memory(100 * 1024 * 1024 * 1024)
            .expect("resolve mem limit"),
        100 * 1024 * 1024 * 1024
    );
}

#[test]
fn test_runtime_mem_limit_rejects_zero_effective_limit() {
    let runtime = RuntimeConfig {
        mem_limit: "0".into(),
        ..Default::default()
    };
    assert!(
        runtime
            .effective_be_mem_limit_bytes_for_visible_memory(100 * 1024 * 1024 * 1024)
            .is_err()
    );
}

#[test]
fn test_cluster_heartbeat_settings_are_coordinator_only_and_nonzero() {
    for cluster in [
        ClusterConfig {
            role: ClusterRole::Worker,
            heartbeat_interval_ms: Some(1000),
            ..ClusterConfig::default()
        },
        ClusterConfig {
            heartbeat_interval_ms: Some(0),
            ..ClusterConfig::default()
        },
        ClusterConfig {
            heartbeat_timeout_retries: Some(0),
            ..ClusterConfig::default()
        },
    ] {
        assert!(cluster.validate().is_err());
    }
    assert!(
        ClusterConfig {
            role: ClusterRole::Worker,
            ..ClusterConfig::default()
        }
        .validate()
        .is_ok()
    );
}

#[test]
fn execution_services_defaults_are_sane() {
    let cfg = RuntimeConfig::default();
    assert_eq!(cfg.execution_services.sink_io_max_blocking_threads, 16);
    assert_eq!(cfg.execution_services.async_sink_queue_capacity, 8);
    // 0 means "derive from cores"; resolved value must be >= 1.
    assert!(cfg.execution_services.actual_sink_io_worker_threads() >= 1);
    assert!(cfg.execution_services.actual_sink_io_worker_threads() <= 4);
}
