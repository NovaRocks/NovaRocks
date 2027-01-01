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

use std::fmt::Display;
use std::num::NonZeroU32;
use std::str::FromStr;

use anyhow::{Context, Result};
use novarocks_config_declaration::{
    Component, DefaultPolicy, Policy, PropertyDeclaration, ProtectionOffer, ProtectionRequest,
    ProtectionVerdict, Recovery, UnavailableProtection, judge,
};
use novarocks_config_value::{
    HeapSize, parse_airlift_data_size, parse_boolean, parse_duration, parse_heap_size,
};
use novarocks_memory::protection::{
    self, ExecutionHost, ProtectionEnforcement, WorkerMemoryLayout,
};
use novarocks_trino_http::QueryTextLimit;

use super::{
    NovaRocksConfig, validate_application_configuration, validate_coordinator_shutdown_timeouts,
};
use crate::deployment_config::{
    CapacityBasis, DefaultSource, Diagnostic, DiagnosticKind, FilePurpose, ProtectionConstraint,
    ProtectionKey, ProtectionReport, ProtectionStatus, RoleDirectory, RoleValue, RuntimeState,
    declared, protection_request, public_declaration,
};
use novarocks_cluster_types::ClusterRole;

mod cluster_memory;
mod task;

pub(crate) fn invalid(
    input: &RoleDirectory,
    value: &RoleValue,
    reason: &'static str,
) -> Diagnostic {
    input.error(&value.source, DiagnosticKind::InvalidValue, Some(reason))
}

pub(crate) fn public_record(
    input: &mut RoleDirectory,
    key: &str,
    value: &RoleValue,
    effective: impl Display,
    description: &'static str,
) {
    let state = if value.is_sensitive() {
        RuntimeState::Redacted
    } else {
        RuntimeState::Effective(effective.to_string())
    };
    input.record_value(key, value, state, description);
}

/// A boolean that both roles accept and the coordinator plans with.
fn read_planner_switch(
    input: &mut RoleDirectory,
    key: &'static str,
) -> Result<(bool, Option<RoleValue>), Diagnostic> {
    let declaration = public_declaration(key);
    let configured = input.take_public(declaration)?;
    let enabled = match &configured {
        Some(value) => {
            let enabled = parse_boolean(value.as_str())
                .map_err(|_| invalid(input, value, "Expected true or false"))?;
            public_record(
                input,
                declaration.key,
                value,
                enabled,
                declaration.description,
            );
            enabled
        }
        None => {
            let default = match declaration.default {
                DefaultPolicy::Trino("true") => true,
                DefaultPolicy::Trino("false") => false,
                _ => unreachable!("planner switches declare a boolean Trino default"),
            };
            public_default(input, declaration.key, default, declaration.description);
            default
        }
    };
    Ok((enabled, configured))
}

pub(crate) fn public_default(
    input: &mut RoleDirectory,
    key: &str,
    default: impl Display,
    description: &'static str,
) {
    input.record_default(
        FilePurpose::Server,
        key,
        RuntimeState::Effective(default.to_string()),
        DefaultSource::Trino,
        description,
    );
}

pub(crate) fn scalar<T: FromStr>(
    input: &RoleDirectory,
    value: &RoleValue,
    reason: &'static str,
) -> Result<T, Diagnostic> {
    value
        .as_str()
        .parse()
        .map_err(|_| invalid(input, value, reason))
}

fn number<T>(
    input: &mut RoleDirectory,
    key: &str,
    default: Option<T>,
    unit: &'static str,
) -> Result<Option<T>, Diagnostic>
where
    T: FromStr + Display,
{
    applies(input, key, default, unit, |input, value| {
        scalar(input, value, "Invalid number for this setting")
    })
}

fn applies<T: Display>(
    input: &mut RoleDirectory,
    key: &str,
    default: Option<T>,
    description: &'static str,
    parse: impl FnOnce(&RoleDirectory, &RoleValue) -> Result<T, Diagnostic>,
) -> Result<Option<T>, Diagnostic> {
    if let Some(value) = input.take_sidecar(declared(FilePurpose::Sidecar, key))? {
        let parsed = parse(input, &value)?;
        public_record(input, key, &value, &parsed, description);
        return Ok(Some(parsed));
    }
    let applicable = crate::deployment_config::roles_include(
        declared(FilePurpose::Sidecar, key).roles,
        input.role(),
    );
    if applicable {
        input.record_default(
            FilePurpose::Sidecar,
            key,
            default
                .as_ref()
                .map_or(RuntimeState::Unavailable, |default| {
                    RuntimeState::Effective(default.to_string())
                }),
            if default.is_some() {
                DefaultSource::FixedByOwner
            } else {
                DefaultSource::DerivedByOwner
            },
            description,
        );
    }
    Ok(None)
}

pub(crate) fn public_bool(
    input: &mut RoleDirectory,
    key: &str,
    default: bool,
    description: &'static str,
) -> Result<bool, Diagnostic> {
    match input.take_public(public_declaration(key))? {
        Some(value) => {
            let parsed = parse_boolean(value.as_str())
                .map_err(|_| invalid(input, &value, "Expected true or false"))?;
            public_record(input, key, &value, parsed, description);
            Ok(parsed)
        }
        None => {
            public_default(input, key, default, description);
            Ok(default)
        }
    }
}

fn positive_buffer_bytes(
    input: &mut RoleDirectory,
    key: &str,
    default: usize,
) -> Result<usize, Diagnostic> {
    checked_buffer_bytes(input, key, default, |_| Ok(())).map(|(bytes, _)| bytes)
}

/// Return the sensitivity along with the effective size so derived settings
/// can preserve the original value's visibility.
fn checked_buffer_bytes(
    input: &mut RoleDirectory,
    key: &str,
    default: usize,
    check: impl FnOnce(usize) -> Result<(), &'static str>,
) -> Result<(usize, bool), Diagnostic> {
    let declaration = public_declaration(key);
    if let Some(value) = input.take_public(declaration)? {
        let error = || invalid(input, &value, "Expected a positive data size in bytes");
        let parsed = parse_airlift_data_size(value.as_str(), || Ok(()), |_, _| error())?;
        let bytes = usize::try_from(parsed)
            .ok()
            .and_then(std::num::NonZeroUsize::new)
            .ok_or_else(error)?
            .get();
        check(bytes).map_err(|reason| invalid(input, &value, reason))?;
        public_record(input, key, &value, bytes, declaration.description);
        Ok((bytes, value.is_sensitive()))
    } else {
        if crate::deployment_config::roles_include(declaration.roles, input.role()) {
            public_default(input, key, default, declaration.description);
        }
        Ok((default, false))
    }
}

fn duration_ms(input: &RoleDirectory, value: &RoleValue) -> Result<u64, Diagnostic> {
    let error = || {
        invalid(
            input,
            value,
            "Expected a duration between 1s and the supported limit",
        )
    };
    let duration = parse_duration(value.as_str()).map_err(|_| error())?;
    let millis = duration.value()
        * match duration.unit() {
            "ns" => 0.000_001,
            "us" => 0.001,
            "ms" => 1.0,
            "s" => 1_000.0,
            "m" => 60_000.0,
            "h" => 3_600_000.0,
            "d" => 86_400_000.0,
            _ => unreachable!("frozen duration parser units"),
        };
    if !millis.is_finite() || !(1_000.0..(u64::MAX as f64)).contains(&millis) {
        return Err(error());
    }
    Ok(millis.round() as u64)
}

/// The range Trino gives a Task duration, in milliseconds.
struct TaskDurationRange {
    minimum: Option<f64>,
    maximum: Option<f64>,
    expected: &'static str,
}

const AT_LEAST_ONE_MILLISECOND: TaskDurationRange = TaskDurationRange {
    minimum: Some(1.0),
    maximum: None,
    expected: "Expected a representable duration of at least 1ms",
};

fn task_duration_ms(text: &str, range: &TaskDurationRange) -> Option<u64> {
    let parsed = parse_duration(text).ok()?;
    let per_millisecond = match parsed.unit() {
        "ns" => 1_000_000.0,
        "us" => 1_000.0,
        "ms" => 1.0,
        "s" => 1.0 / 1_000.0,
        "m" => 1.0 / 60_000.0,
        "h" => 1.0 / 3_600_000.0,
        "d" => 1.0 / 86_400_000.0,
        _ => unreachable!("frozen duration parser units"),
    };
    // Compare in the original unit: rounding 0.9ms first would accept it.
    let limit = |millis: f64| millis * per_millisecond;
    if range.minimum.is_some_and(|min| parsed.value() < limit(min))
        || range.maximum.is_some_and(|max| parsed.value() > limit(max))
    {
        return None;
    }
    let millis = parsed.round_millis().ok()?;
    std::time::Instant::now().checked_add(std::time::Duration::from_millis(millis))?;
    Some(millis)
}

fn apply_task_duration(
    input: &mut RoleDirectory,
    key: &'static str,
    range: TaskDurationRange,
    target: &mut u64,
) -> Result<()> {
    let declaration = public_declaration(key);
    if !crate::deployment_config::roles_include(declaration.roles, input.role()) {
        return Ok(());
    }
    if let Some(value) = input.take_public(declaration)? {
        let millis = task_duration_ms(value.as_str(), &range)
            .ok_or_else(|| invalid(input, &value, range.expected))?;
        *target = millis;
        public_record(
            input,
            key,
            &value,
            format_args!("{millis}ms"),
            declaration.description,
        );
    } else {
        let default = match *target {
            millis if millis.is_multiple_of(60_000) => format!("{}m", millis / 60_000),
            millis => format!("{}s", millis / 1_000),
        };
        public_default(input, key, &default, declaration.description);
    }
    Ok(())
}

/// Both roles accept the key because Trino deployments write it to every node.
/// Only a worker can be shut down remotely, so only a worker uses the value.
fn apply_shutdown_grace_period(input: &mut RoleDirectory, target: &mut u64) -> Result<()> {
    let key = "shutdown.grace-period";
    let declaration = public_declaration(key);
    let effective = input.role() == ClusterRole::Worker;
    match input.take_public(declaration)? {
        Some(value) => {
            let millis = parse_duration(value.as_str())
                .and_then(|duration| duration.round_millis())
                .map_err(|_| invalid(input, &value, "Expected a non-negative duration"))?;
            if effective {
                *target = millis;
                public_record(
                    input,
                    key,
                    &value,
                    format_args!("{millis}ms"),
                    declaration.description,
                );
            } else {
                input.record_value(
                    key,
                    &value,
                    RuntimeState::AcceptedNoEffect,
                    "The coordinator cannot be shut down remotely",
                );
            }
        }
        None if effective => public_default(input, key, "2m", declaration.description),
        None => {}
    }
    Ok(())
}

pub(crate) fn apply_runtime_and_state(
    input: &mut RoleDirectory,
    config: &mut NovaRocksConfig,
) -> Result<()> {
    let runtime = &mut config.runtime;
    task::apply_driver_settings(input, runtime)?;
    let count = public_declaration("node-scheduler.cache-preferred-hosts-count");
    if let Some(value) = input.take_public(count)? {
        let parsed = value
            .as_str()
            .parse::<i32>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid(input, &value, "Expected an integer from 1 to 2147483647"))?;
        runtime.cache_preferred_hosts_count = parsed as usize;
        public_record(input, count.key, &value, parsed, count.description);
    } else if input.role() == ClusterRole::Coordinator {
        public_default(
            input,
            count.key,
            runtime.cache_preferred_hosts_count,
            count.description,
        );
    }
    let local = public_declaration("node-scheduler.optimized-local-scheduling");
    if input.role() == ClusterRole::Coordinator {
        runtime.optimized_local_scheduling = public_bool(
            input,
            local.key,
            runtime.optimized_local_scheduling,
            local.description,
        )?;
    } else if let Some(value) = input.take_public(local)? {
        parse_boolean(value.as_str())
            .map_err(|_| invalid(input, &value, "Expected true or false"))?;
        input.record_value(
            local.key,
            &value,
            RuntimeState::AcceptedNoEffect,
            local.description,
        );
    } else {
        input.record_default(
            FilePurpose::Server,
            local.key,
            RuntimeState::AcceptedNoEffect,
            DefaultSource::Trino,
            local.description,
        );
    }
    apply_task_duration(
        input,
        "task.termination-timeout",
        AT_LEAST_ONE_MILLISECOND,
        &mut runtime.task_termination_timeout_ms,
    )?;
    apply_shutdown_grace_period(input, &mut runtime.shutdown_grace_period_ms)?;
    apply_task_duration(
        input,
        "query.remote-task.max-error-duration",
        AT_LEAST_ONE_MILLISECOND,
        &mut runtime.remote_task_max_error_duration_ms,
    )?;
    apply_task_duration(
        input,
        "task.client.timeout",
        TaskDurationRange {
            minimum: Some(5_000.0),
            maximum: None,
            expected: "Expected a representable duration of at least 5s",
        },
        &mut runtime.task_client_timeout_ms,
    )?;
    apply_task_duration(
        input,
        "task.info.max-age",
        TaskDurationRange {
            minimum: None,
            maximum: None,
            expected: "Expected a non-negative representable duration",
        },
        &mut runtime.task_info_max_age_ms,
    )?;
    apply_task_duration(
        input,
        "task.info-update-interval",
        TaskDurationRange {
            minimum: Some(1.0),
            maximum: Some(10_000.0),
            expected: "Expected a duration from 1ms to 10s",
        },
        &mut runtime.task_info_update_interval_ms,
    )?;
    for (key, target) in [
        (
            "task.cpu-timer-enabled",
            &mut runtime.task_cpu_timer_enabled,
        ),
        (
            "task.per-operator-cpu-timer-enabled",
            &mut runtime.task_per_operator_cpu_timer_enabled,
        ),
    ] {
        let declaration = public_declaration(key);
        if crate::deployment_config::roles_include(declaration.roles, input.role()) {
            *target = public_bool(input, key, *target, declaration.description)?;
        }
    }
    runtime.local_exchange_buffer_bytes = positive_buffer_bytes(
        input,
        "task.max-local-exchange-buffer-size",
        runtime.local_exchange_buffer_bytes,
    )?;
    use novarocks_rpc_codec::budget::ExchangeReceiveLimits;
    let exchange = &mut runtime.native_ingress.exchange;
    let (response_size, soft_private) = checked_buffer_bytes(
        input,
        "exchange.max-response-size",
        exchange.response_size,
        |bytes| {
            (bytes >= ExchangeReceiveLimits::MIN_RESPONSE_SIZE)
                .then_some(())
                .ok_or("Exchange response size must be at least 1MB")
        },
    )?;
    let (content_length, hard_private) = checked_buffer_bytes(
        input,
        "exchange.http-client.max-response-content-length",
        exchange.content_length,
        |bytes| {
            if !ExchangeReceiveLimits::content_length_fits_frame(bytes) {
                return Err("Exchange content length must fit a gRPC frame");
            }
            novarocks_rpc_codec::exchange_unit_codec::grantable_delivery_payload_bytes(bytes)
                .map(|_| ())
                .ok_or("Exchange content length must exceed the delivery envelope")
        },
    )?;
    *exchange = ExchangeReceiveLimits {
        response_size,
        content_length,
    };
    if input.role() == ClusterRole::Worker {
        let target_private = hard_private || soft_private;
        let target = exchange.target_bytes().get();
        let payload = runtime.exchange_flow_limits()?.max_unit_payload_bytes();
        input.record_default(
            FilePurpose::Sidecar,
            "novarocks.effective.exchange.target-bytes",
            memory_state(u64::from(target), target_private),
            DefaultSource::DerivedByOwner,
            "Packing target returned by Exchange demand registration",
        );
        input.record_default(
            FilePurpose::Sidecar,
            "novarocks.effective.exchange.max-unit-payload-bytes",
            memory_state(payload as u64, hard_private),
            DefaultSource::DerivedByOwner,
            "Maximum grantable Exchange Unit payload after the delivery envelope",
        );
    }
    runtime.exchange_receive_window_bytes = positive_buffer_bytes(
        input,
        "exchange.max-buffer-size",
        runtime.exchange_receive_window_bytes,
    )?;
    runtime.exchange_send_buffer_bytes = positive_buffer_bytes(
        input,
        "sink.max-buffer-size",
        runtime.exchange_send_buffer_bytes,
    )?;
    runtime.partitioning_buffer_bytes = positive_buffer_bytes(
        input,
        "driver.max-page-partitioning-buffer-size",
        runtime.partitioning_buffer_bytes,
    )?;
    macro_rules! settings {
        ($prefix:literal, $group:expr, $role:ident, { $($key:literal => $field:ident : $unit:literal),* $(,)? }) => {
            $(
                if let Some(value) = number(input, concat!($prefix, $key), Some($group.$field), $unit)? {
                    $group.$field = value;
                }
            )*
        };
    }
    macro_rules! optional_settings {
        ($prefix:literal, $group:expr, $role:ident, { $($key:literal => $field:ident : $unit:literal),* $(,)? }) => {
            $(
                if let Some(value) = number(input, concat!($prefix, $key), $group.$field, $unit)? {
                    $group.$field = Some(value);
                }
            )*
        };
    }
    // Resolve zero before recording the preview. The same positive value is
    // passed to Tokio, regardless of process-wide thread settings.
    let key = "novarocks.runtime.coordination-runtime-worker-threads";
    let description = "Coordination threads for this role. Zero selects available parallelism.";
    if let Some(value) = input.take_sidecar(declared(FilePurpose::Sidecar, key))? {
        let count: usize = scalar(input, &value, "Invalid coordination thread count")?;
        if let Some(count) = std::num::NonZeroUsize::new(count) {
            runtime.coordination_runtime_worker_threads = count;
        }
        public_record(
            input,
            key,
            &value,
            runtime.coordination_runtime_worker_threads,
            description,
        );
    } else {
        input.record_default(
            FilePurpose::Sidecar,
            key,
            RuntimeState::Effective(runtime.coordination_runtime_worker_threads.to_string()),
            DefaultSource::DerivedByOwner,
            description,
        );
    }
    settings!("novarocks.runtime.", runtime, Both, {
        "data-runtime-worker-threads" => data_runtime_worker_threads: "Count",
        "data-runtime-max-blocking-threads" => data_runtime_max_blocking_threads: "Count",
    });
    settings!("novarocks.runtime.", runtime, Coordinator, {
        "pipeline-exec-thread-pool-thread-num" => pipeline_exec_thread_pool_thread_num: "Count",
        "mv-rewrite-index-reconciliation-interval-ms" => mv_rewrite_index_reconciliation_interval_ms: "Milliseconds",
        "catalog-prune-interval-ms" => catalog_prune_interval_ms: "Milliseconds",
        "catalog-prune-rpc-timeout-ms" => catalog_prune_rpc_timeout_ms: "Milliseconds",
        "catalog-prune-max-inflight" => catalog_prune_max_inflight: "Count",
        "catalog-materialization-attempt-timeout-ms" => catalog_materialization_attempt_timeout_ms: "Milliseconds",
        "catalog-materialization-retry-initial-backoff-ms" => catalog_materialization_retry_initial_backoff_ms: "Milliseconds",
        "catalog-materialization-retry-max-backoff-ms" => catalog_materialization_retry_max_backoff_ms: "Milliseconds",
        "catalog-materialization-max-inflight" => catalog_materialization_max_inflight: "Count",
        "query-control-pre-start-timeout-ms" => query_control_pre_start_timeout_ms: "Milliseconds",
        "query-control-task-update-rpc-timeout-ms" => query_control_task_update_rpc_timeout_ms: "Milliseconds",
        "query-control-task-update-retry-initial-backoff-ms" => query_control_task_update_retry_initial_backoff_ms: "Milliseconds",
        "query-control-task-update-retry-max-backoff-ms" => query_control_task_update_retry_max_backoff_ms: "Milliseconds",
        "task-operation-create-wait-cap-ms" => task_operation_create_wait_cap_ms: "Milliseconds",
        "task-operation-update-wait-cap-ms" => task_operation_update_wait_cap_ms: "Milliseconds",
        "optimizer-query-mem-limit-bytes" => optimizer_query_mem_limit_bytes: "Bytes",
    });
    settings!("novarocks.runtime.", runtime, Worker, {
        "exchange-transport-timeout-ms" => exchange_transport_timeout_ms: "Milliseconds",
        "catalog-bind-max-failed" => catalog_bind_max_failed: "Count",
        "catalog-bind-failed-retention-ms" => catalog_bind_failed_retention_ms: "Milliseconds",
        "catalog-bind-transient-retry-cooldown-ms" => catalog_bind_transient_retry_cooldown_ms: "Milliseconds",
        "catalog-bind-provider-max-concurrent" => catalog_bind_connector_max_concurrent: "Count",
        "catalog-bind-provider-min-interval-ms" => catalog_bind_connector_min_interval_ms: "Milliseconds",
        "task-preparation-max-workers" => task_preparation_max_workers: "Count",
        "scan-io-worker-threads" => scan_io_worker_threads: "Count",
        "scan-io-max-blocking-threads" => scan_io_max_blocking_threads: "Count",
        "scan-range-process-window" => scan_range_process_window: "Count",
        "scan-range-source-window" => scan_range_source_window: "Count",
        "scan-range-queue-capacity" => scan_range_queue_capacity: "Count",
        "prefetch-input-bytes-per-stream" => prefetch_input_bytes_per_stream: "Bytes",
        "prefetch-max-candidates" => prefetch_max_candidates: "Count",
        "prefetch-pause-release-ms" => prefetch_pause_release_ms: "Milliseconds",
        "prefetch-rearm-ms" => prefetch_rearm_ms: "Milliseconds",
        "prefetch-progress-bucket-ms" => prefetch_progress_bucket_ms: "Milliseconds",
    });
    settings!("novarocks.runtime.", runtime, Both, {
        "io-coalesce-read-enable" => io_coalesce_read_enable: "Boolean",
        "io-coalesce-read-max-buffer-size" => io_coalesce_read_max_buffer_size: "Bytes",
        "io-coalesce-read-max-distance-size" => io_coalesce_read_max_distance_size: "Bytes",
    });
    settings!("novarocks.runtime.internal-communication-ingress.", runtime.native_ingress, Both, {
        "worker-threads" => worker_threads: "Count",
        "max-blocking-threads" => max_blocking_threads: "Count",
        "ordinary-request-max-bytes" => ordinary_request_max_bytes: "Bytes",
        "ordinary-response-max-bytes" => ordinary_response_max_bytes: "Bytes",
        "control-request-max-bytes" => control_request_max_bytes: "Bytes",
        "control-response-max-bytes" => control_response_max_bytes: "Bytes",
    });
    settings!("novarocks.runtime.internal-communication-ingress.", runtime.native_ingress, Worker, {
        "control-worker-threads" => control_worker_threads: "Count",
    });
    settings!("novarocks.runtime.coordinator-workload.", runtime.coordinator_workload, Coordinator, {
        "logical-rows-delivery-capacity" => logical_rows_delivery_capacity: "Count",
    });
    settings!("novarocks.runtime.execution-services.", runtime.execution_services, Worker, {
        "sink-io-worker-threads" => sink_io_worker_threads: "Count",
        "sink-io-max-blocking-threads" => sink_io_max_blocking_threads: "Count",
    });
    settings!("novarocks.server.", config.server, Coordinator, {
        "coordinator-drain-timeout-ms" => coordinator_drain_timeout_ms: "Milliseconds",
        "coordinator-cleanup-timeout-ms" => coordinator_cleanup_timeout_ms: "Milliseconds",
    });
    optional_settings!("novarocks.cluster.", config.cluster, Coordinator, {
        "heartbeat-interval-ms" => heartbeat_interval_ms: "Milliseconds",
        "heartbeat-timeout-retries" => heartbeat_timeout_retries: "Count",
    });
    let mem_limit = input.take_sidecar(declared(
        FilePurpose::Sidecar,
        "novarocks.runtime.mem-limit",
    ))?;
    if let Some(value) = &mem_limit {
        runtime.mem_limit = value.as_str().to_owned();
        public_record(
            input,
            "novarocks.runtime.mem-limit",
            value,
            value.as_str(),
            "Process memory bound",
        );
    } else {
        input.record_default(
            FilePurpose::Sidecar,
            "novarocks.runtime.mem-limit",
            RuntimeState::Effective(runtime.mem_limit.clone()),
            DefaultSource::FixedByOwner,
            "Process memory bound",
        );
    }
    let process_bound =
        runtime
            .effective_process_mem_limit_bytes()
            .map_err(|error| match mem_limit {
                Some(ref value) => invalid(
                    input,
                    value,
                    "Cannot determine the configured process memory bound",
                )
                .into(),
                None => error,
            })?;
    let private_memory = mem_limit.as_ref().is_some_and(RoleValue::is_sensitive);
    project_memory(input, runtime, process_bound, private_memory)?;

    if input.role() == ClusterRole::Coordinator {
        let baseline = config
            .prepared_session_defaults
            .take()
            .context("Coordinator query settings must precede memory projection")?;
        let (baseline, policy) = project_cluster_memory(input, baseline)?;
        config.prepared_session_defaults = Some(baseline);
        config.low_memory_killer_policy = policy;
        let workload = &mut runtime.coordinator_workload;
        for (key, limit) in [
            (
                "query.max-concurrent-queries",
                &mut workload.concurrency_limit,
            ),
            ("query.max-queued-queries", &mut workload.waiting_limit),
        ] {
            let declaration = public_declaration(key);
            if let Some(value) = input.take_public(declaration)? {
                let reason = "Expected a statement count between 1 and 2147483647";
                let parsed: i32 = scalar(input, &value, reason)?;
                if parsed <= 0 {
                    return Err(invalid(input, &value, reason).into());
                }
                *limit = parsed as usize;
                public_record(input, key, &value, *limit, declaration.description);
            } else {
                public_default(input, key, *limit, declaration.description);
            }
        }
        apply_query_history(input, &mut workload.query_history)?;
    }

    let validation = super::validate_runtime_configuration(&config.runtime)
        .and_then(|()| validate_application_configuration(config));
    let contains_private = input.report_mut().properties.iter().any(|row| {
        row.property.starts_with("novarocks.runtime.") && row.runtime == RuntimeState::Redacted
    });
    validation.map_err(|error| {
        if contains_private {
            anyhow::anyhow!("The configured runtime and its private inputs failed owner validation")
        } else {
            error
        }
    })?;
    validate_coordinator_shutdown_timeouts(config)?;
    Ok(())
}

fn project_cluster_memory(
    input: &mut RoleDirectory,
    baseline: novarocks_query::sql::session::registry::SessionPropertyBaseline,
) -> Result<(
    novarocks_query::sql::session::registry::SessionPropertyBaseline,
    novarocks_coordinator::LowMemoryKillerPolicy,
)> {
    use cluster_memory::LimitError;
    use novarocks_coordinator::LowMemoryKillerPolicy;
    use novarocks_query::sql::session::registry::SessionPropertyDefaultVisibility::Private;
    let user_key = public_declaration("query.max-memory");
    let total_key = public_declaration("query.max-total-memory");
    let user = input.take_public(user_key)?;
    let total = input.take_public(total_key)?;
    let limits = cluster_memory::limits(
        user.as_ref().map(RoleValue::as_str),
        total.as_ref().map(RoleValue::as_str),
    )
    .map_err(|error| match error {
        LimitError::User(reason) => invalid(
            input,
            user.as_ref().expect("an invalid user limit has a source"),
            reason,
        ),
        LimitError::Total(reason) => invalid(
            input,
            total.as_ref().expect("an invalid total limit has a source"),
            reason,
        ),
    })?;
    let (user_visibility, total_visibility) = cluster_memory::visibility(
        user.as_ref().is_some_and(RoleValue::is_sensitive),
        total.as_ref().map(RoleValue::is_sensitive),
    );
    let offers =
        protection::cluster_protections(limits.user_bytes, limits.total_bytes).map(|offer| {
            ProtectionOffer {
                constraint: protection_request(offer.scope, offer.metered, offer.enforcement),
                bytes: offer.bytes,
            }
        });
    for (declaration, key, raw, bytes, visibility) in [
        (
            user_key,
            ProtectionKey::QueryUserMemory,
            user.as_ref(),
            limits.user_bytes,
            user_visibility,
        ),
        (
            total_key,
            ProtectionKey::QueryTotalMemory,
            total.as_ref(),
            limits.total_bytes,
            total_visibility,
        ),
    ] {
        record_enforced_protection(
            input,
            &offers,
            EnforcedProperty {
                declaration,
                key,
                raw,
                requested_bytes: raw.map(|_| bytes),
                basis: CapacityBasis {
                    bytes,
                    source: "Current worker memory pools",
                },
                percentage: None,
                private: visibility == Private,
            },
        )?;
    }
    let key = public_declaration("query.low-memory-killer.policy");
    let policy = if let Some(value) = input.take_public(key)? {
        let policy = cluster_memory::parse_policy(value.as_str())
            .map_err(|reason| invalid(input, &value, reason))?;
        let effective = match policy {
            LowMemoryKillerPolicy::TotalReservation => "total-reservation",
            LowMemoryKillerPolicy::TotalReservationOnBlockedNodes => {
                "total-reservation-on-blocked-nodes"
            }
        };
        public_record(input, key.key, &value, effective, key.description);
        policy
    } else {
        public_default(
            input,
            key.key,
            "total-reservation-on-blocked-nodes",
            key.description,
        );
        LowMemoryKillerPolicy::default()
    };
    Ok((
        baseline.with_cluster_memory(limits, user_visibility, total_visibility),
        policy,
    ))
}

fn project_memory(
    input: &mut RoleDirectory,
    runtime: &mut super::RuntimeConfig,
    process_bound: u64,
    private_process_bound: bool,
) -> Result<()> {
    let backend = input.role() == ClusterRole::Worker;
    let headroom = public_declaration("memory.heap-headroom-per-node");
    let raw_headroom = input.take_public(headroom)?;
    let node_limit = public_declaration("query.max-memory-per-node");
    let mut offers = Vec::new();
    if backend {
        let raw_node = input.take_public(node_limit)?;
        let amount = |raw: Option<&RoleValue>, reason| {
            raw.map(|value| parse_memory_amount(input, value, process_bound, reason))
                .transpose()
                .map(|value| {
                    value.map_or((None, None), |(bytes, percentage)| {
                        (Some(bytes), percentage)
                    })
                })
        };
        let (requested_headroom, headroom_percentage) = amount(
            raw_headroom.as_ref(),
            "Expected a data size or percentage of the process memory bound",
        )?;
        let node_reason = "Expected a positive data size or percentage of the process memory bound";
        let (requested_node_bytes, node_percentage) = amount(raw_node.as_ref(), node_reason)?;
        if let Some(value) = raw_node.as_ref()
            && requested_node_bytes == Some(0)
        {
            return Err(invalid(input, value, node_reason).into());
        }
        let sensitive = |value: Option<&RoleValue>| value.is_some_and(RoleValue::is_sensitive);
        let private_headroom = sensitive(raw_headroom.as_ref())
            || (private_process_bound && (raw_headroom.is_none() || headroom_percentage.is_some()));
        let private_node = sensitive(raw_node.as_ref())
            || (private_process_bound && (raw_node.is_none() || node_percentage.is_some()));
        let layout = WorkerMemoryLayout::new(process_bound, requested_headroom, requested_node_bytes)
            .map_err(|error| {
                if private_process_bound || private_headroom || private_node {
                    anyhow::anyhow!("The configured process memory bound, heap headroom and per-node query memory limit are incompatible")
                } else {
                    anyhow::anyhow!("{error}. Check novarocks.runtime.mem-limit, memory.heap-headroom-per-node, query.max-memory-per-node")
                }
            })?;
        runtime.memory.worker_layout = Some(layout);
        offers.extend(
            protection::enforced_protections(layout).map(|offer| ProtectionOffer {
                constraint: protection_request(offer.scope, offer.metered, offer.enforcement),
                bytes: offer.bytes,
            }),
        );
        let basis = CapacityBasis {
            bytes: process_bound,
            source: "NovaRocks process bound",
        };
        for property in [
            EnforcedProperty {
                declaration: headroom,
                key: ProtectionKey::HeapHeadroom,
                raw: raw_headroom.as_ref(),
                requested_bytes: requested_headroom,
                basis,
                percentage: headroom_percentage,
                private: private_headroom,
            },
            EnforcedProperty {
                declaration: node_limit,
                key: ProtectionKey::QueryMemoryPerNode,
                raw: raw_node.as_ref(),
                requested_bytes: requested_node_bytes,
                basis,
                percentage: node_percentage,
                private: private_node,
            },
        ] {
            record_enforced_protection(input, &offers, property)?;
        }
        input.record_default(
            FilePurpose::Sidecar,
            "novarocks.effective.memory.pool-capacity-bytes",
            memory_state(
                layout.pool_capacity_bytes(),
                private_process_bound || private_headroom,
            ),
            DefaultSource::DerivedByOwner,
            "Worker memory pool capacity after headroom",
        );
    }
    let unavailable = protection::unavailable_protections(if backend {
        ExecutionHost::QueryExecution
    } else {
        ExecutionHost::Coordination
    });

    for (declaration, key) in [
        (node_limit, ProtectionKey::QueryMemoryPerNode),
        (
            public_declaration("query.max-memory"),
            ProtectionKey::QueryUserMemory,
        ),
        (
            public_declaration("query.max-total-memory"),
            ProtectionKey::QueryTotalMemory,
        ),
    ] {
        if (key == ProtectionKey::QueryMemoryPerNode) == backend {
            continue;
        }
        let request = protection_property_request(declaration);
        let gap = unavailable
            .iter()
            .find(|gap| {
                protection_request(
                    gap.scope,
                    gap.metered,
                    ProtectionEnforcement::QueryGrowthCap,
                ) == request
            })
            .context("Memory owner omitted the unavailable protection")?;
        let ProtectionVerdict::Unavailable(unavailable) = judge(
            request,
            None,
            &offers,
            UnavailableProtection {
                constraint: request,
                owner: MEMORY_COMPONENT,
                recovery: Recovery(gap.recovery),
            },
        ) else {
            anyhow::bail!(
                "No role input binding for memory protection {}",
                declaration.key
            );
        };
        let recovery = unavailable.recovery.0;
        if let Some(source) = input.public_source(declaration.key) {
            return Err(input
                .error(
                    source,
                    DiagnosticKind::UnfulfilledProtection,
                    Some(recovery),
                )
                .into());
        }
        input.record_default(
            FilePurpose::Server,
            declaration.key,
            RuntimeState::Unavailable,
            DefaultSource::Unavailable,
            declaration.description,
        );
        input
            .report_mut()
            .properties
            .last_mut()
            .expect("Recorded memory protection")
            .protection = Some(ProtectionReport {
            key,
            status: ProtectionStatus::Unavailable,
            trino_default: trino_memory_default(key),
            owner: protection::COMPONENT,
            basis: "Memory is accounted within a process",
            recovery,
            requested: None,
            actual: None,
            percentage_basis: None,
            percentage: None,
            redacted: false,
        });
    }
    Ok(())
}

fn parse_memory_amount(
    input: &RoleDirectory,
    value: &RoleValue,
    basis: u64,
    reason: &'static str,
) -> Result<(u64, Option<String>), Diagnostic> {
    match parse_heap_size(value.as_str()).map_err(|_| invalid(input, value, reason))? {
        HeapSize::Absolute(bytes) => Ok((bytes, None)),
        HeapSize::Percent(percentage) => {
            Ok((percentage.bytes_floor(basis), Some(percentage.to_string())))
        }
    }
}

struct EnforcedProperty<'a> {
    declaration: &'static PropertyDeclaration,
    key: ProtectionKey,
    raw: Option<&'a RoleValue>,
    requested_bytes: Option<u64>,
    basis: CapacityBasis,
    percentage: Option<String>,
    private: bool,
}

fn record_enforced_protection(
    input: &mut RoleDirectory,
    offers: &[ProtectionOffer],
    property: EnforcedProperty<'_>,
) -> Result<()> {
    let key = property.declaration.key;
    let request = protection_property_request(property.declaration);
    let recovery = property
        .declaration
        .recovery
        .expect("Resource recovery condition");
    let unavailable = UnavailableProtection {
        constraint: request,
        owner: MEMORY_COMPONENT,
        recovery,
    };
    let ProtectionVerdict::Satisfied(offer) =
        judge(request, property.requested_bytes, offers, unavailable)
    else {
        if let Some(value) = property.raw {
            return Err(input
                .error(
                    &value.source,
                    DiagnosticKind::UnfulfilledProtection,
                    Some(recovery.0),
                )
                .into());
        }
        anyhow::bail!("Memory owner did not provide the configured default protection for {key}");
    };

    let state = memory_state(offer.bytes, property.private);
    if let Some(value) = property.raw {
        input.record_value(key, value, state, property.declaration.description);
    } else {
        input.record_default(
            FilePurpose::Server,
            key,
            state,
            DefaultSource::DerivedByOwner,
            property.declaration.description,
        );
    }
    let constraint = |request: ProtectionRequest, bytes| ProtectionConstraint {
        scope: request.scope,
        metric: request.metric,
        mode: request.mode,
        kind: request.kind,
        bytes,
    };
    input
        .report_mut()
        .properties
        .last_mut()
        .expect("Recorded memory protection")
        .protection = Some(ProtectionReport {
        key: property.key,
        status: ProtectionStatus::Satisfied,
        trino_default: trino_memory_default(property.key),
        owner: protection::COMPONENT,
        basis: property.basis.source,
        recovery: recovery.0,
        requested: property
            .requested_bytes
            .filter(|_| !property.private)
            .map(|bytes| constraint(request, bytes)),
        actual: (!property.private).then_some(constraint(offer.constraint, offer.bytes)),
        percentage_basis: (!property.private && property.percentage.is_some())
            .then_some(property.basis),
        percentage: property.percentage.filter(|_| !property.private),
        redacted: property.private,
    });
    Ok(())
}

const MEMORY_COMPONENT: Component = Component {
    name: protection::COMPONENT,
    issue: None,
};

fn memory_state(bytes: u64, private: bool) -> RuntimeState {
    if private {
        RuntimeState::Redacted
    } else {
        RuntimeState::Effective(bytes.to_string())
    }
}

fn protection_property_request(declaration: &PropertyDeclaration) -> ProtectionRequest {
    let Policy::Resource(request) = declaration.policy else {
        unreachable!(
            "Memory property {} has no protection request",
            declaration.key
        )
    };
    request
}

fn trino_memory_default(key: ProtectionKey) -> &'static str {
    match key {
        ProtectionKey::HeapHeadroom | ProtectionKey::QueryMemoryPerNode => {
            "30% of Trino JVM max heap"
        }
        ProtectionKey::QueryUserMemory => "20GB",
        ProtectionKey::QueryTotalMemory => "Twice query.max-memory",
    }
}

fn apply_query_history(
    input: &mut RoleDirectory,
    history: &mut novarocks_query::query_control::ClientQueryHistoryConfig,
) -> Result<()> {
    let key = "query.max-history";
    let description = public_declaration(key).description;
    if let Some(value) = input.take_public(public_declaration(key))? {
        let reason = "Expected a query history count between 0 and 2147483647";
        let signed: i32 = scalar(input, &value, reason)?;
        history.max_history =
            usize::try_from(signed).map_err(|_| invalid(input, &value, reason))?;
        public_record(input, key, &value, history.max_history, description);
    } else {
        public_default(input, key, history.max_history, description);
    }

    let key = "query.min-expire-age";
    let description = public_declaration(key).description;
    if let Some(value) = input.take_public(public_declaration(key))? {
        let reason = "Expected a nonnegative Trino duration representable in milliseconds";
        let parsed = parse_duration(value.as_str()).map_err(|_| invalid(input, &value, reason))?;
        // Trino 484 QueryTracker compares the end time to a horizon using
        // Duration.toMillis(), including Airlift's handling of sub-ms values.
        let millis = parsed
            .round_millis()
            .map_err(|_| invalid(input, &value, reason))?;
        history.min_expire_age = std::time::Duration::from_millis(millis);
        public_record(input, key, &value, parsed.canonical_text(), description);
    } else {
        public_default(input, key, "15m", description);
    }

    let key = "query.reported-rule-stats-limit";
    let description = public_declaration(key).description;
    let limit = &mut history.reported_rule_stats_limit;
    if let Some(value) = input.take_public(public_declaration(key))? {
        let reason = "Expected a rule count between 1 and 2147483647";
        let signed: i32 = scalar(input, &value, reason)?;
        *limit = usize::try_from(signed)
            .ok()
            .filter(|limit| *limit > 0)
            .ok_or_else(|| invalid(input, &value, reason))?;
        public_record(input, key, &value, *limit, description);
    } else {
        public_default(input, key, *limit, description);
    }
    Ok(())
}

pub(crate) fn apply_query_settings(
    input: &mut RoleDirectory,
    config: &mut NovaRocksConfig,
) -> Result<Option<novarocks_query::sql::session::registry::SessionPropertyBaseline>> {
    use novarocks_scalar_types::TimeZoneKey;

    // Bind the FE-only keys on both roles so workers reject them at their
    // source before resolving any deployment references.
    let retry = public_declaration("retry-policy");
    let requested_retry = input.take_public(retry)?;
    let distribution = public_declaration("join-distribution-type");
    let size = public_declaration("join-max-broadcast-table-size");
    let configured_distribution = input.take_public(distribution)?;
    let configured_size = input.take_public(size)?;
    let rewrite = public_declaration("optimizer.rewrite-filtering-semi-join-to-inner-join");
    let configured_rewrite = input.take_public(rewrite)?;
    let reordering = public_declaration("optimizer.join-reordering-strategy");
    let reordered_joins = public_declaration("optimizer.max-reordered-joins");
    let configured_reordering = input.take_public(reordering)?;
    let configured_reordered_joins = input.take_public(reordered_joins)?;
    let execution_policy = public_declaration("query.execution-policy");
    let configured_policy = input.take_public(execution_policy)?;
    let concurrency = task::read_concurrency(input)?;
    // Both roles validate these keys. Only the coordinator plans with them.
    let (skip_redundant_sort, configured_redundant_sort) =
        read_planner_switch(input, "optimizer.skip-redundant-sort")?;
    let (optimize_metadata_queries, configured_metadata_queries) =
        read_planner_switch(input, "optimizer.optimize-metadata-queries")?;
    let (optimize_top_n_ranking, configured_top_n_ranking) =
        read_planner_switch(input, "optimizer.optimize-top-n-ranking")?;
    let (distributed_sort, configured_distributed_sort) =
        read_planner_switch(input, "distributed-sort")?;
    if input.role() == ClusterRole::Worker {
        config.runtime.task_concurrency = concurrency.map(|(value, _)| value);
        return Ok(None);
    }

    if let Some(value) = requested_retry {
        if !value.as_str().eq_ignore_ascii_case("NONE") {
            return Err(invalid(input, &value, "Only retry-policy=NONE is supported").into());
        }
        public_record(input, retry.key, &value, "NONE", retry.description);
    } else {
        public_default(input, retry.key, "NONE", retry.description);
    }
    let settings = &mut config.query_settings;
    let zone = match input.lookup_env("TZ") {
        Some(value) => value.into_string().ok(),
        None => iana_time_zone::get_timezone().ok(),
    };
    settings.process_time_zone = zone.as_deref().and_then(TimeZoneKey::parse)
        .ok_or_else(|| anyhow::anyhow!("Cannot determine the coordinator process time zone. Set TZ to a supported time zone name"))?;
    input.record_default(
        FilePurpose::Sidecar,
        "novarocks.effective.process-time-zone",
        RuntimeState::Effective(settings.process_time_zone.name().to_owned()),
        DefaultSource::DerivedByOwner,
        "Coordinator process time zone",
    );
    let key = "sql.forced-session-time-zone";
    settings.forced_time_zone = match input.take_public(public_declaration(key))? {
        Some(value) => {
            let zone = TimeZoneKey::parse(value.as_str())
                .ok_or_else(|| invalid(input, &value, "Invalid forced SQL session time zone"))?;
            public_record(
                input,
                key,
                &value,
                zone.name(),
                "Forced SQL session time zone",
            );
            Some(zone)
        }
        None => None,
    };
    for key in ["query.client.timeout", "query.max-length"] {
        let value = input.take_public(public_declaration(key))?;
        let description = match key {
            "query.client.timeout" => {
                if let Some(value) = &value {
                    settings.client_timeout =
                        std::time::Duration::from_millis(duration_ms(input, value)?);
                }
                "Client idle timeout in milliseconds"
            }
            _ => {
                if let Some(value) = &value {
                    settings.query_max_length = QueryTextLimit::new(scalar(
                        input,
                        value,
                        "Expected a UTF-16 code unit count",
                    )?)
                    .map_err(|reason| invalid(input, value, reason))?;
                }
                "Maximum SQL text in UTF-16 code units"
            }
        };
        let effective = if key == "query.client.timeout" {
            settings.client_timeout.as_millis()
        } else {
            u128::from(settings.query_max_length.units())
        };
        match value {
            Some(ref value) => public_record(input, key, value, effective, description),
            None => public_default(input, key, effective, description),
        }
    }
    use novarocks_query::sql::session::registry::{
        SessionPropertyBaseline, SessionPropertyDefaultVisibility as Visibility,
    };
    let take_visibility = |raw: Option<&RoleValue>| {
        if raw.is_some_and(RoleValue::is_sensitive) {
            Visibility::Private
        } else {
            Visibility::Public
        }
    };
    let timeout_key = "query.max-run-time";
    let timeout = input.take_public(public_declaration(timeout_key))?;
    let timeout_description = "Query run time from completed session preparation";
    let max_run_time = if let Some(value) = &timeout {
        let invalid_timeout = || {
            invalid(
                input,
                value,
                "Expected a nonnegative query duration representable in milliseconds",
            )
        };
        let duration = parse_duration(value.as_str()).map_err(|_| invalid_timeout())?;
        let millis = duration.round_millis().map_err(|_| invalid_timeout())?;
        std::time::Instant::now()
            .checked_add(std::time::Duration::from_millis(millis))
            .ok_or_else(invalid_timeout)?;
        public_record(
            input,
            timeout_key,
            value,
            duration.canonical_text(),
            timeout_description,
        );
        duration
    } else {
        public_default(input, timeout_key, "100d", timeout_description);
        parse_duration("100d").expect("Trino run time default")
    };

    let planning_key = "query.max-planning-time";
    let planning_time = input.take_public(public_declaration(planning_key))?;
    let planning_description = "Maximum time of one query planning segment";
    let max_planning_time = if let Some(value) = &planning_time {
        let duration = parse_duration(value.as_str())
            .and_then(|duration| duration.round_millis().map(|_| duration))
            .map_err(|_| {
                invalid(
                    input,
                    value,
                    "Expected a nonnegative planning duration representable in milliseconds",
                )
            })?;
        public_record(
            input,
            planning_key,
            value,
            duration.canonical_text(),
            planning_description,
        );
        duration
    } else {
        public_default(input, planning_key, "10m", planning_description);
        parse_duration("10m").expect("Trino planning time default")
    };

    let workers_key = "query-manager.required-workers";
    let configured_workers = input.take_public(public_declaration(workers_key))?;
    let workers_description = "Active workers required before a statement starts distributed work";
    let required_workers = if let Some(value) = &configured_workers {
        let reason = "Expected a positive SQL INTEGER number of workers";
        let workers: i32 = scalar(input, value, reason)?;
        let workers = u32::try_from(workers)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| invalid(input, value, reason))?;
        public_record(input, workers_key, value, workers, workers_description);
        workers
    } else {
        public_default(input, workers_key, 1, workers_description);
        NonZeroU32::MIN
    };

    let worker_wait_key = "query-manager.required-workers-max-wait";
    let configured_worker_wait = input.take_public(public_declaration(worker_wait_key))?;
    let worker_wait_description = "Maximum time to wait for the required active workers";
    let max_worker_wait = if let Some(value) = &configured_worker_wait {
        let duration = parse_duration(value.as_str())
            .and_then(|duration| duration.round_millis().map(|_| duration))
            .map_err(|_| {
                invalid(
                    input,
                    value,
                    "Expected a nonnegative worker wait representable in milliseconds",
                )
            })?;
        public_record(
            input,
            worker_wait_key,
            value,
            duration.canonical_text(),
            worker_wait_description,
        );
        duration
    } else {
        public_default(input, worker_wait_key, "5m", worker_wait_description);
        parse_duration("5m").expect("Trino worker wait default")
    };

    let depth_key = "max-recursion-depth";
    let recursion = input.take_public(public_declaration(depth_key))?;
    let depth_description = "Maximum permitted recursive query depth";
    let max_depth = if let Some(value) = &recursion {
        let reason = "Expected a positive SQL INTEGER recursion depth";
        let depth: i32 = scalar(input, value, reason)?;
        if depth <= 0 {
            return Err(invalid(input, value, reason).into());
        }
        public_record(input, depth_key, value, depth, depth_description);
        depth
    } else {
        public_default(input, depth_key, 10, depth_description);
        10
    };

    let hide_key = "hide-inaccessible-columns";
    let hide = input.take_public(public_declaration(hide_key))?;
    let description = "Hide inaccessible columns in SELECT *";
    let hide_columns = if let Some(value) = &hide {
        let enabled = parse_boolean(value.as_str())
            .map_err(|_| invalid(input, value, "Expected true or false"))?;
        public_record(input, hide_key, value, enabled, description);
        enabled
    } else {
        public_default(input, hide_key, false, description);
        false
    };

    let filter_key = "enable-dynamic-filtering";
    let dynamic_filtering = input.take_public(public_declaration(filter_key))?;
    let filter_description = "Allow placement of dynamic filters in eligible queries";
    let enable_dynamic_filtering = if let Some(value) = &dynamic_filtering {
        let enabled = parse_boolean(value.as_str())
            .map_err(|_| invalid(input, value, "Expected true or false"))?;
        public_record(input, filter_key, value, enabled, filter_description);
        enabled
    } else {
        public_default(input, filter_key, true, filter_description);
        true
    };

    let mut baseline =
        SessionPropertyBaseline::new(max_run_time, max_depth, enable_dynamic_filtering)?
            .with_hide_inaccessible_columns(hide_columns, take_visibility(hide.as_ref()))
            .with_default_visibility(
                take_visibility(timeout.as_ref()),
                take_visibility(recursion.as_ref()),
                take_visibility(dynamic_filtering.as_ref()),
            )
            .with_query_max_planning_time(
                max_planning_time,
                take_visibility(planning_time.as_ref()),
            )
            .expect("a prepared planning time is representable in milliseconds")
            .with_required_workers(
                required_workers,
                take_visibility(configured_workers.as_ref()),
            )
            .with_required_workers_max_wait(
                max_worker_wait,
                take_visibility(configured_worker_wait.as_ref()),
            )
            .expect("a prepared worker wait is representable in milliseconds")
            .with_skip_redundant_sort(
                skip_redundant_sort,
                take_visibility(configured_redundant_sort.as_ref()),
            )
            .with_optimize_metadata_queries(
                optimize_metadata_queries,
                take_visibility(configured_metadata_queries.as_ref()),
            )
            .with_optimize_top_n_ranking(
                optimize_top_n_ranking,
                take_visibility(configured_top_n_ranking.as_ref()),
            )
            .with_distributed_sort(
                distributed_sort,
                take_visibility(configured_distributed_sort.as_ref()),
            );

    if let Some((value, visibility)) = concurrency {
        baseline = baseline.with_task_concurrency(value, visibility);
    }
    if let Some(value) = configured_distribution {
        let mode = value
            .as_str()
            .parse::<novarocks_sql::compiler::JoinDistributionType>()
            .map_err(|reason| invalid(input, &value, reason))?;
        baseline = baseline.with_join_distribution_type(mode, take_visibility(Some(&value)));
        public_record(
            input,
            distribution.key,
            &value,
            mode.as_str(),
            distribution.description,
        );
    } else {
        public_default(
            input,
            distribution.key,
            "AUTOMATIC",
            distribution.description,
        );
    }
    if let Some(value) = configured_size {
        baseline = baseline
            .with_join_max_broadcast_table_size(value.as_str(), take_visibility(Some(&value)))
            .map_err(|_| invalid(input, &value, "Expected an absolute Airlift data size"))?;
        public_record(input, size.key, &value, value.as_str(), size.description);
    } else {
        public_default(input, size.key, "100MB", size.description);
    }
    if let Some(value) = configured_policy {
        // Queries look the name up, so a session can still replace a wrong one.
        baseline = baseline.with_execution_policy(value.as_str(), take_visibility(Some(&value)));
        public_record(
            input,
            execution_policy.key,
            &value,
            value.as_str(),
            execution_policy.description,
        );
    } else {
        public_default(
            input,
            execution_policy.key,
            "phased",
            execution_policy.description,
        );
    }
    if let Some(value) = configured_rewrite {
        let enabled = parse_boolean(value.as_str())
            .map_err(|_| invalid(input, &value, "Expected true or false"))?;
        baseline =
            baseline.with_rewrite_filtering_semi_join(enabled, take_visibility(Some(&value)));
        public_record(input, rewrite.key, &value, enabled, rewrite.description);
    } else {
        public_default(
            input,
            rewrite.key,
            novarocks_sql::compiler::SessionOptimizerSettings::DEFAULT_REWRITE_FILTERING_SEMI_JOIN,
            rewrite.description,
        );
    }
    if let Some(value) = configured_reordering {
        let strategy = value
            .as_str()
            .parse::<novarocks_sql::compiler::JoinReorderingStrategy>()
            .map_err(|reason| invalid(input, &value, reason))?;
        baseline = baseline.with_join_reordering_strategy(strategy, take_visibility(Some(&value)));
        public_record(
            input,
            reordering.key,
            &value,
            strategy.as_str(),
            reordering.description,
        );
    } else {
        public_default(input, reordering.key, "AUTOMATIC", reordering.description);
    }
    if let Some(value) = configured_reordered_joins {
        let reason = "Expected an integer from 2 to 62";
        let joins = scalar(input, &value, reason)?;
        baseline = baseline
            .with_max_reordered_joins(joins, take_visibility(Some(&value)))
            .map_err(|_| invalid(input, &value, reason))?;
        public_record(
            input,
            reordered_joins.key,
            &value,
            joins,
            reordered_joins.description,
        );
    } else {
        public_default(input, reordered_joins.key, 8, reordered_joins.description);
    }
    Ok(Some(baseline))
}

#[cfg(test)]
mod tests;
