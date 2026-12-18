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
pub(crate) mod role_settings;

use anyhow::{Context, Result, bail};
use std::path::PathBuf;
use std::time::Duration;

use crate::deployment_config::PreparedCatalogDeployment;
use novarocks_attempt::config::{DEFAULT_STATUS_SUBSCRIPTION_ERROR_BUDGET, DispatchBudget};
use novarocks_cluster_types::ClusterRole;
use novarocks_execution::runtime::execution_runtime::{
    DEFAULT_EXCHANGE_RECEIVE_WINDOW_BYTES, DEFAULT_EXCHANGE_SEND_BUFFER_BYTES,
    DEFAULT_PARTITIONING_BUFFER_BYTES, ExchangeFlowLimits,
};
use novarocks_execution_types::{LeaseValidFor, MaxWait};
use novarocks_memory::protection::WorkerMemoryLayout;
use novarocks_native_adapter::CoordinatorTaskTransportBudget;
use novarocks_rpc_trust::RpcTransportMode;
use novarocks_secret::SecretValue;
use novarocks_worker::LeaseBounds;

pub use crate::memory_limit::DEFAULT_MEM_LIMIT_SPEC;

pub const DEFAULT_COORDINATOR_DRAIN_TIMEOUT_MS: u64 = 300_000;
pub const DEFAULT_COORDINATOR_CLEANUP_TIMEOUT_MS: u64 = 30_000;

#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub role: ClusterRole,
    pub heartbeat_interval_ms: Option<u64>,
    pub heartbeat_timeout_retries: Option<u32>,
}

fn default_heartbeat_interval_ms() -> u64 {
    1000
}

fn default_heartbeat_timeout_retries() -> u32 {
    3
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            role: ClusterRole::Coordinator,
            heartbeat_interval_ms: None,
            heartbeat_timeout_retries: None,
        }
    }
}

impl ClusterConfig {
    /// Validate cluster config consistency. Called at startup after parsing.
    pub fn validate(&self) -> Result<(), String> {
        match self.role {
            ClusterRole::Coordinator
                if self.heartbeat_interval_ms() == 0 || self.heartbeat_timeout_retries() == 0 =>
            {
                return Err("Coordinator heartbeat settings must be nonzero".to_string());
            }
            ClusterRole::Worker
                if self.heartbeat_interval_ms.is_some()
                    || self.heartbeat_timeout_retries.is_some() =>
            {
                return Err("Heartbeat settings are coordinator-only".to_string());
            }
            _ => {}
        }
        Ok(())
    }

    pub fn heartbeat_interval_ms(&self) -> u64 {
        self.heartbeat_interval_ms
            .unwrap_or_else(default_heartbeat_interval_ms)
    }

    pub fn heartbeat_timeout_retries(&self) -> u32 {
        self.heartbeat_timeout_retries
            .unwrap_or_else(default_heartbeat_timeout_retries)
    }
}

#[cfg(test)]
mod cluster_hb_tests {
    use super::ClusterConfig;

    #[test]
    fn cluster_config_heartbeat_defaults() {
        let c = ClusterConfig::default();
        assert_eq!(c.heartbeat_interval_ms(), 1000);
        assert_eq!(c.heartbeat_timeout_retries(), 3);
    }
}

#[derive(Clone, Debug)]
pub struct QuerySettings {
    pub client_timeout: std::time::Duration,
    pub query_max_length: novarocks_trino_http::QueryTextLimit,
    pub process_time_zone: novarocks_scalar_types::TimeZoneKey,
    pub forced_time_zone: Option<novarocks_scalar_types::TimeZoneKey>,
}

impl Default for QuerySettings {
    fn default() -> Self {
        Self {
            client_timeout: std::time::Duration::from_millis(default_trino_client_timeout_ms()),
            query_max_length: Default::default(),
            process_time_zone: novarocks_scalar_types::TimeZoneKey::UTC,
            forced_time_zone: None,
        }
    }
}

#[derive(Clone, Default)]
pub struct NovaRocksConfig {
    pub query_settings: QuerySettings,
    pub server: ServerConfig,
    pub(crate) prepared_catalogs: Option<PreparedCatalogDeployment>,
    pub(crate) low_memory_killer_policy: novarocks_coordinator::LowMemoryKillerPolicy,
    pub(crate) prepared_session_defaults:
        Option<novarocks_query::sql::session::registry::SessionPropertyBaseline>,
    pub runtime: RuntimeConfig,
    pub cluster: ClusterConfig,
    pub native_trust: Option<RpcTrustConfig>,
}

impl NovaRocksConfig {
    /// Return the immutable role catalog batch admitted by deployable loading.
    pub fn require_prepared_catalogs(&self) -> Result<&PreparedCatalogDeployment> {
        self.prepared_catalogs
            .as_ref()
            .context("catalog deployment has not passed role preflight")
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RpcTrustConfig {
    pub deployment_id: String,
    pub shared_secret: SecretValue,
    pub transport: RpcTrustTransportConfig,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RpcTrustTransportConfig {
    pub mode: RpcTransportMode,
    pub certificate_chain_path: Option<PathBuf>,
    pub private_key_path: Option<PathBuf>,
    pub trust_roots_path: Option<PathBuf>,
}

fn validate_runtime_configuration(runtime: &RuntimeConfig) -> Result<()> {
    runtime.native_ingress.validate()?;
    runtime.exchange_flow_limits()?;
    if runtime.exchange_send_buffer_bytes == 0 {
        bail!("sink.max-buffer-size must be positive");
    }
    if runtime.partitioning_buffer_bytes == 0 {
        bail!("driver.max-page-partitioning-buffer-size must be positive");
    }
    validate_query_control_config(runtime)?;
    validate_task_execution_config(runtime)?;
    validate_result_retained_config(runtime)?;
    validate_root_producer_config(runtime)?;
    validate_scan_io_config(runtime)?;
    #[cfg(not(debug_assertions))]
    reject_fault_injection_environment()?;
    Ok(())
}

/// Reject runner-owned fault-injection environment variables in release builds.
///
/// Release builds exclude role-side development controls. Rejecting these
/// variables keeps a cross-process test from silently running without its fault.
#[cfg(not(debug_assertions))]
pub(crate) fn reject_fault_injection_environment() -> Result<()> {
    for name in [
        "NOVAROCKS_SQL_TEST_EMIT_GRPC_FRAGMENT_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_READER_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_WRITER_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_CATALOG_MATERIALIZATION_MARKER",
        "NOVAROCKS_SQL_TEST_CATALOG_INSTALL_HOLD_FILE",
        "NOVAROCKS_SQL_TEST_CATALOG_INSTALL_FAILURE_FILE",
        "NOVAROCKS_SQL_TEST_EMIT_CATALOG_LIFECYCLE_MARKER",
        "NOVAROCKS_DEBUG_EXEC_NODE_OUTPUT",
    ] {
        if std::env::var_os(name).is_some() {
            bail!("{name} is only available in debug builds");
        }
    }
    Ok(())
}

fn validate_application_configuration(config: &NovaRocksConfig) -> Result<()> {
    if config.cluster.role == ClusterRole::Coordinator {
        crate::composition::validate_coordinator_workload(&config.runtime)?;
    }
    Ok(())
}

fn validate_coordinator_shutdown_timeouts(config: &NovaRocksConfig) -> Result<()> {
    let drain = config.server.coordinator_drain_timeout_ms;
    let cleanup = config.server.coordinator_cleanup_timeout_ms;
    if config.cluster.role == ClusterRole::Worker {
        anyhow::ensure!(
            drain == DEFAULT_COORDINATOR_DRAIN_TIMEOUT_MS
                && cleanup == DEFAULT_COORDINATOR_CLEANUP_TIMEOUT_MS,
            "coordinator drain timeouts are only valid for [cluster].role=coordinator",
        );
    } else {
        anyhow::ensure!(
            drain != 0 && cleanup != 0 && drain.checked_add(cleanup).is_some(),
            "coordinator drain and cleanup timeouts must be non-zero and their sum must not overflow",
        );
    }
    Ok(())
}

#[derive(Clone)]
pub struct ServerConfig {
    pub http_port: u16,
    pub coordinator_drain_timeout_ms: u64,
    pub coordinator_cleanup_timeout_ms: u64,
}

fn default_http_port() -> u16 {
    8040
}
fn default_coordinator_drain_timeout_ms() -> u64 {
    DEFAULT_COORDINATOR_DRAIN_TIMEOUT_MS
}
fn default_coordinator_cleanup_timeout_ms() -> u64 {
    DEFAULT_COORDINATOR_CLEANUP_TIMEOUT_MS
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_port: default_http_port(),
            coordinator_drain_timeout_ms: default_coordinator_drain_timeout_ms(),
            coordinator_cleanup_timeout_ms: default_coordinator_cleanup_timeout_ms(),
        }
    }
}

fn default_trino_client_timeout_ms() -> u64 {
    300_000
}

/// Explicit FE-local governance bounds. These are Server configuration facts,
/// not defaults manufactured by the Coordinator application host.
#[derive(Clone, Debug)]
pub struct CoordinatorWorkloadRuntimeConfig {
    pub query_history: novarocks_query::query_control::ClientQueryHistoryConfig,
    /// Only the public coordinator properties select the default group limits.
    pub concurrency_limit: usize,
    pub waiting_limit: usize,
    pub logical_participation_admission_issue_capacity: usize,
    pub logical_participation_establish_capacity: usize,
    pub logical_rows_delivery_capacity: usize,
    pub logical_remote_cleanup_timeout_ms: u64,
}

impl Default for CoordinatorWorkloadRuntimeConfig {
    fn default() -> Self {
        Self {
            query_history: novarocks_query::query_control::ClientQueryHistoryConfig::default(),
            concurrency_limit: novarocks_workload_control::WorkloadConfig::default()
                .query_concurrency_limit,
            waiting_limit: novarocks_workload_control::WorkloadConfig::default().waiting_limit,
            logical_participation_admission_issue_capacity: 16,
            logical_participation_establish_capacity: 16,
            logical_rows_delivery_capacity: 32,
            logical_remote_cleanup_timeout_ms: 5_000,
        }
    }
}

#[derive(Clone)]
pub struct RuntimeConfig {
    pub task_termination_timeout_ms: u64,
    pub exchange_receive_window_bytes: usize,
    pub exchange_send_buffer_bytes: usize,
    pub partitioning_buffer_bytes: usize,
    pub exchange_transport_timeout_ms: u64,
    pub mv_rewrite_index_reconciliation_interval_ms: u64,
    pub catalog_prune_interval_ms: u64,
    pub catalog_prune_rpc_timeout_ms: u64,
    pub catalog_prune_max_inflight: usize,
    pub catalog_materialization_attempt_timeout_ms: u64,
    pub catalog_materialization_retry_initial_backoff_ms: u64,
    pub catalog_materialization_retry_max_backoff_ms: u64,
    pub catalog_materialization_max_inflight: usize,
    pub catalog_bind_max_failed: usize,
    pub catalog_bind_failed_retention_ms: u64,
    pub catalog_bind_transient_retry_cooldown_ms: u64,
    pub catalog_bind_provider_max_concurrent: usize,
    pub catalog_bind_provider_min_interval_ms: u64,
    pub query_control_pre_start_timeout_ms: u64,
    pub query_control_task_update_rpc_timeout_ms: u64,
    pub query_control_task_update_retry_error_duration_ms: u64,
    pub query_control_task_update_retry_initial_backoff_ms: u64,
    pub query_control_task_update_retry_max_backoff_ms: u64,
    pub task_dispatch_create_permits: usize,
    pub task_dispatch_update_permits: usize,
    pub task_dispatch_lifecycle_permits: usize,
    pub task_dispatch_control_permits: usize,
    pub task_operation_max_batch_items: usize,
    pub task_operation_batch_target_encoded_bytes: usize,
    pub task_query_backend_max_queued_operations: usize,
    pub task_query_backend_max_queued_bytes: usize,
    pub task_backend_max_queued_operations: usize,
    pub task_backend_max_queued_bytes: usize,
    pub task_preparation_max_workers: usize,
    pub task_operation_queue_residence_ms: u64,
    pub task_operation_create_wait_cap_ms: u64,
    pub task_operation_update_wait_cap_ms: u64,
    pub participation_lease_min_ms: u64,
    pub participation_lease_max_ms: u64,
    pub task_status_subscription_error_budget: u32,
    /// Joint Arrow-input plus encoded-output memory allowed per root stream.
    pub result_retained_bytes_per_root: usize,
    /// Joint root input/output and producer capacity across the BE. RPC
    /// connections are bounded by transport admission positions, not by this budget.
    pub result_retained_bytes_per_process: usize,
    pub mem_limit: String,
    pub be_mem_limit_bytes: u64,
    pub optimizer_query_mem_limit_bytes: u64,
    pub coordinator_workload: CoordinatorWorkloadRuntimeConfig,
    /// Maximum time a connector split source may wait for its first usable
    /// runtime-filter feedback domain. Zero disables this optimization wait.
    pub connector_split_initial_dynamic_filter_wait_cap_ms: u64,
    /// `0` means derive the backend count from the live BE registry (the normal path).
    pub optimizer_effective_backend_count: u64,
    pub local_exchange_buffer_mem_limit_per_driver: usize,
    pub local_exchange_max_buffered_rows: i64,
    pub operator_buffer_chunks: usize,
    pub io_coalesce_read_enable: bool,
    pub io_coalesce_read_max_buffer_size: u64,
    pub io_coalesce_read_max_distance_size: u64,
    pub pipeline_exec_thread_pool_thread_num: usize,
    /// Fixed CPU workers for bounded BE root result production.
    pub root_result_producer_threads: usize,
    /// Finite root registrations, including dormant and active producers.
    pub root_result_producer_positions: usize,
    /// Requested stack bytes for each root CPU worker; zero is rejected.
    pub root_result_producer_stack_bytes: usize,
    pub data_runtime_worker_threads: usize,
    pub data_runtime_max_blocking_threads: usize,
    /// BE-local runtime for object-store scan I/O. Zero derives a small worker
    /// count from CPU capacity.
    pub scan_io_worker_threads: usize,
    pub scan_io_max_blocking_threads: usize,
    /// Concurrent physical scan range requests across this backend.
    pub scan_range_process_window: usize,
    /// Concurrent physical scan range requests from one scan source.
    pub scan_range_source_window: usize,
    /// Bounded pending range groups across demand and speculative reads.
    pub scan_range_queue_capacity: usize,
    /// Maximum physical input backing retained by one scan's speculative successors.
    pub prefetch_input_bytes_per_stream: usize,
    /// Maximum speculative successor candidates held by one scan stream.
    pub prefetch_max_candidates: usize,
    pub prefetch_pause_release_ms: u64,
    pub prefetch_rearm_ms: u64,
    pub prefetch_progress_bucket_ms: u64,
    /// Listener-local runtime and per-method task ingress capacities for both
    /// deployable roles. FE uses the runtime settings; BE also uses the task
    /// ingress settings.
    pub native_ingress: RpcIngressRuntimeConfig,
    pub profile_report_interval: i64,
    pub table_schema_service_max_retries: usize,
    pub table_schema_service_cache_capacity: u64,
    pub runtime_filter_scan_wait_time_ms_override: Option<i64>,
    pub runtime_filter_wait_timeout_ms_override: Option<i64>,
    pub object_storage: ObjectStorageConfig,
    pub cache: CacheConfig,
    pub memory: RuntimeMemoryConfig,
    pub path_rewrite: PathRewriteConfig,
    pub execution_services: ExecutionServicesConfig,
}

/// `[runtime.native_ingress]` is shared by FE and BE role configuration.
/// The FE listener consumes the runtime sizing; task admission applies only
/// to the BE listener. Waiting slots are finite and may be zero.
#[derive(Clone, Debug)]
pub struct RpcIngressRuntimeConfig {
    pub worker_threads: usize,
    pub max_blocking_threads: usize,
    pub ordinary_running: usize,
    pub ordinary_waiting: usize,
    pub control_worker_threads: usize,
    pub ordinary_request_max_bytes: usize,
    pub ordinary_response_max_bytes: usize,
    pub control_request_max_bytes: usize,
    pub control_response_max_bytes: usize,
}

impl RpcIngressRuntimeConfig {
    pub fn message_limits(&self) -> novarocks_native_adapter::TransportMessageLimits {
        novarocks_native_adapter::TransportMessageLimits {
            ordinary_request_max_bytes: self.ordinary_request_max_bytes,
            ordinary_response_max_bytes: self.ordinary_response_max_bytes,
            control_request_max_bytes: self.control_request_max_bytes,
            control_response_max_bytes: self.control_response_max_bytes,
        }
    }

    pub fn to_adapter_config(&self) -> novarocks_native_adapter::rpc_server::RpcIngressConfig {
        novarocks_native_adapter::rpc_server::RpcIngressConfig {
            worker_threads: self.worker_threads,
            max_blocking_threads: self.max_blocking_threads,
            ordinary_running: self.ordinary_running,
            ordinary_waiting: self.ordinary_waiting,
            control_worker_threads: self.control_worker_threads,
            ordinary_request_max_bytes: self.ordinary_request_max_bytes,
            ordinary_response_max_bytes: self.ordinary_response_max_bytes,
            control_request_max_bytes: self.control_request_max_bytes,
            control_response_max_bytes: self.control_response_max_bytes,
        }
    }

    pub fn validate(&self) -> Result<()> {
        for (field, value) in [
            ("worker_threads", self.worker_threads),
            ("max_blocking_threads", self.max_blocking_threads),
            ("ordinary_running", self.ordinary_running),
            ("control_worker_threads", self.control_worker_threads),
            (
                "ordinary_request_max_bytes",
                self.ordinary_request_max_bytes,
            ),
            (
                "ordinary_response_max_bytes",
                self.ordinary_response_max_bytes,
            ),
            ("control_request_max_bytes", self.control_request_max_bytes),
            (
                "control_response_max_bytes",
                self.control_response_max_bytes,
            ),
        ] {
            if value == 0 {
                bail!("runtime.native_ingress.{field} must be greater than 0");
            }
        }
        if self.ordinary_running > self.max_blocking_threads {
            bail!("runtime.native_ingress.ordinary_running must not exceed max_blocking_threads");
        }
        if self.control_request_max_bytes > self.ordinary_request_max_bytes {
            bail!(
                "runtime.native_ingress.control_request_max_bytes must not exceed ordinary_request_max_bytes"
            );
        }
        if self.control_response_max_bytes > self.ordinary_response_max_bytes {
            bail!(
                "runtime.native_ingress.control_response_max_bytes must not exceed ordinary_response_max_bytes"
            );
        }
        if self.message_limits().validate().is_none() {
            bail!(
                "runtime.native_ingress message lengths must be nonzero and fit the gRPC 4-byte length prefix"
            );
        }
        if self.ordinary_running > tokio::sync::Semaphore::MAX_PERMITS
            || self.ordinary_waiting > tokio::sync::Semaphore::MAX_PERMITS
        {
            bail!("runtime.native_ingress ordinary gate exceeds semaphore capacity");
        }
        Ok(())
    }
}

impl Default for RpcIngressRuntimeConfig {
    fn default() -> Self {
        Self {
            worker_threads: default_worker_threads(),
            max_blocking_threads: default_max_blocking_threads(),
            ordinary_running: default_ordinary_running(),
            ordinary_waiting: default_ordinary_waiting(),
            control_worker_threads: default_control_worker_threads(),
            ordinary_request_max_bytes: default_ordinary_message_max_bytes(),
            ordinary_response_max_bytes: default_ordinary_message_max_bytes(),
            control_request_max_bytes: default_control_request_max_bytes(),
            control_response_max_bytes: default_ordinary_message_max_bytes(),
        }
    }
}

fn default_worker_threads() -> usize {
    8
}
fn default_max_blocking_threads() -> usize {
    64
}
fn default_ordinary_running() -> usize {
    8
}
fn default_ordinary_waiting() -> usize {
    8
}
fn default_control_worker_threads() -> usize {
    4
}
fn default_ordinary_message_max_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_control_request_max_bytes() -> usize {
    1024 * 1024
}

/// Worker-side settings resolved from the role's deployment inputs.
#[derive(Clone, Default)]
pub struct RuntimeMemoryConfig {
    pub headroom_bytes: Option<u64>,
    pub(crate) worker_layout: Option<WorkerMemoryLayout>,
}

#[derive(Clone)]
pub struct ObjectStorageConfig {
    pub retry_max_times: Option<usize>,
    pub retry_min_delay_ms: Option<u64>,
    pub retry_max_delay_ms: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub io_timeout_ms: Option<u64>,
    pub retry_log_summary_interval_ms: u64,
    pub retry_log_first_n: u32,
}

impl ObjectStorageConfig {
    /// The retry knobs this section contributes to filesystem resources.
    pub fn retry_settings(&self) -> novarocks_fs::ObjectStoreRetrySettings {
        novarocks_fs::ObjectStoreRetrySettings {
            retry_max_times: self.retry_max_times,
            retry_min_delay_ms: self.retry_min_delay_ms,
            retry_max_delay_ms: self.retry_max_delay_ms,
            timeout_ms: self.timeout_ms,
            io_timeout_ms: self.io_timeout_ms,
        }
    }
}

fn default_task_termination_timeout_ms() -> u64 {
    novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT.as_millis() as u64
}

fn default_exchange_receive_window_bytes() -> usize {
    DEFAULT_EXCHANGE_RECEIVE_WINDOW_BYTES
}

fn default_exchange_send_buffer_bytes() -> usize {
    DEFAULT_EXCHANGE_SEND_BUFFER_BYTES
}

fn default_partitioning_buffer_bytes() -> usize {
    DEFAULT_PARTITIONING_BUFFER_BYTES
}

fn default_exchange_transport_timeout_ms() -> u64 {
    duration_millis(ExchangeFlowLimits::default().transport_timeout())
}

fn default_mv_rewrite_index_reconciliation_interval_ms() -> u64 {
    600_000
}

fn default_catalog_prune_interval_ms() -> u64 {
    30_000
}

fn default_catalog_prune_rpc_timeout_ms() -> u64 {
    5_000
}

fn default_catalog_prune_max_inflight() -> usize {
    16
}

fn default_catalog_materialization_attempt_timeout_ms() -> u64 {
    10_000
}
fn default_catalog_materialization_retry_initial_backoff_ms() -> u64 {
    100
}
fn default_catalog_materialization_retry_max_backoff_ms() -> u64 {
    5_000
}
fn default_catalog_materialization_max_inflight() -> usize {
    64
}
fn default_catalog_bind_max_failed() -> usize {
    64
}
fn default_catalog_bind_failed_retention_ms() -> u64 {
    60_000
}
fn default_catalog_bind_transient_retry_cooldown_ms() -> u64 {
    1_000
}
fn default_catalog_bind_provider_max_concurrent() -> usize {
    4
}
fn default_catalog_bind_provider_min_interval_ms() -> u64 {
    0
}

fn default_query_control_pre_start_timeout_ms() -> u64 {
    30_000
}
fn default_query_control_task_update_rpc_timeout_ms() -> u64 {
    5_000
}
fn default_query_control_task_update_retry_error_duration_ms() -> u64 {
    30_000
}
fn default_query_control_task_update_retry_initial_backoff_ms() -> u64 {
    100
}
fn default_query_control_task_update_retry_max_backoff_ms() -> u64 {
    1_000
}

/// Every default below is read from the neutral type that owns the frozen
/// value, so a contract change moves the configuration default with it and the
/// number is never written down twice.
fn default_task_dispatch_create_permits() -> usize {
    DispatchBudget::DEFAULT.create_permits()
}

fn default_task_dispatch_update_permits() -> usize {
    DispatchBudget::DEFAULT.update_permits()
}

fn default_task_dispatch_lifecycle_permits() -> usize {
    DispatchBudget::DEFAULT.lifecycle_permits()
}

fn default_task_dispatch_control_permits() -> usize {
    DispatchBudget::DEFAULT.control_permits()
}

fn default_task_operation_max_batch_items() -> usize {
    CoordinatorTaskTransportBudget::DEFAULT.max_batch_items()
}

fn default_task_operation_batch_target_encoded_bytes() -> usize {
    CoordinatorTaskTransportBudget::DEFAULT.batch_target_encoded_bytes()
}

fn default_task_query_backend_max_queued_operations() -> usize {
    CoordinatorTaskTransportBudget::DEFAULT.max_query_backend_queued_operations()
}

fn default_task_query_backend_max_queued_bytes() -> usize {
    CoordinatorTaskTransportBudget::DEFAULT.max_query_backend_queued_bytes()
}

fn default_task_backend_max_queued_operations() -> usize {
    CoordinatorTaskTransportBudget::DEFAULT.max_backend_queued_operations()
}

fn default_task_backend_max_queued_bytes() -> usize {
    CoordinatorTaskTransportBudget::DEFAULT.max_backend_queued_bytes()
}

fn default_task_preparation_max_workers() -> usize {
    novarocks_worker::TaskPreparationLimits::default().workers()
}

fn default_task_operation_queue_residence_ms() -> u64 {
    duration_millis(CoordinatorTaskTransportBudget::DEFAULT.coordinator_queue_residence())
}

/// `OperationWaitCaps` exposes no accessor for either cap, so both defaults
/// come from the `MaxWait` constants its own `DEFAULT` is built from.
fn default_task_operation_create_wait_cap_ms() -> u64 {
    duration_millis(MaxWait::DEFAULT_CREATE)
}

fn default_task_operation_update_wait_cap_ms() -> u64 {
    duration_millis(MaxWait::DEFAULT_UPDATE)
}

fn default_participation_lease_min_ms() -> u64 {
    duration_millis(LeaseBounds::DEFAULT.min())
}

fn default_participation_lease_max_ms() -> u64 {
    duration_millis(LeaseBounds::DEFAULT.max())
}

/// How many times a lost status stream may be reopened from its cursors.
///
/// No neutral type owns this number: the protocol requires the budget to be
/// bounded without fixing its size, so the deployment owns it.
fn default_task_status_subscription_error_budget() -> u32 {
    DEFAULT_STATUS_SUBSCRIPTION_ERROR_BUDGET
}

fn duration_millis(value: Duration) -> u64 {
    u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
}

/// Validates the task protocol's configured budgets.
///
/// Every count and every duration must be positive, and every paired bound
/// must be ordered: a per-query bound cannot exceed its per-process total, a
/// descriptor cannot be larger than the batch that would carry it, the
/// process transport can retain one maximum ordinary and one maximum control
/// batch in both queue-side and encoded form, and a lease range cannot be
/// inverted.
fn validate_task_execution_config(runtime: &RuntimeConfig) -> Result<()> {
    let nonzero_counts = [
        (
            "runtime.task_dispatch_create_permits",
            runtime.task_dispatch_create_permits,
        ),
        (
            "runtime.task_dispatch_update_permits",
            runtime.task_dispatch_update_permits,
        ),
        (
            "runtime.task_dispatch_lifecycle_permits",
            runtime.task_dispatch_lifecycle_permits,
        ),
        (
            "runtime.task_dispatch_control_permits",
            runtime.task_dispatch_control_permits,
        ),
        (
            "runtime.task_operation_max_batch_items",
            runtime.task_operation_max_batch_items,
        ),
        (
            "runtime.task_operation_batch_target_encoded_bytes",
            runtime.task_operation_batch_target_encoded_bytes,
        ),
        (
            "runtime.task_query_backend_max_queued_operations",
            runtime.task_query_backend_max_queued_operations,
        ),
        (
            "runtime.task_query_backend_max_queued_bytes",
            runtime.task_query_backend_max_queued_bytes,
        ),
        (
            "runtime.task_backend_max_queued_operations",
            runtime.task_backend_max_queued_operations,
        ),
        (
            "runtime.task_backend_max_queued_bytes",
            runtime.task_backend_max_queued_bytes,
        ),
        (
            "runtime.task_preparation_max_workers",
            runtime.task_preparation_max_workers,
        ),
    ];
    for (field, value) in nonzero_counts {
        if value == 0 {
            bail!("{field} must be greater than 0");
        }
    }
    if runtime.task_operation_max_batch_items > CoordinatorTaskTransportBudget::MAX_BATCH_ITEMS {
        bail!(
            "runtime.task_operation_max_batch_items must be between 1 and {}",
            CoordinatorTaskTransportBudget::MAX_BATCH_ITEMS
        );
    }
    if runtime.task_status_subscription_error_budget == 0 {
        bail!("runtime.task_status_subscription_error_budget must be greater than 0");
    }
    let nonzero_durations = [
        (
            "runtime.task_operation_queue_residence_ms",
            runtime.task_operation_queue_residence_ms,
        ),
        (
            "runtime.task_operation_create_wait_cap_ms",
            runtime.task_operation_create_wait_cap_ms,
        ),
        (
            "runtime.task_operation_update_wait_cap_ms",
            runtime.task_operation_update_wait_cap_ms,
        ),
        (
            "runtime.participation_lease_min_ms",
            runtime.participation_lease_min_ms,
        ),
        (
            "runtime.participation_lease_max_ms",
            runtime.participation_lease_max_ms,
        ),
    ];
    for (field, value) in nonzero_durations {
        if value == 0 {
            bail!("{field} must be greater than 0");
        }
    }
    novarocks_worker::TaskPreparationLimits::try_new(runtime.task_preparation_max_workers)
        .map_err(|error| anyhow::anyhow!("invalid preparation limits: {error}"))?;
    if runtime.participation_lease_max_ms < runtime.participation_lease_min_ms {
        bail!(
            "runtime.participation_lease_max_ms must be at least runtime.participation_lease_min_ms"
        );
    }
    if runtime.task_query_backend_max_queued_operations > runtime.task_backend_max_queued_operations
    {
        bail!(
            "runtime.task_query_backend_max_queued_operations must not exceed runtime.task_backend_max_queued_operations"
        );
    }
    if runtime.task_query_backend_max_queued_bytes > runtime.task_backend_max_queued_bytes {
        bail!(
            "runtime.task_query_backend_max_queued_bytes must not exceed runtime.task_backend_max_queued_bytes"
        );
    }
    let transport = CoordinatorTaskTransportBudget::try_new(
        runtime.task_operation_max_batch_items,
        runtime.task_operation_batch_target_encoded_bytes,
        runtime.native_ingress.message_limits(),
        runtime.task_query_backend_max_queued_operations,
        runtime.task_query_backend_max_queued_bytes,
        runtime.task_backend_max_queued_operations,
        runtime.task_backend_max_queued_bytes,
        Duration::from_millis(runtime.task_operation_queue_residence_ms),
    )
    .ok_or_else(|| anyhow::anyhow!("invalid runtime task transport policy"))?;
    novarocks_coordinator::RequestWindows::for_transport(transport.into_codec())
        .map_err(|error| anyhow::anyhow!("runtime.task_backend_max_queued_bytes / runtime.task_query_backend_max_queued_bytes: {error}"))?;
    let wait_ceiling = duration_millis(MaxWait::MAX_REPRESENTABLE);
    if runtime.task_operation_create_wait_cap_ms > wait_ceiling
        || runtime.task_operation_update_wait_cap_ms > wait_ceiling
    {
        bail!("task operation wait caps must not exceed {wait_ceiling} ms");
    }
    let lease_ceiling = duration_millis(LeaseValidFor::MAX_REPRESENTABLE);
    if runtime.participation_lease_max_ms > lease_ceiling {
        bail!("runtime.participation_lease_max_ms must not exceed {lease_ceiling} ms");
    }
    Ok(())
}

fn validate_result_retained_config(runtime: &RuntimeConfig) -> Result<()> {
    novarocks_worker::WorkerResultRetainedLimits::try_new(
        runtime.result_retained_bytes_per_root,
        runtime.result_retained_bytes_per_process,
    )
    .map_err(anyhow::Error::msg)
    .context("validate result retained-byte limits")?;
    Ok(())
}

fn validate_root_producer_config(runtime: &RuntimeConfig) -> Result<()> {
    novarocks_native_adapter::root_result_session::RootProducerLimits::try_new(
        runtime.root_result_producer_threads,
        runtime.root_result_producer_positions,
        runtime.root_result_producer_stack_bytes,
    )
    .map_err(anyhow::Error::msg)
    .context("validate runtime root result producer limits")?;
    Ok(())
}

fn validate_query_control_config(runtime: &RuntimeConfig) -> Result<()> {
    let interval =
        std::time::Duration::from_millis(runtime.mv_rewrite_index_reconciliation_interval_ms);
    if interval.is_zero() || std::time::Instant::now().checked_add(interval).is_none() {
        bail!(
            "runtime.mv_rewrite_index_reconciliation_interval_ms must be positive and fit the monotonic clock"
        );
    }
    let nonzero_durations = [
        (
            "runtime.catalog_prune_interval_ms",
            runtime.catalog_prune_interval_ms,
        ),
        (
            "runtime.catalog_prune_rpc_timeout_ms",
            runtime.catalog_prune_rpc_timeout_ms,
        ),
        (
            "runtime.task_termination_timeout_ms",
            runtime.task_termination_timeout_ms,
        ),
        (
            "runtime.query_control_pre_start_timeout_ms",
            runtime.query_control_pre_start_timeout_ms,
        ),
        (
            "runtime.query_control_task_update_rpc_timeout_ms",
            runtime.query_control_task_update_rpc_timeout_ms,
        ),
        (
            "runtime.query_control_task_update_retry_error_duration_ms",
            runtime.query_control_task_update_retry_error_duration_ms,
        ),
        (
            "runtime.query_control_task_update_retry_initial_backoff_ms",
            runtime.query_control_task_update_retry_initial_backoff_ms,
        ),
        (
            "runtime.query_control_task_update_retry_max_backoff_ms",
            runtime.query_control_task_update_retry_max_backoff_ms,
        ),
    ];
    for (field, value) in nonzero_durations {
        if value == 0 {
            bail!("{field} must be greater than 0");
        }
    }
    if runtime.catalog_prune_max_inflight == 0 {
        bail!("runtime.catalog_prune_max_inflight must be greater than 0");
    }
    if runtime.catalog_materialization_max_inflight == 0
        || runtime.catalog_bind_max_failed == 0
        || runtime.catalog_bind_provider_max_concurrent == 0
    {
        bail!("catalog materialization and bind capacities must be greater than 0");
    }
    if runtime.catalog_materialization_attempt_timeout_ms == 0
        || runtime.catalog_materialization_retry_initial_backoff_ms == 0
        || runtime.catalog_materialization_retry_max_backoff_ms == 0
        || runtime.catalog_materialization_retry_initial_backoff_ms
            > runtime.catalog_materialization_retry_max_backoff_ms
        || runtime.catalog_bind_failed_retention_ms == 0
        || runtime.catalog_bind_transient_retry_cooldown_ms == 0
    {
        bail!(
            "catalog materialization and bind durations must be nonzero and retry initial must not exceed retry max"
        );
    }
    if runtime.query_control_task_update_retry_initial_backoff_ms
        > runtime.query_control_task_update_retry_max_backoff_ms
    {
        bail!(
            "runtime.query_control_task_update_retry_initial_backoff_ms must not exceed runtime.query_control_task_update_retry_max_backoff_ms"
        );
    }
    if runtime.query_control_task_update_rpc_timeout_ms
        > runtime.query_control_task_update_retry_error_duration_ms
    {
        bail!(
            "runtime.query_control_task_update_rpc_timeout_ms must not exceed runtime.query_control_task_update_retry_error_duration_ms"
        );
    }
    if runtime.query_control_task_update_retry_max_backoff_ms
        > runtime.query_control_task_update_retry_error_duration_ms
    {
        bail!(
            "runtime.query_control_task_update_retry_max_backoff_ms must not exceed runtime.query_control_task_update_retry_error_duration_ms"
        );
    }
    Ok(())
}

fn default_mem_limit() -> String {
    DEFAULT_MEM_LIMIT_SPEC.to_string()
}

fn default_be_mem_limit_bytes() -> u64 {
    0
}

fn default_optimizer_query_mem_limit_bytes() -> u64 {
    2 * 1024 * 1024 * 1024
}

fn default_connector_split_initial_dynamic_filter_wait_cap_ms() -> u64 {
    1_000
}

fn default_optimizer_effective_backend_count() -> u64 {
    0
}

fn default_local_exchange_buffer_mem_limit_per_driver() -> usize {
    128 * 1024 * 1024
}

fn default_local_exchange_max_buffered_rows() -> i64 {
    -1
}

fn default_operator_buffer_chunks() -> usize {
    8
}

fn default_result_retained_bytes_per_root() -> usize {
    16 * 1024 * 1024
}

fn default_result_retained_bytes_per_process() -> usize {
    usize::try_from(novarocks_worker::root_result_channel::ROOT_PROCESS_BYTES)
        .expect("the frozen Process capacity requires a 64-bit target")
}

fn default_pipeline_exec_thread_pool_thread_num() -> usize {
    0 // 0 means use CPU cores
}

fn default_root_result_producer_threads() -> usize {
    1
}

fn default_root_result_producer_positions() -> usize {
    // Both active and overlapping registrations for 320 client and 4 internal roots.
    648
}

fn default_root_result_producer_stack_bytes() -> usize {
    1024 * 1024
}

fn default_data_runtime_worker_threads() -> usize {
    0 // 0 means use CPU cores for global data runtime
}

fn default_data_runtime_max_blocking_threads() -> usize {
    64
}

fn default_scan_io_worker_threads() -> usize {
    0
}

fn default_scan_io_max_blocking_threads() -> usize {
    16
}

fn default_scan_range_process_window() -> usize {
    16
}

fn default_scan_range_source_window() -> usize {
    4
}

fn default_scan_range_queue_capacity() -> usize {
    128
}

fn default_prefetch_input_bytes_per_stream() -> usize {
    64 * 1024 * 1024
}

fn default_prefetch_max_candidates() -> usize {
    4
}

fn default_prefetch_pause_release_ms() -> u64 {
    500
}

fn default_prefetch_rearm_ms() -> u64 {
    500
}

fn default_prefetch_progress_bucket_ms() -> u64 {
    100
}

fn validate_scan_io_config(runtime: &RuntimeConfig) -> Result<()> {
    novarocks_worker::ScanPreparationConfig::try_new(
        runtime.prefetch_input_bytes_per_stream,
        runtime.prefetch_max_candidates,
        std::time::Duration::from_millis(runtime.prefetch_pause_release_ms),
        std::time::Duration::from_millis(runtime.prefetch_rearm_ms),
        std::time::Duration::from_millis(runtime.prefetch_progress_bucket_ms),
    )
    .map_err(|error| anyhow::anyhow!("runtime scan preparation: {error}"))?;
    anyhow::ensure!(
        runtime.scan_io_max_blocking_threads > 0,
        "runtime.scan_io_max_blocking_threads must be nonzero"
    );
    anyhow::ensure!(
        runtime.scan_range_process_window > 0
            && runtime.scan_range_source_window > 0
            && runtime.scan_range_queue_capacity > 0,
        "runtime scan range windows and queue capacity must be nonzero"
    );
    anyhow::ensure!(
        runtime.scan_range_source_window <= runtime.scan_range_process_window,
        "runtime scan range source window exceeds process window"
    );
    anyhow::ensure!(
        runtime.io_coalesce_read_max_buffer_size > 0,
        "runtime.io_coalesce_read_max_buffer_size must be nonzero"
    );
    anyhow::ensure!(
        runtime.io_coalesce_read_max_buffer_size <= usize::MAX as u64,
        "runtime.io_coalesce_read_max_buffer_size exceeds the addressable buffer size"
    );
    Ok(())
}

fn default_io_coalesce_read_enable() -> bool {
    true
}

fn default_io_coalesce_read_max_buffer_size() -> u64 {
    8 * 1024 * 1024 // aligned with StarRocks io_coalesce_read_max_buffer_size
}

fn default_io_coalesce_read_max_distance_size() -> u64 {
    1024 * 1024 // aligned with StarRocks io_coalesce_read_max_distance_size
}

fn default_profile_report_interval() -> i64 {
    30
}

fn default_table_schema_service_max_retries() -> usize {
    3
}

fn default_table_schema_service_cache_capacity() -> u64 {
    4_096
}

fn default_object_storage_retry_log_summary_interval_ms() -> u64 {
    30_000
}

fn default_object_storage_retry_log_first_n() -> u32 {
    3
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            task_termination_timeout_ms: default_task_termination_timeout_ms(),
            exchange_receive_window_bytes: default_exchange_receive_window_bytes(),
            exchange_send_buffer_bytes: default_exchange_send_buffer_bytes(),
            partitioning_buffer_bytes: default_partitioning_buffer_bytes(),
            exchange_transport_timeout_ms: default_exchange_transport_timeout_ms(),
            mv_rewrite_index_reconciliation_interval_ms:
                default_mv_rewrite_index_reconciliation_interval_ms(),
            catalog_prune_interval_ms: default_catalog_prune_interval_ms(),
            catalog_prune_rpc_timeout_ms: default_catalog_prune_rpc_timeout_ms(),
            catalog_prune_max_inflight: default_catalog_prune_max_inflight(),
            catalog_materialization_attempt_timeout_ms:
                default_catalog_materialization_attempt_timeout_ms(),
            catalog_materialization_retry_initial_backoff_ms:
                default_catalog_materialization_retry_initial_backoff_ms(),
            catalog_materialization_retry_max_backoff_ms:
                default_catalog_materialization_retry_max_backoff_ms(),
            catalog_materialization_max_inflight: default_catalog_materialization_max_inflight(),
            catalog_bind_max_failed: default_catalog_bind_max_failed(),
            catalog_bind_failed_retention_ms: default_catalog_bind_failed_retention_ms(),
            catalog_bind_transient_retry_cooldown_ms:
                default_catalog_bind_transient_retry_cooldown_ms(),
            catalog_bind_provider_max_concurrent: default_catalog_bind_provider_max_concurrent(),
            catalog_bind_provider_min_interval_ms: default_catalog_bind_provider_min_interval_ms(),
            query_control_pre_start_timeout_ms: default_query_control_pre_start_timeout_ms(),
            query_control_task_update_rpc_timeout_ms:
                default_query_control_task_update_rpc_timeout_ms(),
            query_control_task_update_retry_error_duration_ms:
                default_query_control_task_update_retry_error_duration_ms(),
            query_control_task_update_retry_initial_backoff_ms:
                default_query_control_task_update_retry_initial_backoff_ms(),
            query_control_task_update_retry_max_backoff_ms:
                default_query_control_task_update_retry_max_backoff_ms(),
            task_dispatch_create_permits: default_task_dispatch_create_permits(),
            task_dispatch_update_permits: default_task_dispatch_update_permits(),
            task_dispatch_lifecycle_permits: default_task_dispatch_lifecycle_permits(),
            task_dispatch_control_permits: default_task_dispatch_control_permits(),
            task_operation_max_batch_items: default_task_operation_max_batch_items(),
            task_operation_batch_target_encoded_bytes:
                default_task_operation_batch_target_encoded_bytes(),
            task_query_backend_max_queued_operations:
                default_task_query_backend_max_queued_operations(),
            task_query_backend_max_queued_bytes: default_task_query_backend_max_queued_bytes(),
            task_backend_max_queued_operations: default_task_backend_max_queued_operations(),
            task_backend_max_queued_bytes: default_task_backend_max_queued_bytes(),
            task_preparation_max_workers: default_task_preparation_max_workers(),
            task_operation_queue_residence_ms: default_task_operation_queue_residence_ms(),
            task_operation_create_wait_cap_ms: default_task_operation_create_wait_cap_ms(),
            task_operation_update_wait_cap_ms: default_task_operation_update_wait_cap_ms(),
            participation_lease_min_ms: default_participation_lease_min_ms(),
            participation_lease_max_ms: default_participation_lease_max_ms(),
            task_status_subscription_error_budget: default_task_status_subscription_error_budget(),
            result_retained_bytes_per_root: default_result_retained_bytes_per_root(),
            result_retained_bytes_per_process: default_result_retained_bytes_per_process(),
            mem_limit: default_mem_limit(),
            memory: RuntimeMemoryConfig::default(),
            be_mem_limit_bytes: default_be_mem_limit_bytes(),
            optimizer_query_mem_limit_bytes: default_optimizer_query_mem_limit_bytes(),
            coordinator_workload: CoordinatorWorkloadRuntimeConfig::default(),
            connector_split_initial_dynamic_filter_wait_cap_ms:
                default_connector_split_initial_dynamic_filter_wait_cap_ms(),
            optimizer_effective_backend_count: default_optimizer_effective_backend_count(),
            local_exchange_buffer_mem_limit_per_driver:
                default_local_exchange_buffer_mem_limit_per_driver(),
            local_exchange_max_buffered_rows: default_local_exchange_max_buffered_rows(),
            operator_buffer_chunks: default_operator_buffer_chunks(),
            io_coalesce_read_enable: default_io_coalesce_read_enable(),
            io_coalesce_read_max_buffer_size: default_io_coalesce_read_max_buffer_size(),
            io_coalesce_read_max_distance_size: default_io_coalesce_read_max_distance_size(),
            pipeline_exec_thread_pool_thread_num: default_pipeline_exec_thread_pool_thread_num(),
            root_result_producer_threads: default_root_result_producer_threads(),
            root_result_producer_positions: default_root_result_producer_positions(),
            root_result_producer_stack_bytes: default_root_result_producer_stack_bytes(),
            data_runtime_worker_threads: default_data_runtime_worker_threads(),
            data_runtime_max_blocking_threads: default_data_runtime_max_blocking_threads(),
            scan_io_worker_threads: default_scan_io_worker_threads(),
            scan_io_max_blocking_threads: default_scan_io_max_blocking_threads(),
            scan_range_process_window: default_scan_range_process_window(),
            scan_range_source_window: default_scan_range_source_window(),
            scan_range_queue_capacity: default_scan_range_queue_capacity(),
            prefetch_input_bytes_per_stream: default_prefetch_input_bytes_per_stream(),
            prefetch_max_candidates: default_prefetch_max_candidates(),
            prefetch_pause_release_ms: default_prefetch_pause_release_ms(),
            prefetch_rearm_ms: default_prefetch_rearm_ms(),
            prefetch_progress_bucket_ms: default_prefetch_progress_bucket_ms(),
            native_ingress: RpcIngressRuntimeConfig::default(),
            profile_report_interval: default_profile_report_interval(),
            table_schema_service_max_retries: default_table_schema_service_max_retries(),
            table_schema_service_cache_capacity: default_table_schema_service_cache_capacity(),
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            object_storage: ObjectStorageConfig::default(),
            cache: CacheConfig::default(),
            path_rewrite: PathRewriteConfig::default(),
            execution_services: ExecutionServicesConfig::default(),
        }
    }
}

impl Default for ObjectStorageConfig {
    fn default() -> Self {
        Self {
            retry_max_times: None,
            retry_min_delay_ms: None,
            retry_max_delay_ms: None,
            timeout_ms: None,
            io_timeout_ms: None,
            retry_log_summary_interval_ms: default_object_storage_retry_log_summary_interval_ms(),
            retry_log_first_n: default_object_storage_retry_log_first_n(),
        }
    }
}

#[derive(Clone, Default)]
pub struct PathRewriteConfig {
    pub enable: bool,
    pub from_prefix: String,
    pub to_prefix: String,
}

/// Execution-service resource boundaries (IW-1).
///
/// These knobs size the dedicated `sink_io` runtime and the async-sink queue.
/// Defaults add only a few (mostly idle) threads and do not change all-in-one
/// behavior. `metadata_io` and `commit` retain their existing runtime owners;
/// backend filesystem scans use the separately composed scan I/O runtime.
#[derive(Clone)]
pub struct ExecutionServicesConfig {
    /// Worker threads for the dedicated sink I/O runtime. 0 = min(4, cores).
    pub sink_io_worker_threads: usize,
    /// Max blocking threads for the dedicated sink I/O runtime.
    pub sink_io_max_blocking_threads: usize,
    /// Bounded queue capacity (chunks) for `AsyncSinkOperator` backpressure.
    pub async_sink_queue_capacity: usize,
}

fn default_sink_io_worker_threads() -> usize {
    0
}

fn default_sink_io_max_blocking_threads() -> usize {
    16
}

fn default_async_sink_queue_capacity() -> usize {
    8
}

impl Default for ExecutionServicesConfig {
    fn default() -> Self {
        Self {
            sink_io_worker_threads: default_sink_io_worker_threads(),
            sink_io_max_blocking_threads: default_sink_io_max_blocking_threads(),
            async_sink_queue_capacity: default_async_sink_queue_capacity(),
        }
    }
}

impl ExecutionServicesConfig {
    /// Resolve sink I/O worker threads; 0 means min(4, cores).
    pub fn actual_sink_io_worker_threads(&self) -> usize {
        if self.sink_io_worker_threads > 0 {
            self.sink_io_worker_threads
        } else {
            let cores = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1);
            cores.clamp(1, 4)
        }
    }
}

impl RuntimeConfig {
    /// Resolves the exchange structural limits without constructing a runtime.
    pub fn exchange_flow_limits(&self) -> Result<ExchangeFlowLimits> {
        let unit = novarocks_native_adapter::grantable_delivery_payload_bytes(
            self.native_ingress.ordinary_request_max_bytes,
        )
        .ok_or_else(|| {
            anyhow::anyhow!(
                "runtime.native_ingress.ordinary_request_max_bytes must exceed the exchange delivery envelope of {} bytes",
                novarocks_native_adapter::max_delivery_non_payload_bytes()
            )
        })?;
        ExchangeFlowLimits::try_new(
            self.exchange_receive_window_bytes,
            Duration::from_millis(self.exchange_transport_timeout_ms),
            unit,
        )
        .context("resolve runtime exchange flow limits")
    }

    pub fn effective_process_mem_limit_bytes(&self) -> Result<u64> {
        crate::memory_limit::resolve_starrocks_process_mem_limit_bytes(&self.mem_limit)
            .with_context(|| format!("resolve runtime.mem_limit '{}'", self.mem_limit))
    }

    pub fn effective_worker_memory_layout(&self) -> Result<WorkerMemoryLayout> {
        if let Some(layout) = self.memory.worker_layout {
            return Ok(layout);
        }
        Ok(WorkerMemoryLayout::with_cache_budget(
            self.effective_process_mem_limit_bytes()?,
            self.memory.headroom_bytes,
            None,
            self.cache.page_cache_capacity,
        )?)
    }

    pub fn effective_be_mem_limit_bytes(&self) -> Result<u64> {
        if self.be_mem_limit_bytes > 0 {
            return Ok(self.be_mem_limit_bytes);
        }
        self.effective_process_mem_limit_bytes()
    }

    pub fn effective_be_mem_limit_bytes_for_visible_memory(
        &self,
        visible_memory_bytes: u64,
    ) -> Result<u64> {
        if self.be_mem_limit_bytes > 0 {
            return Ok(self.be_mem_limit_bytes);
        }

        crate::memory_limit::resolve_starrocks_process_mem_limit_bytes_for_visible_memory(
            &self.mem_limit,
            visible_memory_bytes,
        )
        .with_context(|| format!("resolve runtime.mem_limit '{}'", self.mem_limit))
    }

    /// Get the actual number of executor threads.
    /// Returns CPU cores if configured as 0.
    pub fn actual_exec_threads(&self) -> usize {
        if self.pipeline_exec_thread_pool_thread_num > 0 {
            self.pipeline_exec_thread_pool_thread_num
        } else {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        }
    }

    /// Get the actual number of data-runtime worker threads.
    /// Returns CPU cores if configured as 0.
    pub fn actual_data_runtime_threads(&self) -> usize {
        if self.data_runtime_worker_threads > 0 {
            self.data_runtime_worker_threads
        } else {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        }
    }

    pub fn actual_scan_io_threads(&self) -> usize {
        if self.scan_io_worker_threads > 0 {
            self.scan_io_worker_threads
        } else {
            std::thread::available_parallelism()
                .map(|cores| cores.get().min(4))
                .unwrap_or(1)
        }
    }
}

#[derive(Clone)]
pub struct CacheConfig {
    /// Bytes reserved outside the query pool for exact file ranges.
    pub page_cache_capacity: u64,
    pub(crate) private_cache_budget: bool,
    pub datacache_enable: bool,
    pub datacache_disk_path: String,
    pub datacache_disk_size: u64,
    pub datacache_block_size: u64,
    pub datacache_checksum_enable: bool,
    pub datacache_direct_io_enable: bool,
    pub datacache_io_align_unit_size: u64,
}

fn default_datacache_enable() -> bool {
    false
}

fn default_datacache_disk_path() -> String {
    "/tmp/novarocks_datacache".to_string()
}

fn default_datacache_disk_size() -> u64 {
    0
}

fn default_datacache_block_size() -> u64 {
    1024 * 1024
}

fn default_datacache_checksum_enable() -> bool {
    true
}

fn default_datacache_direct_io_enable() -> bool {
    false
}

fn default_datacache_io_align_unit_size() -> u64 {
    4096
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            page_cache_capacity: 0,
            private_cache_budget: false,
            datacache_enable: default_datacache_enable(),
            datacache_disk_path: default_datacache_disk_path(),
            datacache_disk_size: default_datacache_disk_size(),
            datacache_block_size: default_datacache_block_size(),
            datacache_checksum_enable: default_datacache_checksum_enable(),
            datacache_direct_io_enable: default_datacache_direct_io_enable(),
            datacache_io_align_unit_size: default_datacache_io_align_unit_size(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ClusterConfig, ClusterRole, CoordinatorTaskTransportBudget, DEFAULT_MEM_LIMIT_SPEC,
        DispatchBudget, LeaseBounds, LeaseValidFor, MaxWait, RpcIngressRuntimeConfig,
        RuntimeConfig, validate_query_control_config, validate_result_retained_config,
        validate_root_producer_config, validate_task_execution_config,
    };

    #[test]
    fn worker_memory_defaults_use_the_existing_process_bound() {
        let runtime = RuntimeConfig::default();
        let bound = runtime.effective_process_mem_limit_bytes().unwrap();
        let layout = runtime.effective_worker_memory_layout().unwrap();
        let thirty_percent = (u128::from(bound) * 30 / 100) as u64;

        assert_eq!(layout.process_bound_bytes(), bound);
        assert_eq!(layout.headroom_bytes(), thirty_percent);
        assert_eq!(layout.node_query_limit_bytes().get(), thirty_percent);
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
        let envelope = novarocks_native_adapter::max_delivery_non_payload_bytes();
        assert_eq!(
            resolved.max_unit_payload_bytes(),
            novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
                - envelope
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
        let error = runtime
            .exchange_flow_limits()
            .expect_err("the envelope must fit inside the request limit")
            .to_string();
        assert!(
            error.contains("runtime.native_ingress.ordinary_request_max_bytes"),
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
        assert_eq!(runtime.catalog_bind_provider_max_concurrent, 4);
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
    fn task_execution_config_uses_frozen_wire_and_server_queue_policy() {
        let runtime = RuntimeConfig::default();
        let frozen = CoordinatorTaskTransportBudget::DEFAULT;

        assert_eq!(
            runtime.task_dispatch_create_permits,
            DispatchBudget::DEFAULT.create_permits()
        );
        assert_eq!(
            runtime.task_dispatch_update_permits,
            DispatchBudget::DEFAULT.update_permits()
        );
        assert_eq!(
            runtime.task_dispatch_lifecycle_permits,
            DispatchBudget::DEFAULT.lifecycle_permits()
        );
        assert_eq!(
            runtime.task_dispatch_control_permits,
            DispatchBudget::DEFAULT.control_permits()
        );
        assert_eq!(
            runtime.task_operation_max_batch_items,
            frozen.max_batch_items()
        );
        assert_eq!(
            runtime.task_operation_batch_target_encoded_bytes,
            frozen.batch_target_encoded_bytes()
        );
        assert_eq!(
            runtime.task_query_backend_max_queued_operations,
            frozen.max_query_backend_queued_operations()
        );
        assert_eq!(
            runtime.task_query_backend_max_queued_bytes,
            frozen.max_query_backend_queued_bytes()
        );
        assert_eq!(
            runtime.task_backend_max_queued_operations,
            frozen.max_backend_queued_operations()
        );
        assert_eq!(runtime.task_backend_max_queued_bytes, 512 * 1024 * 1024);
        assert_eq!(
            runtime.task_operation_queue_residence_ms,
            frozen.coordinator_queue_residence().as_millis() as u64
        );
        assert_eq!(
            runtime.task_operation_create_wait_cap_ms,
            MaxWait::DEFAULT_CREATE.as_millis() as u64
        );
        assert_eq!(
            runtime.task_operation_update_wait_cap_ms,
            MaxWait::DEFAULT_UPDATE.as_millis() as u64
        );
        assert_eq!(
            runtime.participation_lease_min_ms,
            LeaseBounds::DEFAULT.min().as_millis() as u64
        );
        assert_eq!(
            runtime.participation_lease_max_ms,
            LeaseBounds::DEFAULT.max().as_millis() as u64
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
        let cases: [(&str, fn(&mut RuntimeConfig)); 17] = [
            ("task_dispatch_create_permits", |runtime| {
                runtime.task_dispatch_create_permits = 0;
            }),
            ("task_dispatch_update_permits", |runtime| {
                runtime.task_dispatch_update_permits = 0;
            }),
            ("task_dispatch_lifecycle_permits", |runtime| {
                runtime.task_dispatch_lifecycle_permits = 0;
            }),
            ("task_dispatch_control_permits", |runtime| {
                runtime.task_dispatch_control_permits = 0;
            }),
            ("task_operation_max_batch_items", |runtime| {
                runtime.task_operation_max_batch_items = 0;
            }),
            ("task_operation_batch_target_encoded_bytes", |runtime| {
                runtime.task_operation_batch_target_encoded_bytes = 0;
            }),
            ("task_query_backend_max_queued_operations", |runtime| {
                runtime.task_query_backend_max_queued_operations = 0;
            }),
            ("task_query_backend_max_queued_bytes", |runtime| {
                runtime.task_query_backend_max_queued_bytes = 0;
            }),
            ("task_backend_max_queued_operations", |runtime| {
                runtime.task_backend_max_queued_operations = 0;
            }),
            ("task_backend_max_queued_bytes", |runtime| {
                runtime.task_backend_max_queued_bytes = 0;
            }),
            ("task_preparation_max_workers", |runtime| {
                runtime.task_preparation_max_workers = 0;
            }),
            ("task_status_subscription_error_budget", |runtime| {
                runtime.task_status_subscription_error_budget = 0;
            }),
            ("task_operation_queue_residence_ms", |runtime| {
                runtime.task_operation_queue_residence_ms = 0;
            }),
            ("task_operation_create_wait_cap_ms", |runtime| {
                runtime.task_operation_create_wait_cap_ms = 0;
            }),
            ("task_operation_update_wait_cap_ms", |runtime| {
                runtime.task_operation_update_wait_cap_ms = 0;
            }),
            ("participation_lease_min_ms", |runtime| {
                runtime.participation_lease_min_ms = 0;
            }),
            ("participation_lease_max_ms", |runtime| {
                runtime.participation_lease_max_ms = 0;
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
    #[expect(
        clippy::type_complexity,
        reason = "The table-driven validation fixture keeps each inverted pair explicit."
    )]
    fn task_execution_config_rejects_inverted_bounds() {
        let cases: [(&str, fn(&mut RuntimeConfig)); 6] = [
            ("participation_lease_max_ms", |runtime| {
                runtime.participation_lease_min_ms = 30_000;
                runtime.participation_lease_max_ms = 29_999;
            }),
            ("task_query_backend_max_queued_bytes", |runtime| {
                runtime.task_query_backend_max_queued_bytes =
                    runtime.native_ingress.ordinary_request_max_bytes;
            }),
            ("task_query_backend_max_queued_operations", |runtime| {
                runtime.task_backend_max_queued_operations =
                    runtime.task_query_backend_max_queued_operations - 1;
            }),
            ("task_backend_max_queued_operations", |runtime| {
                runtime.task_query_backend_max_queued_operations =
                    runtime.task_operation_max_batch_items;
                runtime.task_backend_max_queued_operations =
                    runtime.task_operation_max_batch_items - 1;
            }),
            ("task_backend_max_queued_bytes", |runtime| {
                runtime.task_query_backend_max_queued_bytes =
                    runtime.task_operation_batch_target_encoded_bytes;
                runtime.task_backend_max_queued_bytes =
                    runtime.task_operation_batch_target_encoded_bytes * 4 - 1;
            }),
            ("participation_lease_max_ms", |runtime| {
                runtime.participation_lease_max_ms =
                    (LeaseValidFor::MAX_REPRESENTABLE.as_millis() as u64) + 1;
            }),
        ];

        for (field, mutate) in cases {
            let mut runtime = RuntimeConfig::default();
            mutate(&mut runtime);
            let error = validate_task_execution_config(&runtime)
                .expect_err("an inverted task-protocol bound must be rejected");
            assert!(
                error.to_string().contains(field),
                "error must identify {field}: {error}"
            );
        }
    }

    #[test]
    fn catalog_materialization_config_rejects_invalid_bounds() {
        let runtime = RuntimeConfig {
            catalog_materialization_retry_initial_backoff_ms: 5_001,
            ..RuntimeConfig::default()
        };
        assert!(validate_query_control_config(&runtime).is_err());

        let runtime = RuntimeConfig {
            catalog_bind_provider_max_concurrent: 0,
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
        let error = validate_query_control_config(&runtime)
            .expect_err("initial backoff above max must fail");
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
            novarocks_native_adapter::rpc_server::RpcIngressConfig::default()
        );
        defaults.validate().expect("default RPC ingress capacity");
    }

    #[test]
    fn rpc_ingress_capacity_rejects_invalid_relations_and_overflow() {
        let mut cfg = RpcIngressRuntimeConfig::default();
        cfg.ordinary_running = cfg.max_blocking_threads + 1;
        assert!(
            cfg.validate()
                .unwrap_err()
                .to_string()
                .contains("ordinary_running")
        );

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
            ordinary_waiting: usize::MAX,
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
}

#[cfg(test)]
mod statement_startup_load_tests {
    use super::*;

    #[test]
    fn fe_application_load_accepts_257_and_rejects_zero_concurrency() {
        let mut config = NovaRocksConfig::default();
        config.cluster.role = ClusterRole::Coordinator;
        config.runtime.coordinator_workload.concurrency_limit = 257;
        validate_application_configuration(&config).expect("supported FE policy");
        config.runtime.coordinator_workload.concurrency_limit = 0;
        assert!(validate_application_configuration(&config).is_err());
    }

    #[test]
    fn backend_load_does_not_apply_coordinator_workload_policy() {
        let mut config = NovaRocksConfig::default();
        config.cluster.role = ClusterRole::Worker;
        config.runtime.coordinator_workload.concurrency_limit = 257;
        validate_application_configuration(&config)
            .expect("BE load does not apply the coordinator workload policy");
    }
}
