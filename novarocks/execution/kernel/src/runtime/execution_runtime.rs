use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

pub use crate::exec::pipeline::global_driver_executor::DriverActivitySnapshot;
use crate::exec::pipeline::global_driver_executor::GlobalDriverExecutor;
use crate::runtime::exchange::ExecutionExchangeRegistry;
use crate::runtime::execution_services::ExecutionServices;
use crate::runtime::function_set::SealedExecutionFunctionSet;
use crate::runtime::mem_tracker::{MemTracker, process_mem_tracker};
use crate::runtime::node_memory::NodeMemory;
use crate::runtime::task::io::exchange_retained_payload::ExchangeSendBuffer;
use crate::runtime::task::io::exchange_stream_sender::ExchangeUnitSendScheduler;
#[cfg(test)]
use novarocks_memory::MemoryAuthority;
use novarocks_memory::{LocalMemoryManager, lane::LaneShards};

/// Production driver turn duration, shared by every execution worker.
pub const DEFAULT_DRIVER_TIME_SLICE: Duration = Duration::from_millis(10);

pub const DEFAULT_EXCHANGE_RECEIVE_WINDOW_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_EXCHANGE_SEND_BUFFER_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_PARTITIONING_BUFFER_BYTES: usize = 32 * 1024 * 1024;

/// Frozen process-local settings used to construct one execution runtime.
///
/// Application composition resolves configuration defaults before creating this
/// value. Execution code never performs application configuration lookup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionRuntimeConfig {
    pub driver_threads: usize,
    pub driver_time_slice: Duration,
    pub exchange_send_buffer_bytes: usize,
    /// Soft buffer budget apportioned among the destinations of an output.
    pub partitioning_buffer_bytes: usize,
    pub operator_buffer_chunks: usize,
    pub local_exchange_buffer_mem_limit_per_driver: usize,
    pub local_exchange_max_buffered_rows: i64,
    pub runtime_filter_scan_wait_time_ms_override: Option<i64>,
    pub runtime_filter_wait_timeout_ms_override: Option<i64>,
    pub sink_io_worker_threads: usize,
    pub sink_io_max_blocking_threads: usize,
}

impl ExecutionRuntimeConfig {
    pub fn validate(&self) -> Result<(), ExecutionRuntimeConfigError> {
        for (name, value) in [
            ("driver_threads", self.driver_threads),
            (
                "exchange_send_buffer_bytes",
                self.exchange_send_buffer_bytes,
            ),
            ("partitioning_buffer_bytes", self.partitioning_buffer_bytes),
            ("operator_buffer_chunks", self.operator_buffer_chunks),
            (
                "local_exchange_buffer_mem_limit_per_driver",
                self.local_exchange_buffer_mem_limit_per_driver,
            ),
            ("sink_io_worker_threads", self.sink_io_worker_threads),
            (
                "sink_io_max_blocking_threads",
                self.sink_io_max_blocking_threads,
            ),
        ] {
            if value == 0 {
                return Err(ExecutionRuntimeConfigError::invalid_field(name));
            }
        }
        if self.local_exchange_max_buffered_rows == 0 {
            return Err(ExecutionRuntimeConfigError::invalid_field(
                "local_exchange_max_buffered_rows",
            ));
        }
        Ok(())
    }
}

/// Validated exchange limits supplied by application composition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeFlowLimits {
    receive_window_bytes: NonZeroUsize,
    transport_timeout: Duration,
    max_unit_payload_bytes: NonZeroUsize,
}

impl ExchangeFlowLimits {
    pub fn try_new(
        receive_window_bytes: usize,
        transport_timeout: Duration,
        max_unit_payload_bytes: NonZeroUsize,
    ) -> Result<Self, ExecutionRuntimeConfigError> {
        let receive_window_bytes = NonZeroUsize::new(receive_window_bytes).ok_or_else(|| {
            ExecutionRuntimeConfigError::invalid_field("exchange_receive_window_bytes")
        })?;
        if transport_timeout.is_zero() {
            return Err(ExecutionRuntimeConfigError::invalid_field(
                "exchange_transport_timeout_ms",
            ));
        }
        Ok(Self {
            receive_window_bytes,
            transport_timeout,
            max_unit_payload_bytes,
        })
    }

    /// Wire payload bytes in one receive instance's outstanding credit window.
    pub const fn receive_window_bytes(self) -> usize {
        self.receive_window_bytes.get()
    }

    pub const fn transport_timeout(self) -> Duration {
        self.transport_timeout
    }

    /// Wire upper bound on one exchange unit payload. This is not a memory budget.
    pub const fn max_unit_payload_bytes(self) -> usize {
        self.max_unit_payload_bytes.get()
    }
}

impl Default for ExchangeFlowLimits {
    fn default() -> Self {
        Self::try_new(
            DEFAULT_EXCHANGE_RECEIVE_WINDOW_BYTES,
            Duration::from_secs(30),
            NonZeroUsize::new(
                novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
            )
            .expect("the default exchange unit payload bound is nonzero"),
        )
        .expect("exchange flow defaults must be valid")
    }
}

/// Process-local runtime supplied and owned by application composition.
///
/// Scheduler and I/O executor implementations are installed in the runtime in
/// the dependency-ceiling wave. Keeping construction here makes the ownership
/// boundary explicit before those implementations move into this crate.
#[derive(Clone)]
pub struct ExecutionRuntime {
    // One health owner follows this application runtime and all of its clones.
    execution_health: Arc<crate::runtime::execution_health::ExecutionHealth>,
    config: ExecutionRuntimeConfig,
    exchange_flow_limits: ExchangeFlowLimits,
    function_set: Arc<SealedExecutionFunctionSet>,
    memory: ExecutionMemory,
    node_memory: Arc<NodeMemory>,
    services: Arc<ExecutionServices>,
    mem_root: Arc<MemTracker>,
    exchange_registry: Arc<ExecutionExchangeRegistry>,
    driver_executor: Arc<GlobalDriverExecutor>,
    exchange_unit_scheduler: Arc<ExchangeUnitSendScheduler>,
    exchange_send_buffer_total: Arc<AtomicUsize>,
}

#[derive(Clone)]
enum ExecutionMemory {
    Worker(Arc<LocalMemoryManager>),
    #[cfg(test)]
    Fixture(Arc<MemoryAuthority>),
}

impl ExecutionMemory {
    fn create_service_observation(&self) -> LaneShards {
        match self {
            Self::Worker(manager) => manager.create_service_observation(),
            #[cfg(test)]
            Self::Fixture(authority) => authority.root().create_lane_shards(),
        }
    }
}

/// A real, small memory authority for tests that need to build an
/// [`ExecutionRuntime`].
///
/// Tests get the production type rather than a stub: the authority is the
/// thing under test in W2A, and a stub would let a wiring mistake pass.
#[cfg(test)]
pub(crate) fn test_memory_authority() -> Arc<MemoryAuthority> {
    const BOUND: u64 = 64 * 1024 * 1024;
    Arc::new(
        MemoryAuthority::new(novarocks_memory::AuthorityConfig::new(
            BOUND,
            BOUND - BOUND / 4,
            BOUND / 4,
        ))
        .expect("the test partition must be valid"),
    )
}

impl ExecutionRuntime {
    #[cfg(test)]
    pub fn new(
        config: ExecutionRuntimeConfig,
        function_set: Arc<SealedExecutionFunctionSet>,
        memory_authority: Arc<MemoryAuthority>,
    ) -> Result<Self, ExecutionRuntimeConfigError> {
        Self::new_with_exchange_flow_limits(
            config,
            function_set,
            memory_authority,
            ExchangeFlowLimits::default(),
        )
    }

    #[cfg(test)]
    pub fn new_with_exchange_flow_limits(
        config: ExecutionRuntimeConfig,
        function_set: Arc<SealedExecutionFunctionSet>,
        memory_authority: Arc<MemoryAuthority>,
        exchange_flow_limits: ExchangeFlowLimits,
    ) -> Result<Self, ExecutionRuntimeConfigError> {
        Self::assemble(
            config,
            function_set,
            ExecutionMemory::Fixture(memory_authority),
            exchange_flow_limits,
        )
    }

    pub fn new_worker(
        config: ExecutionRuntimeConfig,
        function_set: Arc<SealedExecutionFunctionSet>,
        memory: Arc<LocalMemoryManager>,
        exchange_flow_limits: ExchangeFlowLimits,
    ) -> Result<Self, ExecutionRuntimeConfigError> {
        Self::assemble(
            config,
            function_set,
            ExecutionMemory::Worker(memory),
            exchange_flow_limits,
        )
    }

    fn assemble(
        config: ExecutionRuntimeConfig,
        function_set: Arc<SealedExecutionFunctionSet>,
        memory: ExecutionMemory,
        exchange_flow_limits: ExchangeFlowLimits,
    ) -> Result<Self, ExecutionRuntimeConfigError> {
        config.validate()?;
        let services =
            ExecutionServices::new(&config).map_err(ExecutionRuntimeConfigError::runtime)?;
        let driver_executor = Arc::new(GlobalDriverExecutor::with_queue_observation(
            config.driver_threads,
            Some(memory.create_service_observation()),
        ));
        let peer_calls = usize::try_from(
            novarocks_execution_types::result_support::ResultSupportGeometry::V1
                .transport_exchange_inflight_per_peer,
        )
        .map_err(|error| ExecutionRuntimeConfigError::runtime(error.to_string()))?;
        let exchange_scheduler_observation = memory.create_service_observation();
        let exchange_unit_scheduler = exchange_scheduler_observation
            .run(|| {
                ExchangeUnitSendScheduler::try_new(
                    peer_calls,
                    exchange_flow_limits.max_unit_payload_bytes(),
                    Some(exchange_scheduler_observation.clone()),
                )
            })
            .map_err(|error| ExecutionRuntimeConfigError::runtime(error.to_string()))?;
        let exchange_directory_observation = memory.create_service_observation();
        Ok(Self {
            execution_health: Arc::new(crate::runtime::execution_health::ExecutionHealth::default()),
            config,
            exchange_flow_limits,
            function_set,
            node_memory: Arc::new(NodeMemory::new()),
            memory,
            services: Arc::new(services),
            // The execution runtime owns a named branch of the process
            // hierarchy, never a second root: a disconnected root makes every
            // charge under it invisible to the process memory boundary.
            mem_root: MemTracker::new_child("execution", &process_mem_tracker()),
            exchange_registry: Arc::new(ExecutionExchangeRegistry::with_directory_observation(
                exchange_flow_limits,
                Some(exchange_directory_observation),
            )),
            driver_executor,
            exchange_unit_scheduler,
            exchange_send_buffer_total: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn execution_health(&self) -> Arc<crate::runtime::execution_health::ExecutionHealth> {
        Arc::clone(&self.execution_health)
    }

    pub const fn config(&self) -> &ExecutionRuntimeConfig {
        &self.config
    }

    pub const fn exchange_flow_limits(&self) -> ExchangeFlowLimits {
        self.exchange_flow_limits
    }

    pub fn function_set(&self) -> &Arc<SealedExecutionFunctionSet> {
        &self.function_set
    }

    pub fn function_catalog(&self) -> &Arc<novarocks_functions::EngineFunctionCatalog> {
        self.function_set.catalog()
    }

    pub fn services(&self) -> &ExecutionServices {
        &self.services
    }

    pub fn mem_root(&self) -> Arc<MemTracker> {
        Arc::clone(&self.mem_root)
    }

    /// Returns the legacy funding authority installed by this fixture.
    #[cfg(test)]
    pub fn memory_authority(&self) -> &Arc<MemoryAuthority> {
        self.fixture_authority()
            .expect("only fixture runtimes own the legacy funding authority")
    }

    #[cfg(test)]
    pub(crate) fn fixture_authority(&self) -> Option<&Arc<MemoryAuthority>> {
        match &self.memory {
            #[cfg(test)]
            ExecutionMemory::Fixture(authority) => Some(authority),
            ExecutionMemory::Worker(_) => None,
        }
    }

    pub fn create_service_observation(&self) -> LaneShards {
        self.memory.create_service_observation()
    }

    pub fn driver_activity(&self) -> DriverActivitySnapshot {
        self.driver_executor.activity_snapshot()
    }

    pub fn node_memory(&self) -> &Arc<NodeMemory> {
        &self.node_memory
    }

    pub fn exchange_registry(&self) -> Arc<ExecutionExchangeRegistry> {
        Arc::clone(&self.exchange_registry)
    }

    pub(crate) fn driver_executor(&self) -> Arc<GlobalDriverExecutor> {
        Arc::clone(&self.driver_executor)
    }

    /// Reconsider the parked drivers that share this exact Participation clock.
    pub fn query_deadline_shortened(
        &self,
        clock: &crate::runtime::query_options::InstalledQueryDeadline,
    ) {
        self.driver_executor.query_deadline_shortened(clock);
    }

    /// Stop accepting driver work and wait a bounded time for driver scheduling
    /// threads to join. A reaper retains join ownership after a timeout.
    /// Application shutdown invokes this before releasing the runtime owner.
    pub fn shutdown_driver_execution(&self) -> crate::runtime::task::ExecutionResult<()> {
        self.driver_executor.shutdown()
    }

    /// Seal sink actor admission before waiting for actual future/capture exit.
    /// A deadline only stops this wait; live actors retain their own responsibility.
    pub fn shutdown_sink_io(&self) -> crate::runtime::task::ExecutionResult<()> {
        let io = self.services.sink_io();
        io.close_admission();
        io.wait_live_exit(crate::exec::pipeline::global_driver_executor::DEFAULT_SHUTDOWN_TIMEOUT)
            .map_err(Into::into)
    }

    pub fn exchange_unit_scheduler(&self) -> Arc<ExchangeUnitSendScheduler> {
        Arc::clone(&self.exchange_unit_scheduler)
    }

    pub(crate) fn new_exchange_send_buffer(&self) -> Arc<ExchangeSendBuffer> {
        Arc::new(ExchangeSendBuffer::new(
            self.config.exchange_send_buffer_bytes,
            self.exchange_send_buffer_total.clone(),
        ))
    }

    /// Process observation across output buffers. Each output admits against its own ledger.
    pub fn exchange_send_buffer_retained_bytes(&self) -> usize {
        self.exchange_send_buffer_total.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
pub(crate) fn test_execution_function_set() -> Arc<SealedExecutionFunctionSet> {
    crate::runtime::function_set::test_builtin_execution_function_set()
}

#[cfg(test)]
pub(crate) fn test_execution_runtime() -> Arc<ExecutionRuntime> {
    test_execution_runtime_with_functions(test_execution_function_set())
}

#[cfg(test)]
pub(crate) fn test_execution_runtime_with_functions(
    functions: Arc<SealedExecutionFunctionSet>,
) -> Arc<ExecutionRuntime> {
    test_runtime_with_functions_and_slice(functions, DEFAULT_DRIVER_TIME_SLICE)
}

#[cfg(test)]
pub(crate) fn test_execution_runtime_with_slice(slice: Duration) -> Arc<ExecutionRuntime> {
    test_runtime_with_functions_and_slice(test_execution_function_set(), slice)
}

#[cfg(test)]
fn test_runtime_with_functions_and_slice(
    functions: Arc<SealedExecutionFunctionSet>,
    driver_time_slice: Duration,
) -> Arc<ExecutionRuntime> {
    Arc::new(
        ExecutionRuntime::new(
            test_execution_config(driver_time_slice),
            functions,
            test_memory_authority(),
        )
        .expect("test execution runtime"),
    )
}

#[cfg(any(test, novarocks_dev_controls))]
fn test_execution_config(driver_time_slice: Duration) -> ExecutionRuntimeConfig {
    ExecutionRuntimeConfig {
        driver_threads: 1,
        driver_time_slice,
        exchange_send_buffer_bytes: DEFAULT_EXCHANGE_SEND_BUFFER_BYTES,
        partitioning_buffer_bytes:
            crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
        operator_buffer_chunks: 1,
        local_exchange_buffer_mem_limit_per_driver: 1024,
        local_exchange_max_buffered_rows: 1024,
        runtime_filter_scan_wait_time_ms_override: None,
        runtime_filter_wait_timeout_ms_override: None,
        sink_io_worker_threads: 1,
        sink_io_max_blocking_threads: 1,
    }
}

/// Construct the ordinary Worker memory owner for provider-free components.
#[cfg(any(test, novarocks_dev_controls))]
pub(crate) fn component_worker_runtime(
    functions: Arc<SealedExecutionFunctionSet>,
) -> (
    Arc<ExecutionRuntime>,
    Arc<LocalMemoryManager>,
    crate::runtime::node_memory::PoolNotificationPump,
) {
    const PROCESS_BOUND: u64 = 64 * 1024 * 1024;
    let memory = Arc::new(
        LocalMemoryManager::for_worker(PROCESS_BOUND, PROCESS_BOUND / 4, PROCESS_BOUND / 4)
            .expect("component Worker memory layout"),
    );
    let pool = memory.pool_handle().expect("component Worker memory pool");
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            test_execution_config(DEFAULT_DRIVER_TIME_SLICE),
            functions,
            Arc::clone(&memory),
            ExchangeFlowLimits::default(),
        )
        .expect("component execution runtime"),
    );
    let pump = runtime
        .node_memory()
        .attach_pool(pool)
        .expect("component memory notification");
    (runtime, memory, pump)
}

impl fmt::Debug for ExecutionRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExecutionRuntime")
            .field("config", &self.config)
            .field("exchange_flow_limits", &self.exchange_flow_limits)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionRuntimeConfigError {
    message: String,
}

impl ExecutionRuntimeConfigError {
    fn invalid_field(field: &'static str) -> Self {
        Self {
            message: format!("{field} must be non-zero"),
        }
    }

    fn runtime(message: String) -> Self {
        Self { message }
    }
}

impl fmt::Display for ExecutionRuntimeConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "execution runtime configuration error: {}",
            self.message
        )
    }
}

impl std::error::Error for ExecutionRuntimeConfigError {}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::thread;
    use std::time::{Duration, Instant};

    use super::{
        ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig, test_execution_function_set,
    };

    fn unit_bound() -> NonZeroUsize {
        NonZeroUsize::new(
            novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
        )
        .expect("default unit bound")
    }

    fn wait_until(timeout: Duration, predicate: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if predicate() {
                return true;
            }
            thread::yield_now();
        }
        predicate()
    }

    fn config() -> ExecutionRuntimeConfig {
        ExecutionRuntimeConfig {
            driver_threads: 1,
            driver_time_slice: crate::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
            exchange_send_buffer_bytes: 1,
            partitioning_buffer_bytes:
                crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
            operator_buffer_chunks: 1,
            local_exchange_buffer_mem_limit_per_driver: 1,
            local_exchange_max_buffered_rows: 1,
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            sink_io_worker_threads: 1,
            sink_io_max_blocking_threads: 1,
        }
    }

    #[test]
    fn exchange_flow_limits_preserve_explicit_values() {
        let limits = ExchangeFlowLimits::try_new(4096, Duration::from_millis(71), unit_bound())
            .expect("a positive receive byte window is valid");
        assert_eq!(limits.receive_window_bytes(), 4096);
        assert_eq!(limits.transport_timeout(), Duration::from_millis(71));

        let runtime = ExecutionRuntime::new_with_exchange_flow_limits(
            config(),
            test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_authority(),
            limits,
        )
        .expect("explicit exchange limits construct a runtime");
        assert_eq!(runtime.exchange_flow_limits(), limits);
        assert_eq!(
            runtime.exchange_unit_scheduler().max_unit_bytes(),
            limits.max_unit_payload_bytes()
        );
    }

    #[test]
    fn exchange_flow_limits_refuse_zero_window_or_timeout() {
        for (window, timeout_ms, field) in [
            (0, 71, "exchange_receive_window_bytes"),
            (4096, 0, "exchange_transport_timeout_ms"),
        ] {
            let error = ExchangeFlowLimits::try_new(
                window,
                Duration::from_millis(timeout_ms),
                unit_bound(),
            )
            .expect_err("an impossible progress resource must be refused");
            assert!(error.to_string().contains(field), "{error}");
        }
    }

    #[test]
    fn rejects_zero_capacity_before_runtime_construction() {
        let mut config = config();
        config.exchange_send_buffer_bytes = 0;
        let error = ExecutionRuntime::new(
            config,
            test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_authority(),
        )
        .expect_err("zero queue must be rejected");
        assert_eq!(
            error.to_string(),
            "execution runtime configuration error: exchange_send_buffer_bytes must be non-zero"
        );
    }

    #[test]
    fn retains_frozen_composition_settings() {
        let config = config();
        let runtime = ExecutionRuntime::new(
            config.clone(),
            test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_authority(),
        )
        .expect("valid runtime config");
        assert_eq!(runtime.config(), &config);
        assert_eq!(
            runtime.exchange_flow_limits(),
            ExchangeFlowLimits::default()
        );
    }

    #[test]
    fn accepts_negative_one_for_unbounded_local_exchange_rows() {
        let mut config = config();
        config.local_exchange_max_buffered_rows = -1;
        ExecutionRuntime::new(
            config,
            test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_authority(),
        )
        .expect("-1 preserves the unlimited local exchange contract");
    }

    #[test]
    fn runtime_drop_and_rebuild_join_driver_scheduler_threads() {
        for _ in 0..4 {
            let runtime = ExecutionRuntime::new(
                config(),
                test_execution_function_set(),
                crate::runtime::execution_runtime::test_memory_authority(),
            )
            .expect("valid runtime config");
            let probes = runtime.driver_executor.exit_probes();

            drop(runtime);

            assert!(wait_until(Duration::from_secs(1), || probes.all_exited()));
        }
    }

    #[test]
    fn runtime_driver_shutdown_is_explicit_and_idempotent() {
        let runtime = ExecutionRuntime::new(
            config(),
            test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_authority(),
        )
        .expect("valid runtime config");
        let probes = runtime.driver_executor.exit_probes();

        runtime
            .shutdown_driver_execution()
            .expect("first driver shutdown");
        runtime
            .shutdown_driver_execution()
            .expect("repeated driver shutdown");

        assert!(probes.all_exited());
    }

    /// The execution runtime owns a branch, not a second root. A root here
    /// would make every byte charged under it invisible to the one process
    /// memory boundary.
    #[test]
    fn execution_mem_root_is_a_child_of_the_process_root() {
        let runtime = ExecutionRuntime::new(
            config(),
            test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_authority(),
        )
        .expect("valid runtime config");
        let mem_root = runtime.mem_root();
        assert_eq!(mem_root.label(), "execution");
        assert!(
            crate::runtime::mem_tracker::process_mem_tracker()
                .children()
                .iter()
                .any(|child| std::sync::Arc::ptr_eq(child, &mem_root)),
            "the execution mem root must hang off the process root"
        );
    }
}
