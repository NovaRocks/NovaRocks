mod worker_node_config;

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use novarocks_cluster_types::NodeVersion;
use novarocks_cluster_types::{AdvertiseEndpoint, RpcEndpoint, WorkerProcessId};
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_connector_api::connector::ConnectorExecutionRoleBindingFactory;
use novarocks_connector_types::CatalogProperties;
use novarocks_execution::runtime::execution_runtime::{
    ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig,
};
use novarocks_execution::runtime::node_memory::PoolNotificationPump;
use novarocks_execution_types::{
    CatalogManagementMode, CatalogManifest, CatalogManifestCommitment, RuntimeEndpoint,
    WorkerProcessDescriptor,
};
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_memory::LocalMemoryManager;
use novarocks_plan_codec::physical_package_v2::PackageDecodeLimits;
use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
use novarocks_rpc_trust::{RpcProcessIdentity, RpcTrust};
#[cfg(test)]
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_worker::{
    CatalogManager, CatalogManagerConfig, ConnectorExecutionRoleBindingFactorySet,
    WorkerResultRetainedLimits,
};

// backend application composition and lifecycle owner.

use crate::worker_metrics::WorkerMetricsRegistry;
use crate::{
    worker_announce::{WorkerAnnounceConfig, WorkerAnnounceSupervisor},
    worker_readiness::check_worker_endpoints,
};
use novarocks_execution::runtime::function_set::SealedExecutionFunctionSet;
use novarocks_execution::runtime::task::io::{
    ExchangeReceiverPort, ExecutionRuntimeExchangeReceiverPort,
};
#[cfg(test)]
use novarocks_execution_types::task_execution::creation::TaskCreationInput;
#[cfg(test)]
use novarocks_execution_types::task_execution::descriptor::TaskDescriptor;
#[cfg(test)]
use novarocks_execution_types::task_execution::identity::NodeExecutionRef;
#[cfg(test)]
use novarocks_execution_types::task_execution::operation::{
    NodeExecutionDomainUpdate, TaskDomainUpdate,
};
#[cfg(test)]
use novarocks_execution_types::task_execution::status::TaskFailureCategory;
use novarocks_http_access::{NodeInfo, NodeInfoLifecycle};
use novarocks_node_management::management_http::{ManagementWork, MetricsHttpServer};
use novarocks_node_management::role_stop::RoleStop;
use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
#[cfg(test)]
use novarocks_worker::FinalNodeExecutionEvidence;
#[cfg(test)]
use novarocks_worker::NodeExecutionHost;
#[cfg(test)]
use novarocks_worker::TaskStatusReporter;
#[cfg(test)]
use novarocks_worker::{HostRejection, RunnableTask, SharedFactsRequest, TaskExecutionHost};
use novarocks_worker::{WorkerNodeRuntime, WorkerTaskControl};
use novarocks_worker_execution::root_result_session::{RootProducerLimits, RootProducerPool};
use novarocks_worker_execution::runtime_filter_envelope::WorkerRuntimeFilterEnvelopeIngress;
use novarocks_worker_execution::runtime_filter_ingress::rpc_runtime_filter_envelope_ingress;
use novarocks_worker_execution::runtime_filter_participant::WorkerRuntimeFilterParticipantFactory;
use novarocks_worker_execution::task_execution_observation::worker_task_execution_ports;
use novarocks_worker_execution::task_result_writer::rpc_result_writer;
use novarocks_worker_execution::worker_task_execution::{
    CompiledPackageCompiler, CompiledPackageInterpreter,
};
use novarocks_worker_rpc::static_package_admission::StaticPackageAdmission;
use novarocks_worker_rpc::worker_node_ingress::WorkerNodeTaskIngress;
use novarocks_worker_rpc::worker_rpc_service::WorkerRpcService;

// Design: ADR-0353 (docs/adr/ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md)
const READINESS_TIMEOUT: Duration = Duration::from_secs(5);
pub struct WorkerServerConfig {
    pub coordination: novarocks_coordination_runtime::CoordinationExecutor,
    /// Executable-frozen diagnostic source identity.
    pub build_identity: String,
    pub started_at: std::time::Instant,
    #[cfg(novarocks_dev_controls)]
    pub test_session: Option<crate::worker_test_session::BackendTestSessionConfig>,
    pub bind_host: String,
    pub grpc_port: u16,
    pub control_grpc_port: u16,
    pub primary_http: novarocks_node_management::management_http::PrimaryHttpConfig,
    pub metrics_access: novarocks_http_access::HttpAccess,
    pub installation_id: novarocks_cluster_types::InstallationNodeId,
    pub environment: String,
    pub rpc_ingress: novarocks_worker_rpc::rpc_server::RpcIngressConfig,
    pub advertise_endpoint: AdvertiseEndpoint,
    pub advertise_control_endpoint: AdvertiseEndpoint,
    /// Server-resolved RPC caller authentication and transport material.
    /// Backend receives this immutable capability and never reads trust source
    /// configuration or credentials itself.
    pub rpc_trust: Arc<RpcTrust>,
    /// The Server's immutable release version advertised in membership.
    pub node_version: NodeVersion,
    /// Process-wide immutable engine function metadata and implementations.
    pub function_set: Arc<SealedExecutionFunctionSet>,
    /// The Worker pool and its QueryId registry.
    pub local_memory: Arc<LocalMemoryManager>,
    pub rpc_transport: WorkerRpcTransport,
    pub announce: WorkerAnnounceConfig,
    /// Server-validated hierarchy for retained query results.
    pub result_retained_limits: WorkerResultRetainedLimits,
    /// Time before stopped local work is counted as detached.
    pub termination_timeout: std::time::Duration,
    pub wait_caps: novarocks_execution_types::OperationWaitCaps,
    pub task_client_timeout: Duration,
    pub task_info_max_age: Duration,
    /// Independent finite CPU/installation/stack resources for root encoding.
    pub root_producer_limits: RootProducerLimits,

    pub preparation_limits: novarocks_worker::TaskPreparationLimits,
    pub execution_runtime_config: ExecutionRuntimeConfig,
    /// Server-validated structural limits for the exchange protocol.
    pub exchange_flow_limits: ExchangeFlowLimits,
    pub scan_preparation_config: novarocks_worker::ScanPreparationConfig,
    /// The Server's scan I/O runtime. Connector scan streams are polled and
    /// closed in its runtime context, where their I/O waits and timers live.
    pub scan_stream_runtime: tokio::runtime::Handle,
    /// Server-frozen bounded failure and connector-bind policy for the BE
    /// catalog manager.
    pub catalog_manager_config: CatalogManagerConfig,
    pub catalog_deployment: Option<BackendCatalogDeployment>,
    /// Connector-owned complete BE role factories. The backend seals exactly
    /// one factory per connector kind before query lifecycle admission.
    pub execution_role_binding_factories: Vec<Arc<dyn ConnectorExecutionRoleBindingFactory>>,
    /// The one static plan interpreter Server composed for this process.
    pub static_plan_interpreter: CompiledStaticPlan,
    /// This process's memory readings for the `/metrics` endpoint, supplied
    /// by the process that owns the allocator and the probes.
    pub process_memory: crate::worker_metrics::ProcessMemoryObservation,
}

/// Server-preflighted public identities. The original role-local factories
/// retain the private inputs consumed when installing these definitions.
pub enum BackendCatalogDeployment {
    Static(Vec<CatalogProperties>),
    DevMemory,
}

/// The compiled-package interpreter and the ingress gate, built over the
/// process's one package decode model.
pub struct CompiledStaticPlan {
    compiler: Arc<dyn CompiledPackageCompiler>,
    admission: Arc<StaticPackageAdmission>,
}

impl CompiledStaticPlan {
    /// Shares the host's one decode model between the package receiver
    /// and the ingress gate. The gate admits with the receiver's own wire
    /// limits, so both refuse the same bytes. Every input is host-authored;
    /// nothing here supplies a default.
    pub fn new<E>(
        model: Arc<FragmentDecodeResourceModel>,
        decode_limits: PackageDecodeLimits,
        functions: Arc<PureEngineFunctionCatalog>,
        connectors: Arc<PureConnectorProgramCatalog<E>>,
    ) -> Self
    where
        E: std::error::Error
            + novarocks_execution_types::failure::FailureProjection
            + Send
            + Sync
            + 'static,
        PureConnectorProgramCatalog<E>: Send + Sync,
    {
        let admission = Arc::new(StaticPackageAdmission::new(
            Arc::clone(&model),
            decode_limits.wire,
        ));
        let compiler: Arc<dyn CompiledPackageCompiler> = Arc::new(CompiledPackageInterpreter::new(
            model,
            decode_limits,
            functions,
            connectors,
        ));
        Self {
            compiler,
            admission,
        }
    }
}

/// Test composition builds its generated model before any attempt exists.
#[cfg(test)]
struct CompositionControl;

#[cfg(test)]
impl PureCompileControl for CompositionControl {
    fn checkpoint(&self, _phase: CompilePhase, _units: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerApplicationErrorKind {
    Configuration,
    Start,
    Readiness,
    Supervision,
    Shutdown,
    Signal,
}

#[derive(Debug)]
pub struct WorkerApplicationError {
    kind: WorkerApplicationErrorKind,
    message: String,
}

impl WorkerApplicationError {
    pub fn new(kind: WorkerApplicationErrorKind, error: impl fmt::Display) -> Self {
        Self {
            kind,
            message: error.to_string(),
        }
    }

    pub fn with_cleanup_context(mut self, cleanup_error: impl fmt::Display) -> Self {
        self.message
            .push_str(&format!("; cleanup failed: {cleanup_error}"));
        self
    }

    pub const fn kind(&self) -> WorkerApplicationErrorKind {
        self.kind
    }
}

impl fmt::Display for WorkerApplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for WorkerApplicationError {}

pub struct WorkerApplicationHost {
    #[cfg(novarocks_dev_controls)]
    test_session: Option<crate::worker_test_session::BackendTestSession>,
    ready_marker: String,
    grpc_server: RpcListener,
    control_grpc_server: RpcListener,
    execution_runtime: Arc<ExecutionRuntime>,
    memory_pump: Option<PoolNotificationPump>,
    root_producer_pool: Arc<RootProducerPool>,
    task_completion_supervisor: Arc<novarocks_worker::TaskCompletionSupervisor>,
    worker_node: WorkerNodeRuntime,
    metrics_http_server: novarocks_node_management::management_http::PrimaryHttpServers,
    process_descriptor: WorkerProcessDescriptor,
    announce_task: WorkerAnnounceSupervisor,
}

impl fmt::Debug for WorkerApplicationHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerApplicationHost")
            .field("ready_marker", &self.ready_marker)
            .finish_non_exhaustive()
    }
}

struct WorkerApplicationServices {
    catalog_manifest: Option<(CatalogManagementMode, Arc<CatalogManifest>)>,
    /// This process's immutable identity, minted once by the composition root
    /// below. Every owner that stamps or checks it reads this one value.
    worker_process_id: WorkerProcessId,
    execution_runtime: Arc<ExecutionRuntime>,
    memory_pump: Option<PoolNotificationPump>,
    root_producer_pool: Arc<RootProducerPool>,
    exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
    worker_node: WorkerNodeRuntime,
    task_control: WorkerTaskControl,
    task_completion_supervisor: Arc<novarocks_worker::TaskCompletionSupervisor>,
    task_execution_ingress: Arc<dyn TaskExecutionIngress>,
    /// The task substrate's exchange-destination authority. The RPC data
    /// plane needs it directly: without it no created task can receive an
    /// exchange frame, because the frozen descriptor is the only place a
    /// task's inbound topology exists.
    task_inbound_capabilities: Arc<novarocks_worker::TaskInboundCapabilities>,
    /// The task substrate's runtime-filter participant owner. The RPC ingress
    /// needs it directly, for the same reason: an `NodeExecutionCreationHeader`
    /// install is the only place a task-protocol query's participant exists.
    node_execution_host:
        Arc<novarocks_worker_execution::worker_task_execution::WorkerNodeExecutionHost>,
}

/// What the two unrouted hosts below report.
#[cfg(test)]
const UNROUTED_DETAIL: &str = "the task protocol has no execution binding in this process";

#[cfg(test)]
#[derive(Debug)]
struct UnroutedBinding;
#[cfg(test)]
impl std::fmt::Display for UnroutedBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(UNROUTED_DETAIL)
    }
}
#[cfg(test)]
impl std::error::Error for UnroutedBinding {}
#[cfg(test)]
impl novarocks_execution_types::failure::FailureProjection for UnroutedBinding {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Dependency,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(60000).unwrap()),
        )
    }
}

/// The node execution half of the execution binding the task protocol owner
/// does not have yet.
///
/// The protocol is reachable over the wire, but the fragment-based lifecycle
/// stack still owns every query, so nothing in this process can materialize
/// shared facts, install a receiver, or start a worker on the owner's behalf.
/// Refusing each of those explicitly is what keeps the gap visible: an
/// establish or a create is answered with a typed refusal, while every
/// decision the owner makes on its own — termination, observation, retention —
/// keeps working. Binding this to real execution is a separate step.
/// A host that installs nothing, for the one test that drives the deadline
/// tick without binding a fragment.
#[cfg(test)]
struct UnroutedNodeExecutionHost;

#[cfg(test)]
impl NodeExecutionHost for UnroutedNodeExecutionHost {
    fn materialize(&self, _request: SharedFactsRequest<'_>) -> Result<(), HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }

    fn release(&self, _node_execution: NodeExecutionRef) -> FinalNodeExecutionEvidence {
        FinalNodeExecutionEvidence::none()
    }

    fn advance_shared_domain(
        &self,
        _node_execution: NodeExecutionRef,
        _domain: &NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }
}

/// The task half of the same missing binding.
#[cfg(test)]
struct UnroutedTaskExecutionHost;

#[cfg(test)]
impl TaskExecutionHost for UnroutedTaskExecutionHost {
    fn close_node_execution_admission(&self, _node_execution: NodeExecutionRef) {}

    fn forget_node_execution_admission(&self, _node_execution: NodeExecutionRef) {}

    fn install_receiver(
        &self,
        _descriptor: &TaskDescriptor,
        _input: TaskCreationInput,
        _preparation_stop: novarocks_worker::TaskPreparationContext<'_>,
    ) -> Result<novarocks_worker::PreparedTaskInstallation, HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }

    fn remove_receiver(&self, _descriptor: &TaskDescriptor) {}

    fn retire_receiver_checked(
        &self,
        _descriptor: &TaskDescriptor,
        _retirement: novarocks_worker::TaskIngressRetirement,
    ) -> Result<(), HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }

    fn install_inbound_capability(
        &self,
        _descriptor: &TaskDescriptor,
    ) -> Result<(), HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }

    fn remove_inbound_capability(&self, _descriptor: &TaskDescriptor) {}

    fn submit_runnable(
        &self,
        _descriptor: &TaskDescriptor,
        _reporter: TaskStatusReporter,
    ) -> Result<Arc<dyn RunnableTask>, HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }

    fn apply_task_domain(
        &self,
        _descriptor: &TaskDescriptor,
        _domain: &TaskDomainUpdate,
        _operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<u64>, HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }
}

struct BackendExecutionRuntimeInput {
    config: ExecutionRuntimeConfig,
    exchange_flow_limits: ExchangeFlowLimits,
    function_set: Arc<SealedExecutionFunctionSet>,
    local_memory: Arc<LocalMemoryManager>,
}

impl BackendExecutionRuntimeInput {
    fn new(
        config: ExecutionRuntimeConfig,
        function_set: Arc<SealedExecutionFunctionSet>,
        local_memory: Arc<LocalMemoryManager>,
    ) -> Self {
        Self {
            config,
            exchange_flow_limits: ExchangeFlowLimits::default(),
            function_set,
            local_memory,
        }
    }

    fn with_exchange_flow_limits(mut self, limits: ExchangeFlowLimits) -> Self {
        self.exchange_flow_limits = limits;
        self
    }
}

fn node_workers(
    rpc_ingress: novarocks_worker_rpc::rpc_server::RpcIngressConfig,
    preparation_limits: novarocks_worker::TaskPreparationLimits,
) -> Result<novarocks_worker::NodeWorkers, WorkerApplicationError> {
    let worker_count = |count| {
        std::num::NonZeroUsize::new(count).ok_or_else(|| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                "Worker physical executor count must be positive",
            )
        })
    };
    Ok(novarocks_worker::NodeWorkers {
        pollers: worker_count(1)?,
        node_execution_materialization: worker_count(rpc_ingress.control_worker_threads)?,
        node_execution_cleanup: worker_count(rpc_ingress.control_worker_threads)?,
        establish_getters: worker_count(rpc_ingress.worker_threads)?,
        establish_cleanup: worker_count(rpc_ingress.control_worker_threads)?,
        loading: worker_count(preparation_limits.workers())?,
        preparation: worker_count(preparation_limits.workers())?,
        lifecycle: worker_count(rpc_ingress.control_worker_threads)?,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Role composition keeps the original retained budget and independent runtime inputs explicit."
)]
fn compose_worker_application_services(
    data_runtime: WorkerDataRuntime,
    worker_process_id: WorkerProcessId,
    execution: BackendExecutionRuntimeInput,
    result_retained_limits: WorkerResultRetainedLimits,
    result_retained_budget: Arc<novarocks_worker::result_buffer::ResultRetainedBudget>,
    termination_timeout: std::time::Duration,
    wait_caps: novarocks_execution_types::OperationWaitCaps,
    task_client_timeout: Duration,
    task_info_max_age: Duration,
    root_producer_limits: RootProducerLimits,

    preparation_limits: novarocks_worker::TaskPreparationLimits,
    scan_stream_host: novarocks_worker::ScanStreamHost,
    catalog_manager_config: CatalogManagerConfig,
    catalog_deployment: Option<BackendCatalogDeployment>,
    execution_role_binding_factories: &[Arc<dyn ConnectorExecutionRoleBindingFactory>],
    static_plan_interpreter: CompiledStaticPlan,
    rpc_ingress: novarocks_worker_rpc::rpc_server::RpcIngressConfig,
    #[cfg(novarocks_dev_controls)] test_session: Option<
        &crate::worker_test_session::BackendTestSession,
    >,
) -> Result<WorkerApplicationServices, WorkerApplicationError> {
    let BackendExecutionRuntimeInput {
        config: execution_runtime_config,
        exchange_flow_limits,
        function_set,
        local_memory,
    } = execution;
    let execution_runtime = Arc::new(
        ExecutionRuntime::new_worker(
            execution_runtime_config,
            Arc::clone(&function_set),
            Arc::clone(&local_memory),
            exchange_flow_limits,
        )
        .map_err(|error| {
            WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
        })?,
    );
    let pool = local_memory.pool_handle().ok_or_else(|| {
        WorkerApplicationError::new(
            WorkerApplicationErrorKind::Configuration,
            "Worker memory manager requires a local pool",
        )
    })?;
    let memory_pump = execution_runtime
        .node_memory()
        .attach_pool(pool)
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("attach Worker memory pool notification: {error}"),
            )
        })?;
    let exchange_receiver_port: Arc<dyn ExchangeReceiverPort> = Arc::new(
        ExecutionRuntimeExchangeReceiverPort::new(Arc::clone(&execution_runtime)),
    );
    let execution_role_binding_factories = Arc::new(
        ConnectorExecutionRoleBindingFactorySet::try_new(
            execution_role_binding_factories.iter().cloned(),
        )
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("seal connector execution role binding factories: {error}"),
            )
        })?,
    );
    // One catalog manager per process: a catalog lease belongs to the process,
    // and two managers would be two authorities over the same leases.
    let mut catalog_manager = CatalogManager::try_new(catalog_manager_config).map_err(|error| {
        WorkerApplicationError::new(
            WorkerApplicationErrorKind::Configuration,
            format!("compose backend catalog manager: {error}"),
        )
    })?;
    let mut catalog_manifest = None;
    if let Some(deployment) = catalog_deployment {
        let (mode, definitions) = match deployment {
            BackendCatalogDeployment::Static(definitions) => {
                (CatalogManagementMode::Static, definitions)
            }
            BackendCatalogDeployment::DevMemory => (CatalogManagementMode::DevMemory, Vec::new()),
        };
        let manifest = CatalogManifest::try_from_handles(
            definitions
                .iter()
                .map(|properties| properties.handle().clone()),
        )
        .map_err(|error| {
            WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
        })?;
        if mode == CatalogManagementMode::Static {
            let mut installed = Vec::with_capacity(definitions.len());
            for properties in definitions {
                let runtime = execution_role_binding_factories
                    .bind(
                        &properties,
                        #[cfg(novarocks_dev_controls)]
                        None,
                    )
                    .map_err(|error| {
                        WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Configuration,
                            error,
                        )
                    })?;
                installed.push((properties.handle().clone(), Arc::new(runtime)));
            }
            let installed = novarocks_worker::StaticCatalogDefinitions::try_new(installed)
                .map_err(|error| {
                    WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
                })?;
            catalog_manager = catalog_manager.with_static_catalogs(installed);
        }
        catalog_manifest = Some((mode, Arc::new(manifest)));
    }
    let catalog_manager = Arc::new(catalog_manager);
    // One task protocol owner per process, on this process's own identity and
    // its monotonic clock, routed to the real execution owners.
    let runtime_filter_factory =
        WorkerRuntimeFilterParticipantFactory::new(Arc::new(data_runtime.clone()));
    let queries =
        novarocks_worker_execution::query_resources::QueryResources::new(Arc::clone(&local_memory));
    #[cfg(novarocks_dev_controls)]
    let queries = match test_session {
        Some(session) => queries.with_test_controls(Some(session.rpc_controls.clone())),
        None => queries,
    };
    #[cfg(novarocks_dev_controls)]
    let queries = match test_session.and_then(|session| session.observation.as_ref()) {
        Some(observation) => queries.with_observation_controls(Some(observation.clone())),
        None => queries,
    };
    let rpc_node_execution_host =
        novarocks_worker_execution::worker_task_execution::WorkerNodeExecutionHost::new(
            queries.clone(),
            Arc::clone(&catalog_manager),
            Arc::clone(&execution_role_binding_factories),
            Arc::new(move |execution_id, contribution, work| {
                runtime_filter_factory.install(execution_id, contribution, work)
            }),
            data_runtime.handle().clone(),
            Arc::downgrade(&execution_runtime),
        )
        .with_catalog_management_mode(catalog_manifest.as_ref().map(|(mode, _)| *mode));
    #[cfg(novarocks_dev_controls)]
    let rpc_node_execution_host = match test_session {
        Some(session) => {
            rpc_node_execution_host.with_test_controls(Some(session.rpc_controls.clone()))
        }
        None => rpc_node_execution_host,
    };
    #[cfg(novarocks_dev_controls)]
    let rpc_node_execution_host =
        match test_session.and_then(|session| session.observation.as_ref()) {
            Some(observation) => {
                rpc_node_execution_host.with_observation_controls(Some(observation.clone()))
            }
            None => rpc_node_execution_host,
        };
    let rpc_node_execution_host = Arc::new(rpc_node_execution_host);
    let inbound_capabilities = novarocks_worker::TaskInboundCapabilities::new();
    let root_producer_service = local_memory.create_service_observation();
    let termination =
        novarocks_execution::runtime::termination::Termination::worker(termination_timeout);
    let execution_ports = worker_task_execution_ports(
        termination,
        execution_runtime.execution_health(),
        #[cfg(novarocks_dev_controls)]
        test_session.and_then(|session| session.observation.clone()),
        #[cfg(novarocks_dev_controls)]
        test_session.and_then(|session| session.node_execution_observer()),
    );
    let root_producer_pool = RootProducerPool::start(
        execution_ports.local_activity(),
        data_runtime.handle().clone(),
        root_producer_limits,
        &root_producer_service,
        execution_runtime.execution_health(),
    )
    .map_err(|error| {
        WorkerApplicationError::new(
            WorkerApplicationErrorKind::Configuration,
            format!("compose bounded root producer pool: {error}"),
        )
    })?;
    let task_completion_supervisor =
        novarocks_worker::TaskCompletionSupervisor::start(data_runtime.handle().clone());
    tracing::info!(
        static_plan_interpreter = "compiled_package",
        "composed the backend static plan interpreter"
    );
    let CompiledStaticPlan {
        compiler,
        admission,
    } = static_plan_interpreter;
    let execution_host =
        novarocks_worker_execution::worker_task_execution::WorkerTaskExecutionHost::new(
            compiler,
            queries,
            Arc::clone(&rpc_node_execution_host)
                as Arc<
                    dyn novarocks_worker_execution::worker_task_execution::TaskNodeExecutionFacts,
                >,
            Arc::clone(&inbound_capabilities),
            novarocks_worker_rpc::exchange_transmitter::grpc_exchange_transmitter(
                data_runtime.clone(),
                execution_runtime.exchange_flow_limits().transport_timeout(),
                Arc::clone(&inbound_capabilities),
                #[cfg(novarocks_dev_controls)]
                test_session.map(|session| {
                    novarocks_worker_rpc::exchange_transmitter::ExchangeTestHooks {
                        observations: session.observation.clone(),
                        faults: Arc::clone(&session.rpc_controls),
                    }
                }),
            ),
            rpc_result_writer(
                Arc::clone(&result_retained_budget),
                result_retained_limits.per_root(),
            ),
            result_retained_budget,
            result_retained_limits,
            Arc::clone(&root_producer_pool),
            Arc::clone(&exchange_receiver_port),
            Arc::clone(&execution_runtime),
            scan_stream_host,
            Arc::clone(&task_completion_supervisor),
        );
    #[cfg(novarocks_dev_controls)]
    let execution_host = match test_session {
        Some(session) => execution_host.with_test_controls(session.rpc_controls.clone()),
        None => execution_host,
    };
    let execution_host = Arc::new(execution_host);
    let resolved = worker_node_config::ResolvedWorkerNodeConfig::try_new(
        task_client_timeout,
        task_info_max_age,
        preparation_limits,
        node_workers(rpc_ingress, preparation_limits)?,
    )
    .map_err(|error| {
        WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error.to_string())
    })?;
    // A declared test refinement uses the same actual execution Host as the
    // Worker Node. This port cannot submit or reconstruct an UpdateTask.
    #[cfg(novarocks_dev_controls)]
    let test_update_host: Arc<dyn novarocks_worker::TaskExecutionHost> = execution_host.clone();
    let worker_node = WorkerNodeRuntime::start_prepared(novarocks_worker::WorkerNodeConfig {
        observation: novarocks_worker_rpc::worker_node_projection::observation_projection(),
        backend: worker_process_id,
        clock: Arc::new(novarocks_worker::ProcessMonotonicClock::new()),
        node_execution_factory: rpc_node_execution_host.clone(),
        execution: execution_host,
        execution_ports,
        control: resolved.control,
        node_execution: resolved.node_execution,
        geometry: resolved.geometry,
        workers: resolved.workers,
    })
    .map_err(|original| {
        // The refusal retains every supplied or partly started original owner.
        // Startup is fatal; the error must not drop a detached runtime.
        WorkerApplicationError::new(WorkerApplicationErrorKind::Start, original.to_string())
    })?;
    let task_control = worker_node.task_control();
    let task_execution_ingress = WorkerNodeTaskIngress::new(
        task_control.clone(),
        wait_caps,
        admission,
        rpc_node_execution_host.clone(),
    );
    #[cfg(novarocks_dev_controls)]
    if let Some(session) = test_session {
        task_execution_ingress
            .install_test_controls(
                session.rpc_controls.clone(),
                test_update_host,
                session
                    .scope()
                    .grants_for(novarocks_dev_controls::ROLE_LIFECYCLE_DOMAIN)
                    .iter()
                    .any(|grant| {
                        grant.parameters()["point"]
                            == novarocks_dev_controls::ROLE_AFTER_WORKER_DRAIN
                    })
                    .then_some(worker_process_id),
            )
            .map_err(|error| {
                WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
            })?;
    }
    let task_execution_ingress: Arc<dyn TaskExecutionIngress> = task_execution_ingress;
    Ok(WorkerApplicationServices {
        catalog_manifest,
        worker_process_id,
        execution_runtime,
        memory_pump: Some(memory_pump),
        root_producer_pool,
        exchange_receiver_port,
        worker_node,
        task_control,
        task_completion_supervisor,
        task_execution_ingress,
        task_inbound_capabilities: inbound_capabilities,
        node_execution_host: rpc_node_execution_host,
    })
}

impl WorkerApplicationHost {
    pub fn prepare(
        config: WorkerServerConfig,
        data_runtime: WorkerDataRuntime,
        role_stop: Option<RoleStop>,
    ) -> Result<Self, WorkerApplicationError> {
        Self::prepare_with_readiness_timeout(config, data_runtime, role_stop, READINESS_TIMEOUT)
    }

    pub fn start_refresh(&mut self) {
        self.metrics_http_server.start_refresh(
            #[cfg(novarocks_dev_controls)]
            self.test_session.as_ref().map(|s| s.scope().clone()),
        );
    }

    pub async fn stop_refresh(&mut self) -> Result<(), WorkerApplicationError> {
        self.metrics_http_server
            .stop_refresh()
            .await
            .map_err(|error| {
                WorkerApplicationError::new(WorkerApplicationErrorKind::Shutdown, error)
            })
    }

    pub fn take_memory_notification_pump(&mut self) -> Option<PoolNotificationPump> {
        self.memory_pump.take()
    }

    pub fn ready_marker(&self) -> &str {
        &self.ready_marker
    }

    /// Return the actual listener endpoint in a form a same-process coordinator
    /// can dial.  A wildcard bind remains a listener concern; composition must
    /// use loopback rather than attempting to connect to `0.0.0.0` or `::`.
    pub fn connectable_rpc_endpoint(&self) -> SocketAddr {
        Self::connectable_bound_address(self.grpc_server.bound_addr())
    }

    pub fn connectable_control_rpc_endpoint(&self) -> SocketAddr {
        Self::connectable_bound_address(self.control_grpc_server.bound_addr())
    }

    fn connectable_bound_address(bound: SocketAddr) -> SocketAddr {
        let ip = if bound.ip().is_unspecified() {
            match bound.ip() {
                std::net::IpAddr::V4(_) => std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                std::net::IpAddr::V6(_) => std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
            }
        } else {
            bound.ip()
        };
        SocketAddr::new(ip, bound.port())
    }

    pub fn process_descriptor(&self) -> &WorkerProcessDescriptor {
        &self.process_descriptor
    }

    /// The process supervisor orders this transition against its first stop.
    pub fn publish_ready(&self) -> bool {
        let published = self.worker_node.publish_ready();
        if published {
            self.announce_task.publish_ready();
        }
        published
    }

    /// The Worker first closes original new Work. HTTP and RPC observers
    /// read this same published fact; already admitted operations keep custody.
    pub fn begin_drain(
        &self,
        decided_at: std::time::Instant,
    ) -> Result<(), WorkerApplicationError> {
        self.metrics_http_server.begin_drain_at(
            decided_at,
            novarocks_worker_rpc::rpc_server::SHUTDOWN_DRAIN_TIMEOUT,
        );
        self.worker_node.begin_drain().map_err(|error| {
            WorkerApplicationError::new(WorkerApplicationErrorKind::Shutdown, error)
        })?;
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    pub async fn hold_listener_join(&mut self) -> Result<(), WorkerApplicationError> {
        let point = novarocks_dev_controls::ROLE_LISTENER_JOIN;
        if self.test_session.as_ref().is_some_and(|s| {
            novarocks_node_management::role_test_control::has_point(s.scope(), point)
        }) {
            self.grpc_server.begin_stop();
            self.control_grpc_server.begin_stop();
            self.hold_role_test_point(point).await?;
        }
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    pub async fn release_shared_panic(&self) -> Result<(), WorkerApplicationError> {
        if let Some(session) = &self.test_session
            && novarocks_node_management::role_test_control::release_shared_panic(session.scope())
                .await
                .map_err(|error| {
                    WorkerApplicationError::new(WorkerApplicationErrorKind::Supervision, error)
                })?
        {
            self.worker_node.inject_shared_panic();
        }
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    pub async fn hold_role_test_point(
        &self,
        point: &'static str,
    ) -> Result<(), WorkerApplicationError> {
        if let Some(session) = &self.test_session {
            novarocks_node_management::role_test_control::hold(session.scope(), point)
                .await
                .map_err(|error| {
                    WorkerApplicationError::new(WorkerApplicationErrorKind::Supervision, error)
                })?;
        }
        Ok(())
    }

    pub fn poll_failure(
        &mut self,
    ) -> Result<Option<WorkerApplicationError>, WorkerApplicationError> {
        let observe = |component, failure: Result<Option<String>, String>| match failure {
            Ok(Some(error)) => {
                tracing::error!(component, %error, "supervised backend component failed");
                Some(Ok(Some(WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Supervision,
                    format!("{component}: {error}"),
                ))))
            }
            Ok(None) => None,
            Err(error) => {
                tracing::error!(component, %error, "supervised backend component failed");
                Some(Err(WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Supervision,
                    format!("{component}: {error}"),
                )))
            }
        };
        if let Some(detail) = self.task_completion_supervisor.poll_failure() {
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "task_completion",
                &detail,
            );
        }
        observe("grpc_listener", self.grpc_server.poll_failure())
            .or_else(|| {
                observe(
                    "control_grpc_listener",
                    self.control_grpc_server.poll_failure(),
                )
            })
            .or_else(|| observe("metrics_http", self.metrics_http_server.poll_failure()))
            .unwrap_or(Ok(None))
    }

    #[cfg(novarocks_dev_controls)]
    pub fn memory_notification_for_test(
        &self,
    ) -> Option<novarocks_execution::runtime::node_memory::PoolMemoryWait> {
        self.execution_runtime.node_memory().watch_pool_decrease()
    }

    /// Reuse the original Worker owner. The role only initiates a round.
    pub fn memory_task_control(&self) -> WorkerTaskControl {
        self.worker_node.task_control()
    }

    #[cfg(novarocks_dev_controls)]
    pub fn memory_test_observation(
        &self,
    ) -> (
        std::time::Instant,
        Option<
            Arc<novarocks_worker_execution::test_observation_controls::WorkerObservationControls>,
        >,
    ) {
        (
            self.execution_runtime.node_memory().observation_origin(),
            self.test_session
                .as_ref()
                .and_then(|session| session.observation.clone()),
        )
    }

    pub fn local_activity(&self) -> novarocks_worker::WorkerLocalActivity {
        self.worker_node.local_activity()
    }

    pub fn shutdown(self) -> Result<(), WorkerApplicationError> {
        self.shutdown_before(None).expect("no process deadline")
    }

    /// None means the process owner reached its bound. It never constitutes
    /// ingress closure, successful termination, or a rejected physical join.
    pub fn shutdown_before(
        mut self,
        deadline: Option<std::time::Instant>,
    ) -> Option<Result<(), WorkerApplicationError>> {
        let expired = || deadline.is_some_and(|at| std::time::Instant::now() >= at);
        if expired() {
            self.announce_task.request_stop();
            std::mem::forget(self);
            return None;
        }
        observe_shutdown("started");
        let admission = self.begin_drain(std::time::Instant::now());
        #[cfg(novarocks_dev_controls)]
        let controls_result = self
            .test_session
            .as_mut()
            .map_or(Ok(()), |session| session.close_role_and_join());
        if expired() {
            self.announce_task.request_stop();
            std::mem::forget(self);
            return None;
        }
        let Some(announce_result) = self.announce_task.shutdown_before(deadline) else {
            std::mem::forget(self);
            return None;
        };
        observe_shutdown("announce_joined");
        if expired() {
            std::mem::forget(self);
            return None;
        }
        let listener_shutdown = close_rpc_ingress(
            Some(&mut self.grpc_server),
            Some(&mut self.control_grpc_server),
        );
        if expired() {
            std::mem::forget(self);
            return None;
        }
        require_worker_drain(admission, &listener_shutdown);
        let node_result = shutdown_worker(
            self.worker_node,
            &self.root_producer_pool,
            &self.execution_runtime,
            &self.task_completion_supervisor,
            deadline,
        );
        #[cfg(novarocks_dev_controls)]
        let node_result = combine_shutdown_results(controls_result, node_result);
        #[cfg(novarocks_dev_controls)]
        let node_result = combine_shutdown_results(
            node_result,
            self.test_session
                .as_mut()
                .map_or(Ok(()), |session| session.finish_after_worker_exit()),
        );
        let metrics_result = self.metrics_http_server.stop();
        Some(
            combine_shutdown_results(
                combine_shutdown_results(announce_result, node_result),
                metrics_result,
            )
            .map_err(|error| {
                WorkerApplicationError::new(WorkerApplicationErrorKind::Shutdown, error)
            }),
        )
    }

    fn prepare_with_readiness_timeout(
        config: WorkerServerConfig,
        data_runtime: WorkerDataRuntime,
        role_stop: Option<RoleStop>,
        readiness_timeout: Duration,
    ) -> Result<Self, WorkerApplicationError> {
        let WorkerServerConfig {
            coordination,
            build_identity,
            started_at,
            #[cfg(novarocks_dev_controls)]
            test_session,
            bind_host,
            grpc_port,
            control_grpc_port,
            primary_http,
            metrics_access,
            installation_id,
            environment,
            rpc_ingress,
            advertise_endpoint,
            advertise_control_endpoint,
            rpc_trust,
            node_version,
            function_set,
            local_memory,
            rpc_transport,
            announce,
            result_retained_limits,
            termination_timeout,
            wait_caps,
            task_client_timeout,
            task_info_max_age,
            root_producer_limits,

            preparation_limits,
            execution_runtime_config,
            exchange_flow_limits,
            scan_preparation_config,
            scan_stream_runtime,
            catalog_manager_config,
            catalog_deployment,
            execution_role_binding_factories,
            static_plan_interpreter,
            process_memory,
        } = config;
        if control_grpc_port == 0 || grpc_port == 0 || control_grpc_port == grpc_port {
            return Err(WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                "backend Data and Control ports must be distinct and nonzero",
            ));
        }
        let readiness_endpoint = novarocks_cluster_types::RpcEndpoint::from_host_port(
            &advertise_endpoint.host,
            advertise_endpoint.port,
        )
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("invalid advertised RPC readiness endpoint: {error}"),
            )
        })?;
        let control_readiness_endpoint = RpcEndpoint::from_host_port(
            &advertise_control_endpoint.host,
            advertise_control_endpoint.port,
        )
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("invalid advertised Control readiness endpoint: {error}"),
            )
        })?;
        if readiness_endpoint == control_readiness_endpoint {
            return Err(WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                "backend advertised Control and data endpoints must be distinct",
            ));
        }
        let bounded_root_process_bytes = usize::try_from(
            novarocks_worker::root_result_channel::ROOT_PROCESS_BYTES,
        )
        .map_err(|_| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                "bounded root process capacity exceeds the target",
            )
        })?;
        if result_retained_limits.per_process().get() < bounded_root_process_bytes {
            return Err(WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                "backend result retained process capacity cannot cover the frozen bounded root profile",
            ));
        }
        let root_process_limit = result_retained_limits.per_process();
        let result_retained_budget =
            novarocks_worker::result_buffer::ResultRetainedBudget::new(root_process_limit);
        let transport_admission = RpcTransportAdmission::backend(Some(
            novarocks_worker_rpc::metrics::backend_rpc_transport_observer(),
        ))
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("compose RPC transport admission: {error}"),
            )
        })?;
        // The same process identity signs RPC calls and appears in the
        // announce, heartbeat and local execution owners. Bind before channels
        // or role workers can issue an outbound RPC.
        let worker_process_id = WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7())
            .expect("fresh UUIDv7 is a valid WorkerProcessId");
        let identity = RpcProcessIdentity::Worker(worker_process_id);
        rpc_trust.bind_process_identity(identity).map_err(|error| {
            WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
        })?;
        data_runtime
            .rpc_trust()
            .bind_process_identity(identity)
            .map_err(|error| {
                WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
            })?;
        let data_runtime = data_runtime
            .with_transport_admission(transport_admission.clone())
            .map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Configuration,
                    format!("compose RPC channel cache: {error}"),
                )
            })?;
        #[cfg(novarocks_dev_controls)]
        let mut test_session = test_session
            .as_ref()
            .map(|config| config.bind(worker_process_id))
            .transpose()
            .map_err(|error| {
                WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
            })?;
        let readiness_runtime = data_runtime.clone();
        let scan_stream_host = novarocks_worker::ScanStreamHost::new(
            scan_preparation_config,
            scan_stream_runtime,
            local_memory.create_service_observation(),
        );
        let services = compose_worker_application_services(
            data_runtime,
            worker_process_id,
            BackendExecutionRuntimeInput::new(
                execution_runtime_config,
                function_set,
                Arc::clone(&local_memory),
            )
            .with_exchange_flow_limits(exchange_flow_limits),
            result_retained_limits,
            result_retained_budget,
            termination_timeout,
            wait_caps,
            task_client_timeout,
            task_info_max_age,
            root_producer_limits,
            preparation_limits,
            scan_stream_host,
            catalog_manager_config,
            catalog_deployment,
            &execution_role_binding_factories,
            static_plan_interpreter,
            rpc_ingress,
            #[cfg(novarocks_dev_controls)]
            test_session.as_ref(),
        )?;
        let mut metrics_http_server = None;
        let mut grpc_server = None;
        let mut control_grpc_server = None;
        let prepared = (|| {
            let process_descriptor = WorkerProcessDescriptor::try_new(
                services.worker_process_id,
                RuntimeEndpoint::new(
                    advertise_endpoint.host.clone(),
                    i32::from(advertise_endpoint.port),
                )
                .map_err(|error| {
                    WorkerApplicationError::new(
                        WorkerApplicationErrorKind::Configuration,
                        format!("resolve backend process endpoint: {error}"),
                    )
                })?,
                RuntimeEndpoint::new(
                    advertise_control_endpoint.host.clone(),
                    i32::from(advertise_control_endpoint.port),
                )
                .map_err(|error| {
                    WorkerApplicationError::new(
                        WorkerApplicationErrorKind::Configuration,
                        format!("resolve backend process control endpoint: {error}"),
                    )
                })?,
                rpc_trust.deployment_id().as_str(),
                &build_identity,
                node_version,
                Some(installation_id.clone()),
            )
            .map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Configuration,
                    format!("construct backend process descriptor: {error}"),
                )
            })?;
            let process_descriptor = match &services.catalog_manifest {
                Some((mode, manifest)) => process_descriptor
                    .with_catalog_manifest(CatalogManifestCommitment::new(*mode, manifest.root()))
                    .map_err(|error| {
                        WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Configuration,
                            error,
                        )
                    })?,
                None => process_descriptor,
            };
            // The composed host has installed all V1 domain producers and their
            // exact exit guards before this immutable descriptor can be announced.
            let metrics_registry = Arc::new(
                WorkerMetricsRegistry::new()
                    .and_then(|registry| {
                        registry.with_termination(services.root_producer_pool.termination())
                    })
                    .and_then(|registry| registry.with_process_memory(process_memory))
                    .and_then(|registry| {
                        registry
                            .with_transport_memory(readiness_runtime.transport_memory_observation())
                    })
                    .map_err(|error| {
                        WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Configuration,
                            error,
                        )
                    })?
                    .with_exchange_flow(Arc::clone(&services.execution_runtime))
                    .with_rpc_query_resources({
                        let host = Arc::clone(&services.node_execution_host);
                        Arc::new(move || host.query_resource_snapshot())
                    })
                    .with_worker_node(services.task_control.clone())
                    .with_inbound_retention(Arc::clone(&services.task_inbound_capabilities)),
            );
            let serving = services.worker_node.serving_observation();
            let node_info = NodeInfo::new(
                installation_id.as_str().to_owned(),
                process_descriptor.node_version().as_str().to_owned(),
                environment.clone(),
                false,
                started_at,
            )
            .routes(metrics_access, {
                let serving = Arc::clone(&serving);
                move || {
                    let state = serving.snapshot();
                    NodeInfoLifecycle {
                        started: state.started(),
                        shutting_down: state.is_draining(),
                    }
                }
            });
            metrics_http_server = Some(
                novarocks_node_management::management_http::PrimaryHttpServers::start(&primary_http, || {
                    let work = ManagementWork::default();
                    let work = match role_stop.clone() {
                        Some(stop) => {
                            work.with_role_stop(stop, || novarocks_worker_rpc::rpc_server::SHUTDOWN_DRAIN_TIMEOUT)
                        }
                        None => work,
                    };
                    #[cfg(novarocks_dev_controls)]
                    let work = work.with_test_scope(
                        test_session.as_ref().map(|session| session.scope().clone()),
                    );
                    let router = MetricsHttpServer::metrics_router(
                        metrics_access,
                        metrics_registry.clone(),
                        node_info.clone(),
                        work.clone(),
                    );
                    #[cfg(novarocks_dev_controls)]
                    let router = novarocks_node_management::management_http::ManagementResponseObservation::install(
                        test_session
                            .as_ref()
                            .and_then(|session| session.management_response.clone()),
                        router,
                    );
                    (router, work)
                })
                .map_err(|error| {
                    WorkerApplicationError::new(WorkerApplicationErrorKind::Start, error)
                })?,
            );
            // The participant owner, because an attempt is reachable only
            // through the one that installed it, and every intent's participant is
            // installed by the node execution host.
            let runtime_filter_authority: Arc<
                dyn novarocks_worker_execution::runtime_filter_ingress::WorkerRuntimeFilterParticipantAuthority,
            > = services.node_execution_host.clone();
            let runtime_filter_ingress =
                rpc_runtime_filter_envelope_ingress(runtime_filter_authority);
            #[cfg(novarocks_dev_controls)]
            if let Some(session) = &test_session {
                runtime_filter_ingress
                    .install_test_controls(session.rpc_controls.clone())
                    .map_err(|error| {
                        WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Configuration,
                            error,
                        )
                    })?;
            }
            let runtime_filter_ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress> =
                runtime_filter_ingress;
            let service = WorkerRpcService::new_observed(
                Arc::clone(&services.task_execution_ingress),
                Arc::clone(&services.node_execution_host)
                    as Arc<
                        dyn novarocks_worker_execution::worker_task_execution::CatalogReachabilityAuthority,
                    >,
                runtime_filter_ingress,
                Arc::clone(&services.exchange_receiver_port),
                Arc::clone(&services.task_inbound_capabilities),
                WorkerHeartbeatResponder::new(
                    process_descriptor.clone(),
                    Arc::clone(&serving),
                ),
                readiness_runtime.transport_memory_observation().cloned(),
            ).with_local_memory(local_memory);
            let service = match &services.catalog_manifest {
                Some((_, manifest)) => service
                    .with_catalog_manifest(Arc::clone(manifest))
                    .map_err(|error| {
                        WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Configuration,
                            error,
                        )
                    })?,
                None => service,
            };
            #[cfg(novarocks_dev_controls)]
            let service = match &test_session {
                Some(session) => service.with_test_controls(session.rpc_controls.clone()),
                None => service,
            };
            let root_reader = novarocks_worker_rpc::root_result_reader::RpcRootResultReader::new(
                services.task_control.clone(),
            );
            #[cfg(novarocks_dev_controls)]
            let root_reader = root_reader
                .with_test_controls(
                    test_session
                        .as_ref()
                        .map(|session| session.rpc_controls.clone()),
                )
                .with_observation_controls(
                    test_session
                        .as_ref()
                        .and_then(|session| session.observation.clone()),
                );
            // Demand registration arrives on Data, but must still be runnable
            // when all Data blocking threads are occupied delivering units.
            let control = RpcListener::start_backend_observed(
                &bind_host,
                control_grpc_port,
                service.clone(),
                Arc::clone(&rpc_trust),
                rpc_transport.incoming_adapter(),
                "worker-control",
                novarocks_rpc_codec::rpc::RpcEndpointDomain::WorkerControl,
                "rpc-backend-control-grpc",
                novarocks_worker_rpc::metrics::record_backend_rpc_authentication_failure,
                novarocks_worker_rpc::metrics::record_backend_rpc_tls_handshake_failure,
                rpc_ingress,
                transport_admission.clone(),
                TransportClass::Control,
                None,
                readiness_runtime.transport_memory_observation().cloned(),
#[cfg(novarocks_dev_controls)] None,
#[cfg(novarocks_dev_controls)] None,
            ).map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Start,
                    format!("start backend control gRPC server on {bind_host}:{control_grpc_port}: {error}"),
                )
            })?;

            let service = service.with_exchange_demand_runtime(control.runtime_handle());
            // Register Control for cleanup before the fallible Data bind.
            control_grpc_server = Some(control);
            grpc_server = Some(
                RpcListener::start_backend_observed(
                    &bind_host,
                    grpc_port,
                    service,
                    Arc::clone(&rpc_trust),
                    rpc_transport.incoming_adapter(),
                    "worker",
                    novarocks_rpc_codec::rpc::RpcEndpointDomain::WorkerData,
                    "rpc-backend-grpc",
                    novarocks_worker_rpc::metrics::record_backend_rpc_authentication_failure,
                    novarocks_worker_rpc::metrics::record_backend_rpc_tls_handshake_failure,
                    rpc_ingress,
                    transport_admission,
                    TransportClass::Data,
                    Some(Arc::new(root_reader)),
                    readiness_runtime.transport_memory_observation().cloned(),
                    #[cfg(novarocks_dev_controls)]
                    test_session.as_ref().map(|s| s.rpc_controls.clone()),
                    #[cfg(novarocks_dev_controls)]
                    test_session
                        .as_ref()
                        .and_then(|s| s.probe.as_ref())
                        .map(|c| c.cancellation()),
                )
                .map_err(|error| {
                    WorkerApplicationError::new(
                        WorkerApplicationErrorKind::Start,
                        format!("start backend gRPC server on {bind_host}:{grpc_port}: {error}"),
                    )
                })?,
            );

            check_worker_endpoints(
                &readiness_runtime,
                readiness_endpoint,
                control_readiness_endpoint,
                readiness_timeout,
            )
            .map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Readiness,
                    format!("advertised endpoint readiness failed: {error}"),
                )
            })?;

            let control_endpoint: Arc<str> = process_descriptor
                .control_endpoint()
                .rpc_endpoint()
                .to_string()
                .into();
            let announce_task = WorkerAnnounceSupervisor::start(
                announce,
                Arc::clone(&control_endpoint),
                rpc_trust,
                coordination,
                #[cfg(novarocks_dev_controls)]
                test_session.as_ref().map(|session| session.scope().clone()),
            )
            .map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Start,
                    format!("spawn backend announce service: {error}"),
                )
            })?;
            Ok((process_descriptor, control_endpoint, announce_task))
        })();

        let (process_descriptor, control_endpoint, announce_task) = match prepared {
            Ok(prepared) => prepared,
            Err(primary) => {
                if let Some(http) = &metrics_http_server {
                    http.begin_drain_at(
                        std::time::Instant::now(),
                        novarocks_worker_rpc::rpc_server::SHUTDOWN_DRAIN_TIMEOUT,
                    );
                }
                let admission = services.worker_node.begin_drain();
                #[cfg(novarocks_dev_controls)]
                let controls = test_session
                    .as_mut()
                    .map_or(Ok(()), |session| session.close_role_and_join());
                #[cfg(not(novarocks_dev_controls))]
                let controls = Ok(());
                let listeners =
                    close_rpc_ingress(grpc_server.as_mut(), control_grpc_server.as_mut());
                require_worker_drain(admission, &listeners);
                let workers = shutdown_worker(
                    services.worker_node,
                    &services.root_producer_pool,
                    &services.execution_runtime,
                    &services.task_completion_supervisor,
                    None,
                );
                #[cfg(novarocks_dev_controls)]
                let workers = combine_shutdown_results(
                    workers,
                    test_session
                        .as_mut()
                        .map_or(Ok(()), |session| session.finish_after_worker_exit()),
                );
                let metrics = metrics_http_server.map_or(
                    Ok(()),
                    novarocks_node_management::management_http::PrimaryHttpServers::stop,
                );
                return Err(append_cleanup_results(
                    primary,
                    [controls, workers, metrics],
                ));
            }
        };

        let metrics_http_server = metrics_http_server.expect("prepared management server");
        let grpc_server = grpc_server.expect("prepared Data server");
        let control_grpc_server = control_grpc_server.expect("prepared Control server");
        let ports = metrics_http_server.ready_fields();
        let grpc_port = grpc_server.bound_addr().port();
        let control_grpc_port = control_grpc_server.bound_addr().port();
        let process_id = process_descriptor.process_id();
        Ok(Self {
            #[cfg(novarocks_dev_controls)]
            test_session,
            ready_marker: format!(
                "{} role=worker grpc_port={grpc_port} control_grpc_port={control_grpc_port} advertise_host={} pid={} {ports} node_id={installation_id} environment={environment} process_id={process_id} control_endpoint={control_endpoint}",
                novarocks_observation_markers::READY,
                advertise_endpoint.host,
                std::process::id()
            ),
            grpc_server,
            control_grpc_server,
            execution_runtime: services.execution_runtime,
            memory_pump: services.memory_pump,
            root_producer_pool: services.root_producer_pool,
            task_completion_supervisor: services.task_completion_supervisor,
            worker_node: services.worker_node,
            metrics_http_server,
            process_descriptor,
            announce_task,
        })
    }
}

fn observe_shutdown(stage: &'static str) {
    tracing::debug!(
        process_id = std::process::id(),
        stage,
        "Backend physical shutdown progressed"
    );
}

fn close_rpc_ingress(
    mut data: Option<&mut RpcListener>,
    mut control: Option<&mut RpcListener>,
) -> Result<(), String> {
    if let Some(data) = data.as_deref_mut() {
        data.begin_stop();
    }
    if let Some(control) = control.as_deref_mut() {
        control.begin_stop();
    }
    let data = data.map_or(Ok(()), RpcListener::stop);
    observe_shutdown("data_listener_joined");
    let control = control.map_or(Ok(()), RpcListener::stop);
    observe_shutdown("control_listener_joined");
    combine_shutdown_results(data, control)
}

fn require_worker_drain<E: fmt::Display>(admission: Result<(), E>, ingress: &Result<(), String>) {
    if let Err(error) = admission {
        novarocks_process_stop::stop(
            novarocks_process_stop::Category::SharedCorruption,
            "worker_node",
            &format!("Worker Node refused process admission drain: {error}"),
        );
    }
    if let Err(error) = ingress {
        // The original Node can end replay retention only after real closure.
        novarocks_process_stop::stop(
            novarocks_process_stop::Category::SharedCorruption,
            "worker_node",
            &format!("RPC listener closure remains unproved: {error}"),
        );
    }
}

fn shutdown_worker(
    worker_node: WorkerNodeRuntime,
    root_producers: &RootProducerPool,
    execution: &ExecutionRuntime,
    completions: &novarocks_worker::TaskCompletionSupervisor,
    deadline: Option<std::time::Instant>,
) -> Result<(), String> {
    let expired = || deadline.is_some_and(|at| std::time::Instant::now() >= at);
    if expired() {
        std::mem::forget(worker_node);
        return Err("process shutdown expired before actual ingress confirmation".into());
    }
    worker_node
        .confirm_ingress_closed()
        .unwrap_or_else(|error| {
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "worker_node",
                &format!("Worker Node refused actual RPC ingress closure: {error}"),
            );
        });
    // All original input bodies have left; then join the producer/driver and
    // sink owners before collecting their completion facts from the Worker.
    let producers = root_producers.shutdown();
    observe_shutdown("root_producers_joined");
    let drivers = execution
        .shutdown_driver_execution()
        .map_err(|cause| cause.safe_detail().to_string());
    observe_shutdown("drivers_joined");
    let sink = execution
        .shutdown_sink_io()
        .map_err(|cause| cause.safe_detail().to_string());
    observe_shutdown("sink_io_joined");
    let completions = completions.shutdown();
    observe_shutdown("completion_supervisor_joined");
    if let Err((error, original)) = worker_node.drain_and_join() {
        let _original = std::mem::ManuallyDrop::new(original);
        if expired() {
            return Err("process shutdown expired during node join".into());
        }
        novarocks_process_stop::stop(
            novarocks_process_stop::Category::SharedCorruption,
            "worker_node",
            &format!("physical join failed: {error}"),
        );
    }
    observe_shutdown("worker_node_joined");
    combine_shutdown_results(
        combine_shutdown_results(producers, drivers),
        combine_shutdown_results(sink, completions),
    )
}

#[cfg(test)]
fn combine_primary_and_shutdown(
    primary: Result<(), WorkerApplicationError>,
    shutdown: Result<(), WorkerApplicationError>,
) -> Result<(), WorkerApplicationError> {
    match (primary, shutdown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(shutdown)) => Err(shutdown),
        (Err(primary), Err(shutdown)) => Err(primary.with_cleanup_context(shutdown)),
    }
}

fn append_cleanup_results(
    mut primary: WorkerApplicationError,
    cleanup_results: impl IntoIterator<Item = Result<(), String>>,
) -> WorkerApplicationError {
    for cleanup_result in cleanup_results {
        if let Err(cleanup_error) = cleanup_result {
            primary = primary.with_cleanup_context(cleanup_error);
        }
    }
    primary
}

pub(crate) fn combine_shutdown_results(
    listener: Result<(), String>,
    sweep: Result<(), String>,
) -> Result<(), String> {
    match (listener, sweep) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(sweep), Err(resources)) => Err(format!("{sweep}; {resources}")),
    }
}

#[cfg(test)]
#[path = "worker_application_host_tests.rs"]
mod application_host_tests;

#[cfg(test)]
pub(crate) fn test_compiled_static_plan() -> CompiledStaticPlan {
    let limits = novarocks_plan_codec::physical_package_v2::testkit::decode_limits();
    let model = Arc::new(FragmentDecodeResourceModel::try_new(&CompositionControl).unwrap());
    CompiledStaticPlan {
        compiler: Arc::new(
            novarocks_worker_execution::execution_fixture::interpreter_with_functions(Arc::new(
                novarocks_execution_testkit::rand_subset(),
            )),
        ),
        admission: Arc::new(StaticPackageAdmission::new(model, limits.wire)),
    }
}

#[cfg(test)]
mod tests;

use novarocks_worker_rpc::{
    RpcListener, WorkerDataRuntime, WorkerRpcTransport, task_protocol::TaskExecutionIngress,
    worker_heartbeat::WorkerHeartbeatResponder,
};
