mod worker_node_config;

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use novarocks_cluster_types::NodeVersion;
use novarocks_cluster_types::{AdvertiseEndpoint, RpcEndpoint, WorkerProcessId};
use novarocks_connector_contract::PureProviderProgramCatalog;
use novarocks_execution::runtime::execution_runtime::{
    ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig,
};
use novarocks_execution_types::{
    CatalogManagementMode, CatalogManifest, CatalogManifestCommitment, RuntimeEndpoint,
    WorkerProcessDescriptor,
};
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_memory::MemoryAuthority;
use novarocks_plan_codec::physical_package_v2::PackageDecodeLimits;
use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
use novarocks_rpc_trust::{RpcProcessIdentity, RpcTrust};
#[cfg(test)]
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_spi::connector::{CatalogProperties, ConnectorExecutionRoleBindingFactory};
use novarocks_worker::{
    CatalogManager, CatalogManagerConfig, ConnectorExecutionRoleBindingFactorySet,
    WorkerAdmissionEpochAuthority, WorkerResultRetainedLimits,
};

// backend application composition and lifecycle owner.

use crate::management_http::{ManagementWork, MetricsHttpServer};
use crate::role_stop::RoleStop;
use crate::root_result_session::{RootProducerLimits, RootProducerPool};
use crate::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
use crate::runtime_filter_ingress::rpc_runtime_filter_envelope_ingress;
use crate::runtime_filter_participant::WorkerRuntimeFilterParticipantFactory;
use crate::static_package_admission::StaticPackageAdmission;
use crate::task_execution_observation::worker_task_execution_ports;
use crate::task_result_writer::rpc_result_writer;
use crate::worker_metrics::WorkerMetricsRegistry;
use crate::worker_node_ingress::WorkerNodeTaskIngress;
use crate::worker_rpc_service::WorkerRpcService;
use crate::worker_task_execution::{CompiledPackageCompiler, CompiledPackageInterpreter};
use crate::{
    RpcListener, WorkerDataRuntime, WorkerRpcTransport,
    runtime_filter_rpc::WorkerRuntimeFilterEnvelopeIngress,
    task_protocol::TaskExecutionIngress,
    worker_announce::{WorkerAnnounceConfig, WorkerAnnounceSupervisor},
    worker_heartbeat::WorkerHeartbeatResponder,
    worker_readiness::wait_for_backend_rpc_endpoint_ready,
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
use novarocks_execution_types::task_execution::identity::ParticipationRef;
#[cfg(test)]
use novarocks_execution_types::task_execution::operation::{
    ParticipationDomainUpdate, TaskDomainUpdate,
};
#[cfg(test)]
use novarocks_execution_types::task_execution::status::TaskFailureCategory;
use novarocks_http_access::{NodeInfo, NodeInfoLifecycle};
#[cfg(test)]
use novarocks_worker::ParticipationHost;
#[cfg(test)]
use novarocks_worker::ReleasedParticipationEvidence;
#[cfg(test)]
use novarocks_worker::TaskStatusReporter;
#[cfg(test)]
use novarocks_worker::{HostRejection, RunnableTask, SharedFactsRequest, TaskExecutionHost};
use novarocks_worker::{WorkerNodeRuntime, WorkerTaskControl};

const READINESS_TIMEOUT: Duration = Duration::from_secs(5);
pub struct WorkerServerConfig {
    /// Executable-frozen diagnostic source identity.
    pub build_identity: String,
    pub started_at: std::time::Instant,
    #[cfg(novarocks_dev_controls)]
    pub test_session: Option<crate::worker_test_session::BackendTestSessionConfig>,
    pub bind_host: String,
    pub grpc_port: u16,
    pub control_grpc_port: u16,
    pub metrics_http_port: u16,
    pub metrics_bind_ip: std::net::IpAddr,
    pub metrics_access: novarocks_http_access::HttpAccess,
    pub installation_id: novarocks_cluster_types::InstallationNodeId,
    pub environment: String,
    pub rpc_ingress: crate::rpc_server::RpcIngressConfig,
    pub advertise_endpoint: AdvertiseEndpoint,
    pub advertise_control_endpoint: AdvertiseEndpoint,
    /// Server-resolved RPC caller authentication and transport material.
    /// Backend receives this immutable capability and never reads trust source
    /// configuration or credentials itself.
    pub native_trust: Arc<RpcTrust>,
    /// The Server's immutable release version advertised in membership.
    pub node_version: NodeVersion,
    /// Process-wide immutable engine function metadata and implementations.
    pub function_set: Arc<SealedExecutionFunctionSet>,
    /// The one memory capacity authority this OS process was given.
    ///
    /// The backend receives a handle, never the right to install a second
    /// authority: a capacity bound belongs to the process, and a role that
    /// could mint its own would be governing a budget nobody else can see.
    pub memory_authority: Arc<MemoryAuthority>,
    pub query_work_limit: Option<std::num::NonZeroU64>,
    pub node_query_limit: Option<std::num::NonZeroU64>,
    pub rpc_transport: WorkerRpcTransport,
    pub announce: WorkerAnnounceConfig,
    /// Server-validated hierarchy for retained query results.
    pub result_retained_limits: WorkerResultRetainedLimits,
    /// Independent finite CPU/installation/stack resources for root encoding.
    pub root_producer_limits: RootProducerLimits,

    pub preparation_limits: novarocks_worker::TaskPreparationLimits,
    pub execution_runtime_config: ExecutionRuntimeConfig,
    /// Server-validated structural limits for the exchange protocol.
    pub exchange_flow_limits: ExchangeFlowLimits,
    pub scan_preparation_config: novarocks_worker::ScanPreparationConfig,
    /// The Server's scan I/O runtime. Typed scan streams are polled and
    /// closed in its runtime context, where their I/O waits and timers live.
    pub scan_stream_runtime: tokio::runtime::Handle,
    /// Server-frozen bounded failure and provider-bind policy for the BE
    /// catalog manager.
    pub catalog_manager_config: CatalogManagerConfig,
    pub catalog_deployment: Option<BackendCatalogDeployment>,
    /// Provider-owned complete BE role factories. The backend seals exactly
    /// one factory per provider kind before query lifecycle admission.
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
        providers: Arc<PureProviderProgramCatalog<E>>,
    ) -> Self
    where
        E: std::error::Error
            + novarocks_execution_types::failure::FailureProjection
            + Send
            + Sync
            + 'static,
        PureProviderProgramCatalog<E>: Send + Sync,
    {
        let admission = Arc::new(StaticPackageAdmission::new(
            Arc::clone(&model),
            decode_limits.wire,
        ));
        let compiler: Arc<dyn CompiledPackageCompiler> = Arc::new(CompiledPackageInterpreter::new(
            model,
            decode_limits,
            functions,
            providers,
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
    root_producer_pool: Arc<RootProducerPool>,
    task_completion_supervisor: Arc<novarocks_worker::TaskCompletionSupervisor>,
    worker_node: WorkerNodeRuntime,
    metrics_http_server: MetricsHttpServer,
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
    /// needs it directly, for the same reason: an `EstablishParticipation`
    /// install is the only place a task-protocol query's participant exists.
    participation_host: Arc<crate::worker_task_execution::RpcParticipationHost>,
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

/// The participation half of the execution binding the task protocol owner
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
struct UnroutedParticipationHost;

#[cfg(test)]
impl ParticipationHost for UnroutedParticipationHost {
    fn materialize(&self, _request: SharedFactsRequest<'_>) -> Result<(), HostRejection> {
        Err(HostRejection::from_domain(
            TaskFailureCategory::Internal,
            UnroutedBinding,
        ))
    }

    fn release(&self, _participation: ParticipationRef) -> ReleasedParticipationEvidence {
        ReleasedParticipationEvidence::none()
    }

    fn advance_shared_domain(
        &self,
        _participation: ParticipationRef,
        _domain: &ParticipationDomainUpdate,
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
    fn close_participation_admission(&self, _participation: ParticipationRef) {}

    fn forget_participation_admission(&self, _participation: ParticipationRef) {}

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
    memory_authority: Arc<MemoryAuthority>,
    query_work_limit: Option<std::num::NonZeroU64>,
    node_query_limit: Option<std::num::NonZeroU64>,
}

impl BackendExecutionRuntimeInput {
    fn new(
        config: ExecutionRuntimeConfig,
        function_set: Arc<SealedExecutionFunctionSet>,
        memory_authority: Arc<MemoryAuthority>,
    ) -> Self {
        Self {
            config,
            exchange_flow_limits: ExchangeFlowLimits::default(),
            function_set,
            memory_authority,
            query_work_limit: None,
            node_query_limit: None,
        }
    }

    fn with_query_memory_limits(
        mut self,
        work: Option<std::num::NonZeroU64>,
        node_query: Option<std::num::NonZeroU64>,
    ) -> Self {
        self.query_work_limit = work;
        self.node_query_limit = node_query;
        self
    }

    fn with_exchange_flow_limits(mut self, limits: ExchangeFlowLimits) -> Self {
        self.exchange_flow_limits = limits;
        self
    }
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
    root_producer_limits: RootProducerLimits,

    preparation_limits: novarocks_worker::TaskPreparationLimits,
    scan_stream_host: novarocks_worker::ScanStreamHost,
    catalog_manager_config: CatalogManagerConfig,
    catalog_deployment: Option<BackendCatalogDeployment>,
    execution_role_binding_factories: &[Arc<dyn ConnectorExecutionRoleBindingFactory>],
    static_plan_interpreter: CompiledStaticPlan,
    rpc_ingress: crate::rpc_server::RpcIngressConfig,
    #[cfg(novarocks_dev_controls)] test_session: Option<
        &crate::worker_test_session::BackendTestSession,
    >,
) -> Result<WorkerApplicationServices, WorkerApplicationError> {
    let BackendExecutionRuntimeInput {
        config: execution_runtime_config,
        exchange_flow_limits,
        function_set,
        memory_authority,
        query_work_limit,
        node_query_limit,
    } = execution;
    let execution_runtime = Arc::new(
        ExecutionRuntime::new_with_exchange_flow_limits(
            execution_runtime_config,
            Arc::clone(&function_set),
            Arc::clone(&memory_authority),
            exchange_flow_limits,
        )
        .map_err(|error| {
            WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
        })?,
    );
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
    let runtime_filter_factory = WorkerRuntimeFilterParticipantFactory::new(data_runtime.clone());
    let queries =
        crate::rpc_query_context::RpcQueryContextRuntime::new(Arc::clone(&memory_authority))
            .with_query_work_limit(query_work_limit)
            .with_node_query_limit(node_query_limit);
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
    let rpc_participation_host = crate::worker_task_execution::RpcParticipationHost::new(
        queries.clone(),
        Arc::clone(&catalog_manager),
        Arc::clone(&execution_role_binding_factories),
        Arc::new(move |execution_id, contribution, work| {
            runtime_filter_factory.install(execution_id, contribution, work)
        }),
        data_runtime.clone(),
        Arc::downgrade(&execution_runtime),
    )
    .with_catalog_management_mode(catalog_manifest.as_ref().map(|(mode, _)| *mode));
    #[cfg(novarocks_dev_controls)]
    let rpc_participation_host = match test_session {
        Some(session) => {
            rpc_participation_host.with_test_controls(Some(session.rpc_controls.clone()))
        }
        None => rpc_participation_host,
    };
    #[cfg(novarocks_dev_controls)]
    let rpc_participation_host = match test_session.and_then(|session| session.observation.as_ref())
    {
        Some(observation) => {
            rpc_participation_host.with_observation_controls(Some(observation.clone()))
        }
        None => rpc_participation_host,
    };
    let rpc_participation_host = Arc::new(rpc_participation_host);
    let inbound_capabilities = novarocks_worker::TaskInboundCapabilities::new();
    let root_producer_service = memory_authority.root().create_lane_shards();
    let root_producer_pool = RootProducerPool::start(
        root_producer_limits,
        &root_producer_service,
        execution_runtime.execution_health(),
        #[cfg(test)]
        Arc::clone(&result_retained_budget),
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
    let execution_host = crate::worker_task_execution::RpcTaskExecutionHost::new(
        compiler,
        queries,
        Arc::clone(&rpc_participation_host)
            as Arc<dyn crate::worker_task_execution::TaskParticipationFacts>,
        Arc::clone(&inbound_capabilities),
        novarocks_native_adapter::exchange_transmitter::grpc_exchange_transmitter(
            data_runtime.clone(),
            execution_runtime.exchange_flow_limits().transport_timeout(),
            Arc::clone(&inbound_capabilities),
            #[cfg(novarocks_dev_controls)]
            test_session.map(|session| crate::exchange_transmitter::ExchangeTestHooks {
                observations: session.observation.clone(),
                faults: Arc::clone(&session.rpc_controls),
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
    let worker_count = |count| {
        std::num::NonZeroUsize::new(count).ok_or_else(|| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                "Worker physical executor count must be positive",
            )
        })
    };
    let resolved = worker_node_config::ResolvedWorkerNodeConfig::try_new(
        rpc_ingress,
        preparation_limits,
        novarocks_worker::NodeWorkers {
            pollers: worker_count(1)?,
            participation_materialization: worker_count(rpc_ingress.control_worker_threads)?,
            participation_cleanup: worker_count(rpc_ingress.control_worker_threads)?,
            establish_getters: worker_count(rpc_ingress.worker_threads)?,
            establish_cleanup: worker_count(rpc_ingress.control_worker_threads)?,
            loading: worker_count(preparation_limits.workers())?,
            preparation: worker_count(preparation_limits.workers())?,
            lifecycle: worker_count(rpc_ingress.control_worker_threads)?,
        },
    )
    .map_err(|error| {
        WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error.to_string())
    })?;
    // One fresh issuer for this process-local ledger, with its initial frontier.
    let issuer_bytes = uuid::Uuid::now_v7().into_bytes();
    let issuer = issuer_bytes[8..].try_into().expect("UUID issuer width");
    let initial_admission_epoch =
        novarocks_execution_types::AdmissionEpochCapability::try_from_issuer_and_stamp(issuer, 1)
            .expect("UUID variant makes issuer nonzero");
    // A declared test refinement uses the same actual execution Host as the
    // Worker Node. This port cannot submit or reconstruct an UpdateTask.
    #[cfg(novarocks_dev_controls)]
    let test_update_host: Arc<dyn novarocks_worker::TaskExecutionHost> = execution_host.clone();
    let worker_node = WorkerNodeRuntime::start_prepared(novarocks_worker::WorkerNodeConfig {
        observation: crate::worker_node_projection::observation_projection(),
        backend: worker_process_id,
        initial_admission_epoch,
        clock: Arc::new(novarocks_worker::ProcessMonotonicClock::new()),
        participation_factory: rpc_participation_host.clone(),
        execution: execution_host,
        execution_ports: worker_task_execution_ports(
            execution_runtime.execution_health(),
            #[cfg(novarocks_dev_controls)]
            test_session.and_then(|session| session.observation.clone()),
            #[cfg(novarocks_dev_controls)]
            test_session.and_then(|session| session.participation_observer()),
        )
        .with_node_memory(execution_runtime.node_memory().clone()),
        control: resolved.control,
        participation: resolved.participation,
        tickets: resolved.tickets,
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
        admission,
        rpc_participation_host.clone(),
    );
    #[cfg(novarocks_dev_controls)]
    if let Some(session) = test_session {
        task_execution_ingress
            .install_test_controls(
                session.rpc_controls.clone(),
                test_update_host,
                session
                    .scope()
                    .grants_for(novarocks_failpoint::ROLE_LIFECYCLE_DOMAIN)
                    .iter()
                    .any(|grant| {
                        grant.parameters()["point"] == novarocks_failpoint::ROLE_AFTER_WORKER_DRAIN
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
        root_producer_pool,
        exchange_receiver_port,
        worker_node,
        task_control,
        task_completion_supervisor,
        task_execution_ingress,
        task_inbound_capabilities: inbound_capabilities,
        participation_host: rpc_participation_host,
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

    pub fn maintain_memory(&self, budget: usize) {
        let coverage = self.execution_runtime.node_memory().maintain(budget);
        self.reconsider_exchange_work_refunds(&coverage);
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
        self.metrics_http_server
            .begin_drain_at(decided_at, crate::rpc_server::SHUTDOWN_DRAIN_TIMEOUT);
        self.worker_node.begin_drain().map_err(|error| {
            WorkerApplicationError::new(WorkerApplicationErrorKind::Shutdown, error)
        })?;
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    pub async fn hold_role_test_point(
        &self,
        point: &'static str,
    ) -> Result<(), WorkerApplicationError> {
        if let Some(session) = &self.test_session {
            crate::role_test_control::hold(session.scope(), point)
                .await
                .map_err(|error| {
                    WorkerApplicationError::new(WorkerApplicationErrorKind::Supervision, error)
                })?;
        }
        Ok(())
    }

    pub fn reconsider_exchange_work_refunds(&self, coverage: &novarocks_memory::CoverageReceipt) {
        self.execution_runtime
            .exchange_registry()
            .poll_waiting_work_refunds(Some(coverage));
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
        observe(
            "execution_exit",
            Ok(self
                .execution_runtime
                .execution_health()
                .failure()
                .map(|fault| fault.to_string())),
        )
        .or_else(|| observe("grpc_listener", self.grpc_server.poll_failure()))
        .or_else(|| {
            observe(
                "control_grpc_listener",
                self.control_grpc_server.poll_failure(),
            )
        })
        .or_else(|| observe("metrics_http", self.metrics_http_server.poll_failure()))
        .or_else(|| {
            observe(
                "task_completion_supervisor",
                Ok(self.task_completion_supervisor.poll_failure()),
            )
        })
        .unwrap_or(Ok(None))
    }

    pub fn shutdown(mut self) -> Result<(), WorkerApplicationError> {
        observe_shutdown("started");
        let admission = self.begin_drain(std::time::Instant::now());
        #[cfg(novarocks_dev_controls)]
        let controls_result = self
            .test_session
            .as_mut()
            .map_or(Ok(()), |session| session.close_role_and_join());
        let announce_result = self.announce_task.stop();
        observe_shutdown("announce_joined");
        let listener_shutdown = close_rpc_ingress(
            Some(&mut self.grpc_server),
            Some(&mut self.control_grpc_server),
        );
        require_worker_drain(admission, &listener_shutdown);
        let node_result = shutdown_worker(
            self.worker_node,
            &self.root_producer_pool,
            &self.execution_runtime,
            &self.task_completion_supervisor,
        );
        #[cfg(novarocks_dev_controls)]
        let node_result = combine_shutdown_results(controls_result, node_result);
        #[cfg(novarocks_dev_controls)]
        let node_result = combine_shutdown_results(
            node_result,
            self.test_session
                .as_mut()
                .map_or(Ok(()), |session| session.join_participation_output()),
        );
        let metrics_result = self.metrics_http_server.stop();
        combine_shutdown_results(
            combine_shutdown_results(announce_result, node_result),
            metrics_result,
        )
        .map_err(|error| WorkerApplicationError::new(WorkerApplicationErrorKind::Shutdown, error))
    }

    fn prepare_with_readiness_timeout(
        config: WorkerServerConfig,
        data_runtime: WorkerDataRuntime,
        role_stop: Option<RoleStop>,
        readiness_timeout: Duration,
    ) -> Result<Self, WorkerApplicationError> {
        let WorkerServerConfig {
            build_identity,
            started_at,
            #[cfg(novarocks_dev_controls)]
            test_session,
            bind_host,
            grpc_port,
            control_grpc_port,
            metrics_http_port,
            metrics_bind_ip,
            metrics_access,
            installation_id,
            environment,
            rpc_ingress,
            advertise_endpoint,
            advertise_control_endpoint,
            native_trust,
            node_version,
            function_set,
            memory_authority,
            query_work_limit,
            node_query_limit,
            rpc_transport,
            announce,
            result_retained_limits,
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
        crate::rpc_fd_capacity::verify_rpc_file_descriptor_capacity_for_role(
            novarocks_cluster_types::ClusterRole::Worker,
        )
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("verify backend RPC file descriptor baseline: {error}"),
            )
        })?;
        let bounded_root_process_bytes = usize::try_from(
            novarocks_execution_types::result_support::ResultSupportGeometry::V1
                .root_joint_retained_bytes_per_process,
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
        // The frozen transport geometry is refused here if inconsistent; the
        // count part of its envelope is logged. Per-object coefficients are
        // frozen by P00b, so no byte bound is claimed before then.
        let transport_geometry = crate::rpc_transport_geometry::validate_rpc_transport_geometry(
            &novarocks_execution_types::result_support::ResultSupportGeometry::V1,
        )
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("validate RPC transport geometry: {error}"),
            )
        })?;
        // One process-wide RPC connection admission: physical and handshake
        // positions per transport class and served stream positions per lane,
        // held outside the HTTP/2 stack. Metrics only observe it.
        let transport_admission = RpcTransportAdmission::backend(Some(
            crate::worker_metrics::backend_rpc_transport_observer(),
        ))
        .map_err(|error| {
            WorkerApplicationError::new(
                WorkerApplicationErrorKind::Configuration,
                format!("compose RPC transport admission: {error}"),
            )
        })?;
        tracing::info!(
            data_positions = transport_admission.positions(TransportClass::Data),
            control_positions = transport_admission.positions(TransportClass::Control),
            data_handshakes = transport_admission.handshake_positions(TransportClass::Data),
            control_handshakes = transport_admission.handshake_positions(TransportClass::Control),
            connections = transport_geometry.backend.connections,
            streams = transport_geometry.backend.streams,
            structural_bytes = transport_geometry.backend.structural_bytes,
            rpc_sockets = transport_geometry.backend_socket_positions,
            coefficients_frozen = transport_geometry.backend.coefficients.is_some(),
            "RPC transport admission composed; envelope count part only until P00b \
             freezes per-object coefficients"
        );
        let root_ingress_limit = transport_admission.root_result_ingress_owner_limit();
        match transport_geometry.backend_root_encoding_report(
            &novarocks_execution_types::result_support::ResultSupportGeometry::V1,
            root_process_limit.get(),
            root_ingress_limit,
        ) {
            Ok(report) => tracing::info!(
                root_process_limit_bytes = report.root_process_limit_bytes,
                root_ingress_owner_limit = report.ingress_owner_limit,
                root_data_owner_limit = report.data_owner_limit,
                lane_structural_bytes = transport_geometry.backend.structural_bytes,
                root_encoding_requested_bytes = report.encoding_requested_bytes,
                known_structural_bytes = report.known_structural_bytes,
                "BE RPC transport known structural request bytes"
            ),
            Err(error) => tracing::warn!(
                %error,
                root_process_limit_bytes = root_process_limit.get(),
                root_ingress_owner_limit = root_ingress_limit,
                "BE RPC transport Root encoding request bound unavailable"
            ),
        }
        // The same process identity signs RPC calls and appears in the
        // announce, heartbeat and local execution owners. Bind before channels
        // or role workers can issue an outbound RPC.
        let worker_process_id = WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7())
            .expect("fresh UUIDv7 is a valid WorkerProcessId");
        let identity = RpcProcessIdentity::Worker(worker_process_id);
        native_trust
            .bind_process_identity(identity)
            .map_err(|error| {
                WorkerApplicationError::new(WorkerApplicationErrorKind::Configuration, error)
            })?;
        data_runtime
            .native_trust()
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
            memory_authority.root().create_lane_shards(),
        );
        let services = compose_worker_application_services(
            data_runtime,
            worker_process_id,
            BackendExecutionRuntimeInput::new(
                execution_runtime_config,
                function_set,
                memory_authority,
            )
            .with_exchange_flow_limits(exchange_flow_limits)
            .with_query_memory_limits(query_work_limit, node_query_limit),
            result_retained_limits,
            result_retained_budget,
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
                native_trust.deployment_id().as_str(),
                &build_identity,
                node_version,
                preparation_limits.per_participation(),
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
            let root_support = novarocks_execution_types::result_support::BoundedRootSupport::new(
                process_descriptor.control_endpoint().clone(),
                novarocks_result_types::RootProfileId::V1,
            );
            let process_descriptor = process_descriptor
                .with_bounded_root_support(root_support)
                .map_err(|error| {
                    WorkerApplicationError::new(
                        WorkerApplicationErrorKind::Configuration,
                        format!("advertise backend bounded root support: {error}"),
                    )
                })?;
            let metrics_registry = Arc::new(
                WorkerMetricsRegistry::new()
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
                        let host = Arc::clone(&services.participation_host);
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
            let management_work = ManagementWork::default();
            let management_work = match role_stop {
                Some(stop) => management_work
                    .with_role_stop(stop, || crate::rpc_server::SHUTDOWN_DRAIN_TIMEOUT),
                None => management_work,
            };
            metrics_http_server = Some(
                MetricsHttpServer::start(
                    std::net::SocketAddr::new(metrics_bind_ip, metrics_http_port),
                    metrics_access,
                    metrics_registry,
                    node_info,
                    management_work,
                    #[cfg(novarocks_dev_controls)]
                    test_session
                        .as_ref()
                        .and_then(|session| session.management_response.clone()),
                    #[cfg(novarocks_dev_controls)]
                    test_session.as_ref().map(|session| session.scope().clone()),
                )
                .map_err(|error| {
                    WorkerApplicationError::new(WorkerApplicationErrorKind::Start, error)
                })?,
            );
            // The participant owner, because an attempt is reachable only
            // through the one that installed it, and every intent's participant is
            // installed by the participation host.
            let runtime_filter_authority: Arc<
                dyn crate::runtime_filter_ingress::WorkerRuntimeFilterParticipantAuthority,
            > = services.participation_host.clone();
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
            let admission_epoch: Arc<dyn WorkerAdmissionEpochAuthority> =
                Arc::new(services.task_control.clone());
            let service = WorkerRpcService::new_observed(
                Arc::clone(&services.task_execution_ingress),
                Arc::clone(&services.participation_host)
                    as Arc<
                        dyn novarocks_native_adapter::catalog_prune_rpc::CatalogReachabilityAuthority,
                    >,
                runtime_filter_ingress,
                Arc::clone(&services.exchange_receiver_port),
                Arc::clone(&services.task_inbound_capabilities),
                WorkerHeartbeatResponder::new(
                    process_descriptor.clone(),
                    Arc::clone(&serving),
                    admission_epoch,
                ),
                readiness_runtime.transport_memory_observation().cloned(),
            );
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
            let root_reader =
                novarocks_native_adapter::root_result_reader::RpcRootResultReader::new(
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
            grpc_server = Some(RpcListener::start_backend_observed(
                &bind_host,
                grpc_port,
                service.clone(),
                Arc::clone(&native_trust),
                rpc_transport.incoming_adapter(),
                "worker",
                novarocks_proto_codec::rpc::RpcEndpointDomain::WorkerData,
                "rpc-backend-grpc",
                novarocks_native_adapter::worker_metrics::record_backend_rpc_authentication_failure,
                novarocks_native_adapter::worker_metrics::record_backend_rpc_tls_handshake_failure,
                rpc_ingress,
                transport_admission.clone(),
                TransportClass::Data,
                Some(Arc::new(root_reader)),
                readiness_runtime.transport_memory_observation().cloned(),
            ).map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Start,
                    format!("start backend gRPC server on {bind_host}:{grpc_port}: {error}"),
                )
            })?);

            control_grpc_server = Some(RpcListener::start_backend_observed(
                &bind_host,
                control_grpc_port,
                service,
                Arc::clone(&native_trust),
                rpc_transport.incoming_adapter(),
                "worker-control",
                novarocks_proto_codec::rpc::RpcEndpointDomain::WorkerControl,
                "rpc-backend-control-grpc",
                novarocks_native_adapter::worker_metrics::record_backend_rpc_authentication_failure,
                novarocks_native_adapter::worker_metrics::record_backend_rpc_tls_handshake_failure,
                rpc_ingress,
                transport_admission,
                TransportClass::Control,
                None,
                readiness_runtime.transport_memory_observation().cloned(),
            ).map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Start,
                    format!("start backend control gRPC server on {bind_host}:{control_grpc_port}: {error}"),
                )
            })?);

            for (endpoint, class) in [
                (readiness_endpoint, TransportClass::Data),
                (control_readiness_endpoint, TransportClass::Control),
            ] {
                wait_for_backend_rpc_endpoint_ready(
                    &readiness_runtime,
                    endpoint,
                    class,
                    readiness_timeout,
                )
                .map_err(|error| {
                    WorkerApplicationError::new(
                        WorkerApplicationErrorKind::Readiness,
                        format!("advertised endpoint readiness failed: {error}"),
                    )
                })?;
            }

            let control_endpoint: Arc<str> = process_descriptor
                .control_endpoint()
                .rpc_endpoint()
                .to_string()
                .into();
            let announce_task = WorkerAnnounceSupervisor::start(
                announce,
                Arc::clone(&control_endpoint),
                native_trust,
                #[cfg(novarocks_dev_controls)]
                test_session.as_ref().is_some_and(|session| {
                    session
                        .scope()
                        .grants_for(crate::role_test_control::DOMAIN)
                        .iter()
                        .any(|grant| {
                            grant.parameters()["point"].as_str()
                                == Some(crate::role_test_control::BEFORE_READY)
                        })
                }),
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
                    http.begin_stop(crate::rpc_server::SHUTDOWN_DRAIN_TIMEOUT);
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
                );
                #[cfg(novarocks_dev_controls)]
                let workers = combine_shutdown_results(
                    workers,
                    test_session
                        .as_mut()
                        .map_or(Ok(()), |session| session.join_participation_output()),
                );
                let metrics = metrics_http_server.map_or(Ok(()), MetricsHttpServer::stop);
                return Err(append_cleanup_results(
                    primary,
                    [controls, workers, metrics],
                ));
            }
        };

        let metrics_http_server = metrics_http_server.expect("prepared management server");
        let grpc_server = grpc_server.expect("prepared Data server");
        let control_grpc_server = control_grpc_server.expect("prepared Control server");
        let main_http_port = metrics_http_server.bound_addr().port();
        let grpc_port = grpc_server.bound_addr().port();
        let control_grpc_port = control_grpc_server.bound_addr().port();
        let process_id = process_descriptor.process_id();
        Ok(Self {
            #[cfg(novarocks_dev_controls)]
            test_session,
            ready_marker: format!(
                "{} role=worker grpc_port={grpc_port} control_grpc_port={control_grpc_port} advertise_host={} pid={} http_port={main_http_port} node_id={installation_id} environment={environment} process_id={process_id} control_endpoint={control_endpoint}",
                novarocks_failpoint::observation_marker::READY,
                advertise_endpoint.host,
                std::process::id()
            ),
            grpc_server,
            control_grpc_server,
            execution_runtime: services.execution_runtime,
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
        tracing::error!(%error, "Worker Node refused process admission drain");
        std::process::abort();
    }
    if let Err(error) = ingress {
        // The original Node can end replay retention only after real closure.
        tracing::error!(%error, "RPC listener closure remains unproved");
        std::process::abort();
    }
}

fn shutdown_worker(
    worker_node: WorkerNodeRuntime,
    root_producers: &RootProducerPool,
    execution: &ExecutionRuntime,
    completions: &novarocks_worker::TaskCompletionSupervisor,
) -> Result<(), String> {
    worker_node
        .confirm_ingress_closed()
        .unwrap_or_else(|error| {
            tracing::error!(%error, "Worker Node refused actual RPC ingress closure");
            std::process::abort();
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
    worker_node
        .drain_and_join()
        .unwrap_or_else(|(error, original)| {
            let _original = std::mem::ManuallyDrop::new(original);
            tracing::error!(%error, "Worker Node physical join failed");
            std::process::abort();
        });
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

fn combine_shutdown_results(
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
    let limits = novarocks_plan_codec::physical_package_v2::test_support::decode_limits();
    let model = Arc::new(FragmentDecodeResourceModel::try_new(&CompositionControl).unwrap());
    CompiledStaticPlan {
        compiler: Arc::new(
            crate::worker_task_execution::execution_host::tests::compiled_package_host::interpreter(
            ),
        ),
        admission: Arc::new(StaticPackageAdmission::new(model, limits.wire)),
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, LazyLock, Mutex};
    use std::time::Duration;

    use super::{
        BackendExecutionRuntimeInput, CompiledStaticPlan, ParticipationRef,
        UnroutedParticipationHost, UnroutedTaskExecutionHost, WorkerApplicationError,
        WorkerApplicationErrorKind, WorkerApplicationHost, WorkerServerConfig,
        combine_primary_and_shutdown, compose_worker_application_services,
    };
    use crate::runtime_filter_rpc::WorkerRuntimeFilterEnvelopeIngress;
    use novarocks_cluster_types::NodeVersion;
    use novarocks_cluster_types::{AdvertiseEndpoint, RpcEndpoint};
    use novarocks_execution::runtime::execution_runtime::ExecutionRuntimeConfig;
    use novarocks_execution::runtime::function_set::SealedExecutionFunctionSet;
    use novarocks_native_adapter::generated::nova_rocks_grpc_client::NovaRocksGrpcClient;
    use novarocks_native_adapter::worker_test_support::test_backend_rpc_trust;
    use novarocks_native_adapter::{WorkerDataRuntime, WorkerRpcTransport};
    use novarocks_proto::novarocks as protocol;
    use novarocks_proto::novarocks::{HeartbeatRequest, HeartbeatResponse};
    use novarocks_worker::{CatalogManagerConfig, WorkerResultRetainedLimits};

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
            exchange_max_transmit_batched_bytes: 1,
            operator_buffer_chunks: 1,
            local_exchange_buffer_mem_limit_per_driver: 1,
            local_exchange_max_buffered_rows: -1,
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            sink_io_worker_threads: 1,
            sink_io_max_blocking_threads: 1,
        }
    }

    fn test_execution_function_set() -> Arc<SealedExecutionFunctionSet> {
        let mut builder =
            novarocks_execution::runtime::function_set::ExecutionFunctionSetBuilder::new();
        novarocks_sql::compiler::contribute_builtin_functions(builder.catalog_builder_mut())
            .expect("builtin function metadata");
        Arc::new(builder.seal().expect("builtin execution function set"))
    }

    fn test_data_runtime() -> WorkerDataRuntime {
        novarocks_native_adapter::worker_test_support::test_worker_data_runtime()
    }

    /// The production timer, without another protocol request or a sweep,
    /// expires the original admission grant and returns its actual ticket fee.
    #[test]
    fn the_production_timer_expires_the_original_admission_ticket() {
        use crate::worker_task_execution::tests::node_fixture::{
            RpcNodeFixture, await_original, factory_from_host,
        };
        use novarocks_execution_types::{
            AcquireParticipationAdmissionTicket, AdmissionTicketId, LeaseValidFor,
        };
        use novarocks_execution_types::{QueryExecutionId, QueryId};
        use novarocks_worker::{WorkerAdmissionEpochAuthority, WorkerControlReplyBody};

        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let node = RpcNodeFixture::start(
            backend,
            factory_from_host(Arc::new(UnroutedParticipationHost)),
            Arc::new(UnroutedTaskExecutionHost),
            Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::default()),
            1,
        );
        let participation = ParticipationRef::new(
            QueryExecutionId::new(
                QueryId::new(5, 6),
                novarocks_execution_types::AttemptId::new(1).expect("nonzero attempt"),
            )
            .expect("nonzero query"),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        );
        let request = AcquireParticipationAdmissionTicket::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            LeaseValidFor::new(Duration::from_secs(10)).unwrap(),
            node.control.admission_epoch_capability(),
        );
        let ticket = AdmissionTicketId::try_from_bytes(
            novarocks_execution_types::testkit::task_operation_id().to_bytes(),
        )
        .unwrap();
        let delivery = await_original(node.control.acquire(request, ticket, node.deadline()))
            .expect("original ticket delivery");
        assert!(matches!(
            delivery.body(),
            WorkerControlReplyBody::Admission(Ok(_))
        ));
        drop(delivery);
        let initial_deadline = std::time::Instant::now() + Duration::from_secs(5);
        let initial = loop {
            if let Some(sample) = node.control.try_admission_snapshot() {
                break sample;
            }
            assert!(
                std::time::Instant::now() < initial_deadline,
                "original grant snapshot remained unavailable"
            );
            std::thread::yield_now();
        };
        assert_eq!(initial.logical_live_grants, 1);

        node.advance_clock(Duration::from_secs(600));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if node
                .control
                .try_admission_snapshot()
                .is_some_and(|sample| sample.logical_live_grants == 0)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "production timer did not expire the original ticket"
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
        let control_grpc_port = unused_port();
        WorkerServerConfig {
            build_identity: "fixture-backend-build".to_owned(),
            started_at: std::time::Instant::now(),
            #[cfg(novarocks_dev_controls)]
            test_session: None,
            memory_authority: novarocks_native_adapter::worker_test_support::test_memory_authority(
            ),
            query_work_limit: None,
            node_query_limit: None,
            bind_host: "127.0.0.1".to_string(),
            grpc_port,
            control_grpc_port,
            metrics_http_port: unused_port(),
            metrics_bind_ip: std::net::Ipv4Addr::LOCALHOST.into(),
            metrics_access: novarocks_http_access::HttpAccess::primary(
                novarocks_http_access::HttpRole::Worker,
                novarocks_http_access::ForwardedPolicy::Reject,
                true,
            ),
            installation_id: novarocks_cluster_types::InstallationNodeId::try_new("backend_test")
                .unwrap(),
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
            native_trust: novarocks_native_adapter::worker_test_support::test_backend_rpc_trust(),
            node_version: NodeVersion::try_new("novarocks-test").unwrap(),
            function_set: test_execution_function_set(),
            rpc_transport: WorkerRpcTransport::Plaintext,
            announce: super::WorkerAnnounceConfig::prepare(&[])
                .expect("no announcement destinations"),
            result_retained_limits: WorkerResultRetainedLimits::try_new(
                16 * 1024 * 1024,
                novarocks_execution_types::result_support::ResultSupportGeometry::V1
                    .root_joint_retained_bytes_per_process as usize,
            )
            .expect("valid test result retained-byte limits"),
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
                novarocks_native_adapter::worker_test_support::test_scan_stream_runtime(),
            catalog_manager_config: CatalogManagerConfig::default(),
            catalog_deployment: None,
            execution_role_binding_factories: Vec::new(),
            static_plan_interpreter: super::test_compiled_static_plan(),
            process_memory: novarocks_native_adapter::worker_test_support::test_process_memory(),
        }
    }

    #[test]
    fn installing_transport_admission_creates_a_new_channel_cache_generation() {
        let original = test_data_runtime();
        let admission = crate::rpc_transport_admission::RpcTransportAdmission::new().unwrap();
        let admitted = original.with_transport_admission(admission).unwrap();
        assert!(original.transport_admission().is_none());
        assert!(admitted.transport_admission().is_some());
        assert!(!original.channels().same_cache(admitted.channels()));
        let endpoint = RpcEndpoint::from_host_port("127.0.0.1", unused_port()).unwrap();
        let key = crate::rpc_channel_identity::InlineRpcChannelIdentity::from_parts(
            Some(novarocks_cluster_types::testkit::worker_process_id()),
            &endpoint,
            novarocks_proto_codec::rpc::RpcMethod::DeliverExchangeUnit,
        )
        .unwrap();
        admitted.block_on(async {
            assert!(matches!(
                admitted.channels().acquire(key).await,
                Ok(crate::rpc_channel_cache::Election::Leader(_))
            ));
        });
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
    /// `EstablishParticipation` and creates no `InitQuery` manifest, so the
    /// fragment query lifecycle holds nothing for such an attempt. With only
    /// that owner wired, every producer contribution and every materialized
    /// artifact is refused at the peer as query-unavailable. Nothing fails --
    /// a runtime filter is a conservative pre-filter -- so each consumer
    /// simply waits out its whole wait cap and then scans unfiltered.
    #[test]
    fn the_composed_runtime_filter_ingress_reaches_a_task_protocol_participant() {
        use crate::runtime_filter_ingress::rpc_runtime_filter_envelope_ingress;
        use novarocks_execution_types::CredentialUpdate;
        use novarocks_execution_types::task_execution::domain::{
            CodecOwnedContent, CredentialDomainId, CredentialEpoch,
        };
        use novarocks_native_adapter::runtime_filter_test_support::{
            delivery_envelope_for_test, participant_execution_id,
        };
        use novarocks_proto::filter;
        use novarocks_proto_codec::FieldPath;
        use novarocks_proto_codec::catalog::CatalogSet;
        use novarocks_task_codec::domain::{WireContent, WireCredential};
        use novarocks_worker::SharedFactsRequest;
        use novarocks_worker::runtime_filter::domain::BackendEnvelopeKind;
        use novarocks_worker::{
            ParticipationHostFactory, ParticipationMaterializationControl,
            ParticipationWorkTestOwner,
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
        let memory_authority =
            novarocks_native_adapter::worker_test_support::test_memory_authority();
        let services = compose_worker_application_services(
            test_data_runtime(),
            novarocks_cluster_types::testkit::worker_process_id(),
            BackendExecutionRuntimeInput::new(
                execution_runtime_config(),
                test_execution_function_set(),
                Arc::clone(&memory_authority),
            )
            .with_exchange_flow_limits(exchange_flow_limits),
            WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, 32 * 1024 * 1024)
                .expect("valid test result retained-byte limits"),
            novarocks_worker::result_buffer::ResultRetainedBudget::new(
                std::num::NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
            ),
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
                novarocks_native_adapter::worker_test_support::test_scan_stream_runtime(),
                memory_authority.root().create_lane_shards(),
            ),
            CatalogManagerConfig::default(),
            None,
            &[],
            super::test_compiled_static_plan(),
            crate::rpc_server::RpcIngressConfig::default(),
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
        let participation = ParticipationRef::new(
            participant_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let catalogs: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
            b"catalog",
            CatalogSet::new(Vec::new())
                .expect("an empty catalog set is legal")
                .as_proto()
                .clone(),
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
        let work_owner = ParticipationWorkTestOwner::new_for(participation);
        let instance = services
            .participation_host
            .clone()
            .create_instance(participation, work_owner.instance())
            .expect("the original Participation grants its instance Work");
        struct Active;
        impl ParticipationMaterializationControl for Active {
            fn is_stopped(&self) -> bool {
                false
            }
        }
        let established = instance.materialize(
            SharedFactsRequest::new(participation, &catalogs, &filter, &options, &credential),
            &Active,
        );

        let authority: Arc<
            dyn crate::runtime_filter_ingress::WorkerRuntimeFilterParticipantAuthority,
        > = services.participation_host.clone();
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
        test_data_runtime().block_on(work_owner.finish());
        let reason = reason
            .expect("establishing a participation with a participant is legal")
            .expect("a channel-less participant refuses this delivery itself");
        // Reaching the participant is the whole claim: it refuses the delivery
        // on its own route authority, which no composition refusal can say.
        assert!(
            reason.contains("[artifact-delivery]"),
            "the envelope must be decided by the participant the participation \
             installed, not refused for having no owner: {reason}"
        );
    }

    #[test]
    fn insufficient_joint_root_process_capacity_refuses_before_listener_binds() {
        let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
        let data_port = unused_port();
        let mut config = worker_config(data_port, data_port);
        let control_port = config.control_grpc_port;
        let metrics_port = config.metrics_http_port;
        let required = novarocks_execution_types::result_support::ResultSupportGeometry::V1
            .root_joint_retained_bytes_per_process as usize;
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
        config.metrics_http_port = metrics_port;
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
            config.metrics_http_port = metrics_port;
            // An insufficient retained budget exposes validation moved behind
            // the bounded root capacity check.
            let required = config.result_retained_limits.per_process().get();
            config.result_retained_limits =
                WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, required - 1).unwrap();
            let error =
                WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap_err();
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
    fn second_control_listener_bind_failure_joins_data_and_management_listeners() {
        let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let control_port = occupied.local_addr().unwrap().port();
        let data_port = unused_port();
        let mut config = worker_config(data_port, data_port);
        let metrics_port = config.metrics_http_port;
        config.control_grpc_port = control_port;
        config.advertise_control_endpoint.port = control_port;
        let error = WorkerApplicationHost::prepare(config, test_data_runtime(), None).unwrap_err();
        assert_eq!(error.kind(), WorkerApplicationErrorKind::Start);
        assert!(
            error
                .to_string()
                .contains("start backend control gRPC server")
        );
        let _data = TcpListener::bind(("127.0.0.1", data_port)).unwrap();
        let _metrics = TcpListener::bind(("127.0.0.1", metrics_port)).unwrap();
        // The failed second bind never owns the other process's descriptor.
        assert_eq!(occupied.local_addr().unwrap().port(), control_port);
        drop(occupied);
        let _control = TcpListener::bind(("127.0.0.1", control_port)).unwrap();
    }

    #[test]
    fn control_readiness_failure_joins_both_rpc_and_management_listeners() {
        let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
        let data_port = unused_port();
        let mut config = worker_config(data_port, data_port);
        let control_port = config.control_grpc_port;
        let metrics_port = config.metrics_http_port;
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
        let metrics_port = config.metrics_http_port;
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
        use crate::worker_task_execution::tests::node_fixture::await_original;
        use novarocks_execution_types::{
            AcquireParticipationAdmissionTicket, AdmissionTicketId, LeaseValidFor,
        };
        use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
        use novarocks_worker::{
            WorkerAdmissionEpochAuthority, WorkerControlReplyBody, WorkerRequestError,
        };
        use std::time::Instant;

        let _live_host = LIVE_HOST_TEST.lock().expect("live host test lock");
        for startup_wins in [false, true] {
            let grpc_port = unused_port();
            let mut config = worker_config(grpc_port, grpc_port);
            config.started_at = Instant::now() - Duration::from_secs(1);
            config.installation_id =
                novarocks_cluster_types::InstallationNodeId::try_new("be-deployment-id").unwrap();
            config.environment = "warehouse_a".into();
            let expected_node_version = config.node_version.clone();
            let metrics_port = config.metrics_http_port;
            let (request, stop) = crate::role_stop::role_stop_channel();
            let host =
                WorkerApplicationHost::prepare(config, test_data_runtime(), Some(stop.clone()))
                    .expect("all local components installed");
            let worker = host.worker_node.task_control();
            let participation = ParticipationRef::new(
                QueryExecutionId::new(QueryId::new(5, 6), AttemptId::new(1).unwrap()).unwrap(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                host.process_descriptor().process_id(),
            );
            let acquire = || {
                let request = AcquireParticipationAdmissionTicket::new(
                    novarocks_execution_types::testkit::task_operation_id(),
                    participation,
                    LeaseValidFor::new(Duration::from_secs(10)).unwrap(),
                    worker.admission_epoch_capability(),
                );
                let ticket = AdmissionTicketId::try_from_bytes(
                    novarocks_execution_types::testkit::task_operation_id().to_bytes(),
                )
                .unwrap();
                await_original(worker.acquire(
                    request,
                    ticket,
                    worker.now().saturating_add(Duration::from_secs(2)),
                ))
            };
            let info = || {
                let response = http_get(metrics_port, "/v1/info").expect("read backend info");
                assert!(response.starts_with("HTTP/1.1 200"));
                serde_json::from_str::<serde_json::Value>(
                    response.split_once("\r\n\r\n").unwrap().1,
                )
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
                acquire(),
                Err(WorkerRequestError::StartupIncomplete)
            ));

            if startup_wins {
                assert_eq!(stop.before_stop(|| host.publish_ready()), Some(true));
                assert_eq!(info()["starting"], false);
                let delivery = acquire().expect("the Worker opens only after local publication");
                assert!(matches!(
                    delivery.body(),
                    WorkerControlReplyBody::Admission(Ok(_))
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
                acquire().is_err(),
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
        config.metrics_http_port = metrics_port;
        let host = WorkerApplicationHost::prepare(config, test_data_runtime(), None)
            .expect("backend host starts");

        let mut missing_auth = NovaRocksGrpcClient::new(connect_live_channel(grpc_port).await);
        let error = missing_auth
            .heartbeat(HeartbeatRequest {})
            .await
            .expect_err("RPC without JWT must fail before domain validation");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), "caller authentication failed");
        let mut wrong_data_domain = NovaRocksGrpcClient::with_interceptor(
            connect_live_channel(grpc_port).await,
            test_backend_rpc_trust().client_interceptor(),
        );
        let error = wrong_data_domain
            .heartbeat(HeartbeatRequest::default())
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        let mut wrong_control_domain = NovaRocksGrpcClient::with_interceptor(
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
            metrics.contains(
                "novarocks_rpc_authentication_failures_total{reason=\"authentication\"} 1"
            )
        );

        let coordinator_caller = test_backend_rpc_trust();
        coordinator_caller
            .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ))
            .unwrap();
        let mut authenticated = NovaRocksGrpcClient::with_interceptor(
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
        let capability = heartbeat
            .admission_epoch_capability
            .expect("heartbeat publishes the current admission epoch capability");
        assert_eq!(capability.value.len(), 16);
        assert!(capability.value.iter().any(|byte| *byte != 0));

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
                "/novarocks.NovaRocksGrpc/Unknown"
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
        config.metrics_http_port = metrics_port;
        let host = WorkerApplicationHost::prepare(config, test_data_runtime(), None)
            .expect("backend host starts");

        let mut marker = host.ready_marker().split_whitespace();
        assert_eq!(
            marker.next(),
            Some(novarocks_failpoint::observation_marker::READY)
        );
        let fields: std::collections::BTreeMap<_, _> =
            marker.map(|part| part.split_once('=').unwrap()).collect();
        let registered = novarocks_failpoint::observation_marker::lookup(
            novarocks_failpoint::observation_marker::READY,
        )
        .unwrap();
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

        let management_response =
            http_get(metrics_port, "/metrics").expect("read management metrics");
        assert!(management_response.starts_with("HTTP/1.1 200"));
        assert!(management_response.contains(BACKEND_OWNED_FAMILY));
        assert!(
            management_response.contains("novarocks_process_allocator_info{allocator=\"test\"} 1")
        );
        assert!(
            management_response.contains("novarocks_process_counted_live_bytes{band=\"small\"} 0")
        );
        assert!(
            management_response.contains("novarocks_process_counted_live_bytes{band=\"tagged\"} 0")
        );
        assert!(
            management_response.contains(
                "novarocks_task_preparation{dimension=\"used\",resource=\"positions\"} 0"
            )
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
        use novarocks_connector_contract::PureProviderProgramCatalog;
        use novarocks_execution_types::task_execution::identity::TaskIdentity;
        use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
        use novarocks_functions::{
            EngineFunctionCatalogBuilder, FunctionId, FunctionKind, FunctionOverloadId,
            InstalledPureKernel, PureImplementationDeclaration, PureImplementationId,
            PureKernelAbi,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        use novarocks_task_codec::identity::{
            encode_participation_ref, encode_task_identity, encode_task_operation_id,
        };
        use prost::Message;

        struct Unbounded;
        impl PureCompileControl for Unbounded {
            fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
                Ok(())
            }
        }

        // Fixture inputs, not production sizing: the receiver's generous test
        // admission with a small package bound, and a sealed RAND-only subset.
        let mut limits = novarocks_plan_codec::physical_package_v2::test_support::decode_limits();
        limits.wire.max_input_bytes = 64;
        let metadata = test_execution_function_set();
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                metadata
                    .catalog()
                    .definition("rand", FunctionKind::Scalar)
                    .expect("rand")
                    .clone(),
            )
            .expect("register rand");
        let functions = builder
            .seal_pure(
                [
                    "builtin.scalar/rand/()->f64;strict;legacy",
                    "builtin.scalar/rand/(i8)->i8;strict;coerce",
                    "builtin.scalar/rand/(i16)->i16;strict;coerce",
                    "builtin.scalar/rand/(i32)->i32;strict;coerce",
                    "builtin.scalar/rand/(i64)->i64;strict;coerce",
                ]
                .into_iter()
                .map(|overload| InstalledPureKernel {
                    function: FunctionId::try_new("builtin.scalar/rand/v1").unwrap(),
                    kind: FunctionKind::Scalar,
                    implementation: PureImplementationDeclaration {
                        overload: FunctionOverloadId::try_new(overload).unwrap(),
                        implementation: PureImplementationId::try_new(
                            "builtin.scalar/rand/selected-v1",
                        )
                        .unwrap(),
                        abi: PureKernelAbi::ScalarV1,
                    },
                    aggregate_state_format: None,
                }),
            )
            .expect("sealed rand subset");
        let providers = PureProviderProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            &Unbounded,
        )
        .expect("empty provider catalog");
        let plan = CompiledStaticPlan::new(
            Arc::new(FragmentDecodeResourceModel::try_new(&Unbounded).expect("generated model")),
            limits,
            Arc::new(functions),
            Arc::new(providers),
        );

        let memory_authority =
            novarocks_native_adapter::worker_test_support::test_memory_authority();
        let services = compose_worker_application_services(
            test_data_runtime(),
            novarocks_cluster_types::testkit::worker_process_id(),
            BackendExecutionRuntimeInput::new(
                execution_runtime_config(),
                metadata,
                Arc::clone(&memory_authority),
            ),
            WorkerResultRetainedLimits::try_new(16 * 1024 * 1024, 32 * 1024 * 1024)
                .expect("valid test result retained-byte limits"),
            novarocks_worker::result_buffer::ResultRetainedBudget::new(
                std::num::NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
            ),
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
                novarocks_native_adapter::worker_test_support::test_scan_stream_runtime(),
                memory_authority.root().create_lane_shards(),
            ),
            CatalogManagerConfig::default(),
            None,
            &[],
            plan,
            crate::rpc_server::RpcIngressConfig::default(),
            #[cfg(novarocks_dev_controls)]
            None,
        )
        .expect("compose compiled-package backend services");

        let execution = QueryExecutionId::new(
            QueryId::new(31, 37),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("nonzero query");
        let participation = ParticipationRef::new(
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
            participation: Some(encode_participation_ref(participation)),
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
            response_max_bytes: novarocks_task_codec::TransportBudget::DEFAULT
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
                    .get::<Arc<crate::rpc_ingress::RpcIngressOwnership>>()
                    .expect("the original RPC gate supplied ownership")
                    .clone();
                let timing = crate::task_protocol::TaskIngressTiming::new(
                    ownership.arrival(),
                    ownership.deadline(),
                );
                let result = applier
                    .apply_task_operations_at(raw, timing, ownership)
                    .await;
                *observed.lock().unwrap() = Some(result);
                Ok::<_, std::convert::Infallible>(axum::http::Response::new(
                    tonic::body::empty_body(),
                ))
            }
        });
        let ingress = crate::rpc_ingress::RpcIngressService::new(
            dispatch,
            crate::rpc_server::RpcIngressConfig::default(),
            "compiled-package-test",
            false,
            novarocks_proto_codec::rpc::RpcEndpointDomain::WorkerData,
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
                            novarocks_proto_codec::rpc::RpcMethod::ApplyTaskOperations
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
                .participation_for_task(identity)
                .is_none(),
            "a refused create leaves no task behind"
        );
        assert_eq!(
            services.task_control.metrics_snapshot().active_tasks,
            0,
            "the carrier refusal must not charge a creating or active Task"
        );
    }
}
