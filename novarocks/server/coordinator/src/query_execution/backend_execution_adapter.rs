// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Coordinator implementation of the process-wide Query Application backend-open
//! boundary.

use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

mod control_binding;
#[cfg(all(test, novarocks_dev_controls))]
pub(crate) mod original_install_fixture;
pub(crate) mod source_cohort;
use control_binding::WorkerControlBinding;
use source_cohort::BackendSourceCohortAdmission;
pub(crate) use source_cohort::source_count as backend_source_count;

use novarocks_attempt::config::CoordinationBudgets;
#[cfg(test)]
use novarocks_coordination_types::AttemptFailureClass;
use novarocks_execution_types::ParticipationRef;
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
use novarocks_query::api::{
    ActivatedAttempt, AttemptActivationFailure, AttemptActivationFuture, AttemptConvergenceFuture,
    AttemptPreparationError, AttemptPreparationFailure, AttemptPreparationFuture,
    AttemptPreparationPort, AttemptPreparationRequest, AttemptPreparationWork, CancellationView,
    DormantAttemptOwner, LogicalBackendOpenRequest, LogicalExecutionBackendPort,
    QueryExecutionClient, QueryExecutionError, QueryExecutionRequest,
};
use novarocks_query::coordination::{AttemptSchedule, RootRelayBinding, RootRelayFrontier};
use novarocks_query::execution_error::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_codec::lifecycle::QueryOptions as ProtocolQueryOptions;
use novarocks_workload_control::WorkOwner;

use crate::query_execution::artifact::{
    ManifestBoundAttemptInputs, PreparedDistributedAttemptTemplate, PreparedDistributedQuery,
    SnapshotBoundDormantAttemptInputs, TaskExecutionPreparedQuery, TaskManifestBinding,
};
use crate::query_execution::attempt_initialization::{
    AttemptInitializing, AttemptReady, RoundCredentialLeaseSource,
};
use crate::query_execution::completion::PreparedLogicalRead;
use crate::query_execution::contract::{DistributedQueryError, ResolvedQueryOptions};
use crate::query_execution::internal_consumer::attempt_handoff::{
    AttemptHandoffProducer, AttemptHandoffReserveView, AttemptHandoffResources,
};
use crate::query_execution::lifecycle_plan::QueryInitOptions;
use crate::query_execution::logical_execution::{
    ComputationDiagnostics, InitialComputationCredentials, LogicalExecutionLauncher,
    PreparedLogicalComputation, validate_initial_computation_start,
};
use crate::query_execution::split_assignment_round::RoundSplitAssignmentPlan;
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::rpc::fragment_encoder::instance::encode_query_options;
use crate::rpc::fragment_encoder::submission::encode_rpc_submission;
use crate::rpc::task_result_transport::{
    RpcBoundedRootReadPort, RpcTaskResultTransport, TaskReadGrace,
};
use crate::runtime_filter::compiler::{
    CoordinatorRuntimeFilterDeploymentCompilerConfig, compile_scheduled_runtime_filter_deployment,
};
use crate::runtime_filter::feedback::RuntimeFilterFeedbackState;
use crate::task_execution::host::{
    install::{InstallAttemptHost, InstalledAttemptHost},
    pumps::DynamicFilterRecords,
    transport::{
        FrozenSubscriptionStageInputs, StagedSubscriptionEndpoints, stage_subscription_endpoints,
    },
};
use crate::task_execution::manifest_projection::{
    AttemptPlanPolicy, ManifestAttemptInputs, PreparedManifestAttempt,
};
use crate::task_execution::profile_diagnostics::TaskFinalInfoCollector;
use crate::task_execution::sources::{AttemptEstablishFacts, SubmissionTaskPlans};
use crate::wake::NotifyWake;
use novarocks_attempt::config::TaskUpdateRetryPolicy;
use novarocks_query::api::{WorkerProcessObservationService, WorkerTopologyService};

/// Stateless process adapter which consumes the exact Backend seed already
/// sealed into an executable Query Application request.
///
/// Attempt-specific state belongs to the move-only preparation port carried by
/// that seed. Keeping this adapter stateless lets the process host share one
/// narrow handle without becoming an alternate execution owner.
#[derive(Debug, Default)]
pub(crate) struct CoordinatorLogicalExecutionBackendPort;

impl LogicalExecutionBackendPort for CoordinatorLogicalExecutionBackendPort {
    fn bind_in(
        &self,
        source: &mut Option<LogicalBackendOpenRequest>,
        target: &mut Option<novarocks_query::api::LogicalBackendSession>,
    ) -> Result<(), novarocks_query::api::LogicalBackendOpenError> {
        LogicalBackendOpenRequest::bind_in(source, target).map_err(Into::into)
    }
}

/// Explicit process capabilities used to instantiate one logical Backend read.
/// Every field is fixed by server composition; an attempt may only project a
/// manifest through these handles and cannot reacquire policy from globals.
#[derive(Clone)]
pub(crate) struct CoordinatorBackendLogicalExecutionRuntime {
    #[cfg(all(test, novarocks_dev_controls))]
    original_install_probe: Option<Arc<original_install_fixture::OriginalInstallProbe>>,
    #[cfg(novarocks_dev_controls)]
    statement_observation:
        Option<std::sync::Weak<crate::preparation_diagnostics::StatementObservationOwner>>,
    clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    #[cfg(novarocks_dev_controls)]
    split_open_control: Option<Arc<crate::test_session::split_open::SplitOpenControl>>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<novarocks_native_adapter::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observations:
        Option<Arc<novarocks_native_adapter::test_observation_controls::WorkerObservationControls>>,
    topology: WorkerTopologyService,
    process_observation: WorkerProcessObservationService,
    data_runtime: CoordinatorDataRuntime,
    attempt_runtime: Weak<crate::control_runtime::CoordinatorAttemptRuntime>,
    transport_budget: TransportBudget,
    runtime_filter_worker_count: NonZeroUsize,
    task_update_retry_policy: TaskUpdateRetryPolicy,
    split_initial_wait_cap: Duration,
    coordination_budgets: CoordinationBudgets,
    lifecycle_diagnostics:
        Arc<crate::query_execution::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
}

impl std::fmt::Debug for CoordinatorBackendLogicalExecutionRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CoordinatorBackendLogicalExecutionRuntime")
            .field(
                "runtime_filter_worker_count",
                &self.runtime_filter_worker_count,
            )
            .field("coordination_budgets", &self.coordination_budgets)
            .field("transport_budget", &self.transport_budget())
            .finish_non_exhaustive()
    }
}

impl CoordinatorBackendLogicalExecutionRuntime {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn with_original_install_probe(
        mut self,
        probe: Arc<original_install_fixture::OriginalInstallProbe>,
    ) -> Self {
        self.original_install_probe = Some(probe);
        self
    }
    fn logical_composition(
        &self,
        retain_profile: bool,
    ) -> Result<
        (
            Arc<super::logical_binding::LogicalAttemptBindingCell>,
            novarocks_query::api::LogicalRuntimeComposition,
        ),
        QueryExecutionError,
    > {
        let process = self.attempt_runtime.upgrade().ok_or_else(|| {
            attempt_runtime_failure(
                QueryFailureReason::PreparationProtocol,
                "the original coordinator attempt runtime is closed",
            )
            .error()
            .clone()
        })?;
        let binding = super::logical_binding::LogicalAttemptBindingCell::new(
            retain_profile,
            self.lifecycle_diagnostics.clone(),
        );
        let installer = crate::control_runtime::logical::LogicalRuntimeInstaller::new(
            process,
            self.data_runtime.handle().clone(),
            binding.clone(),
        );
        let composition = novarocks_query::api::LogicalRuntimeComposition::new(
            Arc::new(installer),
            binding.clone(),
            Some(binding.clone()),
            retain_profile,
        );
        Ok((binding, composition))
    }

    fn transport_budget(&self) -> TransportBudget {
        self.transport_budget
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_test_controls(
        mut self,
        controls: Arc<novarocks_native_adapter::test_controls::RpcTestControls>,
        observations: Option<
            Arc<novarocks_native_adapter::test_observation_controls::WorkerObservationControls>,
        >,
        statement_observation: Option<
            std::sync::Weak<crate::preparation_diagnostics::StatementObservationOwner>,
        >,
        split_open_control: Option<Arc<crate::test_session::split_open::SplitOpenControl>>,
        control_rpc: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
    ) -> Self {
        self.data_runtime.control_rpc = control_rpc;
        self.split_open_control = split_open_control;
        self.statement_observation = statement_observation;
        self.test_controls = Some(controls);
        self.observations = observations;
        self
    }

    pub(crate) fn new(
        topology: WorkerTopologyService,
        process_observation: WorkerProcessObservationService,
        data_runtime: CoordinatorDataRuntime,
        attempt_runtime: Arc<crate::control_runtime::CoordinatorAttemptRuntime>,
        runtime_filter_worker_count: NonZeroUsize,
        task_update_retry_policy: TaskUpdateRetryPolicy,
        split_initial_wait_cap: Duration,
        coordination_budgets: CoordinationBudgets,
        lifecycle_diagnostics: Arc<
            crate::query_execution::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
        >,
        clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    ) -> Self {
        let transport_budget = attempt_runtime.transport_capacity().transport_budget();
        Self {
            #[cfg(all(test, novarocks_dev_controls))]
            original_install_probe: None,
            clock,
            #[cfg(novarocks_dev_controls)]
            statement_observation: None,
            #[cfg(novarocks_dev_controls)]
            split_open_control: None,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observations: None,
            topology,
            process_observation,
            data_runtime,
            attempt_runtime: Arc::downgrade(&attempt_runtime),
            transport_budget,
            runtime_filter_worker_count,
            task_update_retry_policy,
            split_initial_wait_cap,
            coordination_budgets,
            lifecycle_diagnostics,
        }
    }
}

#[derive(Clone)]
pub(crate) struct CoordinatorBackendLogicalExecutionLauncher {
    client: QueryExecutionClient,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
}

impl CoordinatorBackendLogicalExecutionLauncher {
    pub(crate) const fn new(
        client: QueryExecutionClient,
        runtime: CoordinatorBackendLogicalExecutionRuntime,
    ) -> Self {
        Self { client, runtime }
    }
}

impl LogicalExecutionLauncher for CoordinatorBackendLogicalExecutionLauncher {
    #[cfg(novarocks_dev_controls)]
    fn resolve_statement_observation(
        &self,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
        let owner = self
            .runtime
            .statement_observation
            .as_ref()
            .and_then(std::sync::Weak::upgrade)?;
        owner.observation_for_nomination(nomination)
    }

    fn start_read_in(
        &self,
        read: &mut Option<PreparedLogicalRead>,
        owner: &mut Option<WorkOwner>,
        capacity: &QueryResultCapacityBinding,
        io: &Arc<crate::query::read_action::io_source::ReadMetadataIoSource>,
        original: &mut crate::query_execution::logical_execution::OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<novarocks_query::api::LogicalExecutionStartAttempt, QueryExecutionError> {
        let refused = |detail: &'static str| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            ))
        };
        if original.ready.is_some() || original.exit.is_some() || original.reservation.is_some() {
            return Err(refused("ordinary Read start target is occupied"));
        }
        let work = owner
            .as_ref()
            .ok_or_else(|| refused("ordinary Read stage owner is absent"))?;
        if !capacity.window_alias().is_for_scope(&work.scope()) {
            return Err(refused("ordinary Read window has a foreign stage"));
        }
        if original.input.is_none() && original.request.is_none() {
            let prepared = read
                .as_ref()
                .ok_or_else(|| refused("prepared Read is absent"))?;
            prepared.validate_read_start().map_err(refused)?;
            let carrier = prepared.row_carrier().map_err(|e| {
                attempt_runtime_failure(QueryFailureReason::PreparationProtocol, e)
                    .error()
                    .clone()
            })?;
            drop(ProductionRootDelivery::bind(
                carrier,
                Some(capacity.window_alias()),
            )?);
            let (logical_binding, composition) = self.runtime.logical_composition(false)?;
            let identity = original
                .operation_identity
                .clone()
                .ok_or_else(|| refused("Missing Read statement identity"))?;
            let (description, template, options) = read.take().unwrap().into_parts();
            let factory = ProductionDormantAttemptFactory {
                identity,
                logical_binding,
                statement: original.statement_execution(),
                metadata_io: OriginalAttemptMetadataSource::Read(Arc::downgrade(io)),
                runtime: self.runtime.clone(),
                options,
                diagnostics: ComputationDiagnostics::None,
                initial_credentials: None,
                handoffs: None,
                pending_projection: None,
                pending_handoff: None,
                #[cfg(novarocks_dev_controls)]
                split_open_observation: observation.clone(),
            };
            let attempts = CoordinatorAttemptPreparationPort::new(
                template,
                Arc::clone(&self.runtime.topology),
                factory,
                #[cfg(novarocks_dev_controls)]
                observation,
                #[cfg(novarocks_dev_controls)]
                self.runtime.test_controls.clone(),
                #[cfg(novarocks_dev_controls)]
                self.runtime.observations.clone(),
            );
            original.request = Some(
                QueryExecutionRequest::bind(description, attempts)
                    .with_logical_runtime(composition)
                    .with_result_capacity(capacity.clone())?,
            );
        }
        if original.input.is_none() {
            let request = original
                .request
                .take()
                .ok_or_else(|| refused("ordinary Read request is absent"))?;
            match self.client.prepare_observed_start(request, None) {
                Ok(input) => original.input = Some(input),
                Err((error, request, reserved)) => {
                    original.request = Some(request);
                    original.reservation = reserved;
                    return Err(error);
                }
            }
        }
        self.client.start_observed_in(
            &mut original.input,
            owner,
            &mut original.ready,
            &mut original.exit,
        )
    }

    fn start_computation_in(
        &self,
        computation: &mut Option<PreparedLogicalComputation>,
        owner: &mut Option<WorkOwner>,
        capacity: &QueryResultCapacityBinding,
        io: &Arc<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>,
        original: &mut crate::query_execution::logical_execution::OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<novarocks_query::api::LogicalExecutionStartAttempt, QueryExecutionError> {
        let refused = |detail: &'static str| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating(detail),
                ExecutionFailureSite::Coordinator,
            ))
        };
        if original.ready.is_some() || original.exit.is_some() {
            return Err(refused("computation start target is occupied"));
        }
        let work = owner
            .as_ref()
            .ok_or_else(|| refused("computation start owner is absent"))?;
        if !capacity.window_alias().is_for_scope(&work.scope()) {
            return Err(refused(
                "logical execution result window belongs to a foreign scope",
            ));
        }
        // Borrow the SAME positive metadata Root before moving prepared input,
        // credentials, reservation or owner. The existing stage author checks
        // the real authority, active direct child and retained original grant.
        io.root_stage_source(work).map(drop).map_err(|error| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                error.failure_fact(),
                SafeDetail::truncating_display(format_args!(
                    "computation metadata source refused: {error}"
                )),
                ExecutionFailureSite::Coordinator,
            ))
        })?;
        if original.input.is_none() && original.request.is_none() {
            let prepared = computation
                .as_ref()
                .ok_or_else(|| refused("prepared computation is absent"))?;
            if prepared.description.finish_boundary()
                != novarocks_query::preparation::ExecutionFinishBoundary::ComputationReady
            {
                return Err(refused(
                    "observed computation has a foreign finish boundary",
                ));
            }
            // Validate both original inputs before moving caller-owned custody.
            validate_initial_computation_start(
                &prepared.description,
                prepared.diagnostics,
                prepared.initial_credentials.as_ref(),
                original.reservation.as_ref(),
            )
            .map_err(refused)?;
            if !prepared
                .description
                .matches_plan_seal(prepared.template.manifest_template().plan())
            {
                return Err(refused(
                    "prepared logical execution Template has a foreign plan seal",
                ));
            }
            let carrier = prepared.description.row_carrier().map_err(|error| {
                attempt_runtime_failure(QueryFailureReason::PreparationProtocol, error)
                    .error()
                    .clone()
            })?;
            let delivery = ProductionRootDelivery::bind(carrier, Some(capacity.window_alias()))?;
            drop(delivery);
            let (logical_binding, composition) = self.runtime.logical_composition(matches!(
                prepared.diagnostics,
                ComputationDiagnostics::Profile
            ))?;
            let identity = original
                .operation_identity
                .clone()
                .ok_or_else(|| refused("Missing computation statement identity"))?;
            let PreparedLogicalComputation {
                description,
                template,
                options,
                consumer,
                handoffs,
                diagnostics,
                initial_credentials,
            } = computation.take().unwrap();
            let factory = ProductionDormantAttemptFactory {
                identity,
                logical_binding,
                statement: original.statement_execution(),
                metadata_io: OriginalAttemptMetadataSource::Computation(Arc::downgrade(io)),
                runtime: self.runtime.clone(),
                options,
                diagnostics,
                initial_credentials: initial_credentials.map(|c| Arc::downgrade(&c)),
                handoffs: Some(handoffs.reserve_view()),
                pending_projection: None,
                pending_handoff: None,
                #[cfg(novarocks_dev_controls)]
                split_open_observation: observation.clone(),
            };
            let attempts = CoordinatorAttemptPreparationPort::new(
                template,
                Arc::clone(&self.runtime.topology),
                factory,
                #[cfg(novarocks_dev_controls)]
                observation,
                #[cfg(novarocks_dev_controls)]
                self.runtime.test_controls.clone(),
                #[cfg(novarocks_dev_controls)]
                self.runtime.observations.clone(),
            );
            // All fallible carrier checks ran while the original computation
            // and unique owner still occupied the caller's stable fields.
            let request = QueryExecutionRequest::bind(description, attempts)
                .with_logical_runtime(composition)
                .with_result_capacity(capacity.clone())?
                .with_internal_consumer(consumer)?;
            original.request = Some(request);
        }
        if original.input.is_none() {
            let request = original
                .request
                .take()
                .ok_or_else(|| refused("original computation request is absent"))?;
            match self
                .client
                .prepare_observed_start(request, original.reservation.take())
            {
                Ok(input) => original.input = Some(input),
                Err((error, request, reserved)) => {
                    original.request = Some(request);
                    original.reservation = reserved;
                    return Err(error);
                }
            }
        }
        // The same fixed input, owner, response and exact-exit targets exist
        // before the first foreign notification. The caller finishes outside
        // every metadata lock; a callback panic cannot roll these moves back.
        self.client.start_observed_in(
            &mut original.input,
            owner,
            &mut original.ready,
            &mut original.exit,
        )
    }

    fn reserve_identity(
        &self,
    ) -> Result<novarocks_query::api::ReservedExecutionIdentity, QueryExecutionError> {
        self.client.reserve_identity()
    }
}

/// Both arms borrow an already-owned original action Source. The Internal
/// arm can project its existing positive Root for metadata CPU; the ordinary
/// Read arm retains its original lazy preparation and progress author.
#[derive(Clone)]
enum OriginalAttemptMetadataSource {
    Read(Weak<crate::query::read_action::io_source::ReadMetadataIoSource>),
    Computation(Weak<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>),
}

struct ProductionManifestAttemptProjection {
    identity: novarocks_connector_types::OperationIdentity,
    statement: Option<super::logical_execution::StatementExecutionProjection>,
    statement_deadline: Option<Instant>,
    logical_binding: Arc<super::logical_binding::LogicalAttemptBindingCell>,
    metadata_io: OriginalAttemptMetadataSource,
    control_binding: WorkerControlBinding,
    source_cohort: BackendSourceCohortAdmission,
    backend_actions: novarocks_workload_control::joint_admission::RpcAsyncActionAuthority,
    work_scope: novarocks_workload_control::WorkScope,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
    options: Arc<ResolvedQueryOptions>,
    delivery: ProductionRootDelivery,
    diagnostics: ComputationDiagnostics,
    initial_credentials: Option<Weak<InitialComputationCredentials>>,
    pending_credential_source: Option<RoundCredentialLeaseSource>,
    pending_initializer: Option<AttemptInitializing>,
    pending_ready: Option<AttemptReady>,
    // A complete round is stable before source-plan installation may publish
    // callbacks. Its existing round convergence remains the actual exit author.
    pending_projected: Option<ProjectedManifestAttempt>,
    credential_anchor: Option<Arc<InitialComputationCredentials>>,
    #[cfg(novarocks_dev_controls)]
    split_open_observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl std::fmt::Debug for ProductionManifestAttemptProjection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProductionManifestAttemptProjection")
            .field("runtime", &self.runtime)
            .finish_non_exhaustive()
    }
}

/// The frozen carrier and its already-admitted window travel together. A
/// relayed root cannot fall back to Arrow when its class has no capacity.
#[derive(Clone)]
pub(crate) enum ProductionRootDelivery {
    Relayed {
        kind: novarocks_result_types::RootOutputKind,
        client_rows: Option<novarocks_result_types::ClientRowProfile>,
        window: novarocks_workload_control::ResultWindowAlias,
    },
}
impl ProductionRootDelivery {
    pub(crate) fn bind(
        carrier: novarocks_query::api::ResultRowCarrier,
        window: Option<novarocks_workload_control::ResultWindowAlias>,
    ) -> Result<Self, QueryExecutionError> {
        use novarocks_query::api::ResultRowCarrier as C;
        use novarocks_result_types::RootOutputKind as K;
        use novarocks_workload_control::ResultWindowClass as W;
        match carrier {
            C::Relayed { kind, client_rows } => {
                C::relayed(kind, client_rows)?;
                let window = window.ok_or_else(|| {
                    QueryExecutionError::from_execution(ExecutionFailureInput::new(
                        QueryFailureReason::PreparationProtocol.failure_fact(),
                        SafeDetail::truncating(
                            "relayed logical execution requires its admitted result window",
                        ),
                        ExecutionFailureSite::Coordinator,
                    ))
                })?;
                let expected = match kind {
                    K::ClientRows => W::Client,
                    _ => W::Internal,
                };
                if window.class() != expected {
                    return Err(QueryExecutionError::from_execution(
                        ExecutionFailureInput::new(
                            QueryFailureReason::PreparationProtocol.failure_fact(),
                            SafeDetail::truncating(
                                "relayed logical execution window differs from its frozen output class",
                            ),
                            ExecutionFailureSite::Coordinator,
                        ),
                    ));
                }
                Ok(Self::Relayed {
                    kind,
                    client_rows,
                    window,
                })
            }
        }
    }
}

pub(crate) type CoordinatorRootRowsRuntime = RootRelayBinding;

/// Original manifest-borrowing preparation and attempt installation. Successful
/// activation returns passive facts; the installed Source owns live resources.
pub(crate) trait CoordinatorDormantAttemptBehavior<M = ManifestBoundAttemptInputs>:
    std::fmt::Debug + Send + 'static
{
    fn activate<'a>(
        &'a mut self,
        _activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        inputs: &'a mut M,
        cancellation: CancellationView,
    ) -> AttemptActivationFuture<'a>;

    fn converge<'a>(&'a mut self, inputs: &'a mut M) -> AttemptConvergenceFuture<'a>;
}

/// Coordinator-local constructor for Task protocol and transport behavior. The
/// adapter itself remains the only constructor of the complete dormant owner.
pub(crate) trait CoordinatorDormantAttemptFactory: std::fmt::Debug + Send + 'static {
    type Behavior: CoordinatorDormantAttemptBehavior<ManifestBoundAttemptInputs>;

    fn create(
        &mut self,
        request: &AttemptPreparationRequest,
    ) -> Result<Self::Behavior, AttemptPreparationError>;
}

/// C3's exact-manifest runtime projection consumed by the concrete Task
/// protocol behavior.
///
/// Implementations may encode the already frozen fragment plans and create
/// attempt-local split/RF/credential owners. They cannot receive a compiler,
/// live topology service, legacy `SchedulingPlan`, or backend ordinal map.
/// Every resource made live while this borrowed future is polled must remain
/// owned by the projection until it is transferred into the returned round;
/// `converge` resumes cleanup after cancellation, error, or panic.
pub(crate) trait CoordinatorManifestAttemptProjection:
    std::fmt::Debug + Send + 'static
{
    fn poll_bind_controls(
        &mut self,
        manifest: &TaskManifestBinding,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), AttemptActivationFailure>>;

    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a TaskManifestBinding,
        cancellation: CancellationView,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<ProjectedManifestAttempt, AttemptActivationFailure>,
                > + Send
                + 'a,
        >,
    >;

    fn converge<'a>(&'a mut self) -> AttemptConvergenceFuture<'a>;
}

/// One exact Task round and its move-only root result owners.
pub(crate) struct ProjectedManifestAttempt {
    #[cfg(all(test, novarocks_dev_controls))]
    original_root_port: Weak<RpcBoundedRootReadPort>,
    host: DormantManifestHost,
    rows: Option<CoordinatorRootRowsRuntime>,
    _prepared: Option<TaskExecutionPreparedQuery>,
    _credential_storage:
        Option<Arc<crate::query_execution::lifecycle_plan::AttemptCredentialStorage>>,
    handoff: Option<AttemptHandoffProducer>,
    profile_observer: Option<crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver>,
}

/// The original Backend captures transferred once to the AP Source. This
/// obligation is not checked by Drop: the Source retains it in ManuallyDrop
/// until its original credentialed disposal body destroys these captures.
/// Neither transfer nor the body returning proves the disposal Join exited.
#[must_use = "Retain the same Backend originals until their controlled disposal"]
pub(crate) struct AttemptSourceOriginalsObligation {
    activation: novarocks_coordination_types::AttemptActivationIdentity,
    captures: AttemptSourceCaptures,
}
struct DistributedAttemptSourceCaptures {
    inputs: crate::query_execution::artifact::ManifestBoundAttemptOriginals,
    prepared: Option<TaskExecutionPreparedQuery>,
    credential_storage: Arc<crate::query_execution::lifecycle_plan::AttemptCredentialStorage>,
    ready: AttemptReady,
    handoff: Option<AttemptHandoffProducer>,
    profile_observer: Option<crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver>,
    #[cfg(all(test, novarocks_dev_controls))]
    original_disposal_gate: Option<Weak<crate::fixtures::recipe::ReadCloseGate>>,
}
enum AttemptSourceCaptures {
    Backend(Box<DistributedAttemptSourceCaptures>),
    #[cfg(test)]
    ProtocolHandoff(AttemptHandoffProducer),
}
impl AttemptSourceOriginalsObligation {
    pub(crate) fn activation(&self) -> novarocks_coordination_types::AttemptActivationIdentity {
        self.activation
    }
    /// The existing observation author pays both actual Backend allocations.
    /// Protocol fixtures retain less backing and receive no additional quota.
    pub(crate) const fn backing_bytes() -> usize {
        std::mem::size_of::<Self>() + std::mem::size_of::<DistributedAttemptSourceCaptures>()
    }
    /// Only the original blocking disposal body calls this. Returning from
    /// this body still requires the same actual Join/report/header retirement.
    pub(crate) fn dispose_on_executor(self) {
        match self.captures {
            AttemptSourceCaptures::Backend(mut original) => {
                if let Some(handoff) = &mut original.handoff {
                    handoff.retire_unclaimed();
                }
                // Pause the SAME credentialed disposal body with its actual
                // Backend captures intact, after Root read admission is sealed.
                #[cfg(all(test, novarocks_dev_controls))]
                if let Some(gate) = original.original_disposal_gate.take() {
                    gate.upgrade()
                        .expect("the caller retains its original disposal gate")
                        .wait();
                }
                let DistributedAttemptSourceCaptures {
                    inputs,
                    prepared,
                    credential_storage,
                    ready,
                    handoff,
                    profile_observer,
                    #[cfg(all(test, novarocks_dev_controls))]
                        original_disposal_gate: _,
                } = *original;
                drop((
                    inputs,
                    prepared,
                    credential_storage,
                    ready,
                    handoff,
                    profile_observer,
                ));
            }
            #[cfg(test)]
            AttemptSourceCaptures::ProtocolHandoff(mut original) => {
                original.retire_unclaimed();
                drop(original);
            }
        }
    }
}

/// A synchronous borrow of the original pending slots. It owns no new
/// captures, makes no copy and never crosses an async boundary. The sole
/// installer consumes it only after every typed Source preflight succeeds.
pub(crate) struct BackendOriginalSourceSlots<'a> {
    pub(crate) activation: novarocks_coordination_types::AttemptActivationIdentity,
    pub(crate) inputs: &'a mut ManifestBoundAttemptInputs,
    pub(crate) prepared: &'a mut Option<TaskExecutionPreparedQuery>,
    pub(crate) credential_storage:
        &'a mut Option<Arc<crate::query_execution::lifecycle_plan::AttemptCredentialStorage>>,
    pub(crate) ready: &'a mut Option<AttemptReady>,
    pub(crate) handoff: &'a mut Option<AttemptHandoffProducer>,
    pub(crate) profile_observer:
        &'a mut Option<crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver>,
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) original_disposal_gate: Option<Weak<crate::fixtures::recipe::ReadCloseGate>>,
}
impl BackendOriginalSourceSlots<'_> {
    pub(crate) fn split_plan_mut(
        &mut self,
    ) -> &mut Option<crate::query_execution::split_assignment_round::RoundSplitAssignmentPlan> {
        self.ready
            .as_mut()
            .expect("same original Backend ready remainder")
            .split_plan_mut()
    }
    pub(crate) fn take(self) -> AttemptSourceOriginalsObligation {
        assert_eq!(self.activation.execution(), self.inputs.execution_id());
        assert!(
            self.ready
                .as_ref()
                .is_some_and(AttemptReady::can_transfer_remainder)
        );
        assert!(
            self.credential_storage.is_some(),
            "retain the original storage table, including its empty identity"
        );
        AttemptSourceOriginalsObligation {
            activation: self.activation,
            captures: AttemptSourceCaptures::Backend(Box::new(DistributedAttemptSourceCaptures {
                inputs: self.inputs.take_for_source(),
                prepared: self.prepared.take(),
                credential_storage: self.credential_storage.take().unwrap(),
                ready: self.ready.take().unwrap(),
                handoff: self.handoff.take(),
                profile_observer: self.profile_observer.take(),
                #[cfg(all(test, novarocks_dev_controls))]
                original_disposal_gate: self.original_disposal_gate,
            })),
        }
    }
}

/// Production always supplies its original Backend pending slots. Protocol
/// fixtures exercise this same AP assembler without ever having a Backend M,
/// Ready or access owner; they cannot manufacture those missing originals.
pub(crate) enum AttemptSourceInputs<'a> {
    Backend(BackendOriginalSourceSlots<'a>),
    #[cfg(test)]
    ProtocolFixture {
        activation: novarocks_coordination_types::AttemptActivationIdentity,
        split: &'a mut Option<RoundSplitAssignmentPlan>,
        handoff: &'a mut Option<AttemptHandoffProducer>,
    },
}
impl AttemptSourceInputs<'_> {
    pub(crate) fn activation(&self) -> novarocks_coordination_types::AttemptActivationIdentity {
        match self {
            Self::Backend(original) => original.activation,
            #[cfg(test)]
            Self::ProtocolFixture { activation, .. } => *activation,
        }
    }
    pub(crate) fn split_plan_mut(&mut self) -> &mut Option<RoundSplitAssignmentPlan> {
        match self {
            Self::Backend(original) => original.split_plan_mut(),
            #[cfg(test)]
            Self::ProtocolFixture { split, .. } => split,
        }
    }
    pub(crate) fn take(self) -> Option<AttemptSourceOriginalsObligation> {
        match self {
            Self::Backend(original) => Some(original.take()),
            #[cfg(test)]
            Self::ProtocolFixture {
                activation,
                split,
                handoff,
            } => {
                assert!(
                    split.is_none(),
                    "the original fixture split must already belong to its Source"
                );
                handoff
                    .take()
                    .map(|original| AttemptSourceOriginalsObligation {
                        activation,
                        captures: AttemptSourceCaptures::ProtocolHandoff(original),
                    })
            }
        }
    }
}

struct DormantManifestHost {
    statement: Option<super::logical_execution::StatementExecutionProjection>,
    statement_deadline: Option<Instant>,
    activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
    logical_binding: Arc<super::logical_binding::LogicalAttemptBindingCell>,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
    prepared: Option<PreparedManifestAttempt>,
    ready: Option<AttemptReady>,
    establish: AttemptEstablishFacts,
    establish_preparation: crate::task_execution::host::transport::EstablishMaterialPreparation,
    participations: Box<[ParticipationRef]>,
    subscriptions: Option<StagedSubscriptionEndpoints>,
    authority: novarocks_workload_control::joint_admission::RpcAsyncActionAuthority,
    result_transport: Arc<RpcTaskResultTransport>,
    profile: Option<TaskFinalInfoCollector>,
    dynamic: Option<Arc<DynamicFilterRecords>>,
    retain_diagnostics: bool,
    original_exit: Option<crate::control_runtime::host::HostExit>,
}

impl DormantManifestHost {
    fn root(&self) -> novarocks_execution_types::TaskIdentity {
        self.prepared
            .as_ref()
            .expect("original dormant host")
            .graph()
            .root_identity()
    }

    fn take_protocol_facts(
        &mut self,
    ) -> Option<crate::task_execution::protocol_facts::AttemptProtocolFactsReceiver> {
        self.prepared.as_mut()?.publications.protocol_facts.take()
    }

    async fn converge_unstarted(
        &mut self,
    ) -> Result<(), novarocks_query::api::StatementBackendHealthFailure> {
        drop(self.subscriptions.take());
        match self.ready.as_mut() {
            Some(original) => original.close().await,
            // An empty shell is not exit evidence. Await only the SAME
            // installed Source's original health and actual HostExit.
            None => {
                novarocks_query::api::BackendInstalledAttemptPort::resources_exited(
                    self.logical_binding.as_ref(),
                    self.activation_identity,
                )
                .await
            }
        }
    }
}

impl ProjectedManifestAttempt {
    async fn install_original_source(
        &mut self,
        inputs: &mut ManifestBoundAttemptInputs,
        cancellation: &CancellationView,
    ) -> Result<InstalledAttemptHost, AttemptActivationFailure> {
        let host = &mut self.host;
        let activation = host.activation_identity;
        if inputs.execution_id() != activation.execution() {
            return Err(projection_message(
                "original Backend installation has a foreign manifest",
            ));
        }
        // Test-only metadata/pause of this SAME stable original projection.
        // No Source has installed, and every rich field remains in self/host.
        #[cfg(all(test, novarocks_dev_controls))]
        let fixture_row = if let Some(probe) = &host.runtime.original_install_probe {
            let row = probe.capture(
                activation,
                host.prepared
                    .as_ref()
                    .expect("same original pending manifest")
                    .graph(),
                Arc::downgrade(
                    self._credential_storage
                        .as_ref()
                        .expect("same original credentials"),
                ),
                self.original_root_port.clone(),
            );
            row.wait_for_release().await;
            Some(row)
        } else {
            None
        };
        let logical = host.logical_binding.bound().map_err(|error| {
            AttemptActivationFailure::local_exit_unproven(
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "original logical installation is unavailable",
                    Arc::new(error),
                ),
            )
        })?;
        let link = logical.links.borrow(activation).ok_or_else(|| {
            projection_message("original Backend installation has no issued activation link")
        })?;
        let mut logical_inputs = logical.inputs.loan().await.map_err(|error| {
            AttemptActivationFailure::local_exit_unproven(
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "original logical input inventory closed before activation binding",
                    Arc::new(error),
                ),
            )
        })?;
        let process = host.runtime.attempt_runtime.upgrade().ok_or_else(|| {
            projection_message("the original coordinator attempt runtime is closed")
        })?;
        // The original clock and opaque Establish getters run while their
        // entire pending projection still owns the M/Ready/resource slots.
        let initial_now = host.runtime.clock.now();
        host.establish_preparation
            .freeze(&host.establish, host.participations.iter().copied())
            .map_err(|error| {
                AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
                    error.preparation_input(),
                ))
            })?;
        if let Some(handoff) = self.handoff.as_mut() {
            handoff
                .bind(activation)
                .map_err(|error| AttemptActivationFailure::new(handoff_failure(error)))?;
        }
        let prepared = host
            .prepared
            .as_mut()
            .expect("one original Backend host installation");
        let observed = match &host.statement {
            Some(observation) => prepared
                .bind_statement_execution(observation, host.statement_deadline)
                .map_err(|error| projection_message(error.to_string()))?,
            None => false,
        };
        let prepared = host.prepared.take().unwrap();
        let leases = crate::task_execution::lease::RequestedLeaseDurations::DEFAULT;
        #[cfg(novarocks_dev_controls)]
        let root_observer = host
            .runtime
            .lifecycle_diagnostics
            .root_observer_for_execution(activation.execution());
        #[cfg(novarocks_dev_controls)]
        let observe_dev_root = root_observer.is_some();
        #[cfg(not(novarocks_dev_controls))]
        let observe_dev_root = false;
        let limits = novarocks_coordination_types::AttemptAuthorizationLimits {
            activation,
            establish_per_participation: logical.start.budgets.establish_per_participation,
            abort_per_participation: logical.start.budgets.abort_per_participation,
        };
        let original = InstallAttemptHost {
            #[cfg(test)]
            fixture_observation_budget: None,
            #[cfg(all(test, novarocks_dev_controls))]
            fixture_send_handoff: fixture_row.as_deref().and_then(
                original_install_fixture::OriginalInstallRow::original_send_handoff_fixture,
            ),
            #[cfg(all(test, not(novarocks_dev_controls)))]
            fixture_send_handoff: None,
            initial_now,
            process: &process,
            data: &host.runtime.data_runtime,
            clock: host.runtime.clock.clone(),
            activation,
            authorization_limits: limits,
            logical: &logical,
            link: &link,
            logical_inputs: &mut logical_inputs,
            original_exit: &mut host.original_exit,
            prepared,
            establish: &mut host.establish_preparation,
            subscriptions: host
                .subscriptions
                .take()
                .expect("same original staged WC Sources"),
            authority: host.authority.clone(),
            results: host.result_transport.clone(),
            profile: host.profile.take(),
            dynamic: host.dynamic.take(),
            originals: AttemptSourceInputs::Backend(BackendOriginalSourceSlots {
                activation,
                inputs,
                prepared: &mut self._prepared,
                credential_storage: &mut self._credential_storage,
                ready: &mut host.ready,
                handoff: &mut self.handoff,
                profile_observer: &mut self.profile_observer,
                #[cfg(all(test, novarocks_dev_controls))]
                original_disposal_gate: fixture_row
                    .as_ref()
                    .and_then(|row| row.original_disposal_gate()),
            }),
            policy: AttemptPlanPolicy {
                coordination: host.runtime.coordination_budgets,
                retry: host.runtime.task_update_retry_policy,
                initial_lease: leases.initial(),
                steady_lease: leases.steady(),
            },
            ids: attempt_id_seed(),
            retain_diagnostics: host.retain_diagnostics,
            observe_task_summaries: observed,
            observe_dev_root,
            observe_lifecycle: host.runtime.lifecycle_diagnostics.is_enabled(),
            #[cfg(novarocks_dev_controls)]
            root_observer,
        }
        .install();
        let original = match original {
            Ok(original) => original,
            Err(error) => {
                // Install returns before releasing the original startup gate.
                // This graph consequently did not issue any Worker Tasks.
                if observed
                    && let Some(observation) = &host.statement
                    && let Err(detail) = observation
                        .writer
                        .close_unstarted_attempt(activation.execution())
                {
                    tracing::error!(execution = ?activation.execution(), %detail, "Unstarted statement graph observation conflicts");
                }
                return Err(error);
            }
        };
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(row) = &fixture_row {
            row.bind_actual_exit(
                original.fixture_exit.observe_actual_exit(),
                original.fixture_sources.0,
            );
        }
        // Return the same two exclusive loans before initialization may await
        // LP/AP progress. The installed Source already owns every rich capture.
        drop(logical_inputs);
        drop(link);
        let mut startup = original.startup.clone();
        wait_original_attempt_initialization(
            &mut startup,
            host.logical_binding.as_ref(),
            activation,
            cancellation,
        )
        .await?;
        Ok(original)
    }
}

/// A closed startup is not itself a raw infrastructure failure or local-exit
/// receipt. Observe the SAME installed Source's actual health and exit before
/// returning an ordinary initialization refusal. Unproven exit stays sticky in
/// the original Backend custody; no retry, timeout or replacement receipt exists.
pub(crate) async fn wait_original_attempt_initialization(
    startup: &mut crate::task_execution::host::startup::AttemptStartup,
    binding: &super::logical_binding::LogicalAttemptBindingCell,
    activation: novarocks_coordination_types::AttemptActivationIdentity,
    cancellation: &CancellationView,
) -> Result<(), AttemptActivationFailure> {
    let Err(original_refusal) = startup.wait_initialized().await else {
        return Ok(());
    };
    novarocks_query::api::BackendInstalledAttemptPort::resources_exited(binding, activation)
        .await
        .map_err(AttemptActivationFailure::local_exit_unproven)?;
    let reason = cancellation
        .reason()
        .as_ref()
        .map(query_cancellation_reason)
        .unwrap_or(QueryFailureReason::PreparationProtocol);
    Err(AttemptActivationFailure::new(attempt_runtime_failure(
        reason,
        original_refusal,
    )))
}

fn attempt_id_seed() -> novarocks_attempt::ids::IdSeed {
    use uuid::{NoContext, Timestamp, Uuid};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("host wall time after Unix epoch");
    let uuid = Uuid::new_v7(Timestamp::from_unix(
        NoContext,
        now.as_secs(),
        now.subsec_nanos(),
    ))
    .as_u128();
    let counter = (((uuid >> 64) & 0x07ff) << 62) | (uuid & ((1u128 << 62) - 1));
    novarocks_attempt::ids::IdSeed::new(counter, (uuid >> 80) as u64)
}

struct ProductionDormantAttemptFactory {
    identity: novarocks_connector_types::OperationIdentity,
    statement: Option<super::logical_execution::StatementExecutionProjection>,
    logical_binding: Arc<super::logical_binding::LogicalAttemptBindingCell>,
    metadata_io: OriginalAttemptMetadataSource,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
    options: Arc<ResolvedQueryOptions>,
    diagnostics: ComputationDiagnostics,
    initial_credentials: Option<Weak<InitialComputationCredentials>>,
    handoffs: Option<AttemptHandoffReserveView>,
    pending_projection: Option<ProductionManifestAttemptProjection>,
    pending_handoff: Option<AttemptHandoffProducer>,
    #[cfg(novarocks_dev_controls)]
    split_open_observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl std::fmt::Debug for ProductionDormantAttemptFactory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProductionDormantAttemptFactory")
            .finish_non_exhaustive()
    }
}

impl CoordinatorDormantAttemptFactory for ProductionDormantAttemptFactory {
    type Behavior = CoordinatorTaskProtocolDormantBehavior<RegisteredManifestAttemptProjection>;

    fn create(
        &mut self,
        request: &AttemptPreparationRequest,
    ) -> Result<Self::Behavior, AttemptPreparationError> {
        if self.pending_projection.is_some() || self.pending_handoff.is_some() {
            return Err(attempt_failure(
                QueryFailureReason::PreparationProtocol,
                "the original Backend factory still retains a preparation source",
            ));
        }
        let capacity = request.result_capacity().ok_or_else(|| {
            attempt_failure(
                QueryFailureReason::PreparationProtocol,
                "the admitted attempt has no result capacity",
            )
        })?;
        let carrier = request
            .description()
            .row_carrier()
            .map_err(|error| attempt_failure(QueryFailureReason::PreparationProtocol, error))?;
        let delivery = ProductionRootDelivery::bind(carrier, Some(capacity.window_alias()))
            .map_err(|error| attempt_failure(QueryFailureReason::PreparationProtocol, error))?;
        let backend_actions = capacity
            .backend_action_authority()
            .map_err(|error| attempt_failure(QueryFailureReason::PreparationProtocol, error))?;
        self.pending_projection = Some(ProductionManifestAttemptProjection {
            identity: self.identity.clone(),
            statement: self.statement.clone(),
            statement_deadline: request
                .cancellation()
                .deadline()
                .map(|deadline| deadline.into_std()),
            logical_binding: self.logical_binding.clone(),
            metadata_io: self.metadata_io.clone(),
            control_binding: WorkerControlBinding::default(),
            source_cohort: BackendSourceCohortAdmission::default(),
            backend_actions,
            runtime: self.runtime.clone(),
            work_scope: capacity.scope().clone(),
            options: Arc::clone(&self.options),
            delivery,
            diagnostics: self.diagnostics,
            initial_credentials: self.initial_credentials.clone(),
            pending_credential_source: None,
            pending_initializer: None,
            pending_ready: None,
            pending_projected: None,
            credential_anchor: None,
            #[cfg(novarocks_dev_controls)]
            split_open_observation: self.split_open_observation.clone(),
        });
        if let Some(offers) = self.handoffs.as_ref() {
            // The actual producer enters this stable factory field before an
            // older offer's close can execute any callback outside its lock.
            offers
                .reserve_in(request.execution(), &mut self.pending_handoff)
                .map_err(|error| AttemptPreparationError::from(handoff_failure(error)))?;
        }
        Ok(CoordinatorTaskProtocolDormantBehavior::new(
            RegisteredManifestAttemptProjection {
                base: self.pending_projection.take().unwrap(),
                handoff: self.pending_handoff.take(),
                pending_projected: None,
            },
        ))
    }
}

/// Reserve the original resource cell before projection.
struct RegisteredManifestAttemptProjection {
    base: ProductionManifestAttemptProjection,
    handoff: Option<AttemptHandoffProducer>,
    // This complete original result survives a handoff notification unwind.
    pending_projected: Option<ProjectedManifestAttempt>,
}
impl std::fmt::Debug for RegisteredManifestAttemptProjection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredManifestAttemptProjection")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}
impl CoordinatorManifestAttemptProjection for RegisteredManifestAttemptProjection {
    fn poll_bind_controls(
        &mut self,
        manifest: &TaskManifestBinding,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), AttemptActivationFailure>> {
        self.base.poll_bind_controls(manifest, cx)
    }

    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a TaskManifestBinding,
        cancellation: CancellationView,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<ProjectedManifestAttempt, AttemptActivationFailure>,
                > + Send
                + 'a,
        >,
    > {
        if self.pending_projected.is_some() {
            return Box::pin(async {
                Err(projection_message(
                    "the original projected attempt still awaits source disposition",
                ))
            });
        }
        Box::pin(async move {
            self.pending_projected = Some(
                self.base
                    .project(activation_identity, prepared, manifest, cancellation)
                    .await?,
            );
            let projected = self.pending_projected.as_mut().unwrap();
            if let Some(handoff) = self.handoff.as_mut() {
                let protocol = projected.host.take_protocol_facts().ok_or_else(|| {
                    projection_message("internal Attempt lost its original protocol receiver")
                })?;
                handoff
                    .stage(
                        manifest.execution(),
                        projected.host.root(),
                        manifest.plan(),
                        AttemptHandoffResources::new(
                            protocol,
                            projected._credential_storage.clone(),
                            projected.profile_observer.take(),
                        ),
                    )
                    .map_err(|error| AttemptActivationFailure::new(handoff_failure(error)))?;
                projected.handoff = self.handoff.take();
            }
            Ok(self.pending_projected.take().unwrap())
        })
    }
    fn converge<'a>(&'a mut self) -> AttemptConvergenceFuture<'a> {
        Box::pin(async move {
            if let Some(projected) = self.pending_projected.as_mut() {
                if let Some(handoff) = projected.handoff.as_mut() {
                    handoff.retire_unclaimed();
                }
                projected.host.converge_unstarted().await?;
                // Only after actual original close may the synchronously
                // drop-safe return leave its stable receiving field.
                drop(self.pending_projected.take());
            }
            if let Some(handoff) = self.handoff.as_mut() {
                handoff.retire_unclaimed();
            }
            self.base.converge().await
        })
    }
}

impl CoordinatorManifestAttemptProjection for ProductionManifestAttemptProjection {
    fn poll_bind_controls(
        &mut self,
        manifest: &TaskManifestBinding,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), AttemptActivationFailure>> {
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(probe) = &self.runtime.original_install_probe {
            let candidate = probe.capture_candidate(manifest);
            if candidate.poll_released(cx).is_pending() {
                return std::task::Poll::Pending;
            }
        }
        let ProductionRootDelivery::Relayed { window, .. } = &self.delivery;
        // This is the SAME original projection field used by activation.
        // Internal binding derives from original positive payload/computation
        // grants and grows their full union without moving or refunding them.
        self.control_binding
            .poll(
                window,
                &self.work_scope,
                manifest.selected_network_origins(self.runtime.data_runtime.rpc_transport()),
                cx,
            )
            .map(|result| {
                result.map_err(|error| {
                    AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
                        ExecutionFailureInput::new(
                            error.failure_fact(),
                            SafeDetail::truncating_display(format_args!(
                                "Control binding refused: {error}"
                            )),
                            ExecutionFailureSite::Coordinator,
                        ),
                    ))
                })
            })
    }

    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a TaskManifestBinding,
        cancellation: CancellationView,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<ProjectedManifestAttempt, AttemptActivationFailure>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.project_attempt(activation_identity, prepared, manifest, cancellation)
                .await
        })
    }

    fn converge<'a>(&'a mut self) -> AttemptConvergenceFuture<'a> {
        Box::pin(async move {
            // Withdraw the same unpublished binding/reply before ending its
            // original preparation source; no Task RPC can precede this phase.
            self.control_binding.close();
            if let Some(projected) = self.pending_projected.as_mut() {
                projected.host.converge_unstarted().await?;
                drop(self.pending_projected.take());
            }
            if let Some(ready) = self.pending_ready.as_mut() {
                ready.close().await?;
            }
            if let Some(initializing) = self.pending_initializer.as_mut() {
                initializing.close().await?;
            }
            // All original source-open/close and panic-payload jobs actually
            // joined. Credential/source fields remain installed through that cut.
            self.pending_ready = None;
            self.pending_initializer = None;
            self.pending_credential_source = None;
            self.credential_anchor = None;
            self.source_cohort.close_after_sources();
            Ok(())
        })
    }
}

impl ProductionManifestAttemptProjection {
    async fn project_attempt(
        &mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &TaskManifestBinding,
        cancellation: CancellationView,
    ) -> Result<ProjectedManifestAttempt, AttemptActivationFailure> {
        if activation_identity.execution() != manifest.execution() {
            return Err(projection_message(
                "original activation differs from the exact projected manifest",
            ));
        }
        if self.pending_credential_source.is_some()
            || self.pending_initializer.is_some()
            || self.pending_ready.is_some()
            || self.pending_projected.is_some()
            || self.credential_anchor.is_some()
        {
            return Err(projection_message(
                "the original Backend initializer still owns its source disposition",
            ));
        }
        std::future::poll_fn(|cx| self.poll_bind_controls(manifest, cx)).await?;
        // Full parent D was bound by the original exact manifest above. One
        // positive cohort must precede writers, initializer, watch and every round RPC.
        let source_count = backend_source_count(
            prepared.typed_scans().count(),
            manifest.participations().len(),
        )
        .map_err(|error| projection_message(error.to_string()))?;
        std::future::poll_fn(|cx| self.source_cohort.poll(&self.work_scope, source_count, cx))
            .await
            .map_err(|error| {
                AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
                    ExecutionFailureInput::new(
                        error.failure_fact(),
                        SafeDetail::truncating_display(format_args!(
                            "Backend Source cohort refused: {error}"
                        )),
                        ExecutionFailureSite::Coordinator,
                    ),
                ))
            })?;
        let execution = manifest.execution();
        let schedule = prepared
            .schedule_from_manifest(manifest)
            .map_err(projection_failure)?;
        let feedback = Arc::new(
            RuntimeFilterFeedbackState::new(execution, Default::default())
                .map_err(|error| projection_message(error.to_string()))?,
        );
        let timeout_ms = self.options.runtime_options().query_max_run_time_ms();
        let deadline = match cancellation.deadline() {
            Some(deadline) => deadline.into_std(),
            None if timeout_ms.is_some() => {
                return Err(projection_message("Attempt has no admitted query deadline"));
            }
            None => Instant::now() + Duration::from_secs(300),
        };
        // This projection runs only after QA binds the original open ticket.
        // Upgrade once under the admitted attempt, then keep that exact owner
        // until its original table has crossed Backend initialization.
        self.credential_anchor = self
            .initial_credentials
            .as_ref()
            .map(|credentials| {
                credentials.upgrade().ok_or_else(|| projection_message(
                "initial computation credential custody was released before Backend projection",
            ))
            })
            .transpose()?;
        let write_session = if manifest.writer_cohorts().next().is_some() {
            let session = self
                .credential_anchor
                .as_ref()
                .and_then(|initial| initial.write_production_session())
                .and_then(|original| original.upgrade())
                .ok_or_else(|| {
                    projection_message("Backend writers have no original write production receiver")
                })?;
            // Original complete control D must already be bound. Registration
            // precedes initializer effects, round stage and every Create RPC.
            session
                .register_manifest_productions(
                    manifest,
                    &self.work_scope,
                    prepared
                        .rewritten_target_fact()
                        .map_err(projection_message)?,
                )
                .await
                .map_err(write_production_failure)?;
            Some(session)
        } else {
            None
        };
        self.pending_credential_source = Some(match &self.credential_anchor {
            Some(credentials) => credentials
                .take_source(execution)
                .map_err(projection_failure)?,
            None => RoundCredentialLeaseSource::fresh(execution),
        });
        let connector_context = crate::connector::query_connector_request_context_on_runtime(
            self.runtime.data_runtime.handle(),
            deadline,
            novarocks_query::cancellation::QueryCancellationView::governed(
                cancellation.clone(),
                timeout_ms,
            ),
            self.identity.clone(),
        )
        .map_err(projection_message)?;
        // The original action strongly owns and drives this source until all
        // original initializers actually exit. A scope cannot replace it.
        let unavailable = || {
            projection_message("original metadata I/O source exited before Backend initialization")
        };
        let (connector_context, metadata_preparation) = match &self.metadata_io {
            OriginalAttemptMetadataSource::Read(original) => {
                let original = original.upgrade().ok_or_else(unavailable)?;
                let preparation = original.original().as_ref().map(Arc::downgrade);
                (connector_context.with_io_admission(original), preparation)
            }
            OriginalAttemptMetadataSource::Computation(original) => (
                connector_context.with_io_admission(original.upgrade().ok_or_else(unavailable)?),
                Some(original.clone()),
            ),
        };
        let connector_context = self
            .pending_credential_source
            .as_ref()
            .unwrap()
            .connector_request_context(connector_context)
            .map_err(projection_message)?;
        // Reborrow after the mutable binding/cohort awaits; initializer keeps
        // the same original window alias and its payload/computation owners.
        let ProductionRootDelivery::Relayed { window, .. } = &self.delivery;
        let scope_scans = prepared
            .required_aggregate_scope_scans()
            .collect::<Vec<_>>();
        let statement_detail_nodes = self
            .statement
            .as_ref()
            .and_then(|_| prepared.statement_detail_nodes());
        let query_deadline = cancellation.deadline().map(tokio::time::Instant::into_std);
        AttemptInitializing::new_governed_in(
            execution,
            self.work_scope.clone(),
            window.clone(),
            self.source_cohort
                .borrowed()
                .map_err(|error| projection_message(error.to_string()))?,
            prepared,
            schedule,
            self.runtime.task_update_retry_policy,
            Arc::clone(&feedback),
            self.runtime.split_initial_wait_cap,
            connector_context,
            cancellation,
            self.runtime.data_runtime.clone(),
            metadata_preparation,
            &mut self.pending_credential_source,
            &mut self.pending_initializer,
        )
        .map_err(projection_failure)?;
        let coverage = self
            .credential_anchor
            .as_ref()
            .and_then(|original| original.split_coverage())
            .cloned();
        let initializing = self.pending_initializer.as_mut().unwrap();
        #[cfg(novarocks_dev_controls)]
        if let Some(control) = &self.runtime.data_runtime.control_rpc
            && let Some(nomination) = self
                .split_open_observation
                .as_ref()
                .and_then(|owner| owner.nomination_for_exact_execution(execution))
        {
            control.bind(execution, &nomination);
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(grant) = self
            .runtime
            .split_open_control
            .as_ref()
            .and_then(|control| {
                let nomination = self
                    .split_open_observation
                    .as_ref()?
                    .nomination_for_exact_execution(execution)?;
                control.for_nomination(&nomination)
            })
        {
            initializing
                .bind_split_open_control(grant)
                .map_err(projection_message)?;
        }
        for (channel, scan) in scope_scans {
            let scope = feedback
                .bind_required_scope(channel, scan)
                .map_err(projection_message)?;
            initializing
                .bind_deferred_scope(scope)
                .map_err(projection_failure)?;
        }
        if coverage.is_some() {
            initializing.require_enumeration_coverage();
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(fault) = self.credential_anchor.as_ref().and_then(|original| {
            original
                .content_target_early_close
                .lock()
                .expect("original content target grant")
                .take()
        }) {
            initializing
                .bind_content_target_early_close(fault)
                .map_err(projection_message)?;
        }
        initializing
            .initialize()
            .await
            .map_err(projection_failure)?;
        initializing.take_ready_in(&mut self.pending_ready);
        if let Some(coverage) = coverage {
            let receipts = self
                .pending_ready
                .as_ref()
                .unwrap()
                .enumeration_receipts()
                .ok_or_else(|| {
                    projection_message("Backend MV lost its frozen split enumeration obligation")
                })?;
            coverage
                .install(execution, receipts)
                .map_err(projection_message)?;
        }
        let (ready_execution, artifacts, schedule, ready_feedback, credential_leases) = self
            .pending_ready
            .as_mut()
            .unwrap()
            .take_preparation_parts();
        if ready_execution != execution || !Arc::ptr_eq(&feedback, &ready_feedback) {
            return Err(projection_message(
                "attempt initialization returned facts for another Attempt",
            ));
        }

        let scheduled = crate::runtime_filter::plan_encoder::bind_runtime_filters(artifacts)
            .and_then(|artifacts| artifacts.bind_schedule(schedule))
            .map_err(projection_failure)?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(AttemptActivationFailure::new(attempt_runtime_failure(
                QueryFailureReason::DeadlineExceeded,
                "query deadline elapsed before Runtime filter deployment",
            )));
        }
        let deployment = compile_scheduled_runtime_filter_deployment(
            scheduled
                .runtime_filter_scheduled_view()
                .map_err(projection_failure)?,
            CoordinatorRuntimeFilterDeploymentCompilerConfig::from_query_lifecycle(
                self.options
                    .runtime_filter_lifecycle(remaining.max(Duration::from_millis(1))),
                self.runtime.runtime_filter_worker_count.get(),
            )
            .map_err(projection_failure)?,
        )
        .map_err(projection_failure)?;
        let feedback_declaration = deployment.feedback_declaration().clone();
        feedback
            .configure(feedback_declaration.clone(), |key| {
                manifest
                    .tasks()
                    .iter()
                    .find(|task| task.task_key() == key)
                    .map(|task| task.identity())
            })
            .map_err(projection_message)?;
        let deployment = scheduled
            .seal_runtime_filter_deployment(deployment.contributions())
            .map_err(projection_failure)?;
        let ready = scheduled
            .attach_runtime_filter_deployment(deployment)
            .map_err(projection_failure)?;

        let live_backends = manifest
            .participations()
            .iter()
            .map(|participation| participation.backend().target().clone())
            .collect::<Vec<_>>();
        let options = QueryInitOptions::new(
            execution,
            live_backends,
            &self.options,
            ProtocolQueryOptions::from_proto(encode_query_options(self.options.runtime_options())),
        )
        .map_err(projection_failure)?
        .with_credential_leases(credential_leases);
        // The frozen writer handle must resolve against the same generation
        // as its original session, including writes with no provider reads.
        let catalog_mode = manifest.catalog_management_mode().ok_or_else(|| {
            projection_message("backend placement has no catalog management mode")
        })?;
        let options = match (catalog_mode, write_session.as_ref()) {
            (novarocks_execution_types::CatalogManagementMode::Static, _) => options,
            (_, Some(session)) => {
                let catalogs = crate::query_execution::artifact::merge_write_session_catalog(
                    options.catalog_set(),
                    session,
                )
                .map_err(projection_failure)?;
                options.with_catalog_set(catalogs)
            }
            (_, None) => options,
        };
        let mut task_prepared = ready
            .prepare_task_execution(options, Some(catalog_mode))
            .map_err(projection_failure)?;
        let submission = encode_rpc_submission(
            &task_prepared
                .submission_view()
                .map_err(projection_failure)?,
        )
        .map_err(projection_message)?;
        let (submissions, root_fetch) = task_prepared
            .seal_task_submission(submission)
            .map_err(projection_failure)?
            .into_parts();
        if !root_fetch.uses_result_buffer() {
            return Err(projection_message(
                "logical execution root does not own a Result buffer",
            ));
        }

        let mut runtime_filters = Vec::with_capacity(manifest.participations().len());
        let compiled_filters = task_prepared.runtime_filter_contributions();
        for participation in manifest.participations() {
            let backend = participation.backend();
            let contribution = match compiled_filters.get(&backend.backend_idx()) {
                Some(contribution) => contribution.clone(),
                None if compiled_filters.is_empty() => Default::default(),
                None => {
                    return Err(projection_message(format!(
                        "runtime filter deployment omits manifest backend {}",
                        backend.process_id()
                    )));
                }
            };
            runtime_filters.push((backend.process_id(), contribution));
        }
        let query_options = *task_prepared.init_options().query_options().as_proto();
        let leases = task_prepared.init_options().credential_leases();
        let establish = AttemptEstablishFacts::freeze_managed(
            catalog_mode,
            manifest.participation_catalogs(),
            task_prepared.catalog_set(),
            runtime_filters,
            query_options,
            leases.leases().iter().map(|lease| lease.descriptor()),
            self.identity.clone(),
        )
        .map_err(|error| projection_message(error.to_string()))?
        .with_query_deadline(query_deadline);
        // Preserve the original capability beyond projection. Its planning
        // route and material remain attached to this exact attempt until the
        // domain result transfers them to its publication owner.
        let storage = task_prepared.take_terminal_storage();
        if let Some(credentials) = &self.credential_anchor {
            credentials
                .verify_storage(&storage)
                .map_err(projection_failure)?;
        }
        // Even an empty table carries the original collector's transfer fact.
        let credential_storage = Some(storage);
        let mut inputs = {
            let mut plans = SubmissionTaskPlans::index_manifest(submissions, manifest)
                .map_err(|error| projection_message(error.to_string()))?;
            ManifestAttemptInputs::freeze(manifest, &mut plans, self.runtime.transport_budget())
                .map_err(|error| projection_message(error.to_string()))?
                .bind_process_observations(self.runtime.process_observation.as_ref())
        };
        if self.statement.is_some() {
            inputs.statement_analyzed = matches!(self.diagnostics, ComputationDiagnostics::Profile);
            inputs.statement_detail = statement_detail_nodes
                .and_then(|plan_nodes| inputs.graph.statement_detail_plan(&plan_nodes));
        }
        let root = inputs.graph.root_identity();
        let participations = inputs.graph.participations().copied().collect::<Box<[_]>>();
        let cohort = self
            .source_cohort
            .borrowed()
            .map_err(|error| projection_message(error.to_string()))?;
        let result_runtime = self.runtime.data_runtime.clone();
        #[cfg(novarocks_dev_controls)]
        let result_runtime = result_runtime.for_observation(execution);
        let result_transport = Arc::new(
            RpcTaskResultTransport::new(
                inputs.backends.clone(),
                result_runtime,
                TaskReadGrace::new(
                    self.runtime
                        .transport_budget()
                        .coordinator_queue_residence(),
                ),
            )
            .map_err(projection_message)?,
        );
        let dynamic = (feedback_declaration.channels().len() != 0)
            .then(|| DynamicFilterRecords::new(result_transport.clone(), feedback));
        #[cfg(all(test, novarocks_dev_controls))]
        let original_root_port;
        let root_binding = match &self.delivery {
            ProductionRootDelivery::Relayed {
                kind,
                client_rows,
                window,
            } => {
                let frontier = RootRelayFrontier::new(
                    root,
                    novarocks_result_types::RootProfileId::V1,
                    *kind,
                    *client_rows,
                )
                .map_err(|error| projection_message(error.to_string()))?;
                let port = RpcBoundedRootReadPort::new(result_transport.clone());
                #[cfg(novarocks_dev_controls)]
                let port = port.with_root_observer(
                    self.runtime
                        .lifecycle_diagnostics
                        .root_observer_for_execution(execution),
                );
                let port = Arc::new(port);
                #[cfg(all(test, novarocks_dev_controls))]
                {
                    original_root_port = Arc::downgrade(&port);
                }
                RootRelayBinding {
                    port,
                    frontier,
                    window: window.clone(),
                    max_wait: Duration::from_millis(250),
                }
            }
        };
        let retain_diagnostics = matches!(self.diagnostics, ComputationDiagnostics::Profile);
        let (profile, profile_observer) = if retain_diagnostics {
            let mut original = TaskFinalInfoCollector::from_graph(
                result_transport.clone(),
                true,
                &inputs.graph,
                Arc::new(NotifyWake::new(Arc::new(tokio::sync::Notify::new()))),
            );
            let observer = original
                .enable_profile_observation()
                .map_err(|error| projection_message(error.to_string()))?;
            (Some(original), Some(observer))
        } else {
            (None, None)
        };
        let subscriptions = stage_subscription_endpoints(
            &inputs.members,
            FrozenSubscriptionStageInputs {
                backends: &inputs.backends,
                data: &self.runtime.data_runtime,
                scope: &self.work_scope,
                cohort: &cohort,
                execution,
            },
        )
        .map_err(|error| {
            projection_message(format!("stage original Backend subscriptions: {error:?}"))
        })?;
        let prepared = inputs
            .prepare_publications()
            .map_err(|error| projection_message(error.to_string()))?;
        self.pending_projected = Some(ProjectedManifestAttempt {
            #[cfg(all(test, novarocks_dev_controls))]
            original_root_port,
            host: DormantManifestHost {
                statement: self.statement.clone(),
                statement_deadline: self.statement_deadline,
                activation_identity,
                logical_binding: self.logical_binding.clone(),
                runtime: self.runtime.clone(),
                prepared: Some(prepared),
                ready: Some(self.pending_ready.take().expect("original opened Sources")),
                establish,
                establish_preparation:
                    crate::task_execution::host::transport::EstablishMaterialPreparation::new(),
                participations,
                subscriptions: Some(subscriptions),
                authority: self.backend_actions.clone(),
                result_transport,
                profile,
                dynamic,
                retain_diagnostics,
                original_exit: None,
            },
            rows: Some(root_binding),
            _prepared: Some(task_prepared),
            _credential_storage: credential_storage,
            handoff: None,
            profile_observer,
        });
        self.pending_projected
            .as_mut()
            .expect("same original projected attempt")
            .host
            .ready
            .as_mut()
            .expect("same original ready remainder")
            .close_empty_split_remainder()
            .await
            .map_err(AttemptActivationFailure::local_exit_unproven)?;
        Ok(self.pending_projected.take().unwrap())
    }
}

/// Preserve the handoff author's typed local invariant failure through Backend.
fn handoff_failure(error: QueryExecutionError) -> AttemptPreparationFailure {
    match error.execution_failure() {
        Some(input) => AttemptPreparationFailure::from_input(input.clone()),
        None => attempt_runtime_failure(QueryFailureReason::PreparationProtocol, error),
    }
}

/// Preserve the production owner's real refusal; capacity is not a Backend protocol invariant.
fn write_production_failure(
    error: novarocks_connector_types::ConnectorError,
) -> AttemptActivationFailure {
    tracing::debug!(error = %error, "Backend write production registration failed");
    AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
        ExecutionFailureInput::new(
            error.failure_fact(),
            SafeDetail::truncating("backend write production responsibility was refused"),
            ExecutionFailureSite::Coordinator,
        ),
    ))
}

fn projection_failure(error: DistributedQueryError) -> AttemptActivationFailure {
    AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
        error.into_execution_failure_input(),
    ))
}

fn projection_message(message: impl Into<String>) -> AttemptActivationFailure {
    AttemptActivationFailure::new(attempt_runtime_failure(
        QueryFailureReason::PreparationProtocol,
        message.into(),
    ))
}

/// Dormant half of the concrete manifest-only Task protocol behavior.
pub(crate) struct CoordinatorTaskProtocolDormantBehavior<P> {
    projection: P,
    pending_projected: Option<ProjectedManifestAttempt>,
}

impl<P> std::fmt::Debug for CoordinatorTaskProtocolDormantBehavior<P>
where
    P: std::fmt::Debug,
{
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CoordinatorTaskProtocolDormantBehavior")
            .field("projection", &self.projection)
            .finish()
    }
}

impl<P> CoordinatorTaskProtocolDormantBehavior<P> {
    pub(crate) fn new(projection: P) -> Self {
        Self {
            projection,
            pending_projected: None,
        }
    }
}

impl<P> CoordinatorDormantAttemptBehavior for CoordinatorTaskProtocolDormantBehavior<P>
where
    P: CoordinatorManifestAttemptProjection,
{
    fn activate<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        inputs: &'a mut ManifestBoundAttemptInputs,
        cancellation: CancellationView,
    ) -> AttemptActivationFuture<'a> {
        Box::pin(async move {
            if activation_identity.execution() != inputs.execution_id() {
                return Err(projection_message(
                    "original activation differs from its retained manifest execution",
                ));
            }
            let transaction = inputs.begin_activation().map_err(|error| {
                AttemptActivationFailure::new(attempt_runtime_failure(
                    QueryFailureReason::PreparationProtocol,
                    error.to_string(),
                ))
            })?;
            assert!(
                self.pending_projected.is_none(),
                "one original pending Backend projection"
            );
            self.pending_projected = Some({
                let (prepared, manifest) = transaction.into_prepared_and_manifest();
                self.projection
                    .project(
                        activation_identity,
                        prepared,
                        manifest,
                        cancellation.clone(),
                    )
                    .await?
            });
            let _installed = self
                .pending_projected
                .as_mut()
                .unwrap()
                .install_original_source(inputs, &cancellation)
                .await?;
            let attempt = self.pending_projected.take().unwrap();
            Ok(match attempt.rows {
                Some(binding) => ActivatedAttempt::relayed_rows(activation_identity, binding),
                None => ActivatedAttempt::completion(activation_identity),
            })
        })
    }

    fn converge<'a>(
        &'a mut self,
        _inputs: &'a mut ManifestBoundAttemptInputs,
    ) -> AttemptConvergenceFuture<'a> {
        Box::pin(async move {
            if let Some(original) = self.pending_projected.as_mut() {
                original.host.converge_unstarted().await?;
                drop(self.pending_projected.take());
                return Ok(());
            }
            self.projection.converge().await
        })
    }
}

trait RetainedAttemptInputs: std::fmt::Debug + Send + 'static {
    type Manifest: std::fmt::Debug + Send + 'static;

    fn eligible_backends(&self) -> &[novarocks_cluster_types::WorkerProcessId];

    fn manifest_eligible_backends(
        manifest: &Self::Manifest,
    ) -> &[novarocks_cluster_types::WorkerProcessId];

    fn validate_bound_schedule(
        manifest: &Self::Manifest,
        schedule: &AttemptSchedule,
    ) -> Result<(), AttemptActivationFailure>;

    #[cfg(novarocks_dev_controls)]
    fn publish_fault_task_selection(
        manifest: &Self::Manifest,
        controls: &novarocks_native_adapter::test_controls::RpcTestControls,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Result<(), AttemptActivationFailure>;

    fn bind_manifest(
        self,
        schedule: &AttemptSchedule,
    ) -> Result<Self::Manifest, AttemptActivationFailure>;
}

impl RetainedAttemptInputs for SnapshotBoundDormantAttemptInputs {
    type Manifest = ManifestBoundAttemptInputs;

    #[cfg(novarocks_dev_controls)]
    fn publish_fault_task_selection(
        inputs: &Self::Manifest,
        controls: &novarocks_native_adapter::test_controls::RpcTestControls,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Result<(), AttemptActivationFailure> {
        let publish = || -> Result<(), String> {
            if controls.needs_mark_join_selection(nomination)? {
                let (task,destination) = inputs.manifest().remote_mark_join_sender().ok_or("selected original manifest has no mark join with an actual remote output destination")?;
                controls.publish_nominated_mark_join_task(nomination, task, destination)?;
            }
            if controls.needs_remote_writer_selection(nomination)? {
                let manifest = inputs.manifest();
                let task = manifest.remote_writer_sender().ok_or(
                    "selected original manifest has no remote writer sender into its Root",
                )?;
                controls.publish_nominated_writer_task(
                    nomination,
                    task,
                    manifest.root().worker_process_id(),
                )?;
            }
            Ok(())
        };
        publish().map_err(|detail| {
            AttemptActivationFailure::new(attempt_runtime_failure(
                QueryFailureReason::PreparationProtocol,
                detail,
            ))
        })
    }

    fn validate_bound_schedule(
        manifest: &Self::Manifest,
        schedule: &AttemptSchedule,
    ) -> Result<(), AttemptActivationFailure> {
        manifest
            .manifest()
            .validate_schedule(schedule)
            .map_err(projection_failure)
    }

    fn eligible_backends(&self) -> &[novarocks_cluster_types::WorkerProcessId] {
        self.eligible_backends()
    }

    fn manifest_eligible_backends(
        manifest: &Self::Manifest,
    ) -> &[novarocks_cluster_types::WorkerProcessId] {
        manifest.eligible_backends()
    }

    fn bind_manifest(
        self,
        schedule: &AttemptSchedule,
    ) -> Result<Self::Manifest, AttemptActivationFailure> {
        self.bind_manifest(schedule).map_err(|error| {
            AttemptActivationFailure::new(attempt_runtime_failure(
                QueryFailureReason::PreparationProtocol,
                error.to_string(),
            ))
        })
    }
}

/// Fixed dormant owner which keeps topology authority in the adapter instead
/// of delegating it to a replaceable factory implementation.
struct SnapshotBoundDormantAttemptOwner<B, I = SnapshotBoundDormantAttemptInputs>
where
    I: RetainedAttemptInputs,
    B: CoordinatorDormantAttemptBehavior<I::Manifest>,
{
    #[cfg(novarocks_dev_controls)]
    test_placement: Option<(
        Arc<novarocks_native_adapter::test_controls::RpcTestControls>,
        novarocks_dev_controls::target_binding::StatementWorkNomination,
    )>,
    dormant_inputs: Option<I>,
    manifest_inputs: Option<I::Manifest>,
    behavior: B,
}

impl<B, I> std::fmt::Debug for SnapshotBoundDormantAttemptOwner<B, I>
where
    B: CoordinatorDormantAttemptBehavior<I::Manifest>,
    I: RetainedAttemptInputs,
{
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SnapshotBoundDormantAttemptOwner")
            .field("dormant_inputs", &self.dormant_inputs)
            .field("manifest_inputs", &self.manifest_inputs)
            .field("behavior", &self.behavior)
            .finish()
    }
}

impl<B, I> SnapshotBoundDormantAttemptOwner<B, I>
where
    I: RetainedAttemptInputs,
    B: CoordinatorDormantAttemptBehavior<I::Manifest>,
{
    fn new(inputs: I, behavior: B) -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            test_placement: None,
            dormant_inputs: Some(inputs),
            manifest_inputs: None,
            behavior,
        }
    }

    #[cfg(test)]
    fn from_manifest(inputs: I::Manifest, behavior: B) -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            test_placement: None,
            dormant_inputs: None,
            manifest_inputs: Some(inputs),
            behavior,
        }
    }

    fn retained_eligible_backends(&self) -> &[novarocks_cluster_types::WorkerProcessId] {
        match &self.dormant_inputs {
            Some(inputs) => inputs.eligible_backends(),
            None => I::manifest_eligible_backends(
                self.manifest_inputs
                    .as_ref()
                    .expect("dormant owner retains its bound manifest until activation"),
            ),
        }
    }

    fn bind_manifest(
        &mut self,
        schedule: &AttemptSchedule,
    ) -> Result<(), AttemptActivationFailure> {
        if let Some(manifest) = self.manifest_inputs.as_ref() {
            return I::validate_bound_schedule(manifest, schedule);
        }
        let inputs = self
            .dormant_inputs
            .take()
            .expect("Query Application activates a dormant Attempt only once");
        self.manifest_inputs = Some(inputs.bind_manifest(schedule)?);
        #[cfg(novarocks_dev_controls)]
        if let Some((controls, nomination)) = &self.test_placement {
            I::publish_fault_task_selection(
                self.manifest_inputs.as_ref().unwrap(),
                controls,
                nomination,
            )?;
        }
        Ok(())
    }

    fn activate_retained<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        cancellation: CancellationView,
    ) -> AttemptActivationFuture<'a> {
        self.behavior.activate(
            activation_identity,
            self.manifest_inputs
                .as_mut()
                .expect("activation retains its original manifest inputs"),
            cancellation,
        )
    }

    fn converge_retained<'a>(
        &'a mut self,
        cancellation: CancellationView,
    ) -> AttemptConvergenceFuture<'a>
    where
        B: CoordinatorDormantAttemptBehavior<I::Manifest>,
    {
        // Cleanup is irrevocable. Its private borrowed chain needs no owned
        // cancellation view whose notification-bearing Drop could follow a
        // retained health clone through several async return frames.
        drop(cancellation);
        Box::pin(async move {
            match self.manifest_inputs.as_mut() {
                Some(inputs) => self.behavior.converge(inputs).await,
                None => Ok(()),
            }
        })
    }
}

impl<B> DormantAttemptOwner for SnapshotBoundDormantAttemptOwner<B>
where
    B: CoordinatorDormantAttemptBehavior,
{
    #[cfg(novarocks_dev_controls)]
    fn test_preferred_worker_process(
        &self,
        execution: novarocks_execution_types::QueryExecutionId,
    ) -> Result<Option<novarocks_cluster_types::WorkerProcessId>, String> {
        match &self.test_placement {
            Some((controls, nomination)) => {
                controls.preferred_worker_process(nomination, execution)
            }
            None => Ok(None),
        }
    }
    fn eligible_backends(&self) -> &[novarocks_cluster_types::WorkerProcessId] {
        self.retained_eligible_backends()
    }

    fn catalog_placement(&self) -> Option<novarocks_query::api::CatalogPlacementFacts<'_>> {
        self.dormant_inputs
            .as_ref()
            .and_then(SnapshotBoundDormantAttemptInputs::catalog_placement)
    }

    fn activate<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        schedule: &'a AttemptSchedule,
        cancellation: CancellationView,
    ) -> AttemptActivationFuture<'a> {
        if activation_identity.execution() != schedule.execution() {
            return Box::pin(async {
                Err(projection_message(
                    "original activation differs from its exact schedule execution",
                ))
            });
        }
        if let Err(error) = self.bind_manifest(schedule) {
            return Box::pin(async move { Err(error) });
        }
        self.activate_retained(activation_identity, cancellation)
    }

    fn converge<'a>(&'a mut self, cancellation: CancellationView) -> AttemptConvergenceFuture<'a> {
        self.converge_retained(cancellation)
    }
}

/// Per-logical-execution Coordinator adapter for Attempt preparation.
///
/// Each call captures membership once, derives the Query Application placement
/// inputs from the owner that retains that capture, and returns a dormant owner
/// which must consume the same capture at activation.
pub(crate) struct CoordinatorAttemptPreparationPort<F: CoordinatorDormantAttemptFactory> {
    state: CoordinatorAttemptPreparationState<F>,
}

struct CoordinatorAttemptPreparationState<F: CoordinatorDormantAttemptFactory> {
    pending_snapshot: Option<novarocks_query::api::WorkerTopologySnapshot>,
    pending_inputs: Option<SnapshotBoundDormantAttemptInputs>,
    pending_behavior: Option<F::Behavior>,
    pending_owner: Option<Box<dyn DormantAttemptOwner>>,
    pending_scheduling: Option<novarocks_query::api::ExecutionSchedulingFacts>,
    template: PreparedDistributedAttemptTemplate,
    topology: WorkerTopologyService,
    dormant_factory: F,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    controls: Option<Arc<novarocks_native_adapter::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observations:
        Option<Arc<novarocks_native_adapter::test_observation_controls::WorkerObservationControls>>,
}

impl<F> std::fmt::Debug for CoordinatorAttemptPreparationPort<F>
where
    F: CoordinatorDormantAttemptFactory,
{
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CoordinatorAttemptPreparationPort")
            .finish_non_exhaustive()
    }
}

impl<F> CoordinatorAttemptPreparationPort<F>
where
    F: CoordinatorDormantAttemptFactory,
{
    pub(crate) fn new(
        template: PreparedDistributedAttemptTemplate,
        topology: WorkerTopologyService,
        dormant_factory: F,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
        #[cfg(novarocks_dev_controls)] controls: Option<
            Arc<novarocks_native_adapter::test_controls::RpcTestControls>,
        >,
        #[cfg(novarocks_dev_controls)] observations: Option<
            Arc<novarocks_native_adapter::test_observation_controls::WorkerObservationControls>,
        >,
    ) -> Self {
        Self {
            state: CoordinatorAttemptPreparationState {
                pending_snapshot: None,
                pending_inputs: None,
                pending_behavior: None,
                pending_owner: None,
                pending_scheduling: None,
                template,
                topology,
                dormant_factory,
                #[cfg(novarocks_dev_controls)]
                observation,
                #[cfg(novarocks_dev_controls)]
                controls,
                #[cfg(novarocks_dev_controls)]
                observations,
            },
        }
    }
}

impl<F> AttemptPreparationPort for CoordinatorAttemptPreparationPort<F>
where
    F: CoordinatorDormantAttemptFactory,
{
    fn prepare_in<'a>(
        &'a mut self,
        request: &'a mut AttemptPreparationWork,
    ) -> AttemptPreparationFuture<'a> {
        let state = &mut self.state;
        Box::pin(async move {
            #[cfg(novarocks_dev_controls)]
            if let Some(observation) = &state.observation {
                observation.bind_attempt(request.execution());
            }
            state.pending_snapshot = Some(capture_attempt_topology(&state.topology)?);
            let snapshot = state.pending_snapshot.as_ref().unwrap();
            #[cfg(novarocks_dev_controls)]
            let nominated_execution = state
                .observation
                .as_ref()
                .and_then(|handle| handle.nomination_for_exact_execution(request.execution()));
            #[cfg(novarocks_dev_controls)]
            if let Some(nomination) = &nominated_execution {
                for target in snapshot.targets() {
                    let process = target.process_id().map_err(|error| {
                        attempt_failure(QueryFailureReason::PreparationProtocol, error.to_string())
                    })?;
                    let binding = (|| -> Result<(), String> {
                        if let Some(controls) = &state.controls {
                            controls.publish_nominated_binding(
                                nomination,
                                process,
                                request.execution(),
                            )?;
                        }
                        if let Some(observations) = &state.observations {
                            for action in [
                                "task-protocol",
                                "reader-marker",
                                "writer-marker",
                                "catalog-materialization",
                                "catalog-lifecycle",
                                "exchange-snapshot",
                                "catalog-hold",
                                "catalog-failure",
                            ] {
                                observations.publish_nominated_binding(
                                    action,
                                    nomination,
                                    process,
                                    request.execution(),
                                )?;
                            }
                        }
                        Ok(())
                    })();
                    binding.map_err(|error| {
                        attempt_failure(QueryFailureReason::PreparationProtocol, error)
                    })?;
                }
            }
            state.pending_scheduling =
                Some(state.template.attempt_scheduling_facts().map_err(|error| {
                    attempt_failure(QueryFailureReason::PreparationProtocol, error)
                })?);
            state.pending_inputs = Some(
                SnapshotBoundDormantAttemptInputs::capture(
                    &state.template,
                    request,
                    state.pending_snapshot.take().unwrap(),
                )
                .map_err(|error| {
                    attempt_failure(QueryFailureReason::PreparationProtocol, error.to_string())
                })?,
            );
            state.pending_behavior = Some(state.dormant_factory.create(request)?);
            let owner = SnapshotBoundDormantAttemptOwner::new(
                state.pending_inputs.take().unwrap(),
                state.pending_behavior.take().unwrap(),
            );
            #[cfg(novarocks_dev_controls)]
            let owner = {
                let mut owner = owner;
                owner.test_placement = state.controls.clone().zip(nominated_execution);
                owner
            };
            state.pending_owner = Some(Box::new(owner));
            request
                .bind_in(&mut state.pending_scheduling, &mut state.pending_owner)
                .map_err(AttemptPreparationError::from)
        })
    }
}

fn capture_attempt_topology(
    topology: &WorkerTopologyService,
) -> Result<novarocks_query::api::WorkerTopologySnapshot, AttemptPreparationError> {
    topology.snapshot().map_err(|error| {
        attempt_failure(
            QueryFailureReason::ObservationLost,
            format!("failed to capture Attempt topology: {error}"),
        )
    })
}

fn query_cancellation_reason(
    reason: &novarocks_workload_control::CancellationReason,
) -> QueryFailureReason {
    match reason {
        novarocks_workload_control::CancellationReason::DeadlineExceeded
        | novarocks_workload_control::CancellationReason::CoordinatorDrainDeadlineExceeded => {
            QueryFailureReason::DeadlineExceeded
        }
        _ => QueryFailureReason::Cancelled,
    }
}

fn attempt_failure(
    reason: QueryFailureReason,
    diagnostic: impl std::fmt::Display,
) -> AttemptPreparationError {
    attempt_runtime_failure(reason, diagnostic).into()
}
fn attempt_runtime_failure(
    reason: QueryFailureReason,
    diagnostic: impl std::fmt::Display,
) -> AttemptPreparationFailure {
    tracing::debug!(reason = ?reason, error = %diagnostic, "Attempt preparation failed");
    // These are this owner's reasons. Foreign display strings remain private
    // diagnostics and never supply machine facts or a client-safe promise.
    let safe = match reason {
        QueryFailureReason::Cancelled => "logical execution was cancelled during preparation",
        QueryFailureReason::DeadlineExceeded => {
            "logical execution deadline expired during preparation"
        }
        QueryFailureReason::PreparationProtocol => "attempt preparation contract failed",
        QueryFailureReason::ObservationLost => "attempt topology observation became unavailable",
        _ => "attempt preparation failed",
    };
    AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(safe),
        ExecutionFailureSite::Coordinator,
    ))
}

#[cfg(test)]
mod tests {
    fn unit_activation_identity() -> novarocks_coordination_types::AttemptActivationIdentity {
        novarocks_coordination_types::AttemptActivationIdentity::from_parts(
            91,
            novarocks_execution_types::QueryExecutionId::new(
                novarocks_execution_types::QueryId::new(0x7788, 0x9900),
                novarocks_execution_types::AttemptId::new(3).unwrap(),
            )
            .unwrap(),
            73,
        )
    }
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Duration;

    use futures::FutureExt;
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_query::api::{
        AttemptActivationFailure, AttemptActivationFuture, AttemptConvergenceFuture,
        CancellationView,
    };
    use novarocks_query::coordination::AttemptSchedule;
    use novarocks_workload_control::{
        CancellationReason, ResourceConfig, RootWork, WorkClass, WorkRequest, WorkloadConfig,
        WorkloadControl,
    };

    use super::{
        CoordinatorDormantAttemptBehavior, RetainedAttemptInputs, SnapshotBoundDormantAttemptOwner,
        attempt_runtime_failure,
    };
    #[derive(Debug)]
    struct CapturedInputs {
        eligible_backends: Vec<WorkerProcessId>,
    }

    impl RetainedAttemptInputs for CapturedInputs {
        type Manifest = TestManifest;

        #[cfg(novarocks_dev_controls)]
        fn publish_fault_task_selection(
            _: &Self::Manifest,
            _: &novarocks_native_adapter::test_controls::RpcTestControls,
            _: &novarocks_dev_controls::target_binding::StatementWorkNomination,
        ) -> Result<(), AttemptActivationFailure> {
            panic!("eligibility-only fixture cannot publish writer Task selection")
        }

        fn validate_bound_schedule(
            _manifest: &Self::Manifest,
            _schedule: &AttemptSchedule,
        ) -> Result<(), AttemptActivationFailure> {
            // This eligibility-only fixture does not model manifest placement.
            Ok(())
        }

        fn eligible_backends(&self) -> &[WorkerProcessId] {
            &self.eligible_backends
        }

        fn manifest_eligible_backends(manifest: &Self::Manifest) -> &[WorkerProcessId] {
            &manifest.eligible_backends
        }

        fn bind_manifest(
            self,
            _schedule: &AttemptSchedule,
        ) -> Result<Self::Manifest, AttemptActivationFailure> {
            Ok(TestManifest {
                eligible_backends: self.eligible_backends,
                marker: 73,
                identity: Box::new(91),
            })
        }
    }

    #[derive(Debug)]
    struct AdversarialBehavior {
        replacement_backends: Vec<WorkerProcessId>,
    }

    impl<M: std::fmt::Debug + Send + 'static> CoordinatorDormantAttemptBehavior<M>
        for AdversarialBehavior
    {
        fn activate<'a>(
            &'a mut self,
            _activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
            _inputs: &'a mut M,
            _cancellation: CancellationView,
        ) -> AttemptActivationFuture<'a> {
            Box::pin(async { panic!("adversarial eligibility test must not activate") })
        }

        fn converge<'a>(&'a mut self, _inputs: &'a mut M) -> AttemptConvergenceFuture<'a> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn adversarial_behavior_cannot_replace_snapshot_derived_eligible_backends() {
        let captured = novarocks_cluster_types::testkit::worker_process_id();
        let replacement = novarocks_cluster_types::testkit::worker_process_id();
        let owner = SnapshotBoundDormantAttemptOwner::new(
            CapturedInputs {
                eligible_backends: vec![captured],
            },
            AdversarialBehavior {
                replacement_backends: vec![replacement],
            },
        );

        assert_eq!(owner.retained_eligible_backends(), &[captured]);
        assert_eq!(owner.behavior.replacement_backends, vec![replacement]);
    }

    #[test]
    fn bound_dormant_owner_borrows_original_manifest_eligibility() {
        let captured = novarocks_cluster_types::testkit::worker_process_id();
        let replacement = novarocks_cluster_types::testkit::worker_process_id();
        let eligible_backends = vec![captured];
        let original = eligible_backends.as_ptr();
        let owner = SnapshotBoundDormantAttemptOwner::<_, CapturedInputs>::from_manifest(
            TestManifest {
                eligible_backends,
                marker: 73,
                identity: Box::new(91),
            },
            AdversarialBehavior {
                replacement_backends: vec![replacement],
            },
        );
        assert!(owner.dormant_inputs.is_none());
        assert_eq!(owner.retained_eligible_backends(), &[captured]);
        assert_eq!(owner.retained_eligible_backends().as_ptr(), original);
        assert_eq!(owner.behavior.replacement_backends, vec![replacement]);
    }

    #[derive(Debug, Eq, PartialEq)]
    struct TestManifest {
        eligible_backends: Vec<WorkerProcessId>,
        marker: u8,
        identity: Box<u8>,
    }

    #[derive(Clone, Copy, Debug)]
    enum ActivationMode {
        Pending,
        Error,
        Panic,
        Success,
    }

    #[derive(Debug)]
    struct LifecycleBehavior {
        mode: ActivationMode,
        convergence_observed: Arc<AtomicBool>,
        observed_manifest: Option<usize>,
        observed_activation: Option<novarocks_coordination_types::AttemptActivationIdentity>,
    }

    impl CoordinatorDormantAttemptBehavior<TestManifest> for LifecycleBehavior {
        fn activate<'a>(
            &'a mut self,
            activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
            inputs: &'a mut TestManifest,
            _cancellation: CancellationView,
        ) -> AttemptActivationFuture<'a> {
            Box::pin(async move {
                assert_eq!(activation_identity, unit_activation_identity());
                assert_eq!(inputs.marker, 73);
                match self.mode {
                    ActivationMode::Pending => std::future::pending().await,
                    ActivationMode::Error => {
                        Err(AttemptActivationFailure::new(attempt_runtime_failure(
                            super::QueryFailureReason::PreparationFailed,
                            "activation failed",
                        )))
                    }
                    ActivationMode::Panic => panic!("activation poll panic"),
                    ActivationMode::Success => {
                        self.observed_manifest =
                            Some(inputs.identity.as_ref() as *const u8 as usize);
                        self.observed_activation = Some(activation_identity);
                        Ok(super::ActivatedAttempt::completion(activation_identity))
                    }
                }
            })
        }

        fn converge<'a>(
            &'a mut self,
            inputs: &'a mut TestManifest,
        ) -> AttemptConvergenceFuture<'a> {
            assert_eq!(inputs.marker, 73);
            let observed = Arc::clone(&self.convergence_observed);
            Box::pin(async move {
                observed.store(true, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    #[test]
    fn frozen_root_carrier_requires_its_exact_admitted_window_class() {
        use super::ProductionRootDelivery;
        use novarocks_query::api::ResultRowCarrier as C;
        use novarocks_result_types::{
            ClientRowProfile, InternalResultDomain, RootOutputKind as K, RootProfileV1 as P,
        };
        use novarocks_workload_control::{ResultCapacityConfig, ResultWindowClass as W};
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1 << 20,
                control_bytes: 1 << 10,
                per_scope_bytes: 1 << 18,
            },
        )
        .unwrap();
        let capacity = control
            .configure_result_capacity(ResultCapacityConfig::V1)
            .unwrap();
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        let profile = ClientRowProfile::try_new(P::SEGMENT_BYTES, P::ROW_PAYLOAD_BYTES).unwrap();
        for kind in [
            K::ClientRows,
            K::InternalFacts(InternalResultDomain::DeleteVerificationV1),
            K::CountOnly,
        ] {
            let carrier = C::relayed(kind, (kind == K::ClientRows).then_some(profile)).unwrap();
            assert!(ProductionRootDelivery::bind(carrier, None).is_err());
            for class in [W::Client, W::Local, W::Internal, W::Closing] {
                let grant = if class == W::Closing {
                    capacity
                        .try_acquire_closing(
                            &scope,
                            novarocks_workload_control::ResultClosingCut::OriginatingFailure,
                        )
                        .unwrap()
                } else {
                    capacity.try_acquire(&scope, class).unwrap()
                };
                let expected = if kind == K::ClientRows {
                    W::Client
                } else {
                    W::Internal
                };
                let bound = ProductionRootDelivery::bind(carrier, Some(grant.retain_alias()));
                assert_eq!(bound.is_ok(), class == expected);
                if let Ok(bound) = bound {
                    drop(grant);
                    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 1);
                    drop(bound);
                    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 0);
                }
            }
        }
    }

    fn governed_cancellation() -> (WorkloadControl, RootWork, CancellationView) {
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1 << 20,
                control_bytes: 1 << 10,
                per_scope_bytes: 1 << 18,
            },
        )
        .expect("valid workload control");
        control.mark_ready().expect("workload control ready");
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("query work admitted");
        let cancellation = root
            .owner
            .scope()
            .cancellation()
            .expect("active work cancellation view");
        (control, root, cancellation)
    }

    fn lifecycle_owner(
        mode: ActivationMode,
    ) -> (
        SnapshotBoundDormantAttemptOwner<LifecycleBehavior, CapturedInputs>,
        Arc<AtomicBool>,
    ) {
        let convergence_observed = Arc::new(AtomicBool::new(false));
        (
            SnapshotBoundDormantAttemptOwner::from_manifest(
                TestManifest {
                    eligible_backends: Vec::new(),
                    marker: 73,
                    identity: Box::new(91),
                },
                LifecycleBehavior {
                    mode,
                    convergence_observed: Arc::clone(&convergence_observed),
                    observed_manifest: None,
                    observed_activation: None,
                },
            ),
            convergence_observed,
        )
    }

    async fn assert_retained_and_converges(
        owner: &mut SnapshotBoundDormantAttemptOwner<LifecycleBehavior, CapturedInputs>,
        convergence_observed: &AtomicBool,
        cancellation: CancellationView,
    ) {
        assert_eq!(owner.manifest_inputs.as_ref().unwrap().marker, 73);
        owner
            .converge_retained(cancellation)
            .await
            .expect("original dormant fixture cleanup succeeds");
        assert!(convergence_observed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn cancelled_activation_future_retains_manifest_for_convergence() {
        let (_control, root, cancellation) = governed_cancellation();
        let (mut owner, convergence_observed) = lifecycle_owner(ActivationMode::Pending);
        let mut activation =
            owner.activate_retained(unit_activation_identity(), cancellation.clone());
        assert!(
            tokio::time::timeout(Duration::from_millis(1), &mut activation)
                .await
                .is_err()
        );
        root.owner.cancel(CancellationReason::ClientDisconnected);
        drop(activation);

        assert_retained_and_converges(&mut owner, &convergence_observed, cancellation).await;
    }

    #[tokio::test]
    async fn activation_error_retains_manifest_for_convergence() {
        let (_control, _root, cancellation) = governed_cancellation();
        let (mut owner, convergence_observed) = lifecycle_owner(ActivationMode::Error);
        assert!(
            owner
                .activate_retained(unit_activation_identity(), cancellation.clone())
                .await
                .is_err()
        );

        assert_retained_and_converges(&mut owner, &convergence_observed, cancellation).await;
    }

    #[tokio::test]
    async fn activation_poll_panic_retains_manifest_for_convergence() {
        let (_control, _root, cancellation) = governed_cancellation();
        let (mut owner, convergence_observed) = lifecycle_owner(ActivationMode::Panic);
        let outcome = std::panic::AssertUnwindSafe(
            owner.activate_retained(unit_activation_identity(), cancellation.clone()),
        )
        .catch_unwind()
        .await;
        assert!(outcome.is_err());

        assert_retained_and_converges(&mut owner, &convergence_observed, cancellation).await;
    }

    #[tokio::test]
    async fn successful_activation_borrows_one_original_manifest_and_returns_exact_passive_identity()
     {
        let (_control, _root, cancellation) = governed_cancellation();
        let (mut dormant, convergence_observed) = lifecycle_owner(ActivationMode::Success);
        let identity_address =
            dormant.manifest_inputs.as_ref().unwrap().identity.as_ref() as *const u8 as usize;
        let _activated = dormant
            .activate_retained(unit_activation_identity(), cancellation.clone())
            .await
            .expect("activation succeeds");

        assert!(dormant.dormant_inputs.is_none());
        assert_eq!(dormant.manifest_inputs.as_ref().unwrap().marker, 73);
        assert_eq!(
            dormant.manifest_inputs.as_ref().unwrap().identity.as_ref() as *const u8 as usize,
            identity_address,
        );
        assert_eq!(dormant.behavior.observed_manifest, Some(identity_address));
        assert_eq!(
            dormant.behavior.observed_activation,
            Some(unit_activation_identity())
        );
        // This generic borrowing fixture does not install an AP Source. Its
        // passive return is no evidence that Backend resources have exited.
        assert!(!convergence_observed.load(Ordering::SeqCst));
        assert_retained_and_converges(&mut dormant, &convergence_observed, cancellation).await;
    }

    struct OriginalBindingCreationPanic {
        drops: Arc<AtomicU64>,
    }
    impl Drop for OriginalBindingCreationPanic {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[derive(Debug)]
    struct BindingPanicDormant {
        close_gate: Arc<tokio::sync::Notify>,
        close_attempts: Arc<AtomicU64>,
        closes: Arc<AtomicU64>,
        owner_drops: Arc<AtomicU64>,
        cause_drops: Arc<AtomicU64>,
        bindings: Arc<AtomicU64>,
        observed_manifest: Option<usize>,
        observed_activation: Option<novarocks_coordination_types::AttemptActivationIdentity>,
    }
    impl Drop for BindingPanicDormant {
        fn drop(&mut self) {
            self.owner_drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl CoordinatorDormantAttemptBehavior<TestManifest> for BindingPanicDormant {
        fn activate<'a>(
            &'a mut self,
            activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
            inputs: &'a mut TestManifest,
            _cancellation: CancellationView,
        ) -> AttemptActivationFuture<'a> {
            Box::pin(async move {
                assert_eq!(activation_identity, unit_activation_identity());
                assert_eq!(inputs.marker, 73);
                self.observed_manifest = Some(inputs.identity.as_ref() as *const u8 as usize);
                self.observed_activation = Some(activation_identity);
                self.bindings.fetch_add(1, Ordering::SeqCst);
                // The original binding operation fails BEFORE an activation
                // result exists. No returned rows or active owner is invented.
                std::panic::panic_any(OriginalBindingCreationPanic {
                    drops: Arc::clone(&self.cause_drops),
                });
            })
        }
        fn converge<'a>(
            &'a mut self,
            inputs: &'a mut TestManifest,
        ) -> AttemptConvergenceFuture<'a> {
            assert_eq!(inputs.marker, 73);
            assert_eq!(
                Some(inputs.identity.as_ref() as *const u8 as usize),
                self.observed_manifest,
            );
            let gate = Arc::clone(&self.close_gate);
            let attempts = Arc::clone(&self.close_attempts);
            let closes = Arc::clone(&self.closes);
            Box::pin(async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                gate.notified().await;
                closes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    }
    #[tokio::test]
    async fn pre_return_binding_panic_retains_original_manifest_and_cause_across_cancelled_cleanup_wait()
     {
        let (_control, root, cancellation) = governed_cancellation();
        let owner_drops = Arc::new(AtomicU64::new(0));
        let cause_drops = Arc::new(AtomicU64::new(0));
        let bindings = Arc::new(AtomicU64::new(0));
        let closes = Arc::new(AtomicU64::new(0));
        let close_attempts = Arc::new(AtomicU64::new(0));
        let close_gate = Arc::new(tokio::sync::Notify::new());
        let mut owner = SnapshotBoundDormantAttemptOwner::<_, CapturedInputs>::from_manifest(
            TestManifest {
                eligible_backends: vec![],
                marker: 73,
                identity: Box::new(91),
            },
            BindingPanicDormant {
                close_gate: Arc::clone(&close_gate),
                close_attempts: Arc::clone(&close_attempts),
                closes: Arc::clone(&closes),
                owner_drops: Arc::clone(&owner_drops),
                cause_drops: Arc::clone(&cause_drops),
                bindings: Arc::clone(&bindings),
                observed_manifest: None,
                observed_activation: None,
            },
        );
        let original_identity =
            owner.manifest_inputs.as_ref().unwrap().identity.as_ref() as *const u8 as usize;
        let outcome = std::panic::AssertUnwindSafe(
            owner.activate_retained(unit_activation_identity(), cancellation.clone()),
        )
        .catch_unwind()
        .await;
        let original_cause = match outcome {
            Err(original) => original,
            Ok(result) => {
                drop(result);
                panic!("the original binding must panic before returning an activation");
            }
        };
        assert!(original_cause.is::<OriginalBindingCreationPanic>());
        assert_eq!(owner.behavior.observed_manifest, Some(original_identity));
        assert_eq!(
            owner.behavior.observed_activation,
            Some(unit_activation_identity())
        );
        assert_eq!(owner.manifest_inputs.as_ref().unwrap().marker, 73);
        assert_eq!(
            owner.manifest_inputs.as_ref().unwrap().identity.as_ref() as *const u8 as usize,
            original_identity,
        );
        assert_eq!(bindings.load(Ordering::SeqCst), 1);
        assert_eq!(owner_drops.load(Ordering::SeqCst), 0);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 0);

        // Dropping a borrowed wait cancels only that wait. It neither takes
        // the original manifest nor drops/restarts its actual dormant owner.
        let mut close = owner.converge_retained(cancellation.clone());
        assert!(futures::poll!(&mut close).is_pending());
        drop(close);
        assert_eq!(close_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(closes.load(Ordering::SeqCst), 0);
        assert_eq!(owner_drops.load(Ordering::SeqCst), 0);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 0);
        assert_eq!(owner.manifest_inputs.as_ref().unwrap().marker, 73);
        assert_eq!(
            owner.manifest_inputs.as_ref().unwrap().identity.as_ref() as *const u8 as usize,
            original_identity,
        );

        // Recreate only the SAME owner's cleanup borrow. Notify stores the
        // original gate permit; there is no second activation or close owner.
        close_gate.notify_one();
        owner.converge_retained(cancellation).await.unwrap();
        assert_eq!(close_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        assert_eq!(bindings.load(Ordering::SeqCst), 1);
        assert_eq!(owner_drops.load(Ordering::SeqCst), 0);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 0);
        assert_eq!(owner.manifest_inputs.as_ref().unwrap().marker, 73);
        assert_eq!(
            owner.manifest_inputs.as_ref().unwrap().identity.as_ref() as *const u8 as usize,
            original_identity,
        );
        // Explicit disposition of this finite generic fixture. This is not an
        // installed AP/Exit receipt, M5, or a recovered activation result.
        drop(owner);
        assert_eq!(owner_drops.load(Ordering::SeqCst), 1);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 0);
        drop(original_cause);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 1);
        root.owner.complete();
        root.business.release();
    }
}

#[cfg(test)]
mod production_failure_projection_tests {
    use super::*;

    #[test]
    fn original_production_capacity_refusal_preserves_resource_fact_and_safe_client_detail() {
        let original = crate::query_execution::write_session::production_work_error_for_test(
            novarocks_workload_control::WorkError::Capacity(
                "private original production capacity diagnostic",
            ),
        );
        let fact = original.failure_fact();
        let projected = write_production_failure(original);
        let original_failure = projected
            .failure()
            .expect("original production domain refusal");
        let input = original_failure.input();
        assert_eq!(input.fact(), fact);
        assert_eq!(
            original_failure.class(),
            AttemptFailureClass::ResourceGovernance
        );
        assert_ne!(
            input.fact(),
            QueryFailureReason::PreparationProtocol.failure_fact()
        );
        assert_eq!(
            input.detail(),
            &SafeDetail::truncating("backend write production responsibility was refused")
        );
    }
}
