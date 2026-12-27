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

use novarocks_coordination::{
    activation::{AttemptActivationInputs, AttemptPlanPolicy},
    header::CreationHeaderMaterialPreparation,
};
use novarocks_query::preparation::activation::{
    self as activation_cpu, attempt_runtime_failure, projection_failure, projection_message,
};

use novarocks_query::cpu::DispatchExecutor;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

#[cfg(test)]
pub(crate) mod child_tests;
#[cfg(all(test, novarocks_dev_controls))]
pub(crate) mod original_install_fixture;

use novarocks_coordination::delivery::{RootRelayBinding, RootRelayFrontier};
#[cfg(test)]
use novarocks_coordination_types::AttemptFailureClass;
#[cfg(all(test, novarocks_dev_controls))]
use novarocks_execution_types::NodeExecutionRef;
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
use novarocks_query::api::{
    ActivatedAttempt, AttemptActivationFailure, AttemptActivationFuture, AttemptConvergenceFuture,
    AttemptPreparationError, AttemptPreparationFailure, AttemptPreparationRequest,
    QueryExecutionClient, QueryExecutionError, QueryExecutionRequest,
};
pub(crate) use novarocks_query::attempt_preparation::CoordinatorLogicalExecutionBackendPort;
use novarocks_query::attempt_preparation::{
    CoordinatorAttemptPreparationPort, CoordinatorDormantAttemptBehavior,
    CoordinatorDormantAttemptFactory, ProductionRootDelivery, attempt_failure,
};
use novarocks_query::cancellation::deadlines::{CancellationView, StatementContext};

use novarocks_query::execution_error::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_query::statement_usage::StatementUsageWriter;
use novarocks_rpc_codec::TransportBudget;

use crate::query_execution::attempt_initialization::{
    AttemptInitializing, AttemptReady, RoundCredentialLeaseSource,
};
use crate::query_execution::completion::PreparedLogicalRead;
use crate::query_execution::internal_consumer::attempt_handoff::{
    AttemptHandoffProducer, AttemptHandoffReserveView, AttemptHandoffResources,
};
use crate::query_execution::logical_execution::{
    ComputationDiagnostics, InitialComputationCredentials, LogicalExecutionLauncher,
    PreparedLogicalComputation, validate_initial_computation_start,
};
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::task_execution::activation::{Activation, release::BackendOriginals};
use crate::task_execution::profile_diagnostics::{
    ProfileDiagnosticObserver, ProfileDiagnosticSnapshot,
};
use novarocks_attempt::config::TaskUpdateRetryPolicy;
use novarocks_coordination::{WorkerProcessObservationService, WorkerTopologyService};
use novarocks_coordinator_rpc::task_result_transport::{
    RpcBoundedRootReadPort, RpcTaskResultTransport, TaskReadGrace,
};
use novarocks_query::filter::feedback::RuntimeFilterFeedbackState;
use novarocks_query::preparation::artifact::{
    ManifestBoundAttemptInputs, PreparedDistributedQuery, TaskExecutionPreparedQuery,
    TaskManifestBinding,
};
use novarocks_query::preparation::contract::ResolvedQueryOptions;
use novarocks_query::preparation::manifest_projection::PreparedManifestAttempt;

/// Explicit process capabilities used to instantiate one logical Backend read.
/// Every field is fixed by server composition; an attempt may only project a
/// manifest through these handles and cannot reacquire policy from globals.
#[derive(Clone)]
pub(crate) struct CoordinatorBackendLogicalExecutionRuntime {
    #[cfg(all(test, novarocks_dev_controls))]
    original_install_probe: Option<Arc<original_install_fixture::OriginalInstallProbe>>,
    #[cfg(novarocks_dev_controls)]
    statement_observation: Option<
        std::sync::Weak<novarocks_query::preparation_diagnostics::StatementObservationOwner>,
    >,
    clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    #[cfg(novarocks_dev_controls)]
    split_open_control: Option<Arc<crate::test_session::split_open::SplitOpenControl>>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<novarocks_dev_controls::rpc_binding::RpcBindings>>,
    #[cfg(novarocks_dev_controls)]
    observations: Option<Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>,
    topology: WorkerTopologyService,
    process_observation: WorkerProcessObservationService,
    data_runtime: CoordinatorDataRuntime,
    attempt_runtime: Weak<crate::coordination::install::Process>,
    dispatcher: DispatchExecutor,
    transport_budget: TransportBudget,
    task_update_retry_policy: TaskUpdateRetryPolicy,
    split_initial_wait_cap: Duration,
    lifecycle_diagnostics:
        Arc<novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
}

impl std::fmt::Debug for CoordinatorBackendLogicalExecutionRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CoordinatorBackendLogicalExecutionRuntime")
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
    ) -> Result<
        (
            Arc<crate::coordination::LogicalAttemptBindingCell>,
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
        let binding =
            crate::coordination::LogicalAttemptBindingCell::new(self.lifecycle_diagnostics.clone());
        let installer = binding.writer_installer(&process);
        #[cfg(novarocks_dev_controls)]
        let installer = {
            let mut installer = installer;
            installer.memory_observer = self.statement_observation.clone();
            installer.control = self.data_runtime.calls.control_rpc.clone();
            installer
        };
        let composition = novarocks_query::api::LogicalRuntimeComposition::new(
            Arc::new(installer),
            binding.clone(),
            Some(binding.clone()),
        );
        Ok((binding, composition))
    }

    pub(crate) fn transport_budget(&self) -> TransportBudget {
        self.transport_budget
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_test_controls(
        mut self,
        controls: Arc<novarocks_dev_controls::rpc_binding::RpcBindings>,
        observations: Option<Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>,
        statement_observation: Option<
            std::sync::Weak<novarocks_query::preparation_diagnostics::StatementObservationOwner>,
        >,
        split_open_control: Option<Arc<crate::test_session::split_open::SplitOpenControl>>,
        control_rpc: Option<Arc<novarocks_coordinator_rpc::control_rpc::ControlRpc>>,
    ) -> Self {
        self.data_runtime.calls.subscription_scope = control_rpc
            .as_ref()
            .and_then(|grant| grant.subscription_scope());
        self.data_runtime.calls.control_rpc = control_rpc;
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
        attempt_runtime: Arc<crate::coordination::install::Process>,
        dispatcher: DispatchExecutor,
        task_update_retry_policy: TaskUpdateRetryPolicy,
        split_initial_wait_cap: Duration,
        lifecycle_diagnostics: Arc<
            novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
        >,
        clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    ) -> Self {
        let transport_budget = data_runtime.transport_budget();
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
            dispatcher,
            transport_budget,
            task_update_retry_policy,
            split_initial_wait_cap,
            lifecycle_diagnostics,
        }
    }
}

#[derive(Clone)]
pub(crate) struct CoordinatorBackendLogicalExecutionLauncher {
    client: QueryExecutionClient,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
}

#[cfg(novarocks_dev_controls)]
use novarocks_query::preparation_diagnostics::UsageObservation;

impl CoordinatorBackendLogicalExecutionLauncher {
    #[cfg(novarocks_dev_controls)]
    fn observe_usage(
        &self,
        original: &super::logical_execution::OriginalComputationStart,
    ) -> Option<UsageObservation> {
        let decision = original.decision.as_ref()?;
        let handle = self
            .runtime
            .statement_observation
            .as_ref()?
            .upgrade()?
            .bound_statement(decision.token())?;
        let bindings = self.runtime.observations.as_ref()?;
        bindings
            .observes_task_usage(&handle.nomination()?)
            .then(|| UsageObservation::new(handle, decision))
    }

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
    ) -> Option<novarocks_query::preparation_diagnostics::StatementObservationHandle> {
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
        owner: &mut Option<StatementContext>,
        capacity: &QueryResultCapacityBinding,
        io: &Arc<crate::query::read_action::io_source::ReadMetadataIoSource>,
        original: &mut crate::query_execution::logical_execution::OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError> {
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
        if !capacity.window_alias().belongs_to(work.results()) {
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
            let (logical_binding, composition) = self.runtime.logical_composition()?;
            let identity = original
                .operation_identity
                .clone()
                .ok_or_else(|| refused("Missing Read statement identity"))?;
            let (description, template, options) = read.take().unwrap().into_parts();
            let factory = ProductionDormantAttemptFactory {
                identity,
                logical_binding,
                statement: original.statement_execution(),
                usage: original.statement_usage(),
                #[cfg(novarocks_dev_controls)]
                usage_observation: self.observe_usage(original),
                metadata_io: OriginalAttemptMetadataSource::Read(Arc::downgrade(io)),
                runtime: self.runtime.clone(),
                options,
                diagnostics: ComputationDiagnostics::None,
                initial_credentials: None,
                handoffs: None,
                pending_projection: None,
                pending_handoff: None,
                #[cfg(novarocks_dev_controls)]
                attempt_observation: observation.clone(),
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
                    .with_memory_control(original.memory_control.clone())
                    .with_statement_decision(original.decision.clone())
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
        owner: &mut Option<StatementContext>,
        capacity: &QueryResultCapacityBinding,
        io: &Arc<crate::query_execution::maintenance::io_admission::MetadataIoAdmission>,
        original: &mut crate::query_execution::logical_execution::OriginalComputationStart,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<(), QueryExecutionError> {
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
        if !capacity.window_alias().belongs_to(work.results()) {
            return Err(refused(
                "logical execution result window belongs to a foreign scope",
            ));
        }
        let metadata = io.root_capacity().map_err(|error| {
            QueryExecutionError::from_execution(ExecutionFailureInput::new(
                error.failure_fact(),
                SafeDetail::truncating_display(format_args!(
                    "computation metadata source refused: {error}"
                )),
                ExecutionFailureSite::Coordinator,
            ))
        })?;
        if !metadata
            .window_alias()
            .belongs_to(capacity.scope().results())
        {
            return Err(refused("computation metadata belongs to another statement"));
        }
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
            let (logical_binding, composition) = self.runtime.logical_composition()?;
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
                usage: original.statement_usage(),
                #[cfg(novarocks_dev_controls)]
                usage_observation: self.observe_usage(original),
                metadata_io: OriginalAttemptMetadataSource::Computation(Arc::downgrade(io)),
                runtime: self.runtime.clone(),
                options,
                diagnostics,
                initial_credentials: initial_credentials.map(|c| Arc::downgrade(&c)),
                handoffs: Some(handoffs.reserve_view()),
                pending_projection: None,
                pending_handoff: None,
                #[cfg(novarocks_dev_controls)]
                attempt_observation: observation.clone(),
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
                .with_memory_control(original.memory_control.clone())
                .with_statement_decision(original.decision.clone())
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
    statement:
        Option<novarocks_query::preparation::manifest_projection::StatementExecutionProjection>,
    usage: Option<StatementUsageWriter>,
    #[cfg(novarocks_dev_controls)]
    usage_observation: Option<UsageObservation>,
    statement_deadline: Option<Instant>,
    logical_binding: Arc<crate::coordination::LogicalAttemptBindingCell>,
    metadata_io: OriginalAttemptMetadataSource,
    work_scope: novarocks_query::cancellation::deadlines::StatementContext,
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
    attempt_observation:
        Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

impl std::fmt::Debug for ProductionManifestAttemptProjection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProductionManifestAttemptProjection")
            .field("runtime", &self.runtime)
            .finish_non_exhaustive()
    }
}

pub(crate) type CoordinatorRootRowsRuntime = RootRelayBinding;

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
    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a Arc<TaskManifestBinding>,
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
    host: DormantManifest,
    rows: Option<CoordinatorRootRowsRuntime>,
    _prepared:
        Option<TaskExecutionPreparedQuery<novarocks_proto::novarocks::RuntimeFilterContribution>>,
    _credential_storage:
        Option<Arc<novarocks_query::preparation::credentials::AttemptCredentialStorage>>,
    handoff: Option<AttemptHandoffProducer>,
    profile_observer: Option<ProfileDiagnosticObserver>,
}

struct DormantManifest {
    statement:
        Option<novarocks_query::preparation::manifest_projection::StatementExecutionProjection>,
    statement_deadline: Option<Instant>,
    activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
    logical_binding: Arc<crate::coordination::LogicalAttemptBindingCell>,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
    prepared: Option<PreparedManifestAttempt>,
    ready: Option<AttemptReady>,
    cancellation: CancellationView,
    creation_header_preparation: CreationHeaderMaterialPreparation,
    result_transport: Arc<RpcTaskResultTransport>,
    profile: Option<tokio::sync::watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>>,
    dynamic: Option<Arc<RuntimeFilterFeedbackState>>,
    #[cfg(novarocks_dev_controls)]
    filter_observer: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

impl DormantManifest {
    fn root(&self) -> novarocks_execution_types::TaskIdentity {
        self.prepared
            .as_ref()
            .expect("original dormant host")
            .graph()
            .root_identity()
    }

    fn take_protocol_facts(
        &mut self,
    ) -> Option<novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver> {
        self.prepared.as_mut()?.publications.protocol_facts.take()
    }

    async fn converge_unstarted(
        &mut self,
    ) -> Result<(), novarocks_query::api::StatementBackendHealthFailure> {
        match self.ready.as_mut() {
            Some(original) => original.close_unstarted().await,
            // Once transferred, only the joined release job can prove exit.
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
    async fn prepare_activation(
        &mut self,
        inputs: &mut ManifestBoundAttemptInputs,
    ) -> Result<(), AttemptActivationFailure> {
        let host = &mut self.host;
        let activation = host.activation_identity;
        if inputs.execution_id() != activation.execution() {
            return Err(projection_message(
                "original Backend installation has a foreign manifest",
            ));
        }
        // Test-only metadata/pause of this SAME stable original projection.
        // All materials are still retained by the original preparation owner.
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
        let binding = host
            .logical_binding
            .writer_binding()
            .filter(|bound| bound.activation == activation)
            .ok_or_else(|| projection_message("original writer has no matching activation"))?;
        let slot = &binding.slot;
        let request = slot.request;
        let initial_now = host.runtime.clock.now();
        activation_cpu::check_stop(&host.cancellation)?;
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
        if observed && let Some(observation) = &host.statement {
            assert!(slot.details.set(observation.writer.clone()).is_ok());
        }
        let prepared = host.prepared.take().unwrap();
        #[cfg(novarocks_dev_controls)]
        let root_observer = host
            .runtime
            .lifecycle_diagnostics
            .root_observer_for_execution(activation.execution());
        #[cfg(novarocks_dev_controls)]
        let observe_dev_root = root_observer.is_some();
        #[cfg(not(novarocks_dev_controls))]
        let observe_dev_root = false;
        use novarocks_coordination_types::{AttemptCompletionPolicy, AttemptLifecyclePolicy};
        let result = Activation {
            inputs: AttemptActivationInputs {
                identity: activation,
                ids: attempt_id_seed(),
                initial_now,
                lifecycle: AttemptLifecyclePolicy {
                    completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                    retain_diagnostics: host.profile.is_some(),
                    observe_task_summaries: observed,
                },
                observe_dev_root,
                observe_lifecycle_diagnostics: observe_dev_root,
            },
            prepared,
            split_plan: host
                .ready
                .as_mut()
                .expect("opened sources")
                .split_plan_mut(),
            header: &mut host.creation_header_preparation,
            policy: AttemptPlanPolicy {
                retry: host.runtime.task_update_retry_policy,
                wait_caps: request.wait_caps,
                max_error_duration: request.max_error_duration,
                statement_deadline: request.statement_deadline,
            },
            process: host.runtime.process_observation.clone(),
            data: &host.runtime.data_runtime,
            clock: host.runtime.clock.clone(),
            transport: host.result_transport.clone(),
            rpc: host.result_transport.clone(),
            feedback: host.dynamic.take(),
            profile: host.profile.take(),
            observation: host.logical_binding.bind_writer_observation(activation),
            #[cfg(novarocks_dev_controls)]
            root_observer,
            #[cfg(novarocks_dev_controls)]
            filter_observer: host.filter_observer.take(),
        }
        .prepare(slot);
        if let Err(error) = result {
            if observed && let Some(observation) = &host.statement {
                novarocks_coordination::runtime::statement::close_unstarted(
                    activation.execution(),
                    &observation.writer,
                );
            }
            return Err(error);
        }
        let mut release = slot
            .release
            .try_lock()
            .expect("activation retains exclusive release inputs");
        release.originals = BackendOriginals {
            #[cfg(test)]
            disposal_gate: None,
            inputs: Some(inputs.take_for_source()),
            prepared: self._prepared.take(),
            credentials: self._credential_storage.take(),
            ready: host.ready.take(),
            handoff: self.handoff.take(),
            profile: self.profile_observer.take(),
        };
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(row) = fixture_row {
            row.bind_actual_exit(slot.exit.clone());
            if let Some(header) = row.original_establish_handoff() {
                assert!(slot.header.set(header).is_ok());
            }
            release.originals.disposal_gate = row.original_disposal_gate();
        }
        Ok(())
    }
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
    statement:
        Option<novarocks_query::preparation::manifest_projection::StatementExecutionProjection>,
    usage: Option<StatementUsageWriter>,
    #[cfg(novarocks_dev_controls)]
    usage_observation: Option<UsageObservation>,
    logical_binding: Arc<crate::coordination::LogicalAttemptBindingCell>,
    metadata_io: OriginalAttemptMetadataSource,
    runtime: CoordinatorBackendLogicalExecutionRuntime,
    options: Arc<ResolvedQueryOptions>,
    diagnostics: ComputationDiagnostics,
    initial_credentials: Option<Weak<InitialComputationCredentials>>,
    handoffs: Option<AttemptHandoffReserveView>,
    pending_projection: Option<ProductionManifestAttemptProjection>,
    pending_handoff: Option<AttemptHandoffProducer>,
    #[cfg(novarocks_dev_controls)]
    attempt_observation:
        Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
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
        self.pending_projection = Some(ProductionManifestAttemptProjection {
            identity: self.identity.clone(),
            statement: self.statement.clone(),
            usage: self.usage.clone(),
            #[cfg(novarocks_dev_controls)]
            usage_observation: self.usage_observation.clone(),
            statement_deadline: request
                .cancellation()
                .deadline()
                .map(|deadline| deadline.into_std()),
            logical_binding: self.logical_binding.clone(),
            metadata_io: self.metadata_io.clone(),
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
            attempt_observation: self.attempt_observation.clone(),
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
    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a Arc<TaskManifestBinding>,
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
    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a Arc<TaskManifestBinding>,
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
            if let Some(projected) = self.pending_projected.as_mut() {
                projected.host.converge_unstarted().await?;
                drop(self.pending_projected.take());
            }
            if let Some(ready) = self.pending_ready.as_mut() {
                ready.close_unstarted().await?;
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
            Ok(())
        })
    }
}

impl ProductionManifestAttemptProjection {
    async fn project_attempt(
        &mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &Arc<TaskManifestBinding>,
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
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(probe) = &self.runtime.original_install_probe {
            let candidate = probe.capture_candidate(manifest);
            std::future::poll_fn(|cx| candidate.poll_released(cx)).await;
        }
        self.work_scope.check().map_err(|error| {
            AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
                ExecutionFailureInput::new(
                    error.failure_fact(),
                    SafeDetail::truncating_display(format_args!(
                        "Attempt preparation stopped: {error}"
                    )),
                    ExecutionFailureSite::Coordinator,
                ),
            ))
        })?;
        let execution = manifest.execution();
        let schedule = prepared
            .schedule_from_manifest(manifest)
            .map_err(projection_failure)?;
        let feedback = Arc::new(RuntimeFilterFeedbackState::empty(execution));
        let timeout_ms = self.options.runtime_options().query_max_run_time_ms;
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
            // Register every writer before initializer effects and Create RPCs.
            session
                .register_manifest_productions(
                    manifest,
                    &self.work_scope,
                    prepared
                        .rewritten_target_fact()
                        .map_err(projection_message)?,
                )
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
        let connector_context =
            novarocks_query::preparation::request::query_connector_request_context(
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
            prepared,
            schedule,
            Arc::clone(&feedback),
            self.runtime.split_initial_wait_cap,
            connector_context,
            cancellation.clone(),
            self.runtime.data_runtime.handle().clone(),
            self.runtime.data_runtime.connector_blocking_io().clone(),
            metadata_preparation,
            &mut self.pending_credential_source,
            &mut self.pending_initializer,
        )
        .map_err(projection_failure)?;
        let initializing = self.pending_initializer.as_mut().unwrap();
        #[cfg(novarocks_dev_controls)]
        if let Some(control) = &self.runtime.data_runtime.calls.control_rpc
            && let Some(nomination) = self
                .attempt_observation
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
                    .attempt_observation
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
        initializing
            .initialize()
            .await
            .map_err(projection_failure)?;
        initializing.take_ready_in(&mut self.pending_ready);
        activation_cpu::check_stop(&cancellation)?;
        let (ready_execution, artifacts, schedule, ready_feedback, descriptors) = self
            .pending_ready
            .as_mut()
            .unwrap()
            .take_preparation_parts();
        if ready_execution != execution || !Arc::ptr_eq(&feedback, &ready_feedback) {
            return Err(projection_message(
                "attempt initialization returned facts for another Attempt",
            ));
        }

        let scheduled = artifacts
            .bind_schedule(schedule)
            .map_err(projection_failure)?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(AttemptActivationFailure::new(attempt_runtime_failure(
                QueryFailureReason::DeadlineExceeded,
                "query deadline elapsed before Runtime filter deployment",
            )));
        }
        let request = self
            .logical_binding
            .writer_binding()
            .filter(|bound| bound.activation == activation_identity)
            .ok_or_else(|| projection_message("original writer has no matching activation"))?
            .slot
            .request;
        let work = activation_cpu::ActivationWork {
            encoding: novarocks_coordinator_rpc::creation_header::RpcActivationEncoding,
            scheduled,
            catalog_mode: manifest.catalog_management_mode().ok_or_else(|| {
                projection_message("backend placement has no catalog management mode")
            })?,
            manifest: Arc::clone(manifest),
            options: self.options.clone(),
            identity: self.identity.clone(),
            descriptors,
            writer: write_session
                .as_ref()
                .map(|session| session.catalog_properties().clone()),
            limits: novarocks_coordinator_rpc::pricing::transport_limits(
                self.runtime.transport_budget(),
            ),
            creation: &crate::task_execution::creation::CREATION,
            price_header: novarocks_coordinator_rpc::pricing::price_header,
            wait_caps: request.wait_caps,
            query_deadline,
            statement_detail_nodes,
            #[cfg(novarocks_dev_controls)]
            probe: None,
        };
        let (
            activation_cpu::ComputedActivation {
                task_prepared,
                mut inputs,
                prices,
                creation_header_preparation,
            },
            has_feedback,
        ) = work
            .dispatch(&self.runtime.dispatcher, &cancellation, &feedback)
            .await?;
        let dynamic = has_feedback.then_some(feedback);
        // Preserve the original capability beyond projection. Its planning
        // route and material remain attached to this exact attempt until the
        // domain result transfers them to its publication owner.
        let storage = self.pending_ready.as_mut().unwrap().take_terminal_storage();
        if let Some(credentials) = &self.credential_anchor {
            credentials
                .verify_storage(&storage)
                .map_err(projection_failure)?;
        }
        // Even an empty table carries the original collector's transfer fact.
        let credential_storage = Some(storage);
        // The statistics consumer checks the entire original Task set after
        // decoding EOF. A final counter can arrive before its terminal status.
        inputs.require_all_task_terminals = matches!(
            self.delivery,
            ProductionRootDelivery::Relayed {
                kind: novarocks_result_types::RootOutputKind::InternalFacts(
                    novarocks_result_types::InternalResultDomain::StatisticsArtifactV1
                ),
                ..
            }
        );
        if self.statement.is_some() {
            inputs.statement_analyzed = matches!(self.diagnostics, ComputationDiagnostics::Profile);
        }
        let root = inputs.graph.root_identity();
        let result_runtime = self.runtime.data_runtime.clone();
        #[cfg(novarocks_dev_controls)]
        let result_runtime = result_runtime.for_observation(execution);
        let result_transport = Arc::new(
            RpcTaskResultTransport::new(
                inputs.backends.clone(),
                result_runtime.calls,
                TaskReadGrace::DEFAULT,
            )
            .map_err(projection_message)?,
        );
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
                    error_window: request.max_error_duration,
                }
            }
        };
        let (profile, profile_observer) =
            matches!(self.diagnostics, ComputationDiagnostics::Profile)
                .then(ProfileDiagnosticObserver::channel)
                .unzip();
        let mut prepared = inputs
            .prepare_publications(prices)
            .map_err(|error| projection_message(error.to_string()))?;
        if let Some(usage) = self.usage.take() {
            prepared.bind_statement_usage(usage);
            #[cfg(novarocks_dev_controls)]
            prepared.bind_usage_observation(self.usage_observation.take());
        }
        self.pending_projected = Some(ProjectedManifestAttempt {
            #[cfg(all(test, novarocks_dev_controls))]
            original_root_port,
            host: DormantManifest {
                statement: self.statement.clone(),
                statement_deadline: self.statement_deadline,
                activation_identity,
                logical_binding: self.logical_binding.clone(),
                runtime: self.runtime.clone(),
                prepared: Some(prepared),
                ready: Some(self.pending_ready.take().expect("original opened Sources")),
                cancellation,
                creation_header_preparation,
                result_transport,
                profile,
                dynamic,
                #[cfg(novarocks_dev_controls)]
                filter_observer: self.attempt_observation.clone(),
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
            self.pending_projected
                .as_mut()
                .unwrap()
                .prepare_activation(inputs)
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

#[cfg(test)]
mod production_failure_projection_tests {
    use super::*;

    #[test]
    fn original_production_capacity_refusal_preserves_resource_fact_and_safe_client_detail() {
        let original = crate::query_execution::write_session::production_work_error_for_test(
            novarocks_query::statement_error::StatementError::Capacity(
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

#[cfg(all(test, novarocks_dev_controls))]
mod tests {
    use novarocks_query::{
        cancellation::deadlines::{CancellationView, StatementService},
        test_support::AdmittedQuery,
    };
    use novarocks_query_admission::{AdmissionConfig, CancellationReason};
    pub(super) mod activation;
    fn governed_cancellation() -> (StatementService, AdmittedQuery, CancellationView) {
        let control = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake)
            .expect("valid query admission");
        control.admission.open();
        let root = control.test_query();
        let cancellation = root.statement.clone().cancellation();
        (control, root, cancellation)
    }
}
