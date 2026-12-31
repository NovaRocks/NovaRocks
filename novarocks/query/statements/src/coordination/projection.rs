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

//! Project one placement against its original statement. Keep every acquired
//! resource here until activation transfers it or convergence consumes it.
use crate::preparation::activation::{
    self as activation_cpu, attempt_runtime_failure, projection_failure, projection_message,
};
use novarocks_coordination::{
    activation::{AttemptActivationInputs, AttemptPlanPolicy},
    header::CreationHeaderMaterialPreparation,
};

use crate::cpu::DispatchExecutor;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use novarocks_coordination::delivery::{RootRelayBinding, RootRelayFrontier};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};

use crate::api::{
    ActivatedAttempt, AttemptActivationFailure, AttemptActivationFuture, AttemptConvergenceFuture,
    AttemptPreparationError, AttemptPreparationFailure, AttemptPreparationRequest,
    QueryExecutionError,
};

use crate::attempt_preparation::{
    CoordinatorAttemptPreparationPort, CoordinatorDormantAttemptBehavior,
    CoordinatorDormantAttemptFactory, ProductionRootDelivery, attempt_failure,
};
use crate::cancellation::deadlines::CancellationView;

use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason};
use crate::statement_usage::StatementUsageWriter;

use crate::attempt_initialization::{
    AttemptInitializing, AttemptReady, RoundCredentialLeaseSource,
};

use super::{
    activation::{Activation, AttemptTransport},
    release::BackendOriginals,
};
use crate::attempt_handoff::resources::{
    AttemptHandoffProducer, AttemptHandoffReserveView, AttemptHandoffResources,
};
use crate::filter::feedback::RuntimeFilterFeedbackState;
use crate::logical_execution::{ComputationDiagnostics, InitialComputationCredentials};
use crate::preparation::artifact::{
    ManifestBoundAttemptInputs, PreparedDistributedQuery, TaskExecutionPreparedQuery,
    TaskManifestBinding,
};
use crate::preparation::contract::ResolvedQueryOptions;
use crate::preparation::manifest_projection::PreparedManifestAttempt;
use novarocks_attempt::config::TaskUpdateRetryPolicy;
use novarocks_coordination::diagnostics::profile::{
    ProfileDiagnosticObserver, ProfileDiagnosticSnapshot,
};
use novarocks_coordination::{WorkerProcessObservationService, WorkerTopologyService};

use super::binding::LogicalAttemptBindingCell;
#[cfg(novarocks_dev_controls)]
use crate::preparation_diagnostics::{StatementObservationHandle, UsageObservation};
use crate::statement_launcher::{AttemptLaunch, OriginalAttemptMetadataSource};
use novarocks_coordination::{
    delivery::BoundedRootReadPort, diagnostics::TaskResultTransport, filters::FilterReadPort,
    header::ActivationEncoding, runtime::ports::Bindings,
};
use novarocks_execution_types::{QueryExecutionId, WorkerProcessDescriptor};
type Contribution<D> = <<D as ProjectionTransport>::Encoding as ActivationEncoding>::Contribution;
type Binding<D> = Arc<LogicalAttemptBindingCell<<D as ProjectionTransport>::Host>>;

/// RPC resources and wire pricing selected once by the coordinator.
pub trait ProjectionTransport: AttemptTransport + Send + Sync + 'static {
    type Encoding: ActivationEncoding;
    type ResultReader: TaskResultTransport + FilterReadPort + 'static;
    type Root: BoundedRootReadPort;
    type Host: Bindings<
            Backend = Self::Backend,
            Sources = crate::blocking_io::ConnectorBlockingIoSupervisor,
            Originals = BackendOriginals<Contribution<Self>>,
            Feedback = crate::filter::reader::Feedback<Self::ResultReader>,
            Statement = crate::query_control::StatementExecutionWriter,
            Publication = super::publish::Publications,
            Lifecycle = crate::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
        >;
    fn handle(&self) -> tokio::runtime::Handle;
    fn encoding(&self) -> Self::Encoding;
    fn limits(&self) -> novarocks_attempt::config::FrozenTransportLimits;
    fn creation(&self) -> &'static novarocks_coordination::creation::CreationServices;
    fn price_header(&self) -> novarocks_coordination::header::HeaderPricing;
    fn result_reader(
        &self,
        execution: QueryExecutionId,
        workers: Arc<[WorkerProcessDescriptor]>,
    ) -> Result<Self::ResultReader, AttemptActivationFailure>;
    fn root(
        &self,
        reader: Arc<Self::ResultReader>,
        #[cfg(novarocks_dev_controls)] observation: Option<StatementObservationHandle>,
    ) -> Self::Root;
    #[cfg(novarocks_dev_controls)]
    fn bind_controls(
        &self,
        execution: QueryExecutionId,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    );
}
pub struct Projection<D: ProjectionTransport> {
    clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    process_observation: WorkerProcessObservationService,
    data_runtime: D,
    dispatcher: DispatchExecutor,
    task_update_retry_policy: TaskUpdateRetryPolicy,
    split_initial_wait_cap: Option<Duration>,
    split_affinity: novarocks_coordination::split::SplitAffinityPolicy,
    lifecycle_diagnostics: Arc<crate::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
    #[cfg(novarocks_dev_controls)]
    split_open_control: Option<Arc<crate::split_open::SplitOpenControl>>,
    #[cfg(all(feature = "test-support", novarocks_dev_controls))]
    original_probe: Option<Arc<dyn testing::InstallProbe<D::Root>>>,
}

#[cfg(all(feature = "test-support", novarocks_dev_controls))]
pub mod testing {
    use super::super::release::testing::HoldGate;
    use super::*;
    use novarocks_coordination::{
        graph::TaskGraph, runtime::release::ResourceExit, send::job::HeaderPause,
    };
    pub trait InstallProbe<R>: Send + Sync {
        fn candidate<'a>(
            &'a self,
            manifest: &'a Arc<TaskManifestBinding>,
        ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
        fn capture<'a>(
            &'a self,
            activation: novarocks_coordination_types::AttemptActivationIdentity,
            graph: &'a TaskGraph,
            credentials: Weak<crate::preparation::credentials::AttemptCredentialStorage>,
            root: Weak<R>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Arc<dyn Row>> + Send + 'a>>;
    }
    pub trait Row: Send + Sync {
        fn install(&self, exit: ResourceExit)
        -> (Option<Arc<HeaderPause>>, Option<Weak<HoldGate>>);
    }
    impl<D: ProjectionTransport> Projection<D> {
        pub fn observe(&mut self, original: Arc<dyn InstallProbe<D::Root>>) {
            self.original_probe = Some(original);
        }
    }
}

impl<D: ProjectionTransport> Projection<D> {
    pub fn new(
        clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
        process_observation: WorkerProcessObservationService,
        data_runtime: D,
        dispatcher: DispatchExecutor,
        task_update_retry_policy: TaskUpdateRetryPolicy,
        split_initial_wait_cap: Option<Duration>,
        split_affinity: novarocks_coordination::split::SplitAffinityPolicy,
        lifecycle_diagnostics: Arc<crate::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
        #[cfg(novarocks_dev_controls)] split_open_control: Option<
            Arc<crate::split_open::SplitOpenControl>,
        >,
    ) -> Self {
        Self {
            clock,
            process_observation,
            data_runtime,
            dispatcher,
            task_update_retry_policy,
            split_initial_wait_cap,
            split_affinity,
            lifecycle_diagnostics,
            #[cfg(novarocks_dev_controls)]
            split_open_control,
            #[cfg(all(feature = "test-support", novarocks_dev_controls))]
            original_probe: None,
        }
    }
    pub fn prepare(
        self,
        launch: AttemptLaunch<Binding<D>>,
        topology: WorkerTopologyService,
        #[cfg(novarocks_dev_controls)] test_controls: Option<
            Arc<novarocks_dev_controls::rpc_binding::RpcBindings>,
        >,
        #[cfg(novarocks_dev_controls)] observations: Option<
            Arc<novarocks_dev_controls::observation_binding::ObservationBindings>,
        >,
    ) -> impl crate::api::AttemptPreparationPort {
        let factory = DormantAttemptFactory {
            connector_session: launch.connector_session,
            query_credentials: launch.query_credentials,
            identity: launch.identity,
            logical_binding: launch.logical_binding,
            statement: launch.statement,
            usage: launch.usage,
            #[cfg(novarocks_dev_controls)]
            usage_observation: launch.usage_observation,
            metadata_io: launch.metadata_io,
            runtime: Arc::new(self),
            options: launch.options,
            diagnostics: launch.diagnostics,
            initial_credentials: launch.initial_credentials,
            handoffs: launch.handoffs,
            pending_projection: None,
            pending_handoff: None,
            #[cfg(novarocks_dev_controls)]
            attempt_observation: launch.observation.clone(),
        };
        CoordinatorAttemptPreparationPort::new(
            launch.template,
            topology,
            factory,
            #[cfg(novarocks_dev_controls)]
            launch.observation,
            #[cfg(novarocks_dev_controls)]
            test_controls,
            #[cfg(novarocks_dev_controls)]
            observations,
        )
    }
}
struct ManifestProjection<D: ProjectionTransport> {
    connector_session: Option<Arc<crate::sql::session::registry::SessionPropertyInputs>>,
    query_credentials: crate::session::StatementCredentials,
    identity: novarocks_connector_types::OperationIdentity,
    statement: Option<crate::preparation::manifest_projection::StatementExecutionProjection>,
    usage: Option<StatementUsageWriter>,
    #[cfg(novarocks_dev_controls)]
    usage_observation: Option<UsageObservation>,
    statement_deadline: Option<Instant>,
    logical_binding: Binding<D>,
    metadata_io: OriginalAttemptMetadataSource,
    work_scope: crate::cancellation::deadlines::StatementContext,
    runtime: Arc<Projection<D>>,
    options: Arc<ResolvedQueryOptions>,
    delivery: ProductionRootDelivery,
    diagnostics: ComputationDiagnostics,
    initial_credentials: Option<Weak<InitialComputationCredentials>>,
    pending_credential_source: Option<RoundCredentialLeaseSource>,
    pending_initializer: Option<AttemptInitializing>,
    pending_ready: Option<AttemptReady>,
    // A complete round is stable before source-plan installation may publish
    // callbacks. Its existing round convergence remains the actual exit author.
    pending_projected: Option<ProjectedManifestAttempt<D>>,
    credential_anchor: Option<Arc<InitialComputationCredentials>>,
    #[cfg(novarocks_dev_controls)]
    attempt_observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl<D: ProjectionTransport> std::fmt::Debug for ManifestProjection<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManifestProjection")
            .field(
                "split_initial_wait_cap",
                &self.runtime.split_initial_wait_cap,
            )
            .finish_non_exhaustive()
    }
}

/// One exact Task round and its move-only root result owners.
struct ProjectedManifestAttempt<D: ProjectionTransport> {
    #[cfg(all(feature = "test-support", novarocks_dev_controls))]
    original_root_port: Weak<D::Root>,
    host: DormantManifest<D>,
    rows: Option<RootRelayBinding>,
    _prepared: Option<TaskExecutionPreparedQuery<Contribution<D>>>,
    _credential_storage: Option<Arc<crate::preparation::credentials::AttemptCredentialStorage>>,
    handoff: Option<AttemptHandoffProducer>,
    profile_observer: Option<ProfileDiagnosticObserver>,
}

struct DormantManifest<D: ProjectionTransport> {
    statement: Option<crate::preparation::manifest_projection::StatementExecutionProjection>,
    statement_deadline: Option<Instant>,
    activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
    logical_binding: Binding<D>,
    runtime: Arc<Projection<D>>,
    prepared: Option<PreparedManifestAttempt>,
    ready: Option<AttemptReady>,
    cancellation: CancellationView,
    creation_header_preparation: CreationHeaderMaterialPreparation,
    result_transport: Arc<D::ResultReader>,
    profile: Option<tokio::sync::watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>>,
    dynamic: Option<Arc<RuntimeFilterFeedbackState>>,
    #[cfg(novarocks_dev_controls)]
    filter_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl<D: ProjectionTransport> DormantManifest<D> {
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
    ) -> Result<(), crate::api::StatementBackendHealthFailure> {
        match self.ready.as_mut() {
            Some(original) => original.close_unstarted().await,
            // Once transferred, only the joined release job can prove exit.
            None => {
                crate::api::BackendInstalledAttemptPort::resources_exited(
                    self.logical_binding.as_ref(),
                    self.activation_identity,
                )
                .await
            }
        }
    }
}

impl<D: ProjectionTransport> ProjectedManifestAttempt<D> {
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
        #[cfg(all(feature = "test-support", novarocks_dev_controls))]
        let fixture_row = if let Some(probe) = &host.runtime.original_probe {
            let row = probe
                .capture(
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
                )
                .await;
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
            split_affinity: host.runtime.split_affinity,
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
            #[cfg(feature = "test-support")]
            disposal_gate: None,
            inputs: Some(inputs.take_for_source()),
            prepared: self._prepared.take(),
            credentials: self._credential_storage.take(),
            ready: host.ready.take(),
            handoff: self.handoff.take(),
            profile: self.profile_observer.take(),
        };
        #[cfg(all(feature = "test-support", novarocks_dev_controls))]
        if let Some(row) = fixture_row {
            let (header, gate) = row.install(slot.exit.clone());
            if let Some(header) = header {
                assert!(slot.header.set(header).is_ok());
            }
            release.originals.disposal_gate = gate;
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

struct DormantAttemptFactory<D: ProjectionTransport> {
    connector_session: Option<Arc<crate::sql::session::registry::SessionPropertyInputs>>,
    query_credentials: crate::session::StatementCredentials,
    identity: novarocks_connector_types::OperationIdentity,
    statement: Option<crate::preparation::manifest_projection::StatementExecutionProjection>,
    usage: Option<StatementUsageWriter>,
    #[cfg(novarocks_dev_controls)]
    usage_observation: Option<UsageObservation>,
    logical_binding: Binding<D>,
    metadata_io: OriginalAttemptMetadataSource,
    runtime: Arc<Projection<D>>,
    options: Arc<ResolvedQueryOptions>,
    diagnostics: ComputationDiagnostics,
    initial_credentials: Option<Weak<InitialComputationCredentials>>,
    handoffs: Option<AttemptHandoffReserveView>,
    pending_projection: Option<ManifestProjection<D>>,
    pending_handoff: Option<AttemptHandoffProducer>,
    #[cfg(novarocks_dev_controls)]
    attempt_observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl<D: ProjectionTransport> std::fmt::Debug for DormantAttemptFactory<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DormantAttemptFactory")
            .finish_non_exhaustive()
    }
}

impl<D: ProjectionTransport> CoordinatorDormantAttemptFactory for DormantAttemptFactory<D> {
    type Behavior = DormantAttempt<D>;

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
        self.pending_projection = Some(ManifestProjection {
            connector_session: self.connector_session.clone(),
            query_credentials: self.query_credentials.clone(),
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
        Ok(DormantAttempt::new(RegisteredProjection {
            base: self.pending_projection.take().unwrap(),
            handoff: self.pending_handoff.take(),
            pending_projected: None,
        }))
    }
}

/// Reserve the original resource cell before projection.
struct RegisteredProjection<D: ProjectionTransport> {
    base: ManifestProjection<D>,
    handoff: Option<AttemptHandoffProducer>,
    // This complete original result survives a handoff notification unwind.
    pending_projected: Option<ProjectedManifestAttempt<D>>,
}
impl<D: ProjectionTransport> std::fmt::Debug for RegisteredProjection<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredProjection")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}
impl<D: ProjectionTransport> RegisteredProjection<D> {
    fn project<'a>(
        &'a mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &'a Arc<TaskManifestBinding>,
        cancellation: CancellationView,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<ProjectedManifestAttempt<D>, AttemptActivationFailure>,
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
                Box::pin(self.base.project_attempt(
                    activation_identity,
                    prepared,
                    manifest,
                    cancellation,
                ))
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

impl<D: ProjectionTransport> ManifestProjection<D> {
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

impl<D: ProjectionTransport> ManifestProjection<D> {
    async fn project_attempt(
        &mut self,
        activation_identity: novarocks_coordination_types::AttemptActivationIdentity,
        prepared: PreparedDistributedQuery,
        manifest: &Arc<TaskManifestBinding>,
        cancellation: CancellationView,
    ) -> Result<ProjectedManifestAttempt<D>, AttemptActivationFailure> {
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
        #[cfg(all(feature = "test-support", novarocks_dev_controls))]
        if let Some(probe) = &self.runtime.original_probe {
            probe.candidate(manifest).await;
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
        let connector_context = crate::preparation::request::query_connector_request_context(
            deadline,
            crate::cancellation::QueryCancellationView::governed(cancellation.clone(), timeout_ms),
            self.identity.clone(),
        )
        .map_err(projection_message)?
        .with_query_credentials(self.query_credentials.logins.clone())
        .with_catalog_credentials(self.query_credentials.catalog.clone());
        let connector_context = match &self.connector_session {
            Some(inputs) => crate::preparation::request::with_connector_session(
                connector_context,
                Arc::clone(inputs),
                None,
            ),
            None => connector_context,
        };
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
            self.runtime.data_runtime.handle(),
            self.runtime.data_runtime.source_jobs(),
            metadata_preparation,
            &mut self.pending_credential_source,
            &mut self.pending_initializer,
        )
        .map_err(projection_failure)?;
        let initializing = self.pending_initializer.as_mut().unwrap();
        #[cfg(novarocks_dev_controls)]
        if let Some(nomination) = self
            .attempt_observation
            .as_ref()
            .and_then(|owner| owner.nomination_for_exact_execution(execution))
        {
            self.runtime
                .data_runtime
                .bind_controls(execution, &nomination);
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
            encoding: self.runtime.data_runtime.encoding(),
            scheduled,
            catalog_mode: manifest.catalog_management_mode().ok_or_else(|| {
                projection_message("backend placement has no catalog management mode")
            })?,
            manifest: Arc::clone(manifest),
            options: self.options.clone(),
            query_credentials: self.query_credentials.logins.clone(),
            identity: self.identity.clone(),
            descriptors,
            writer: write_session
                .as_ref()
                .map(|session| session.catalog_properties().clone()),
            limits: self.runtime.data_runtime.limits(),
            creation: self.runtime.data_runtime.creation(),
            price_header: self.runtime.data_runtime.price_header(),
            wait_caps: request.wait_caps,
            query_deadline,
            timing: request.timing(),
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
        let result_transport = Arc::new(
            self.runtime
                .data_runtime
                .result_reader(execution, inputs.backends.clone())?,
        );
        #[cfg(all(feature = "test-support", novarocks_dev_controls))]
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
                let port = self.runtime.data_runtime.root(
                    result_transport.clone(),
                    #[cfg(novarocks_dev_controls)]
                    self.runtime
                        .lifecycle_diagnostics
                        .root_observer_for_execution(execution),
                );
                let port = Arc::new(port);
                #[cfg(all(feature = "test-support", novarocks_dev_controls))]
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
            let client_rows = matches!(
                self.delivery,
                ProductionRootDelivery::Relayed {
                    kind: novarocks_result_types::RootOutputKind::ClientRows,
                    ..
                }
            );
            prepared.bind_statement_usage(usage, client_rows);
            #[cfg(novarocks_dev_controls)]
            prepared.bind_usage_observation(self.usage_observation.take());
        }
        self.pending_projected = Some(ProjectedManifestAttempt {
            #[cfg(all(feature = "test-support", novarocks_dev_controls))]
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
pub fn write_production_failure(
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
struct DormantAttempt<D: ProjectionTransport> {
    projection: RegisteredProjection<D>,
    pending_projected: Option<ProjectedManifestAttempt<D>>,
}

impl<D: ProjectionTransport> std::fmt::Debug for DormantAttempt<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DormantAttempt")
            .field("projection", &self.projection)
            .finish()
    }
}

impl<D: ProjectionTransport> DormantAttempt<D> {
    fn new(projection: RegisteredProjection<D>) -> Self {
        Self {
            projection,
            pending_projected: None,
        }
    }
}

impl<D: ProjectionTransport> CoordinatorDormantAttemptBehavior for DormantAttempt<D> {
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
