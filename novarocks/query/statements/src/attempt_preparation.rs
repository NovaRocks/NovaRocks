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

//! Bind each dormant attempt to the membership capture used for placement.
use crate::{
    api::{
        AttemptActivationFailure, AttemptActivationFuture, AttemptConvergenceFuture,
        AttemptPreparationError, AttemptPreparationFailure, AttemptPreparationPort,
        AttemptPreparationRequest, AttemptPreparationWork, DormantAttemptOwner,
        LogicalBackendOpenRequest, LogicalExecutionBackendPort, QueryExecutionError,
    },
    cancellation::deadlines::CancellationView,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    preparation::{
        activation::{attempt_runtime_failure, projection_failure, projection_message},
        artifact::{
            ManifestBoundAttemptInputs, PreparedDistributedAttemptTemplate,
            SnapshotBoundDormantAttemptInputs,
        },
    },
};
use novarocks_coordination::{AttemptSchedule, WorkerTopologyService};
use novarocks_execution_types::SafeDetail;
use novarocks_failure_types::FailureProjection;
use std::sync::Arc;
/// Stateless process adapter which consumes the exact Backend seed already
/// sealed into an executable Query Application request.
///
/// Attempt-specific state belongs to the move-only preparation port carried by
/// that seed. Keeping this adapter stateless lets the process host share one
/// narrow handle without becoming an alternate execution owner.
#[derive(Debug, Default)]
pub struct CoordinatorLogicalExecutionBackendPort;

impl LogicalExecutionBackendPort for CoordinatorLogicalExecutionBackendPort {
    fn bind_in(
        &self,
        source: &mut Option<LogicalBackendOpenRequest>,
        target: &mut Option<crate::api::LogicalBackendSession>,
    ) -> Result<(), crate::api::LogicalBackendOpenError> {
        LogicalBackendOpenRequest::bind_in(source, target).map_err(Into::into)
    }
}

/// The frozen carrier and its already-admitted window travel together. A
/// relayed root cannot fall back to Arrow when its class has no capacity.
#[derive(Clone)]
pub enum ProductionRootDelivery {
    Relayed {
        kind: novarocks_result_types::RootOutputKind,
        client_rows: Option<novarocks_result_types::ClientRowProfile>,
        window: novarocks_query_results::ResultWindowAlias,
    },
}
impl ProductionRootDelivery {
    pub fn bind(
        carrier: novarocks_coordination::delivery::ResultRowCarrier,
        window: Option<novarocks_query_results::ResultWindowAlias>,
    ) -> Result<Self, QueryExecutionError> {
        use novarocks_coordination::delivery::ResultRowCarrier as C;
        use novarocks_query_results::ResultWindowClass as W;
        use novarocks_result_types::RootOutputKind as K;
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

/// Original manifest-borrowing preparation and attempt installation. Successful
/// activation returns passive facts; the installed Source owns live resources.
pub trait CoordinatorDormantAttemptBehavior<M = ManifestBoundAttemptInputs>:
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
pub trait CoordinatorDormantAttemptFactory: std::fmt::Debug + Send + 'static {
    type Behavior: CoordinatorDormantAttemptBehavior<ManifestBoundAttemptInputs>;

    fn create(
        &mut self,
        request: &AttemptPreparationRequest,
    ) -> Result<Self::Behavior, AttemptPreparationError>;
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
        controls: &novarocks_dev_controls::rpc_binding::RpcBindings,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Result<(), AttemptPreparationFailure>;

    fn bind_manifest(
        self,
        schedule: &AttemptSchedule,
    ) -> Result<Self::Manifest, AttemptPreparationFailure>;
}

impl RetainedAttemptInputs for SnapshotBoundDormantAttemptInputs {
    type Manifest = ManifestBoundAttemptInputs;

    #[cfg(novarocks_dev_controls)]
    fn publish_fault_task_selection(
        inputs: &Self::Manifest,
        controls: &novarocks_dev_controls::rpc_binding::RpcBindings,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) -> Result<(), AttemptPreparationFailure> {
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
            attempt_runtime_failure(QueryFailureReason::PreparationProtocol, detail)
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
    ) -> Result<Self::Manifest, AttemptPreparationFailure> {
        self.bind_manifest(schedule).map_err(|error| {
            attempt_runtime_failure(QueryFailureReason::PreparationProtocol, error.to_string())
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
        Arc<novarocks_dev_controls::rpc_binding::RpcBindings>,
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
    ) -> Result<(), AttemptPreparationFailure> {
        let inputs = self
            .dormant_inputs
            .take()
            .expect("the placement job binds a dormant Attempt only once");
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

    fn catalog_placement(&self) -> Option<novarocks_coordination::CatalogPlacementFacts<'_>> {
        self.dormant_inputs
            .as_ref()
            .and_then(SnapshotBoundDormantAttemptInputs::catalog_placement)
    }

    fn bind_schedule(&mut self, schedule: &AttemptSchedule) -> Result<(), AttemptPreparationError> {
        self.bind_manifest(schedule).map_err(Into::into)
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
        let bound = self
            .manifest_inputs
            .as_ref()
            .ok_or_else(|| projection_message("activation has no manifest bound by placement"))
            .and_then(|manifest| {
                SnapshotBoundDormantAttemptInputs::validate_bound_schedule(manifest, schedule)
            });
        if let Err(error) = bound {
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
pub struct CoordinatorAttemptPreparationPort<F: CoordinatorDormantAttemptFactory> {
    state: CoordinatorAttemptPreparationState<F>,
}

struct CoordinatorAttemptPreparationState<F: CoordinatorDormantAttemptFactory> {
    pending_snapshot: Option<novarocks_coordination::WorkerTopologySnapshot>,
    pending_inputs: Option<SnapshotBoundDormantAttemptInputs>,
    pending_behavior: Option<F::Behavior>,
    pending_owner: Option<Box<dyn DormantAttemptOwner>>,
    pending_scheduling: Option<novarocks_coordination::ExecutionSchedulingFacts>,
    template: PreparedDistributedAttemptTemplate,
    topology: WorkerTopologyService,
    dormant_factory: F,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    controls: Option<Arc<novarocks_dev_controls::rpc_binding::RpcBindings>>,
    #[cfg(novarocks_dev_controls)]
    observations: Option<Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>,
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
    pub fn new(
        template: PreparedDistributedAttemptTemplate,
        topology: WorkerTopologyService,
        dormant_factory: F,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
        #[cfg(novarocks_dev_controls)] controls: Option<
            Arc<novarocks_dev_controls::rpc_binding::RpcBindings>,
        >,
        #[cfg(novarocks_dev_controls)] observations: Option<
            Arc<novarocks_dev_controls::observation_binding::ObservationBindings>,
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
    fn prepare_in(
        &mut self,
        request: &mut AttemptPreparationWork,
    ) -> Result<(), AttemptPreparationError> {
        let state = &mut self.state;
        #[cfg(novarocks_dev_controls)]
        if let Some(observation) = &state.observation {
            observation.bind_attempt(request.execution());
        }
        state.pending_snapshot = Some(capture_attempt_topology(&state.topology)?);
        #[cfg(novarocks_dev_controls)]
        let nominated_execution = state
            .observation
            .as_ref()
            .and_then(|handle| handle.nomination_for_exact_execution(request.execution()));
        #[cfg(novarocks_dev_controls)]
        if let Some(nomination) = &nominated_execution {
            for target in state.pending_snapshot.as_ref().unwrap().targets() {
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
    }
}

fn capture_attempt_topology(
    topology: &WorkerTopologyService,
) -> Result<novarocks_coordination::WorkerTopologySnapshot, AttemptPreparationError> {
    let snapshot = topology.snapshot().map_err(|error| {
        attempt_failure(
            QueryFailureReason::ObservationLost,
            format!("failed to capture Attempt topology: {error}"),
        )
    })?;
    if snapshot.targets().is_empty() {
        return Err(attempt_failure(
            QueryFailureReason::NoNodesAvailable,
            "the placement snapshot has no eligible worker",
        ));
    }
    Ok(snapshot)
}

pub fn attempt_failure(
    reason: QueryFailureReason,
    diagnostic: impl std::fmt::Display,
) -> AttemptPreparationError {
    attempt_runtime_failure(reason, diagnostic).into()
}
#[cfg(test)]
mod tests {
    use crate::cancellation::deadlines::CancellationView;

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

    use crate::api::{
        AttemptActivationFailure, AttemptActivationFuture, AttemptConvergenceFuture,
        AttemptPreparationError, AttemptPreparationFailure,
    };
    use crate::cancellation::deadlines::StatementService;
    use futures::FutureExt;
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_coordination::AttemptSchedule;
    use novarocks_execution_types::failure::FailureProjection;

    use crate::test_support::AdmittedQuery;
    use novarocks_query_admission::{AdmissionConfig, CancellationReason};

    use super::{
        CoordinatorDormantAttemptBehavior, RetainedAttemptInputs, SnapshotBoundDormantAttemptOwner,
        attempt_runtime_failure, capture_attempt_topology,
    };

    struct FixedTopology(
        Result<
            novarocks_coordination::WorkerTopologySnapshot,
            novarocks_coordination::WorkerTopologyError,
        >,
    );
    impl novarocks_coordination::WorkerTopologyPort for FixedTopology {
        fn snapshot(
            &self,
        ) -> Result<
            novarocks_coordination::WorkerTopologySnapshot,
            novarocks_coordination::WorkerTopologyError,
        > {
            self.0.clone()
        }
        fn subscribe_changes(&self) -> tokio::sync::watch::Receiver<u64> {
            tokio::sync::watch::channel(0).1
        }
        fn validate_snapshot(
            &self,
            _: &novarocks_coordination::WorkerTopologySnapshot,
        ) -> Result<(), novarocks_coordination::WorkerTopologyValidationError> {
            Ok(())
        }
    }

    #[test]
    fn placement_distinguishes_no_worker_from_a_lost_topology() {
        use crate::execution_error::QueryFailureReason;
        use novarocks_coordination::{WorkerTopologyError, WorkerTopologySnapshot};
        for (snapshot, reason) in [
            (
                WorkerTopologySnapshot::try_new(1, Vec::new()),
                QueryFailureReason::NoNodesAvailable,
            ),
            (
                Err(WorkerTopologyError::Unavailable {
                    message: "test topology is gone".into(),
                }),
                QueryFailureReason::ObservationLost,
            ),
        ] {
            let topology: novarocks_coordination::WorkerTopologyService =
                Arc::new(FixedTopology(snapshot));
            let error =
                capture_attempt_topology(&topology).expect_err("this capture has nowhere to place");
            let AttemptPreparationError::Runtime(failure) = error else {
                panic!("placement refusal is a runtime failure: {error}");
            };
            assert_eq!(failure.input().fact(), reason.failure_fact());
        }
    }

    #[derive(Debug)]
    struct CapturedInputs {
        eligible_backends: Vec<WorkerProcessId>,
    }

    impl RetainedAttemptInputs for CapturedInputs {
        type Manifest = TestManifest;

        #[cfg(novarocks_dev_controls)]
        fn publish_fault_task_selection(
            _: &Self::Manifest,
            _: &novarocks_dev_controls::rpc_binding::RpcBindings,
            _: &novarocks_dev_controls::target_binding::StatementWorkNomination,
        ) -> Result<(), AttemptPreparationFailure> {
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
        ) -> Result<Self::Manifest, AttemptPreparationFailure> {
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
                        Ok(crate::api::ActivatedAttempt::completion(
                            activation_identity,
                        ))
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
        use novarocks_coordination::delivery::ResultRowCarrier as C;
        use novarocks_query_results::ResultWindowClass as W;
        use novarocks_result_types::{
            ClientRowProfile, InternalResultDomain, RootOutputKind as K, RootProfileV1 as P,
        };
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        let capacity = control.results.clone();
        control.admission.open();
        let profile = ClientRowProfile::try_new(P::SEGMENT_BYTES, P::ROW_PAYLOAD_BYTES).unwrap();
        for kind in [
            K::ClientRows,
            K::InternalFacts(InternalResultDomain::DeleteVerificationV1),
            K::CountOnly,
        ] {
            let carrier = C::relayed(kind, (kind == K::ClientRows).then_some(profile)).unwrap();
            assert!(ProductionRootDelivery::bind(carrier, None).is_err());
            for class in [W::Client, W::Local, W::Internal, W::Closing] {
                let (_root, grant) = if class == W::Closing {
                    let root = control.test_query();
                    let grant = root
                        .statement
                        .results()
                        .closing(novarocks_query_results::ResultClosingCut::OriginatingFailure);
                    (root, grant)
                } else {
                    control.test_window(class)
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

    fn governed_cancellation() -> (StatementService, AdmittedQuery, CancellationView) {
        let control = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake)
            .expect("valid query admission");
        control.admission.open();
        let root = control.test_query();
        let cancellation = root.statement.clone().cancellation();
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
        root.statement
            .cancel(CancellationReason::ClientDisconnected);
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
        root.statement.settle();
    }
}
