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

//! Stable original custody for one MV step's concrete borrowed phases.

use super::super::{
    CommandInput, MvCommandRequest, MvPhaseFailure, MvWake, StepRequest, original_error, service,
};
use crate::mv::domain::{
    application::{MvApplicationError, MvApplicationErrorKind},
    refresh::target_binding::MvTargetBinding,
    staged_create::{
        AdmittedMvDataPublication, CurrentProjectionCapture, CurrentProjectionMetadataCpu,
        CurrentProjectionServices, PublishedOutput,
        create_original::private_aggregate_create::{
            PrivateAggregateCreate, PrivateAggregateCreateInput, PrivateAggregateCreateReceiving,
        },
        install_published_current_projection_async_in,
    },
};
use crate::query_execution::{
    internal_result_cpu::InternalResultCpu,
    logical_execution::InitialComputationReservation,
    maintenance::io_admission::MetadataIoAdmission,
    mv_assembly::{
        MvWritePreparationCustody, MvWritePreparationFailure,
        OriginalAggregatePrefixPreparationRequest, OriginalMvWritePreparationRequest,
        activation_cpu::{
            MvWriteActivationOriginal, MvWriteActivationOutput, MvWriteActivationRequest,
            MvWritePreparePublicationInput, MvWritePublicationInputKind,
        },
        aggregate_prefix::{
            AggregatePrefixBasis, AggregatePrefixPreparation, PreparedAggregatePrefixAssembly,
        },
        aggregate_state_write::{PreparedAggregateStateWrite, PreparedPrivateAggregateRefresh},
        iceberg_activation::begin_metadata_only_connector_write_session_async_in,
        refresh_artifact::PreparedMvMetadataOnlyWrite,
        refresh_handoff::{
            AggregateResultVerification, MvRefreshPreparationRequest, PreparedMvRefreshWork,
            PreparedMvRefreshWrite,
        },
        refresh_preparation::{
            async_original::{MvRefreshPreparationOriginal, MvRefreshPreparationOutput},
            io_gate::{MvRefreshPreparationIo, MvRefreshPreparationServices},
            pure_reader::MvRefreshPreparationInput,
            turn_custody::{MvRefreshTurnCustody, MvTurnFailure},
        },
    },
    mv_write::PreparedMvWriteAssembly,
    write_session::{ConnectorWriteSession, WriteBeginReceiving},
};
use novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorOriginalResultScope, ConnectorRequestContext,
    ConnectorWrite, ExternalMutationEffect, ExternalMutationOutcome,
};
use novarocks_connector_types::ConnectorError;
use novarocks_mv::{
    activity::{MvActivityAdmissionError, MvActivityPermit},
    management::EffectDisposition,
    product::{MvRefreshAttemptIdentity, MvTarget as ProductMvTarget},
    publication::{MvRefreshPublicationFinalizationFacts, MvRefreshPublicationIntent},
};
use novarocks_query::{
    admitted_query_context::{QueryExecutionContext, QueryResultCapacityBinding},
    api::{StatementBackendHealthFailure, StatementExternalEffectDisposition},
    cancellation::QueryCancellationView,
    session_error::QueryServiceError,
};
use novarocks_state_store::StateStoreExecutionRequests;
use novarocks_workload_control::WorkScope;
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

pub(super) type PhaseFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StepPreparedKind {
    NoOp,
    NoChange,
    MetadataOnly,
    Data,
}
#[derive(Clone)]
enum Phase {
    Prepare,
    PreparePrefix(novarocks_mv::aggregate_refresh::AggregateStateWindow),
    ActivateState,
    PrecommitState,
    PrepareAggregateResult(Option<i64>),
    Activate,
    Precommit,
    Retire(novarocks_result_types::DeleteVerificationCounts),
    Project,
    Close { settle_local_uncommitted: bool },
}

/// The Action owns this header before creating its first borrowed phase.
/// Observation never borrows the unique Body or grants work authority.
pub(super) struct StepSource {
    body: Mutex<Option<Box<Body>>>,
    response: Mutex<Option<Result<(), MvPhaseFailure>>>,
    active: AtomicBool,
    poisoned: AtomicBool,
    health: Mutex<Option<StatementBackendHealthFailure>>,
    exit_unproven: StatementBackendHealthFailure,
    io: Arc<MvRefreshPreparationIo>,
    begin: Arc<WriteBeginReceiving>,
    state_begin: Arc<WriteBeginReceiving>,
    state_create: PrivateAggregateCreateReceiving,
    precommit_registration: CurrentProjectionCapture,
    project_registration: CurrentProjectionCapture,
    retirement: novarocks_connector_api::connector::ConnectorCatalogMutationReceiving,
    closed: AtomicBool,
}
struct Body {
    input: Arc<CommandInput>,
    context: ConnectorRequestContext,
    io: Arc<MetadataIoAdmission>,
    requests: Arc<dyn StateStoreExecutionRequests>,
    attempt: MvRefreshAttemptIdentity,
    root: WorkScope,
    capacity: QueryResultCapacityBinding,
    window: novarocks_workload_control::ResultWindowAlias,
    execution: QueryExecutionContext,
    cpu: InternalResultCpu,
    cancellation: QueryCancellationView,
    runtime: tokio::runtime::Handle,
    wake: Arc<MvWake>,
    preparation: MvRefreshTurnCustody,
    preparation_input: Arc<MvRefreshPreparationInput>,
    preparation_started: bool,
    activity: Option<Result<MvActivityPermit, MvActivityAdmissionError>>,
    activation_started: bool,
    preparation_result: Option<Result<MvRefreshPreparationOutput, MvApplicationError>>,
    precommit: Option<MvRefreshTurnCustody>,
    precommit_result: Option<Result<MvWriteActivationOutput, MvApplicationError>>,
    kind: Option<StepPreparedKind>,
    target: Option<MvTargetBinding>,
    product_target: Option<ProductMvTarget>,
    planning: Option<ConnectorControlPlanningPin>,
    exact_write: Option<ConnectorWrite>,
    data: Option<PreparedMvRefreshWrite>,
    private_aggregate: Option<Arc<PreparedPrivateAggregateRefresh>>,
    aggregate_result_turn: Option<MvRefreshTurnCustody>,
    aggregate_result_prepared: Option<Result<MvRefreshPreparationOutput, MvApplicationError>>,
    state_attempt: Option<MvRefreshAttemptIdentity>,
    state_write: Option<PreparedAggregateStateWrite>,
    state_context: Option<ConnectorRequestContext>,
    state_write_preparation: Option<MvWritePreparationCustody>,
    state_create: Option<(
        PrivateAggregateCreate,
        novarocks_connector_api::connector::ConnectorStagedCreateSession,
    )>,
    prefix_preparation: Option<AggregatePrefixPreparation>,
    prefix_assembly: Option<PreparedAggregatePrefixAssembly>,
    aggregate_result_verification: Option<AggregateResultVerification>,
    metadata: Option<PreparedMvMetadataOnlyWrite>,
    admitted: Option<Arc<AdmittedMvDataPublication>>,
    intent: Option<MvRefreshPublicationIntent>,
    // Keep the exact original preparation projection until this Source exits.
    _rewrite: Option<Arc<crate::mv::domain::rewrite::context::IcebergMvRewriteContext>>,
    initial: Option<InitialComputationReservation>,
    session: Option<Arc<ConnectorWriteSession>>,
    write: Option<MvWritePreparationCustody>,
    assembly: Option<PreparedMvWriteAssembly>,
    needed: Option<Arc<ConnectorWriteNeededReady>>,
    published: Option<MvRefreshPublicationFinalizationFacts>,
    commit_result: Option<Result<(), MvPhaseFailure>>,
    project: Option<ProjectInput>,
    terminal_recorded: Option<(EffectDisposition, Result<(), QueryServiceError>)>,
    retirement_settled: bool,
}
struct ProjectInput {
    context: ConnectorRequestContext,
    requests: Arc<dyn StateStoreExecutionRequests>,
}
struct BodyLoan<'a> {
    original: &'a StepSource,
    body: Option<Box<Body>>,
}
impl Drop for BodyLoan<'_> {
    fn drop(&mut self) {
        let body = self.body.take().expect("MV original Body loan");
        let mut slot = self.original.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(slot.is_none(), "one original MV Body receiver");
        *slot = Some(body);
    }
}
#[derive(Debug)]
struct PhaseExitUnproven;
impl std::fmt::Display for PhaseExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original MV phase did not exit normally")
    }
}
impl std::error::Error for PhaseExitUnproven {}

impl StepSource {
    pub(super) fn pending_fence(
        &self,
    ) -> Option<Arc<crate::mv::domain::refresh::pending_fence::PendingFence>> {
        self.io
            .pending_fence()
            .map(|(fence, _, _)| Arc::clone(fence))
    }

    pub(super) fn new(
        input: Arc<CommandInput>,
        request: StepRequest,
        attempt: MvRefreshAttemptIdentity,
        context: ConnectorRequestContext,
        io: Arc<MetadataIoAdmission>,
        requests: Arc<dyn StateStoreExecutionRequests>,
        cancellation: QueryCancellationView,
        wake: Arc<MvWake>,
        original: ConnectorOriginalResultScope,
    ) -> Result<Arc<Self>, QueryServiceError> {
        let StepRequest::Iceberg {
            target,
            statement,
            repartition,
            replay,
        } = request
        else {
            return Err(service(
                "MV original step requires an admitted Iceberg request",
            ));
        };
        let capacity = io.root_capacity().map_err(original_error)?;
        let root = capacity.root_scope().clone();
        let window = capacity.try_window_alias().map_err(original_error)?;
        let execution = input
            .execution
            .for_statement_retention(capacity.clone())
            .map_err(original_error)?;
        let cpu = input
            .services
            .blocking
            .provider_creator_cpu()
            .map_err(original_error)?;
        let runtime = input.services.blocking.runtime().clone();
        let context = context.with_io_admission(io.clone());
        let services = MvRefreshPreparationServices {
            cpu: cpu.clone(),
            scope: root.clone(),
            window: window.clone(),
            cancellation: cancellation.clone(),
            runtime: runtime.clone(),
            wake: wake.clone(),
            requests: requests.clone(),
        };
        let gate = MvRefreshPreparationIo::new(services, original).with_public_mv_mutation();
        #[cfg(novarocks_dev_controls)]
        let gate =
            gate.with_source_window_control(input.services.controls.clone(), target.clone())?;
        let gate = Arc::new(gate);
        let preparation = MvRefreshTurnCustody::new(
            gate.clone(),
            cpu.clone(),
            root.clone(),
            window.clone(),
            cancellation.clone(),
            runtime.clone(),
            wake.clone(),
        );
        let target_catalog = target.catalog.clone();
        let request = MvRefreshPreparationRequest {
            statement: statement.sql_refresh_statement(),
            target,
            attempt: attempt.clone(),
        };
        let session_properties = match &input.request {
            MvCommandRequest::Refresh {
                session_properties, ..
            } => Some(Arc::clone(session_properties)),
            _ => None,
        };
        let preparation_input = Arc::new(MvRefreshPreparationInput {
            query_memory_budget_bytes: input.services.query_memory_budget_bytes,
            optimizer_settings: execution.optimizer_settings().clone(),
            source: input.ports.clone(),
            session_properties,
            current_catalog: target_catalog,
            current_database: input.current_database.clone(),
            statement,
            connector_context: context.clone(),
            repartition_fields: repartition,
            replay,
            request,
        });
        let session_properties = Arc::clone(execution.session_property_inputs());
        Ok(Arc::new(Self {
            body: Mutex::new(Some(Box::new(Body {
                input,
                context,
                io,
                requests,
                attempt,
                root,
                capacity,
                window,
                execution,
                cpu,
                cancellation,
                runtime,
                wake,
                preparation,
                preparation_input,
                preparation_started: false,
                activity: None,
                activation_started: false,
                preparation_result: None,
                precommit: None,
                precommit_result: None,
                kind: None,
                target: None,
                product_target: None,
                planning: None,
                exact_write: None,
                data: None,
                private_aggregate: None,
                aggregate_result_turn: None,
                aggregate_result_prepared: None,
                state_attempt: None,
                state_write: None,
                state_context: None,
                state_write_preparation: None,
                state_create: None,
                prefix_preparation: None,
                prefix_assembly: None,
                aggregate_result_verification: None,
                metadata: None,
                admitted: None,
                intent: None,
                _rewrite: None,
                initial: None,
                session: None,
                write: None,
                assembly: None,
                needed: None,
                published: None,
                commit_result: None,
                project: None,
                terminal_recorded: None,
                retirement_settled: false,
            }))),
            response: Mutex::new(None),
            active: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            health: Mutex::new(None),
            exit_unproven: StatementBackendHealthFailure::actual_exit_unproven(
                "original MV step phase exit is unproven",
                Arc::new(PhaseExitUnproven),
            ),
            io: gate,
            begin: WriteBeginReceiving::for_statement(
                Arc::new(Mutex::new(None)),
                session_properties.clone(),
            ),
            state_begin: WriteBeginReceiving::for_statement(
                Arc::new(Mutex::new(None)),
                session_properties,
            ),
            state_create: PrivateAggregateCreateReceiving::default(),
            precommit_registration: CurrentProjectionCapture::new(),
            project_registration: CurrentProjectionCapture::new(),
            retirement: Default::default(),
            closed: AtomicBool::new(false),
        }))
    }
    fn loan(&self) -> Result<BodyLoan<'_>, QueryServiceError> {
        let body = self
            .body
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or_else(|| service("MV original Body is already borrowed"))?;
        Ok(BodyLoan {
            original: self,
            body: Some(body),
        })
    }
    fn phase(self: &Arc<Self>, phase: Phase) -> PhaseFuture {
        assert!(
            !self.poisoned.load(Ordering::Acquire),
            "MV original phase is poisoned"
        );
        assert!(
            !self.active.swap(true, Ordering::AcqRel),
            "one original MV phase borrower"
        );
        assert!(
            self.response
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none(),
            "receive the original MV phase result before another phase"
        );
        let source = self.clone();
        let future = Box::pin(async move {
            let result = source.run(phase).await;
            let mut receiver = source.response.lock().unwrap_or_else(|p| p.into_inner());
            assert!(receiver.is_none(), "one MV phase result receiver");
            *receiver = Some(result);
        });
        Box::pin(PhaseCall {
            original: self.clone(),
            future: Some(future),
            ready: false,
        })
    }
    pub(super) fn prepare(self: &Arc<Self>) -> PhaseFuture {
        self.phase(Phase::Prepare)
    }
    pub(super) fn activate(self: &Arc<Self>) -> PhaseFuture {
        self.phase(Phase::Activate)
    }
    pub(super) fn prepare_prefix(
        self: &Arc<Self>,
        window: novarocks_mv::aggregate_refresh::AggregateStateWindow,
    ) -> PhaseFuture {
        self.phase(Phase::PreparePrefix(window))
    }
    pub(super) fn activate_state(self: &Arc<Self>) -> PhaseFuture {
        self.phase(Phase::ActivateState)
    }
    pub(super) fn precommit_state(self: &Arc<Self>) -> PhaseFuture {
        self.phase(Phase::PrecommitState)
    }
    pub(super) fn prepare_aggregate_result(self: &Arc<Self>, snapshot: Option<i64>) -> PhaseFuture {
        self.phase(Phase::PrepareAggregateResult(snapshot))
    }
    pub(super) fn precommit(self: &Arc<Self>) -> PhaseFuture {
        self.phase(Phase::Precommit)
    }
    pub(super) fn retire(
        self: &Arc<Self>,
        counts: novarocks_result_types::DeleteVerificationCounts,
    ) -> PhaseFuture {
        self.phase(Phase::Retire(counts))
    }
    pub(super) fn close(self: &Arc<Self>, settle_local_uncommitted: bool) -> PhaseFuture {
        self.phase(Phase::Close {
            settle_local_uncommitted,
        })
    }
    pub(super) fn project(
        self: &Arc<Self>,
        needed: Arc<ConnectorWriteNeededReady>,
        context: ConnectorRequestContext,
        requests: Arc<dyn StateStoreExecutionRequests>,
    ) -> PhaseFuture {
        {
            let mut loan = self.loan().expect("inactive original MV project input");
            let body = loan.body.as_mut().unwrap();
            assert!(
                body.project.is_none(),
                "one original MV projection invocation"
            );
            assert!(
                body.needed
                    .as_ref()
                    .is_some_and(|original| Arc::ptr_eq(original, &needed)),
                "MV projection must borrow the same received NeededReady"
            );
            body.project = Some(ProjectInput { context, requests });
        }
        self.phase(Phase::Project)
    }
    pub(super) fn take_phase_result_in(
        &self,
        target: &mut Option<Result<(), MvPhaseFailure>>,
    ) -> Result<(), QueryServiceError> {
        if target.is_some() {
            return Err(service("MV phase result receiver is occupied"));
        }
        let mut slot = self.response.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            return Err(service("MV original phase has not returned its result"));
        }
        *target = slot.take();
        Ok(())
    }
    pub(super) fn prepared_kind(&self) -> Result<Option<StepPreparedKind>, QueryServiceError> {
        Ok(self.loan()?.body.as_ref().unwrap().kind)
    }
    pub(super) fn private_aggregate_plan(
        &self,
    ) -> Result<Option<super::aggregate::AggregatePhasePlan>, QueryServiceError> {
        let loan = self.loan()?;
        Ok(loan
            .body
            .as_ref()
            .unwrap()
            .private_aggregate
            .as_ref()
            .map(|private| super::aggregate::AggregatePhasePlan {
                prior_state_snapshot: private.plan.baseline.head,
                write: private.plan.write,
                prefix: private.plan.effects.verify_before_state_write,
            }))
    }

    pub(super) fn state_publication_identity(
        &self,
    ) -> Result<
        (
            ProductMvTarget,
            MvRefreshAttemptIdentity,
            ConnectorRequestContext,
        ),
        QueryServiceError,
    > {
        let loan = self.loan()?;
        let body = loan.body.as_ref().unwrap();
        let state = body
            .private_aggregate
            .as_ref()
            .and_then(|private| private.plan.state_target.as_ref())
            .ok_or_else(|| service("MV activation lost its exact aggregate state target"))?;
        let table = state.identity();
        let target = ProductMvTarget::try_new(
            Some(table.instance_id.as_str().to_owned()),
            table.namespace.to_string(),
            table.table.to_string(),
        )
        .map_err(service)?;
        Ok((
            target,
            body.state_attempt
                .clone()
                .ok_or_else(|| service("MV state attempt is absent"))?,
            body.state_context
                .clone()
                .ok_or_else(|| service("MV state request context is absent"))?,
        ))
    }

    pub(super) fn state_session(&self) -> Option<Arc<ConnectorWriteSession>> {
        self.state_begin.session()
    }
    pub(super) fn requires_delete_verification(&self) -> Result<bool, QueryServiceError> {
        Ok(self
            .loan()?
            .body
            .as_ref()
            .unwrap()
            .admitted
            .as_ref()
            .and_then(|admitted| admitted.content_pending())
            .is_some())
    }

    pub(super) fn aggregate_result_verification(
        &self,
    ) -> Result<Option<AggregateResultVerification>, QueryServiceError> {
        Ok(self
            .loan()?
            .body
            .as_ref()
            .unwrap()
            .aggregate_result_verification
            .clone())
    }

    pub(super) fn take_prefix_in(
        &self,
        receiver: &mut Option<(
            InitialComputationReservation,
            PreparedAggregatePrefixAssembly,
        )>,
    ) -> Result<(), QueryServiceError> {
        if receiver.is_some() || self.active.load(Ordering::Acquire) {
            return Err(service(
                "Aggregate prefix preparation is still owned by its active reader",
            ));
        }
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        let assembly = body
            .prefix_assembly
            .take()
            .ok_or_else(|| service("Aggregate prefix assembly is absent"))?;
        let initial = body
            .initial
            .take()
            .ok_or_else(|| service("Aggregate prefix lost its backend reservation"))?;
        *receiver = Some((initial, assembly));
        Ok(())
    }

    pub(super) fn release_business_activity(&self) -> Result<(), QueryServiceError> {
        if self.active.load(Ordering::Acquire) {
            return Err(service("MV business phase Future has not exited"));
        }
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        let retired = match body.activity.take() {
            Some(Ok(lease)) => Some(lease),
            original => {
                body.activity = original;
                None
            }
        };
        // Restore all original facts before releasing the gate and notifying
        // its next waiter; cleanup keeps this same Source independently.
        drop(loan);
        let mut guard = PollGuard {
            source: self,
            normal: false,
        };
        drop(retired);
        guard.normal = true;
        Ok(())
    }
    pub(super) fn refresh_identity(
        &self,
    ) -> Result<Option<(ProductMvTarget, MvRefreshAttemptIdentity)>, QueryServiceError> {
        let loan = self.loan()?;
        let body = loan.body.as_ref().unwrap();
        Ok(body
            .product_target
            .clone()
            .map(|target| (target, body.attempt.clone())))
    }
    /// Continue the actual begin/preparation request scope and its original
    /// credential/nomination capabilities, never the pre-reservation context.
    pub(super) fn publication_context(&self) -> Result<ConnectorRequestContext, QueryServiceError> {
        Ok(self.loan()?.body.as_ref().unwrap().context.clone())
    }
    pub(super) fn session(&self) -> Result<Option<Arc<ConnectorWriteSession>>, QueryServiceError> {
        // The original begin receiver also covers failures before normal begin return.
        Ok(self.begin.session())
    }
    pub(super) fn take_in(
        &self,
        target: &mut Option<(InitialComputationReservation, PreparedMvWriteAssembly)>,
    ) -> Result<(), QueryServiceError> {
        if target.is_some() {
            return Err(service("MV Receiver is occupied"));
        }
        if self.active.load(Ordering::Acquire) {
            return Err(service("MV activation Future has not exited"));
        }
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        if body.kind != Some(StepPreparedKind::Data)
            || body.initial.is_none()
            || body.assembly.is_none()
        {
            return Err(service("MV activation has no complete original Handoff"));
        }
        *target = Some((body.initial.take().unwrap(), body.assembly.take().unwrap()));
        Ok(())
    }
    pub(super) fn mark_dispatched(&self) -> Result<(), QueryServiceError> {
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        let id = body
            .intent
            .as_ref()
            .ok_or_else(|| service("MV publication has no original intent"))?
            .publication_id();
        let admitted = Arc::get_mut(
            body.admitted
                .as_mut()
                .ok_or_else(|| service("MV publication has no original admission"))?,
        )
        .ok_or_else(|| service("MV publication CPU still borrows its original admission"))?;
        let mut guard = PollGuard {
            source: self,
            normal: false,
        };
        let result = admitted.mark_dispatched(id);
        guard.normal = true;
        result.map_err(service)
    }

    pub(super) fn receive_committed(
        &self,
        needed: &Arc<ConnectorWriteNeededReady>,
    ) -> Result<(), MvPhaseFailure> {
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        match body.needed.as_ref() {
            Some(original) if !Arc::ptr_eq(original, needed) => {
                return Err(phase_service("MV received a different publication receipt"));
            }
            Some(_) => {
                if let Some(result) = &body.commit_result {
                    return result.clone();
                }
            }
            None => body.needed = Some(needed.clone()),
        }
        let result = (|| {
            require_applied_receipt(needed)?;
            let intent = body
                .intent
                .as_ref()
                .ok_or_else(|| phase_service("MV committed publication lost its original intent"))?
                .clone();
            let mut guard = PollGuard {
                source: self,
                normal: false,
            };
            let interpreted = body
                .input
                .activation
                .interpret_write_commit(intent, needed.receipt());
            guard.normal = true;
            body.published = Some(publication_facts_from_interpreted(interpreted)?);
            Ok(())
        })();
        body.commit_result = Some(result.clone());
        result
    }

    pub(super) fn published_facts(
        &self,
    ) -> Result<Option<MvRefreshPublicationFinalizationFacts>, QueryServiceError> {
        Ok(self.loan()?.body.as_ref().unwrap().published.clone())
    }
    pub(super) fn record_terminal(
        &self,
        disposition: EffectDisposition,
    ) -> Result<(), QueryServiceError> {
        self.record_publication_terminal(disposition, None)
    }
    pub(super) fn record_unknown(
        &self,
        evidence: &novarocks_connector_api::connector::ExternalMutationEvidence,
        observation: Option<Arc<novarocks_connector_api::connector::KeyedWriteObservation>>,
    ) -> Result<(), QueryServiceError> {
        self.record_publication_terminal(
            EffectDisposition::CommitUnknown,
            Some((evidence, observation)),
        )
    }
    fn record_publication_terminal(
        &self,
        disposition: EffectDisposition,
        recovery: Option<(
            &novarocks_connector_api::connector::ExternalMutationEvidence,
            Option<Arc<novarocks_connector_api::connector::KeyedWriteObservation>>,
        )>,
    ) -> Result<(), QueryServiceError> {
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        if body.retirement_settled {
            return Ok(());
        }
        if let Some((original, result)) = &body.terminal_recorded {
            return if *original == disposition {
                result.clone()
            } else {
                Err(service("MV admission terminal disposition changed"))
            };
        }
        let admitted = body
            .admitted
            .take()
            .ok_or_else(|| service("MV terminal has no original admission"))?;
        let admitted = match Arc::try_unwrap(admitted) {
            Ok(admitted) => admitted,
            Err(original) => {
                body.admitted = Some(original);
                return Err(service(
                    "MV original CPU still holds the publication admission",
                ));
            }
        };
        // The actual management author consumes its one lease, never a wrapper Future.
        let mut guard = PollGuard {
            source: self,
            normal: false,
        };
        let result = match recovery {
            Some((evidence, observation)) => admitted.record_unknown_publication(
                body.attempt.publication_id,
                evidence,
                observation,
            ),
            None => admitted.record_terminal(disposition),
        };
        guard.normal = true;
        let result = result.map_err(service);
        body.terminal_recorded = Some((disposition, result.clone()));
        result
    }
    pub(super) fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        let retirement = self.retirement.observation();
        let retired = match retirement.validated_outcome() {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            })) => Some(StatementExternalEffectDisposition::KnownCommitted),
            Some(Ok(ExternalMutationOutcome::CommitUnknown { .. })) => {
                Some(StatementExternalEffectDisposition::CommitUnknown)
            }
            _ => None,
        };
        let state = super::super::fold_effect(self.state_create.effect(), retired);
        super::super::fold_effect(state, self.io.reset_effect())
    }
    fn retain_health(&self, health: StatementBackendHealthFailure) {
        let mut slot = self.health.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            *slot = Some(health);
        }
    }
    pub(super) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        if self.poisoned.load(Ordering::Acquire)
            || self.state_create.foreign_exit_unproven()
            || self.io.reset_foreign_exit_unproven()
        {
            return Some(self.exit_unproven.clone());
        }
        let health = self
            .health
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        health
            .or_else(|| self.begin.local_health_failure())
            .or_else(|| self.state_begin.local_health_failure())
            .or_else(|| self.io.local_health_failure())
            .or_else(|| self.precommit_registration.local_health_failure())
            .or_else(|| self.project_registration.local_health_failure())
    }
    pub(super) fn poll_closed(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if let Some(health) = self.local_health_failure() {
            return Poll::Ready(Err(health));
        }
        // Only the explicit close borrower may withdraw named I/O requests.
        // Polling retirement while a business phase is Pending must not close
        // its still-live reader or its requested Gate edge.
        if !self.closed.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        let mut pending = false;
        pending |= self
            .precommit_registration
            .poll_capture_closed(cx)
            .is_pending();
        pending |= self
            .project_registration
            .poll_capture_closed(cx)
            .is_pending();
        match self.io.poll_closed(cx) {
            Poll::Pending => pending = true,
            Poll::Ready(Err(health)) => return Poll::Ready(Err(health)),
            Poll::Ready(Ok(())) => {}
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
    async fn run(&self, phase: Phase) -> Result<(), MvPhaseFailure> {
        let mut loan = self.loan()?;
        let body = loan.body.as_mut().unwrap();
        match phase {
            Phase::Prepare => body.prepare(self).await,
            Phase::PreparePrefix(window) => body.prepare_prefix(self, window).await,
            Phase::ActivateState => body.activate_state(self).await,
            Phase::PrecommitState => body.precommit_state(self).await,
            Phase::PrepareAggregateResult(snapshot) => {
                body.prepare_aggregate_result(self, snapshot).await
            }
            Phase::Activate => body.activate(self).await,
            Phase::Precommit => body.precommit(self).await,
            Phase::Retire(counts) => body.retire(self, counts).await,
            Phase::Project => body.project(self).await,
            Phase::Close {
                settle_local_uncommitted,
            } => body.close(self, settle_local_uncommitted).await,
        }
    }
}

impl Body {
    fn turn(&self, gate: &Arc<MvRefreshPreparationIo>) -> MvRefreshTurnCustody {
        MvRefreshTurnCustody::new(
            gate.clone(),
            self.cpu.clone(),
            self.root.clone(),
            self.window.clone(),
            self.cancellation.clone(),
            self.runtime.clone(),
            self.wake.clone(),
        )
    }
    async fn prepare(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        if self.preparation_started {
            return Err(phase_service("MV original preparation was already started"));
        }
        self.preparation_started = true;
        // Preserve the original activity-before-preparation order, including
        // NoOp. The supplied cancellation Future owns no timer or authority.
        let product = self.input.product.clone();
        let cancellation = self.cancellation.clone();
        let mut waiting = Box::pin(product.acquire_foreground_async(
            crate::mv::activity::canonical_mv_target(&self.preparation_input.request.target),
            self.input.request.owner(),
            async {
                let _ = cancellation.cancelled().await;
            },
        ));
        let raw = waiting.as_mut().await;
        self.activity = Some(raw);
        // Result/lease is in the original Body before the gate F's destructor.
        drop(waiting);
        if let Some(Err(error)) = self.activity.as_ref() {
            return Err(domain_error(MvApplicationError::new(
                MvApplicationErrorKind::ShutdownCancelled,
                match error {
                    MvActivityAdmissionError::Cancelled => {
                        "MV statement was cancelled while waiting for activity gate"
                    }
                    MvActivityAdmissionError::Stopping => {
                        "coordinator MV activity admission is closed"
                    }
                },
            )));
        }
        // The outer Step installed this Source before this first child exists.
        let original = MvRefreshPreparationOriginal::for_refresh(
            self.preparation_input.clone(),
            source.io.clone(),
        );
        self.preparation
            .install_preparation(original)
            .map_err(|_| phase_service("MV original preparation slot is occupied"))?;
        poll_fn(|cx| self.preparation.poll_ready(cx))
            .await
            .map_err(|e| turn_error(source, e))?;
        if !self
            .preparation
            .preparation_original()
            .take_result_in(&mut self.preparation_result)
        {
            return Err(phase_service(
                "MV original preparation returned no receivable result",
            ));
        }
        self.preparation.retire_transferred().map_err(service)?;
        // The complete original output is stable here before any domain getter.
        let output = self
            .preparation_result
            .as_mut()
            .unwrap()
            .as_mut()
            .map_err(|e| domain_error(e.clone()))?;
        let MvRefreshPreparationOutput::Refresh(prepared) = output else {
            return Err(phase_service(
                "MV refresh reader returned another operation's output",
            ));
        };
        if prepared.prepared.attempt != self.attempt {
            return Err(phase_service(
                "MV preparation replaced its reserved attempt",
            ));
        }
        match &prepared.prepared.work {
            PreparedMvRefreshWork::PrivateAggregate(_) => {}
            PreparedMvRefreshWork::DataProducing { write, .. } => {
                if write.operation_id() != self.attempt.write_operation_id()
                    || write.publication_intent().publication_id() != self.attempt.publication_id
                {
                    return Err(domain_error(MvApplicationError::new(
                        MvApplicationErrorKind::InvalidRequest,
                        "SQL-prepared MV write differs from its Lake publication identity",
                    )));
                }
            }
            PreparedMvRefreshWork::MetadataOnly { write, .. } => {
                if write.publication_intent().publication_id() != self.attempt.publication_id {
                    return Err(domain_error(MvApplicationError::new(
                        MvApplicationErrorKind::InvalidRequest,
                        "SQL-prepared metadata-only refresh changed its Lake publication identity",
                    )));
                }
            }
            PreparedMvRefreshWork::NoOp => {
                self.kind = Some(StepPreparedKind::NoOp);
                return Ok(());
            }
            PreparedMvRefreshWork::NoChange => {
                self.kind = Some(StepPreparedKind::NoChange);
                return Ok(());
            }
        }
        self.product_target = Some(
            ProductMvTarget::try_new(
                prepared.prepared.finalize.target.catalog.clone(),
                prepared.prepared.finalize.target.database.clone(),
                prepared.prepared.finalize.target.name.clone(),
            )
            .map_err(service)?,
        );
        let target = prepared
            .target_binding
            .as_ref()
            .ok_or_else(|| phase_service("MV preparation has no exact retained target"))?;
        let planning = target.planning_pin().clone();
        let binding = planning.binding();
        if prepared.prepared.observed_binding
            != (novarocks_connector_types::ConnectorProviderBindingKey {
                instance_id: binding.descriptor().instance_id.clone(),
                incarnation: binding.incarnation(),
            })
        {
            return Err(domain_error(MvApplicationError::new(
                MvApplicationErrorKind::BindingInvalidated,
                "MV preparation target differs from its observed connector generation",
            )));
        }
        let exact = planning.derive_write_lease().map_err(connector_error)?;
        self.planning = Some(planning);
        self.exact_write = Some(exact);
        self.target = prepared.target_binding.take();
        self._rewrite = prepared.rewrite.take();
        if let Some(decision) = prepared.strategy.as_ref() {
            tracing::debug!(strategy = ?decision.strategy, content_rejection = ?decision.content_rejection, "Selected MV refresh strategy");
        }
        let work = std::mem::replace(&mut prepared.prepared.work, PreparedMvRefreshWork::NoOp);
        match work {
            PreparedMvRefreshWork::PrivateAggregate(plan) => {
                self.private_aggregate = Some(Arc::from(plan));
                self.kind = Some(StepPreparedKind::Data);
            }
            PreparedMvRefreshWork::MetadataOnly { write, admitted } => {
                self.intent = Some(write.publication_intent().clone());
                self.metadata = Some(write);
                self.admitted = Some(Arc::new(admitted));
                self.kind = Some(StepPreparedKind::MetadataOnly);
            }
            PreparedMvRefreshWork::DataProducing { write, admitted } => {
                self.intent = Some(write.publication_intent().clone());
                self.data = Some(write);
                self.admitted = Some(Arc::new(admitted));
                self.kind = Some(StepPreparedKind::Data);
            }
            PreparedMvRefreshWork::NoOp | PreparedMvRefreshWork::NoChange => {
                unreachable!("non-publishing refresh returned before data admission")
            }
        }
        Ok(())
    }

    async fn activate_state(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        if self.state_attempt.is_some() {
            return Err(phase_service(
                "MV aggregate state activation was already started",
            ));
        }
        if self
            .private_aggregate
            .as_ref()
            .is_some_and(|private| private.plan.observation.is_none())
        {
            self.replace_state_table(source).await?;
        }
        let private = self
            .private_aggregate
            .as_ref()
            .ok_or_else(|| phase_service("MV aggregate state activation lost its prepared plan"))?;
        let target = private.plan.state_target.as_ref().cloned().ok_or_else(|| {
            phase_service("MV aggregate state activation lost its exact state table")
        })?;
        let planning = target.planning_pin().clone();
        let current = self
            .input
            .ports
            .connector_control()
            .acquire_current(&planning.binding().descriptor().instance_id)
            .map_err(connector_error)?;
        if !Arc::ptr_eq(current.binding(), planning.binding()) {
            return Err(domain_error(MvApplicationError::new(
                MvApplicationErrorKind::BindingInvalidated,
                "Aggregate state connector generation changed before write activation",
            )));
        }
        let attempt = self.input.product.reserve_refresh_attempt();
        self.state_write = Some(
            PreparedAggregateStateWrite::try_new(&private.plan, attempt.publication_id)
                .map_err(connector_error)?,
        );
        self.state_attempt = Some(attempt.clone());
        let initial = InitialComputationReservation::new(
            self.input
                .services
                .launcher
                .reserve_identity()
                .map_err(novarocks_query::session_outcome::governed_query_execution_error)?,
        )
        .map_err(distributed_error)?;
        let context = initial
            .connector_request_context(
                self.context.clone(),
                #[cfg(novarocks_dev_controls)]
                self.execution.test_statement_nomination(),
            )
            .map_err(distributed_error)?;
        self.state_context = Some(context.clone());
        self.initial = Some(initial);
        let session = self
            .state_write
            .as_ref()
            .unwrap()
            .begin(
                &private.plan,
                &self.input.services.connector_control,
                context.clone(),
                &source.state_begin,
            )
            .await
            .map_err(connector_error)?;
        let credentials = self.initial.as_ref().unwrap().credentials();
        credentials
            .bind_write_production_session(&session)
            .map_err(service)?;
        session
            .retain_computation_credentials(&credentials)
            .map_err(connector_error)?;
        let prepared = self
            .state_write
            .as_ref()
            .unwrap()
            .prepare(private, &attempt, &session, source.io.captured_sources())
            .map_err(connector_error)?;
        let turn = self.turn(&source.io);
        self.state_write_preparation = Some(
            self.input
                .activation
                .prepare_write_source(OriginalMvWritePreparationRequest {
                    prepared,
                    target,
                    planning,
                    execution: self.execution.clone(),
                    options: crate::query::mv_write_query_options(
                        self.execution.node_query_memory_limit_bytes(),
                        None,
                    )
                    .map_err(service)?,
                    context,
                    session,
                    io: source.io.clone(),
                    turn,
                    owners: self.input.services.completion.clone(),
                    capacity: self.capacity.clone(),
                    requests: self.requests.clone(),
                }),
        );
        let preparation = self.state_write_preparation.as_mut().unwrap();
        preparation
            .prepare()
            .await
            .map_err(|error| write_error(source, error))?;
        preparation
            .take_assembly_in(&mut self.assembly)
            .map_err(service)?;
        Ok(())
    }

    async fn replace_state_table(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        let private = self
            .private_aggregate
            .as_ref()
            .cloned()
            .expect("original aggregate plan");
        if private.plan.write
            != novarocks_mv::aggregate_refresh::AggregateStateWrite::ExplicitRebuild
            || self.state_create.is_some()
        {
            return Err(phase_service(
                "Aggregate state replacement requires its original explicit rebuild",
            ));
        }
        let result = &private.plan.result_target;
        let planning = result.planning_pin();
        let docs = planning
            .derive_document_storage_lease()
            .map_err(connector_error)?;
        let staged = planning
            .derive_staged_create_lease()
            .map_err(connector_error)?;
        let layout = private
            .plan
            .candidate
            .aggregate_sql_layout
            .as_ref()
            .ok_or_else(|| phase_service("Aggregate state replacement has no layout"))?;
        self.state_create = Some((
            PrivateAggregateCreate::new(self.execution.session_property_inputs().clone()),
            staged,
        ));
        let (child, staged) = self.state_create.as_mut().unwrap();
        let created = child
            .create(
                &PrivateAggregateCreateInput {
                    host: &self.input.services.connector_control,
                    planning,
                    origin: self.attempt.publication_id,
                    context: &self.context,
                    result_table: result.identity(),
                    result_object: &private.plan.result.facts.source_revision().target_object_id,
                },
                staged,
                &docs,
                layout,
                &source.state_create,
            )
            .await
            .map_err(|error| MvPhaseFailure {
                service: error.service,
                domain: error.domain,
            })?;
        let original = MvRefreshPreparationOriginal::for_aggregate_state_replacement(
            private,
            created,
            self.input.ports.clone(),
            self.context.clone(),
            source.io.clone(),
        );
        let MvRefreshPreparationOutput::ReplacementState(replacement) =
            self.receive_aggregate_reader(source, original).await?
        else {
            return Err(phase_service(
                "Aggregate replacement reader returned another operation's outcome",
            ));
        };
        Arc::get_mut(
            self.private_aggregate
                .as_mut()
                .expect("original aggregate plan"),
        )
        .ok_or_else(|| phase_service("Aggregate replacement plan is still borrowed"))?
        .install_replacement(*replacement)
        .map_err(service)?;
        Ok(())
    }

    async fn prepare_prefix(
        &mut self,
        source: &StepSource,
        window: novarocks_mv::aggregate_refresh::AggregateStateWindow,
    ) -> Result<(), MvPhaseFailure> {
        if self.prefix_preparation.is_some() {
            return Err(phase_service(
                "Aggregate prefix preparation already started",
            ));
        }
        let private = self
            .private_aggregate
            .as_ref()
            .cloned()
            .ok_or_else(|| phase_service("Aggregate prefix lost its prepared state plan"))?;
        let basis = AggregatePrefixBasis::from_prepared(&private, window).map_err(domain_error)?;
        let initial = InitialComputationReservation::new(
            self.input
                .services
                .launcher
                .reserve_identity()
                .map_err(novarocks_query::session_outcome::governed_query_execution_error)?,
        )
        .map_err(distributed_error)?;
        let context = initial
            .connector_request_context(
                self.context.clone(),
                #[cfg(novarocks_dev_controls)]
                self.execution.test_statement_nomination(),
            )
            .map_err(distributed_error)?;
        self.initial = Some(initial);
        let turn = self.turn(&source.io);
        self.prefix_preparation = Some(self.input.activation.prepare_aggregate_prefix_source(
            OriginalAggregatePrefixPreparationRequest {
                private,
                basis,
                execution: self.execution.clone(),
                context,
                io: source.io.clone(),
                turn,
                owners: self.input.services.completion.clone(),
                capacity: self.capacity.clone(),
                requests: self.requests.clone(),
            },
        ));
        let preparation = self.prefix_preparation.as_mut().unwrap();
        preparation
            .prepare()
            .await
            .map_err(|error| write_error(source, error))?;
        preparation
            .take_assembly_in(&mut self.prefix_assembly)
            .map_err(service)?;
        Ok(())
    }

    async fn precommit_state(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        #[cfg(novarocks_dev_controls)]
        self.aggregate_recovery_control("aggregate-state-precommit")
            .await?;
        if let Some(private) = self.private_aggregate.as_ref()
            && let Some(window) = private.plan.effects.verify_before_state_write
        {
            let basis =
                AggregatePrefixBasis::from_prepared(private, window).map_err(domain_error)?;
            let original = MvRefreshPreparationOriginal::for_aggregate_prefix_recheck(
                private.clone(),
                basis,
                self.context.clone(),
                source.io.clone(),
            );
            if !matches!(
                self.receive_aggregate_reader(source, original).await?,
                MvRefreshPreparationOutput::AggregatePrefixRechecked
            ) {
                return Err(phase_service(
                    "Aggregate prefix recheck returned another operation's outcome",
                ));
            }
        }
        let session = source
            .state_session()
            .ok_or_else(|| phase_service("MV state session is absent"))?;
        self.state_write
            .as_ref()
            .ok_or_else(|| phase_service("MV state declaration is absent"))?
            .bind_publication(&session)
            .map_err(connector_error)
    }

    async fn prepare_aggregate_result(
        &mut self,
        source: &StepSource,
        snapshot: Option<i64>,
    ) -> Result<(), MvPhaseFailure> {
        #[cfg(novarocks_dev_controls)]
        if snapshot.is_some() {
            self.aggregate_recovery_control("aggregate-state-committed")
                .await?;
        }
        let private = self.private_aggregate.as_ref().cloned().ok_or_else(|| {
            phase_service("MV result continuation lost its prepared aggregate state plan")
        })?;
        let original = MvRefreshPreparationOriginal::for_aggregate_result(
            private,
            self.input.ports.clone(),
            self.attempt.clone(),
            snapshot,
            self.context.clone(),
            source.io.clone(),
        );
        let MvRefreshPreparationOutput::AggregateResult(work) =
            self.receive_aggregate_reader(source, original).await?
        else {
            return Err(phase_service(
                "MV aggregate result reader returned another operation's outcome",
            ));
        };
        match *work {
            PreparedMvRefreshWork::DataProducing { write, admitted } => {
                self.aggregate_result_verification = write.aggregate_result_verification();
                self.intent = Some(write.publication_intent().clone());
                self.data = Some(write);
                self.admitted = Some(Arc::new(admitted));
                self.kind = Some(StepPreparedKind::Data);
            }
            PreparedMvRefreshWork::MetadataOnly { write, admitted } => {
                self.intent = Some(write.publication_intent().clone());
                self.metadata = Some(write);
                self.admitted = Some(Arc::new(admitted));
                self.kind = Some(StepPreparedKind::MetadataOnly);
            }
            _ => {
                return Err(phase_service(
                    "MV state continuation lost its exact result work",
                ));
            }
        }
        Ok(())
    }

    async fn receive_aggregate_reader(
        &mut self,
        source: &StepSource,
        original: Arc<MvRefreshPreparationOriginal>,
    ) -> Result<MvRefreshPreparationOutput, MvPhaseFailure> {
        let mut turn = self.turn(&source.io);
        turn.install_preparation(original)
            .map_err(|_| phase_service("MV aggregate result preparation slot is occupied"))?;
        self.aggregate_result_turn = Some(turn);
        let turn = self.aggregate_result_turn.as_mut().unwrap();
        poll_fn(|cx| turn.poll_ready(cx))
            .await
            .map_err(|error| turn_error(source, error))?;
        if !turn
            .preparation_original()
            .take_result_in(&mut self.aggregate_result_prepared)
        {
            return Err(phase_service(
                "MV aggregate result preparation has no original outcome",
            ));
        }
        turn.retire_transferred().map_err(service)?;
        self.aggregate_result_prepared
            .take()
            .expect("original aggregate refresh reader outcome")
            .map_err(domain_error)
    }

    #[cfg(novarocks_dev_controls)]
    async fn aggregate_recovery_control(&mut self, phase: &str) -> Result<(), MvPhaseFailure> {
        if let Some(controls) = &self.input.services.controls {
            let target = self
                .product_target
                .as_ref()
                .ok_or_else(|| phase_service("Prepared MV has no target"))?;
            controls
                .recovery_async(
                    target.catalog().unwrap(),
                    target.namespace(),
                    target.name(),
                    phase,
                )
                .await
                .map_err(|error| {
                    domain_error(MvApplicationError::new(
                        MvApplicationErrorKind::Engine,
                        error,
                    ))
                })?;
        }
        Ok(())
    }

    async fn activate(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        if self.activation_started {
            return Err(phase_service("MV original activation was already started"));
        }
        self.activation_started = true;
        let planning = self
            .planning
            .as_ref()
            .ok_or_else(|| phase_service("MV activation has no retained planning pin"))?;
        let exact = self
            .exact_write
            .as_ref()
            .ok_or_else(|| phase_service("MV activation has no exact write lease"))?;
        let current = self
            .input
            .ports
            .connector_control()
            .acquire_current(&planning.binding().descriptor().instance_id)
            .map_err(connector_error)?;
        if !Arc::ptr_eq(current.binding(), planning.binding()) {
            return Err(domain_error(MvApplicationError::new(
                MvApplicationErrorKind::BindingInvalidated,
                "MV refresh connector generation changed before provider dispatch",
            )));
        }
        match self.kind {
            Some(StepPreparedKind::Data) => {
                #[cfg(novarocks_dev_controls)]
                if let Some(controls) = &self.input.services.controls {
                    let target = self
                        .product_target
                        .as_ref()
                        .ok_or_else(|| phase_service("prepared MV has no target"))?;
                    controls
                        .recovery_async(
                            target.catalog().unwrap(),
                            target.namespace(),
                            target.name(),
                            "source-prepared",
                        )
                        .await
                        .map_err(|error| {
                            domain_error(MvApplicationError::new(
                                MvApplicationErrorKind::Engine,
                                error,
                            ))
                        })?;
                }

                let query_options = crate::query::mv_write_query_options(
                    self.execution.node_query_memory_limit_bytes(),
                    self.admitted
                        .as_ref()
                        .and_then(|admitted| admitted.content_pending())
                        .map(|fence| fence.requirement().budget()),
                )
                .map_err(service)?;

                self.initial = Some(
                    InitialComputationReservation::new(
                        self.input.services.launcher.reserve_identity().map_err(
                            novarocks_query::session_outcome::governed_query_execution_error,
                        )?,
                    )
                    .map_err(distributed_error)?,
                );
                self.context = self
                    .initial
                    .as_ref()
                    .unwrap()
                    .connector_request_context(
                        self.context.clone(),
                        #[cfg(novarocks_dev_controls)]
                        self.execution.test_statement_nomination(),
                    )
                    .map_err(distributed_error)?;
                let session = self
                    .data
                    .as_ref()
                    .ok_or_else(|| phase_service("MV data activation lost its original artifact"))?
                    .begin_session_in(
                        self.context.clone(),
                        exact,
                        planning,
                        &self.input.services.connector_control,
                        self.target.as_ref().unwrap(),
                        &source.begin,
                    )
                    .await
                    .map_err(connector_error)?;
                self.session = Some(session);
                let credentials = self.initial.as_ref().unwrap().credentials();
                #[cfg(novarocks_dev_controls)]
                if self
                    .admitted
                    .as_ref()
                    .is_some_and(|admitted| admitted.content_pending().is_some())
                    && let Some(controls) = &self.input.services.controls
                {
                    let target = self
                        .product_target
                        .as_ref()
                        .expect("admitted MV refresh target");
                    *credentials
                        .content_target_early_close
                        .lock()
                        .expect("original content target grant") = controls
                        .claim_content_target_enumeration_close(
                            target.catalog().expect("admitted Iceberg catalog"),
                            target.namespace(),
                            target.name(),
                        );
                }
                credentials
                    .bind_write_production_session(self.session.as_ref().unwrap())
                    .map_err(service)?;
                self.session
                    .as_ref()
                    .unwrap()
                    .retain_computation_credentials(&credentials)
                    .map_err(connector_error)?;
                let turn = self.turn(&source.io);
                self.write = Some(self.input.activation.prepare_write_source(
                    OriginalMvWritePreparationRequest {
                        prepared: self.data.take().unwrap(),
                        target: self.target.as_ref().unwrap().clone(),
                        planning: planning.clone(),
                        execution: self.execution.clone(),
                        options: query_options,
                        context: self.context.clone(),
                        session: self.session.as_ref().unwrap().clone(),
                        io: source.io.clone(),
                        turn,
                        owners: self.input.services.completion.clone(),
                        capacity: self.capacity.clone(),
                        requests: self.requests.clone(),
                    },
                ));
                self.write
                    .as_mut()
                    .unwrap()
                    .prepare()
                    .await
                    .map_err(|e| write_error(source, e))?;
                self.write
                    .as_mut()
                    .unwrap()
                    .take_assembly_in(&mut self.assembly)
                    .map_err(service)?;
            }
            Some(StepPreparedKind::MetadataOnly) => {
                self.session = Some(
                    begin_metadata_only_connector_write_session_async_in(
                        self.metadata.as_ref().unwrap(),
                        self.context.clone(),
                        exact,
                        planning,
                        &self.input.services.connector_control,
                        &source.begin,
                    )
                    .await
                    .map_err(connector_error)?,
                );
            }
            _ => {
                return Err(phase_service(
                    "MV activation requires a prepared publication",
                ));
            }
        }
        Ok(())
    }
    async fn retire(
        &mut self,
        source: &StepSource,
        counts: novarocks_result_types::DeleteVerificationCounts,
    ) -> Result<(), MvPhaseFailure> {
        use novarocks_connector_api::connector::{
            ConnectorCatalogMutationOperation, ExternalMutationEffect, KeyedMutation,
            KeyedMutationIntent, KeyedRetirement,
        };
        use novarocks_connector_types::ConnectorMutationOperationId;
        use novarocks_mv::persistence::codec::{Marker, RetirementRecord};

        let publication = self
            .intent
            .as_ref()
            .ok_or_else(|| phase_service("MV retirement lost its original publication"))?;
        let planning = self.planning.as_ref().unwrap();
        let admitted = self
            .admitted
            .as_ref()
            .ok_or_else(|| phase_service("MV retirement lost its original management admission"))?;
        let fence = admitted
            .content_pending()
            .ok_or_else(|| phase_service("MV retirement has no exact Pending fence"))?;
        let documents = planning
            .derive_document_storage_lease()
            .map_err(connector_error)?;
        let request = crate::mv::domain::staged_create::keyed_request(
            &documents,
            publication.admission().target().clone(),
            publication.target_object_id().clone(),
            self.context.clone(),
        );
        let entrance = self.input.ports.management_entrance().map_err(service)?;
        let target = self
            .target
            .as_ref()
            .ok_or_else(|| phase_service("MV retirement lost the original storage binding"))?;
        let public = target.require_public_view().map_err(connector_error)?;
        let physical = target.identity();
        let observed =
            crate::mv::domain::lake_rebuild::reread_view_storage(&documents, request, public)
                .await
                .map_err(|error| phase_service(error.to_string()))?;
        fence.verify(&observed).map_err(service)?;
        let operation_id =
            ConnectorMutationOperationId::from_bytes(self.attempt.publication_id.to_bytes());
        let record = RetirementRecord {
            retired_publication: fence.publication().clone(),
            operation: operation_id,
            requested: i64::try_from(counts.requested())
                .map_err(|error| service(error.to_string()))?,
            matched: i64::try_from(counts.matched()).map_err(|error| service(error.to_string()))?,
            insufficient_keys: i64::try_from(counts.insufficient_keys())
                .map_err(|error| service(error.to_string()))?,
            content_fingerprint: Some(counts.fingerprint().to_le_bytes()),
        };
        let retired = novarocks_connector_types::LakePublicationId::try_from_bytes(
            record
                .retired_publication
                .as_bytes()
                .try_into()
                .map_err(|_| service("MV retirement invalid publication identity"))?,
        )
        .map_err(connector_error)?;
        let invalid_marker = Marker::Invalid {
            publication: record.retired_publication.clone(),
            retirement_record_revision: record.revision().map_err(|e| service(e.to_string()))?,
        }
        .encode()
        .map_err(|error| service(error.to_string()))?;
        let intent = KeyedMutationIntent {
            admission: publication.admission().clone(),
            expected_metadata: observed.view.metadata_version.clone(),
            expected_snapshot: observed.view.current_snapshot,
            mutation: KeyedMutation::Retirement(Box::new(KeyedRetirement {
                operation_id,
                retired_publication: retired,
                expected_root: observed.versions.binding.identity(),
                baseline_snapshot_id: fence.evidence().baseline_snapshot,
                retired_record: fence.baseline_record().clone(),
                record: record
                    .encode()
                    .map_err(|error| service(error.to_string()))?,
                invalid_marker,
            })),
        };
        let mutation = planning.derive_mutation_lease().map_err(connector_error)?;
        let admitted = Arc::get_mut(self.admitted.as_mut().unwrap())
            .ok_or_else(|| phase_service("MV retirement admission has an active borrower"))?;
        admitted
            .mark_dispatched(self.attempt.publication_id)
            .map_err(service)?;
        let call = crate::connector::mutation::dispatch_catalog_mutation_once_with_lease_async_in(
            &mutation,
            operation_id,
            ConnectorCatalogMutationOperation::KeyedDocuments { intent },
            self.context.clone(),
            &source.retirement,
        )
        .await;
        let (outcome, dispatched, finalization) = {
            let observed = source.retirement.observation();
            (
                observed
                    .validated_outcome()
                    .map(|outcome| outcome.cloned().map_err(Clone::clone)),
                observed.dispatched(),
                observed
                    .finalization_context()
                    .and_then(|context| context.as_ref().ok())
                    .cloned(),
            )
        };
        let admitted = Arc::try_unwrap(self.admitted.take().unwrap())
            .map_err(|_| phase_service("MV retirement cannot settle its original admission"))?;
        self.retirement_settled = true;
        match outcome {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            })) => {
                admitted
                    .record_terminal(EffectDisposition::KnownCommitted)
                    .map_err(service)?;
                call.map_err(connector_error)?;
                let context =
                    finalization.unwrap_or_else(|| self.context.clone().after_external_effect());
                let catalog = documents.catalog_handle().clone();
                let readiness = self
                    .input
                    .ports
                    .readiness()
                    .in_requests(self.requests.clone());
                let factory = CurrentProjectionMetadataCpu::existing_obligation(
                    self.cpu.clone(),
                    self.root.clone(),
                    self.window.clone(),
                    self.io.clone(),
                    context.clone(),
                    self.runtime.clone(),
                    self.wake.clone(),
                );
                install_published_current_projection_async_in(
                    CurrentProjectionServices {
                        entrance,
                        readiness: &readiness,
                        connector_control: self.input.ports.connector_control(),
                        metadata_cpu: &factory,
                        registration: &source.project_registration,
                    },
                    catalog,
                    ProductMvTarget::from_parts(
                        Some(physical.instance_id.as_str()),
                        &physical.namespace,
                        &physical.table,
                    ),
                    *self.attempt.publication_id.as_uuid(),
                    None,
                    context,
                    public,
                )
                .await
                .map_err(|error| {
                    domain_error(MvApplicationError::new(
                        MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                        error.to_string(),
                    ))
                })?;
                Ok(())
            }
            Some(Ok(ExternalMutationOutcome::CommitUnknown { evidence, .. })) => {
                admitted
                    .record_unknown_publication(self.attempt.publication_id, &evidence, None)
                    .map_err(service)?;
                Err(domain_error(MvApplicationError::new(
                    MvApplicationErrorKind::CommitUnknown,
                    "MV retirement result is unknown",
                )))
            }
            _ => {
                let disposition = if dispatched && outcome.is_none() {
                    EffectDisposition::CommitUnknown
                } else {
                    EffectDisposition::KnownUncommitted
                };
                admitted.record_terminal(disposition).map_err(service)?;
                call.map_err(connector_error)?;
                Err(phase_service(
                    "MV retirement has no applied original effect",
                ))
            }
        }
    }

    async fn precommit(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        if self.precommit.is_some() {
            return Err(phase_service("MV original precommit was already started"));
        }
        #[cfg(novarocks_dev_controls)]
        if self.kind == Some(StepPreparedKind::Data)
            && let Some(controls) = &self.input.services.controls
        {
            let target = self.product_target.as_ref().unwrap();
            controls
                .recovery_async(
                    target.catalog().unwrap(),
                    target.namespace(),
                    target.name(),
                    "data-prepared",
                )
                .await
                .map_err(|error| {
                    domain_error(MvApplicationError::new(
                        MvApplicationErrorKind::Engine,
                        error,
                    ))
                })?;
        }
        // Install its original receiver before any dependency recheck can suspend.
        self.precommit = Some(self.turn(&source.io));
        let factory = CurrentProjectionMetadataCpu::business(
            self.cpu.clone(),
            self.root.clone(),
            self.window.clone(),
            self.cancellation.clone(),
            self.runtime.clone(),
            self.wake.clone(),
        );
        self.admitted
            .as_ref()
            .ok_or_else(|| phase_service("MV precommit lost its original admission"))?
            .recheck_current_dependencies_async(
                self.planning.as_ref().unwrap(),
                self.target
                    .as_ref()
                    .ok_or_else(|| phase_service("MV precommit lost its storage binding"))?
                    .require_public_view()
                    .map_err(connector_error)?,
                &self.context,
                &factory,
                &source.precommit_registration,
            )
            .await
            .map_err(domain_error)?;
        let original = MvWriteActivationOriginal::new(
            MvWriteActivationRequest::PreparePublication(MvWritePreparePublicationInput {
                session: self.session.as_ref().unwrap().clone(),
                intent: self.intent.as_ref().unwrap().clone(),
                admitted: self.admitted.as_ref().unwrap().clone(),
                context: self.context.clone(),
                kind: if self.kind == Some(StepPreparedKind::Data) {
                    MvWritePublicationInputKind::Data
                } else {
                    MvWritePublicationInputKind::MetadataOnly
                },
            }),
        );
        self.precommit
            .as_mut()
            .unwrap()
            .install_activation(original)
            .map_err(|_| phase_service("MV precommit original receiver is occupied"))?;
        let turn = self.precommit.as_mut().unwrap();
        poll_fn(|cx| turn.poll_ready(cx))
            .await
            .map_err(|e| turn_error(source, e))?;
        turn.activation_original()
            .take_output_in(&mut self.precommit_result)
            .map_err(service)?;
        turn.retire_transferred().map_err(service)?;
        match self.precommit_result.as_ref().unwrap() {
            Ok(MvWriteActivationOutput::PublicationPrepared) => Ok(()),
            Ok(_) => Err(phase_service(
                "MV precommit returned another operation's output",
            )),
            Err(error) => Err(domain_error(error.clone())),
        }
    }
    async fn project(&mut self, source: &StepSource) -> Result<(), MvPhaseFailure> {
        let project = self
            .project
            .as_ref()
            .ok_or_else(|| phase_service("MV projection has no original finite context"))?;
        self.io
            .check_existing_metadata_obligation_context(&self.root, &project.context)
            .map_err(original_error)?;
        let published = self
            .published
            .as_ref()
            .ok_or_else(|| phase_service("MV projection has no received committed facts"))?;
        let snapshot_id = publication_snapshot_id(published)?;
        let original_carrier = match self
            .needed
            .as_ref()
            .and_then(|needed| needed.keyed_observation())
        {
            Some(observation)
                if observation.publication_id == self.attempt.publication_id
                    && observation.evidence.preselected_snapshot == snapshot_id
                    && matches!(
                        observation.conclusion,
                        novarocks_connector_api::connector::CommitConclusion::Committed(_)
                    ) =>
            {
                // This receipt proves the original effect, even after a
                // successor is visible. The authority below observes Current.
                None
            }
            Some(_) => {
                return Err(phase_service(
                    "MV reconciliation did not prove this original publication",
                ));
            }
            None => Some(PublishedOutput { snapshot_id }),
        };
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.input.services.controls {
            let target = self.product_target.as_ref().unwrap();
            // Both barriers still observe the actual interpreted Applied fact,
            // before any Current capture/registration/projection I/O is started.
            for phase in ["write-committed", "publication-committed"] {
                controls
                    .recovery_async(
                        target.catalog().unwrap(),
                        target.namespace(),
                        target.name(),
                        phase,
                    )
                    .await
                    .map_err(|error| {
                        domain_error(MvApplicationError::new(
                            MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                            error,
                        ))
                    })?;
            }
            controls
                .known_committed_async(
                    target.catalog().unwrap(),
                    target.namespace(),
                    target.name(),
                    &self.attempt.publication_id,
                )
                .await
                .map_err(|error| {
                    domain_error(MvApplicationError::new(
                        MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                        error,
                    ))
                })?;
        }
        let catalog = self
            .planning
            .as_ref()
            .unwrap()
            .binding()
            .catalog_handle()
            .map_err(connector_error)?
            .clone();
        let readiness = self
            .input
            .ports
            .readiness()
            .in_requests(project.requests.clone());
        let factory = CurrentProjectionMetadataCpu::existing_obligation(
            self.cpu.clone(),
            self.root.clone(),
            self.window.clone(),
            self.io.clone(),
            project.context.clone(),
            self.runtime.clone(),
            self.wake.clone(),
        );
        let entrance = self.input.ports.management_entrance().map_err(service)?;
        let target = self
            .target
            .as_ref()
            .ok_or_else(|| phase_service("MV publication lost the original storage binding"))?;
        let public = target.require_public_view().map_err(connector_error)?;
        let physical = target.identity();
        install_published_current_projection_async_in(
            CurrentProjectionServices {
                entrance,
                readiness: &readiness,
                connector_control: self.input.ports.connector_control(),
                metadata_cpu: &factory,
                registration: &source.project_registration,
            },
            catalog,
            ProductMvTarget::from_parts(
                Some(physical.instance_id.as_str()),
                &physical.namespace,
                &physical.table,
            ),
            *self.attempt.publication_id.as_uuid(),
            original_carrier,
            project.context.clone(),
            public,
        )
        .await
        .map_err(|error| {
            let mut domain = MvApplicationError::new(
                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                error.to_string(),
            );
            if let Some(cause) = error.original_failure() {
                domain = domain.with_original_failure(cause.clone());
            }
            domain_error(domain)
        })
    }
    async fn close(
        &mut self,
        source: &StepSource,
        settle_local_uncommitted: bool,
    ) -> Result<(), MvPhaseFailure> {
        // The outer Step waits for and its publication Call first. These
        // are only this Source's concrete CPU, Provider and registration tails.
        if let Some(write) = self.write.as_mut() {
            write
                .close()
                .await
                .map_err(|health| health_error(source, health))?;
        }
        if let Some(write) = self.state_write_preparation.as_mut() {
            write
                .close()
                .await
                .map_err(|health| health_error(source, health))?;
        }
        if let Some(prefix) = self.prefix_preparation.as_mut() {
            prefix
                .close()
                .await
                .map_err(|health| health_error(source, health))?;
        }
        if let Some((state, _staged)) = self.state_create.as_mut() {
            poll_fn(|cx| state.poll_closed(cx)).await;
            if let Some(health) = state.local_health_failure() {
                return Err(health_error(source, health).into());
            }
        }
        if let Some(turn) = self.aggregate_result_turn.as_mut() {
            poll_fn(|cx| turn.poll_closed(cx))
                .await
                .map_err(|health| health_error(source, health))?;
        }
        poll_fn(|cx| self.preparation.poll_closed(cx))
            .await
            .map_err(|health| health_error(source, health))?;
        if let Some(turn) = self.precommit.as_mut() {
            poll_fn(|cx| turn.poll_closed(cx))
                .await
                .map_err(|health| health_error(source, health))?;
        }
        // A failed precommit's original input still borrows the admission.
        // Retire that exact input only after the same worker/forwarder closed,
        // so the outer Step can now record its actual terminal disposition.
        let retired_precommit = self.precommit.take();
        drop(retired_precommit);
        poll_fn(|cx| source.precommit_registration.poll_capture_closed(cx)).await;
        poll_fn(|cx| source.project_registration.poll_capture_closed(cx)).await;
        poll_fn(|cx| source.io.poll_closed(cx))
            .await
            .map_err(|health| health_error(source, health))?;
        // An unpublished local attempt does not settle the lake obligation:
        // another deployment may already have dispatched its strict replay.
        if settle_local_uncommitted
            && source.io.pending_fence().is_some()
            && let Some(admitted) = self.admitted.take()
        {
            let admitted = Arc::try_unwrap(admitted).map_err(|_| {
                phase_service("MV terminal settlement still borrows its original admission")
            })?;
            let result = admitted
                .record_terminal(EffectDisposition::KnownUncommitted)
                .map_err(service);
            self.terminal_recorded = Some((EffectDisposition::KnownUncommitted, result.clone()));
            result?;
        }
        source.closed.store(true, Ordering::Release);
        Ok(())
    }
}

// No domain Future owns the only Source. A normal Pending clears no original
// receipt; a foreign unwind or an abandoned borrower is sticky health evidence.
struct PhaseCall {
    original: Arc<StepSource>,
    future: Option<PhaseFuture>,
    ready: bool,
}
struct PollGuard<'a> {
    source: &'a StepSource,
    normal: bool,
}
impl Drop for PollGuard<'_> {
    fn drop(&mut self) {
        if !self.normal {
            self.source.poisoned.store(true, Ordering::Release);
        }
    }
}
impl Future for PhaseCall {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.original.poisoned.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        let source = self.original.clone();
        let mut guard = PollGuard {
            source: &source,
            normal: false,
        };
        let poll = self
            .future
            .as_mut()
            .expect("original MV phase Future")
            .as_mut()
            .poll(cx);
        if poll.is_ready() {
            self.ready = true;
        }
        guard.normal = true;
        poll
    }
}
impl Drop for PhaseCall {
    fn drop(&mut self) {
        if !self.ready {
            self.original.poisoned.store(true, Ordering::Release);
        }
        let mut guard = PollGuard {
            source: &self.original,
            normal: false,
        };
        drop(self.future.take());
        guard.normal = true;
        self.original.active.store(false, Ordering::Release);
    }
}

pub(super) fn domain_error(error: MvApplicationError) -> MvPhaseFailure {
    let service =
        crate::query::routed_execution_service_error(crate::query::product_command_error(
            crate::mv::command::mv_application_command_error(error.clone()),
        ));
    MvPhaseFailure {
        service,
        domain: Some(error),
    }
}
fn phase_service(message: impl ToString) -> MvPhaseFailure {
    service(message).into()
}
fn connector_error(error: ConnectorError) -> MvPhaseFailure {
    domain_error(MvApplicationError::from_connector(
        MvApplicationErrorKind::Engine,
        error,
    ))
}
fn turn_error(source: &StepSource, error: MvTurnFailure) -> MvPhaseFailure {
    match error {
        MvTurnFailure::Admission(error) => original_error(error).into(),
        MvTurnFailure::Cpu(error) => {
            QueryServiceError::from_execution_failure((*error).clone()).into()
        }
        MvTurnFailure::Health(health) => health_error(source, health).into(),
    }
}
fn health_error(source: &StepSource, health: StatementBackendHealthFailure) -> QueryServiceError {
    source.retain_health(health);
    service("MV original local exit is unproven")
}
fn write_error(source: &StepSource, error: MvWritePreparationFailure) -> MvPhaseFailure {
    match error {
        MvWritePreparationFailure::Domain(error) => domain_error(error),
        MvWritePreparationFailure::Turn(error) => turn_error(source, error),
        MvWritePreparationFailure::Provider(error) => match error.into_original_cause() {
            Ok(cause) => QueryServiceError::from_failure_cause(cause).into(),
            Err(crate::query_execution::provider_read_facts::ProviderReadError::ActualExit(
                health,
            )) => health_error(source, health).into(),
            Err(crate::query_execution::provider_read_facts::ProviderReadError::Contract(
                message,
            )) => phase_service(message),
            Err(_) => unreachable!("typed Provider source was received above"),
        },
        MvWritePreparationFailure::Statistics(error) => connector_error(error.error),
        MvWritePreparationFailure::Health(health) => health_error(source, health).into(),
    }
}

fn distributed_error(
    error: crate::query_execution::contract::DistributedQueryError,
) -> QueryServiceError {
    if let Some(cause) = std::error::Error::source(&error)
        .and_then(|source| source.downcast_ref::<novarocks_failure_types::SharedFailureCause>())
    {
        return QueryServiceError::from_failure_cause(cause.clone())
            .with_compile_control(error.compile_control_error());
    }
    crate::query::routed_execution_service_error(crate::query::routed_distributed_query_failure(
        error,
    ))
}

fn require_applied_receipt(needed: &ConnectorWriteNeededReady) -> Result<(), MvPhaseFailure> {
    if needed.effect() != ExternalMutationEffect::Applied {
        return Err(phase_service(
            "MV publication did not apply its declared document set",
        ));
    }
    Ok(())
}

fn publication_facts_from_interpreted(
    interpreted: Result<novarocks_mv::publication::MvRefreshCommittedFacts, String>,
) -> Result<MvRefreshPublicationFinalizationFacts, MvPhaseFailure> {
    let committed = interpreted.map_err(|message| {
        domain_error(MvApplicationError::new(
            MvApplicationErrorKind::KnownCommittedFinalizeFailed,
            message,
        ))
    })?;
    MvRefreshPublicationFinalizationFacts::try_new(
        committed.intent().clone(),
        committed.committed_version().clone(),
    )
    .map_err(|message| {
        domain_error(MvApplicationError::new(
            MvApplicationErrorKind::KnownCommittedFinalizeFailed,
            message,
        ))
    })
}

fn publication_snapshot_id(
    published: &MvRefreshPublicationFinalizationFacts,
) -> Result<i64, MvPhaseFailure> {
    published
        .publication_version()
        .snapshot_id()
        .ok_or_else(|| phase_service("MV committed receipt has no exact snapshot"))
}

#[cfg(test)]
mod receipt_migration_tests {
    use super::super::publication_migration_tests::*;
    use super::*;
    use crate::query_execution::write_session::tests as write_session_tests;
    use novarocks_connector_api::connector::ConnectorWriteReceipt;
    use novarocks_connector_types::ConnectorCommittedVersion;
    use novarocks_mv::publication::MvRefreshCommittedFacts;

    #[test]
    fn a_first_refresh_commits_exactly_once_through_its_write_session() {
        let (fixture, publication) = publication_after_actual_call(
            published_outcome(7),
            1,
            7,
            vec![(sole_target(), write_session_tests::commit_fragment_bytes())],
        );
        publication.select(None).unwrap();
        let needed = publication.committed_needed().unwrap();
        assert_eq!(needed.effect(), ExternalMutationEffect::Applied);
        assert_eq!(needed.receipt().resulting_row_count(), Some(7));
        require_applied_receipt(needed).unwrap();
        let facts = publication_facts_from_interpreted(
            MvRefreshCommittedFacts::from_write_receipt(publication_intent(), needed.receipt()),
        )
        .unwrap();
        assert_eq!(facts.publication_version().snapshot_id(), Some(42));
        assert_eq!(fixture.session.finish_invocations(), 1);
        assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    }
    #[test]
    fn an_empty_first_refresh_still_reaches_its_publication_commit() {
        let (fixture, publication) =
            publication_after_actual_call(published_outcome(0), 1, 0, Vec::new());
        let needed = publication.committed_needed().unwrap();
        assert_eq!(needed.effect(), ExternalMutationEffect::Applied);
        require_applied_receipt(needed).unwrap();
        publication_facts_from_interpreted(MvRefreshCommittedFacts::from_write_receipt(
            publication_intent(),
            needed.receipt(),
        ))
        .unwrap();
        assert_eq!(fixture.session.finish_invocations(), 1);
    }
    #[test]
    fn an_incremental_refresh_commits_every_branch_once_through_its_write_session() {
        let (fixture, publication) = publication_after_actual_call(
            published_outcome(7),
            2,
            7,
            vec![
                (ordinal(0), write_session_tests::commit_fragment_bytes()),
                (ordinal(1), write_session_tests::commit_fragment_bytes()),
            ],
        );
        let needed = publication.committed_needed().unwrap();
        assert_eq!(needed.effect(), ExternalMutationEffect::Applied);
        assert_eq!(needed.receipt().resulting_row_count(), Some(7));
        require_applied_receipt(needed).unwrap();
        publication_facts_from_interpreted(MvRefreshCommittedFacts::from_write_receipt(
            publication_intent(),
            needed.receipt(),
        ))
        .unwrap();
        assert_eq!(fixture.session.finish_invocations(), 1);
        assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    }
    #[test]
    fn an_empty_append_refresh_retains_noop_but_cannot_cross_the_applied_barrier() {
        let (fixture, publication) =
            publication_after_actual_call(skipped_publication_outcome(), 1, 0, Vec::new());
        let needed = publication.committed_needed().unwrap();
        assert_eq!(needed.effect(), ExternalMutationEffect::NoOp);
        assert!(needed.receipt().resulting_row_count().is_none());
        let refusal = require_applied_receipt(needed).unwrap_err();
        assert!(refusal.domain.is_none());
        let error =
            MvRefreshCommittedFacts::from_write_receipt(publication_intent(), needed.receipt())
                .unwrap_err();
        assert!(
            error.contains("without resulting row-count fact"),
            "unexpected interpretation failure: {error}"
        );
        assert_eq!(
            publication.disposition(),
            Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
        );
        assert_eq!(
            publication.received_committed_effect(),
            Some(ExternalMutationEffect::NoOp)
        );
        assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    }
    #[test]
    fn actual_applied_receipt_validation_failure_keeps_committed_fact() {
        // The original two valid generic Provider receipts reach their real
        // MV-specific refusal cuts: interpretation and later projection gate.
        for (snapshot, rows) in [(Some(42), None), (None, Some(0))] {
            let receipt = ConnectorWriteReceipt::try_new_with_committed_facts(
                bytes::Bytes::from_static(b"mv-committed-receipt"),
                ConnectorCommittedVersion::try_new(
                    bytes::Bytes::from_static(b"mv-committed-version"),
                    snapshot,
                )
                .unwrap(),
                rows,
            )
            .unwrap();
            let outcome = ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                receipt,
                finalization:
                    novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            };
            let (fixture, publication) = publication_after_actual_call(outcome, 1, 0, Vec::new());
            let needed = publication.committed_needed().unwrap();
            require_applied_receipt(needed).unwrap();
            let interpreted =
                MvRefreshCommittedFacts::from_write_receipt(publication_intent(), needed.receipt());
            let failure = match publication_facts_from_interpreted(interpreted) {
                Err(failure) => failure,
                Ok(facts) => publication_snapshot_id(&facts)
                    .expect_err("the real projection cut requires the exact snapshot"),
            };
            let terminal = super::super::product_failure(
                super::super::provider_error(failure.service, Some(&publication))
                    .into_product_error(),
            )
            .domain
            .unwrap();
            assert_eq!(
                terminal.kind(),
                MvApplicationErrorKind::KnownCommittedFinalizeFailed
            );
            assert_eq!(
                publication.received_committed_effect(),
                Some(ExternalMutationEffect::Applied)
            );
            assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
        }
    }
    #[test]
    fn actual_noop_does_not_gain_a_committed_mv_fact() {
        let (fixture, publication) =
            publication_after_actual_call(skipped_publication_outcome(), 1, 0, Vec::new());
        let needed = publication.committed_needed().unwrap();
        let failure = require_applied_receipt(needed).unwrap_err();
        assert!(failure.domain.is_none());
        assert_eq!(
            super::super::provider_error(failure.service, Some(&publication)).kind(),
            novarocks_mv::ports::MvProviderFailureKind::KnownUncommitted
        );
        assert_eq!(
            publication.received_committed_effect(),
            Some(ExternalMutationEffect::NoOp)
        );
        assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    }
}
