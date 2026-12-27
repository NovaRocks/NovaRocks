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

//! Coordinator-owned execution adapter for current-process ANALYZE attempts.
//!
//! Core owns the connector-neutral statistics program and its one-shot
//! prepare/finish boundary.  This adapter owns the only mapping step:
//! it encodes the sealed prepared view before returning the resulting request
//! to the carrier-neutral query-execution service.

use arrow::datatypes::FieldRef;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::publication::{
    StatisticsAttemptError as CoreStatisticsAttemptError, StatisticsFailure,
    StatisticsPublicationFact, StatisticsPublicationOutcome,
};

use crate::statistics::application::{
    StatisticsApplicationError, StatisticsAttemptRequest, StatisticsColumnIntent,
};
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext, ExternalMutationFinalization,
    ExternalMutationOutcome, StatisticsCollectionStartRequest,
};
use novarocks_connector_types::ConnectorMutationOperationId;
use novarocks_connector_types::StatisticsColumnSelection;

/// Exact Coordinator composition leaves retained by the original ANALYZE action.
/// The same capture supplies the binding, data version and schema to collection.
#[derive(Clone)]
pub struct StatisticsAttemptExecutorPorts {
    constant_policy: novarocks_functions::ConstantValidation,
    static_plan_carrier: novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
    launcher: Arc<dyn LogicalExecutionLauncher>,
    completion: CompletionFactOwners,
    execution_runtime: (
        crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
        crate::rpc::data_runtime::CoordinatorDataRuntime,
    ),
    function_catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    runtime: tokio::runtime::Handle,
}

impl StatisticsAttemptExecutorPorts {
    pub(crate) fn new(
        launcher: Arc<dyn LogicalExecutionLauncher>,
        completion: CompletionFactOwners,
        execution_runtime: (
            crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
            crate::rpc::data_runtime::CoordinatorDataRuntime,
        ),
        function_catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
        runtime: tokio::runtime::Handle,
        constant_policy: novarocks_functions::ConstantValidation,
        static_plan_carrier: novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Self {
        Self {
            constant_policy,
            static_plan_carrier,
            launcher,
            completion,
            execution_runtime,
            function_catalog,
            sealed_functions,
            runtime,
        }
    }
}

pub(super) fn resolve_columns(
    request: &StatisticsAttemptRequest,
    bound_columns: &[FieldRef],
) -> Result<Vec<FieldRef>, StatisticsApplicationError> {
    match &request.columns {
        StatisticsColumnIntent::AllColumns => Ok(bound_columns.to_vec()),
        StatisticsColumnIntent::Explicit(requested_columns) => {
            if requested_columns.is_empty() {
                return Err(StatisticsApplicationError::invalid_analyze_property(
                    "ANALYZE columns must not be empty",
                ));
            }
            // Report ambiguity only for a requested name, in request order.
            let mut by_name = HashMap::with_capacity(bound_columns.len());
            for field in bound_columns {
                by_name
                    .entry(field.name().to_ascii_lowercase())
                    .and_modify(|entry| *entry = None)
                    .or_insert(Some(field));
            }
            let mut selected = HashSet::with_capacity(requested_columns.len());
            let mut resolved = Vec::with_capacity(requested_columns.len());
            for requested in requested_columns {
                let Some(&column) = by_name.get(&requested.to_ascii_lowercase()) else {
                    return Err(StatisticsApplicationError::invalid_analyze_property(
                        format!(
                            "ANALYZE requested column '{requested}' does not exist on the captured table"
                        ),
                    ));
                };
                let Some(column) = column else {
                    return Err(StatisticsApplicationError::invalid_analyze_property(
                        format!(
                            "ANALYZE requested column '{requested}' matches multiple captured table columns"
                        ),
                    ));
                };
                if !selected.insert(column.name()) {
                    return Err(StatisticsApplicationError::invalid_analyze_property(
                        format!("ANALYZE requested column '{requested}' is duplicated"),
                    ));
                }
                resolved.push(column.clone());
            }
            Ok(resolved)
        }
    }
}

fn operation_id(request: &StatisticsAttemptRequest) -> ConnectorMutationOperationId {
    ConnectorMutationOperationId::from_bytes(request.operation_id.to_bytes())
}

use crate::query::statement_computation::{StatementComputation, StatementTail};
use crate::query_execution::{
    completion_facts::{CompletionFactOwners, CoordinatorCompletionCustody},
    internal_consumer::decoded::ReadyStatisticsComputation,
    logical_execution::{
        InitialComputationCredentials, InitialComputationReservation, LogicalExecutionLauncher,
    },
    maintenance::io_admission::MetadataIoAdmission,
    statistics::preparation::{
        PreparedStatisticsComputationAssembly, StatisticsComputationPlanningServices,
        StatisticsPreparationCells, StatisticsPreparationFailure, StatisticsPreparationJob,
        StatisticsPreparationOutcome, prepare_statistics_computation_in,
    },
};
use novarocks_connector_api::connector::{
    AsyncStatisticsCollectionSession, ConnectorControlPlanningPin, ConnectorStatisticsSession,
    StatisticsArtifactDraft, StatisticsCpuPort, StatisticsPublicationClose,
    StatisticsPublicationReady,
};
use novarocks_connector_types::LakePublicationDisposition;
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::StatementBackendHealthFailure,
    cancellation::QueryCancellationView,
    session_control::GovernedActionContext,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

type PhaseFuture = Pin<Box<dyn Future<Output = Result<(), CoreStatisticsAttemptError>> + Send>>;
type CloseFuture = Pin<Box<dyn Future<Output = Result<(), StatementBackendHealthFailure>> + Send>>;
#[derive(Debug, Default)]
struct StatisticsWake(futures::task::AtomicWaker);
impl crate::wake::StatusIntakeWake for StatisticsWake {
    fn wake(&self) {
        self.0.wake();
    }
}
#[derive(Default)]
struct SessionSlot {
    session: Option<Box<dyn AsyncStatisticsCollectionSession>>,
    program: Option<crate::query_execution::statistics::StatisticsCollectionProgram>,
    artifacts: Option<Vec<StatisticsArtifactDraft>>,
    // This is the actual decoder's statement retention, not a P1 alias.
    ready: Option<ReadyStatisticsComputation>,
    publication: Option<StatisticsPublicationReady>,
    close: Option<StatisticsPublicationClose>,
    close_failure: Option<novarocks_connector_types::ConnectorError>,
    binding_failure: Option<StatisticsApplicationError>,
    connector_failure: Option<novarocks_connector_types::ConnectorError>,
}
#[derive(Default)]
struct PlanSlot {
    custody: crate::query_execution::statistics::preparation::StatisticsPreparationCustody,
    job: Option<StatisticsPreparationJob>,
    outcome: Option<StatisticsPreparationOutcome>,
    failure: Option<StatisticsPreparationFailure>,
}

pub(crate) struct CoordinatorStatisticsAttemptExecutor {
    ports: StatisticsAttemptExecutorPorts,
}
impl CoordinatorStatisticsAttemptExecutor {
    pub(crate) fn new(ports: StatisticsAttemptExecutorPorts) -> Self {
        Self { ports }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ActionPhase {
    Begin,
    AdmitCollection,
    PreparePlan,
    Collect,
    Publish,
    Finished,
}
struct StatisticsState {
    ports: StatisticsAttemptExecutorPorts,
    root: StatementContext,
    execution: QueryExecutionContext,
    context: ConnectorRequestContext,
    // The factory borrows only a Weak. This same Arc crosses Action ->
    // residual and remains live until the original tail actually exits.
    credentials: Arc<InitialComputationCredentials>,
    business_result: Option<
        Result<super::publication::StatisticsPublicationOutcome, CoreStatisticsAttemptError>,
    >,
    captured_binding: Option<super::application::StatisticsAttemptBinding>,
    cleanup_failure: Option<super::publication::StatisticsPublicationFailure>,
    relation: crate::query_execution::statistics::StatisticsRelationIdentity,
    request: Option<StatisticsAttemptRequest>,
    planning_pin: Option<ConnectorControlPlanningPin>,
    statistics_session: Option<ConnectorStatisticsSession>,
    cpu: Arc<dyn StatisticsCpuPort>,
    io: Arc<MetadataIoAdmission>,
    wake: Arc<StatisticsWake>,
    session: Arc<tokio::sync::Mutex<SessionSlot>>,
    plan: Arc<tokio::sync::Mutex<PlanSlot>>,
    connector: Arc<CoordinatorCompletionCustody>,
    phase: ActionPhase,
    pending: Option<PhaseFuture>,
    close: Option<CloseFuture>,
    close_done: bool,
    io_pending: bool,
    cleanup_observed: bool,
    computation: StatementComputation<PreparedStatisticsComputationAssembly>,
    backend_tail: Option<StatementTail>,
    selected: bool,
    disposition: Option<LakePublicationDisposition>,
    failure: Option<CoreStatisticsAttemptError>,
    health: Option<StatementBackendHealthFailure>,
    // Keep an exited ordinary I/O refusal without changing the selected statement.
    io_close_failure: Option<StatementError>,
}
fn service_error(error: impl ToString) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, error.to_string())
}
fn failure(error: impl ToString) -> CoreStatisticsAttemptError {
    CoordinatorStatisticsAttemptExecutor::failure(error.to_string())
}

impl Drop for StatisticsState {
    fn drop(&mut self) {
        // A refused start or notification unwind still closes the same
        // collector before releasing this final stable domain custody.
        let _ = self.credentials.seal_for_terminal();
    }
}
impl StatisticsState {
    fn finish_business(
        &mut self,
        result: Result<
            super::publication::StatisticsPublicationOutcome,
            CoreStatisticsAttemptError,
        >,
    ) -> Result<(), QueryServiceError> {
        if self.business_result.is_none() {
            self.business_result = Some(result);
            Ok(())
        } else {
            Err(service_error(
                "statistics statement result was already selected",
            ))
        }
    }
    fn seal_credentials(&mut self) {
        if let Err(error) = self.credentials.seal_for_terminal() {
            // Keep this original ordinary failure without rewriting an already
            // selected publication or pretending that actual exit failed.
            self.failure.get_or_insert_with(|| failure(error));
        }
    }
    fn retain_health(&mut self, error: StatementBackendHealthFailure) -> QueryServiceError {
        let projection = service_error(error.detail());
        self.health.get_or_insert(error);
        projection
    }
    fn poll_business(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        self.wake.0.register(cx.waker());
        if let Err(error) = self.root.check() {
            self.failure
                .get_or_insert_with(|| CoordinatorStatisticsAttemptExecutor::scope_error(error));
        }
        if let Some(original) = owner.execution_owner_slot().as_ref()
            && let Err(error) = self.io.poll_progress(original, cx)
        {
            self.failure
                .get_or_insert_with(|| CoordinatorStatisticsAttemptExecutor::scope_error(error));
        }
        if let Some(future) = self.pending.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => {
                    self.failure.get_or_insert(e);
                }
                Poll::Ready(Ok(())) => {}
            }
            drop(self.pending.take());
            match self.phase {
                ActionPhase::Begin => self.phase = ActionPhase::AdmitCollection,
                ActionPhase::PreparePlan => self.phase = ActionPhase::Collect,
                ActionPhase::Publish => self.phase = ActionPhase::Finished,
                _ => {}
            }
        }
        let has_publication = self.phase == ActionPhase::Finished
            && self
                .session
                .try_lock()
                .map_err(service_error)?
                .publication
                .is_some();
        if !has_publication && let Some(error) = self.failure.take() {
            self.finish_business(Err(error))?;
            self.selected = true;
            self.phase = ActionPhase::Finished;
            return Poll::Ready(Ok(()));
        }
        match self.phase {
            ActionPhase::Begin => {
                self.pending = Some(Box::pin(begin_session(
                    self.session.clone(),
                    self.request.take().unwrap(),
                    self.statistics_session.take().unwrap(),
                    self.context.clone(),
                    self.cpu.clone(),
                    self.captured_binding.take().ok_or_else(|| {
                        service_error("ANALYZE lost its original captured binding")
                    })?,
                )));
            }
            ActionPhase::AdmitCollection => {
                let empty = {
                    self.session
                        .try_lock()
                        .map_err(service_error)?
                        .program
                        .is_none()
                };
                if empty {
                    self.phase = ActionPhase::Publish;
                } else {
                    let work = owner
                        .execution_owner_slot()
                        .as_ref()
                        .ok_or_else(|| service_error("missing statistics Root"))?;
                    std::task::ready!(self.computation.poll_admit(&self.io, work, cx))?;
                    let capacity = self.computation.capacity().unwrap().clone();
                    let scope = capacity.scope().clone();
                    // The actual collection Stage, not its retired preparation parent.
                    let cancellation = QueryCancellationView::governed(scope.cancellation(), None);
                    let mut execution = QueryExecutionContext::new(
                        self.execution.role(),
                        Arc::clone(self.execution.workers()),
                        self.execution.deadline(),
                        cancellation.clone(),
                        self.execution.optimizer_settings().clone(),
                        self.execution.sql_semantics().clone(),
                    )
                    .with_rule_statistics_of(&self.execution)
                    .with_result_capacity(capacity)
                    .map_err(service_error)?;
                    #[cfg(novarocks_dev_controls)]
                    if let Some(nomination) = self.execution.test_statement_nomination() {
                        execution = execution
                            .with_test_statement_nomination(nomination.clone())
                            .map_err(service_error)?;
                    }
                    let context =
                        novarocks_query::preparation::request::query_connector_request_context(
                            self.context.deadline(),
                            cancellation,
                            self.context.identity().clone(),
                        )
                        .map_err(service_error)?
                        .with_publication_from(&self.context)
                        .map_err(service_error)?
                        .with_io_admission(self.io.clone());
                    let program = self
                        .session
                        .try_lock()
                        .map_err(service_error)?
                        .program
                        .take()
                        .unwrap();
                    let identity = self.relation.clone();
                    let context = self
                        .computation
                        .preparation_connector_context(
                            context,
                            #[cfg(novarocks_dev_controls)]
                            execution.test_statement_nomination(),
                        )
                        .map_err(service_error)?;
                    self.pending = Some(Box::pin(prepare_plan(
                        self.plan.clone(),
                        self.connector.clone(),
                        self.ports.clone(),
                        self.execution.cancellation().clone(),
                        execution,
                        context,
                        identity,
                        program,
                        self.planning_pin.take().unwrap(),
                        scope,
                        self.wake.clone(),
                    )));
                    self.phase = ActionPhase::PreparePlan;
                }
            }
            ActionPhase::Collect => {
                let outcome = self.plan.try_lock().map_err(service_error)?.outcome.take();
                if let Some(outcome) = outcome {
                    let assembly = match outcome {
                        Ok(assembly) => assembly,
                        Err(original) => {
                            let projected = preparation_failure(&original);
                            self.plan.try_lock().map_err(service_error)?.failure = Some(original);
                            return self.fail(projected, cx);
                        }
                    };
                    self.computation.install_assembly(assembly)?;
                }
                std::task::ready!(self.computation.poll_ready(
                    &self.ports.execution_runtime.0,
                    &self.io,
                    owner,
                    cx
                ))?;
                std::task::ready!(self.computation.poll_ready_local_exit(cx))
                    .map_err(|error| self.retain_health(error))?;
                let ready = self
                    .computation
                    .take_ready()
                    .ok_or_else(|| service_error("statistics has no exact Ready"))?;
                {
                    let mut session = self.session.try_lock().map_err(service_error)?;
                    let mut ready = ready;
                    session.artifacts = Some(std::mem::take(&mut ready.artifacts));
                    session.ready = Some(ready);
                }
                self.computation
                    .release_result_aliases()
                    .map_err(|error| self.retain_health(error))?;
                self.backend_tail = Some(
                    self.computation
                        .take_tail()
                        .map_err(|error| self.retain_health(error))?,
                );
                self.phase = ActionPhase::Publish;
            }
            ActionPhase::Publish => {
                self.pending = Some(Box::pin(publish_session(
                    self.session.clone(),
                    self.context.clone(),
                    self.backend_tail
                        .as_ref()
                        .and_then(|tail| tail.supervision_observation()),
                )));
            }
            ActionPhase::Finished => {
                if !self.selected {
                    let outcome = {
                        let original = self.session.try_lock().map_err(service_error)?;
                        let ready = original
                            .publication
                            .as_ref()
                            .ok_or_else(|| service_error("statistics NeededReady is absent"))?;
                        CoordinatorStatisticsAttemptExecutor::publication_ready_outcome(ready)
                    };
                    self.disposition = match outcome.fact() {
                        StatisticsPublicationFact::KnownCommitted => {
                            Some(LakePublicationDisposition::KnownCommitted)
                        }
                        StatisticsPublicationFact::KnownUncommitted => {
                            Some(LakePublicationDisposition::KnownUncommitted)
                        }
                        StatisticsPublicationFact::CommitUnknown => {
                            Some(LakePublicationDisposition::CommitUnknown)
                        }
                        _ => None,
                    };
                    self.finish_business(Ok(outcome))?;
                    self.selected = true;
                }
                return Poll::Ready(Ok(()));
            }
            ActionPhase::PreparePlan => unreachable!("preparation retains its original future"),
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    fn fail(
        &mut self,
        error: CoreStatisticsAttemptError,
        cx: &Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        self.failure = Some(error);
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.wake.0.register(cx.waker());
        if let Some(health) = &self.health {
            return Poll::Ready(Err(health.clone()));
        }
        if let Err(error) = self.io.poll_continuing(cx) {
            self.io_close_failure.get_or_insert(error);
        }
        if let Some(future) = self.pending.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    self.failure.get_or_insert(error);
                }
                Poll::Ready(Ok(())) => {}
            }
            drop(self.pending.take());
        }
        if self.close.is_none() && !self.close_done {
            self.seal_credentials();
            self.close = Some(Box::pin(close_session(
                self.session.clone(),
                self.plan.clone(),
                self.connector.clone(),
                self.context.clone(),
                self.cpu.clone(),
            )));
        }
        if !self.close_done {
            match self.close.as_mut().unwrap().as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    self.health = Some(error.clone());
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(Ok(())) => {
                    self.close_done = true;
                    drop(self.close.take());
                }
            }
        }
        let remote = if let Some(tail) = self.backend_tail.as_mut() {
            tail.poll_exit(cx)
        } else {
            self.computation.poll_actual_exit(cx)
        };
        let io = self.io.poll_actual_quiescent_continuing(cx);
        self.io_pending = io.is_pending();
        std::task::ready!(remote)?;
        let observed = std::task::ready!(io)?;
        if let Some(failure) = observed.into_ordinary_failure() {
            // Business was already selected. Its retained admission diagnostic
            // is independent of the positive physical-exit observation.
            self.io_close_failure.get_or_insert(failure);
        }
        let Ok(original) = self.session.try_lock() else {
            return Poll::Pending;
        };
        if !self.cleanup_observed {
            if let Some(StatisticsPublicationClose::Observed { outcome, .. }) = &original.close {
                let cleanup = match outcome {
                    ExternalMutationOutcome::KnownCommitted { cleanup, .. }
                    | ExternalMutationOutcome::KnownUncommitted { cleanup, .. } => Some(cleanup),
                    ExternalMutationOutcome::CommitUnknown { .. } => None,
                };
                if let Some(failure) =
                    cleanup.and_then(CoordinatorStatisticsAttemptExecutor::finalization_failure)
                {
                    self.cleanup_failure.get_or_insert(failure);
                }
            }
            self.cleanup_observed = true;
        }
        if original.session.is_some()
            && !matches!(
                original.close,
                Some(StatisticsPublicationClose::Observed {
                    owned_objects_disposed: true,
                    ..
                })
            )
        {
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }
}
fn preparation_failure(original: &StatisticsPreparationFailure) -> CoreStatisticsAttemptError {
    let error = match original {
        StatisticsPreparationFailure::Cpu(input) => {
            QueryServiceError::from_execution_failure(input.as_ref().clone())
        }
        StatisticsPreparationFailure::Domain(error) => {
            QueryServiceError::from_execution_failure(error.clone().into_execution_failure_input())
                .with_compile_control(error.compile_control_error())
        }
    };
    CoreStatisticsAttemptError::Failed(StatisticsFailure { error })
}
fn health(
    message: &'static str,
    cause: Arc<dyn std::error::Error + Send + Sync>,
) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(message, cause)
}
impl CoordinatorStatisticsAttemptExecutor {
    fn failure(message: impl Into<String>) -> CoreStatisticsAttemptError {
        CoreStatisticsAttemptError::Failed(StatisticsFailure {
            error: service_error(Into::<String>::into(message)),
        })
    }

    fn scope_error(error: StatementError) -> CoreStatisticsAttemptError {
        let cancelled = matches!(error, StatementError::Cancelled(_));
        let failure = StatisticsFailure {
            error: QueryServiceError::from_compile_control(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::from_static_detail(
                        error,
                        "statistics original workload refused progress",
                    ),
                ),
            ),
        };
        if cancelled {
            CoreStatisticsAttemptError::Cancelled(failure)
        } else {
            CoreStatisticsAttemptError::Failed(failure)
        }
    }
    fn application_error_ref(error: &StatisticsApplicationError) -> CoreStatisticsAttemptError {
        let failure = StatisticsFailure {
            error: error.to_query_service_error(),
        };
        if error.target_binding_failure().is_some() {
            CoreStatisticsAttemptError::Stale(failure)
        } else {
            CoreStatisticsAttemptError::Failed(failure)
        }
    }

    #[cfg(test)]
    fn publication_outcome(outcome: ExternalMutationOutcome<()>) -> StatisticsPublicationOutcome {
        Self::publication_outcome_ref(&outcome)
    }
    fn publication_failure(
        error: &novarocks_connector_api::connector::ConnectorMutationFailure,
    ) -> super::publication::StatisticsPublicationFailure {
        use novarocks_failure_types::FailureProjection;
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
        let mut compile_control = None;
        while let Some(cause) = current {
            if let Some(control) =
                cause.downcast_ref::<novarocks_scalar_types::CompileControlError>()
            {
                compile_control = Some(control.provenance());
                break;
            }
            current = cause.source();
        }
        let observation = super::publication::StatisticsPublicationFailure::capture(
            error.failure_fact(),
            compile_control,
            error,
        );
        // Reuse the already captured bounded local detail. No second Connector
        // formatting or source traversal is performed for logging.
        tracing::debug!(
            fact = ?observation.fact(),
            compile_control = ?observation.compile_control(),
            diagnostic = observation.local_diagnostic(),
            "Statistics original publication failed",
        );
        observation
    }
    fn finalization_failure(
        value: &ExternalMutationFinalization,
    ) -> Option<super::publication::StatisticsPublicationFailure> {
        match value {
            ExternalMutationFinalization::Complete => None,
            ExternalMutationFinalization::Failed(error) => Some(Self::publication_failure(error)),
        }
    }

    fn publication_ready_outcome(
        ready: &StatisticsPublicationReady,
    ) -> StatisticsPublicationOutcome {
        match ready {
            StatisticsPublicationReady::Committed {
                effect,
                finalization,
            } => Self::completed_publication(*effect, finalization, None),
            StatisticsPublicationReady::Settled(outcome) => Self::publication_outcome_ref(outcome),
        }
    }
    fn completed_publication(
        effect: novarocks_connector_api::connector::ExternalMutationEffect,
        finalization: &ExternalMutationFinalization,
        cleanup: Option<&ExternalMutationFinalization>,
    ) -> StatisticsPublicationOutcome {
        let finalization_failure = Self::finalization_failure(finalization);
        let cleanup_failure = cleanup.and_then(Self::finalization_failure);
        match effect {
            novarocks_connector_api::connector::ExternalMutationEffect::Applied => {
                StatisticsPublicationOutcome::KnownCommitted {
                    finalization_failure,
                    cleanup_failure,
                }
            }
            novarocks_connector_api::connector::ExternalMutationEffect::NoOp => {
                StatisticsPublicationOutcome::NoOp {
                    finalization_failure,
                    cleanup_failure,
                }
            }
        }
    }
    fn publication_outcome_ref(
        outcome: &ExternalMutationOutcome<()>,
    ) -> StatisticsPublicationOutcome {
        match outcome {
            ExternalMutationOutcome::KnownCommitted {
                effect,
                finalization,
                cleanup,
                ..
            } => Self::completed_publication(*effect, finalization, Some(cleanup)),
            ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
                StatisticsPublicationOutcome::KnownUncommitted {
                    failure: Self::publication_failure(failure),
                    cleanup_failure: Self::finalization_failure(cleanup),
                }
            }
            ExternalMutationOutcome::CommitUnknown { failure, .. } => {
                StatisticsPublicationOutcome::CommitUnknown {
                    failure: Self::publication_failure(failure),
                }
            }
        }
    }
}

async fn begin_session(
    slot: Arc<tokio::sync::Mutex<SessionSlot>>,
    request: StatisticsAttemptRequest,
    statistics_session: ConnectorStatisticsSession,
    context: ConnectorRequestContext,
    cpu: Arc<dyn StatisticsCpuPort>,
    binding: super::application::StatisticsAttemptBinding,
) -> Result<(), CoreStatisticsAttemptError> {
    // This stable slot remains owned by Action/Residual if its waiter unwinds.
    let mut original = slot.lock().await;
    let selection = match &request.columns {
        StatisticsColumnIntent::AllColumns => StatisticsColumnSelection::Default,
        StatisticsColumnIntent::Explicit(_) => {
            let columns = match resolve_columns(&request, &binding.sql_columns) {
                Ok(columns) => columns,
                Err(error) => {
                    let projected =
                        CoordinatorStatisticsAttemptExecutor::application_error_ref(&error);
                    original.binding_failure = Some(error);
                    return Err(projected);
                }
            };
            StatisticsColumnSelection::explicit(
                columns
                    .into_iter()
                    .map(|column| Arc::from(column.name().as_str()))
                    .collect(),
            )
            .map_err(failure)?
        }
    };
    let start = match statistics_session
        .begin_collection_async(
            StatisticsCollectionStartRequest {
                operation_id: operation_id(&request),
                table: binding.table,
                data_version: binding.data_version,
                selection,
                context,
            },
            cpu,
        )
        .await
    {
        Ok(start) => start,
        Err(error) => {
            let projected = failure(&error);
            original.connector_failure = Some(error);
            return Err(projected);
        }
    };
    let (table, _, ordinal, required, session) = start.into_parts();
    original.session = Some(session);
    if required.is_empty() {
        original.artifacts = Some(Vec::new());
    } else {
        original.program = Some(
            crate::query_execution::statistics::StatisticsCollectionProgram::try_new(
                table, ordinal, required,
            )
            .map_err(failure)?,
        );
    }
    Ok(())
}
#[expect(
    clippy::too_many_arguments,
    reason = "the statement times planning while the stage execution runs it"
)]
async fn prepare_plan(
    slot: Arc<tokio::sync::Mutex<PlanSlot>>,
    connector: Arc<CoordinatorCompletionCustody>,
    ports: StatisticsAttemptExecutorPorts,
    statement: QueryCancellationView,
    execution: QueryExecutionContext,
    context: ConnectorRequestContext,
    identity: crate::query_execution::statistics::StatisticsRelationIdentity,
    program: crate::query_execution::statistics::StatisticsCollectionProgram,
    planning: ConnectorControlPlanningPin,
    stage: StatementContext,
    wake: Arc<StatisticsWake>,
) -> Result<(), CoreStatisticsAttemptError> {
    let mut original = slot.lock().await;
    let PlanSlot {
        custody,
        job,
        outcome,
        ..
    } = &mut *original;
    let result = statement
        .within_planning_limit(
            prepare_statistics_computation_in(
                StatisticsComputationPlanningServices {
                    completion: ports.completion,
                    blocking: &ports.execution_runtime.0,
                    functions: ports.function_catalog,
                    sealed_functions: ports.sealed_functions,
                    constant_policy: ports.constant_policy,
                    static_plan_carrier: ports.static_plan_carrier,
                    wake,
                },
                &execution,
                context,
                &identity,
                program,
                planning,
                &stage,
                &connector,
                StatisticsPreparationCells {
                    custody,
                    job,
                    outcome,
                },
            ),
            novarocks_query::preparation::contract::DistributedQueryError::from_compile,
        )
        .await;
    match result {
        Ok(()) => Ok(()),
        Err(error) => {
            let projected =
                preparation_failure(&StatisticsPreparationFailure::Domain(error.clone()));
            original.failure = Some(StatisticsPreparationFailure::Domain(error));
            Err(projected)
        }
    }
}
async fn publish_session(
    slot: Arc<tokio::sync::Mutex<SessionSlot>>,
    context: ConnectorRequestContext,
    supervision: Option<novarocks_query::api::LogicalOwnerFailureObservation>,
) -> Result<(), CoreStatisticsAttemptError> {
    let mut original = slot.lock().await;
    check_original_supervision(&supervision)?;
    let SessionSlot {
        session,
        artifacts,
        publication,
        connector_failure,
        ..
    } = &mut *original;
    if let Err(error) = context.check_active() {
        let projected = failure(&error);
        *connector_failure = Some(error);
        return Err(projected);
    }
    let session = session
        .as_mut()
        .ok_or_else(|| failure("statistics publication has no original session"))?;
    if let Err(error) = session.prepare_publication_async(artifacts).await {
        let projected = failure(&error);
        *connector_failure = Some(error);
        return Err(projected);
    }
    check_original_supervision(&supervision)?;
    if let Err(error) = context.check_active() {
        let projected = failure(&error);
        *connector_failure = Some(error);
        return Err(projected);
    }
    match session.finish_publication_async().await {
        Ok(ready) => *publication = Some(ready),
        Err(error) => {
            let projected = failure(&error);
            *connector_failure = Some(error);
            return Err(projected);
        }
    }
    Ok(())
}
fn check_original_supervision(
    original: &Option<novarocks_query::api::LogicalOwnerFailureObservation>,
) -> Result<(), CoreStatisticsAttemptError> {
    let Some(original) = original else {
        return Ok(());
    };
    match original.failure() {
        Ok(None) => Ok(()),
        Ok(Some(error)) | Err(error) => {
            Err(CoreStatisticsAttemptError::Failed(StatisticsFailure {
                error: novarocks_query::session_outcome::governed_query_execution_error(error),
            }))
        }
    }
}
async fn close_session(
    slot: Arc<tokio::sync::Mutex<SessionSlot>>,
    plan: Arc<tokio::sync::Mutex<PlanSlot>>,
    connector: Arc<CoordinatorCompletionCustody>,
    context: ConnectorRequestContext,
    cpu: Arc<dyn StatisticsCpuPort>,
) -> Result<(), StatementBackendHealthFailure> {
    {
        let mut original = slot.lock().await;
        if let Some(session) = original.session.as_mut() {
            // These are product facts. Unknown disposal keeps the SAME
            // session/retention in the residual; it is not a process failure.
            match session.close_publication_async(&context).await {
                Ok(observation) => original.close = Some(observation),
                Err(error) => original.close_failure = Some(error),
            }
        }
    }
    std::future::poll_fn(|cx| cpu.poll_closed(cx))
        .await
        .map_err(|e| health("statistics CPU close failed", Arc::new(e)))?;
    {
        let mut original = plan.lock().await;
        let PlanSlot { job, custody, .. } = &mut *original;
        if let Some(job) = job.as_mut() {
            job.close(custody)
                .await
                .map_err(|e| health("statistics plan CPU close failed", e))?;
        }
        custody.close(&connector).await?;
    }
    connector.close().await?;
    Ok(())
}

#[cfg(test)]
#[path = "attempt_executor/publication_fixture.rs"]
pub(crate) mod publication_fixture;

#[cfg(test)]
pub(crate) use tests::StatisticsLateSupervisionProbes;

#[cfg(test)]
pub(super) mod tests;

mod statement;
pub(crate) use statement::{AnalyzeColumns, StatisticsStatementExecutor};
