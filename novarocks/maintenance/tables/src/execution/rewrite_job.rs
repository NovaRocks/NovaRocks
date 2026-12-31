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

//! Statement-owned rewrite execution and product state-machine custody.
use super::*;
use super::{
    io_admission::{MetadataIoAdmission, extend_original_dependencies},
    rewrite_port::{Publication, RewriteStart, RewriteWriter, WriteFailure},
};
use crate::{product::RewriteFailure, runtime::TerminalError};
use novarocks_connector_api::connector::{
    ConnectorMetadataCpuPort, ConnectorRequestContext, ConnectorRewritePlanSource,
    ConnectorRewritePrepared, ConnectorRewriteSelection, ConnectorRewriteSourceRequest,
    RewriteCpuPort, SharedConnectorDistributedRewrite,
};
use novarocks_connector_types::LakePublicationDisposition;
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_computation::StatementTail;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    session_control::GovernedActionContext,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Weak},
    task::{Context, Poll},
};

type ProductFuture =
    Pin<Box<dyn Future<Output = Result<MaintenanceActionOutcome, TerminalError>> + Send>>;
type CloseFuture = Pin<Box<dyn Future<Output = Result<(), StatementBackendHealthFailure>> + Send>>;
#[derive(Debug, Default)]
struct RewriteWake(futures::task::AtomicWaker);
impl novarocks_query::wake::StatusIntakeWake for RewriteWake {
    fn wake(&self) {
        self.0.wake();
    }
}
#[derive(Clone, Copy, Eq, PartialEq)]
enum CohortPhase {
    Requested,
    Admitted,
    Prepared,
    Refused,
    Complete,
}
struct CohortCall {
    ordinal: usize,
    phase: CohortPhase,
    engine: Option<RequestScopedMaintenanceEngine>,

    result: Option<Result<(), TerminalError>>,
}
/// One original Source. A Product/session facade only borrows an Arc of this
/// same owner. No session, operation, input or output belongs solely to its F.
pub(crate) struct RewriteDomain {
    engine: RequestScopedMaintenanceEngine,
    context: ConnectorRequestContext,
    expected_object_id: Option<novarocks_connector_types::ConnectorTableObjectId>,
    #[cfg(novarocks_dev_controls)]
    maintenance_observation: Option<crate::statement::test_controls::AuthorizedStatement>,
    rewrite: SharedConnectorDistributedRewrite,
    cpu: Arc<dyn RewriteCpuPort>,
    binding_cpu: Arc<dyn ConnectorMetadataCpuPort>,
    io: Arc<MetadataIoAdmission>,
    wake: Arc<RewriteWake>,
    plan_source: Option<Box<dyn ConnectorRewritePlanSource>>,
    prepared: Option<ConnectorRewritePrepared>,
    writer: Box<dyn RewriteWriter>,
    cohort: Option<CohortCall>,

    // Actual cohort count determines receiving slots. Old tails retain
    // their own Stage and actual-exit custody.
    tails: Vec<Option<StatementTail>>,

    publication_failure: Option<novarocks_failure_types::SharedFailureCause>,

    result: Option<Result<MaintenanceActionOutcome, TerminalError>>,
    health: Option<StatementBackendHealthFailure>,
    stopping: bool,
    stop_reason: Option<TerminalError>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}
pub(crate) type RewriteDomainAlias = Arc<tokio::sync::Mutex<RewriteDomain>>;
pub(crate) type RewriteDomainView = Weak<tokio::sync::Mutex<RewriteDomain>>;
struct RewriteActionState {
    domain: RewriteDomainAlias,
    io: Arc<MetadataIoAdmission>,
    wake: Arc<RewriteWake>,
    product: Option<ProductFuture>,
    product_result: Option<Result<MaintenanceActionOutcome, TerminalError>>,
    refused_close: Option<CloseFuture>,
    refused_result: Option<Result<(), StatementBackendHealthFailure>>,
    close: Option<CloseFuture>,
    close_result: Option<Result<(), StatementBackendHealthFailure>>,
    selected: Option<TerminalError>,
    product_exited: bool,
    close_exited: bool,
    disposition: Option<LakePublicationDisposition>,
    health: Option<StatementBackendHealthFailure>,
}
fn select_product_terminal(
    result: Result<MaintenanceActionOutcome, TerminalError>,
    selected: &mut Option<TerminalError>,
    stop_reason: &mut Option<TerminalError>,
    effect: Option<novarocks_coordination_types::ExecutionEffect>,
) -> Result<MaintenanceActionOutcome, TerminalError> {
    use crate::runtime::MaintenanceJobState;
    use novarocks_execution_types::failure::FailureEvidence;

    let Err(mut product) = result else {
        // Necessary finalization or a real NoOp has already succeeded.
        return result;
    };
    let evidence =
        |error: &TerminalError| error.selected_failure_fact().map(|fact| fact.evidence());
    let publication_terminal = matches!(
        product.state,
        MaintenanceJobState::KnownUncommitted
            | MaintenanceJobState::CommitUnknown
            | MaintenanceJobState::KnownCommittedFinalizationFailed
    );
    let source = selected.as_ref().or(stop_reason.as_ref());
    let refine_stop = source.is_some_and(|source| {
        evidence(&product) == Some(FailureEvidence::StopObservation)
            && evidence(source) == Some(FailureEvidence::Originating)
    });
    let preserve_origin = source.is_some_and(|source| {
        evidence(&product) == Some(FailureEvidence::Originating)
            && evidence(source) == Some(FailureEvidence::StopObservation)
    });
    if (publication_terminal && !refine_stop) || preserve_origin {
        // Product owns the publication frontier and its necessary-finalize
        // cause. Keep a later ordinary refusal in the original residual slot.
        return Err(product);
    }
    if let Some(mut cause) = selected.take().or_else(|| stop_reason.take()) {
        if publication_terminal {
            // Refine only a producer-authored stop observation. The original
            // publication state/effect remain authoritative, including NoOp.
            product.message = cause.message;
            product.compile_control = cause.compile_control;
            product.execution_failure = cause.execution_failure;
            product.failure_cause = cause.failure_cause;
            Err(product)
        } else {
            // Preserve the existing Source restoration/first-selected policy
            // for ordinary pre-effect or computation failures.
            if let Some(effect) = effect {
                cause = cause.with_effect(effect);
            }
            Err(cause)
        }
    } else {
        Err(product)
    }
}

fn trace_original_work_refusal(site: &'static str, error: &StatementError) {
    // StatementError has a closed first-party projection; never format the cause.
    let fact = novarocks_failure_types::FailureProjection::failure_fact(error);
    tracing::debug!(
        target: "novarocks_coordinator::maintenance_error",
        site,
        failure_domain = fact.reason().domain(),
        failure_reason = fact.reason().code(),
        "Original Rewrite work admission refused"
    );
}

fn service(error: impl ToString) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, error.to_string())
}
pub fn computation_service_error(error: TerminalError) -> QueryServiceError {
    match (
        error.failure_cause,
        error.execution_failure,
        error.compile_control,
    ) {
        (Some(cause), _, _) => QueryServiceError::from_failure_cause(cause),
        (_, Some(input), _) => QueryServiceError::from_execution_failure(input),
        (_, _, Some(control)) => QueryServiceError::from_compile_control(control),
        _ => service(error.message),
    }
}
// Only the Connector's explicit public projection may replace the neutral
// detail. Reading it invokes no foreign formatter or new failure selection.
fn from_connector_cause(error: novarocks_connector_types::ConnectorError) -> TerminalError {
    let Some(detail) = error
        .public_failure_detail()
        .map(novarocks_failure_types::BoundedDetail::truncating)
    else {
        return TerminalError::from_original_cause(error);
    };
    let message = detail.as_str().to_owned();
    let cause = novarocks_failure_types::SharedFailureCause::from_bounded_detail(error, detail);
    TerminalError::pre_effect_failed(message).with_failure_cause(Some(cause))
}
fn health(
    detail: &'static str,
    cause: impl std::error::Error + Send + Sync + 'static,
) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(detail, Arc::new(cause))
}
pub fn guard_terminal_error(error: QueryServiceError) -> TerminalError {
    let mut terminal = computation_error(error);
    terminal.state = crate::runtime::MaintenanceJobState::PreEffectFailed;
    terminal.effect = Some(novarocks_coordination_types::ExecutionEffect::None);
    terminal
}

pub(crate) fn computation_error(error: QueryServiceError) -> TerminalError {
    if let Some(cause) = error.failure_cause() {
        return TerminalError::failed(error.to_string()).with_failure_cause(Some(cause.clone()));
    }
    if let Some(input) = error.execution_failure() {
        return TerminalError::failed(error.to_string())
            .with_execution_failure(Some(input.clone()));
    }
    if let Some(control) = error.compile_control_error() {
        return TerminalError::from_compile_control(control.clone());
    }
    TerminalError::failed(error.to_string())
}
impl RewriteDomain {
    fn poll_cohort(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        let Some(call) = self.cohort.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        if self.stopping && call.phase != CohortPhase::Complete {
            call.result = Some(Err(self.stop_reason.clone().unwrap_or_else(|| {
                TerminalError::locally_cancelled("Rewrite original Source is closing")
            })));
            call.phase = CohortPhase::Refused;
        }
        if matches!(call.phase, CohortPhase::Complete | CohortPhase::Refused) {
            return Poll::Ready(Ok(()));
        }
        if call.phase == CohortPhase::Requested {
            let (execution, context) = std::task::ready!(self.writer.poll_admit(
                &self.engine.execution,
                &self.io,
                owner,
                cx,
                #[cfg(novarocks_dev_controls)]
                self.observation.clone()
            ))?;
            call.engine = Some(RequestScopedMaintenanceEngine {
                execution,
                connector_context: context,
                ..self.engine.clone()
            });
            call.phase = CohortPhase::Admitted;
            cx.waker().wake_by_ref();
            return Poll::Ready(Ok(()));
        }
        if call.phase == CohortPhase::Admitted {
            return Poll::Ready(Ok(()));
        }

        let tail = self
            .tails
            .get_mut(call.ordinal)
            .ok_or_else(|| service("Rewrite tail receiver was not paid"))?;
        if call.engine.is_some() {
            self.writer.install_prepared()?;
            drop(call.engine.take());
        }
        match self
            .writer
            .poll_cohort(&self.io, owner, cx, tail, &mut self.health)
        {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(error)) => {
                call.result = Some(Err(computation_error(error)));
                call.phase = CohortPhase::Refused;
            }
            Poll::Ready(Ok(())) => {
                // The actual tail receiving backing was paid before plan transfer.
                call.result = Some(Ok(()));
                call.phase = CohortPhase::Complete;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Ready(Ok(()))
    }
}
impl RewriteActionState {
    fn new(
        domain: RewriteDomainAlias,
        io: Arc<MetadataIoAdmission>,
        wake: Arc<RewriteWake>,
        product: ProductFuture,
    ) -> Self {
        Self {
            domain,
            io,
            wake,
            product: Some(product),
            product_result: None,
            refused_close: None,
            refused_result: None,
            close: None,
            close_result: None,
            selected: None,
            product_exited: false,
            close_exited: false,
            disposition: None,
            health: None,
        }
    }
    fn poll_refused_close(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if self.refused_close.is_none() && self.refused_result.is_none() {
            let refused = self.domain.try_lock().ok().is_some_and(|source| {
                source
                    .cohort
                    .as_ref()
                    .is_some_and(|call| call.phase == CohortPhase::Refused)
            });
            if refused {
                self.refused_close = Some(Box::pin(close_refused_cohort(self.domain.clone())));
            }
        }
        if let Some(original) = self.refused_close.as_mut()
            && let Poll::Ready(result) = original.as_mut().poll(cx)
        {
            self.refused_result = Some(result);
            drop(self.refused_close.take());
        }
        if let Some(Err(failure)) = self.refused_result.as_ref() {
            self.health = Some(failure.clone());
            return Poll::Pending;
        }
        if self.refused_result.as_ref().is_some_and(Result::is_ok) {
            let Ok(mut source) = self.domain.try_lock() else {
                return Poll::Pending;
            };
            if let Some(call) = source.cohort.as_mut() {
                call.phase = CohortPhase::Complete;
            }
            self.refused_result.take();
            cx.waker().wake_by_ref();
        }
        Poll::Ready(Ok(()))
    }
    fn poll_product(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        self.wake.0.register(cx.waker());
        if let Some(original) = owner.execution_owner_slot().as_ref()
            && let Err(error) = self.io.poll_progress(original, cx)
            && self.selected.is_none()
        {
            self.selected = Some(TerminalError::from_original_cause(error));
        }
        if self.selected.is_some()
            && let Ok(mut source) = self.domain.try_lock()
        {
            source.stopping = true;
            if source.stop_reason.is_none() {
                source.stop_reason = self.selected.clone();
            }
        }
        if !self.product_exited
            && let Poll::Ready(result) = self
                .product
                .as_mut()
                .expect("same original Rewrite Product F")
                .as_mut()
                .poll(cx)
        {
            self.product_result = Some(result);
            // The actual result is stable before the original F Drop,
            // including when another negative observer borrows Domain.
            drop(self.product.take());
            self.product_exited = true;
        }
        if let Ok(mut source) = self.domain.try_lock() {
            if let Some(result) = self.product_result.take() {
                let effect = source.writer.publication().effect;
                source.result = Some(select_product_terminal(
                    result,
                    &mut self.selected,
                    &mut source.stop_reason,
                    effect,
                ));
            }
            if let Poll::Ready(Err(error)) = source.poll_cohort(owner, cx) {
                let cause = source
                    .stop_reason
                    .clone()
                    .unwrap_or_else(|| computation_error(error));
                if let Some(call) = source.cohort.as_mut() {
                    if call.result.is_none() {
                        call.result = Some(Err(cause));
                    }
                    call.phase = CohortPhase::Refused;
                }
            }
            self.disposition = source.writer.publication().disposition;
        }
        let _ = self.poll_refused_close(cx);
        if self.product_exited && self.product_result.is_none() {
            let Ok(source) = self.domain.try_lock() else {
                return Poll::Pending;
            };
            match source.result.as_ref() {
                Some(Ok(_)) => Poll::Ready(Ok(())),
                Some(Err(cause)) => Poll::Ready(Err(computation_service_error(cause.clone()))),
                None => Poll::Pending,
            }
        } else {
            Poll::Pending
        }
    }
    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.wake.0.register(cx.waker());
        if let Ok(mut source) = self.domain.try_lock() {
            source.stopping = true;
            if let Some(call) = source.cohort.as_mut()
                && call.phase != CohortPhase::Complete
            {
                if call.result.is_none() {
                    call.result = Some(Err(TerminalError::locally_cancelled(
                        "Rewrite original Source is closing",
                    )));
                }
                call.phase = CohortPhase::Refused;
            }
        }
        if let Err(error) = self.io.poll_continuing(cx) {
            // Preserve the ordinary refusal separately; only the actual
            // quiescence author below can establish or reject local exit.
            self.selected
                .get_or_insert_with(|| TerminalError::from_original_cause(error));
        }
        if let Some(failure) = self.io.health_failure() {
            self.health.get_or_insert(failure);
        }
        let _ = self.poll_refused_close(cx);
        if self.health.is_some() {
            return Poll::Pending;
        }
        if !self.product_exited {
            match self
                .product
                .as_mut()
                .expect("same retained Rewrite Product F")
                .as_mut()
                .poll(cx)
            {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => {
                    self.product_result = Some(result);
                }
            }
            drop(self.product.take());
            self.product_exited = true;
        }
        if self.product_result.is_some() {
            let Ok(mut source) = self.domain.try_lock() else {
                return Poll::Pending;
            };
            source.result = self.product_result.take();
        }
        if !self.close_exited {
            if self.close.is_none() {
                self.close = Some(Box::pin(close_original(self.domain.clone())));
            }
            if let Poll::Ready(result) = self.close.as_mut().unwrap().as_mut().poll(cx) {
                self.close_result = Some(result);
                drop(self.close.take());
                self.close_exited = true;
            } else {
                return Poll::Pending;
            }
            if let Some(Err(failure)) = self.close_result.as_ref() {
                self.health = Some(failure.clone());
                return Poll::Pending;
            }
        }
        // Actual quiescence is separate from a business admission refusal.
        let _observed = std::task::ready!(self.io.poll_actual_quiescent_continuing(cx))?;
        Poll::Ready(Ok(()))
    }
    fn local_health(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.io.health_failure())
            .or_else(|| {
                self.domain.try_lock().ok().and_then(|source| {
                    source
                        .health
                        .clone()
                        .or_else(|| {
                            source.cpu.local_failure().map(|cause| {
                                StatementBackendHealthFailure::actual_exit_unproven(
                                    "Rewrite CPU exit is unproven",
                                    cause,
                                )
                            })
                        })
                        .or_else(|| source.writer.local_health_failure())
                        .or_else(|| {
                            source
                                .tails
                                .iter()
                                .flatten()
                                .find_map(StatementTail::local_health_failure)
                        })
                })
            })
    }
}
// Pure forming author for the original SQL Root. No work,
// permit or physical action is created here; all callers hold positive MIO.
fn form_original_domain(
    engine: RequestScopedMaintenanceEngine,
    root: StatementContext,
    rewrite: SharedConnectorDistributedRewrite,
    io: Arc<MetadataIoAdmission>,
    target: &MaintenanceTarget,
    #[cfg(novarocks_dev_controls)] observation: Option<
        novarocks_query::preparation_diagnostics::StatementObservationHandle,
    >,
) -> Result<RewriteDomainAlias, TerminalError> {
    let runtime = engine
        .kernel
        .rewrite_runtime()
        .map_err(|error| {
            trace_original_work_refusal("tm.domain.runtime", &error);
            TerminalError::from_original_cause(error)
        })?
        .clone();
    let capacity = io.root_capacity().map_err(|error| {
        trace_original_work_refusal("tm.domain.capacity", &error);
        TerminalError::from_original_cause(error)
    })?;
    if !capacity.window_alias().belongs_to(root.results()) {
        return Err(TerminalError::pre_effect_failed(
            "Rewrite MIO belongs to another original Root",
        ));
    }
    let execution = if engine.execution.result_capacity().is_some() {
        engine.execution.for_statement_retention(capacity.clone())
    } else {
        engine
            .execution
            .clone()
            .with_result_capacity(capacity.clone())
    }
    .map_err(|error| {
        trace_original_work_refusal("tm.domain.retention", &error);
        TerminalError::from_original_cause(error)
    })?;
    let context = engine
        .connector_context
        .clone()
        .with_io_admission(io.clone());
    let engine = RequestScopedMaintenanceEngine {
        execution: execution.clone(),
        connector_context: context.clone(),
        ..engine
    };
    let wake = Arc::new(RewriteWake::default());
    let cpu = runtime.blocking.connector_creator_cpu().map_err(|error| {
        trace_original_work_refusal("tm.domain.cpu_runtime", &error);
        TerminalError::from_original_cause(error)
    })?;
    let write_stack = engine
        .kernel
        .connector_control_host()
        .acquire_exact_write_stack(rewrite.planning_pin().control_runtime_id())
        .map_err(TerminalError::from_original_cause)?;
    let (cpu, binding_cpu) = cpu
        .rewrite_cpu_ports(
            &root,
            capacity.window_alias(),
            &rewrite,
            write_stack.session().rewrite_begin_cpu_author(),
            runtime.writers.cpu_source_type(),
            execution.cancellation().clone(),
            runtime.blocking.runtime().clone(),
            wake.clone(),
        )
        .map_err(|error| {
            trace_original_work_refusal("tm.domain.cpu_ports", &error);
            TerminalError::from_original_cause(error)
        })?;
    let writer = runtime.writers.writer(RewriteStart {
        root: root.clone(),
        execution: &execution,
        context: context.clone(),
        rewrite: rewrite.clone(),
        cpu: cpu.clone(),
        binding_cpu: binding_cpu.clone(),
        write_stack,
        target: novarocks_connector_types::LakePublicationTarget::try_new(
            target.catalog.clone(),
            target.namespace.clone(),
            Some(target.table.clone()),
            None,
        )
        .map_err(TerminalError::from_original_cause)?,
    });
    let domain = Arc::new(tokio::sync::Mutex::new(RewriteDomain {
        engine,
        context,
        expected_object_id: None,
        #[cfg(novarocks_dev_controls)]
        maintenance_observation: None,
        rewrite,
        cpu,
        binding_cpu,
        io: io.clone(),
        wake: wake.clone(),
        plan_source: None,
        prepared: None,
        writer,
        cohort: None,

        tails: Vec::new(),

        publication_failure: None,

        result: None,
        health: None,
        stopping: false,
        stop_reason: None,
        #[cfg(novarocks_dev_controls)]
        observation,
    }));
    Ok(domain)
}

#[path = "rewrite_job/direct.rs"]
pub(crate) mod direct;

fn upgrade_original(view: &RewriteDomainView) -> Result<RewriteDomainAlias, TerminalError> {
    view.upgrade()
        .ok_or_else(|| TerminalError::pre_effect_failed("Rewrite original Source has retired"))
}

pub(crate) struct GovernedRewriteEffectPort {
    original: RewriteDomainView,
}
impl GovernedRewriteEffectPort {
    pub(crate) fn new(original: RewriteDomainView) -> Self {
        Self { original }
    }
}
struct GovernedRewriteSession {
    original: RewriteDomainAlias,
    facts: crate::product::RewritePlanFacts,
}

async fn begin_original(
    view: &RewriteDomainView,
    target: &MaintenanceTarget,
    intent: crate::product::RewriteIntent,
    operation_id: novarocks_connector_types::ConnectorWriteOperationId,
) -> Result<GovernedRewriteSession, TerminalError> {
    let source = upgrade_original(view)?;
    let mut original = source.lock().await;
    if original.stopping || original.plan_source.is_some() || original.writer.has_session() {
        return Err(TerminalError::pre_effect_failed(
            "Rewrite Source already owns its original invocation",
        ));
    }
    let identity = RequestScopedMaintenanceEngine::target_identity(target)
        .map_err(TerminalError::pre_effect_failed)?;
    let selection = match intent {
        crate::product::RewriteIntent::Optimize {
            file_size_threshold_bytes,
        } => ConnectorRewriteSelection::Optimize {
            file_size_threshold_bytes,
        },
    };
    original.engine.trace_mv_operation(operation_id);
    let mut request = Some(ConnectorRewriteSourceRequest {
        require_partition_filter: novarocks_query::connector_read_facts::partition_filter_required(
            original.engine.execution.session_property_inputs(),
            &original.rewrite.planning_pin(),
            &identity.namespace,
        )
        .map_err(from_connector_cause)?,
        operation_id,
        table: identity,
        selection,
        expected_object_id: original.expected_object_id.clone(),
        context: original.context.clone(),
    });
    let rewrite = original.rewrite.clone();
    // The entire request/source is in the original Action before its first poll.
    rewrite
        .prepare_plan_source_in(&mut request, &mut original.plan_source)
        .map_err(from_connector_cause)?;
    let capture = super::rewrite_capture::borrow_positive_capture(&original.io, &original.context)
        .map_err(TerminalError::from_original_cause)?;
    let cpu = original.cpu.clone();
    let metadata_cpu = original.binding_cpu.clone();
    original
        .plan_source
        .as_mut()
        .unwrap()
        .prepare(cpu.as_ref(), &metadata_cpu, &capture)
        .await
        .map_err(from_connector_cause)?;
    let RewriteDomain {
        plan_source,
        prepared,
        ..
    } = &mut *original;
    plan_source
        .as_mut()
        .unwrap()
        .take_preparation_in(prepared)
        .map_err(from_connector_cause)?;
    let prepared = original.prepared.as_ref().unwrap();
    let plan = prepared.plan.clone();
    let count = plan.cohorts().len();
    let mut tails = Vec::new();
    tails.try_reserve_exact(count).map_err(|_| {
        TerminalError::from_compile_control(
            novarocks_scalar_types::CompileControlError::ResourceExhausted,
        )
    })?;
    tails.resize_with(count, || None);
    original.tails = tails;
    if count != 0 {
        #[cfg(novarocks_dev_controls)]
        if let Some(observation) = original.maintenance_observation.as_mut() {
            observation
                .record_dispatch()
                .map_err(TerminalError::pre_effect_failed)?;
        }
    }
    let RewriteDomain {
        writer, prepared, ..
    } = &mut *original;
    let noop = writer
        .begin(prepared.as_ref().unwrap())
        .await
        .map_err(write_error)?;
    let facts = crate::product::RewritePlanFacts {
        noop,
        cohort_count: count,
        input_bytes: plan.summary().input_bytes,
    };
    drop(original);
    Ok(GovernedRewriteSession {
        original: source,
        facts,
    })
}

async fn execute_original_cohort(
    source: &RewriteDomainAlias,
    ordinal: usize,
) -> Result<(), TerminalError> {
    {
        let mut original = source.lock().await;
        if original.stopping || original.cohort.is_some() || ordinal >= original.tails.len() {
            return Err(original.stop_reason.clone().unwrap_or_else(|| {
                TerminalError::pre_effect_failed("Rewrite cohort Source is unavailable")
            }));
        }
        original.cohort = Some(CohortCall {
            ordinal,
            phase: CohortPhase::Requested,
            engine: None,
            result: None,
        });
        original.wake.0.wake();
    }
    std::future::poll_fn(|cx| {
        let Ok(original) = source.try_lock() else {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        };
        let call = original.cohort.as_ref().unwrap();
        if call.phase == CohortPhase::Complete {
            return Poll::Ready(Ok(false));
        }
        if call.phase == CohortPhase::Admitted {
            Poll::Ready(Ok(true))
        } else {
            Poll::Pending
        }
    })
    .await
    .and_then(|admitted| {
        if admitted {
            Ok(())
        } else {
            Err(TerminalError::locally_cancelled(
                "Rewrite cohort was stopped before preparation",
            ))
        }
    })?;
    {
        let mut original = source.lock().await;
        let engine = original
            .cohort
            .as_ref()
            .unwrap()
            .engine
            .as_ref()
            .unwrap()
            .clone();

        let result = original
            .writer
            .prepare(ordinal, &engine.execution, &engine.connector_context)
            .await;
        let call = original.cohort.as_mut().unwrap();
        match result {
            Ok(()) => call.phase = CohortPhase::Prepared,
            Err(error) => {
                call.result = Some(Err(write_error(error)));
                call.phase = CohortPhase::Refused;
            }
        }
        original.wake.0.wake();
    }
    std::future::poll_fn(|cx| {
        let Ok(mut original) = source.try_lock() else {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        };
        let call = original.cohort.as_mut().unwrap();
        if call.phase != CohortPhase::Complete {
            return Poll::Pending;
        }
        let result = call.result.take().expect("same original cohort result");
        // Ready was already appended once by the common Write consumer.
        // There is deliberately no legacy accumulate call on this route.
        drop(original.cohort.take());
        original.writer.retire_ready();
        Poll::Ready(result)
    })
    .await
}

fn write_error(error: WriteFailure) -> TerminalError {
    match error {
        WriteFailure::Connector(e) => TerminalError::from_original_cause(e),
        WriteFailure::Preparation(e) => TerminalError::pre_effect_failed(e),
        WriteFailure::Compilation(e) => crate::statement::worker::rewrite_compile_terminal(e),
    }
}
fn receive_mutation_failure(
    target: &mut Option<novarocks_failure_types::SharedFailureCause>,
    failure: &novarocks_connector_api::connector::ConnectorMutationFailure,
) -> RewriteFailure {
    let cause = target
        .get_or_insert_with(|| novarocks_failure_types::SharedFailureCause::new(failure.clone()));
    RewriteFailure::from_cause(cause.clone())
}
fn receive_connector_failure(
    target: &mut Option<novarocks_failure_types::SharedFailureCause>,
    failure: &novarocks_connector_types::ConnectorError,
) -> RewriteFailure {
    let cause = target
        .get_or_insert_with(|| novarocks_failure_types::SharedFailureCause::new(failure.clone()));
    RewriteFailure::from_cause(cause.clone())
}
fn project_rewrite_publication(
    publication: &Publication<'_>,
    failure_receiving: &mut Option<novarocks_failure_types::SharedFailureCause>,
) -> Result<crate::product::RewriteCommit, RewriteFailure> {
    use crate::product::RewriteCommit;
    use novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion;
    use novarocks_connector_api::connector::{
        ConnectorWriteAbortOutcome, ExternalMutationFinalization,
    };
    if let Some(effect) = publication.effect {
        let needed = publication.needed.expect("actual committed fact");
        return Ok(RewriteCommit::KnownCommitted {
            effect,
            finalization_failed: match needed.finalization() {
                ExternalMutationFinalization::Complete => None,
                ExternalMutationFinalization::Failed(failure) => {
                    Some(receive_mutation_failure(failure_receiving, failure))
                }
            },
        });
    }
    // Read the actual Connector outcome, not only a pre-effect refusal.
    let failure = match (publication.outcome, publication.abort_outcome) {
        (
            Some(Ok(
                ConnectorWritePublicationCompletion::KnownUncommitted { failure, .. }
                | ConnectorWritePublicationCompletion::CommitUnknown { failure, .. },
            )),
            _,
        ) => Some(receive_mutation_failure(failure_receiving, failure)),
        (_, Some(Ok(ConnectorWriteAbortOutcome::CommitUnknown { failure, .. }))) => {
            Some(receive_mutation_failure(failure_receiving, failure))
        }
        (Some(Err(error)), _) | (_, Some(Err(error))) => {
            Some(receive_connector_failure(failure_receiving, error))
        }
        _ => publication
            .refusal
            .as_ref()
            .map(|error| receive_connector_failure(failure_receiving, error)),
    };
    let disposition = publication.disposition.or({
        match (publication.outcome, publication.abort_outcome) {
            (Some(Ok(ConnectorWritePublicationCompletion::KnownUncommitted { .. })), _) => {
                Some(LakePublicationDisposition::KnownUncommitted)
            }
            (Some(Ok(ConnectorWritePublicationCompletion::CommitUnknown { .. })), _)
            | (_, Some(Ok(ConnectorWriteAbortOutcome::CommitUnknown { .. }))) => {
                Some(LakePublicationDisposition::CommitUnknown)
            }
            _ => None,
        }
    });
    Ok(match disposition {
        Some(LakePublicationDisposition::KnownUncommitted) => RewriteCommit::KnownUncommitted {
            // An abort without a Connector failure is an actual local verdict.
            failure: failure
                .unwrap_or_else(|| "Rewrite original publication is known uncommitted".into()),
        },
        Some(LakePublicationDisposition::CommitUnknown) => RewriteCommit::CommitUnknown {
            failure: failure
                .unwrap_or_else(|| "Rewrite original publication remains unknown".into()),
        },
        _ => {
            return Err(
                failure.unwrap_or_else(|| "Rewrite publication has no exact terminal fact".into())
            );
        }
    })
}
async fn settle_original(
    source: &RewriteDomainAlias,
    abort: bool,
) -> Result<crate::product::RewriteCommit, RewriteFailure> {
    std::future::poll_fn(|cx| {
        let Ok(mut original) = source.try_lock() else {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        };

        let RewriteDomain {
            writer,
            publication_failure,
            ..
        } = &mut *original;
        std::task::ready!(writer.poll_settle(abort, cx));
        Poll::Ready(project_rewrite_publication(
            &writer.publication(),
            publication_failure,
        ))
    })
    .await
}

impl crate::product::DistributedRewriteSession for GovernedRewriteSession {
    fn plan_facts(&self) -> crate::product::RewritePlanFacts {
        self.facts
    }
    fn execute_cohort<'a>(
        &'a mut self,
        ordinal: usize,
    ) -> crate::product::MaintenanceFuture<'a, Result<(), TerminalError>> {
        Box::pin(product_session_execute_cohort(self, ordinal))
    }
    fn commit<'a>(
        &'a mut self,
    ) -> crate::product::MaintenanceFuture<'a, Result<crate::product::RewriteCommit, RewriteFailure>>
    {
        Box::pin(product_session_commit(self))
    }
    fn abort<'a>(
        &'a mut self,
        _reason: String,
    ) -> crate::product::MaintenanceFuture<'a, Result<crate::product::RewriteAbort, RewriteFailure>>
    {
        Box::pin(product_session_abort(self, _reason))
    }
    fn finalize_committed<'a>(
        &'a mut self,
    ) -> crate::product::MaintenanceFuture<
        'a,
        Result<crate::product::RewriteReceiptFacts, RewriteFailure>,
    > {
        Box::pin(product_session_finalize_committed(self))
    }
}

impl crate::product::TableMaintenanceEffectPort for GovernedRewriteEffectPort {
    fn reject_user_action_on_mv<'a>(
        &'a self,
        _target: &'a MaintenanceTarget,
    ) -> crate::product::MaintenanceFuture<'a, Result<(), crate::runtime::TerminalError>> {
        Box::pin(product_port_reject_user_action_on_mv(self, _target))
    }
    fn execute_metadata<'a>(
        &'a self,
        _request: MaintenanceActionRequest,
    ) -> crate::product::MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>>
    {
        Box::pin(product_port_execute_metadata(self, _request))
    }
    fn begin_rewrite<'a>(
        &'a self,
        target: &'a MaintenanceTarget,
        intent: crate::product::RewriteIntent,
    ) -> crate::product::MaintenanceFuture<
        'a,
        Result<Box<dyn crate::product::DistributedRewriteSession + 'a>, String>,
    > {
        Box::pin(product_port_begin_rewrite(self, target, intent))
    }
}

async fn product_session_execute_cohort(
    this: &mut GovernedRewriteSession,
    ordinal: usize,
) -> Result<(), TerminalError> {
    execute_original_cohort(&this.original, ordinal).await
}
async fn product_session_commit(
    this: &mut GovernedRewriteSession,
) -> Result<crate::product::RewriteCommit, RewriteFailure> {
    settle_original(&this.original, false).await
}
async fn product_session_abort(
    this: &mut GovernedRewriteSession,
    _reason: String,
) -> Result<crate::product::RewriteAbort, RewriteFailure> {
    use crate::product::{RewriteAbort, RewriteCommit};
    Ok(match settle_original(&this.original, true).await? {
        RewriteCommit::KnownCommitted { effect, .. } => RewriteAbort::KnownCommitted { effect },
        RewriteCommit::KnownUncommitted { .. } => RewriteAbort::KnownUncommitted,
        RewriteCommit::CommitUnknown { failure } => RewriteAbort::CommitUnknown { failure },
    })
}
async fn product_session_finalize_committed(
    this: &mut GovernedRewriteSession,
) -> Result<crate::product::RewriteReceiptFacts, RewriteFailure> {
    let mut original = this.original.lock().await;

    let RewriteDomain {
        writer,
        publication_failure,
        ..
    } = &mut *original;
    let summary = match writer.finalize().await {
        Ok(Some(receipt)) => receipt.summary(),
        Ok(None) => return Ok(Default::default()),
        Err(WriteFailure::Connector(e)) => {
            return Err(receive_connector_failure(publication_failure, &e));
        }
        Err(WriteFailure::Preparation(message)) => return Err(message.into()),
        Err(WriteFailure::Compilation(error)) => {
            let terminal = crate::statement::worker::rewrite_compile_terminal(error);
            let cause = terminal.compile_control.map(|control| match control {
                novarocks_scalar_types::CompileControlError::Source(cause) => cause,
                control => novarocks_failure_types::SharedFailureCause::new(control),
            });
            if let Some(cause) = cause {
                let original = publication_failure.get_or_insert(cause);
                return Err(RewriteFailure::from_cause(original.clone()));
            }
            return Err(terminal.message.into());
        }
    };
    Ok(crate::product::RewriteReceiptFacts {
        target_snapshot_id: summary.target_version,
        input_data_files: summary.input_data_files,
        input_delete_files: summary.input_delete_files,
        output_data_files: summary.output_data_files,
        output_delete_files: summary.output_delete_files,
        output_rows: summary.output_rows,
    })
}

async fn product_port_reject_user_action_on_mv<'a>(
    _this: &'a GovernedRewriteEffectPort,
    _target: &'a MaintenanceTarget,
) -> Result<(), TerminalError> {
    Err(TerminalError::pre_effect_failed(
        "statement Rewrite uses its already admitted maintenance activity",
    ))
}
async fn product_port_execute_metadata(
    _this: &GovernedRewriteEffectPort,
    _request: MaintenanceActionRequest,
) -> Result<MaintenanceActionOutcome, TerminalError> {
    Err(TerminalError::pre_effect_failed(
        "Rewrite Source does not dispatch metadata maintenance",
    ))
}
async fn product_port_begin_rewrite<'a>(
    this: &'a GovernedRewriteEffectPort,
    target: &'a MaintenanceTarget,
    intent: crate::product::RewriteIntent,
) -> Result<Box<dyn crate::product::DistributedRewriteSession + 'a>, String> {
    // The facade only holds a weak view. Borrow the same stable Domain so
    // a String-only Product error does not discard its original typed cause.
    let source = upgrade_original(&this.original).map_err(|cause| cause.to_string())?;
    let result = begin_original(
        &this.original,
        target,
        intent,
        novarocks_connector_types::ConnectorWriteOperationId::from_bytes(
            uuid::Uuid::now_v7().into_bytes(),
        ),
    )
    .await;
    match result {
        Ok(session) => Ok(Box::new(session) as _),
        Err(cause) => {
            let message = cause.to_string();
            let mut original = source.lock().await;
            if original.stop_reason.is_none() {
                original.stop_reason = Some(cause);
            }
            Err(message)
        }
    }
}
async fn close_refused_cohort(
    source: RewriteDomainAlias,
) -> Result<(), StatementBackendHealthFailure> {
    let mut original = source.lock().await;
    original.writer.close_preparation(true).await?;
    original.writer.close_computation().await?;
    // No failed local producer or observer remains. Retire the exact
    // old stage aliases before the Root's publication/GC continuation.
    if let Some(call) = original.cohort.as_mut() {
        drop(call.engine.take());
    }
    original.writer.retire_refused();
    Ok(())
}

async fn close_original(source: RewriteDomainAlias) -> Result<(), StatementBackendHealthFailure> {
    let mut original = source.lock().await;
    let cpu = original.cpu.clone();
    original.writer.close_preparation(false).await?;
    if let Some(plan) = original.plan_source.as_mut() {
        plan.close(cpu.as_ref())
            .await
            .map_err(|e| health("Rewrite Connector plan close is unproven", e))?;
    }
    original.writer.close_computation().await?;
    for tail in original.tails.iter_mut().flatten() {
        std::future::poll_fn(|cx| tail.poll_exit(cx)).await?;
    }
    original.writer.close_publication().await
}

#[cfg(test)]
#[path = "rewrite_job/terminal_tests.rs"]
mod terminal_tests;
