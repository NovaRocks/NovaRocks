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

//! SQL cleanup borrows the original Root, local result ticket and Product.
use super::{RequestScopedMaintenanceEngine, io_admission::MetadataIoAdmission};
use crate::query_execution::kernels::MaintenanceExecutionKernel;
use crate::table_maintenance::result::{MaintenanceReportShape, PreparedMaintenanceReport};
use novarocks_connector_api::connector::{
    ConnectorCleanupAsyncExecution, ConnectorCleanupAsyncObservation, ConnectorCleanupAsyncStart,
    ConnectorCleanupMaintenanceSession, ConnectorControlPlanningPin, ConnectorMetadataCpuPort,
    ConnectorOriginalResultScope, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorCleanupOperationId;
use novarocks_connector_types::{
    ConnectorError, ConnectorMaintenanceRetention, ConnectorTableObjectId,
    LakePublicationDisposition,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::{LocalResultProducer, StatementBackendHealthFailure},
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_resource_api::SharedDependency;
use novarocks_table_maintenance::{
    MaintenanceActionOutcome, MaintenanceActionRequest, MaintenanceTarget, ProcedureMetrics,
    product::{
        DistributedRewriteSession, MaintenanceFuture, RewriteIntent, TableMaintenanceEffectPort,
        TableMaintenanceProduct,
    },
    runtime::TerminalError,
};
use novarocks_workload_control::{ResultWindowAlias, ResultWindowClass, WorkError};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
type ProductF =
    Pin<Box<dyn Future<Output = Result<MaintenanceActionOutcome, TerminalError>> + Send>>;
#[derive(Default)]
struct Wake {
    waker: futures::task::AtomicWaker,
    observation: std::sync::Mutex<Option<ConnectorCleanupAsyncObservation>>,
}
impl Wake {
    fn publication_fact(&self) -> (Option<LakePublicationDisposition>, bool) {
        let observer = self
            .observation
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        observer.map_or((None, false), |source| source.publication_fact())
    }
}
impl std::fmt::Debug for Wake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CleanupWake")
    }
}
impl crate::wake::StatusIntakeWake for Wake {
    fn wake(&self) {
        self.waker.wake()
    }
}
struct Body {
    engine: RequestScopedMaintenanceEngine,
    product: Arc<TableMaintenanceProduct>,
    target: MaintenanceTarget,
    older_than: i64,
    retention: ConnectorMaintenanceRetention,
    cleanup_session: ConnectorCleanupMaintenanceSession,
    planning: ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    cpu: Option<Arc<dyn ConnectorMetadataCpuPort>>,
    original: Option<ConnectorOriginalResultScope>,
    wake: Arc<Wake>,
    guarded_object: Option<ConnectorTableObjectId>,
    start: Option<ConnectorCleanupAsyncStart>,
    session: Option<ConnectorCleanupAsyncExecution>,
}
struct State {
    output: Option<crate::table_maintenance::result::StepOutput>,
    family: novarocks_result_types::ClientPresentationFamily,
    body: Arc<tokio::sync::Mutex<Body>>,
    dependencies: Vec<SharedDependency>,
    io: Option<Arc<MetadataIoAdmission>>,
    cpu: Option<Arc<dyn ConnectorMetadataCpuPort>>,
    origin: Option<ResultWindowAlias>,
    local: Option<PreparedMaintenanceReport>,
    wake: Arc<Wake>,
    future: Option<ProductF>,
    result: Option<Result<MaintenanceActionOutcome, TerminalError>>,
    ordinary_io_failure: Option<WorkError>,
    product_exited: bool,
    source_closed: bool,
    selected: bool,
}
struct Action {
    state: Option<State>,
}
struct Residual {
    state: State,
}
fn service(error: impl ToString) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, error.to_string())
}
fn original_service(error: WorkError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::from_static_detail(
        error,
        "cleanup original admission failed",
    ))
}
fn health(error: impl std::error::Error + Send + Sync + 'static) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        "cleanup original source exit is unproven",
        Arc::new(error),
    )
}
// Design: ADR-0243 (docs/adr/ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)
pub(super) fn prepare(
    kernel: &MaintenanceExecutionKernel,
    target: MaintenanceTarget,
    older_than: i64,
    retention: ConnectorMaintenanceRetention,
    planning: ConnectorControlPlanningPin,
    execution: &QueryExecutionContext,
    connector: &ConnectorRequestContext,
    family: novarocks_result_types::ClientPresentationFamily,
    mv_step: Option<super::MvMaintenanceStep>,
) -> Result<Box<dyn GovernedStatementAction>, TerminalError> {
    let capacity = execution.result_capacity().ok_or_else(|| {
        TerminalError::pre_effect_failed("cleanup has no original result capacity")
    })?;
    let origin = capacity
        .try_window_alias()
        .map_err(TerminalError::from_original_cause)?;
    if origin.class() != ResultWindowClass::Local || !origin.is_for_scope(capacity.root_scope()) {
        return Err(TerminalError::pre_effect_failed(
            "cleanup requires its original SQL Local declaration",
        ));
    }
    let identity = RequestScopedMaintenanceEngine::target_identity(&target)
        .map_err(TerminalError::pre_effect_failed)?;
    if planning.binding().descriptor().catalog_name != identity.catalog_name {
        return Err(TerminalError::pre_effect_failed(
            "cleanup target differs from its retained generation",
        ));
    }
    let cleanup_session = kernel
        .connector_control()
        .acquire_exact_cleanup_maintenance(planning.control_runtime_id())
        .map_err(TerminalError::from_original_cause)?;
    let dependencies = cleanup_session
        .initial_dependencies()
        .map_err(TerminalError::from_original_cause)?;
    let product = kernel
        .service()
        .original_optimize_host()
        .map_err(TerminalError::pre_effect_failed)?
        .product;
    let wake = Arc::new(Wake::default());
    let output = mv_step.as_ref().map(|s| s.output.clone());
    let body = Arc::new(tokio::sync::Mutex::new(Body {
        engine: RequestScopedMaintenanceEngine::new(
            kernel.clone(),
            execution.clone(),
            connector.clone(),
        )
        .with_mv_step(mv_step),
        product,
        target,
        older_than,
        retention,
        cleanup_session,
        planning,
        context: connector.clone(),
        cpu: None,
        original: None,
        wake: wake.clone(),
        guarded_object: None,
        start: None,
        session: None,
    }));
    Ok(Box::new(Action {
        state: Some(State {
            output,
            family,
            body,
            dependencies,
            io: None,
            cpu: None,
            origin: Some(origin),
            local: None,
            wake,
            future: None,
            result: None,
            ordinary_io_failure: None,
            product_exited: false,
            source_closed: false,
            selected: false,
        }),
    }))
}
impl State {
    fn poll_product(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.product_exited {
            return Poll::Ready(());
        }
        let Some(future) = self.future.as_mut() else {
            return Poll::Ready(());
        };
        let result = std::task::ready!(future.as_mut().poll(cx));
        self.result = Some(result);
        // Result is stable before foreign F Drop. If Drop panics the original
        // Statement Source keeps this WHOLE Action and does not repoll it.
        drop(self.future.take());
        self.product_exited = true;
        Poll::Ready(())
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.wake.waker.register(cx.waker());
        if self.selected {
            return Poll::Ready(Err(service("cleanup result was already selected")));
        }
        let scope = owner.scope().clone();
        if !self
            .origin
            .as_ref()
            .is_some_and(|origin| origin.is_for_scope(&scope))
        {
            return Poll::Ready(Err(service("cleanup borrowed another original Root")));
        }
        // Freeze the original Local delivery allowance before the first
        // Connector effect; an observed successful terminal is not cancelled by
        // trying to acquire a fresh ticket after the commit.
        if self.local.is_none() && self.output.is_none() {
            let window = owner
                .result_window_alias()
                .ok_or_else(|| service("cleanup original Local result window is absent"))?;
            let producer =
                LocalResultProducer::try_new_with_error(owner.scope(), window, self.family)?;
            self.local = Some(PreparedMaintenanceReport::prepare(
                producer,
                MaintenanceReportShape::OrphanCleanup,
            )?);
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| service("cleanup original WorkOwner is absent"))?;
        if self.io.is_none() {
            self.io = Some(
                MetadataIoAdmission::for_original_source(work, self.dependencies.clone())
                    .map_err(original_service)?,
            );
        }
        let io = self.io.as_ref().unwrap();
        let progress = io.poll_progress(work, cx);
        if self.future.is_none() && !self.product_exited {
            if !*progress
                .as_ref()
                .map_err(|error| original_service(error.clone()))?
            {
                return Poll::Pending;
            }
            let Ok(mut body) = self.body.try_lock() else {
                return Poll::Pending;
            };
            let runtime = body
                .engine
                .kernel
                .rewrite_runtime()
                .map_err(service)?
                .clone();
            let capacity = io.root_capacity().map_err(original_service)?;
            // Retain data under the SAME original Root budget. The SQL Local
            // ticket is only for delivery; residual cleanup never keeps it.
            let execution = body
                .engine
                .execution
                .for_statement_retention(capacity.clone())
                .map_err(original_service)?;
            body.engine.execution = execution;
            body.engine.connector_context = body.context.clone();
            let cpu = runtime
                .execution
                .0
                .connector_creator_cpu()
                .map_err(service)?
                .cleanup_metadata_cpu_port(
                    &scope,
                    capacity.try_window_alias().map_err(original_service)?,
                    &body.cleanup_session,
                    body.engine.execution.cancellation().clone(),
                    runtime.execution.0.runtime().clone(),
                    self.wake.clone(),
                )
                .map_err(original_service)?;
            body.context = body.context.clone().with_io_admission(io.clone());
            body.original = Some(
                super::rewrite_capture::borrow_positive_capture(io, &body.context).map_err(
                    |e| {
                        QueryServiceError::from_failure_cause(
                            SharedFailureCause::from_static_detail(
                                e,
                                "cleanup original result source refused",
                            ),
                        )
                    },
                )?,
            );
            body.cpu = Some(cpu.clone());
            self.cpu = Some(cpu);
            drop(body);
            self.future = Some(Box::pin(run_product(self.body.clone())));
        }
        if let Some(decision) = owner.decision() {
            decision.waiting_for_publication(false);
        }
        if self.poll_product(cx).is_pending() {
            // Physical I/O is progressed even after a business stop. Its
            // ordinary refusal is not an actual-exit/health verdict.
            if let Err(error) = progress {
                self.ordinary_io_failure.get_or_insert(error);
            }
            return Poll::Pending;
        }
        let result = self
            .result
            .take()
            .ok_or_else(|| service("cleanup original Product result is absent"))?;
        self.selected = true;
        let (disposition, _) = self.wake.publication_fact();
        let outcome = result.map_err(|error| {
            let error = match super::iceberg::invalid_procedure_error(&error) {
                Some(public) => public,
                None => super::rewrite_job::computation_service_error(error),
            };
            match disposition {
                Some(d) => error
                    .attach_external_effect_disposition(crate::query::external_effect_from_lake(d)),
                None => error,
            }
        })?;
        if let Some(output) = &self.output {
            return Poll::Ready(output.complete(outcome));
        }
        let report = self
            .local
            .take()
            .ok_or_else(|| service("cleanup prepared Local report is absent"))?;
        let MaintenanceActionOutcome::Procedure { metrics } = outcome else {
            return Poll::Ready(Err(service("cleanup result author returned no rows")));
        };
        Poll::Ready(
            report
                .finish_procedure(metrics)
                .map(StatementActionValue::Local)
                .map_err(|error| match disposition {
                    Some(disposition) => error.attach_external_effect_disposition(
                        crate::query::external_effect_from_lake(disposition),
                    ),
                    None => error,
                }),
        )
    }

    fn local_health(&self) -> Option<StatementBackendHealthFailure> {
        self.io
            .as_ref()
            .and_then(|io| io.health_failure())
            .or_else(|| {
                self.cpu
                    .as_ref()
                    .and_then(|cpu| cpu.local_failure())
                    .map(|cause| {
                        StatementBackendHealthFailure::actual_exit_unproven(
                            "cleanup original CPU exit is unproven",
                            cause,
                        )
                    })
            })
    }
    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.wake.waker.register(cx.waker());
        let Some(io) = self.io.as_ref() else {
            return Poll::Ready(Ok(()));
        };
        if let Some(observed) = io.withdraw_unstarted_in().map_err(health)? {
            if let Some(failure) = observed.into_ordinary_failure() {
                self.ordinary_io_failure.get_or_insert(failure);
            }
            return Poll::Ready(Ok(()));
        }
        if let Err(error) = io.poll_continuing(cx) {
            self.ordinary_io_failure.get_or_insert(error);
        }
        std::task::ready!(self.poll_product(cx));
        if !self.source_closed {
            let Ok(mut body) = self.body.try_lock() else {
                return Poll::Pending;
            };
            if let Some(source) = &body.session {
                std::task::ready!(source.poll_closed(cx)).map_err(health)?;
            }
            if let Some(cpu) = &body.cpu {
                std::task::ready!(cpu.poll_closed(cx)).map_err(health)?;
            }
            let retired = (
                body.session.take(),
                body.cpu.take(),
                body.start.take(),
                body.original.take(),
            );
            drop(body);
            let observation = self
                .wake
                .observation
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            // Clear only after actual source/CPU exit, with all foreign Drops
            // outside both receiving locks.
            drop(observation);
            drop(retired);
            drop(self.cpu.take());
            self.source_closed = true;
        }
        let observed = std::task::ready!(
            self.io
                .as_ref()
                .unwrap()
                .poll_actual_quiescent_continuing(cx)
        )?;
        if let Some(failure) = observed.into_ordinary_failure() {
            self.ordinary_io_failure.get_or_insert(failure);
        }
        Poll::Ready(Ok(()))
    }
}
impl GovernedStatementAction for Action {
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.state.as_mut().unwrap().poll_action(owner, cx)
    }
    fn external_effect_disposition(
        &self,
    ) -> Option<novarocks_query::api::StatementExternalEffectDisposition> {
        self.state
            .as_ref()
            .and_then(|state| state.wake.publication_fact().0)
            .map(crate::query::external_effect_from_lake)
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.state.as_ref().and_then(State::local_health)
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(health(WorkError::Conflict));
        }
        if let Some(mut state) = self.state.take() {
            let local_delivery = (state.origin.take(), state.local.take());
            *target = Some(Box::new(Residual { state }));
            // Stable receiver precedes notification/last delivery alias Drop.
            drop(local_delivery);
        }
        Ok(())
    }
}
impl GovernedStatementResidual for Residual {
    fn local_cleanup_pending(&self) -> bool {
        true
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        self.state
            .poll_close(cx)
            .map_ok(|()| ResidualDisposition::Retired)
    }
}
struct Effects {
    body: Arc<tokio::sync::Mutex<Body>>,
}
async fn run_product(
    body: Arc<tokio::sync::Mutex<Body>>,
) -> Result<MaintenanceActionOutcome, TerminalError> {
    let (product, target, older) = {
        let b = body.lock().await;
        (b.product.clone(), b.target.clone(), b.older_than)
    };
    product
        .execute_user_action(
            &Effects { body },
            MaintenanceActionRequest::RemoveOrphanFiles {
                target,
                older_than_ms: older,
            },
        )
        .await
}
impl TableMaintenanceEffectPort for Effects {
    fn reject_user_action_on_mv<'a>(
        &'a self,
        target: &'a MaintenanceTarget,
    ) -> MaintenanceFuture<'a, Result<(), novarocks_table_maintenance::runtime::TerminalError>>
    {
        Box::pin(reject_mv(self.body.clone(), target))
    }
    fn execute_metadata<'a>(
        &'a self,
        _request: MaintenanceActionRequest,
    ) -> MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>> {
        Box::pin(async {
            Err(TerminalError::pre_effect_failed(
                "cleanup Source cannot dispatch a metadata command",
            ))
        })
    }
    fn begin_rewrite<'a>(
        &'a self,
        _target: &'a MaintenanceTarget,
        _intent: RewriteIntent,
    ) -> MaintenanceFuture<'a, Result<Box<dyn DistributedRewriteSession + 'a>, String>> {
        Box::pin(async { Err("cleanup Source cannot dispatch a rewrite".into()) })
    }

    fn execute_cleanup<'a>(
        &'a self,
        _target: &'a MaintenanceTarget,
        _older: i64,
    ) -> MaintenanceFuture<'a, Result<MaintenanceActionOutcome, TerminalError>> {
        Box::pin(execute_cleanup(self.body.clone()))
    }
}
async fn reject_mv(
    original: Arc<tokio::sync::Mutex<Body>>,
    target: &MaintenanceTarget,
) -> Result<(), TerminalError> {
    let mut body = original.lock().await;
    if let Some(step) = &body.engine.mv_step {
        if step.target.table() != &RequestScopedMaintenanceEngine::target_identity(target)? {
            return Err(TerminalError::pre_effect_failed(
                "MV cleanup target changed",
            ));
        }
        body.guarded_object = Some(step.target.object().clone());
        return Ok(());
    }
    let route = crate::catalog_application::resolver::ResolvedTableTarget {
        connector_name: body.cleanup_session.descriptor().connector_name.clone(),
        catalog: target.catalog.clone(),
        namespace: target.namespace.clone(),
        table: target.table.clone(),
    };
    let cpu = body.cpu.as_ref().ok_or_else(|| {
        TerminalError::pre_effect_failed("cleanup original metadata CPU is absent")
    })?;
    let guarded = crate::mv::domain::iceberg_guard::guarded_iceberg_table_object_with_cpu(
        &body.planning,
        &route,
        crate::mv::domain::iceberg_guard::IcebergMvUserMutation::Maintenance,
        body.context.clone(),
        cpu.clone(),
    )
    .await
    .map_err(|error| {
        super::iceberg::retention_format_error(
            super::rewrite_job::guard_terminal_error(error),
            "remove_orphan_files",
            target,
        )
    })?
    .ok_or_else(|| {
        TerminalError::pre_effect_failed("cleanup target has no guarded Iceberg object")
    })?;
    body.guarded_object = Some(guarded);
    Ok(())
}

async fn execute_cleanup(
    original: Arc<tokio::sync::Mutex<Body>>,
) -> Result<MaintenanceActionOutcome, TerminalError> {
    let mut body = original.lock().await;
    let cancellation = body.engine.execution.cancellation().clone();
    let operation_id = ConnectorCleanupOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
    body.engine.trace_mv_operation(operation_id);
    let mv_scope = body
        .engine
        .mv_step
        .as_ref()
        .and_then(|step| step.scope.clone());
    let Body {
        context,
        target,
        older_than,
        retention,
        guarded_object,
        start,
        session,
        cpu,
        cleanup_session,
        original,
        wake,
        ..
    } = &mut *body;
    // The Product has admitted this exact target and run the MV guard.
    *start = Some(ConnectorCleanupAsyncStart {
        mv_scope,
        table: RequestScopedMaintenanceEngine::target_identity(target)?,
        expected_object: guarded_object.take().ok_or_else(|| {
            TerminalError::pre_effect_failed("cleanup requires the original guarded table object")
        })?,
        operation_id,
        older_than_ms: *older_than,
        retention: *retention,
        context: context.clone(),
        original: original
            .as_ref()
            .ok_or_else(|| {
                TerminalError::pre_effect_failed("cleanup original paid scope is absent")
            })?
            .clone(),
    });
    cleanup_session
        .begin_async_in(
            start,
            cpu.as_ref()
                .ok_or_else(|| {
                    TerminalError::pre_effect_failed("cleanup original CPU port is absent")
                })?
                .clone(),
            session,
        )
        .map_err(TerminalError::from_original_cause)?;

    let source = session.as_ref().ok_or_else(|| {
        TerminalError::pre_effect_failed("cleanup original Source was not installed")
    })?;
    *wake.observation.lock().unwrap_or_else(|p| p.into_inner()) = Some(source.observation());

    let output = std::future::poll_fn(|cx| source.poll_output(cx)).await;
    let (disposition, applied) = wake.publication_fact();
    let output = output.map_err(|error| {
        super::iceberg::retention_format_error(
            source_terminal(error, disposition, applied),
            "remove_orphan_files",
            target,
        )
    });
    if let Err(error) = &output {
        let cause = super::iceberg::invalid_procedure_error(error)
            .unwrap_or_else(|| super::rewrite_job::computation_service_error(error.clone()));
        cancellation.fail(&cause);
    }
    // Keep the Product guard through actual source exit. An ordinary business
    // failure in the output is not proof that its physical future exited.
    let exit = std::future::poll_fn(|cx| source.poll_closed(cx)).await;
    let output = output?;
    exit.map_err(|error| source_terminal(error, disposition, applied))?;
    let metrics = output
        .metrics
        .map(|metrics| {
            ProcedureMetrics::from_counts([
                ("processed_manifests_count", metrics.processed_manifests),
                ("active_files_count", metrics.active_files),
                ("scanned_files_count", metrics.scanned_files),
                ("deleted_files_count", metrics.deleted_files),
                ("deleted_bytes", metrics.deleted_bytes),
            ])
        })
        .transpose()
        .map_err(TerminalError::known_committed_finalization_failed)?;
    Ok(MaintenanceActionOutcome::Procedure { metrics })
}

fn source_terminal(
    error: ConnectorError,
    disposition: Option<LakePublicationDisposition>,
    applied: bool,
) -> TerminalError {
    let classify = |detail| match disposition {
        Some(LakePublicationDisposition::CommitUnknown) => TerminalError::commit_unknown(detail),
        Some(LakePublicationDisposition::KnownCommitted) => TerminalError::failed(detail),
        Some(LakePublicationDisposition::KnownUncommitted) => {
            TerminalError::known_uncommitted(detail)
        }
        None => TerminalError::pre_effect_failed(detail),
    };
    let mut terminal = super::iceberg::procedure_connector_terminal(error, classify);
    if applied {
        terminal = terminal.with_effect(novarocks_coordination_types::ExecutionEffect::External);
    } else if disposition != Some(LakePublicationDisposition::CommitUnknown) {
        terminal = terminal.with_effect(novarocks_coordination_types::ExecutionEffect::None);
    }
    terminal
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
    use novarocks_workload_control::{
        WorkClass, WorkRequest, WorkloadConfig, WorkloadControl, WorkloadShutdownError,
    };

    #[test]
    fn partial_cleanup_keeps_external_effect_with_the_original_failure() {
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_coordination_types::ExecutionEffect;

        use novarocks_connector_api::connector::{
            ConnectorCleanupAsyncOutput, ConnectorCleanupAsyncSource,
        };
        struct Pending;
        impl ConnectorCleanupAsyncSource for Pending {
            fn poll_output(
                &self,
                _: &mut Context<'_>,
            ) -> Poll<Result<ConnectorCleanupAsyncOutput, ConnectorError>> {
                panic!("observing a partial delete must not drive the source")
            }
            fn poll_closed(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
                Poll::Pending
            }
            fn publication_fact(&self) -> (Option<LakePublicationDisposition>, bool) {
                (Some(LakePublicationDisposition::CommitUnknown), true)
            }
        }
        let source = ConnectorCleanupAsyncExecution::from_original(Arc::new(Pending));
        let wake = Wake::default();
        *wake.observation.lock().unwrap() = Some(source.observation());
        let (disposition, confirmed) = wake.publication_fact();
        assert_eq!(disposition, Some(LakePublicationDisposition::CommitUnknown));
        assert!(confirmed);
        let error = ConnectorError::new(ConnectorErrorKind::Cancelled, "original cleanup stopped");
        let terminal = source_terminal(error, disposition, confirmed);
        assert_eq!(terminal.effect, Some(ExecutionEffect::External));
        assert_eq!(
            terminal.selected_failure_fact().unwrap().class(),
            novarocks_failure_types::FailureClass::Control,
        );
    }

    #[test]
    fn cleanup_local_delivery_retires_without_retiring_the_same_root_data() {
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;

        control.mark_ready().unwrap();
        let (root, local) = control
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let occupied = control.snapshot().result_windows.held_positions;
        assert_eq!(occupied.iter().sum::<usize>(), 1);
        let retained = QueryResultCapacityBinding::from_root_owner(&root.owner).unwrap();
        assert!(retained.is_root_backed_internal());
        assert_eq!(
            control.snapshot().result_windows.held_positions,
            occupied,
            "root-only cleanup retention occupies no Internal computation position"
        );
        let allowance = retained.window_alias().track_payload_bytes(16).unwrap();
        let original_bytes = vec![0u8; 16];
        let producer = LocalResultProducer::try_new(
            &root.owner.scope(),
            local.retain_alias(),
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
        )
        .unwrap();
        let report =
            PreparedMaintenanceReport::prepare(producer, MaintenanceReportShape::OrphanCleanup)
                .unwrap();
        let result = report
            .finish_procedure(Some(
                ProcedureMetrics::from_counts(
                    crate::table_maintenance::result::ORPHAN_METRIC_NAMES.map(|name| (name, 1)),
                )
                .unwrap(),
            ))
            .unwrap();
        assert_eq!(result.row_count(), 5);
        assert_eq!(result.columns().len(), 2);
        drop(local);
        drop(result);
        assert_eq!(
            control.snapshot().result_windows.held_positions,
            [0; 4],
            "cleanup residual retention cannot pin the Local delivery window"
        );
        assert_eq!(retained.window_alias().retained_payload_bytes(), 16);
        root.owner.complete();
        root.business.release();
        control.close_admission();
        let stopped = match control.shutdown() {
            Err(error) => error,
            Ok(_) => panic!("original retained data must prevent root drain"),
        };
        let (reason, control) = stopped.into_parts();
        assert_eq!(reason, WorkloadShutdownError::NotDrained);
        drop(original_bytes);
        drop(allowance);
        drop(retained);
        assert!(control.shutdown().is_ok());
    }
}
