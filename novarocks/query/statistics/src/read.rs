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
// software distributed under the Apache License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! SHOW STATS runs in the original SQL Source, with its exact metadata binding.
mod planning;
use crate::{application, show_stats::DisplayStatistics};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_query::session_control::ResidualDisposition;
use planning::{PlanningServices, ReadPlanning};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

#[derive(Debug, Default)]
struct StatisticsReadWake(futures::task::AtomicWaker);
impl novarocks_query::wake::StatusIntakeWake for StatisticsReadWake {
    fn wake(&self) {
        self.0.wake();
    }
}

pub struct StatisticsReadService {
    is_mv: IsMv,
    target_resolver: Arc<dyn application::StatisticsTargetResolver>,
    blocking: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
    runtime: tokio::runtime::Handle,
    views: Arc<dyn novarocks_query::view::ViewService>,
    planning: Option<Arc<dyn planning::PolicyPlanner>>,
}
type IsMv = fn(&novarocks_connector_api::connector::KeyedDocumentView) -> bool;
impl StatisticsReadService {
    pub fn new(
        target_resolver: Arc<dyn application::StatisticsTargetResolver>,
        blocking: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
        runtime: tokio::runtime::Handle,
        views: Arc<dyn novarocks_query::view::ViewService>,
        is_mv: IsMv,
    ) -> Self {
        Self {
            target_resolver,
            blocking,
            runtime,
            views,
            is_mv,
            planning: None,
        }
    }

    pub fn with_planning<V: novarocks_catalog::completion_facts::CatalogViews>(
        mut self,
        completion: novarocks_catalog::completion_facts::CompletionFactOwners<V>,
        dispatch: novarocks_query::cpu::DispatchExecutor,
        functions: Arc<dyn novarocks_sql::compiler::SqlFunctionCatalog>,
        interpreter: Arc<
            novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter,
        >,
        policy: novarocks_functions::ConstantValidation,
    ) -> Self {
        self.planning = Some(Arc::new(PlanningServices {
            completion,
            dispatch,
            functions,
            interpreter,
            policy,
        }));
        self
    }
}

use novarocks_connector_api::connector::StatisticsSummaryReadResult;
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorOperationControlView, ConnectorOriginalResultScope,
    ConnectorOriginalResultScopeCheck, ConnectorRequestContext, ConnectorStatisticsSession,
    ConnectorTableRequest, ConnectorTableResolution, OriginalResultCheckClass as Class,
    OriginalResultCheckError as ScopeFailure, StatisticsCpuPort, StatisticsSummaryReadOriginal,
};
use novarocks_connector_types::{CatalogName, ConnectorTableIdentity};
use novarocks_failure_types::FailureProjection;
use novarocks_query::io_admission::MetadataIoAdmission;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    admitted_query_context::{QueryExecutionContext, QueryResultCapacityBinding},
    api::{LocalResultProducer, StatementBackendHealthFailure},
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_query_results::ResultWindowAlias;
use std::task::{Context, Poll};

struct ReadOriginalCheck {
    control: ConnectorOperationControlView,
    capacity: QueryResultCapacityBinding,
}
impl ConnectorOriginalResultScopeCheck for ReadOriginalCheck {
    fn original_deadline(&self) -> Instant {
        self.control.deadline()
    }
    fn check_active(&self) -> Result<(), ScopeFailure> {
        self.control
            .check_active()
            .map_err(|e| ScopeFailure::new(Class::Control, e))?;
        self.capacity
            .scope()
            .check()
            .map_err(|e| ScopeFailure::new(Class::Admission, e))
    }
}
type Redirection = futures::future::BoxFuture<
    'static,
    Result<
        Option<novarocks_connector_api::connector::ConnectorControlPlanningPin>,
        QueryServiceError,
    >,
>;

struct StatisticsReadAction {
    is_mv: IsMv,
    access: novarocks_access_control::StatementAccess,
    projection: Option<Arc<ReadPlanning>>,
    family: novarocks_result_types::ClientPresentationFamily,
    io: Arc<MetadataIoAdmission>,
    origin: ResultWindowAlias,
    scope: novarocks_query::cancellation::deadlines::StatementContext,
    // Pin the terminal generation before creating a statistics reader.
    route: Option<Redirection>,
    redirected: bool,
    planning: Option<novarocks_connector_api::connector::ConnectorControlPlanningPin>,
    statistics_session: Option<ConnectorStatisticsSession>,
    target: application::StatisticsTableTarget,
    context: Option<ConnectorRequestContext>,
    blocking: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
    runtime: tokio::runtime::Handle,
    cancellation: novarocks_query::cancellation::QueryCancellationView,
    wake: Arc<StatisticsReadWake>,
    cpu: Option<Arc<dyn StatisticsCpuPort>>,
    metadata_cpu: Option<Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>>,
    source: Option<Arc<dyn StatisticsSummaryReadOriginal>>,
    future: Option<novarocks_connector_api::connector::StatisticsSessionFuture<'static, ()>>,
    outcome: Option<Result<DisplayStatistics, QueryServiceError>>,
    receiver: Arc<Mutex<Option<Result<DisplayStatistics, QueryServiceError>>>>,
    io_failure: Option<StatementError>,
    health_failure: Option<StatementBackendHealthFailure>,
    started: bool,
    read_finished: bool,
    closed: bool,
}
struct StatisticsReadResidual {
    original: StatisticsReadAction,
}
fn service_error(e: impl ToString) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, e.to_string())
}
fn work_error(error: StatementError) -> QueryServiceError {
    QueryServiceError::from_execution_failure(
        novarocks_query::execution_error::ExecutionFailureInput::new(
            error.failure_fact(),
            novarocks_execution_types::SafeDetail::truncating(
                "statistics read original workload refused progress",
            ),
            novarocks_query::execution_error::ExecutionFailureSite::Coordinator,
        ),
    )
}
fn connector_error(error: novarocks_connector_types::ConnectorError) -> QueryServiceError {
    if tracing::enabled!(tracing::Level::DEBUG) {
        tracing::debug!(fact = ?error.failure_fact(), error = %error, "Statistics original read failed");
        // Only closed first-party control authors supply private detail. Do not
        // invoke arbitrary SDK Display or use diagnostic text as machine facts.
        let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        for depth in 0..16 {
            let Some(original) = cause else { break };
            if let Some(work) = original.downcast_ref::<StatementError>() {
                tracing::debug!(depth, fact = ?work.failure_fact(), error = %work, "Statistics original read workload refusal");
            }
            if let Some(check) = original.downcast_ref::<ScopeFailure>() {
                tracing::debug!(depth, class = ?check.class(), "Statistics original read scope refusal");
            }
            cause = original.source();
        }
    }
    QueryServiceError::from_failure_cause(
        novarocks_failure_types::SharedFailureCause::from_static_detail(
            error,
            "statistics read source refused its original request",
        ),
    )
}
impl StatisticsReadService {
    pub fn prepare_action(
        &self,
        target: application::StatisticsTableTarget,
        execution: &QueryExecutionContext,
        context: &ConnectorRequestContext,
        family: novarocks_result_types::ClientPresentationFamily,
    ) -> Result<Box<dyn GovernedStatementAction>, application::StatisticsApplicationError> {
        let fail = |e: StatementError| {
            application::StatisticsApplicationError::from_connector_error(
                ConnectorError::compile_interruption(
                    novarocks_scalar_types::CompileControlError::Source(
                        novarocks_failure_types::SharedFailureCause::new(e),
                    ),
                ),
            )
        };
        reject_system_relation(&target)
            .map_err(application::StatisticsApplicationError::from_connector_error)?;
        let views = self
            .views
            .catalog_snapshot()
            .map_err(application::StatisticsApplicationError::new)?;
        if views
            .get(&novarocks_catalog_types::naming::TableIdentity::new(
                &target.catalog,
                &target.namespace,
                &target.table,
            ))
            .is_some()
        {
            return Err(
                application::StatisticsApplicationError::from_connector_error(
                    unsupported_relation("views"),
                ),
            );
        }

        let capacity = execution.result_capacity().ok_or_else(|| {
            application::StatisticsApplicationError::new(
                "SHOW STATS FOR requires its original result capacity",
            )
        })?;
        let origin = capacity.try_window_alias().map_err(fail)?;
        let access = self.target_resolver.statement_access(context)?;
        let planning = self.target_resolver.planning_pin(&target)?;
        let project_error = application::StatisticsApplicationError::from_connector_error;
        let metadata = planning.binding().metadata();
        let (statistics_session, io) = if let Some(profile) = metadata
            .statement_estimate_profile()
            .map_err(project_error)?
        {
            let bytes = std::mem::size_of::<StatisticsReadAction>() as u64;
            (
                None,
                MetadataIoAdmission::new(capacity.scope().clone(), profile, bytes).map_err(fail)?,
            )
        } else {
            if planning.binding().statistics().is_none() {
                return Err(project_error(unsupported_relation(
                    "tables without statistics",
                )));
            }
            // A stored summary is a metadata read. A collection profile can
            // require write access even before the first redirection probe.
            let dependencies = metadata
                .read_planning_initial_dependencies()
                .map_err(project_error)?;
            let io = MetadataIoAdmission::for_original_source(capacity.scope(), dependencies)
                .map_err(fail)?;
            (
                Some(planning.derive_statistics_lease().map_err(project_error)?),
                io,
            )
        };
        let context = context.clone().with_io_admission(io.clone());
        let route = self.planning.as_ref().map(|services| {
            let services = services.clone();
            let context = context.clone();
            let source = planning.clone();
            let target = target.clone();
            Box::pin(async move { services.redirected_pin(context, source, target).await })
                as Redirection
        });
        Ok(Box::new(StatisticsReadAction {
            is_mv: self.is_mv,
            access,
            projection: self
                .planning
                .as_ref()
                .map(|services| ReadPlanning::new(services.clone(), execution)),
            family,
            io,
            origin,
            scope: capacity.scope().clone(),
            route,
            redirected: false,
            planning: Some(planning),
            statistics_session,
            target,
            context: Some(context),
            blocking: self.blocking.clone(),
            runtime: self.runtime.clone(),
            cancellation: execution.cancellation().clone(),
            wake: Arc::new(StatisticsReadWake::default()),
            cpu: None,
            metadata_cpu: None,
            source: None,
            future: None,
            outcome: None,
            receiver: Arc::new(Mutex::new(None)),
            io_failure: None,
            health_failure: None,
            started: false,
            read_finished: false,
            closed: false,
        }))
    }
}
impl StatisticsReadAction {
    fn start_live(&mut self) -> Result<(), QueryServiceError> {
        let pin = self.planning.as_ref().unwrap().clone();
        let context = self.context.as_ref().unwrap().clone();
        let target = self.target.clone();
        let redirected = self.redirected;
        let access = self.access.clone();
        let projection = self.projection.clone();
        let receiver = self.receiver.clone();
        let cancellation = self.cancellation.clone();
        let request = ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: CatalogName::parse(&target.catalog).map_err(service_error)?,
                namespace: Arc::from(target.namespace.as_str()),
                table: Arc::from(target.table.as_str()),
            },
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        };
        self.future = Some(Box::pin(async move {
            let load = async {
                let connector = pin.binding().metadata();
                let metadata =
                    novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
                        connector.as_ref(),
                        request,
                    )
                    .await
                    .map_err(|e| target_error(e, &target, redirected))?;
                let fields = metadata.schema().fields();
                let check_policies = target.check_show_stats(&access, fields).await?;
                let names = application::sql_visible_columns(fields)
                    .into_iter()
                    .map(|field| Arc::from(field.name().as_str()))
                    .collect();
                let estimate = connector
                    .statement_estimate(&metadata, &context)
                    .await
                    .map_err(connector_error)?
                    .unwrap_or_default();
                let input = novarocks_sql::compiler::SqlEstimateInput::Live {
                    names,
                    estimate: Arc::new(estimate),
                };
                if !check_policies {
                    return Ok(planning::display(input));
                }
                let projection = projection
                    .ok_or_else(|| service_error("SHOW STATS requires its statement planner"))?;
                projection
                    .project(
                        &target,
                        &access,
                        planning::Observation {
                            metadata,
                            input: Some(input),
                        },
                        pin,
                        context,
                    )
                    .await
            };
            let result = tokio::select! {
                biased;
                reason=cancellation.cancelled()=>Err(novarocks_query::session_outcome::cancellation_error(reason)),
                result=load=>result,
            };
            *receiver.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
            Ok(())
        }));
        Ok(())
    }
    fn start(&mut self) -> Result<(), QueryServiceError> {
        if self.statistics_session.is_none() {
            return self.start_live();
        }
        let (cpu, metadata) = self
            .blocking
            .connector_creator_cpu()
            .map_err(work_error)?
            .statistics_read_cpu_ports(
                self.origin_scope(),
                self.origin.clone(),
                self.statistics_session.as_ref().unwrap(),
                self.planning.as_ref().unwrap(),
                self.cancellation.clone(),
                self.runtime.clone(),
                self.wake.clone(),
            )
            .map_err(work_error)?;
        self.cpu = Some(cpu.clone());
        self.metadata_cpu = Some(metadata.clone());
        let check = Arc::new(ReadOriginalCheck {
            control: self.context.as_ref().unwrap().original_operation_control(),
            capacity: self.io.root_capacity().map_err(work_error)?,
        });
        let request = ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: CatalogName::parse(&self.target.catalog).map_err(service_error)?,
                namespace: Arc::from(self.target.namespace.as_str()),
                table: Arc::from(self.target.table.as_str()),
            },
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: self.context.as_ref().unwrap().clone(),
        };
        self.source = Some(
            self.statistics_session
                .as_ref()
                .unwrap()
                .prepare_scoped_summary_read(
                    request,
                    ConnectorOriginalResultScope::from_original(check),
                )
                .map_err(connector_error)?,
        );
        // The whole Source is installed independently before the F exists.
        let source = self.source.as_ref().unwrap().clone();
        let planning = self.planning.as_ref().unwrap().clone();
        let target = self.target.clone();
        let redirected = self.redirected;
        let context = self.context.as_ref().unwrap().clone();
        let receiver = self.receiver.clone();
        let is_mv = self.is_mv;
        let access = self.access.clone();
        let projection = self.projection.clone();
        let cancellation = self.cancellation.clone();
        self.future = Some(Box::pin(async move {
            let result = async {
                let fields = source.clone().prepare(metadata.clone()).await
                    .map_err(|error| target_error(error, &target,redirected))?;
                let mut check_policies = false;
                if let Some(fields) = fields {
                    check_policies = tokio::select! {
                        biased;
                        reason = cancellation.cancelled() => {
                            return Err(novarocks_query::session_outcome::cancellation_error(reason));
                        }
                        checked = target.check_show_stats(&access, &fields) => checked?,
                    };
                    let enabled = novarocks_query::preparation::statistics::statistics_enabled(planning.binding(), &context)
                        .map_err(connector_error)?;
                    source.clone().read(enabled, cpu.clone(), metadata).await
                        .map_err(|error| target_error(error, &target,redirected))?;
                }
                let result = read_summary(is_mv,source, cpu, planning.clone(), target.clone(), context.clone()).await
                    .map_err(|error| target_error(error, &target,redirected))?;
                if !check_policies {
                    return Ok(DisplayStatistics::from_read(result.summary,result.binding.metadata.schema().fields()));
                }
                let projection = projection.ok_or_else(|| service_error("SHOW STATS requires its statement planner"))?;
                let observed=planning::Observation{metadata:result.binding.metadata,input:result.summary.map(novarocks_sql::compiler::SqlEstimateInput::Stored)};
                projection.project(&target, &access, observed, planning, context).await
            }.await;
            let mut slot = receiver.lock().unwrap_or_else(|poison| poison.into_inner());
            assert!(slot.is_none(), "one original SHOW STATS result");
            *slot = Some(result);
            Ok(())
        }));
        Ok(())
    }
    fn origin_scope(&self) -> &novarocks_query::cancellation::deadlines::StatementContext {
        // Original alias identity is checked by prepare and poll_action. CPU
        // admission still authenticates its bound scope and full D itself.
        &self.scope
    }
    fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), QueryServiceError>> {
        self.wake.0.register(cx.waker());
        if let Some(route) = self.route.as_mut() {
            let target = std::task::ready!(route.as_mut().poll(cx));
            self.route = None;
            if let Some(pin) = target? {
                self.target.catalog = pin.binding().descriptor().catalog_name.as_str().to_owned();
                self.redirected = true;
                self.statistics_session = if pin
                    .binding()
                    .metadata()
                    .statement_estimate_profile()
                    .map_err(connector_error)?
                    .is_some()
                {
                    None
                } else {
                    if pin.binding().statistics().is_none() {
                        return Poll::Ready(Err(connector_error(unsupported_relation(
                            "tables without statistics",
                        ))));
                    }
                    Some(pin.derive_statistics_lease().map_err(connector_error)?)
                };
                self.planning = Some(pin);
            }
        }
        if self.future.is_none() && !self.read_finished {
            self.start()?;
        }
        if let Some(future) = self.future.as_mut() {
            let value = std::task::ready!(future.as_mut().poll(cx));
            if let Err(error) = value {
                self.outcome = Some(Err(connector_error(error)));
            }
            self.read_finished = true;
            // No result alias is extracted until actual F destruction finishes.
            drop(self.future.take());
        }
        if let Some(cpu) = self.cpu.as_ref() {
            std::task::ready!(cpu.poll_closed(cx)).map_err(connector_error)?;
        }
        if let Some(projection) = &self.projection {
            std::task::ready!(projection.cpu.poll_closed(cx))
                .map_err(|error| service_error(error.detail()))?;
        }
        if self.outcome.is_none() {
            self.outcome = self
                .receiver
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .take();
            if self.outcome.is_none() {
                return Poll::Ready(Err(service_error("statistics summary receiver is empty")));
            }
        }
        Poll::Ready(Ok(()))
    }
}
impl GovernedStatementAction for StatisticsReadAction {
    fn reports_progress(&self) -> bool {
        true
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.wake.0.register(cx.waker());
        if !self.origin.belongs_to(owner.scope().results()) {
            return Poll::Ready(Err(service_error("statistics read has a foreign owner")));
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| service_error("statistics read lost original owner"))?;
        if !self.started {
            self.started = self.io.poll_progress(work, cx).map_err(work_error)?;
        } else {
            self.io.poll_continuing(cx).map_err(work_error)?;
        }
        if !self.started {
            return Poll::Pending;
        }
        std::task::ready!(self.poll_read(cx))?;
        let observed = match std::task::ready!(self.io.poll_actual_quiescent_continuing(cx)) {
            Ok(observed) => observed,
            Err(failure) => {
                let error = service_error(failure.detail());
                self.health_failure = Some(failure);
                return Poll::Ready(Err(error));
            }
        };
        if let Some(failure) = observed.into_ordinary_failure() {
            self.io_failure.get_or_insert(failure);
        }
        self.closed = true;
        let evidence = self
            .outcome
            .take()
            .expect("original read evidence receiver")?;
        if let Some(failure) = self.io_failure.as_ref() {
            return Poll::Ready(Err(work_error(failure.clone())));
        }
        let window = owner
            .result_window_alias()
            .ok_or_else(|| service_error("statistics read lost original window"))?;
        let producer = LocalResultProducer::try_new_with_error(owner.scope(), window, self.family)?;
        Poll::Ready(
            super::show_stats::render_local(producer, &evidence).map(StatementActionValue::Local),
        )
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.health_failure
            .clone()
            .or_else(|| self.io.health_failure())
            .or_else(|| self.projection.as_ref()?.cpu.local_health_failure())
            .or_else(|| {
                self.cpu
                    .as_ref()
                    .and_then(|cpu| cpu.local_failure())
                    .map(|cause| {
                        StatementBackendHealthFailure::actual_exit_unproven(
                            "statistics read CPU actual exit failed",
                            cause,
                        )
                    })
            })
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(StatementBackendHealthFailure::actual_exit_unproven(
                "statistics read residual is occupied",
                Arc::new(StatementError::Conflict),
            ));
        }
        // Same stable action state, no worker/task or second original owner.
        *target = Some(Box::new(StatisticsReadResidual {
            original: StatisticsReadAction {
                is_mv: self.is_mv,
                access: self.access.clone(),
                projection: self.projection.take(),
                family: self.family,
                io: self.io.clone(),
                origin: self.origin.clone(),
                scope: self.scope.clone(),
                route: self.route.take(),
                redirected: self.redirected,
                planning: self.planning.take(),
                statistics_session: self.statistics_session.take(),
                target: std::mem::replace(
                    &mut self.target,
                    application::StatisticsTableTarget {
                        catalog: String::new(),
                        namespace: String::new(),
                        table: String::new(),
                    },
                ),
                context: self.context.take(),
                blocking: self.blocking.clone(),
                runtime: self.runtime.clone(),
                cancellation: self.cancellation.clone(),
                wake: self.wake.clone(),
                cpu: self.cpu.take(),
                metadata_cpu: self.metadata_cpu.take(),
                source: self.source.take(),
                future: self.future.take(),
                outcome: self.outcome.take(),
                receiver: self.receiver.clone(),
                io_failure: self.io_failure.take(),
                health_failure: self.health_failure.take(),
                started: self.started,
                read_finished: self.read_finished,
                closed: self.closed,
            },
        }));
        Ok(())
    }
}
impl StatisticsReadAction {
    fn dispose_inputs(&mut self) -> Result<(), StatementBackendHealthFailure> {
        if let Some(source) = self.source.as_ref() {
            source.close_original().map_err(|cause| {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "statistics read input disposal is unproven",
                    Arc::new(cause),
                )
            })?;
        }
        // The same MIO and original source remain in this residual while
        // lease/context destructors run. A panic cannot refund their payload.
        drop((
            self.context.take(),
            self.statistics_session.take(),
            self.planning.take(),
        ));
        Ok(())
    }
}
impl GovernedStatementResidual for StatisticsReadResidual {
    fn local_cleanup_pending(&self) -> bool {
        true
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        let original = &mut self.original;
        original.wake.0.register(cx.waker());
        if let Some(failure) = original.health_failure.as_ref() {
            return Poll::Ready(Err(failure.clone()));
        }
        if !original.started {
            original.route = None;
        }
        if (original.future.is_some() || original.route.is_some())
            && !original.closed
            && let Err(error) = original.io.poll_continuing(cx)
        {
            original.io_failure.get_or_insert(error);
        }
        if let Some(route) = original.route.as_mut() {
            let _ = std::task::ready!(route.as_mut().poll(cx));
            original.route = None;
        }
        if let Some(future) = original.future.as_mut() {
            let result = std::task::ready!(future.as_mut().poll(cx));
            if let Err(error) = result {
                original.outcome = Some(Err(connector_error(error)));
            }
            original.read_finished = true;
            drop(original.future.take());
        }
        if let Some(cpu) = original.cpu.as_ref() {
            std::task::ready!(cpu.poll_closed(cx)).map_err(|e| {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "statistics read CPU actual exit failed",
                    Arc::new(e),
                )
            })?;
        }
        if let Some(projection) = &original.projection {
            std::task::ready!(projection.cpu.poll_closed(cx))?;
        }
        std::task::ready!(poll_read_io_retirement(
            &original.io,
            &mut original.io_failure,
            &mut original.closed,
            cx
        ))?;
        original.dispose_inputs()?;
        original.closed = true;
        Poll::Ready(Ok(ResidualDisposition::Retired))
    }
}

/// The same source's original bootstrap and request cells prove their own
/// retirement. Business refusal never substitutes for health or actual exit.
fn poll_read_io_retirement(
    io: &Arc<MetadataIoAdmission>,
    ordinary: &mut Option<StatementError>,
    closed: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<Result<(), StatementBackendHealthFailure>> {
    if *closed {
        return Poll::Ready(Ok(()));
    }
    let observed = match io.withdraw_unstarted_in().map_err(|error| {
        StatementBackendHealthFailure::actual_exit_unproven(
            "statistics read bootstrap withdrawal is unproven",
            Arc::new(error),
        )
    })? {
        Some(observed) => observed,
        None => {
            if let Err(error) = io.poll_continuing(cx) {
                ordinary.get_or_insert(error);
            }
            std::task::ready!(io.poll_actual_quiescent_continuing(cx))?
        }
    };
    if let Some(failure) = observed.into_ordinary_failure() {
        ordinary.get_or_insert(failure);
    }
    *closed = true;
    Poll::Ready(Ok(()))
}

fn unsupported_relation(kind: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        format!("SHOW STATS FOR does not support {kind}"),
    )
}
fn reject_system_relation(
    target: &application::StatisticsTableTarget,
) -> Result<(), ConnectorError> {
    if target.catalog.eq_ignore_ascii_case("system")
        || target.namespace.eq_ignore_ascii_case("information_schema")
    {
        return Err(unsupported_relation("system relations"));
    }
    Ok(())
}
fn target_error(
    error: ConnectorError,
    target: &application::StatisticsTableTarget,
    redirected: bool,
) -> QueryServiceError {
    if error.kind() == ConnectorErrorKind::NotFound {
        if redirected {
            return planning::compile_error(
                novarocks_sql::analyze_error::AnalyzeError::table_redirection(
                    "Target table does not exist for redirected table",
                )
                .into(),
            );
        }
        let user = novarocks_sql::analyze_error::AnalyzeError::unknown_table(
            format!(
                "Table '{}.{}.{}' does not exist",
                target.catalog, target.namespace, target.table
            ),
            novarocks_sql_parser::Span::new(0, 0),
        )
        .to_user_error(None);
        QueryServiceError::from_user_error_with_cause(
            user,
            novarocks_failure_types::SharedFailureCause::from_static_detail(
                error,
                "statistics target was not found",
            ),
        )
    } else {
        connector_error(error)
    }
}
async fn read_summary(
    is_mv: IsMv,
    source: Arc<dyn StatisticsSummaryReadOriginal>,
    cpu: Arc<dyn StatisticsCpuPort>,
    planning: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    target: application::StatisticsTableTarget,
    context: ConnectorRequestContext,
) -> Result<StatisticsSummaryReadResult, ConnectorError> {
    std::future::poll_fn(|cx| cpu.poll_closed(cx)).await?;
    let mut received = None;
    source.take_result_in(&mut received)?;
    let result = match received.expect("original summary result") {
        Ok(result) => result,
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
            // A table miss is not evidence of a view. Ask the original view
            // metadata author through the same exact generation and context.
            if let Some(views) = planning.binding().view_metadata() {
                let request = novarocks_connector_api::connector::ConnectorViewRequest {
                    view: novarocks_connector_types::ConnectorViewIdentity {
                        catalog_name: planning.binding().descriptor().catalog_name.clone(),
                        namespace: target.namespace.as_str().into(),
                        view: target.table.as_str().into(),
                    },
                    context,
                };
                match views.prepare_view(request).await {
                    Ok(prepared) => {
                        drop(prepared);
                        return Err(unsupported_relation("views"));
                    }
                    Err(view_error)
                        if matches!(
                            view_error.kind(),
                            ConnectorErrorKind::NotFound | ConnectorErrorKind::Unsupported
                        ) => {}
                    Err(view_error) => return Err(view_error),
                }
            }
            return Err(error);
        }
        Err(error) => return Err(error),
    };
    let documents = planning.derive_document_storage_lease()?;
    let request = novarocks_connector_api::connector::KeyedDocumentObservationRequest {
        owner: documents.owner().clone(),
        catalog_handle: documents.catalog_handle().clone(),
        target: result.binding.metadata.identity.clone(),
        object_id: result.binding.object_id.clone(),
        context,
    };
    let view = documents
        .observe_keyed_documents_async(request)
        .await
        .map_err(|error| match error {
            novarocks_connector_api::connector::document_storage::KeyedDocumentReadError::Invalid(error) => {
                error
            }
            novarocks_connector_api::connector::document_storage::KeyedDocumentReadError::LegacyFormat {
                ..
            } => unsupported_relation("legacy application documents"),
        })?;
    if is_mv(&view) {
        return Err(unsupported_relation("materialized views"));
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
