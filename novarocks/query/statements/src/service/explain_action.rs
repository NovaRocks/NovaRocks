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

//! EXPLAIN runs in the original registered statement, not a second Work role.

use super::read_action::io_source::ReadMetadataIoSource;
use super::read_action::{
    ConnectorClose, ReadServices, ReadStageTail, ReadTail, close_connector, poll_connector_close,
};
use super::statement_computation::StatementStageAdmission;
use super::*;
use crate::service::compiler::{
    ExplainPreparationPorts, PreparedAsyncExplain, PreparedAsyncProfile,
};
use crate::{
    completion_custody::CoordinatorCompletionCustody, planning_cpu::CoordinatorPlanningCpuSource,
};

use crate::admitted_query_context::QueryResultCapacityBinding;
use crate::api::StatementBackendHealthFailure;
use crate::api::{ExecutionOutputObligation, LocalResultProducer, OwnedLocalResult};
use crate::logical_execution::OriginalComputationStart;
use crate::session_control::{
    GovernedActionContext, GovernedStatementAction, GovernedStatementResidual, StatementActionValue,
};
use crate::statement_error::StatementError;
use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorMetadataMaintenanceIoProfile,
};
use novarocks_resource_api::SharedDependency;
use std::task::{Context, Poll};

pub type PreparationFuture = Pin<
    Box<
        dyn Future<
                Output = Result<
                    Result<PreparedExplain, QueryServiceError>,
                    StatementBackendHealthFailure,
                >,
            > + Send,
    >,
>;
pub type RenderProfile = Box<dyn FnOnce() -> Result<Vec<String>, QueryServiceError> + Send>;

/// Waits for the diagnostic snapshot until the statement is cancelled. Dropping
/// it drops the snapshot receiver, which stops further diagnostic retries.
struct SnapshotWait {
    cancelled: Pin<Box<dyn Future<Output = QueryCancellationReason> + Send>>,
    snapshot: Pin<Box<dyn Future<Output = RenderProfile> + Send>>,
}
impl SnapshotWait {
    fn new(
        cancellation: QueryCancellationView,
        snapshot: impl Future<Output = RenderProfile> + Send + 'static,
    ) -> Self {
        Self {
            cancelled: Box::pin(async move { cancellation.cancelled().await }),
            snapshot: Box::pin(snapshot),
        }
    }
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<RenderProfile, QueryCancellationReason>> {
        if let Poll::Ready(reason) = self.cancelled.as_mut().poll(cx) {
            return Poll::Ready(Err(reason));
        }
        let render = std::task::ready!(self.snapshot.as_mut().poll(cx));
        // Rendering needs the statement scope, so check once more before it.
        Poll::Ready(match self.cancelled.as_mut().poll(cx) {
            Poll::Ready(reason) => Err(reason),
            Poll::Pending => Ok(render),
        })
    }
}

use super::{
    compiler::ExplainInput,
    query_session_action::{QueryActionEnvironment, QueryActionInputs},
};

struct ExplainPreparationInput {
    compiler: CoordinatorQueryCompiler,
    topology: WorkerTopologyService,
    role: ClusterRole,
    optimizer_limit: u64,
    sql: String,
    explain: ExplainInput,
    parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
    state: SessionSqlState,
    timing: Option<crate::session_control::ClientQueryTiming>,
    statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    deadline: Option<Instant>,
    cancellation: QueryCancellationView,
    scope: crate::cancellation::deadlines::StatementContext,
    window: ResultWindowAlias,
    connector_source: Arc<crate::completion_custody::CoordinatorCompletionCustody>,
    planning_cpu: Arc<CoordinatorPlanningCpuSource>,
    io: Arc<ReadMetadataIoSource>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
pub struct PreparedExplain {
    pub value: PreparedAsyncExplain,
}
async fn make_explain_preparation(
    input: ExplainPreparationInput,
) -> Result<Result<PreparedExplain, QueryServiceError>, StatementBackendHealthFailure> {
    let prepared: Result<_, QueryServiceError> = async {
        if input.cancellation.is_cancelled() {
            return Err(internal_error(
                "typed statement was cancelled before query compilation began",
            ));
        }
        let presentation = input.state.presentation().copied();
        let statement_time = input.state.statement_time(input.statement_time);
        let (catalog, database, execution, mut optimizer, semantics, property_inputs) =
            input.state.into_query_attempt_inputs();
        if optimizer.optimizer_query_mem_limit_bytes.is_none() {
            optimizer.optimizer_query_mem_limit_bytes = Some(input.optimizer_limit as f64);
        }
        let policy = execution
            .execution_policy()
            .map_err(|error| internal_error(error.to_string()))?;
        let options = query_options_from_session_settings(&execution);
        let capacity = QueryResultCapacityBinding::try_new(&input.scope, input.window)
            .map_err(|e| internal_error(e.to_string()))?;
        let context = RequestContext::admit(
            RequestAdmission::new(
                catalog,
                database,
                input.role,
                Arc::new(StatementWorkers::new(
                    Arc::clone(&input.topology),
                    execution.worker_wait().clone(),
                    input.deadline,
                    input.cancellation.clone(),
                )),
                input.deadline,
                input.cancellation,
                optimizer,
                semantics.with_statement_time(statement_time),
                presentation,
            )
            .with_session_property_inputs(property_inputs)
            .with_execution_policy(policy),
        )
        .with_prepared_parameters(input.parameters)
        .with_result_capacity(capacity.clone())
        .map_err(|e| internal_error(e.to_string()))?;
        #[cfg(novarocks_dev_controls)]
        let context = match input
            .observation
            .as_ref()
            .and_then(|handle| handle.nomination())
        {
            Some(nomination) => context
                .with_test_statement_nomination(Arc::new(nomination))
                .map_err(internal_error)?,
            None => context,
        };
        Ok((context, options, execution.explain_detail()))
    }
    .await;
    let (context, options, detail) = match prepared {
        Ok(value) => value,
        Err(error) => return Ok(Err(error)),
    };
    let value = input
        .compiler
        .prepare_explain_async(
            input.explain,
            detail,
            &context,
            Some(options),
            &input.scope,
            ExplainPreparationPorts {
                connector: &input.connector_source,
                cpu: &input.planning_cpu,
                io: input.io,
                timing: input.timing,
                query_local_overlays: Vec::new(),
                original_context: None,
            },
        )
        .await?;
    Ok(value
        .map(|value| PreparedExplain { value })
        .map_err(|e| routed_execution_service_error(routed_compiler_failure(e, &input.sql))))
}
struct ProfileDiagnosticInput {
    ready: crate::preparation::profile::ReadyProfileComputation,
    completion: crate::completion::PreparedQueryCompletion,
}
async fn wait_profile_snapshot(mut input: ProfileDiagnosticInput) -> RenderProfile {
    let snapshot = input.ready.wait_diagnostics().await;
    Box::new(move || {
        input
            .completion
            .complete_profile_observation(&input.ready, snapshot.as_deref().map_err(|e| *e))
            .map_err(internal_error)
    })
}

enum ExplainResult {
    Json(String),
    LogicalJson(String),
    Valid,
    Lines(Vec<String>),
}

pub struct ExplainStatementAction {
    family: novarocks_result_types::ClientPresentationFamily,
    // Outside the polled preparation F: async unwind may destroy its fields.
    connector_source: Arc<crate::completion_custody::CoordinatorCompletionCustody>,
    planning_cpu: Arc<CoordinatorPlanningCpuSource>,
    prefix: Option<Arc<dyn ExplainPrefix>>,
    preparation_health: Option<StatementBackendHealthFailure>,
    connector_close: Option<ConnectorClose>,
    connector_close_result: Option<Result<(), StatementBackendHealthFailure>>,
    tail: Option<Box<ReadTail>>,
    bootstrap_ready: bool,
    result_transferred: bool,
    error: Option<QueryServiceError>,
    preparation: Option<PreparationFuture>,
    preparation_started: bool,
    prepared: Option<Result<PreparedExplain, QueryServiceError>>,
    profile: Option<Box<PreparedAsyncProfile>>,
    capacity: Option<QueryResultCapacityBinding>,
    original: OriginalComputationStart,
    execution: Option<Result<ExecutionOutputObligation, QueryExecutionError>>,
    diagnostics: Option<SnapshotWait>,
    /// Cancelled while waiting for the snapshot. The launched read retires in
    /// the background.
    abandoned: bool,
    raw_result: Option<Result<ExplainResult, QueryServiceError>>,
    local: Option<OwnedLocalResult>,
    launcher: Arc<dyn LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
impl GovernedStatementAction for ExplainStatementAction {
    fn reports_progress(&self) -> bool {
        true
    }
    fn local_health_failure(&self) -> Option<crate::api::StatementBackendHealthFailure> {
        self.preparation_health
            .clone()
            .or_else(|| self.planning_cpu.local_health_failure())
            .or_else(|| self.connector_source.local_health_failure())
            .or_else(|| {
                self.prefix
                    .as_ref()
                    .and_then(|prefix| prefix.local_health_failure())
            })
            .or_else(|| {
                self.connector_close_result
                    .as_ref()
                    .and_then(|result| result.as_ref().err().cloned())
            })
            .or_else(|| {
                self.tail.as_ref().and_then(|tail| {
                    tail.health
                        .clone()
                        .or_else(|| tail.services.io().health_failure())
                        .or_else(|| tail.read_stage.stage.local_health_failure())
                })
            })
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if self.result_transferred && self.tail.is_some() {
            if target.is_some() {
                return Err(StatementBackendHealthFailure::actual_exit_unproven(
                    "EXPLAIN residual receiver is occupied",
                    Arc::new(StatementError::Conflict),
                ));
            }
            *target = self
                .tail
                .take()
                .map(|tail| tail as Box<dyn GovernedStatementResidual>);
        }
        Ok(())
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let polled = self.poll_explain(owner, cx);
        let result = match polled {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result,
        };
        let cancellation = owner.query_cancellation();
        let Some(reason) = cancellation.reason() else {
            return Poll::Ready(result);
        };
        // Preserve an already selected execution fact; otherwise retain the
        // original public cancellation policy and its compile-control sidecar.
        Poll::Ready(match result {
            Err(error) if error.execution_failure().is_some() => Err(error),
            Err(error) => {
                Err(cancellation_error(reason).with_compile_control(error.compile_control_error()))
            }
            Ok(value) => {
                drop(value);
                Err(cancellation_error(reason))
            }
        })
    }
}
impl ExplainStatementAction {
    fn poll_explain(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        if !self.preparation_started && owner.cancellation().reason().is_some() {
            self.error.get_or_insert_with(|| {
                internal_error(
                    "typed statement was cancelled before prepared query execution began",
                )
            });
        }
        if let Some(tail) = self.tail.as_mut() {
            let work = owner
                .execution_owner_slot()
                .as_ref()
                .expect("EXPLAIN retains its original Root");
            match tail.services.io().poll_progress(work, cx) {
                Ok(ready) => self.bootstrap_ready |= ready,
                Err(error) => {
                    self.error.get_or_insert_with(|| {
                        QueryServiceError::from_failure_cause(
                            novarocks_failure_types::SharedFailureCause::new(error),
                        )
                    });
                }
            }
        }
        if !self.bootstrap_ready && self.error.is_none() {
            return Poll::Pending;
        }
        // Once polled, preparation remains in this Source through its actual
        // return and completed-F Drop, including cancellation and business Err.
        if self.error.is_some() && !self.preparation_started {
            drop(self.preparation.take());
        }
        if let Some(future) = self.preparation.as_mut() {
            self.preparation_started = true;
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(value)) => {
                    if let Err(error) = &value {
                        owner.query_cancellation().fail(error);
                    }
                    self.prepared = Some(value);
                }
                Poll::Ready(Err(health)) => {
                    self.preparation_health = Some(health);
                    return Poll::Pending;
                }
            }
            if self.connector_source.local_health_failure().is_some() {
                return Poll::Pending;
            }
            drop(self.preparation.take());
        }
        match poll_connector_close(
            &mut self.connector_close,
            &mut self.connector_close_result,
            cx,
        ) {
            Poll::Pending | Poll::Ready(Err(_)) => return Poll::Pending,
            Poll::Ready(Ok(())) => {}
        }
        if let Some(prepared) = self.prepared.take() {
            match prepared {
                Err(error) => {
                    self.error.get_or_insert(error);
                }
                Ok(PreparedExplain {
                    value: PreparedAsyncExplain::LogicalJson(body),
                }) => self.raw_result = Some(Ok(ExplainResult::LogicalJson(body))),
                Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Json(body),
                }) => self.raw_result = Some(Ok(ExplainResult::Json(body))),
                Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Valid,
                }) => self.raw_result = Some(Ok(ExplainResult::Valid)),
                Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Lines(lines),
                }) => self.raw_result = Some(Ok(ExplainResult::Lines(lines))),
                Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Profile(profile),
                }) => {
                    self.profile = Some(profile);
                }
            }
        }
        if self.error.is_none()
            && let Some(error) = self
                .tail
                .as_ref()
                .and_then(|tail| tail.services.io().original())
                .and_then(|io| io.failure())
        {
            self.error = Some(QueryServiceError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            ));
        }
        if self.error.is_none()
            && self
                .profile
                .as_ref()
                .is_some_and(|profile| profile.computation.is_some())
        {
            if owner.cancellation().reason().is_some() {
                self.error = Some(internal_error(
                    "typed statement was cancelled before prepared query execution began",
                ));
            } else {
                let tail = self
                    .tail
                    .as_mut()
                    .expect("Profile has its original metadata and stage Source");
                let io = tail
                    .services
                    .io()
                    .original()
                    .expect("EXPLAIN preparation installed original metadata source");
                let work = owner
                    .execution_owner_slot()
                    .as_ref()
                    .expect("same EXPLAIN Root");
                match tail.read_stage.stage.poll_admit(&io, work, cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => self.error = Some(error),
                    Poll::Ready(Ok(())) => {}
                }
                if self.error.is_none()
                    && self.capacity.is_none()
                    && let Err(error) = tail
                        .read_stage
                        .stage
                        .install_internal_read_capacity_in(&io, &mut self.capacity)
                {
                    self.error = Some(error);
                }
                if self.error.is_none() {
                    self.original.bind_statement_execution(owner);
                    match self.launcher.start_computation_in(
                        &mut self.profile.as_mut().expect("original Profile").computation,
                        tail.read_stage.stage.owner_slot(),
                        self.capacity
                            .as_ref()
                            .expect("original positive Internal stage capacity"),
                        &io,
                        &mut self.original,
                        #[cfg(novarocks_dev_controls)]
                        self.observation.clone(),
                    ) {
                        Err(error) => self.error = Some(governed_query_execution_error(error)),
                        Ok(()) => tail
                            .read_stage
                            .observe_start_in(&mut self.original.exit, &mut tail.health),
                    }
                }
            }
        }
        if let Some(future) = self.original.ready.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(value) => self.execution = Some(value),
            }
            drop(self.original.ready.take());
        }
        if let Some(execution) = self.execution.take() {
            match execution {
                Err(error) => {
                    self.error
                        .get_or_insert_with(|| governed_query_execution_error(error));
                }
                Ok(execution) => {
                    let ready = match execution
                        .ready_token()
                        .copied()
                        .ok_or_else(|| internal_error("Profile has no computation Ready token"))
                        .and_then(|token| {
                            self.profile
                                .as_mut()
                                .expect("started Profile")
                                .output
                                .take_ready(token)
                                .map_err(governed_query_execution_error)
                        }) {
                        Ok(ready) => Some(ready),
                        Err(error) => {
                            self.error.get_or_insert(error);
                            None
                        }
                    };
                    if let Some(ready) = ready {
                        let profile = *self.profile.take().expect("same ready Profile");
                        self.diagnostics = Some(SnapshotWait::new(
                            owner.query_cancellation(),
                            wait_profile_snapshot(ProfileDiagnosticInput {
                                ready,
                                completion: profile.completion,
                            }),
                        ));
                    }
                    drop(execution);
                }
            }
        }
        if let Some(wait) = self.diagnostics.as_mut() {
            match wait.poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(render)) => {
                    self.raw_result = Some(render().map(ExplainResult::Lines))
                }
                Poll::Ready(Err(reason)) => {
                    self.abandoned = true;
                    self.error.get_or_insert_with(|| cancellation_error(reason));
                }
            }
            drop(self.diagnostics.take());
        }
        if self.error.is_none()
            && self.local.is_none()
            && let Some(result) = self.raw_result.take()
        {
            match result {
                Err(error) => self.error = Some(error),
                Ok(result) => {
                    let local = owner
                        .result_window_alias()
                        .ok_or_else(|| internal_error("EXPLAIN has no original result window"))
                        .and_then(|window| {
                            LocalResultProducer::try_new_with_error(
                                owner.scope(),
                                window,
                                self.family,
                            )
                        })
                        .and_then(|producer| match result {
                            ExplainResult::Valid => producer.boolean_result("Valid", true),
                            ExplainResult::Json(body) => producer.plan_cell(body),
                            ExplainResult::LogicalJson(body) => producer
                                .plan_cell(body)
                                .map(|value| value.with_logical_deprecation()),
                            ExplainResult::Lines(lines) => {
                                producer.string_result("Explain String", &lines)
                            }
                        });
                    match local {
                        Ok(local) => self.local = Some(local),
                        Err(error) => self.error = Some(error),
                    }
                }
            }
        }
        if let Some(error) = self.error.as_ref() {
            owner.query_cancellation().fail(error);
        }
        if self.error.is_some() || self.local.is_some() {
            if let Some(tail) = self.tail.as_mut() {
                if !tail.read_stage.is_launched() {
                    drop(self.original.input.take());
                    drop(self.original.request.take());
                    drop(self.profile.take());
                }
                drop(self.capacity.take());
                // A launched profile hands the same read tail to residual cleanup.
                // Its final counter window can depend on publication of this result.
                let launched = tail.read_stage.is_launched();
                if !launched || (self.error.is_some() && !self.abandoned) {
                    match tail.poll_business_exit(cx) {
                        Poll::Pending | Poll::Ready(Err(_)) => return Poll::Pending,
                        Poll::Ready(Ok(())) => {}
                    }
                }
                if let Some(error) = tail.services.io().original().and_then(|io| io.failure()) {
                    self.error.get_or_insert_with(|| {
                        QueryServiceError::from_failure_cause(
                            novarocks_failure_types::SharedFailureCause::new(error),
                        )
                    });
                }
            }
            self.result_transferred = true;
            if let Some(error) = self.error.take() {
                return Poll::Ready(Err(error));
            }
            return Poll::Ready(Ok(StatementActionValue::Local(
                self.local.take().expect("sealed original EXPLAIN graph"),
            )));
        }
        Poll::Pending
    }
}

pub(super) fn build_explain_action(
    environment: &QueryActionEnvironment,
    inputs: QueryActionInputs,
    sql: String,
    explain: ExplainInput,
    state: SessionSqlState,
    family: novarocks_result_types::ClientPresentationFamily,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let QueryActionInputs {
        scope,
        deadline,
        cancellation,
        window,
        parameters,
        planning_cpu,
        timing,
        statement_time,
        #[cfg(novarocks_dev_controls)]
        observation,
        #[cfg(novarocks_dev_controls)]
            statement_token: _,
    } = inputs;
    let prepared_scope = scope.clone();
    #[cfg(novarocks_dev_controls)]
    let observation_for_preparation = observation.clone();
    build_scoped_explain(
        environment,
        ExplainActionAdmission {
            scope,
            cancellation: cancellation.clone(),
            family,
            planning_cpu,
            prefix: None,
            preparation_bytes: std::mem::size_of::<ExplainPreparationInput>(),
            #[cfg(novarocks_dev_controls)]
            observation,
        },
        move |services| {
            let scope = prepared_scope;
            let input = ExplainPreparationInput {
                compiler: environment.compiler.clone(),
                topology: environment.topology.clone(),
                role: environment.role,
                optimizer_limit: environment.optimizer_limit,
                sql,
                explain,
                parameters,
                state,
                timing,
                statement_time,
                deadline,
                cancellation,
                scope,
                window,
                connector_source: services.connector.clone(),
                planning_cpu: services.cpu.clone(),
                io: services.io.clone(),
                #[cfg(novarocks_dev_controls)]
                observation: observation_for_preparation,
            };
            Box::pin(make_explain_preparation(input))
        },
    )
}

pub struct ExplainActionAdmission {
    pub scope: crate::cancellation::deadlines::StatementContext,
    pub cancellation: crate::cancellation::QueryCancellationView,
    pub family: novarocks_result_types::ClientPresentationFamily,
    pub planning_cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
    pub prefix: Option<Arc<dyn ExplainPrefix>>,
    pub preparation_bytes: usize,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

pub struct ExplainActionSources {
    pub connector: Arc<CoordinatorCompletionCustody>,
    pub cpu: Arc<CoordinatorPlanningCpuSource>,
    pub io: Arc<ReadMetadataIoSource>,
}

pub fn build_scoped_explain(
    environment: &QueryActionEnvironment,
    admission: ExplainActionAdmission,
    make_preparation: impl FnOnce(ExplainActionSources) -> PreparationFuture,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let ExplainActionAdmission {
        scope,
        cancellation,
        family,
        planning_cpu,
        prefix,
        preparation_bytes,
        #[cfg(novarocks_dev_controls)]
        observation,
    } = admission;
    environment
        .compiler
        .validate_original_read_runtime()
        .map_err(|error| internal_error(error.to_string()))?;
    let profile = explain_preparation_profile(&[], preparation_bytes)
        .map_err(|error| internal_error(error.to_string()))?;
    let io = ReadMetadataIoSource::new(scope.clone(), profile.clone());
    io.configure_read_source(&profile)
        .map_err(|error| internal_error(error.to_string()))?;
    let stage = StatementStageAdmission::new(scope.clone());
    let connector_source = crate::completion_custody::CoordinatorCompletionCustody::new();
    let planning_cpu = planning_cpu.unwrap_or_else(|| {
        environment
            .compiler
            .statement_planning_cpu_source(&cancellation)
    });
    let close_prefix = prefix.clone();
    let close_connector_source = connector_source.clone();
    let close_cpu = planning_cpu.clone();
    let connector_close = Some(Box::pin(async move {
        let prefix_closed = match close_prefix {
            Some(prefix) => prefix.close().await,
            None => Ok(()),
        };
        let connector_closed = close_connector(close_connector_source, close_cpu).await;
        prefix_closed.and(connector_closed)
    }) as ConnectorClose);
    let preparation = make_preparation(ExplainActionSources {
        connector: connector_source.clone(),
        cpu: planning_cpu.clone(),
        io: io.clone(),
    });
    Ok(Box::new(ExplainStatementAction {
        family,
        connector_source,
        prefix,
        planning_cpu,
        preparation_health: None,
        connector_close,
        connector_close_result: None,
        tail: Some(Box::new(ReadTail {
            services: ReadServices::new(io),
            read_stage: ReadStageTail::new(stage),
            health: None,
        })),
        bootstrap_ready: false,
        result_transferred: false,
        error: None,
        preparation: Some(preparation),
        preparation_started: false,
        prepared: None,
        profile: None,
        capacity: None,
        original: OriginalComputationStart::default(),
        execution: None,
        diagnostics: None,
        abandoned: false,
        raw_result: None,
        local: None,
        launcher: Arc::clone(&environment.launcher),
        #[cfg(novarocks_dev_controls)]
        observation,
    }))
}

pub(super) fn explain_preparation_profile(
    dependencies: &[SharedDependency],
    preparation_bytes: usize,
) -> Result<ConnectorMetadataMaintenanceIoProfile, StatementError> {
    let mut dependencies = dependencies.to_vec();
    if !dependencies.contains(&SharedDependency::LocalHost) {
        dependencies.push(SharedDependency::LocalHost);
    }
    ConnectorMetadataMaintenanceIoProfile::try_new(
        std::num::NonZeroUsize::new(1).unwrap(),
        std::num::NonZeroU64::new(
            crate::io_admission::MetadataIoAdmission::request_metadata_bytes(),
        )
        .ok_or(StatementError::ArithmeticOverflow)?,
        std::num::NonZeroU64::new(preparation_bytes as u64)
            .ok_or(StatementError::ArithmeticOverflow)?,
        dependencies,
    )
    .map_err(|_| StatementError::InvalidConfig("local EXPLAIN preparation source declaration"))
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use crate::session_control::{QueryControlService, SessionIdentity};
    #[cfg(test)]
    use crate::session_error::QueryServiceErrorKind;

    use super::*;
    use crate::cancellation::deadlines::StatementContext;
    use crate::cancellation::deadlines::StatementService;
    #[cfg(test)]
    use crate::protocol_delivery::QuerySessionOutput as StatementResult;
    use crate::session_control::GovernedQueryStatementOwner;
    #[cfg(test)]
    use crate::session_control::StatementActionReady;
    use crate::{api::ReservedExecutionIdentity, query_control::QueryApplicationControl};
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::QueryResults;
    #[cfg(test)]
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct NoLaunch;
    impl LogicalExecutionLauncher for NoLaunch {
        #[cfg(novarocks_dev_controls)]
        fn resolve_statement_observation(
            &self,
            _: &novarocks_dev_controls::target_binding::StatementWorkNomination,
        ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
            panic!("this fixture cannot resolve a Statement execution observation")
        }

        fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
            panic!("Local EXPLAIN cannot reserve Work")
        }
        fn start_read_in(
            &self,
            _: &mut Option<crate::completion::PreparedLogicalRead>,
            _: &mut Option<crate::cancellation::deadlines::StatementContext>,
            _: &QueryResultCapacityBinding,
            _: &Arc<crate::service::read_action::io_source::ReadMetadataIoSource>,
            _: &mut OriginalComputationStart,
            #[cfg(novarocks_dev_controls)] _: Option<
                crate::preparation_diagnostics::StatementObservationHandle,
            >,
        ) -> Result<(), QueryExecutionError> {
            panic!("EXPLAIN fixture cannot start ordinary Read")
        }
        fn start_computation_in(
            &self,
            _: &mut Option<crate::logical_execution::PreparedLogicalComputation>,
            _: &mut Option<StatementContext>,
            _: &QueryResultCapacityBinding,
            _: &Arc<crate::io_admission::MetadataIoAdmission>,
            _: &mut OriginalComputationStart,
            #[cfg(novarocks_dev_controls)] _: Option<
                crate::preparation_diagnostics::StatementObservationHandle,
            >,
        ) -> Result<(), QueryExecutionError> {
            panic!("Local EXPLAIN cannot start backend work")
        }
    }
    pub type Statement = (
        StatementService,
        QueryResults,
        GovernedQueryStatementOwner,
        crate::session_control::QuerySessionLease,
    );
    pub async fn statement() -> Statement {
        statement_until(None).await
    }
    pub async fn statement_until(deadline: Option<tokio::time::Instant>) -> Statement {
        let control = Arc::new(QueryApplicationControl::default());
        let service = QueryControlService::new(control);
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        let capacity = workload.results.clone();
        workload.admission.open();
        let owner = service
            .begin_queued_governed_query_statement_with_result(
                session.token(),
                &workload.clone(),
                deadline,
                None,
                None,
                ResultWindowClass::Local,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            )
            .await
            .unwrap();
        (workload, capacity, owner, session)
    }
    fn action(
        dispatcher: &crate::cpu::DispatchExecutorOwner,
        preparation: PreparationFuture,
    ) -> ExplainStatementAction {
        ExplainStatementAction {
            family: novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
            connector_source: crate::completion_custody::CoordinatorCompletionCustody::new(),
            planning_cpu: CoordinatorPlanningCpuSource::new(dispatcher.executor()),
            preparation_health: None,
            prefix: None,
            connector_close: None,
            connector_close_result: Some(Ok(())),
            tail: None,
            bootstrap_ready: true,
            result_transferred: false,
            error: None,
            preparation: Some(preparation),
            preparation_started: false,
            prepared: None,
            profile: None,
            capacity: None,
            original: OriginalComputationStart::default(),
            execution: None,
            diagnostics: None,
            abandoned: false,
            raw_result: None,
            local: None,
            launcher: Arc::new(NoLaunch),
            #[cfg(novarocks_dev_controls)]
            observation: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn prepared_explain_wait_leaves_backend_runtime_free_to_poll_first_send() {
        let (_workload, capacity, mut owner, _session) = statement().await;
        let (send, receive) = futures::channel::oneshot::channel();
        let dispatcher = crate::cpu::DispatchExecutorOwner::new();
        let mut action = action(
            &dispatcher,
            Box::pin(async move {
                receive.await.unwrap();
                Ok(Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Lines(vec!["observed".into()]),
                }))
            }),
        );
        let produce = futures::future::poll_fn(|cx| {
            let window = owner.result_window_alias();
            action.poll_action(&mut owner.action_context(window.as_ref()), cx)
        });
        let signal = async move {
            tokio::task::yield_now().await;
            send.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(produce, signal);
        let StatementActionValue::Local(local) = result.unwrap() else {
            panic!("real closed Local output")
        };
        assert_eq!(local.row_count(), 1);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(action);
        drop(local);
        owner.finish();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn json_explain_publishes_the_document_in_the_original_local_window() {
        let (_workload, capacity, mut owner, _session) = statement().await;
        let dispatcher = crate::cpu::DispatchExecutorOwner::new();
        let mut action = action(
            &dispatcher,
            Box::pin(async {
                Ok(Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Json("{\n  \"x\": \"表\"\n}".into()),
                }))
            }),
        );
        let result = futures::future::poll_fn(|cx| {
            let window = owner.result_window_alias();
            action.poll_action(&mut owner.action_context(window.as_ref()), cx)
        })
        .await;
        let StatementActionValue::Local(local) = result.unwrap() else {
            panic!("expected a Local JSON plan")
        };
        assert_eq!(local.row_count(), 1);
        assert_eq!(local.columns().next().unwrap().name, "Query Plan");
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop((local, action));
        owner.finish();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn validation_delivers_one_non_nullable_boolean_in_the_local_window() {
        let (_workload, capacity, mut owner, _session) = statement().await;
        let dispatcher = crate::cpu::DispatchExecutorOwner::new();
        let mut action = action(
            &dispatcher,
            Box::pin(async {
                Ok(Ok(PreparedExplain {
                    value: PreparedAsyncExplain::Valid,
                }))
            }),
        );
        let result = futures::future::poll_fn(|cx| {
            let window = owner.result_window_alias();
            action.poll_action(&mut owner.action_context(window.as_ref()), cx)
        })
        .await;
        let StatementActionValue::Local(local) = result.unwrap() else {
            panic!("expected a Local validation result");
        };
        assert_eq!(local.row_count(), 1);
        {
            let mut columns = local.columns();
            let column = columns.next().unwrap();
            assert_eq!(column.name, "Valid");
            assert_eq!(column.kind, crate::api::LocalColumnKind::Boolean);
            assert!(!column.nullable);
            assert_eq!(columns.len(), 0);
        }
        let mut cursor = local.into_cursor();
        let mut bytes = [0; 64];
        let turn = cursor.step(&mut bytes).unwrap();
        assert_eq!(turn.completed_rows, 1);
        assert_eq!(&bytes[..turn.emitted_bytes], b"\x06\x00\x00\x00[true]");
        drop(cursor);
        drop(action);
        owner.finish();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn prepared_explain_checks_cancellation_before_dispatch() {
        let (_workload, capacity, mut owner, _session) = statement().await;
        let polls = Arc::new(AtomicUsize::new(0));
        let inside = Arc::clone(&polls);
        let dispatcher = crate::cpu::DispatchExecutorOwner::new();
        let mut action = action(
            &dispatcher,
            Box::pin(futures::future::poll_fn(move |_| {
                inside.fetch_add(1, Ordering::SeqCst);
                Poll::Pending
            })),
        );
        owner
            .execution_owner_slot()
            .as_ref()
            .unwrap()
            .cancel(novarocks_query_admission::CancellationReason::Requested);
        let result = futures::future::poll_fn(|cx| {
            let window = owner.result_window_alias();
            action.poll_action(&mut owner.action_context(window.as_ref()), cx)
        })
        .await;
        let Err(error) = result else {
            panic!("cancelled preparation cannot deliver a result");
        };
        assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted);
        assert_eq!(
            error.user_error().expect("typed cancellation").message(),
            "Query execution cancellation was requested"
        );
        assert_eq!(
            error
                .execution_failure()
                .expect("original cancellation fact")
                .site(),
            crate::execution_error::ExecutionFailureSite::Coordinator
        );
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(action);
        owner.finish();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn occupied_protocol_destination_preserves_original_ready_and_owner() {
        let (_workload, _capacity, owner, _session) = statement().await;
        let token = owner.token();
        let mut source = Some(StatementActionReady::new(
            Ok(StatementActionValue::Ok(
                crate::session_control::StatementCommandCompletion::new(0),
            )),
            owner,
        ));
        let mut target = Some(StatementResult::Ok);
        assert!(StatementActionReady::transfer_protocol_in(&mut source, &mut target).is_err());
        assert_eq!(source.as_ref().unwrap().owner.token(), token);
        assert!(matches!(target, Some(StatementResult::Ok)));
        target = None;
        StatementActionReady::transfer_protocol_in(&mut source, &mut target).unwrap();
        assert!(source.is_none());
        let StatementResult::GovernedCompletion(result) = target.take().unwrap() else {
            panic!("same governed completion")
        };
        let (completion, mut protocol) = result.into_parts();
        assert_eq!(completion.count(), Some(0));
        assert_eq!(
            protocol.complete(),
            crate::session_control::GovernedStatementFinishOutcome::Completed
        );
    }

    /// The original read tail of an execution that has not exited.
    fn launched_tail(
        owner: &mut GovernedQueryStatementOwner,
        case: &mut Option<crate::coordination::LogicalExecutionExitObserver>,
    ) -> Box<ReadTail> {
        let scope = owner.scope().clone();
        let profile = explain_preparation_profile(&[], 1).unwrap();
        let io = ReadMetadataIoSource::new(scope.clone(), profile.clone());
        io.configure_read_source(&profile).unwrap();
        // A read is launched only after its metadata I/O has started.
        let started = io.poll_progress(
            owner.execution_owner_slot().as_ref().unwrap(),
            &mut Context::from_waker(std::task::Waker::noop()),
        );
        assert!(started.unwrap());
        let mut tail = Box::new(ReadTail {
            services: ReadServices::new(io),
            read_stage: ReadStageTail::new(StatementStageAdmission::new(scope)),
            health: None,
        });
        tail.read_stage.observe_start_in(case, &mut tail.health);
        tail
    }

    pub fn waiting(
        dispatcher: &crate::cpu::DispatchExecutorOwner,
        owner: &mut GovernedQueryStatementOwner,
        case: &mut Option<crate::coordination::LogicalExecutionExitObserver>,
        snapshot: impl Future<Output = RenderProfile> + Send + 'static,
    ) -> ExplainStatementAction {
        let mut action = action(dispatcher, Box::pin(futures::future::pending()));
        action.preparation = None;
        action.preparation_started = true;
        action.tail = Some(launched_tail(owner, case));
        action.diagnostics = Some(SnapshotWait::new(owner.query_cancellation(), snapshot));
        action
    }

    impl ExplainStatementAction {
        pub fn has_rendered_result(&self) -> bool {
            self.raw_result.is_some()
        }
    }
    pub fn computing(
        dispatcher: &crate::cpu::DispatchExecutorOwner,
        owner: &mut GovernedQueryStatementOwner,
        exit: &mut Option<crate::coordination::LogicalExecutionExitObserver>,
        ready: Option<crate::api::QueryExecutionFuture>,
    ) -> ExplainStatementAction {
        let mut action = action(dispatcher, Box::pin(futures::future::pending()));
        action.preparation = None;
        action.preparation_started = true;
        action.tail = Some(launched_tail(owner, exit));
        action.original.ready = ready;
        action
    }
}

/// An optional planning source retained across cancellation and preparation unwind.
#[async_trait::async_trait]
pub trait ExplainPrefix: Send + Sync {
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure>;
    async fn close(&self) -> Result<(), StatementBackendHealthFailure>;
}
