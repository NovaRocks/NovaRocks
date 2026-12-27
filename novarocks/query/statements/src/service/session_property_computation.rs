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

//! One frozen SET computation runs on the original supervised planning CPU.
use super::QueryFamily;
use super::property_cpu_context::PropertyCpuContext;
use crate::cancellation::deadlines::StatementContext;
use crate::sql::session::registry::{
    SessionCatalogPropertyPort, SessionPropertyRegistry, SessionPropertyType,
    sql_session_property_error_at,
};
use crate::sql::{session::SessionSqlState, session_admit::SessionAdmitError};
use crate::{session_effects::SessionEffects, session_error::QueryServiceError};
use novarocks_expression::RequiredExpressionRowError;
use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
use novarocks_query_results::ResultWindowAlias;
use novarocks_scalar_types::{
    CompilePhase, PureCompileControl, TemporalValue, TimeZoneKey, ValueKind,
};
use novarocks_sql::compiler::{
    RequiredConstantInput, RequiredConstantRequest, RequiredConstantTarget, SqlCompileControl,
    SqlCompileError, SqlConstantEvaluationError, SqlFunctionCatalog, SqlPlannerTableSnapshot,
    prepare_required_constant,
};
use novarocks_sql_parser::{Span, ast};
use std::sync::{Arc, RwLock};

/// Semantic input from a typed statement owner. P09 moves the original
/// qualified name, expression and statement range into these fields.
pub enum ScopedSessionMutation {
    Set {
        name: ast::ObjectName,
        value: ast::Expr,
    },
    Reset {
        name: ast::ObjectName,
        span: Span,
    },
    SetTimeZone(ast::TrinoSetTimeZone),
}

pub struct SessionPropertyMutation {
    pub mutation: Box<ScopedSessionMutation>,
    pub parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
    pub catalogs: Arc<dyn SessionCatalogPropertyPort>,
}

pub struct SessionPropertyCpuInput {
    pub source: Arc<str>,
    pub mutation: SessionPropertyMutation,
    pub staged: SessionSqlState,
    pub statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    pub registry: Arc<SessionPropertyRegistry>,
    pub interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    pub control: SqlCompileControl,
    pub scope: StatementContext,
    pub window: ResultWindowAlias,
    pub catalog: Arc<RwLock<novarocks_sql::planning::catalog::PlannerMemoryCatalog>>,
    pub functions: Arc<dyn SqlFunctionCatalog>,
    pub policy: novarocks_functions::ConstantValidation,
}
pub struct PreparedSessionProperties {
    pub staged: SessionSqlState,
    pub effects: SessionEffects,
}
impl SessionPropertyCpuInput {
    pub fn run(mut self) -> Result<PreparedSessionProperties, QueryServiceError> {
        let evaluator = SessionPropertyEvaluation {
            interpreter: &self.interpreter,
            sql_semantics: self.staged.statement_sql_semantics(self.statement_time),
            control: &self.control,
            scope: &self.scope,
            window: &self.window,
            catalog: &self.catalog,
            functions: &self.functions,
            policy: self.policy,
            parameters: self.mutation.parameters.as_deref(),
        };
        let effects = self.prepare_scoped(
            &evaluator,
            &self.mutation.mutation,
            self.mutation.catalogs.as_ref(),
        )?;
        // Projection is still CPU work. The live session is untouched until
        // this whole computation has returned and its original worker exited.
        self.staged.apply_effects(&effects)?;
        Ok(PreparedSessionProperties {
            staged: self.staged,
            effects,
        })
    }
    fn prepare_scoped(
        &self,
        evaluator: &SessionPropertyEvaluation<'_>,
        mutation: &ScopedSessionMutation,
        catalogs: &dyn SessionCatalogPropertyPort,
    ) -> Result<SessionEffects, QueryServiceError> {
        self.control
            .checkpoint(CompilePhase::Validate, 0)
            .map_err(QueryServiceError::from_compile_control)?;
        match mutation {
            ScopedSessionMutation::Set { name, value } => {
                let span = value.span();
                let property = self
                    .registry
                    .resolve_sql_property(name, catalogs)
                    .map_err(|error| sql_session_property_error_at(error, &self.source, span))?;
                let evaluated = evaluator.evaluate(
                    &self.staged,
                    value,
                    &property.qualified_name(),
                    property.value_type(),
                )?;
                let validated = property
                    .validate_sql_value(&evaluated, &self.control)
                    .map_err(|error| sql_session_property_error_at(error, &self.source, span))?;
                property
                    .require_connection_replay()
                    .map_err(|error| sql_session_property_error_at(error, &self.source, span))?;
                Ok(SessionEffects::property(validated))
            }
            ScopedSessionMutation::SetTimeZone(node) => {
                let zone = node
                    .time_zone
                    .as_ref()
                    .map(|expression| {
                        evaluator.evaluate_time_zone(&self.staged, expression, &self.source)
                    })
                    .transpose()?;
                self.control
                    .checkpoint(CompilePhase::Validate, 0)
                    .map_err(QueryServiceError::from_compile_control)?;
                self.registry
                    .prepare_trino_time_zone(zone)
                    .map_err(|error| super::internal_error(error.to_string()))
            }
            ScopedSessionMutation::Reset { name, span } => {
                let property = self
                    .registry
                    .resolve_sql_property(name, catalogs)
                    .map_err(|error| sql_session_property_error_at(error, &self.source, *span))?;
                property
                    .require_connection_replay()
                    .map_err(|error| sql_session_property_error_at(error, &self.source, *span))?;
                self.control
                    .checkpoint(CompilePhase::Validate, 0)
                    .map_err(QueryServiceError::from_compile_control)?;
                Ok(SessionEffects::reset_property(property))
            }
        }
    }
}
#[derive(Clone, Copy)]
pub enum PropertyPhase {
    Deadline,
    Admitted,
    // Top-level queries before admission, or DESCRIBE under its own permit.
    All,
}

impl PropertyPhase {
    pub fn before_admission(statement: &QueryFamily) -> Self {
        match statement {
            QueryFamily::Read(_) => Self::All,
            QueryFamily::Explain(_) => Self::Deadline,
            QueryFamily::Show(_) => unreachable!("SHOW has no query properties"),
        }
    }

    fn includes(self, property: &ast::SessionProperty) -> bool {
        match self {
            Self::Deadline => SessionPropertyRegistry::determines_statement_deadline(property),
            Self::Admitted => !SessionPropertyRegistry::determines_statement_deadline(property),
            Self::All => true,
        }
    }
}

pub struct QuerySessionPropertyCpuInput {
    pub phase: PropertyPhase,
    pub source: Arc<str>,
    pub parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
    pub statement: QueryFamily,
    pub original: SessionSqlState,
    pub registry: Arc<SessionPropertyRegistry>,
    pub catalogs: Arc<dyn SessionCatalogPropertyPort>,
    pub context: PropertyCpuContext,
}

pub struct PreparedQuerySession {
    pub statement: QueryFamily,
    pub parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
    pub state: SessionSqlState,
}

impl QuerySessionPropertyCpuInput {
    pub fn run(self) -> Result<PreparedQuerySession, QueryServiceError> {
        let query = self.statement.query();
        let evaluator = SessionPropertyEvaluation {
            interpreter: &self.context.interpreter,
            sql_semantics: self.context.sql_semantics.clone(),
            control: &self.context.control,
            scope: &self.context.scope,
            window: &self.context.window,
            catalog: &self.context.catalog,
            functions: &self.context.functions,
            policy: self.context.policy,
            parameters: self.parameters.as_deref(),
        };
        let state = self.registry.prepare_query_session(
            &self.source,
            query
                .session_properties
                .iter()
                .filter(|property| self.phase.includes(property)),
            &self.original,
            self.catalogs.as_ref(),
            &self.context.control,
            |original, property, value| {
                evaluator.evaluate(
                    original,
                    value,
                    &property.qualified_name(),
                    property.value_type(),
                )
            },
        )?;
        Ok(PreparedQuerySession {
            statement: self.statement,
            parameters: self.parameters,
            state,
        })
    }
}

pub struct QueryContextsCpuInput {
    source: Arc<str>,
    prepared: PreparedQuerySession,
    context: PropertyCpuContext,
}

impl QueryContextsCpuInput {
    pub fn run(mut self) -> Result<PreparedQuerySession, QueryServiceError> {
        if let Some(parameters) = self.prepared.parameters.take() {
            self.prepared.parameters = Some(complete_prepared_context(
                parameters,
                self.prepared.statement.query(),
                &self.context,
                &self.source,
            )?);
        }
        Ok(self.prepared)
    }
}

struct QueryContextsEnvironment {
    registry: Arc<SessionPropertyRegistry>,
    catalogs: Arc<dyn SessionCatalogPropertyPort>,
    source: Arc<str>,
    compiler: super::compiler::CoordinatorQueryCompiler,
    interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    statement_time: novarocks_scalar_types::StatementTimeEnvironment,
}

pub fn complete_prepared_context(
    parameters: Arc<novarocks_sql::compiler::SqlPreparedParameters>,
    query: &ast::Query,
    context: &PropertyCpuContext,
    source: &str,
) -> Result<Arc<novarocks_sql::compiler::SqlPreparedParameters>, QueryServiceError> {
    let needs = parameters.contextual_needs(query);
    if needs.is_empty() || parameters.is_description() {
        return Ok(parameters);
    }
    let compiler_error = |error| {
        super::routed_execution_service_error(super::routed_compiler_failure(
            super::compiler::CoordinatorQueryCompilerError::from_compile(error),
            source,
        ))
    };
    let mut evaluated = Vec::with_capacity(needs.len());
    for need in needs {
        let prepared = {
            let catalog = context.catalog.read().map_err(super::poisoned_state)?;
            prepare_required_constant(RequiredConstantRequest {
                input: need.input(),
                target: need.target(),
                catalog: &SqlPlannerTableSnapshot::new(&*catalog),
                current_database: &context.current_database,
                functions: context.functions.clone(),
                sealed_functions: context.interpreter.sealed_functions(),
                sql_semantics: &context.sql_semantics,
                constant_policy: context.policy,
                control: &context.control,
            })
            .map_err(compiler_error)?
        };
        let value = context
            .interpreter
            .evaluate(prepared, &context.scope, &context.window)
            .map_err(|cause| match cause {
                SqlConstantEvaluationError::Source(cause)
                | SqlConstantEvaluationError::Outer(cause) => {
                    QueryServiceError::from_failure_cause(cause)
                }
                SqlConstantEvaluationError::Control(control) => {
                    QueryServiceError::from_compile_control(control)
                }
                other => super::internal_error(other.to_string()),
            })?;
        evaluated.push(value);
    }
    parameters
        .with_contextual_values(query, evaluated, &context.control)
        .map(Arc::new)
        .map_err(compiler_error)
}

/// First phase of the registered Read/Explain Action. It moves the actual
/// statement through the required CPU and retains the original queue wait.
pub struct QuerySessionPreparation {
    access: novarocks_access_control::StatementAccess,
    source: Arc<crate::planning_cpu::CoordinatorPlanningCpuSource>,
    environment: QueryContextsEnvironment,
    phase: PreparationPhase,
    computation: Option<QuerySessionComputation>,
    effective: Option<PreparedQuerySession>,
    admission: Option<crate::session_control::SessionQueryAdmission>,
    grant: Option<crate::session_control::QueuedQueryGrant>,
    health: Option<crate::api::StatementBackendHealthFailure>,
}

#[derive(Clone, Copy)]
enum PreparationPhase {
    BeforeAdmission,
    Queue,
    Properties,
    Contexts,
    Ready,
}

pub struct QuerySessionPreparationInput {
    pub access: novarocks_access_control::StatementAccess,
    pub source: Arc<str>,
    pub parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
    pub statement: QueryFamily,
    pub original: SessionSqlState,
    pub statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    pub compiler: super::compiler::CoordinatorQueryCompiler,
    pub registry: Arc<SessionPropertyRegistry>,
    pub catalogs: Arc<dyn SessionCatalogPropertyPort>,
    pub interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
}

type QuerySessionComputation = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<
                    Result<PreparedQuerySession, QueryServiceError>,
                    crate::api::StatementBackendHealthFailure,
                >,
            > + Send,
    >,
>;

impl QuerySessionPreparation {
    pub fn new(
        input: QuerySessionPreparationInput,
        source: Arc<crate::planning_cpu::CoordinatorPlanningCpuSource>,
    ) -> Self {
        Self {
            source,
            access: input.access,
            environment: QueryContextsEnvironment {
                source: input.source,
                compiler: input.compiler,
                interpreter: input.interpreter,
                registry: input.registry,
                catalogs: input.catalogs,
                statement_time: input.statement_time,
            },
            phase: PreparationPhase::BeforeAdmission,
            computation: None,
            effective: Some(PreparedQuerySession {
                statement: input.statement,
                parameters: input.parameters,
                state: input.original,
            }),
            admission: None,
            grant: None,
            health: None,
        }
    }

    pub fn local_health_failure(&self) -> Option<crate::api::StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.source.local_health_failure())
    }

    pub fn poll(
        &mut self,
        owner: &mut crate::session_control::GovernedActionContext<'_>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<PreparedQuerySession, QueryServiceError>> {
        use crate::session_outcome::cancellation_error;
        use std::task::Poll;

        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        use PreparationPhase::*;
        loop {
            if let Some(computation) = &mut self.computation {
                let effective = match computation.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(health)) => {
                        self.health = Some(health);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(value)) => value,
                };
                drop(self.computation.take());
                self.effective = Some(effective?);
            }
            let prepared = self.effective.as_ref().expect("the original query input");
            let properties = &prepared.statement.query().session_properties;
            let phase = match self.phase {
                BeforeAdmission => {
                    self.phase = Queue;
                    let phase = PropertyPhase::before_admission(&prepared.statement);
                    if !properties.iter().any(|property| phase.includes(property)) {
                        continue;
                    }
                    Some(phase)
                }
                Queue => {
                    let explain = matches!(prepared.statement, QueryFamily::Explain(_));
                    std::task::ready!(self.poll_admission(owner, cx))?;
                    self.phase = if explain { Properties } else { Contexts };
                    continue;
                }
                Properties => {
                    self.phase = Contexts;
                    if properties
                        .iter()
                        .all(SessionPropertyRegistry::determines_statement_deadline)
                    {
                        continue;
                    }
                    Some(PropertyPhase::Admitted)
                }
                Contexts => {
                    self.phase = Ready;
                    if !prepared.parameters.as_ref().is_some_and(|parameters| {
                        !parameters.is_description()
                            && !parameters
                                .contextual_needs(prepared.statement.query())
                                .is_empty()
                    }) {
                        continue;
                    }
                    None
                }
                Ready => return Poll::Ready(Ok(self.effective.take().expect("prepared query"))),
            };
            let cancellation = owner.query_cancellation();
            if let Some(reason) = cancellation.reason() {
                return Poll::Ready(Err(cancellation_error(reason)));
            }
            let window = owner
                .result_window_alias()
                .filter(|alias| alias.belongs_to(owner.scope().results()))
                .ok_or_else(|| {
                    super::internal_error("query session CPU lacks its original retention")
                })?;
            let control = SqlCompileControl::new(
                owner
                    .cancellation()
                    .deadline()
                    .map(tokio::time::Instant::into_std),
                crate::preparation::planning::sql_cancellation_observation(cancellation.clone()),
            );
            let environment = &self.environment;
            let context = environment.compiler.property_cpu_context(
                prepared.state.current_database().to_owned(),
                prepared
                    .state
                    .statement_sql_semantics(environment.statement_time),
                environment.interpreter.clone(),
                control,
                owner.scope().clone(),
                window,
            );
            let prepared = self.effective.take().expect("original CPU input");
            let source = self.source.clone();
            self.computation = Some(if let Some(phase) = phase {
                let input = QuerySessionPropertyCpuInput {
                    phase,
                    source: environment.source.clone(),
                    parameters: prepared.parameters,
                    statement: prepared.statement,
                    original: prepared.state,
                    registry: environment.registry.clone(),
                    catalogs: environment.catalogs.clone(),
                    context,
                };
                let access = self.access.clone();
                Box::pin(async move {
                    let result = source.evaluate(move || input.run()).await?;
                    if let Ok(prepared) = &result {
                        let properties = prepared
                            .statement
                            .query()
                            .session_properties
                            .iter()
                            .filter(|property| phase.includes(property));
                        tokio::select! {
                            biased;
                            reason = cancellation.cancelled() => return Ok(Err(cancellation_error(reason))),
                            result = prepared.state.property_inputs().check_query_properties(&access, properties) => {
                                if let Err(error) = result {
                                    return Ok(Err(error));
                                }
                            }
                        }
                    }
                    Ok(result)
                })
            } else {
                let input = QueryContextsCpuInput {
                    source: environment.source.clone(),
                    prepared,
                    context,
                };
                Box::pin(async move { source.evaluate(move || input.run()).await })
            });
        }
    }

    fn poll_admission(
        &mut self,
        owner: &mut crate::session_control::GovernedActionContext<'_>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), QueryServiceError>> {
        use std::task::Poll;
        if self.admission.is_none() {
            let state = &self
                .effective
                .as_ref()
                .expect("received the original session CPU")
                .state;
            let timeout = state.execution_settings().query_max_run_time();
            let priority = state
                .property_inputs()
                .query_priority()
                .map_err(crate::sql::session::session_property_error)?;
            use crate::session_control::SessionQueryAdmissionError;
            self.admission = Some(
                owner
                    .queue_after_session_preparation(timeout, priority)
                    .map_err(|error| match error {
                        SessionQueryAdmissionError::BindDeadline(
                            crate::statement_error::StatementError::Admission(
                                novarocks_query_admission::AdmissionError::DeadlineOverflow,
                            ),
                        ) => super::internal_error("query deadline exceeds monotonic clock range"),
                        SessionQueryAdmissionError::BindDeadline(error)
                        | SessionQueryAdmissionError::Queue(error) => {
                            session_query_work_error(owner, error)
                        }
                    })?,
            );
        }
        let grant = match self.admission.as_mut().unwrap().as_mut().poll(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result,
        };
        drop(self.admission.take());
        self.grant = Some(grant.map_err(|error| session_query_work_error(owner, error))?);
        let accepted = owner.accept_session_query_grant_in(&mut self.grant);
        if let Err(error) = accepted {
            drop(self.grant.take());
            return Poll::Ready(Err(session_query_work_error(owner, error)));
        }
        Poll::Ready(Ok(()))
    }
}

fn session_query_work_error(
    owner: &crate::session_control::GovernedActionContext<'_>,
    error: crate::statement_error::StatementError,
) -> QueryServiceError {
    if matches!(error, crate::statement_error::StatementError::Cancelled(_)) {
        let view = owner.query_cancellation();
        if let Some(reason) = view.reason() {
            return crate::session_outcome::cancellation_error(reason);
        }
    }
    if matches!(
        error,
        crate::statement_error::StatementError::Admission(
            novarocks_query_admission::AdmissionError::QueryQueueFull(_)
                | novarocks_query_admission::AdmissionError::Closed
                | novarocks_query_admission::AdmissionError::NonPositiveQueryPriority
        )
    ) {
        return crate::session_outcome::governed_statement_begin_error(
            crate::session_control::GovernedQueryStatementBeginError::Admission(error),
        );
    }
    super::statement_computation::statement_work_error(error)
}

struct SessionPropertyEvaluation<'a> {
    interpreter: &'a crate::preparation::required_constant_eval::RequiredConstantInterpreter,
    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
    control: &'a SqlCompileControl,
    scope: &'a StatementContext,
    window: &'a ResultWindowAlias,
    catalog: &'a RwLock<novarocks_sql::planning::catalog::PlannerMemoryCatalog>,
    functions: &'a Arc<dyn SqlFunctionCatalog>,
    policy: novarocks_functions::ConstantValidation,
    parameters: Option<&'a novarocks_sql::compiler::SqlPreparedParameters>,
}

impl SessionPropertyEvaluation<'_> {
    fn evaluate(
        &self,
        original: &SessionSqlState,
        expression: &ast::Expr,
        name: &str,
        value_type: SessionPropertyType,
    ) -> Result<novarocks_functions::ConstantValue, QueryServiceError> {
        let target = match value_type {
            SessionPropertyType::Boolean => RequiredConstantTarget::Boolean,
            SessionPropertyType::Integer => RequiredConstantTarget::Integer,
            SessionPropertyType::Bigint => RequiredConstantTarget::Bigint,
            SessionPropertyType::Double => RequiredConstantTarget::Double,
            SessionPropertyType::Varchar => RequiredConstantTarget::Varchar,
            SessionPropertyType::ArrayVarchar => RequiredConstantTarget::ArrayVarchar,
        };
        self.evaluate_target(original, expression, target, name, None)
    }

    fn evaluate_time_zone(
        &self,
        original: &SessionSqlState,
        expression: &ast::Expr,
        source: &str,
    ) -> Result<TimeZoneKey, QueryServiceError> {
        let value = self.evaluate_target(
            original,
            expression,
            RequiredConstantTarget::TimeZone,
            "time_zone_id",
            Some(source),
        )?;
        let constant_failure =
            |error| QueryServiceError::from_failure_cause(SharedFailureCause::new(error));
        let missing = || super::internal_error("SET TIME ZONE expression returned NULL");
        if matches!(
            value.value_type().value_type().kind(),
            ValueKind::String | ValueKind::BoundedCharacter(_)
        ) {
            let name = value
                .utf8_observed(CompilePhase::Validate, self.control)
                .map_err(constant_failure)?
                .ok_or_else(missing)?;
            if name.is_empty() {
                return Err(super::internal_error("Zone id is an empty string"));
            }
            return TimeZoneKey::parse(name).ok_or_else(|| {
                QueryServiceError::new(
                    crate::session_error::QueryServiceErrorKind::Unsupported,
                    format!("Time zone not supported: {name}"),
                )
            });
        }
        let Some(TemporalValue::IntervalDayTime(offset)) = value
            .temporal_observed(CompilePhase::Validate, self.control)
            .map_err(constant_failure)?
        else {
            return Err(missing());
        };
        const MICROS_PER_MINUTE: i64 = 60_000_000;
        if offset.picoseconds_of_microsecond() != 0 || offset.micros() % MICROS_PER_MINUTE != 0 {
            return Err(QueryServiceError::from_user_error(
                novarocks_sql::analyze_error::AnalyzeError::invalid_literal(
                    "Invalid TIME ZONE offset interval: interval contains seconds",
                    expression.span(),
                )
                .to_user_error(None),
            ));
        }
        let minutes = offset.micros() / MICROS_PER_MINUTE;
        i16::try_from(minutes)
            .ok()
            .and_then(TimeZoneKey::from_offset_minutes)
            .ok_or_else(|| {
                use crate::execution_error::{SqlExecutionErrorDescriptor, SqlExecutionErrorKind};
                use novarocks_user_error::{RetryClass, UserError};
                QueryServiceError::from_user_error(UserError::from_descriptor(
                    SqlExecutionErrorDescriptor::for_kind(
                        SqlExecutionErrorKind::InvalidFunctionArgument,
                    )
                    .descriptor,
                    format!("Invalid offset minutes {minutes}"),
                    None,
                    RetryClass::Never,
                ))
            })
    }

    fn evaluate_target(
        &self,
        original: &SessionSqlState,
        expression: &ast::Expr,
        target: RequiredConstantTarget,
        name: &str,
        time_zone_source: Option<&str>,
    ) -> Result<novarocks_functions::ConstantValue, QueryServiceError> {
        let prepared = {
            let catalog = self.catalog.read().map_err(super::poisoned_state)?;
            prepare_required_constant(RequiredConstantRequest {
                input: match self.parameters {
                    Some(parameters) => RequiredConstantInput::PreparedExpression {
                        expression,
                        parameters,
                    },
                    None => RequiredConstantInput::Expression(expression),
                },
                target,
                catalog: &SqlPlannerTableSnapshot::new(&*catalog),
                current_database: original.current_database(),
                functions: Arc::clone(self.functions),
                sealed_functions: self.interpreter.sealed_functions(),
                sql_semantics: &self.sql_semantics,
                constant_policy: self.policy,
                control: self.control,
            })
        }
        .map_err(|error| compile_error_for_target(error, time_zone_source))?;
        self.interpreter
            .evaluate(prepared, self.scope, self.window)
            .map_err(|error| {
                if let (Some(_), SqlConstantEvaluationError::Source(cause)) =
                    (time_zone_source, &error)
                {
                    return QueryServiceError::from_failure_cause(cause.clone());
                }
                evaluation_error(error, name)
            })
    }
}

fn compile_error_for_target(
    error: SqlCompileError,
    time_zone_source: Option<&str>,
) -> QueryServiceError {
    use novarocks_scalar_types::CompileControlError as C;
    match error {
        SqlCompileError::Cancelled => QueryServiceError::from_compile_control(C::Cancelled),
        SqlCompileError::DeadlineExceeded => {
            QueryServiceError::from_compile_control(C::DeadlineExceeded)
        }
        SqlCompileError::ResourceExhausted => {
            QueryServiceError::from_compile_control(C::ResourceExhausted)
        }
        SqlCompileError::CompilationSource(cause) => QueryServiceError::from_failure_cause(cause),
        SqlCompileError::Analyze(error) => {
            if let Some(control) = error.control_error() {
                return QueryServiceError::from_compile_control(control);
            }
            if let Some(cause) = error.source_failure() {
                return QueryServiceError::from_failure_cause(cause.clone());
            }
            if error.kind() == novarocks_sql::analyze_error::AnalyzeErrorKind::Internal {
                return super::internal_error(error.to_string());
            }
            if error.kind()
                == novarocks_sql::analyze_error::AnalyzeErrorKind::UnavailableImplementation
            {
                return QueryServiceError::from_user_error(error.to_user_error(None));
            }
            if let Some(source) = time_zone_source {
                let source = (error.kind()
                    != novarocks_sql::analyze_error::AnalyzeErrorKind::TypeMismatch)
                    .then_some(source);
                return QueryServiceError::from_user_error(error.to_user_error(source));
            }
            QueryServiceError::from_user_error(
                SessionAdmitError::InvalidSessionProperty.without_location(error.to_string()),
            )
        }
        other => super::internal_error(other.to_string()),
    }
}
fn evaluation_error(error: SqlConstantEvaluationError, name: &str) -> QueryServiceError {
    match error {
        SqlConstantEvaluationError::Control(error) => {
            QueryServiceError::from_compile_control(error)
        }
        SqlConstantEvaluationError::Constant(error) => {
            QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
        }
        SqlConstantEvaluationError::Outer(cause) => QueryServiceError::from_failure_cause(cause),
        SqlConstantEvaluationError::Source(cause) => {
            let selected_data = cause.failure_fact().class() == FailureClass::Data
                && cause.downcast_ref::<RequiredExpressionRowError>().is_some();
            let required_capability = cause.downcast_ref::<crate::preparation::required_constant_eval::RequiredConstantEligibilityFailure>().is_some();
            if selected_data || required_capability {
                QueryServiceError::from_user_error_with_cause(
                    SessionAdmitError::InvalidSessionProperty.without_location(format!(
                        "Unable to set session property '{name}': {cause}"
                    )),
                    cause,
                )
            } else {
                QueryServiceError::from_failure_cause(cause)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_required_ineligibility_is_distinct_from_missing_execution_capability() {
        let original = SharedFailureCause::new(
            novarocks_sql::compiler::PackageSemanticsError::UnsupportedCapability(
                "an uninstalled execution capability".into(),
            ),
        );
        let error = evaluation_error(
            SqlConstantEvaluationError::Source(original.clone()),
            "novarocks_pipeline_dop",
        );
        assert_eq!(error.failure_cause(), Some(&original));
        assert!(
            error
                .user_error()
                .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
        );
        let eligibility = SharedFailureCause::new(
            crate::preparation::required_constant_eval::RequiredConstantEligibilityFailure::effectful_call(),
        );
        let error = evaluation_error(
            SqlConstantEvaluationError::Source(eligibility.clone()),
            "novarocks_pipeline_dop",
        );
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.invalid_session_property"
        );
        assert_eq!(error.failure_cause(), Some(&eligibility));
    }

    #[derive(Debug)]
    struct OriginalData;
    impl std::fmt::Display for OriginalData {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("selected division failure")
        }
    }
    impl std::error::Error for OriginalData {}
    impl FailureProjection for OriginalData {
        fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
            novarocks_functions::DataFailureReason::DivisionByZero.failure_fact()
        }
    }
    #[test]
    fn property_business_boundary_preserves_outer_and_control_source_identity() {
        let source = SharedFailureCause::new(OriginalData);
        let source_error = evaluation_error(
            SqlConstantEvaluationError::Source(source.clone()),
            "novarocks_pipeline_dop",
        );
        assert_eq!(source_error.failure_cause(), Some(&source));
        assert!(
            source_error
                .user_error()
                .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
        );
        let compile =
            compile_error_for_target(SqlCompileError::CompilationSource(source.clone()), None);
        assert_eq!(compile.failure_cause(), Some(&source));
        assert!(
            compile
                .user_error()
                .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
        );
        let outer = evaluation_error(
            SqlConstantEvaluationError::Outer(source.clone()),
            "novarocks_pipeline_dop",
        );
        assert_eq!(outer.failure_cause(), Some(&source));
        assert!(
            outer
                .user_error()
                .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
        );
        let control = evaluation_error(
            SqlConstantEvaluationError::Control(
                novarocks_scalar_types::CompileControlError::Source(source.clone()),
            ),
            "novarocks_pipeline_dop",
        );
        assert!(
            control
                .user_error()
                .is_none_or(|error| error.code().as_str() != "sql.admit.invalid_session_property")
        );
        let Some(novarocks_scalar_types::CompileControlError::Source(original)) =
            control.compile_control_error()
        else {
            panic!("original control source");
        };
        assert_eq!(original, source);
    }
}
