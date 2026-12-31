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

//! Coordinator-owned SQL session admission and routing boundary.

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Instant,
};

use crate::service::compiler::CoordinatorQueryCompiler;

use crate::logical_execution::LogicalExecutionLauncher;

use crate::admitted_query_context::{RequestAdmission, RequestContext};
use crate::api::{CommandContext, CommandError};
use crate::cancellation::deadlines::StatementContext;
use crate::cancellation::deadlines::StatementService;
use crate::cancellation::{CommandStart, QueryCancellationReason, QueryCancellationView};
use crate::command_result::{
    RoutedExecutionError, product_command_error, routed_execution_service_error,
};
pub(crate) use crate::command_result::{
    internal_error, local_command_producer, procedure_command_error, product_command_service_error,
};
use crate::cpu::DispatchExecutor;
use crate::protocol_delivery::{
    GovernedCompletionStatementResult, GovernedErrorStatementResult,
    GovernedImmediateStatementResult, QuerySessionOutput as StatementResult,
};
use crate::service::product_command::{
    SynchronousCommandFailure, execute_product_command_edge, run_product_command,
};
use crate::serving_admission::{CoordinatorAdmissionError, CoordinatorServingAdmission};
use crate::session::{
    QuerySession, QuerySessionFactory, QuerySessionStatement, StatementAdmission,
    StatementOutputShape, StatementSessionRequest,
};
use crate::session_control::{
    GovernedQueryStatementOwner, GovernedStatementAction, QueryControlService, QuerySessionLease,
    SessionIdentity, SessionToken, StatementActionReady, StatementActionValue,
    StatementCommandCompletion, StatementCompletionProjection, StatementToken,
};
use crate::session_effects::SessionEffects;
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use crate::session_outcome::{
    cancellation_error, governed_cancellation_error, governed_query_deadline,
    governed_statement_begin_error,
};
use crate::session_value::{PreparedStatementSnapshot, StatementSessionError};
use crate::sql::catalog::SessionCatalogService;
use crate::sql::session::SessionSqlState;
use crate::sql::trino_admission::{TrinoSessionAction, UseAdmitError};
use crate::sql::{ProductCommandRouter, ProductSqlCommand};
use crate::statement_kind::StatementKind;
use crate::statement_workers::StatementWorkers;
use crate::view::command::ViewCommandExecutor;
use async_trait::async_trait;
use novarocks_catalog_types::naming::{normalize_catalog_name, normalize_identifier};
use novarocks_cluster_types::ClusterRole;
use novarocks_coordination::WorkerTopologyService;
use novarocks_query_admission::{ResourceGroup, StatementScheduling};
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use novarocks_sql_parser::ast;

use crate::service::{
    command_worker::{TypedCommandWorker, execute_synchronous_stage},
    compiler, query_options_from_session_settings, session_property_computation, table_operation,
};

mod authorization;
mod command_task;
mod query_session_action;
mod read_action;
mod set_action;
mod statement_action;
mod trino_statement;

#[cfg(novarocks_dev_controls)]
#[async_trait]
pub trait ResultHandoff: Send + Sync {
    async fn before_protocol(
        &self,
        actual: StatementToken,
        nominated: Option<(String, StatementToken)>,
        failure: Option<novarocks_coordination::delivery::ResultFailureView>,
    ) -> Result<(), String>;
}
const DEFAULT_CATALOG: &str = "default_catalog";

use crate::command_result::selected_execution_or_worker_fallback;

async fn execute_product_statement(
    router: ProductCommandRouter,
    command: ProductSqlCommand,
    request_context: RequestContext,
    command_context: CommandContext,
    execution_owner: StatementContext,
    start: CommandStart,
) -> Result<
    (
        Result<StatementResult, RoutedExecutionError>,
        StatementContext,
    ),
    QueryServiceError,
> {
    if command_context.scope().check().is_ok() {
        start.begin();
    }
    let result = router
        .execute(command, request_context, command_context)
        .await
        .map_err(product_command_error);
    Ok((result, execution_owner))
}

/// Design: ADR-0012 (docs/adr/ADR-0012-frontend-query-session-router.md)
#[derive(Clone)]
pub struct CoordinatorQueryService {
    node_version: Arc<str>,
    query_reaper: Arc<crate::query_reaper::QueryReaper>,
    #[cfg(novarocks_dev_controls)]
    statement_observation: Option<Arc<crate::preparation_diagnostics::StatementObservationOwner>>,
    #[cfg(novarocks_dev_controls)]
    result_handoff: Option<Arc<dyn ResultHandoff>>,
    session_catalog_resolver: SessionCatalogService,
    session_properties: Arc<crate::sql::session::registry::SessionPropertyRegistry>,
    required_constant_interpreter:
        Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    query_compiler: CoordinatorQueryCompiler,
    view: ViewCommandExecutor,
    materialized_views: Arc<dyn crate::service::materialized_view::MaterializedViewStatements>,
    product_command_router: ProductCommandRouter,
    maintenance_command: table_operation::TableProcedures,
    query_control: QueryControlService,
    logical_execution_launcher: Arc<dyn LogicalExecutionLauncher>,
    statement_service: StatementService,
    role: ClusterRole,
    topology: WorkerTopologyService,
    writes: Arc<dyn crate::service::writes::WriteStatements>,
    dispatch_executor: DispatchExecutor,
    /// Cost budget frozen from `[runtime]` and handed to statement admission
    /// whenever the session did not set one itself.
    optimizer_query_mem_limit_bytes: u64,
    statement_clock: crate::service::statement_clock::StatementClock,
    serving_admission: CoordinatorServingAdmission,
}

impl CoordinatorQueryService {
    #[cfg(novarocks_dev_controls)]
    pub fn with_statement_observation(
        mut self,
        owner: Option<Arc<crate::preparation_diagnostics::StatementObservationOwner>>,
    ) -> Self {
        self.statement_observation = owner;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_result_handoff(mut self, control: Option<Arc<dyn ResultHandoff>>) -> Self {
        self.result_handoff = control;
        self
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The query processor constructor wires independent application owners and execution policies; a second aggregate would duplicate the composed service contract."
    )]
    pub fn new(
        node_version: Arc<str>,
        query_reaper: Arc<crate::query_reaper::QueryReaper>,
        session_catalog_resolver: SessionCatalogService,
        session_properties: Arc<crate::sql::session::registry::SessionPropertyRegistry>,
        required_constant_interpreter: Arc<
            crate::preparation::required_constant_eval::RequiredConstantInterpreter,
        >,
        query_compiler: CoordinatorQueryCompiler,
        product_command_router: ProductCommandRouter,
        maintenance_command: table_operation::TableProcedures,
        view: ViewCommandExecutor,
        materialized_views: Arc<dyn crate::service::materialized_view::MaterializedViewStatements>,
        query_control: QueryControlService,
        logical_execution_launcher: Arc<dyn LogicalExecutionLauncher>,
        statement_service: StatementService,
        role: ClusterRole,
        topology: WorkerTopologyService,
        writes: Arc<dyn crate::service::writes::WriteStatements>,
        dispatch_executor: DispatchExecutor,
        optimizer_query_mem_limit_bytes: u64,
        statement_clock: crate::service::statement_clock::StatementClock,
        serving_admission: CoordinatorServingAdmission,
    ) -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            statement_observation: None,
            #[cfg(novarocks_dev_controls)]
            result_handoff: None,
            query_reaper,
            node_version,
            session_catalog_resolver,
            session_properties,
            required_constant_interpreter,
            query_compiler,
            view,
            materialized_views,
            product_command_router,
            maintenance_command,
            query_control,
            logical_execution_launcher,
            statement_service,
            role,
            topology,
            writes,
            dispatch_executor,
            optimizer_query_mem_limit_bytes,
            statement_clock,
            serving_admission,
        }
    }

    // Design: ADR-0203 (docs/adr/ADR-0203-client-result-presentation-and-trino-paged-delivery.md)
    pub fn open_coordinator_statement_session(
        &self,
        mut request: StatementSessionRequest,
    ) -> Result<Arc<CoordinatorQuerySession>, StatementSessionError> {
        let credentials = crate::session::StatementCredentials::select(
            std::mem::take(&mut request.extra_credentials),
            &self.session_properties.credential_names,
        );
        let admission = request.admission();
        let access = request.access();
        let execution_authorization = request.execution_authorization();
        let session_authorization = request.supports_session_authorization();
        let selection_inputs = Arc::new(request.take_selection_inputs());
        let (query_id, statement, value, claim) = request.into_parts_with_client_query_claim();
        let registration = claim.as_ref().map(|claim| claim.registration().clone());
        let prepared_statements = value.prepared_statements().clone();
        let mut state = SessionSqlState::from_session_value(
            value,
            &self.session_properties,
            self.session_catalog_resolver.as_ref(),
        )?
        .with_client_identity(statement.effective.clone());
        let mut origin = novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
            query_id.as_str(),
            statement.user().as_ref(),
            state.time_zone().map_or("UTC", |zone| zone.name()),
            "en_US",
            std::time::SystemTime::now(),
        )
        .map_err(|e| internal_error(e.to_string()))?
        .with_node_version(self.node_version.clone());
        if let Some(source) = &selection_inputs.source {
            origin = origin.with_source(source);
        }
        if let Some(token) = &selection_inputs.trace_token {
            origin = origin.with_trace_token(token);
        }
        state.set_connector_origin(origin);
        let identity = SessionIdentity::client_statement(query_id.clone(), statement.clone());
        let lease = self
            .serving_admission
            .register_session(|| match claim {
                Some(claim) => self.query_control.register_claimed_session(identity, claim),
                None => self.query_control.register_session(identity),
            })
            .map_err(query_service_admission_error)?
            .map_err(|error| {
                internal_error(format!(
                    "register coordinator statement session failed: {error:?}"
                ))
            })?;
        Ok(Arc::new(CoordinatorQuerySession {
            credentials: Mutex::new(credentials),
            access,
            execution_authorization,
            session_authorization,
            service: self.clone(),
            registration,
            origin: crate::session_control::SessionOrigin::ClientStatement(query_id),
            lease: Mutex::new(Some(lease)),
            state: Arc::new(Mutex::new(state)),
            prepared_statements: Mutex::new(prepared_statements),

            identity: statement,
            selection_inputs,
            admission: Mutex::new(admission),
            output_shape: Mutex::new(None),
        }))
    }
}

impl QuerySessionFactory for CoordinatorQueryService {
    fn check_client_registration(&self) -> Result<(), QueryServiceError> {
        match self.serving_admission.admission_error() {
            Some(error) => Err(query_service_admission_error(error)),
            None => Ok(()),
        }
    }

    fn open_statement_session(
        &self,
        request: StatementSessionRequest,
    ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
        Ok(self.open_coordinator_statement_session(request)?)
    }

    fn cancel_all(&self, reason: QueryCancellationReason) {
        self.query_control.cancel_all(reason);
    }
}

fn query_service_admission_error(error: CoordinatorAdmissionError) -> QueryServiceError {
    match error {
        CoordinatorAdmissionError::Draining => QueryServiceError::coordinator_draining(),
        CoordinatorAdmissionError::NotReady { .. } | CoordinatorAdmissionError::Stopping => {
            QueryServiceError::new(
                QueryServiceErrorKind::Unavailable,
                "coordinator is not ready for workload admission",
            )
        }
    }
}

pub struct CoordinatorQuerySession {
    credentials: Mutex<crate::session::StatementCredentials>,
    access: novarocks_access_control::StatementAccess,
    execution_authorization: crate::session::StatementExecutionAuthorization,
    session_authorization: bool,
    registration: Option<crate::query_control::ClientQueryRegistration>,
    origin: crate::session_control::SessionOrigin,
    service: CoordinatorQueryService,
    lease: Mutex<Option<QuerySessionLease>>,
    state: Arc<Mutex<SessionSqlState>>,
    prepared_statements: Mutex<PreparedStatementSnapshot>,

    identity: Arc<crate::identity::StatementIdentity>,
    selection_inputs: Arc<crate::session::StatementSelectionInputs>,
    admission: Mutex<crate::session::StatementAdmissionPublisher>,
    output_shape: Mutex<Option<crate::session::StatementOutputShape>>,
}

impl CoordinatorQuerySession {
    fn bind_query_credentials(&self, statement: &GovernedQueryStatementOwner) {
        let credentials = std::mem::take(&mut *self.credentials.lock().unwrap());
        statement.decision().bind_query_credentials(credentials);
    }
}

fn statement_scheduling(
    group: ResourceGroup,
    state: &SessionSqlState,
) -> Result<StatementScheduling, QueryServiceError> {
    let priority = state
        .property_inputs()
        .query_priority()
        .map_err(crate::sql::session::session_property_error)?;
    Ok(StatementScheduling { group, priority })
}

/// Keep the original SQL prefix for exact error locations.
fn statement_execution_source(original: &str) -> &str {
    original.trim_end().trim_end_matches(';').trim_end()
}

impl CoordinatorQuerySession {
    fn statement_logical_execution_launcher(&self) -> Arc<dyn LogicalExecutionLauncher> {
        let crate::session_control::SessionOrigin::ClientStatement(id) = &self.origin;
        crate::logical_execution::trace_client_statement(
            Arc::clone(&self.service.logical_execution_launcher),
            id.clone(),
        )
    }

    fn token(&self) -> Result<SessionToken, QueryServiceError> {
        self.lease
            .lock()
            .map_err(|_| {
                QueryServiceError::new(
                    QueryServiceErrorKind::Internal,
                    "session lease lock poisoned",
                )
            })?
            .as_ref()
            .map(QuerySessionLease::token)
            .ok_or_else(|| {
                QueryServiceError::new(
                    QueryServiceErrorKind::NoSuchSession,
                    "query session is closed",
                )
            })
    }

    fn query_facts(&self) -> Option<Arc<crate::query_control::ClientQueryFacts>> {
        self.registration.as_ref()?.facts()
    }

    fn publish_admission(&self, admission: StatementAdmission) -> Result<(), QueryServiceError> {
        if let Some(facts) = self.query_facts() {
            facts.record_update_type(admission.update_type());
        }
        let mut publisher = self.admission.lock().map_err(poisoned_state)?;
        if publisher.current().is_some() {
            *publisher = Default::default();
        }
        *self.output_shape.lock().map_err(poisoned_state)? = Some(admission.shape);
        publisher.publish(admission);
        Ok(())
    }

    pub(super) async fn execute_trino_session_action(
        &self,
        source: Arc<str>,
        action: TrinoSessionAction,
        group: ResourceGroup,
        parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        let (kind, work) = lower_trino_session_action(action);
        let shape = StatementOutputShape::Empty;
        self.publish_admission(StatementAdmission { kind, shape })?;

        let (governed, deadline) = self.begin_session_action(&source, group).await?;
        let output = match work {
            TrinoSessionWork::Use {
                catalog,
                schema,
                span,
            } => {
                let state = self.state.lock().map_err(poisoned_state)?.clone();
                let session = self.command_context(&state, StatementAdmission { kind, shape });
                let decision = governed.decision().clone();
                let (mut governed, candidate, effects) = self
                    .run_command(decision, async move {
                        governed.observe_execution();
                        let result = session
                            .init_database_with_cancellation(
                                SessionNamespace {
                                    catalog: catalog.as_ref(),
                                    schema: &schema,
                                    source: &source,
                                    span,
                                },
                                &governed.query_cancellation(),
                                &governed,
                            )
                            .await;
                        match result {
                            Ok(effects) => {
                                let candidate =
                                    session.state.lock().map_err(poisoned_state)?.clone();
                                Ok((governed, candidate, effects))
                            }
                            Err(error) => {
                                governed.decision().fail(error.clone());
                                Err(error)
                            }
                        }
                    })
                    .await?;
                use crate::session_control::GovernedStatementVisibilitySealOutcome as Seal;
                let mut live = self.state.lock().map_err(poisoned_state)?;
                match governed.seal_success_visibility() {
                    Seal::Sealed => {
                        let old = std::mem::replace(&mut *live, candidate);
                        drop(live);
                        drop(old);
                        StatementResult::GovernedCompletion(
                            GovernedCompletionStatementResult::with_session_effects(
                                governed, effects,
                            ),
                        )
                    }
                    Seal::Cancelled(reason) => {
                        self.governed_typed_error(governed_cancellation_error(reason), governed)
                    }
                    Seal::Stale | Seal::Failed => self.governed_typed_error(
                        internal_error("USE lost the original statement before state commit"),
                        governed,
                    ),
                }
            }
            TrinoSessionWork::Authorization(change) => {
                self.execute_authorization(change, governed).await?
            }
            TrinoSessionWork::PreparedEffects(effects) => StatementResult::GovernedCompletion(
                GovernedCompletionStatementResult::with_session_effects(governed, effects),
            ),
            TrinoSessionWork::Mutation(mutation) => {
                self.execute_observed_scoped_session_mutation(
                    source,
                    mutation,
                    parameters,
                    deadline,
                    governed,
                    statement_time,
                )
                .await?
            }
        };
        Ok(QuerySessionStatement::output_owned(output, kind))
    }

    async fn begin_session_action(
        &self,
        source: &Arc<str>,
        group: ResourceGroup,
    ) -> Result<(GovernedQueryStatementOwner, Option<Instant>), QueryServiceError> {
        let ((deadline, timeout_ms), scheduling) = {
            let state = self.state.lock().map_err(poisoned_state)?;
            (
                governed_query_deadline(&state)?,
                statement_scheduling(group, &state)?,
            )
        };
        let governed = self
            .service
            .query_control
            .begin_queued_governed_query_statement_with_result(
                self.token()?,
                &self.service.statement_service,
                deadline.map(tokio::time::Instant::from_std),
                timeout_ms,
                Some(Arc::clone(source)),
                ResultWindowClass::Local,
                scheduling,
            )
            .await
            .map_err(governed_statement_begin_error)?;
        self.bind_query_credentials(&governed);
        Ok((governed, deadline))
    }

    async fn init_database_with_cancellation(
        &self,
        namespace: SessionNamespace<'_>,
        cancellation: &QueryCancellationView,
        statement: &GovernedQueryStatementOwner,
    ) -> Result<SessionEffects, QueryServiceError> {
        let capacity = crate::admitted_query_context::QueryResultCapacityBinding::try_new(
            statement.scope(),
            statement.result_window_alias().ok_or_else(|| {
                internal_error("session namespace lookup requires its admitted result window")
            })?,
        )
        .map_err(|error| internal_error(error.to_string()))?;
        let (current_catalog, caller, inputs) = {
            let state = self.state.lock().map_err(poisoned_state)?;
            let caller = state
                .connector_identity()
                .ok_or_else(|| internal_error("Missing database lookup statement identity"))?;
            (
                state.explicit_catalog().map(ToOwned::to_owned),
                caller.clone(),
                Arc::new(state.property_inputs().clone()),
            )
        };
        let connector_context = crate::preparation::request::statement_request_context(
            cancellation.clone(),
            novarocks_connector_types::OperationIdentity::Statement(caller),
        )
        .map_err(internal_error)?;
        let connector_context =
            crate::preparation::request::with_connector_session(connector_context, inputs, None);
        let context = resolve_database_context(
            &self.service.session_catalog_resolver,
            &self.access,
            cancellation,
            current_catalog.as_deref(),
            namespace,
            connector_context,
            &capacity,
        )
        .await?;
        if let Some(reason) = cancellation.reason() {
            return Err(cancellation_error(reason));
        }
        let mut state = self.state.lock().map_err(poisoned_state)?;
        let effects = SessionEffects::set_catalog_schema(context.catalog, context.database);
        state.apply_effects(&effects)?;
        Ok(effects)
    }

    async fn finish_command_worker(
        &self,
        statement: GovernedQueryStatementOwner,
        cancellation: QueryCancellationView,
        worker: TypedCommandWorker,
    ) -> Result<StatementResult, QueryServiceError> {
        self.finish_command_worker_with_unknown_count(statement, cancellation, worker, None)
            .await
    }

    // Already executing in the one original command task, including any CPU
    // preparation preceding this stage. The protocol only waits on its join.
    async fn finish_command_worker_with_unknown_count(
        &self,
        mut statement: GovernedQueryStatementOwner,
        cancellation: QueryCancellationView,
        worker: TypedCommandWorker,
        count_projection: Option<StatementCompletionProjection>,
    ) -> Result<StatementResult, QueryServiceError> {
        let (result, execution_owner) = match worker.await {
            Ok(output) => output,
            Err(error) => return Ok(self.governed_typed_error(error, statement)),
        };
        if statement.decision().is_frozen() {
            drop(execution_owner);
            drop(result);
            return Err(statement.decision().terminal_error());
        }
        statement.restore_execution_owner(execution_owner);
        if cancellation.is_cancelled() {
            return Ok(self.governed_typed_error(
                selected_execution_or_worker_fallback(
                    result,
                    cancellation_error(cancellation.reason().expect("cancelled view has a reason")),
                ),
                statement,
            ));
        }
        match result {
            Ok(StatementResult::Query(_)) => Ok(self.governed_typed_error(
                internal_error("command result bypassed its original Local producer"),
                statement,
            )),
            Ok(StatementResult::Local(result, effect)) => Ok(
                match GovernedImmediateStatementResult::from_owned_local(result, statement, effect)
                {
                    Ok(result) => StatementResult::GovernedQuery(result),
                    Err((error, statement)) => self.governed_typed_error(error, statement),
                },
            ),
            Ok(StatementResult::Ok) if count_projection.is_some() => {
                let projection = count_projection.expect("guard selected command count projection");
                // The branch TRUNCATE publication reports a planning summary,
                // not the count of visible rows removed by this DELETE.
                let mut ready = StatementActionReady::new(
                    Ok(StatementActionValue::Ok(
                        StatementCommandCompletion::no_count(),
                    )),
                    statement,
                );
                ready.prepare_completion(projection.shape(), projection.family());
                let mut ready = Some(ready);
                let mut output = None;
                StatementActionReady::transfer_protocol_in(&mut ready, &mut output)
                    .map_err(internal_error)?;
                Ok(output.expect("command completion installed"))
            }
            Ok(StatementResult::Ok) => Ok(StatementResult::GovernedCompletion(
                GovernedCompletionStatementResult::new(
                    crate::session_control::StatementCommandCompletion::empty(),
                    statement,
                ),
            )),
            Ok(
                StatementResult::GovernedQuery(_)
                | StatementResult::StreamingQuery(_)
                | StatementResult::GovernedCompletion(_)
                | StatementResult::GovernedError(_),
            ) => Ok(self.governed_typed_error(
                internal_error("typed statement returned an already-owned protocol result"),
                statement,
            )),
            Err(error) => {
                Ok(self.governed_typed_error(routed_execution_service_error(error), statement))
            }
        }
    }

    fn governed_typed_error(
        &self,
        error: QueryServiceError,
        statement: crate::session_control::GovernedQueryStatementOwner,
    ) -> StatementResult {
        statement.decision().fail(error.clone());
        let error = statement.decision().select_error(error);
        StatementResult::GovernedError(GovernedErrorStatementResult::new(error, statement))
    }
}

#[async_trait]
impl QuerySession for CoordinatorQuerySession {
    async fn execute_statement(
        &self,
        statement: &str,
    ) -> Result<crate::session::QuerySessionStatement, QueryServiceError> {
        self.execute_trino_one_statement(statement).await
    }

    fn cancel_current(&self, reason: QueryCancellationReason) {
        self.execution_authorization.stop();
        let token = self
            .lease
            .lock()
            .ok()
            .and_then(|lease| lease.as_ref().map(QuerySessionLease::token));
        if let Some(token) = token {
            let _ = self
                .service
                .query_control
                .cancel_session_statement(token, reason);
        }
    }

    fn close(&self) {
        self.cancel_current(QueryCancellationReason::ClientDisconnected);
        if let Ok(mut lease) = self.lease.lock() {
            lease.take();
        }
    }
}

impl Drop for CoordinatorQuerySession {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Debug)]
struct DatabaseContext {
    catalog: Option<String>,
    database: String,
}

enum TrinoSessionWork {
    Use {
        catalog: Option<ast::Ident>,
        schema: ast::Ident,
        span: novarocks_sql_parser::Span,
    },
    Mutation(session_property_computation::ScopedSessionMutation),
    PreparedEffects(SessionEffects),
    Authorization(crate::session_effects::AuthorizationChange),
}

fn lower_trino_session_action(action: TrinoSessionAction) -> (StatementKind, TrinoSessionWork) {
    use session_property_computation::ScopedSessionMutation;
    match action {
        TrinoSessionAction::Use {
            catalog,
            schema,
            span,
        } => (
            StatementKind::Use,
            TrinoSessionWork::Use {
                catalog,
                schema,
                span,
            },
        ),
        TrinoSessionAction::SetAuthorization(user) => (
            StatementKind::SetSessionAuthorization,
            TrinoSessionWork::Authorization(crate::session_effects::AuthorizationChange::Set(user)),
        ),
        TrinoSessionAction::ResetAuthorization => (
            StatementKind::ResetSessionAuthorization,
            TrinoSessionWork::Authorization(crate::session_effects::AuthorizationChange::Reset),
        ),
        TrinoSessionAction::Set { name, value } => (
            StatementKind::SetSession,
            TrinoSessionWork::Mutation(ScopedSessionMutation::Set { name, value }),
        ),
        TrinoSessionAction::Reset { name, span } => (
            StatementKind::ResetSession,
            TrinoSessionWork::Mutation(ScopedSessionMutation::Reset { name, span }),
        ),
        TrinoSessionAction::Prepare { name, sql } => (
            StatementKind::Prepare,
            TrinoSessionWork::PreparedEffects(SessionEffects::prepare(name, sql)),
        ),
        TrinoSessionAction::DeallocatePrepare { name } => (
            StatementKind::DeallocatePrepare,
            TrinoSessionWork::PreparedEffects(SessionEffects::deallocate_prepare(name)),
        ),
        TrinoSessionAction::SetTimeZone(node) => (
            StatementKind::SetTimeZone,
            TrinoSessionWork::Mutation(ScopedSessionMutation::SetTimeZone(node)),
        ),
    }
}

struct SessionNamespace<'a> {
    catalog: Option<&'a ast::Ident>,
    schema: &'a ast::Ident,
    source: &'a str,
    span: novarocks_sql_parser::Span,
}

fn normalize_session_namespace_part(raw: &str) -> Result<String, QueryServiceError> {
    let normalized = normalize_identifier(raw)
        .map_err(|error| QueryServiceError::new(QueryServiceErrorKind::BadDatabase, error))?;
    if !normalized.eq_ignore_ascii_case(raw) {
        return Err(QueryServiceError::new(
            QueryServiceErrorKind::BadDatabase,
            format!("unsupported identifier `{raw}`"),
        ));
    }
    Ok(normalized)
}

async fn resolve_database_context(
    resolver: &SessionCatalogService,
    access: &novarocks_access_control::StatementAccess,
    cancellation: &QueryCancellationView,
    current_catalog: Option<&str>,
    namespace: SessionNamespace<'_>,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
) -> Result<DatabaseContext, QueryServiceError> {
    let requested_catalog = namespace
        .catalog
        .map(|name| normalize_catalog_name(&name.value))
        .transpose()
        .map_err(|error| QueryServiceError::new(QueryServiceErrorKind::BadDatabase, error))?;
    let catalog = requested_catalog
        .as_deref()
        .or(current_catalog)
        .ok_or_else(|| UseAdmitError::missing_catalog_name(namespace.source, namespace.span))?;
    if catalog != DEFAULT_CATALOG {
        resolver.require_external_catalog_ready(catalog)?;
    }
    let visible = tokio::select! {
        biased;
        reason = cancellation.cancelled() => return Err(cancellation_error(reason)),
        visible = access.filter_catalogs([catalog.to_owned()].into()) => visible?,
    };
    if !visible.contains(catalog) {
        return Err(novarocks_access_control::AccessError::Denied(format!(
            "Cannot access catalog {catalog}"
        ))
        .into());
    }
    let database = normalize_session_namespace_part(&namespace.schema.value)?;
    let exists = if catalog == DEFAULT_CATALOG {
        resolver.database_exists(&database)?
    } else {
        resolver
            .external_namespace_exists(connector_context, capacity, catalog, &database)
            .await?
    };
    if !exists {
        return Err(UseAdmitError::schema_not_found(catalog, &database));
    }
    let visible = tokio::select! {
        biased;
        reason = cancellation.cancelled() => return Err(cancellation_error(reason)),
        visible = access.filter_schemas(catalog, [database.clone()].into()) => visible?,
    };
    if !visible.contains(&database) {
        return Err(novarocks_access_control::AccessError::Denied(format!(
            "Cannot access schema {catalog}.{database}"
        ))
        .into());
    }
    Ok(DatabaseContext {
        catalog: requested_catalog,
        database,
    })
}

use crate::preparation::property_cpu_context::poisoned_state;

#[cfg(any(test, feature = "test-support"))]
impl CoordinatorQueryService {
    pub fn query_control(&self) -> &QueryControlService {
        &self.query_control
    }
    pub fn statement_service(&self) -> &StatementService {
        &self.statement_service
    }
    pub fn dispatch_executor(&self) -> &DispatchExecutor {
        &self.dispatch_executor
    }
    pub fn query_reaper(&self) -> &Arc<crate::query_reaper::QueryReaper> {
        &self.query_reaper
    }
    pub fn set_test_admission(&mut self, admission: novarocks_query_admission::QueryAdmission) {
        self.statement_service.admission = admission;
    }
    pub fn set_test_topology(&mut self, topology: WorkerTopologyService) {
        self.topology = topology;
    }
    pub fn set_test_catalogs(&mut self, catalogs: SessionCatalogService) {
        self.session_catalog_resolver = catalogs;
    }
    pub fn compiler_for_test(&mut self) -> &mut CoordinatorQueryCompiler {
        &mut self.query_compiler
    }
}
#[cfg(any(test, feature = "test-support"))]
impl CoordinatorQuerySession {
    pub fn origin(&self) -> &crate::session_control::SessionOrigin {
        &self.origin
    }
    pub fn session_state(&self) -> SessionSqlState {
        self.state.lock().unwrap().clone()
    }
    pub fn access(&self) -> &novarocks_access_control::StatementAccess {
        &self.access
    }
    pub fn current_admission(&self) -> StatementAdmission {
        self.admission.lock().unwrap().current().unwrap()
    }
    pub fn original_token(&self) -> Result<SessionToken, QueryServiceError> {
        self.token()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn statement_origin_parser_errors_keep_the_original_source_prefix() {
        for (sql, line, column) in [
            ("                    SELECT );;", 1, 28),
            ("-- 中文😀 comment\n  SELECT '中😀中', );;", 2, 24),
            ("\n\nSELECT\n '中😀',\n );;", 5, 2),
        ] {
            let source = statement_execution_source(sql);
            assert_eq!(
                source.as_ptr(),
                sql.as_ptr(),
                "the original source prefix stays borrowed"
            );
            let error = crate::sql::parse_single_statement(source)
                .expect_err("actual parser must reject the closing parenthesis");
            let error = QueryServiceError::from_user_error(error.to_user_error(source));
            let location = error.user_error().unwrap().location().unwrap();
            assert_eq!(
                (location.line(), location.column()),
                (line, column),
                "{sql}"
            );
        }
        let sql = "  -- original prefix\n SELECT '中😀';;;  ";
        let source = statement_execution_source(sql);
        assert!(
            crate::sql::parse_single_statement(source).is_ok(),
            "trailing-semicolon tolerance stays intact"
        );
        assert_eq!(source.as_ptr(), sql.as_ptr());
    }

    #[test]
    fn draining_admission_uses_the_fixed_retryable_error() {
        let error = query_service_admission_error(CoordinatorAdmissionError::Draining);
        assert_eq!(error.kind(), QueryServiceErrorKind::CoordinatorDraining);
        assert_eq!(
            error.message(),
            QueryServiceError::COORDINATOR_DRAINING_MESSAGE
        );
    }
}
