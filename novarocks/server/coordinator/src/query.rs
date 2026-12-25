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
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::catalog_application::command::CatalogCommandExecutor;
use crate::catalog_application::iceberg_ref_command::IcebergRefCommandExecutor;
use crate::dml::DmlService;
use crate::mv::command::MvCommandExecutor;
use crate::query::compiler::{
    CoordinatorQueryCompiler, CoordinatorQueryCompilerError, CoordinatorQueryPurpose,
};
use crate::query_execution::completion::PreparedQueryOperation;
use crate::query_execution::dml::add_files::AddFilesEngine;
use crate::query_execution::dml::ctas::CtasEngine;
use crate::query_execution::dml::delete::DeleteEngine;
use crate::query_execution::dml::insert::InsertEngine;
use crate::query_execution::dml::mutation::MutationEngine;
use crate::query_execution::dml::truncate::TruncateEngine;
use crate::query_execution::logical_execution::LogicalExecutionLauncher;
use crate::query_execution::maintenance::command::MaintenanceCommandExecutor;
use crate::statistics::command::StatisticsCommandExecutor;
use crate::view::command::ViewCommandExecutor;
use async_trait::async_trait;
use novarocks_catalog_types::naming::{normalize_catalog_name, normalize_identifier};
use novarocks_cluster_types::ClusterRole;
use novarocks_proto::novarocks;
use novarocks_query::admitted_query_context::{RequestAdmission, RequestContext};
use novarocks_query::api::{
    CatalogCommandConsumer, CommandContext, CommandError, CommandErrorKind, CommandFuture,
    QueryExecutionError, StatisticsCommandConsumer,
};
use novarocks_query::api::{WorkerTopologyService, WorkerTopologySnapshot};
use novarocks_query::cancellation::{QueryCancellationReason, QueryCancellationView};
use novarocks_query::cpu::{DispatchExecutor, ElasticPublishRefusal};
use novarocks_query::protocol_delivery::{
    GovernedCompletionStatementResult, GovernedErrorStatementResult,
    GovernedImmediateStatementResult, QuerySessionOutput as StatementResult,
};
use novarocks_query::serving_admission::{CoordinatorAdmissionError, CoordinatorServingAdmission};
use novarocks_query::session::{
    QuerySession, QuerySessionFactory, QuerySessionStatement, StatementAdmission,
    StatementOutputShape, StatementSessionRequest,
};
use novarocks_query::session_control::{
    ClientQueryTiming, GovernedQueryStatementBeginError, GovernedQueryStatementOwner,
    GovernedStatementAction, QueryControlService, QuerySessionLease, SessionIdentity, SessionToken,
    StatementActionReady, StatementActionValue, StatementCommandCompletion,
    StatementCompletionProjection, StatementToken,
};
use novarocks_query::session_effects::SessionEffects;
use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_query::session_outcome::{
    cancellation_error, governed_cancellation_error, governed_query_deadline,
    governed_query_execution_error, governed_statement_begin_error,
};
use novarocks_query::session_value::{PreparedStatementSnapshot, StatementSessionError};
use novarocks_query::sql::catalog::SessionCatalogService;
use novarocks_query::sql::session::{SessionExecutionSettings, SessionSqlState};
use novarocks_query::sql::trino_admission::{TrinoSessionAction, UseAdmitError};
use novarocks_query::sql::{PreparedMaintenanceCall, ProductCommandRouter, ProductSqlCommand};
use novarocks_query::statement_kind::StatementKind;
use novarocks_query::statement_workers::StatementWorkers;
use novarocks_rpc_codec::lifecycle::QueryOptions;
use novarocks_scalar_types::CompileControlError;
use novarocks_sql_parser::ast;
use novarocks_user_error::UserError;
#[cfg(test)]
use novarocks_workload_control::WorkRequest;
use novarocks_workload_control::{ResultWindowAlias, ResultWindowClass, RootAdmissionHandle};
use novarocks_workload_control::{WorkError, WorkOwner};

pub(crate) mod analyze_property_computation;
mod catalog_action;
pub(crate) mod catalog_property_computation;
pub(crate) mod compiler;
pub(crate) mod ctas_action;
pub(crate) mod delete_action;
mod explain_action;
pub(crate) use explain_action::prepare_delete_explain;
pub(crate) use query_session_action::QueryActionEnvironment;
mod command_task;
pub(crate) mod insert_action;
mod maintenance_action;
pub(crate) mod mutation_action;
pub(crate) mod mv_action;
pub(crate) mod mv_property_action;
pub(crate) mod mv_read_action;
mod property_action_tail;
mod property_cpu_context;
mod query_session_action;
pub(crate) mod read_action;
pub(super) mod schema_create_action;
pub(crate) mod session_property_computation;
mod set_action;
mod statement_action;
pub(crate) mod statement_computation;
pub(crate) mod statement_publication;
mod table_create_action;
pub(crate) mod table_mutation_action;
pub(crate) mod table_property_computation;
pub(crate) mod trino_statement;
pub(crate) mod write_action;

const DEFAULT_CATALOG: &str = "default_catalog";

fn command_error(kind: CommandErrorKind, error: impl Into<String>) -> CommandError {
    CommandError::new(kind, error.into())
}

fn dispatch_submission_error(error: ElasticPublishRefusal) -> CommandError {
    CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
}

enum SynchronousCommandFailure {
    Command(Box<CommandError>),
    Executor(novarocks_failure_types::SharedFailureCause),
}

impl From<CommandError> for SynchronousCommandFailure {
    fn from(error: CommandError) -> Self {
        Self::Command(Box::new(error))
    }
}

impl SynchronousCommandFailure {
    fn into_command_error(self) -> CommandError {
        match self {
            Self::Command(error) => *error,
            Self::Executor(cause) => CommandError::from_failure_cause(cause),
        }
    }

    fn into_specialized_call_error(self) -> RoutedExecutionError {
        match self {
            Self::Command(error) => RoutedExecutionError::Engine(error.to_string()),
            Self::Executor(cause) => {
                RoutedExecutionError::Application(QueryServiceError::from_failure_cause(cause))
            }
        }
    }
}

async fn run_product_command<T, F, E>(
    executor: DispatchExecutor,
    request_context: RequestContext,
    command_context: CommandContext,
    call: F,
) -> Result<T, SynchronousCommandFailure>
where
    T: Send + 'static,
    F: FnOnce(&RequestContext, &CommandContext) -> Result<T, E> + Send + 'static,
    E: Into<CommandError> + 'static,
{
    let cancellation = request_context.execution().cancellation().clone();
    let decision = cancellation.decision().cloned();
    let scope = command_context.scope().clone();
    let check_source = move || {
        if cancellation.is_cancelled() {
            return Err(command_error(
                CommandErrorKind::Cancelled,
                "product command was cancelled before synchronous execution began",
            ));
        }
        scope.check().map_err(|error| {
            command_error(
                CommandErrorKind::Cancelled,
                format!("product command scope is no longer active: {error}"),
            )
        })
    };

    check_source()?;
    let submitter = executor.submitter();
    let claim = submitter.claim_worker().map_err(|error| {
        SynchronousCommandFailure::Executor(novarocks_failure_types::SharedFailureCause::new(
            ElasticPublishRefusal::Claim(error),
        ))
    })?;
    check_source()?;
    let mut receipt = submitter
        .start_claimed_job(claim, move || {
            let window = command_context.result_window_alias();
            let result = check_source()
                .and_then(|()| call(&request_context, &command_context).map_err(Into::into));
            // Preserve the original alias when the receiver leaves before the call.
            (result, window)
        })
        .map_err(|error| {
            SynchronousCommandFailure::Executor(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        })?;
    if let Some(decision) = &decision {
        decision.observe_command_job(&receipt);
    }
    let (result, _window) = std::future::poll_fn(|cx| receipt.poll_result(cx))
        .await
        .map_err(|error| {
            SynchronousCommandFailure::Executor(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        })?;
    result.map_err(SynchronousCommandFailure::from)
}

fn execute_product_command_edge<F, E>(
    executor: DispatchExecutor,
    request_context: RequestContext,
    command_context: CommandContext,
    call: F,
) -> CommandFuture
where
    F: FnOnce(&RequestContext, &CommandContext) -> Result<StatementResult, E> + Send + 'static,
    E: Into<CommandError> + 'static,
{
    Box::pin(async move {
        run_product_command(executor, request_context, command_context, call)
            .await
            .map_err(SynchronousCommandFailure::into_command_error)
    })
}

#[derive(Clone)]
struct CoordinatorCatalogCommandConsumer {
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
    catalog: CatalogCommandExecutor,
    view: ViewCommandExecutor,
    iceberg_ref: IcebergRefCommandExecutor,
    executor: DispatchExecutor,
    connector_io: crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
}

impl CatalogCommandConsumer for CoordinatorCatalogCommandConsumer {
    fn acquire_namespace_property_binding(
        &self,
        name: &novarocks_sql::semantic::ObjectName,
        request_context: &RequestContext,
    ) -> Result<novarocks_query::api::CatalogNamespacePropertyBinding, CommandError> {
        self.catalog
            .acquire_namespace_property_binding(name, request_context)
    }

    fn acquire_table_read_binding(
        &self,
        name: &novarocks_sql::semantic::ObjectName,
        request_context: &RequestContext,
    ) -> Result<novarocks_query::api::CatalogTableReadBinding, CommandError> {
        self.catalog
            .acquire_table_read_binding(name, request_context)
    }

    fn acquire_table_property_binding(
        &self,
        name: &novarocks_sql::semantic::ObjectName,
        request_context: &RequestContext,
    ) -> Result<novarocks_query::api::CatalogTablePropertyBinding, CommandError> {
        self.catalog
            .acquire_table_property_binding(name, request_context)
    }

    fn prepare_catalog_drop_action(
        &self,
        command: &novarocks_sql::semantic::CatalogSqlCommand,
        request_context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<
        Option<Box<dyn novarocks_query::session_control::GovernedStatementAction>>,
        CommandError,
    > {
        crate::catalog_application::drop_action::prepare(
            &self.catalog,
            &self.connector_io,
            command,
            request_context,
            command_context,
        )
    }

    fn prepare_statement_action(
        &self,
        command: novarocks_sql::semantic::CatalogSqlCommand,
        _request_context: RequestContext,
        command_context: CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        crate::catalog_application::statement_action::prepare(
            &self.catalog,
            command,
            command_context,
        )
        .map_err(CommandError::from_failure_cause)
    }

    fn execute(
        &self,
        command: novarocks_sql::semantic::CatalogSqlCommand,
        request_context: RequestContext,
        command_context: CommandContext,
    ) -> CommandFuture {
        if matches!(
            command,
            novarocks_sql::semantic::CatalogSqlCommand::CreateCatalog(_)
                | novarocks_sql::semantic::CatalogSqlCommand::DropCatalog { .. }
        ) {
            return Box::pin(async {
                Err(CommandError::new(
                    CommandErrorKind::Conflict,
                    "catalog mutation requires its original registered statement source",
                ))
            });
        }
        if matches!(
            command,
            novarocks_sql::semantic::CatalogSqlCommand::CreateTable(_)
        ) {
            return Box::pin(async {
                Err(CommandError::new(
                    CommandErrorKind::Conflict,
                    "CREATE TABLE requires its original prepared generation",
                ))
            });
        }
        let catalog = self.catalog.clone();
        if let novarocks_sql::semantic::CatalogSqlCommand::ShowCreateTable { name } = command {
            let executor = self.executor.clone();
            let policy = self.policy.clone();
            return Box::pin(async move {
                let novarocks_connector_types::OperationIdentity::Statement(subject) =
                    command_context.connector_context().identity()
                else {
                    return Err(CommandError::new(
                        CommandErrorKind::Failed,
                        "SHOW CREATE TABLE requires a statement identity",
                    ));
                };
                let access = novarocks_access_control::StatementAccess {
                    subject: subject.clone(),
                    policy,
                };
                let cancellation = request_context.execution().cancellation().clone();
                let definition = run_product_command(
                    executor,
                    request_context,
                    command_context,
                    move |request, command| {
                        crate::catalog_application::command::execute_show_create_table(
                            &catalog,
                            name,
                            request.session().current_catalog(),
                            request.session().current_database(),
                            command.connector_context(),
                            local_command_producer(request).map_err(procedure_command_error)?,
                        )
                    },
                )
                .await
                .map_err(SynchronousCommandFailure::into_command_error)?;
                // The undisclosed result and its field list come from the same
                // definition facts. Only release a complete, visible declaration.
                let denied = |error| {
                    CommandError::from(novarocks_sql::compiler::SqlCompileError::access(
                        error,
                        novarocks_sql_parser::SYNTHETIC,
                    ))
                };
                let visible = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        return Err(CommandError::new(CommandErrorKind::Cancelled, "SHOW CREATE TABLE was cancelled"));
                    }
                    visible = access.filter_columns(&definition.catalog, definition.columns.clone()) => visible.map_err(denied)?,
                };
                if visible != definition.columns {
                    return Err(denied(novarocks_access_control::AccessError::Denied(
                        "Cannot show table definition with hidden columns".into(),
                    )));
                }
                Ok(definition.output)
            });
        }
        let view = self.view.clone();
        let iceberg_ref = self.iceberg_ref.clone();
        execute_product_command_edge(
            self.executor.clone(),
            request_context,
            command_context,
            move |context, command_context| -> Result<StatementResult, CommandError> {
                match command {
                    novarocks_sql::semantic::CatalogSqlCommand::DropDatabase { name, .. }
                        if context.session().current_catalog().is_none()
                            && name.parts.len() == 1 =>
                    {
                        view.drop_database(DEFAULT_CATALOG, &name.parts[0])?;
                        Ok(StatementResult::Ok)
                    }
                    novarocks_sql::semantic::CatalogSqlCommand::AlterIcebergTable(command)
                        if matches!(
                            &command.action,
                            novarocks_sql::semantic::command::IcebergTableSqlAction::Reference(_)
                        ) =>
                    {
                        iceberg_ref.execute_command(
                            &command,
                            context.session().current_database(),
                            command_context.connector_context(),
                        )
                    }
                    novarocks_sql::semantic::CatalogSqlCommand::AlterIcebergTable(command) => {
                        catalog.execute_iceberg_command(
                            &command,
                            context.session().current_catalog(),
                            context.session().current_database(),
                            command_context.connector_context(),
                        )
                    }
                    command => catalog.execute_command(
                        &command,
                        context.session().current_catalog(),
                        context.session().current_database(),
                        command_context.connector_context(),
                    ),
                }
            },
        )
    }
}

pub(crate) fn local_command_producer(
    request: &RequestContext,
) -> Result<novarocks_query::api::LocalResultProducer, QueryServiceError> {
    let family = request
        .session()
        .presentation()
        .copied()
        .ok_or_else(|| internal_error("Local command has no client presentation"))?;
    let capacity = request
        .execution()
        .result_capacity()
        .ok_or_else(|| internal_error("Local command has no admitted result window"))?;
    novarocks_query::api::LocalResultProducer::try_new_with_error(
        capacity.scope(),
        capacity.window_alias().clone(),
        family,
    )
}

#[derive(Clone)]
struct CoordinatorStatisticsCommandConsumer {
    statistics: StatisticsCommandExecutor,
}

impl StatisticsCommandConsumer for CoordinatorStatisticsCommandConsumer {
    fn prepare_statement_action(
        &self,
        command: novarocks_sql::semantic::StatisticsSqlCommand,
        request_context: RequestContext,
        command_context: CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        self.statistics.prepare_statement_action(
            &command,
            request_context.session().current_catalog(),
            request_context.session().current_database(),
            request_context.execution(),
            command_context.connector_context(),
            request_context
                .session()
                .presentation()
                .copied()
                .ok_or_else(|| {
                    CommandError::new(
                        CommandErrorKind::Rejected,
                        "statistics client result requires an explicit presentation",
                    )
                })?,
        )
    }

    fn execute(
        &self,
        _command: novarocks_sql::semantic::StatisticsSqlCommand,
        _request_context: RequestContext,
        _command_context: CommandContext,
    ) -> CommandFuture {
        Box::pin(async {
            Err(CommandError::new(
                CommandErrorKind::Conflict,
                "statistics requires its original governed statement source",
            ))
        })
    }
}

/// Project only the domain author's retained verdict into supervisor metadata.
/// The original Lake terminal, target, receipt, and cause remain domain-owned.
pub(crate) const fn external_effect_from_lake(
    disposition: novarocks_connector_types::LakePublicationDisposition,
) -> novarocks_query::api::StatementExternalEffectDisposition {
    use novarocks_connector_types::LakePublicationDisposition as D;
    use novarocks_query::api::StatementExternalEffectDisposition as E;
    match disposition {
        D::KnownUncommitted => E::KnownUncommitted,
        D::CommitUnknown => E::CommitUnknown,
        D::KnownCommitted => E::KnownCommitted,
    }
}

pub(crate) fn maintenance_command_error(
    error: novarocks_table_maintenance::runtime::TerminalError,
) -> CommandError {
    use novarocks_connector_types::LakePublicationDisposition;
    use novarocks_table_maintenance::runtime::MaintenanceJobState;
    // Only the publication owner's original terminal state provides this fact.
    // A capability refusal cannot prove that a publication was uncommitted.
    let disposition = match error.state {
        MaintenanceJobState::KnownUncommitted => Some(LakePublicationDisposition::KnownUncommitted),
        MaintenanceJobState::CommitUnknown => Some(LakePublicationDisposition::CommitUnknown),
        MaintenanceJobState::KnownCommittedFinalizationFailed => {
            Some(LakePublicationDisposition::KnownCommitted)
        }
        _ => None,
    };
    let control = error.compile_control;
    let command = if let Some(cause) = error.failure_cause {
        CommandError::from_failure_cause(cause)
    } else if let Some(input) = error.execution_failure {
        CommandError::from_execution_failure(input)
    } else {
        match control.clone() {
            Some(control) => CommandError::from_compile_control(control),
            None => CommandError::from(error.message),
        }
    };
    command
        .with_compile_control(control)
        .with_external_effect_disposition(disposition.map(external_effect_from_lake))
}

/// Builds the role-local product adapters at Coordinator role composition.
///
/// Query Application owns the closed command router and selects a consumer
/// after semantic lowering. This factory stays at the outer role boundary so
/// the query session receives an already-composed router rather than choosing
/// or constructing product adapters itself.
pub(crate) fn product_command_router(
    catalog: CatalogCommandExecutor,
    view: ViewCommandExecutor,
    iceberg_ref: IcebergRefCommandExecutor,
    statistics: StatisticsCommandExecutor,
    executor: DispatchExecutor,
    connector_io: crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
) -> ProductCommandRouter {
    ProductCommandRouter::new(
        Arc::new(CoordinatorCatalogCommandConsumer {
            policy,
            catalog,
            view,
            iceberg_ref,
            executor,
            connector_io,
        }),
        Arc::new(CoordinatorStatisticsCommandConsumer { statistics }),
    )
}

#[derive(Clone)]
struct TypedCommandRoute {
    view: ViewCommandExecutor,
    mv_call: MvCommandExecutor,
    executor: DispatchExecutor,
}

impl TypedCommandRoute {
    fn new(
        view: ViewCommandExecutor,
        mv_call: MvCommandExecutor,
        executor: DispatchExecutor,
    ) -> Self {
        Self {
            view,
            mv_call,
            executor,
        }
    }
}

impl TypedCommandRoute {
    async fn execute_maintenance_call(
        &self,
        statement: Arc<PreparedMaintenanceCall>,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Option<StatementResult>, SynchronousCommandFailure> {
        let mv_call = self.mv_call.clone();
        run_product_command(
            self.executor.clone(),
            context.clone(),
            command_context.clone(),
            move |context, command_context| {
                mv_call.try_execute_typed_call(
                    &statement,
                    context,
                    command_context.connector_context(),
                )
            },
        )
        .await
    }
}

enum RoutedExecutionError {
    Application(QueryServiceError),
    Execution {
        input: Box<novarocks_query::execution_error::ExecutionFailureInput>,
        terminal: Option<novarocks_connector_types::LakePublicationTerminal>,
        compile_control: Option<novarocks_scalar_types::CompileControlError>,
        external_effect_disposition:
            Option<novarocks_query::api::StatementExternalEffectDisposition>,
    },
    ExternalEffect {
        message: String,
        disposition: novarocks_query::api::StatementExternalEffectDisposition,
        compile_control: Option<novarocks_scalar_types::CompileControlError>,
    },
    Engine(String),
    Control(novarocks_scalar_types::CompileControlError),
    User(UserError),
    Publication {
        message: String,
        terminal: novarocks_connector_types::LakePublicationTerminal,
        compile_control: Option<novarocks_scalar_types::CompileControlError>,
    },
}

fn routed_compiler_failure(
    error: CoordinatorQueryCompilerError,
    sql: &str,
) -> RoutedExecutionError {
    match error {
        CoordinatorQueryCompilerError::Engine(error) => RoutedExecutionError::Engine(error),
        CoordinatorQueryCompilerError::Application(error) => {
            RoutedExecutionError::Application(error)
        }
        CoordinatorQueryCompilerError::Control(error) => RoutedExecutionError::Control(error),
        CoordinatorQueryCompilerError::Source(source) => {
            RoutedExecutionError::Control(CompileControlError::Source(source))
        }
        CoordinatorQueryCompilerError::Analyze(error) => {
            let user = error.to_user_error(Some(sql));
            match error.expression_source_arc() {
                Some(source) => RoutedExecutionError::Application(
                    QueryServiceError::from_user_error(user).with_trino_statement_source(
                        novarocks_query::sql::trino_admission::TrinoStatementSource::request(
                            source.clone(),
                        ),
                    ),
                ),
                None => RoutedExecutionError::User(user),
            }
        }
    }
}

/// The distributed coordinator owns domain, root-read and selected-input
/// projection. Keep its rich compile-control sidecar on this routed handoff.
fn routed_distributed_query_failure(
    error: crate::query_execution::contract::DistributedQueryError,
) -> RoutedExecutionError {
    let compile_control = error.compile_control_error();
    RoutedExecutionError::Execution {
        input: Box::new(error.into_execution_failure_input()),
        terminal: None,
        compile_control,
        external_effect_disposition: None,
    }
}

pub(crate) fn procedure_command_error(error: QueryServiceError) -> CommandError {
    let control = error.compile_control_error();
    let command = match (error.user_error(), error.failure_cause()) {
        (Some(user), Some(cause)) => {
            CommandError::from_user_error_with_cause(user.clone(), cause.clone())
        }
        (Some(user), None) => CommandError::from_user_error(user.clone()),
        (None, Some(cause)) => CommandError::from_failure_cause(cause.clone()),
        (None, None) => match control.clone() {
            Some(control) => CommandError::from_compile_control(control),
            None if error.kind() == QueryServiceErrorKind::Unsupported => {
                CommandError::new(CommandErrorKind::Unsupported, error.message())
            }
            None => CommandError::from(error.message().to_owned()),
        },
    };
    command.with_compile_control(control)
}

fn dml_result<T>(result: Result<T, crate::dml::DmlError>) -> Result<T, RoutedExecutionError> {
    result.map_err(|error| {
        if let Some(original) = error.application_error() {
            let original = match error.publication_terminal() {
                Some(terminal) => original
                    .clone()
                    .attach_publication_terminal(terminal.clone()),
                None => original.clone(),
            };
            return RoutedExecutionError::Application(original);
        }
        if let Some(input) = error.execution_failure().cloned() {
            return RoutedExecutionError::Execution {
                input: Box::new(input),
                terminal: error.publication_terminal().cloned(),
                compile_control: error.compile_control_error(),
                external_effect_disposition: None,
            };
        }
        if let Some(control) = error.compile_control_error() {
            if let Some(terminal) = error.publication_terminal().cloned() {
                return RoutedExecutionError::Publication {
                    message: error.to_string(),
                    terminal,
                    compile_control: Some(control),
                };
            }
            RoutedExecutionError::Control(control)
        } else if let Some(user_error) = error.user_error().cloned() {
            RoutedExecutionError::User(user_error)
        } else {
            let message = match error.engine_error_code() {
                Some(code) => format!("[{}] {error}", code.as_str()),
                None => error.to_string(),
            };
            match error.publication_terminal().cloned() {
                Some(terminal) => RoutedExecutionError::Publication {
                    message,
                    terminal,
                    compile_control: None,
                },
                None => RoutedExecutionError::Engine(message),
            }
        }
    })
}

fn routed_execution_service_error(error: RoutedExecutionError) -> QueryServiceError {
    match error {
        RoutedExecutionError::Application(error) => error,
        RoutedExecutionError::Execution {
            input,
            terminal,
            compile_control,
            external_effect_disposition,
        } => {
            let mut service = QueryServiceError::from_execution_failure(*input)
                .with_compile_control(compile_control);
            if let Some(disposition) = external_effect_disposition {
                service = service.attach_external_effect_disposition(disposition);
            }
            if let Some(terminal) = terminal {
                service = service.attach_publication_terminal(terminal);
            }
            service
        }
        RoutedExecutionError::ExternalEffect {
            message,
            disposition,
            compile_control,
        } => {
            let service = match compile_control.clone() {
                Some(control) => QueryServiceError::from_compile_control(control),
                None => internal_error(message),
            };
            service
                .with_compile_control(compile_control)
                .attach_external_effect_disposition(disposition)
        }
        RoutedExecutionError::Control(error) => QueryServiceError::from_compile_control(error),
        RoutedExecutionError::Engine(error) => internal_error(error),
        RoutedExecutionError::User(error) => QueryServiceError::from_user_error(error),
        RoutedExecutionError::Publication {
            message,
            terminal,
            compile_control,
        } => QueryServiceError::with_publication_terminal(message, terminal)
            .with_compile_control(compile_control),
    }
}

/// The worker may have selected an execution failure before cleanup outlived
/// the caller deadline. A local timeout cannot replace that accepted input.
/// Publication and rich control facts remain independent sidecars when the
/// original caller cancellation is selected as the fallback.
fn selected_execution_or_worker_fallback(
    result: Result<StatementResult, RoutedExecutionError>,
    fallback: QueryServiceError,
) -> QueryServiceError {
    match result {
        Err(
            error @ (RoutedExecutionError::Application(_) | RoutedExecutionError::Execution { .. }),
        ) => routed_execution_service_error(error),
        Err(RoutedExecutionError::ExternalEffect {
            disposition,
            compile_control,
            ..
        }) => fallback
            .with_compile_control(compile_control)
            .attach_external_effect_disposition(disposition),
        Err(RoutedExecutionError::Publication {
            terminal,
            compile_control,
            ..
        }) => fallback
            .with_compile_control(compile_control)
            .attach_publication_terminal(terminal),
        Err(RoutedExecutionError::Control(control)) => fallback.with_compile_control(Some(control)),
        Ok(StatementResult::Local(_, Some(effect))) => {
            fallback.attach_external_effect_disposition(effect)
        }
        _ => fallback,
    }
}

/// Execute one synchronous command stage with the original statement owner.
async fn execute_synchronous_stage<T, F>(
    executor: DispatchExecutor,
    cancellation: QueryCancellationView,
    execution_owner: WorkOwner,
    result_window: Option<ResultWindowAlias>,
    control_timing: Option<ClientQueryTiming>,
    call: F,
) -> Result<
    (
        Result<T, RoutedExecutionError>,
        WorkOwner,
        Option<ResultWindowAlias>,
    ),
    QueryServiceError,
>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, RoutedExecutionError> + Send + 'static,
{
    let cancelled = |reason| RoutedExecutionError::Application(cancellation_error(reason));
    if let Some(reason) = cancellation.reason() {
        return Ok((Err(cancelled(reason)), execution_owner, result_window));
    }

    let submitter = executor.submitter();
    let mut claim = match submitter.claim_worker() {
        Ok(claim) => claim,
        Err(error) => {
            let error = product_command_error(dispatch_submission_error(
                ElasticPublishRefusal::Claim(error),
            ));
            return Ok((Err(error), execution_owner, result_window));
        }
    };
    if let Some(reason) = cancellation.reason() {
        return Ok((Err(cancelled(reason)), execution_owner, result_window));
    }

    // Until publication, this receiving slot still belongs to the submitter.
    // The one assigned worker takes its contents after the publication wins.
    let input = Arc::new(Mutex::new(Some((execution_owner, result_window))));
    let decision = cancellation.decision().cloned();
    let worker_input = input.clone();
    let mut receipt = None;
    let work = move || {
        let result = if let Some(reason) = cancellation.reason() {
            Err(cancelled(reason))
        } else {
            if let Some(timing) = control_timing {
                timing.start_control();
            }
            call()
        };
        let (owner, window) = worker_input
            .lock()
            .unwrap()
            .take()
            .expect("one original command input");
        (result, owner, window)
    };
    let mut prepared = Some(
        submitter
            .prepare_cpu_preserving_in(work, &input, &mut receipt)
            .expect("command stage installs its first result receipt"),
    );
    match submitter.publish_claimed_in(&mut claim, &mut prepared) {
        Ok(publication) => publication.notify(),
        Err(error) => {
            drop(prepared);
            let (owner, window) = input
                .lock()
                .unwrap()
                .take()
                .expect("unpublished command input");
            return Ok((
                Err(product_command_error(dispatch_submission_error(error))),
                owner,
                window,
            ));
        }
    }
    let mut receipt = receipt.expect("published command retains its result receipt");
    if let Some(decision) = &decision {
        decision.observe_command_job(&receipt);
    }
    std::future::poll_fn(|cx| receipt.poll_result(cx))
        .await
        .map_err(|error| {
            let error = QueryServiceError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            );
            if let Some(decision) = decision {
                decision.fail(error.clone());
            }
            let input = input.lock().unwrap().take();
            if let Some((owner, _window)) = input {
                owner.complete_after_terminal_cancel_settled();
            }
            error
        })
}

type TypedCommandWorker = Pin<
    Box<
        dyn Future<
                Output = Result<
                    (Result<StatementResult, RoutedExecutionError>, WorkOwner),
                    QueryServiceError,
                >,
            > + Send,
    >,
>;

/// Runs a DML plan and its publication as distinct governed
/// blocking edges. Planning does not start publication, so the
/// second edge independently checks cancellation before it can cross the
/// publication boundary.
async fn execute_prepared_dml_statement<P, Prepare, Execute>(
    executor: DispatchExecutor,
    cancellation: QueryCancellationView,
    execution_owner: WorkOwner,
    result_window: Option<ResultWindowAlias>,
    control_timing: Option<ClientQueryTiming>,
    prepare: Prepare,
    execute: Execute,
) -> Result<(Result<StatementResult, RoutedExecutionError>, WorkOwner), QueryServiceError>
where
    P: Send + 'static,
    Prepare: FnOnce() -> Result<P, RoutedExecutionError> + Send + 'static,
    Execute: FnOnce(P) -> Result<StatementResult, RoutedExecutionError> + Send + 'static,
{
    let (prepared, execution_owner, result_window) = execute_synchronous_stage(
        executor.clone(),
        cancellation.clone(),
        execution_owner,
        result_window,
        control_timing,
        prepare,
    )
    .await?;
    match prepared {
        Ok(prepared) => execute_synchronous_stage(
            executor,
            cancellation,
            execution_owner,
            result_window,
            None,
            move || execute(prepared),
        )
        .await
        .map(|(result, owner, _window)| (result, owner)),
        Err(error) => Ok((Err(error), execution_owner)),
    }
}

async fn execute_product_statement(
    router: ProductCommandRouter,
    command: ProductSqlCommand,
    request_context: RequestContext,
    command_context: CommandContext,
    execution_owner: WorkOwner,
    control_timing: Option<ClientQueryTiming>,
) -> Result<(Result<StatementResult, RoutedExecutionError>, WorkOwner), QueryServiceError> {
    let execution_owner =
        command_task::CommandRoot::new(execution_owner, request_context.execution().cancellation());
    if let Some(timing) = control_timing
        && command_context.scope().check().is_ok()
    {
        timing.start_control();
    }
    let result = router
        .execute(command, request_context, command_context)
        .await
        .map_err(product_command_error);
    Ok((result, execution_owner.returned()))
}

pub(crate) fn product_command_service_error(error: CommandError) -> QueryServiceError {
    routed_execution_service_error(product_command_error(error))
}

fn product_command_error(error: CommandError) -> RoutedExecutionError {
    let disposition = error.external_effect_disposition();
    if let Some(cause) = error.failure_cause() {
        // A selected cause and compiler control are independent facts. Keep
        // both in the complete service error across routing and late fallback.
        let service = match error.user_error() {
            Some(user) => {
                QueryServiceError::from_user_error_with_cause(user.clone(), cause.clone())
            }
            None => QueryServiceError::from_failure_cause(cause.clone()),
        };
        let mut service = service.with_compile_control(error.compile_control_error());
        if let Some(disposition) = disposition {
            service = service.attach_external_effect_disposition(disposition);
        }
        return RoutedExecutionError::Application(service);
    }
    let control = error.compile_control_error();
    if let Some(original) = error.user_error() {
        let mut service =
            QueryServiceError::from_user_error(original.clone()).with_compile_control(control);
        if let Some(disposition) = disposition {
            service = service.attach_external_effect_disposition(disposition);
        }
        return RoutedExecutionError::Application(service);
    }
    let input = error.execution_failure().cloned().or_else(|| {
        // An original Source is already owner-selected, unlike a local caller
        // control fallback. Keep that existing projector and its same fact.
        match (&disposition, &control) {
            (Some(_), Some(control @ novarocks_scalar_types::CompileControlError::Source(_))) => {
                QueryServiceError::from_compile_control(control.clone())
                    .execution_failure()
                    .cloned()
            }
            _ => None,
        }
    });
    if let Some(input) = input {
        return RoutedExecutionError::Execution {
            input: Box::new(input),
            terminal: None,
            compile_control: control,
            external_effect_disposition: disposition,
        };
    }
    if let Some(disposition) = disposition {
        return RoutedExecutionError::ExternalEffect {
            message: error.to_string(),
            disposition,
            compile_control: control,
        };
    }
    match control {
        Some(control) => RoutedExecutionError::Control(control),
        None => RoutedExecutionError::Engine(error.to_string()),
    }
}

/// Design: ADR-0012 (docs/adr/ADR-0012-frontend-query-session-router.md)
#[derive(Clone)]
pub struct CoordinatorQueryService {
    query_reaper: Arc<crate::query_reaper::QueryReaper>,
    #[cfg(novarocks_dev_controls)]
    statement_observation: Option<Arc<crate::preparation_diagnostics::StatementObservationOwner>>,
    #[cfg(novarocks_dev_controls)]
    result_handoff: Option<Arc<crate::test_session::result_handoff::ResultHandoffControl>>,
    session_catalog_resolver: SessionCatalogService,
    session_properties: Arc<novarocks_query::sql::session::registry::SessionPropertyRegistry>,
    required_constant_interpreter: Arc<crate::RequiredConstantInterpreter>,
    query_compiler: CoordinatorQueryCompiler,
    command_executor: Arc<TypedCommandRoute>,
    product_command_router: ProductCommandRouter,
    alter_mv_guard: table_mutation_action::AlterTableMvGuard,
    statistics_command: crate::statistics::command::StatisticsCommandExecutor,
    iceberg_ref_command: IcebergRefCommandExecutor,
    maintenance_command: MaintenanceCommandExecutor,
    query_control: QueryControlService,
    logical_execution_launcher: Arc<dyn LogicalExecutionLauncher>,
    workload_root_admission: RootAdmissionHandle,
    role: ClusterRole,
    topology: WorkerTopologyService,
    dml: Arc<DmlService>,
    insert_engine: Arc<dyn InsertEngine>,
    delete_engine: Arc<dyn DeleteEngine>,
    mutation_engine: Arc<dyn MutationEngine>,
    add_files_engine: Arc<dyn AddFilesEngine>,
    ctas_engine: Arc<dyn CtasEngine>,
    truncate_engine: Arc<dyn TruncateEngine>,
    dispatch_executor: DispatchExecutor,
    /// Cost budget frozen from `[runtime]` and handed to statement admission
    /// whenever the session did not set one itself.
    optimizer_query_mem_limit_bytes: u64,
    statement_clock: crate::application::StatementClock,
    serving_admission: CoordinatorServingAdmission,
}

impl CoordinatorQueryService {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_statement_observation(
        mut self,
        owner: Option<Arc<crate::preparation_diagnostics::StatementObservationOwner>>,
    ) -> Self {
        self.statement_observation = owner;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_result_handoff(
        mut self,
        control: Option<Arc<crate::test_session::result_handoff::ResultHandoffControl>>,
    ) -> Self {
        self.result_handoff = control;
        self
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The query processor constructor wires independent application owners and execution policies; a second aggregate would duplicate the composed service contract."
    )]
    pub(crate) fn new(
        query_reaper: Arc<crate::query_reaper::QueryReaper>,
        session_catalog_resolver: SessionCatalogService,
        session_properties: Arc<novarocks_query::sql::session::registry::SessionPropertyRegistry>,
        required_constant_interpreter: Arc<crate::RequiredConstantInterpreter>,
        query_compiler: CoordinatorQueryCompiler,
        product_command_router: ProductCommandRouter,
        alter_mv_guard: table_mutation_action::AlterTableMvGuard,
        statistics_command: crate::statistics::command::StatisticsCommandExecutor,
        iceberg_ref_command: IcebergRefCommandExecutor,
        maintenance_command: MaintenanceCommandExecutor,
        view_command_executor: ViewCommandExecutor,
        mv_command_executor: MvCommandExecutor,
        query_control: QueryControlService,
        logical_execution_launcher: Arc<dyn LogicalExecutionLauncher>,
        workload_root_admission: RootAdmissionHandle,
        role: ClusterRole,
        topology: WorkerTopologyService,
        dml: Arc<DmlService>,
        insert_engine: Arc<dyn InsertEngine>,
        delete_engine: Arc<dyn DeleteEngine>,
        mutation_engine: Arc<dyn MutationEngine>,
        add_files_engine: Arc<dyn AddFilesEngine>,
        ctas_engine: Arc<dyn CtasEngine>,
        truncate_engine: Arc<dyn TruncateEngine>,
        dispatch_executor: DispatchExecutor,
        optimizer_query_mem_limit_bytes: u64,
        statement_clock: crate::application::StatementClock,
        serving_admission: CoordinatorServingAdmission,
    ) -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            statement_observation: None,
            #[cfg(novarocks_dev_controls)]
            result_handoff: None,
            query_reaper,
            session_catalog_resolver,
            session_properties,
            required_constant_interpreter,
            query_compiler,
            command_executor: Arc::new(TypedCommandRoute::new(
                view_command_executor,
                mv_command_executor,
                dispatch_executor.clone(),
            )),
            product_command_router,
            alter_mv_guard,
            statistics_command,
            iceberg_ref_command,
            maintenance_command,
            query_control,
            logical_execution_launcher,
            workload_root_admission,
            role,
            topology,
            dml,
            insert_engine,
            delete_engine,
            mutation_engine,
            add_files_engine,
            ctas_engine,
            truncate_engine,
            dispatch_executor,
            optimizer_query_mem_limit_bytes,
            statement_clock,
            serving_admission,
        }
    }

    // Design: ADR-0203 (docs/adr/ADR-0203-client-result-presentation-and-trino-paged-delivery.md)
    pub(crate) fn open_coordinator_statement_session(
        &self,
        request: StatementSessionRequest,
    ) -> Result<Arc<CoordinatorQuerySession>, StatementSessionError> {
        let admission = request.admission();
        let access = request.access();
        let execution_authorization = request.execution_authorization();
        let (query_id, statement, value, claim) = request.into_parts_with_client_query_claim();
        let principal = Arc::clone(statement.user());
        let prepared_statements = value.prepared_statements().clone();
        let state = SessionSqlState::from_session_value(
            value,
            &self.session_properties,
            self.session_catalog_resolver.as_ref(),
        )?
        .with_client_identity(statement.effective.clone());
        let identity = SessionIdentity::client_statement(query_id.clone(), statement);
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
            access,
            execution_authorization,
            service: self.clone(),
            origin: novarocks_query::session_control::SessionOrigin::ClientStatement(query_id),
            lease: Mutex::new(Some(lease)),
            state: Arc::new(Mutex::new(state)),
            prepared_statements: Mutex::new(prepared_statements),

            principal,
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

pub(crate) struct CoordinatorQuerySession {
    pub(crate) access: novarocks_access_control::StatementAccess,
    execution_authorization: novarocks_query::session::StatementExecutionAuthorization,
    origin: novarocks_query::session_control::SessionOrigin,
    service: CoordinatorQueryService,
    lease: Mutex<Option<QuerySessionLease>>,
    state: Arc<Mutex<SessionSqlState>>,
    prepared_statements: Mutex<PreparedStatementSnapshot>,

    /// The original effective user, independent of connection or SQL arguments.
    principal: Arc<str>,
    admission: Mutex<novarocks_query::session::StatementAdmissionPublisher>,
    output_shape: Mutex<Option<novarocks_query::session::StatementOutputShape>>,
}

/// Keep the original SQL prefix for exact error locations.
fn statement_execution_source(original: &str) -> &str {
    original.trim_end().trim_end_matches(';').trim_end()
}

impl CoordinatorQuerySession {
    fn statement_logical_execution_launcher(&self) -> Arc<dyn LogicalExecutionLauncher> {
        let novarocks_query::session_control::SessionOrigin::ClientStatement(id) = &self.origin;
        crate::query_execution::logical_execution::trace_client_statement(
            Arc::clone(&self.service.logical_execution_launcher),
            id.clone(),
        )
    }

    fn governed_statement_begin_error(
        &self,
        error: GovernedQueryStatementBeginError,
    ) -> QueryServiceError {
        if matches!(
            error,
            GovernedQueryStatementBeginError::Admission(WorkError::Closed)
        ) && let Some(admission) = self.service.serving_admission.admission_error()
        {
            return query_service_admission_error(admission);
        }
        governed_statement_begin_error(error)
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

    fn publish_admission(&self, admission: StatementAdmission) -> Result<(), QueryServiceError> {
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
        parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        let (kind, work) = lower_trino_session_action(action);
        let shape = StatementOutputShape::Empty;
        self.publish_admission(StatementAdmission { kind, shape })?;

        let (governed, deadline) = self.begin_session_action(&source).await?;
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
                        let mut governed = governed;
                        governed.observe_control_start();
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
                use novarocks_query::session_control::GovernedStatementVisibilitySealOutcome as Seal;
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
    ) -> Result<(GovernedQueryStatementOwner, Option<Instant>), QueryServiceError> {
        let (deadline, timeout_ms) = {
            let state = self.state.lock().map_err(poisoned_state)?;
            governed_query_deadline(&state)?
        };
        let governed = self
            .service
            .query_control
            .begin_queued_governed_query_statement_with_result(
                self.token()?,
                &self.service.workload_root_admission,
                deadline.map(tokio::time::Instant::from_std),
                timeout_ms,
                Some(Arc::clone(source)),
                ResultWindowClass::Local,
            )
            .await
            .map_err(|error| self.governed_statement_begin_error(error))?;
        Ok((governed, deadline))
    }

    async fn init_database_with_cancellation(
        &self,
        namespace: SessionNamespace<'_>,
        cancellation: &QueryCancellationView,
        statement: &GovernedQueryStatementOwner,
    ) -> Result<SessionEffects, QueryServiceError> {
        let capacity =
            novarocks_query::admitted_query_context::QueryResultCapacityBinding::try_new(
                statement.scope(),
                statement.result_window_alias().ok_or_else(|| {
                    internal_error("session namespace lookup requires its admitted result window")
                })?,
            )
            .map_err(|error| internal_error(error.to_string()))?;
        let (current_catalog, caller) = {
            let state = self.state.lock().map_err(poisoned_state)?;
            let caller = state
                .connector_identity()
                .ok_or_else(|| internal_error("Missing database lookup statement identity"))?;
            (
                state.explicit_catalog().map(ToOwned::to_owned),
                caller.clone(),
            )
        };
        let connector_context = crate::connector::statement_request_context(
            cancellation.clone(),
            novarocks_connector_types::OperationIdentity::Statement(caller),
        )
        .map_err(internal_error)?;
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
            execution_owner.complete_after_terminal_cancel_settled();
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
                    novarocks_query::session_control::StatementCommandCompletion::empty(),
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
        statement: novarocks_query::session_control::GovernedQueryStatementOwner,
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
    ) -> Result<novarocks_query::session::QuerySessionStatement, QueryServiceError> {
        self.execute_trino_one_statement(Arc::from(statement_execution_source(statement)))
            .await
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
    capacity: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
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

fn poisoned_state<T>(_error: std::sync::PoisonError<T>) -> QueryServiceError {
    QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        "coordinator query session state lock poisoned",
    )
}

fn internal_error(message: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, message)
}

/// Work classification selects statement admission; the output purpose
/// independently selects its result capacity. Foreground MV refresh and
/// repartition and foreground distributed maintenance rewrites are management
/// commands whose writes produce InternalFacts.
async fn wait_for_initial_query_topology(
    topology: &WorkerTopologyService,
    cancellation: &QueryCancellationView,
    statement_deadline: Option<Instant>,
) -> Result<WorkerTopologySnapshot, QueryServiceError> {
    const INITIAL_TOPOLOGY_WAIT: Duration = Duration::from_secs(30);

    // Subscribe before the first read. A revision published between the read
    // and `changed` remains pending on this receiver, so an eligible backend
    // cannot be lost behind the planning-stage wait boundary.
    let mut changes = topology.subscribe_changes();
    let now = Instant::now();
    let stage_limit = now.checked_add(INITIAL_TOPOLOGY_WAIT).ok_or_else(|| {
        internal_error("initial backend topology deadline exceeds monotonic clock range")
    })?;
    let stage_deadline = statement_deadline
        .map(|deadline| deadline.min(stage_limit))
        .unwrap_or(stage_limit);
    loop {
        if let Some(reason) = cancellation.reason() {
            return Err(cancellation_error(reason));
        }
        if Instant::now() >= stage_deadline {
            return Err(QueryServiceError::new(
                QueryServiceErrorKind::Timeout,
                "timed out waiting for an eligible backend before query planning",
            ));
        }
        let snapshot = topology
            .snapshot()
            .map_err(|error| internal_error(error.to_string()))?;
        if !snapshot.targets().is_empty() {
            return Ok(snapshot);
        }
        let stage_sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(stage_deadline));
        tokio::pin!(stage_sleep);
        tokio::select! {
            biased;
            reason = cancellation.cancelled() => return Err(cancellation_error(reason)),
            _ = &mut stage_sleep => {
                return Err(QueryServiceError::new(
                    QueryServiceErrorKind::Timeout,
                    "timed out waiting for an eligible backend before query planning",
                ));
            }
            changed = changes.changed() => {
                changed.map_err(|_| QueryServiceError::new(
                    QueryServiceErrorKind::Unavailable,
                    "backend topology change stream closed while waiting for query planning",
                ))?;
            }
        }
    }
}

/// Wait for initial placement using the topology watch and the original deadline.
async fn wait_for_eligible_query_topology_after(
    topology: &WorkerTopologyService,
    cancellation: &QueryCancellationView,
    revision: u64,
    deadline: Instant,
) -> Result<WorkerTopologySnapshot, QueryServiceError> {
    let mut changes = topology.subscribe_changes();
    loop {
        if let Some(reason) = cancellation.reason() {
            return Err(cancellation_error(reason));
        }
        if Instant::now() >= deadline {
            return Err(internal_error(format!(
                "timed out waiting for an eligible backend topology revision after {revision}"
            )));
        }
        let snapshot = topology
            .snapshot()
            .map_err(|error| internal_error(error.to_string()))?;
        if snapshot.revision() > revision && !snapshot.targets().is_empty() {
            return Ok(snapshot);
        }
        let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            reason = cancellation.cancelled() => return Err(cancellation_error(reason)),
            _ = &mut sleep => return Err(internal_error(format!(
                "timed out waiting for an eligible backend topology revision after {revision}"
            ))),
            changed = changes.changed() => {
                changed.map_err(|_| QueryServiceError::new(
                    QueryServiceErrorKind::Unavailable,
                    "backend topology change stream closed while waiting for initial placement",
                ))?;
            }
        }
    }
}

/// Coordinator's one-way projection from Query Application session state into
/// the query-options DTO consumed at the execution boundary.
fn query_options_from_session_settings(settings: &SessionExecutionSettings) -> QueryOptions {
    QueryOptions::from_proto(novarocks::QueryOptions {
        query_memory_limit_per_node_bytes: settings.query_mem_limit_bytes(),
        query_max_run_time_ms: settings.query_max_run_time().map(|duration| {
            u64::try_from(duration.as_millis()).expect("Admitted query run time fits u64")
        }),
        pipeline_dop: settings.pipeline_dop().unwrap_or_default(),
        runtime_filter_scan_wait_time_ms: settings.runtime_filter_scan_wait_time_ms(),
        runtime_filter_wait_timeout_ms: settings.runtime_filter_wait_timeout_ms(),
        enable_scan_datacache: settings.enable_scan_datacache(),
        enable_populate_datacache: settings.enable_populate_datacache(),
        ..Default::default()
    })
}

pub(crate) fn mv_write_query_options(
    query_memory_limit_per_node_bytes: Option<i64>,
) -> QueryOptions {
    let options = novarocks_execution::runtime::query_options::QueryOptions {
        query_memory_limit_per_node_bytes,
        ..Default::default()
    };
    QueryOptions::from_proto(crate::rpc::fragment_encoder::instance::encode_query_options(&options))
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_query::api::ExecutionFailurePresentation;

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
            let error = novarocks_query::sql::parse_single_statement(source)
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
            novarocks_query::sql::parse_single_statement(source).is_ok(),
            "trailing-semicolon tolerance stays intact"
        );
        assert_eq!(source.as_ptr(), sql.as_ptr());
    }

    #[test]
    fn runtime_task_refusal_survives_distributed_dml_and_final_user_projection() {
        use novarocks_failure_types::FailureProjection;
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let query = novarocks_execution_types::QueryExecutionId::new(
            novarocks_execution_types::QueryId::new(31, 32),
            novarocks_execution_types::AttemptId::new(1).unwrap(),
        )
        .unwrap();
        let identity = novarocks_execution_types::TaskIdentity::new(
            query,
            novarocks_execution_types::StageId::new(1).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            backend,
        );
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "FULL OUTER hash join".into(),
            ),
            novarocks_plan_codec::PhysicalEncodeError::Invalid("FULL OUTER hash join".into()),
        ] {
            let fact = original.failure_fact();
            let selected = novarocks_coordination_types::SelectedTaskTermination::new(
                identity,
                novarocks_execution_types::TerminationDetail::Failed(
                    novarocks_execution_types::TaskFailure::new_in_phase(
                        fact,
                        novarocks_execution_types::SafeDetail::truncating("FULL OUTER hash join"),
                        novarocks_execution_types::TaskFailurePhase::Preparation,
                    ),
                ),
            );
            let input =
                novarocks_query::execution_error::ExecutionFailureInput::from_selected_task(
                    &selected,
                )
                .unwrap();
            let error = crate::query_execution::contract::DistributedQueryError::from_execution(
                input.clone(),
            );
            let failure = crate::dml::error::DmlExecutionError::from(error).into_dml_error(None);
            let service =
                routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
            assert_eq!(service.execution_failure(), Some(&input));
            assert_eq!(service.user_error(), Some(&input.user_error()));
        }
    }

    #[test]
    fn compiled_dml_refusal_preserves_publication_terminal_at_the_client_boundary() {
        use novarocks_connector_types::{
            LakePublicationDisposition, LakePublicationFamily, LakePublicationTarget,
        };
        use novarocks_failure_types::FailureProjection;
        let target =
            LakePublicationTarget::try_new("ice".into(), "db".into(), Some("orders".into()), None)
                .unwrap();
        let mut attempt = crate::dml::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::testkit::lake_publication_id(),
            LakePublicationFamily::DataMutation,
            target,
            None,
        );
        attempt.terminal_known_uncommitted().unwrap();
        let terminal = attempt.terminal().unwrap().clone();
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::Invalid("post-begin staging failed".into()),
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "post-begin staging failed".into(),
            ),
        ] {
            let expected = original.failure_fact();
            let failure = crate::dml::error::DmlExecutionError::from_encode(original)
                .into_dml_error(None)
                .with_publication_terminal(terminal.clone());
            let service =
                routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
            assert_eq!(service.execution_failure().unwrap().fact(), expected);
            assert_eq!(service.publication_terminal(), Some(&terminal));
            assert_eq!(
                service.publication_terminal().unwrap().disposition(),
                LakePublicationDisposition::KnownUncommitted
            );
        }
    }

    #[test]
    fn compiled_dml_refusal_survives_outer_executor_message_wrapping() {
        use novarocks_failure_types::FailureProjection;
        let original = novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
            "change-stream router".into(),
        );
        let expected = original.failure_fact();
        let failure =
            crate::dml::error::DmlExecutionError::from_encode(original).into_dml_error(None);
        let service = routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
        assert_eq!(service.execution_failure().unwrap().fact(), expected);
        let Some(novarocks_scalar_types::CompileControlError::Source(source)) =
            service.compile_control_error()
        else {
            panic!("retain the original encode source")
        };
        assert!(
            matches!(source.downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>(), Some(novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(detail)) if detail == "change-stream router")
        );
    }

    use std::sync::Mutex;

    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_query::api::WorkerTopologySnapshot;
    use novarocks_query::cancellation::QueryCancellationSource;
    use novarocks_workload_control::{
        CancellationReason as WorkCancellationReason, ResourceConfig,
    };

    #[test]
    fn coordinator_projects_query_application_session_settings_to_options() {
        let mut settings = SessionExecutionSettings::default();
        assert_eq!(
            query_options_from_session_settings(&settings)
                .as_proto()
                .query_memory_limit_per_node_bytes,
            None
        );
        settings.set_query_mem_limit_bytes(23).unwrap();
        settings.set_query_max_run_time(Duration::from_secs(17));
        settings.set_pipeline_dop(4);
        settings
            .set_runtime_filter_scan_wait_time_ms(0)
            .expect("zero is valid");
        settings
            .set_runtime_filter_wait_timeout_ms(3)
            .expect("positive timeout is valid");
        for (read, fill) in [(true, true), (true, false), (false, true), (false, false)] {
            let mut permissions = settings.clone();
            permissions.set_enable_scan_datacache(read);
            permissions.set_enable_populate_datacache(fill);
            let options = query_options_from_session_settings(&permissions);
            assert_eq!(options.as_proto().enable_scan_datacache, read);
            assert_eq!(options.as_proto().enable_populate_datacache, fill);
        }

        let options = query_options_from_session_settings(&settings);
        let proto = options.as_proto();

        assert_eq!(proto.query_max_run_time_ms, Some(17_000));
        assert_eq!(proto.query_memory_limit_per_node_bytes, Some(23));
        assert_eq!(proto.pipeline_dop, 4);
        assert_eq!(proto.runtime_filter_scan_wait_time_ms, Some(0));
        assert_eq!(proto.runtime_filter_wait_timeout_ms, Some(3));
        assert!(proto.enable_scan_datacache);
        assert!(proto.enable_populate_datacache);
    }

    #[test]
    fn mv_write_preserves_session_node_limit() {
        use crate::query_execution::contract::ResolvedQueryOptions;
        use crate::rpc::fragment_encoder::instance::encode_query_options;

        for expected in [None, Some(7), Some(0), Some(i64::MAX)] {
            let frozen = mv_write_query_options(expected);
            let prepared = ResolvedQueryOptions::from_upstream(Some(frozen.clone()));
            assert_eq!(
                frozen.as_proto().query_memory_limit_per_node_bytes,
                expected
            );
            for _ in 0..2 {
                let wire = encode_query_options(prepared.runtime_options());
                assert_eq!(wire.query_memory_limit_per_node_bytes, expected);
            }
        }
    }

    pub(super) fn ready_statement_topology() -> WorkerTopologyService {
        let topology = Arc::new(ChangingTopology::empty());
        topology.publish(eligible_topology(1));
        topology
    }

    struct ChangingTopology {
        snapshot: Mutex<WorkerTopologySnapshot>,
        changes: tokio::sync::watch::Sender<u64>,
    }

    impl ChangingTopology {
        fn empty() -> Self {
            let (changes, _) = tokio::sync::watch::channel(0);
            Self {
                snapshot: Mutex::new(WorkerTopologySnapshot::empty(0)),
                changes,
            }
        }

        fn publish(&self, snapshot: WorkerTopologySnapshot) {
            let revision = snapshot.revision();
            *self.snapshot.lock().expect("test topology lock") = snapshot;
            self.changes.send_replace(revision);
        }
    }

    impl novarocks_query::api::WorkerTopologyPort for ChangingTopology {
        fn snapshot(
            &self,
        ) -> Result<WorkerTopologySnapshot, novarocks_query::api::WorkerTopologyError> {
            Ok(self.snapshot.lock().expect("test topology lock").clone())
        }

        fn subscribe_changes(&self) -> tokio::sync::watch::Receiver<u64> {
            self.changes.subscribe()
        }

        fn validate_snapshot(
            &self,
            expected: &WorkerTopologySnapshot,
        ) -> Result<(), novarocks_query::api::WorkerTopologyValidationError> {
            if &self
                .snapshot()
                .map_err(novarocks_query::api::WorkerTopologyValidationError::Unavailable)?
                == expected
            {
                Ok(())
            } else {
                Err(novarocks_query::api::WorkerTopologyValidationError::ContentChangedWithoutRevision {
                    revision: expected.revision(),
                })
            }
        }
    }

    fn eligible_topology(revision: u64) -> WorkerTopologySnapshot {
        use novarocks_execution_types::{RuntimeEndpoint, WorkerProcessDescriptor};

        let descriptor = WorkerProcessDescriptor::try_new(
            novarocks_cluster_types::testkit::worker_process_id(),
            RuntimeEndpoint::new("127.0.0.1", 9030).expect("test endpoint"),
            RuntimeEndpoint::new("control-0.test.invalid", 19061).expect("test control endpoint"),
            "test-deployment",
            "test-build",
            novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
            Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
        )
        .expect("test descriptor");
        WorkerTopologySnapshot::try_new(
            revision,
            vec![novarocks_query::api::LiveWorkerTarget::new(0, descriptor)],
        )
        .expect("test eligible topology")
    }

    #[test]
    fn prepared_distributed_failure_route_keeps_selected_task_and_root_input() {
        use crate::query_execution::contract::DistributedQueryError;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_execution_types::{SafeDetail, TaskFailurePhase, TaskIdentity};
        use novarocks_execution_types::{StageId, TaskId};
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };

        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 8), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let task_input = ExecutionFailureInput::new(
            ConnectorError::new(ConnectorErrorKind::Internal, "private selected Task cause")
                .failure_fact(),
            SafeDetail::new("backend operation failed").unwrap(),
            ExecutionFailureSite::Task {
                identity,
                phase: TaskFailurePhase::Execution,
            },
        );
        let root_input = ExecutionFailureInput::new(
            QueryFailureReason::DeadlineExceeded.failure_fact(),
            SafeDetail::new("root read reached its original deadline").unwrap(),
            ExecutionFailureSite::RootRead { root: identity },
        );
        for (error, expected) in [
            (
                DistributedQueryError::from_execution(task_input.clone()),
                task_input,
            ),
            (
                DistributedQueryError::from_execution(root_input.clone()),
                root_input,
            ),
        ] {
            // Exercise the existing typed carrier's service projection and
            // caller fallback, without driving an attempt.
            let routed = routed_distributed_query_failure(error);
            let service = selected_execution_or_worker_fallback(
                Err(routed),
                cancellation_error(QueryCancellationReason::ExplicitKill {
                    requester_session: novarocks_query::session_control::ClientSessionKey::new(7)
                        .expect("nonzero fixture requester"),
                }),
            );
            assert_eq!(service.execution_failure(), Some(&expected));
            assert_eq!(service.user_error(), Some(&expected.user_error()));
            assert!(!service.message().contains("private"));
            assert!(service.compile_control_error().is_none());
        }
    }

    #[test]
    fn prepared_distributed_failure_route_uses_original_domain_and_control_projection() {
        use crate::query_execution::contract::{DistributedQueryError, DistributedQueryErrorKind};
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        use novarocks_query::execution_error::{ExecutionFailureSite, QueryFailureReason};
        use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;

        let source =
            ConnectorError::new(ConnectorErrorKind::Unavailable, "private connector cause");
        let expected = source.failure_fact();
        let service = routed_execution_service_error(routed_distributed_query_failure(
            DistributedQueryError::from_source(
                DistributedQueryErrorKind::Failed,
                SharedFailureCause::new(source),
            ),
        ));
        let input = service.execution_failure().unwrap();
        assert_eq!(input.fact(), expected);
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert!(!service.message().contains("private"));

        let raw = LayoutResourceError::SourceModel;
        let control = CompileControlError::from_domain(raw);
        let service = routed_execution_service_error(routed_distributed_query_failure(
            DistributedQueryError::from_encode(novarocks_plan_codec::PhysicalEncodeError::Control(
                control.clone(),
            )),
        ));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            control.failure_fact()
        );
        assert_eq!(
            service.execution_failure().unwrap().site(),
            ExecutionFailureSite::Coordinator
        );
        assert_eq!(service.compile_control_error(), Some(control));
        let Some(CompileControlError::Source(source)) = service.compile_control_error() else {
            panic!("the original control source must survive the routed boundary")
        };
        assert_eq!(source.downcast_ref::<LayoutResourceError>(), Some(&raw));

        let service = routed_execution_service_error(routed_distributed_query_failure(
            DistributedQueryError::new(DistributedQueryErrorKind::Failed, "private legacy detail"),
        ));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            QueryFailureReason::PreparationFailed.failure_fact(),
        );
        assert!(!service.message().contains("private"));
    }

    #[test]
    fn caller_cancellation_keeps_publication_verdict_without_replacing_selected_input() {
        use novarocks_connector_types::{
            LakePublicationDisposition, LakePublicationFamily, LakePublicationMarkerHeader,
            LakePublicationNextAction, LakePublicationTarget, LakePublicationTerminal,
        };
        use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;

        let control = CompileControlError::from_domain(LayoutResourceError::SourceModel);
        for reason in [
            QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 },
            QueryCancellationReason::ExplicitKill {
                requester_session: novarocks_query::session_control::ClientSessionKey::new(7)
                    .expect("nonzero fixture requester"),
            },
        ] {
            for disposition in [
                LakePublicationDisposition::KnownUncommitted,
                LakePublicationDisposition::CommitUnknown,
                LakePublicationDisposition::KnownCommitted,
            ] {
                let terminal = LakePublicationTerminal::new(
                    LakePublicationMarkerHeader::new(
                        novarocks_connector_types::testkit::lake_publication_id(),
                        LakePublicationFamily::Write,
                    ),
                    LakePublicationTarget::try_new(
                        "private-catalog".into(),
                        "private-namespace".into(),
                        Some("private-table".into()),
                        None,
                    )
                    .unwrap(),
                    disposition,
                    if disposition.do_not_retry() {
                        LakePublicationNextAction::InspectPublishedState
                    } else {
                        LakePublicationNextAction::RetryStatement
                    },
                    None,
                );
                let expected = cancellation_error(reason.clone());
                let service = selected_execution_or_worker_fallback(
                    Err(RoutedExecutionError::Publication {
                        message: "private connector diagnostic must not become the cause".into(),
                        terminal: terminal.clone(),
                        compile_control: Some(control.clone()),
                    }),
                    cancellation_error(reason.clone()),
                );
                assert_eq!(service.execution_failure(), expected.execution_failure());
                assert_eq!(service.user_error(), expected.user_error());
                assert_eq!(service.publication_terminal(), Some(&terminal));
                assert_eq!(service.compile_control_error(), Some(control.clone()));
                assert_eq!(
                    service
                        .message()
                        .contains("do_not_retry=true; do not retry statement"),
                    disposition.do_not_retry(),
                );
                assert!(!service.message().contains("private"));
            }
            let service = selected_execution_or_worker_fallback(
                Err(RoutedExecutionError::Control(control.clone())),
                cancellation_error(reason.clone()),
            );
            assert_eq!(
                service.execution_failure(),
                cancellation_error(reason).execution_failure()
            );
            assert_eq!(service.compile_control_error(), Some(control.clone()));
        }
    }

    #[test]
    fn selected_task_execution_survives_dml_publication_and_sql_descriptor() {
        use novarocks_connector_types::{
            ConnectorError, ConnectorErrorKind, LakePublicationFamily, LakePublicationTarget,
        };
        use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
        use novarocks_execution_types::{SafeDetail, TaskFailurePhase, identity::TaskIdentity};
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 7), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let source =
            ConnectorError::new(ConnectorErrorKind::Internal, "private connector diagnostic");
        let input = ExecutionFailureInput::new(
            source.failure_fact(),
            SafeDetail::new("Unexpected failure (reason 4:10)").unwrap(),
            ExecutionFailureSite::Task {
                identity,
                phase: TaskFailurePhase::Execution,
            },
        );
        let target = LakePublicationTarget::try_new(
            "catalog".into(),
            "namespace".into(),
            Some("table".into()),
            None,
        )
        .unwrap();
        let mut attempt = crate::dml::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::testkit::lake_publication_id(),
            LakePublicationFamily::Write,
            target,
            None,
        );
        attempt.terminal_initial_uncommitted().unwrap();
        let terminal = attempt.terminal().unwrap().clone();
        let control = novarocks_scalar_types::CompileControlError::ResourceExhausted;
        let error = crate::dml::error::DmlExecutionError::from_distributed(
            crate::query_execution::contract::DistributedQueryError::from_execution(input.clone()),
        )
        .into_dml_error(None)
        .with_publication_terminal(terminal.clone())
        .with_compile_control(Some(control.clone()));
        let routed = dml_result::<()>(Err(error)).unwrap_err();
        let service = routed_execution_service_error(routed);
        assert_eq!(service.execution_failure(), Some(&input));
        assert_eq!(service.publication_terminal(), Some(&terminal));
        assert_eq!(service.compile_control_error(), Some(control));
        let descriptor_message = "[query.execution.unexpected] Unexpected failure (reason 4:10)";
        assert_eq!(service.user_error(), Some(&input.user_error()));
        assert_eq!(
            service.user_error().unwrap().to_string(),
            descriptor_message
        );
        assert_eq!(
            service.message(),
            format!(
                "{descriptor_message} (lake publication id={} family=write disposition=KnownUncommitted)",
                terminal.header().publication_id(),
            ),
        );
        assert!(!terminal.do_not_retry());
        assert!(!service.message().contains("do_not_retry"));
        assert!(service.external_effect_disposition().is_none());
        assert!(!service.message().contains("private"));
        assert!(!service.message().contains("Executor:"));
        let delayed = selected_execution_or_worker_fallback(
            Err(RoutedExecutionError::Execution {
                input: Box::new(input.clone()),
                terminal: Some(terminal.clone()),
                compile_control: None,
                external_effect_disposition: None,
            }),
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 }),
        );
        assert_eq!(delayed.execution_failure(), Some(&input));
        assert_eq!(delayed.publication_terminal(), Some(&terminal));
        assert_eq!(delayed.message(), service.message());
        let legacy = selected_execution_or_worker_fallback(
            Err(RoutedExecutionError::Engine("legacy worker stopped".into())),
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 }),
        );
        let fallback =
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 });
        assert_eq!(legacy.execution_failure(), fallback.execution_failure());
        assert!(legacy.execution_failure().is_some());
        assert_eq!(legacy.kind(), QueryServiceErrorKind::Timeout);
        assert_eq!(legacy.message(), fallback.message());
    }

    #[test]
    fn original_control_failure_preserves_publication_verdict_and_is_not_cancellation() {
        use novarocks_connector_types::{LakePublicationFamily, LakePublicationTarget};
        use novarocks_failure_types::FailureProjection;
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let target = LakePublicationTarget::try_new(
            "catalog".into(),
            "namespace".into(),
            Some("table".into()),
            None,
        )
        .unwrap();
        let mut attempt = crate::dml::attempt::DmlPublicationAttempt::new(
            novarocks_connector_types::testkit::lake_publication_id(),
            LakePublicationFamily::DataMutation,
            target,
            None,
        );
        attempt.terminal_initial_uncommitted().unwrap();
        let terminal = attempt.terminal().unwrap().clone();
        for raw in [
            LayoutResourceError::SourceModel,
            LayoutResourceError::Arithmetic,
        ] {
            let expected = raw.failure_fact();
            let cause = CompileControlError::from_domain(raw);
            let error = crate::dml::error::DmlError::compile_control(cause.clone())
                .with_publication_terminal(terminal.clone());
            let result = dml_result::<()>(Err(error));
            let Err(RoutedExecutionError::Execution {
                input,
                terminal: actual,
                compile_control,
                external_effect_disposition,
            }) = result
            else {
                panic!("the originating input, publication and rich source must survive")
            };
            assert_eq!(input.fact(), expected);
            assert_eq!(
                input.site(),
                novarocks_query::execution_error::ExecutionFailureSite::Coordinator
            );
            assert_eq!(actual, Some(terminal.clone()));
            assert_eq!(compile_control, Some(cause.clone()));
            let service = routed_execution_service_error(RoutedExecutionError::Execution {
                input: input.clone(),
                terminal: actual,
                compile_control,
                external_effect_disposition,
            });
            assert_eq!(service.execution_failure(), Some(input.as_ref()));
            assert_eq!(service.user_error(), Some(&input.user_error()));
            assert_ne!(service.kind(), QueryServiceErrorKind::Interrupted);
            assert_ne!(service.kind(), QueryServiceErrorKind::Timeout);
            assert_eq!(service.publication_terminal(), Some(&terminal));
            assert_eq!(service.compile_control_error(), Some(cause.clone()));
            assert_eq!(
                service.compile_control_error().unwrap().failure_fact(),
                expected
            );
            let service = routed_execution_service_error(routed_compiler_failure(
                CoordinatorQueryCompilerError::Control(cause.clone()),
                "SELECT value",
            ));
            assert_eq!(service.compile_control_error(), Some(cause));
        }
    }

    fn test_governed_cancellation() -> (
        novarocks_workload_control::WorkloadControl,
        novarocks_workload_control::RootWork,
        QueryCancellationView,
    ) {
        let workload = novarocks_workload_control::WorkloadControl::try_new(
            novarocks_workload_control::WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024 * 1024,
                control_bytes: 1024,
                per_scope_bytes: 1024 * 1024 - 1024,
            },
        )
        .expect("test workload");
        workload.mark_ready().expect("test workload ready");
        let root = workload
            .try_begin_root(WorkRequest::new(
                novarocks_workload_control::WorkClass::Query,
            ))
            .expect("test root");
        let cancellation = QueryCancellationView::governed(
            root.owner
                .scope()
                .cancellation()
                .expect("test cancellation"),
            None,
        );
        (workload, root, cancellation)
    }

    #[tokio::test]
    async fn drop_view_runs_the_original_synchronous_ddl_on_the_dispatcher() {
        use crate::catalog_application::query_catalog::new_query_catalog_service;
        use crate::query_execution::kernels::ViewExecutionKernel;
        use novarocks_query::cpu::DispatchExecutorOwner;
        use novarocks_query::session_control::ClientSessionKey;
        use novarocks_query::view::{QueryViewService, ViewCommand};

        let (_workload, root, cancellation) = test_governed_cancellation();
        let mut dispatcher = DispatchExecutorOwner::new();
        let request = RequestContext::admit(RequestAdmission::new(
            None,
            "default".to_owned(),
            ClusterRole::Coordinator,
            WorkerTopologySnapshot::empty(0),
            novarocks_query::statement_workers::testkit::statement_workers(0),
            None,
            cancellation.clone(),
            novarocks_sql::compiler::SessionOptimizerSettings::default(),
            crate::connector::test_statement_settings(),
            None,
        ));
        let command = CommandContext::new(
            root.owner.scope(),
            crate::connector::statement_request_context(
                cancellation,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
            StatementToken::new(SessionToken::new(ClientSessionKey::new(71).unwrap()), 1),
            "dispatcher-ddl-test",
        );
        let sealed = crate::fixtures::functions::identity_only();
        let view = ViewCommandExecutor::new(ViewExecutionKernel::new(
            Arc::new(sealed.metadata().clone()),
            Arc::new(new_query_catalog_service()),
            None,
            Arc::new(novarocks_catalog::ConnectorControlHost::new()),
            Arc::new(novarocks_access_control::NoUserGroups),
            Arc::new(QueryViewService::new()),
            crate::application::test_constant_policy(),
            Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
            sealed,
        ));
        let source = "DROP VIEW IF EXISTS dispatch_test";
        let ast::TrinoStatement::DropView(node) =
            novarocks_query::sql::parse_single_statement(source).unwrap()
        else {
            panic!("expected Trino DROP VIEW statement")
        };
        let result = execute_product_command_edge(
            dispatcher.executor(),
            request,
            command,
            move |request, command| {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("dispatcher-query-")
                );
                view.execute_command(
                    ViewCommand::Drop {
                        source,
                        node: &node,
                    },
                    request.session().current_catalog(),
                    request.session().current_database(),
                    request.session().sql_semantics().statement_session(),
                    command.connector_context(),
                    request,
                )
                .map(|result| match result {
                    crate::view::command::ViewExecution::Complete(output) => *output,
                    _ => panic!("DROP VIEW cannot create a declaration"),
                })
            },
        )
        .await
        .unwrap();
        assert!(matches!(result, StatementResult::Ok));
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        root.owner.complete();
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test]
    async fn synchronous_dispatch_refusal_returns_original_statement_owner_and_typed_cause() {
        use novarocks_coordination_types::{ExecutorKind, QueryFailureReason};
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::cpu::{DispatchExecutorOwner, WorkerClaimError};
        use std::error::Error;

        let (_workload, root, cancellation) = test_governed_cancellation();
        let original_scope = root.owner.scope();
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        executor
            .submitter()
            .fail_next_thread_spawn_for_test(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "dispatcher test thread unavailable",
            ));
        let (result, owner, _) = execute_synchronous_stage(
            executor.clone(),
            cancellation.clone(),
            root.owner,
            None,
            None,
            || -> Result<(), _> { panic!("a refused command must never execute") },
        )
        .await
        .unwrap();
        let service = routed_execution_service_error(result.unwrap_err());
        let cause = service
            .failure_cause()
            .expect("retained executor submission failure");
        let submission = cause.downcast_ref::<ElasticPublishRefusal>().unwrap();
        assert!(matches!(
            submission,
            ElasticPublishRefusal::Claim(WorkerClaimError::Spawn {
                executor: ExecutorKind::Dispatcher,
                ..
            })
        ));
        let source = submission.source().unwrap().source().unwrap();
        assert_eq!(
            source.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact(),
        );
        assert_eq!(
            service.execution_failure().unwrap().error_kind(),
            novarocks_query::api::QueryExecutionErrorKind::Rejected,
        );
        assert!(owner.is_for_scope(&original_scope));
        assert!(cancellation.reason().is_none());

        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        let (result, owner, _) = execute_synchronous_stage(
            executor,
            cancellation.clone(),
            owner,
            None,
            None,
            || -> Result<(), _> { panic!("a closed dispatcher must never execute") },
        )
        .await
        .unwrap();
        let closed = routed_execution_service_error(result.unwrap_err());
        assert_eq!(
            closed.execution_failure().unwrap().fact(),
            QueryFailureReason::DispatchExecutorClosed.failure_fact(),
        );
        assert!(owner.is_for_scope(&original_scope));
        assert!(cancellation.reason().is_none());
        owner.complete();
    }

    #[tokio::test]
    async fn synchronous_dispatch_preserves_business_failure_and_original_worker_panic() {
        use novarocks_coordination_types::QueryFailureReason;
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::cpu::{DispatchExecutorOwner, ExecutorJobFailure};

        let (_workload, root, cancellation) = test_governed_cancellation();
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        let (result, owner, _) = execute_synchronous_stage(
            executor.clone(),
            cancellation.clone(),
            root.owner,
            None,
            None,
            || {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("dispatcher-query-")
                );
                Err::<(), _>(RoutedExecutionError::Engine(
                    "original command error".into(),
                ))
            },
        )
        .await
        .unwrap();
        assert_eq!(
            routed_execution_service_error(result.unwrap_err()).message(),
            "original command error"
        );

        let Err(failure) = execute_synchronous_stage(
            executor,
            cancellation,
            owner,
            None,
            None,
            || -> Result<(), _> { std::panic::panic_any(917_u32) },
        )
        .await
        else {
            panic!("worker panic must arrive as the original execution failure")
        };
        assert_eq!(
            failure.execution_failure().unwrap().fact(),
            QueryFailureReason::ExecutorWorkerPanicked.failure_fact(),
        );
        assert!(
            failure
                .failure_cause()
                .unwrap()
                .downcast_ref::<ExecutorJobFailure>()
                .unwrap()
                .original_payload_is::<u32>()
        );
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
    }

    async fn assert_abandoned_synchronous_window() {
        use novarocks_query::cpu::DispatchExecutorOwner;
        use novarocks_workload_control::{WorkloadConfig, WorkloadControl};

        let workload = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024 * 1024,
                control_bytes: 1024,
                per_scope_bytes: 1024 * 1024 - 1024,
            },
        )
        .unwrap();
        let capacity = workload.result_handles();
        workload.mark_ready().unwrap();
        let (root, window) = workload
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(novarocks_workload_control::WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let (owner, business) = (root.owner, Some(root.business));
        let cancellation =
            QueryCancellationView::governed(owner.scope().cancellation().unwrap(), None);
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        let alias = window.retain_alias();
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let worker_gate = Arc::clone(&gate);
        let (started, running) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            let produce = move || {
                started.send(()).unwrap();
                let (open, changed) = &*worker_gate;
                let (open, _) = changed
                    .wait_timeout_while(open.lock().unwrap(), Duration::from_secs(5), |open| !*open)
                    .unwrap();
                assert!(*open, "test worker gate timed out");
                Ok(StatementResult::Ok)
            };
            execute_synchronous_stage(executor, cancellation, owner, Some(alias), None, produce)
                .await
                .map(|(result, owner, _window)| (result, owner))
        });
        tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap();
        if let Some(business) = business {
            business.release();
        }
        drop(window);
        caller.abort();
        assert!(matches!(caller.await, Err(error) if error.is_cancelled()));
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        let (open, changed) = &*gate;
        *open.lock().unwrap() = true;
        changed.notify_all();
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn abandoned_synchronous_command_retains_its_window_until_actual_worker_exit() {
        assert_abandoned_synchronous_window().await;
    }

    async fn assert_cancelled_cpu_window_until_worker_exit(class: ResultWindowClass) {
        use novarocks_query::cpu::DispatchExecutorOwner;
        use novarocks_workload_control::{WorkloadConfig, WorkloadControl};

        let workload = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024 * 1024,
                control_bytes: 1024,
                per_scope_bytes: 1024 * 1024 - 1024,
            },
        )
        .unwrap();
        let capacity = workload.result_handles();
        workload.mark_ready().unwrap();
        let root = workload
            .root_admission()
            .begin_query_root(WorkRequest::new(
                novarocks_workload_control::WorkClass::Query,
            ))
            .unwrap();
        let (permit, window) = root
            .owner
            .scope()
            .admit_query_with_result(class)
            .unwrap()
            .await
            .unwrap();
        let source = QueryCancellationSource::new();
        let cancellation = source.view();
        let mut dispatcher = DispatchExecutorOwner::new();
        let executor = dispatcher.executor();
        let alias = window.retain_alias();
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let worker_gate = Arc::clone(&gate);
        let (started, running) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            executor
                .submitter()
                .run_cancellable_job(cancellation, move || {
                    started.send(()).unwrap();
                    let (open, changed) = &*worker_gate;
                    let (open, _) = changed
                        .wait_timeout_while(open.lock().unwrap(), Duration::from_secs(5), |open| {
                            !*open
                        })
                        .unwrap();
                    assert!(*open, "test compiler gate timed out");
                    (StatementResult::Ok, Some(alias))
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap();
        source.request(QueryCancellationReason::ClientDisconnected);
        assert!(matches!(
            caller.await.unwrap(),
            Err(novarocks_query::cpu::ExecutorRunError::Cancelled(
                QueryCancellationReason::ClientDisconnected
            ))
        ));
        drop(permit);
        root.owner.complete();
        drop(window);
        let expected = match class {
            ResultWindowClass::Client => [1, 0, 0, 0],
            ResultWindowClass::Local => [0, 1, 0, 0],
            ResultWindowClass::Internal => [0, 0, 1, 0],
            ResultWindowClass::Closing => unreachable!("preparation cannot enter Closing"),
        };
        assert_eq!(capacity.snapshot().held_positions, expected);
        let (open, changed) = &*gate;
        *open.lock().unwrap() = true;
        changed.notify_all();
        dispatcher
            .shutdown_until(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[tokio::test]
    async fn cancelled_cpu_work_keeps_internal_window_until_worker_exit() {
        assert_cancelled_cpu_window_until_worker_exit(ResultWindowClass::Internal).await;
    }

    #[tokio::test]
    async fn cancelled_cpu_work_keeps_client_window_until_worker_exit() {
        assert_cancelled_cpu_window_until_worker_exit(ResultWindowClass::Client).await;
    }

    #[tokio::test]
    async fn cancelled_cpu_work_keeps_local_window_until_worker_exit() {
        assert_cancelled_cpu_window_until_worker_exit(ResultWindowClass::Local).await;
    }

    #[tokio::test]
    async fn initial_query_topology_wait_reloads_after_revision_event() {
        let topology = Arc::new(ChangingTopology::empty());
        let service: WorkerTopologyService = topology.clone();
        let (_workload, root, cancellation) = test_governed_cancellation();
        let published = eligible_topology(1);
        let publish = async {
            tokio::task::yield_now().await;
            topology.publish(published);
        };

        let (observed, ()) = tokio::join!(
            wait_for_initial_query_topology(&service, &cancellation, None),
            publish
        );
        assert_eq!(observed.expect("topology becomes eligible").revision(), 1);
        root.owner.complete();
        root.business.release();
    }

    #[tokio::test]
    async fn initial_query_topology_wait_observes_statement_cancellation() {
        let topology = Arc::new(ChangingTopology::empty());
        topology.publish(eligible_topology(1));
        let service: WorkerTopologyService = topology;
        let (_workload, root, cancellation) = test_governed_cancellation();
        root.owner.cancel(WorkCancellationReason::ExplicitKill {
            requester_session: 91,
        });

        let error = wait_for_initial_query_topology(&service, &cancellation, None)
            .await
            .expect_err("cancelled statement cannot keep waiting for topology");
        assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted);
        root.owner.complete();
        root.business.release();
    }

    #[tokio::test]
    async fn initial_topology_wait_requires_a_new_eligible_revision() {
        let topology = Arc::new(ChangingTopology::empty());
        topology.publish(eligible_topology(1));
        let service: WorkerTopologyService = topology.clone();
        let (_workload, root, cancellation) = test_governed_cancellation();
        let publish = async {
            tokio::task::yield_now().await;
            topology.publish(eligible_topology(2));
        };

        let (observed, ()) = tokio::join!(
            wait_for_eligible_query_topology_after(
                &service,
                &cancellation,
                1,
                Instant::now() + Duration::from_secs(1),
            ),
            publish
        );
        assert_eq!(
            observed
                .expect("initial placement becomes eligible")
                .revision(),
            2
        );
        root.owner.complete();
        root.business.release();
    }

    #[test]
    fn cancellation_errors_keep_timeout_distinct_from_interrupts() {
        assert_eq!(
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 25 }).kind(),
            QueryServiceErrorKind::Timeout
        );
        assert_eq!(
            cancellation_error(QueryCancellationReason::ClientDisconnected).kind(),
            QueryServiceErrorKind::Interrupted
        );
        assert_eq!(
            cancellation_error(QueryCancellationReason::ExplicitKillConnection {
                requester_session: novarocks_query::session_control::ClientSessionKey::new(8)
                    .expect("nonzero fixture requester")
            })
            .kind(),
            QueryServiceErrorKind::Interrupted
        );
    }

    #[test]
    fn preparation_errors_keep_timeout_distinct_from_unavailability() {
        let cancellation = novarocks_query::cancellation::QueryCancellationSource::new().view();
        assert_eq!(
            QueryServiceError::new(QueryServiceErrorKind::Timeout, "deadline elapsed")
                .reconcile_local_stop_observation(&cancellation)
                .kind(),
            QueryServiceErrorKind::Timeout
        );
        assert_eq!(
            QueryServiceError::new(QueryServiceErrorKind::Unavailable, "topology unavailable")
                .reconcile_local_stop_observation(&cancellation)
                .kind(),
            QueryServiceErrorKind::Unavailable
        );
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

#[cfg(test)]
mod maintenance_selected_failure_tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{SafeDetail, TaskFailurePhase, TaskIdentity};
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_table_maintenance::runtime::{MaintenanceJobState, TerminalError};

    fn selected_input() -> ExecutionFailureInput {
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 18), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        ExecutionFailureInput::new(
            novarocks_local_compiler::FragmentCompileError::Unsupported {
                node: None,
                feature: "connector relation other than a table",
            }
            .failure_fact(),
            SafeDetail::new("local fragment capability admission failed").unwrap(),
            ExecutionFailureSite::Task {
                identity,
                phase: TaskFailurePhase::Preparation,
            },
        )
    }

    #[test]
    fn maintenance_selected_input_reaches_sql_without_text_reclassification() {
        let input = selected_input();
        let terminal = TerminalError::known_uncommitted("private backend diagnostic")
            .with_execution_failure(Some(input.clone()));
        let service = routed_execution_service_error(product_command_error(
            maintenance_command_error(terminal),
        ));
        assert_eq!(service.execution_failure(), Some(&input));
        assert_eq!(
            service.user_error().unwrap().code(),
            input.user_error().code()
        );
        assert!(service.message().starts_with("[UnsupportedCompiledShape]"));
        assert!(!service.message().contains("private backend diagnostic"));
        // The same text without the selected input is not evidence.
        let text = maintenance_command_error(TerminalError::known_uncommitted(
            input.user_error().to_string(),
        ));
        assert_eq!(text.execution_failure(), None);
    }

    #[test]
    fn maintenance_selected_input_and_publication_verdict_both_reach_sql() {
        use novarocks_query::api::StatementExternalEffectDisposition;
        for (state, disposition, label) in [
            (
                MaintenanceJobState::CommitUnknown,
                StatementExternalEffectDisposition::CommitUnknown,
                "CommitUnknown",
            ),
            (
                MaintenanceJobState::KnownCommittedFinalizationFailed,
                StatementExternalEffectDisposition::KnownCommitted,
                "KnownCommitted",
            ),
            (
                MaintenanceJobState::KnownUncommitted,
                StatementExternalEffectDisposition::KnownUncommitted,
                "KnownUncommitted",
            ),
        ] {
            let input = selected_input();
            let control = novarocks_scalar_types::CompileControlError::ResourceExhausted;
            let mut terminal = TerminalError::known_uncommitted("private publication detail")
                .with_execution_failure(Some(input.clone()))
                .with_compile_control(Some(control.clone()));
            terminal.state = state;
            let command = maintenance_command_error(terminal);
            assert_eq!(command.execution_failure(), Some(&input));
            assert_eq!(command.external_effect_disposition(), Some(disposition));
            let service = routed_execution_service_error(product_command_error(command));
            assert_eq!(service.execution_failure(), Some(&input));
            assert_eq!(service.compile_control_error(), Some(control));
            assert_eq!(service.external_effect_disposition(), Some(disposition));
            assert_eq!(service.publication_terminal(), None); // No invented identity/header.
            assert_eq!(
                service.user_error().unwrap().code(),
                input.user_error().code()
            );
            assert!(service.message().starts_with("[UnsupportedCompiledShape]"));
            assert!(!service.message().contains("private publication detail"));
            assert_eq!(
                service.message().contains("do not retry statement"),
                disposition.do_not_retry()
            );
            if disposition.do_not_retry() {
                assert!(service.message().contains(label));
            }
        }
        // An untyped message is still not evidence of an execution cause.
        let command = maintenance_command_error(TerminalError::commit_unknown(
            "original publication verdict",
        ));
        assert_eq!(command.execution_failure(), None);
        assert_eq!(
            command.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(command.to_string().contains("original publication verdict"));
        let service = routed_execution_service_error(product_command_error(command));
        assert_eq!(service.execution_failure(), None);
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.message().contains("original publication verdict"));
        assert!(service.message().contains("do not retry statement"));
    }
    #[test]
    fn maintenance_untyped_publication_survives_original_caller_control_fallback() {
        use novarocks_query::api::StatementExternalEffectDisposition;
        let command =
            maintenance_command_error(TerminalError::commit_unknown("original abort uncertainty"));
        let fallback =
            cancellation_error(QueryCancellationReason::DeadlineExceeded { timeout_ms: 1 });
        let expected = fallback.execution_failure().cloned();
        let service = selected_execution_or_worker_fallback(
            Err(product_command_error(command)),
            fallback.clone(),
        );
        assert_eq!(service.execution_failure(), expected.as_ref());
        assert_eq!(service.kind(), fallback.kind());
        assert_eq!(
            service.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.message().contains("do not retry statement"));
    }
}

#[cfg(test)]
mod maintenance_failure_cause_tests {
    use super::*;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn neutral_command_effect_preserves_non_lake_cause_without_domain_terminal() {
        use novarocks_query::api::StatementExternalEffectDisposition;
        let cause = SharedFailureCause::new(novarocks_workload_control::WorkError::Capacity(
            "original statement input",
        ));
        let fact = cause.failure_fact();
        for disposition in [
            StatementExternalEffectDisposition::KnownUncommitted,
            StatementExternalEffectDisposition::CommitUnknown,
            StatementExternalEffectDisposition::KnownCommitted,
        ] {
            for control in [
                None,
                Some(CompileControlError::Cancelled),
                Some(CompileControlError::DeadlineExceeded),
                Some(CompileControlError::ResourceExhausted),
            ] {
                let command = CommandError::from_failure_cause(cause.clone())
                    .with_compile_control(control.clone())
                    .with_external_effect_disposition(Some(disposition));
                let service = selected_execution_or_worker_fallback(
                    Err(product_command_error(command)),
                    internal_error("late observer failure"),
                );
                assert_eq!(service.failure_cause(), Some(&cause));
                assert_eq!(service.execution_failure().unwrap().fact(), fact);
                assert_eq!(service.external_effect_disposition(), Some(disposition));
                assert!(service.publication_terminal().is_none());
                assert_eq!(service.compile_control_error(), control);
                assert!(!service.message().contains("maintenance publication"));
                assert!(!service.message().contains("lake publication"));
                assert_eq!(
                    service.message().contains("do not retry statement"),
                    disposition.do_not_retry()
                );
            }
        }
    }

    #[test]
    fn command_projection_and_late_fallback_keep_original_source_and_publication() {
        let mutation = novarocks_connector_api::connector::ConnectorMutationFailure::from_connector(
            novarocks_connector_types::ConnectorError::compile_interruption(
                CompileControlError::from_domain(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic),
            ),
        );
        let cause = SharedFailureCause::new(mutation);
        let fact = cause.failure_fact();
        let original = novarocks_table_maintenance::runtime::TerminalError::commit_unknown(
            "publication unknown",
        )
        .with_failure_cause(Some(cause.clone()));
        let routed = product_command_error(maintenance_command_error(original));
        let service =
            selected_execution_or_worker_fallback(Err(routed), internal_error("late stop"));
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(service.execution_failure().unwrap().fact(), fact);
        assert_eq!(
            service.external_effect_disposition(),
            Some(novarocks_query::api::StatementExternalEffectDisposition::CommitUnknown)
        );
        assert!(service.compile_control_error().is_none());
        assert_eq!(
            std::error::Error::source(&service)
                .unwrap()
                .downcast_ref::<SharedFailureCause>(),
            Some(&cause)
        );
    }
}

#[cfg(test)]
mod mv_guard_application_cause_tests {
    use super::*;
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn dml_guard_application_retains_original_qse_and_cause_through_late_stop() {
        let connector = novarocks_connector_types::ConnectorError::from_domain_static(
            novarocks_connector_types::ConnectorErrorKind::Interrupted,
            CompileControlError::ResourceExhausted,
            "original guarded DML connector refusal",
        );
        let cause = std::error::Error::source(&connector)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let original = crate::mv::domain::application::connector_application_error(connector);
        let failure =
            crate::dml::error::DmlExecutionError::from(original.clone()).into_dml_error(None);
        let routed = dml_result::<()>(Err(failure));
        let service = selected_execution_or_worker_fallback(
            routed.map(|_| StatementResult::Ok),
            QueryServiceError::from_compile_control(CompileControlError::Cancelled),
        );
        assert_eq!(service, original);
        assert_eq!(service.failure_cause(), Some(&cause));
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            cause.failure_fact()
        );
    }

    #[test]
    fn dml_guard_plain_policy_message_stays_plain() {
        let original = crate::mv::domain::application::application_error(
            "table is a materialized view; use its MV command",
        );
        let failure =
            crate::dml::error::DmlExecutionError::from(original.clone()).into_dml_error(None);
        let service = routed_execution_service_error(dml_result::<()>(Err(failure)).unwrap_err());
        assert_eq!(service, original);
        assert!(service.failure_cause().is_none());
        assert!(service.execution_failure().is_none());
    }
}
#[cfg(test)]
mod product_user_error_projection_tests {
    use super::*;
    #[test]
    fn original_product_descriptor_keeps_its_code_and_independent_effect() {
        let novarocks_sql::compiler::SqlCompileError::Analyze(analyze) =
            novarocks_sql::compiler::SqlCompileError::from(
                novarocks_functions::FunctionBindingError::UnavailableImplementation(
                    novarocks_functions::FunctionOverloadId::try_new(
                        "fixture/product/missing-pure-v1",
                    )
                    .unwrap(),
                ),
            )
        else {
            panic!("the actual analyzer authors the descriptor")
        };
        let original = analyze.to_user_error(None);
        for effect in [
            None,
            Some(novarocks_query::api::StatementExternalEffectDisposition::KnownCommitted),
        ] {
            let command = CommandError::from_user_error(original.clone())
                .with_external_effect_disposition(effect);
            let selected = routed_execution_service_error(product_command_error(command));
            assert_eq!(selected.user_error(), Some(&original));
            assert_eq!(selected.external_effect_disposition(), effect);
            assert!(selected.compile_control_error().is_none());
        }
    }
}
