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

//! Catalog operations use the statement's original admission and connector context.
use crate::{command::CatalogCommandExecutor, iceberg_ref_command::IcebergRefCommandExecutor};
use novarocks_catalog_types::naming::DEFAULT_CATALOG;
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CatalogCommandConsumer, CommandContext, CommandError, CommandErrorKind, CommandFuture},
    command_result::{
        RoutedExecutionError, local_command_producer, procedure_command_error,
        product_command_error,
    },
    cpu::DispatchExecutor,
    protocol_delivery::QuerySessionOutput as StatementResult,
    service::{
        command_worker::execute_prepared_dml_statement,
        product_command::{
            SynchronousCommandFailure, execute_product_command_edge, run_product_command,
        },
    },
    view::command::ViewCommandExecutor,
};
use std::sync::Arc;
#[derive(Clone)]
pub struct CatalogCommands {
    pub policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
    pub catalog: CatalogCommandExecutor,
    pub view: ViewCommandExecutor,
    pub iceberg_ref: IcebergRefCommandExecutor,
    pub executor: DispatchExecutor,
    pub connector_io: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
}

impl CatalogCommandConsumer for CatalogCommands {
    fn create_catalog(
        &self,
        pending: novarocks_sql_parser::ast::TrinoCreateCatalog,
        input: novarocks_query::service::catalog_properties::PropertyStatement<'_>,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    > {
        crate::catalog_action::prepare(self.catalog.clone(), pending, input)
    }
    fn create_schema(
        &self,
        statement: novarocks_sql_parser::ast::TrinoCreateSchema,
        input: novarocks_query::service::catalog_properties::PropertyStatement<'_>,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    > {
        crate::schema_create_action::prepare(&self.catalog, statement, input)
    }
    fn table_properties(
        &self,
        pending: novarocks_query::service::catalog_properties::TablePropertyInput,
        access: novarocks_access_control::StatementAccess,
        input: novarocks_query::service::catalog_properties::PropertyStatement<'_>,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    > {
        crate::table_create_action::prepare(self.catalog.clone(), pending, access, input)
    }
    fn create_branch(
        &self,
        source: std::sync::Arc<str>,
        node: novarocks_sql_parser::ast::TrinoCreateBranch,
        cpu_context: novarocks_query::preparation::property_cpu_context::PropertyCpuContext,
        request: RequestContext,
        command: CommandContext,
        worker: novarocks_query::service::command_worker::WorkerInput,
    ) -> novarocks_query::service::command_worker::TypedCommandWorker {
        let engine = self.iceberg_ref.clone();
        let connector = command.connector_context().clone();
        let prepare_connector = connector.clone();
        Box::pin(execute_prepared_dml_statement(
            worker.executor,
            worker.cancellation,
            worker.owner,
            worker.window,
            worker.start,
            move || {
                let mut constants = cpu_context.constant_port();
                engine
                    .prepare_trino_branch(
                        &source,
                        &node,
                        &request,
                        &prepare_connector,
                        &mut constants,
                        &cpu_context.control,
                    )
                    .map_err(RoutedExecutionError::Application)
            },
            move |prepared| prepared.execute(&connector).map_err(product_command_error),
        ))
    }

    fn acquire_namespace_property_binding(
        &self,
        name: &novarocks_sql::semantic::ObjectName,
        request_context: &RequestContext,
    ) -> Result<novarocks_query::api::CatalogNamespacePropertyBinding, CommandError> {
        self.catalog
            .acquire_namespace_property_binding(name, request_context)
    }

    fn acquire_procedure_binding(
        &self,
        name: &novarocks_connector_types::CatalogName,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorControlPlanningPin>, CommandError>
    {
        self.catalog.acquire_procedure_binding(name)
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

    fn prepare_catalog_publication_action(
        &self,
        command: &novarocks_sql::semantic::CatalogSqlCommand,
        request_context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<
        Option<Box<dyn novarocks_query::session_control::GovernedStatementAction>>,
        CommandError,
    > {
        if let Some(action) = crate::table_mutation_action::prepare_direct(
            &self.catalog,
            command,
            request_context,
            command_context,
        )? {
            return Ok(Some(action));
        }
        crate::catalog_publication_action::prepare(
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
        crate::statement_action::prepare(&self.catalog, command, command_context)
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
                        crate::command::execute_show_create_table(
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
