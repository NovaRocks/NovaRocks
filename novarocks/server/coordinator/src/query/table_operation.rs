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

//! Connect each bound table operation to its owner on the original planning CPU.
use std::time::SystemTime;

use crate::catalog_application::command::{IcebergTableMutation, PreparedIcebergTableMutation};
use novarocks_catalog::ref_flow::{self, TrinoTagAction};
pub(crate) use novarocks_catalog::table_procedure::PreparedTableProcedureMutation;
use novarocks_catalog::table_procedure::{project_property_unsets, project_schema_change};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::ConnectorPropertyChange;
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorMaintenanceDuration,
};
use novarocks_query::sql::table_operation::{
    TableOperation, declaration_mismatch as invariant, route,
};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::CommandErrorKind,
    session_control::GovernedStatementAction,
    session_error::QueryServiceError,
    sql::{
        lower_object_name, property_evaluation::DdlPropertyConstantPort,
        trino_table_command::bind_trino_table_execute,
    },
};
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandContext, CommandError},
};
use novarocks_result_types::ClientPresentationFamily;
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql_parser::{Span, ast::TrinoTableExecute};
use novarocks_table_maintenance::MaintenanceTarget;
use novarocks_table_maintenance::{
    execution::{
        MaintenanceRequestContext,
        command::{
            MaintenanceCommandExecutor, PreparedTableExecute, maintenance_command_error,
            maintenance_target_error,
            table_execute::{BoundMaintenanceProcedure, project_maintenance, session_minimum},
        },
    },
    metadata_action::prepare_metadata_action,
    runtime::TerminalError,
};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct TableProcedures {
    pub maintenance: MaintenanceCommandExecutor,
    pub catalog: Option<Arc<dyn novarocks_catalog::CatalogApplicationPort>>,
    pub controls: Arc<dyn novarocks_connector_api::connector::ConnectorControlRegistry>,
    pub protection: Arc<dyn novarocks_catalog::protection::TableProtection>,
}
impl novarocks_catalog::resolver::CatalogAdmission for TableProcedures {
    fn catalog_application(&self) -> Option<&dyn novarocks_catalog::CatalogApplicationPort> {
        self.catalog.as_deref()
    }
}
pub(super) enum PreparedTrinoTableExecute {
    Action(Box<dyn GovernedStatementAction>),
    AddFiles(crate::query_execution::dml::add_files::ResolvedAddFiles),
    Mutation(PreparedTableProcedureMutation),
    #[cfg(novarocks_dev_controls)]
    EqualityDelete(crate::query_execution::dml::delete::OwnedDeleteStatement),
}

/// The caller schedules this on the original planning CPU and starts the
/// returned Action (or original ADD FILES worker) on the same statement Root.
pub(super) fn prepare_trino_table_execute(
    executor: &TableProcedures,
    source: &str,
    statement: &Arc<novarocks_sql_parser::ast::TrinoTableExecute>,
    context: &RequestContext,
    command_context: &CommandContext,
    statement_started_at: std::time::SystemTime,
    constants: &mut dyn novarocks_query::sql::property_evaluation::DdlPropertyConstantPort,
    #[cfg(novarocks_dev_controls)] observation: Option<
        novarocks_query::preparation_diagnostics::StatementObservationHandle,
    >,
) -> Result<PreparedTrinoTableExecute, CommandError> {
    let family = context.session().presentation().copied().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "maintenance client result requires an explicit presentation",
        )
    })?;
    executor.prepare_trino_table_execute(
        source,
        statement,
        context,
        command_context,
        MaintenanceRequestContext {
            current_catalog: context.session().current_catalog(),
            current_database: context.session().current_database(),
        },
        context.execution(),
        command_context.connector_context(),
        statement_started_at,
        constants,
        family,
        #[cfg(novarocks_dev_controls)]
        observation,
    )
}
impl TableProcedures {
    /// Called in the original statement's preparation, with its own constant
    /// interpreter on the admitted CPU and the already-frozen request facts.
    fn prepare_trino_table_execute(
        &self,
        source: &str,
        statement: &Arc<TrinoTableExecute>,
        request: &RequestContext,
        command: &CommandContext,
        context: MaintenanceRequestContext<'_>,
        execution: &QueryExecutionContext,
        connector: &ConnectorRequestContext,
        statement_started_at: SystemTime,
        constants: &mut dyn DdlPropertyConstantPort,
        family: ClientPresentationFamily,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<PreparedTrinoTableExecute, CommandError> {
        let target = crate::catalog_application::resolver::resolve_existing_table_target(
            self,
            &lower_object_name(&statement.table.name),
            context.current_catalog,
            context.current_database,
        )
        .map_err(maintenance_target_error)?;
        let selected_catalog_name = CatalogName::parse(&target.catalog)
            .map_err(TerminalError::from_original_cause)
            .map_err(maintenance_command_error)?;
        let planning = self
            .controls
            .acquire_current(&selected_catalog_name)
            .map_err(TerminalError::from_original_cause)
            .map_err(maintenance_command_error)?;
        let descriptor = planning.binding().descriptor();
        let connector_name = &descriptor.connector_name;
        if connector_name != &target.connector_name
            || descriptor.catalog_name != selected_catalog_name
        {
            return Err(CommandError::new(
                CommandErrorKind::Conflict,
                "Table procedure catalog admission does not match its retained generation",
            ));
        }
        let control =
            novarocks_query::preparation::planning::sql_compile_control_from_execution(execution);
        let bound = bind_trino_table_execute(
            source,
            statement,
            connector_name,
            constants,
            &target.catalog,
            &control,
        )
        .map_err(crate::query::procedure_command_error)?;
        let operation = route(bound);
        #[cfg(novarocks_dev_controls)]
        if let TableOperation::EqualityDelete(bound) = operation {
            use crate::query_execution::dml::delete::{
                OwnedDeleteStatement, ResolvedEqualityDeleteTarget,
                equality::PreparedEqualityDelete,
            };
            let statement = PreparedEqualityDelete::from_bound(source, statement, bound, &control)
                .map_err(crate::query::procedure_command_error)?;
            return Ok(PreparedTrinoTableExecute::EqualityDelete(
                OwnedDeleteStatement::TrinoEquality {
                    statement,
                    resolved: ResolvedEqualityDeleteTarget { target, planning },
                },
            ));
        }
        let procedure = project_bound(
            source,
            statement.span,
            operation,
            statement_started_at,
            &control,
            |property| session_minimum(execution, &planning, property),
            |keys, if_exists| {
                planning
                    .binding()
                    .mutation()
                    .ok_or_else(|| {
                        ConnectorError::new(
                            ConnectorErrorKind::Unsupported,
                            "table procedure requires this catalog generation's mutation capability",
                        )
                    })?
                    .prepare_extra_property_unsets(keys, if_exists)
            },
        )
        .map_err(crate::query::procedure_command_error)?;

        let procedure = match procedure {
            Procedure::Maintenance(procedure) => procedure,
            Procedure::AddFiles(arguments) => {
                return Ok(PreparedTrinoTableExecute::AddFiles(
                    crate::query_execution::dml::add_files::ResolvedAddFiles {
                        target,
                        planning,
                        arguments,
                    },
                ));
            }

            Procedure::CatalogMutation(mutation) => {
                return Ok(PreparedTrinoTableExecute::Mutation(
                    PreparedTableProcedureMutation::Table(PreparedIcebergTableMutation {
                        target,
                        catalog_name: selected_catalog_name,
                        planning,
                        mutation,
                        protection: self.protection.clone(),
                    }),
                ));
            }

            Procedure::Tag(action) => {
                let prepared = ref_flow::prepare_resolved_tag(
                    self.protection.as_ref(),
                    &target,
                    planning,
                    action,
                    connector,
                )?;
                return Ok(PreparedTrinoTableExecute::Mutation(
                    PreparedTableProcedureMutation::Reference(prepared),
                ));
            }
        };

        let target = MaintenanceTarget {
            catalog: target.catalog,
            namespace: target.namespace,
            table: target.table,
        };
        let prepared = self.maintenance.prepare_bound_maintenance(
            context,
            execution,
            connector,
            target,
            planning,
            procedure,
            family,
            None,
            #[cfg(novarocks_dev_controls)]
            observation,
        )?;
        Ok(PreparedTrinoTableExecute::Action(match prepared {
            PreparedTableExecute::Action(action) => action,
            PreparedTableExecute::Metadata(call) => {
                prepare_metadata_action(request, command, family, None, || Ok(call))?
            }
        }))
    }
}
#[derive(Debug, PartialEq)]
enum Procedure {
    Maintenance(BoundMaintenanceProcedure),
    AddFiles(crate::query_execution::dml::add_files::AddFilesArguments),
    CatalogMutation(IcebergTableMutation),
    Tag(TrinoTagAction),
}

fn project_bound(
    source: &str,
    span: Span,
    operation: TableOperation<'_>,
    statement_started_at: SystemTime,
    control: &dyn PureCompileControl,
    minimum: impl FnOnce(&str) -> Result<Option<ConnectorMaintenanceDuration>, QueryServiceError>,
    prepare_unsets: impl FnOnce(&[String], bool) -> Result<Vec<ConnectorPropertyChange>, ConnectorError>,
) -> Result<Procedure, QueryServiceError> {
    match operation {
        TableOperation::Maintenance(bound) => {
            project_maintenance(source, span, bound, statement_started_at, control, minimum)
                .map(Procedure::Maintenance)
        }
        TableOperation::AddFiles(bound) => {
            novarocks_table_write::execution::add_files::project_arguments(bound)
                .map(Procedure::AddFiles)
        }
        TableOperation::Schema(bound) => project_schema_change(source, span, bound)
            .map(IcebergTableMutation::Schema)
            .map(Procedure::CatalogMutation),
        TableOperation::UnsetProperties(bound) => {
            project_property_unsets(source, span, bound, control, prepare_unsets)
                .map(IcebergTableMutation::UnsetProperties)
                .map(Procedure::CatalogMutation)
        }
        TableOperation::Tag(bound) => {
            ref_flow::project_trino_tag(source, span, bound).map(Procedure::Tag)
        }
        #[cfg(novarocks_dev_controls)]
        TableOperation::EqualityDelete(_) => Err(invariant()),
    }
}

#[cfg(test)]
mod tests;
