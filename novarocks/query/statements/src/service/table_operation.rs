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

//! Bind a table procedure once, then send its checked arguments and pin to its owner.
use super::command_worker::CommandWork;
use crate::{
    admitted_query_context::RequestContext,
    api::{CommandContext, CommandError, CommandErrorKind},
    command_result::procedure_command_error,
    preparation::planning::sql_compile_control_from_execution,
    session_error::QueryServiceError,
    sql::{
        property_evaluation::DdlPropertyConstantPort,
        table_operation::{TableOperation, route},
        table_procedure::BoundTableProcedure,
        trino_table_command::bind_trino_table_execute,
    },
};
use novarocks_connector_api::connector::ConnectorControlPlanningPin;
use novarocks_connector_types::{CatalogName, ConnectorName};
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_query_results::ResultWindowAlias;
use novarocks_result_types::ClientPresentationFamily;
use novarocks_sql_parser::ast::TrinoTableExecute;
use std::{sync::Arc, time::SystemTime};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTableTarget {
    pub connector_name: ConnectorName,
    pub catalog: String,
    pub namespace: String,
    pub table: String,
}

pub struct ProcedureTarget {
    pub target: ResolvedTableTarget,
    pub selected_catalog_name: CatalogName,
    pub planning: ConnectorControlPlanningPin,
}
pub struct BoundCall<'a> {
    pub source: &'a str,
    pub statement: &'a Arc<TrinoTableExecute>,
    pub request: &'a RequestContext,
    pub command: &'a CommandContext,
    pub statement_started_at: SystemTime,
    pub family: ClientPresentationFamily,
    pub control: &'a novarocks_sql::compiler::SqlCompileControl,
    pub selection: ProcedureTarget,
    pub bound: BoundTableProcedure<'a>,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
pub struct ProcedureStart<'a> {
    pub request: RequestContext,
    pub options: QueryOptions,
    pub window: &'a Option<ResultWindowAlias>,
    #[cfg(novarocks_dev_controls)]
    pub launcher: Arc<dyn crate::logical_execution::LogicalExecutionLauncher>,
}

/// The statement checks cancellation and restores the original execution owner
/// between CPU preparation and starting the action or supervised command.
pub type PreparedProcedure =
    Box<dyn FnOnce(ProcedureStart<'_>) -> Result<CommandWork, QueryServiceError> + Send>;
pub type ProcedureResult = Result<PreparedProcedure, CommandError>;
#[async_trait::async_trait]
pub trait ProcedureCatalog: Send + Sync {
    async fn check_procedure_policies(
        &self,
        access: &novarocks_access_control::StatementAccess,
        name: &novarocks_sql::semantic::ObjectName,
        current_catalog: Option<&str>,
        database: &str,
        connector: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), crate::session_error::QueryServiceError>;
    fn resolve(
        &self,
        name: &novarocks_sql::semantic::ObjectName,
        request: &RequestContext,
    ) -> Result<ProcedureTarget, CommandError>;
    fn schema(&self, call: BoundCall<'_>) -> ProcedureResult;
    fn unset_properties(&self, call: BoundCall<'_>) -> ProcedureResult;
    fn tag(&self, call: BoundCall<'_>) -> ProcedureResult;
}
pub trait MaintenanceProcedures: Send + Sync {
    fn rollback(
        &self,
        target: ProcedureTarget,
        snapshot_id: i64,
        request: &RequestContext,
        command: &CommandContext,
    ) -> Result<Box<dyn crate::session_control::GovernedStatementAction>, CommandError>;
    fn prepare(&self, call: BoundCall<'_>) -> ProcedureResult;
}
pub trait WriteProcedures: Send + Sync {
    fn add_files(&self, call: BoundCall<'_>) -> ProcedureResult;
    #[cfg(novarocks_dev_controls)]
    fn equality_delete(&self, call: BoundCall<'_>) -> ProcedureResult;
}
#[derive(Clone)]
pub struct TableProcedures {
    pub catalog: Arc<dyn ProcedureCatalog>,
    pub maintenance: Arc<dyn MaintenanceProcedures>,
    pub writes: Arc<dyn WriteProcedures>,
}
/// The caller schedules this on the original planning CPU and starts the
/// returned Action (or original ADD FILES worker) on the same statement Root.
pub fn prepare_trino_table_execute(
    executor: &TableProcedures,
    source: &str,
    statement: &Arc<novarocks_sql_parser::ast::TrinoTableExecute>,
    context: &RequestContext,
    command_context: &CommandContext,
    statement_started_at: std::time::SystemTime,
    constants: &mut dyn DdlPropertyConstantPort,
    #[cfg(novarocks_dev_controls)] observation: Option<
        crate::preparation_diagnostics::StatementObservationHandle,
    >,
) -> ProcedureResult {
    let family = context.session().presentation().copied().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Rejected,
            "maintenance client result requires an explicit presentation",
        )
    })?;

    let selection = executor.catalog.resolve(
        &crate::sql::lower_object_name(&statement.table.name),
        context,
    )?;
    let control = sql_compile_control_from_execution(context.execution());
    let bound = bind_trino_table_execute(
        source,
        statement,
        &selection.target.connector_name,
        constants,
        &selection.target.catalog,
        &control,
    )
    .map_err(procedure_command_error)?;
    let call = |bound| BoundCall {
        source,
        statement,
        request: context,
        command: command_context,
        statement_started_at,
        family,
        control: &control,
        selection,
        bound,
        #[cfg(novarocks_dev_controls)]
        observation,
    };
    match route(bound) {
        TableOperation::Maintenance(bound) => executor.maintenance.prepare(call(bound)),
        TableOperation::AddFiles(bound) => executor.writes.add_files(call(bound)),
        TableOperation::Schema(bound) => executor.catalog.schema(call(bound)),
        TableOperation::UnsetProperties(bound) => executor.catalog.unset_properties(call(bound)),
        TableOperation::Tag(bound) => executor.catalog.tag(call(bound)),
        #[cfg(novarocks_dev_controls)]
        TableOperation::EqualityDelete(bound) => executor.writes.equality_delete(call(bound)),
    }
}
