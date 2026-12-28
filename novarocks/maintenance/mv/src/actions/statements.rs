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

use super::{mv_maintenance_action, mv_property_action};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::service::materialized_view::{
    MaterializedViewStatements, MvCommand, TrinoMvProperties,
};
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{
        CatalogTableReadBinding, CommandContext, CommandError, LocalResultProducer,
        OwnedLocalResult,
    },
    preparation::property_cpu_context::PropertyCpuContext,
    protocol_delivery::QuerySessionOutput,
    service::{CommandContextInput, catalog_properties::PropertyStatement},
    session_control::GovernedStatementAction,
    session_error::QueryServiceError,
    sql::PreparedMaintenanceCall,
};
use novarocks_sql_parser::ast;

pub struct MvStatements {
    pub executor: crate::command::MvCommandExecutor,
    pub maintenance: novarocks_table_maintenance::execution::command::MaintenanceCommandExecutor,
}
#[async_trait::async_trait]
impl MaterializedViewStatements for MvStatements {
    fn properties(
        &self,
        pending: TrinoMvProperties,
        input: PropertyStatement<'_>,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
        mv_property_action::prepare(self.executor.clone(), pending, input)
    }
    fn prepare(
        &self,
        command: MvCommand,
        request: &RequestContext,
        context: &CommandContext,
    ) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
        match command {
            MvCommand::Rename(node) => self
                .executor
                .prepare_trino_mv_rename(node, request, context),
            MvCommand::Comment(node) => self
                .executor
                .prepare_trino_mv_comment(node, request, context),
            MvCommand::Authorization(node) => self
                .executor
                .prepare_trino_mv_authorization(node, request, context),
            MvCommand::Drop(node) => self.executor.prepare_trino_drop(node, request, context),
            MvCommand::Refresh(node, explain, started) => self
                .executor
                .prepare_trino_refresh(node, explain, started, request, context),
        }
    }
    fn maintenance(
        &self,
        access: novarocks_access_control::StatementAccess,
        source: &str,
        node: &ast::TrinoMaterializedViewExecute,
        input: CommandContextInput,
        cpu: PropertyCpuContext,
    ) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
        mv_maintenance_action::prepare(
            self.maintenance.clone(),
            access,
            &self.executor,
            source,
            node,
            input.request,
            input.command,
            input.statement_started_at,
            &mut cpu.constant_port(),
            #[cfg(novarocks_dev_controls)]
            input.observation,
        )
    }
    async fn show_create(
        &self,
        binding: CatalogTableReadBinding,
        context: ConnectorRequestContext,
        source: &str,
        span: novarocks_sql_parser::Span,
        producer: LocalResultProducer,
    ) -> Result<OwnedLocalResult, QueryServiceError> {
        crate::domain::show_create::execute(binding, context, source, span, producer).await
    }
    #[cfg(novarocks_dev_controls)]
    fn prepare_document_expiry_call(
        &self,
        statement: &PreparedMaintenanceCall,
        request: &RequestContext,
        command: &CommandContext,
    ) -> Result<Option<Box<dyn GovernedStatementAction>>, CommandError> {
        self.executor
            .prepare_document_expiry_call(statement, request, command)
    }
    fn execute_call(
        &self,
        statement: &PreparedMaintenanceCall,
        request: &RequestContext,
        command: &CommandContext,
    ) -> Result<Option<QuerySessionOutput>, CommandError> {
        self.executor
            .try_execute_typed_call(statement, request, command.connector_context())
    }
}
