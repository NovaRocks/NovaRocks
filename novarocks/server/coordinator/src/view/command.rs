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

//! Coordinator-owned command executor for external-view statements.

use crate::query_execution::kernels::ViewExecutionKernel;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult;
use novarocks_query::view::{ViewCommand, ViewRequestContext, ViewStatementResult};

pub(crate) enum ViewExecution {
    Complete(Box<StatementResult>),
    /// The definition still needs its catalog facts and analysis.
    Create(Box<novarocks_query::view::PendingViewCreation>),
    Transfer(Box<novarocks_query::view::PreparedViewTransfer>),
}

#[derive(Clone)]
pub(crate) struct ViewCommandExecutor {
    kernel: ViewExecutionKernel,
}

impl ViewCommandExecutor {
    pub(crate) fn new(kernel: ViewExecutionKernel) -> Self {
        Self { kernel }
    }

    pub(crate) fn execute_command(
        &self,
        command: ViewCommand<'_>,
        current_catalog: Option<&str>,
        current_database: &str,
        connector_context: &ConnectorRequestContext,
        request: &novarocks_query::admitted_query_context::RequestContext,
    ) -> Result<ViewExecution, novarocks_query::api::CommandError> {
        let producer = matches!(&command, ViewCommand::ShowCreate { .. })
            .then(|| crate::query::local_command_producer(request))
            .transpose()
            .map_err(crate::query::procedure_command_error)?;
        self.kernel
            .view_service()
            .execute_command(
                &crate::view::engine::CoordinatorViewEngine::new(self.kernel.clone()),
                command,
                ViewRequestContext {
                    current_catalog,
                    current_database,
                    connector_context: Some(connector_context),
                },
            )
            .and_then(|result| match result {
                ViewStatementResult::PendingCreate(pending) => Ok(ViewExecution::Create(pending)),
                ViewStatementResult::PreparedTransfer(prepared) => {
                    Ok(ViewExecution::Transfer(prepared))
                }
                ViewStatementResult::Ok => {
                    Ok(ViewExecution::Complete(Box::new(StatementResult::Ok)))
                }
                ViewStatementResult::Definition { name, ddl } => producer
                    .expect("SHOW CREATE VIEW owns the original Local producer")
                    .text_row(&[("View", &name), ("Create View", &ddl)])
                    .map(|result| {
                        ViewExecution::Complete(Box::new(StatementResult::Local(result, None)))
                    })
                    .map_err(crate::query::procedure_command_error),
            })
    }

    pub(crate) fn publish_transfer(
        &self,
        prepared: novarocks_query::view::PreparedViewTransfer,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<StatementResult, novarocks_query::api::CommandError> {
        self.kernel.view_service().publish_transfer(
            &crate::view::engine::CoordinatorViewEngine::new(self.kernel.clone()),
            prepared,
            source,
            context,
        )?;
        Ok(StatementResult::Ok)
    }

    /// Analyze a definition whose catalog facts the coordinator has resolved.
    pub(crate) fn analyze_create(
        &self,
        pending: novarocks_query::view::PendingViewCreation,
        preparation: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<novarocks_query::view::PreparedViewCreation, novarocks_query::api::CommandError>
    {
        self.kernel.view_service().analyze_create(
            &crate::view::engine::CoordinatorViewEngine::new(self.kernel.clone()),
            pending,
            preparation,
            statement_session,
        )
    }

    pub(crate) fn publish_create(
        &self,
        prepared: novarocks_query::view::PreparedViewCreation,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<StatementResult, novarocks_query::api::CommandError> {
        self.kernel.view_service().publish_create(
            &crate::view::engine::CoordinatorViewEngine::new(self.kernel.clone()),
            prepared,
            source,
            context,
        )?;
        Ok(StatementResult::Ok)
    }

    /// Removes view metadata when typed catalog admission drops a database.
    pub(crate) fn drop_database(&self, catalog: &str, database: &str) -> Result<(), String> {
        self.kernel.view_service().drop_database(catalog, database)
    }
}
