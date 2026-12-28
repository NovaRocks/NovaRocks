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

//! Execute ordinary view commands on the original statement.

use super::{ViewEngine, ViewService};
use crate::protocol_delivery::QuerySessionOutput as StatementResult;
use crate::view::{ViewCommand, ViewRequestContext, ViewStatementResult};
use novarocks_connector_api::connector::ConnectorRequestContext;
use std::sync::Arc;

pub enum ViewExecution {
    Complete(Box<StatementResult>),
    /// The definition still needs its catalog facts and analysis.
    Create(Box<crate::view::PendingViewCreation>),
    Transfer(Box<crate::view::PreparedViewTransfer>),
}

#[derive(Clone)]
pub struct ViewCommandExecutor {
    service: Arc<dyn ViewService>,
    engine: Arc<dyn ViewEngine>,
}

impl ViewCommandExecutor {
    pub fn new(service: Arc<dyn ViewService>, engine: Arc<dyn ViewEngine>) -> Self {
        Self { service, engine }
    }

    pub fn execute_command(
        &self,
        command: ViewCommand<'_>,
        current_catalog: Option<&str>,
        current_database: &str,
        connector_context: &ConnectorRequestContext,
        request: &crate::admitted_query_context::RequestContext,
    ) -> Result<ViewExecution, crate::api::CommandError> {
        let producer = matches!(&command, ViewCommand::ShowCreate { .. })
            .then(|| crate::command_result::local_command_producer(request))
            .transpose()
            .map_err(crate::command_result::procedure_command_error)?;
        self.service
            .execute_command(
                self.engine.as_ref(),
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
                    .map_err(crate::command_result::procedure_command_error),
            })
    }

    pub fn publish_transfer(
        &self,
        prepared: crate::view::PreparedViewTransfer,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<StatementResult, crate::api::CommandError> {
        self.service
            .publish_transfer(self.engine.as_ref(), prepared, source, context)?;
        Ok(StatementResult::Ok)
    }

    /// Analyze a definition whose catalog facts the coordinator has resolved.
    pub fn analyze_create(
        &self,
        pending: crate::view::PendingViewCreation,
        preparation: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<crate::view::PreparedViewCreation, crate::api::CommandError> {
        self.service.analyze_create(
            self.engine.as_ref(),
            pending,
            preparation,
            statement_session,
        )
    }

    pub fn publish_create(
        &self,
        prepared: crate::view::PreparedViewCreation,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<StatementResult, crate::api::CommandError> {
        self.service
            .publish_create(self.engine.as_ref(), prepared, source, context)?;
        Ok(StatementResult::Ok)
    }

    /// Removes view metadata when typed catalog admission drops a database.
    pub fn drop_database(&self, catalog: &str, database: &str) -> Result<(), String> {
        self.service.drop_database(catalog, database)
    }
}
