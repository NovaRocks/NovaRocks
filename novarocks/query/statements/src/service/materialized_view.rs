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

//! Materialized view actions and local results on the caller's original statement.
use novarocks_sql_parser::ast::{
    self, AstVec, ObjectName, StatementProperty, TrinoCreateMaterializedView,
};

use crate::{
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
use novarocks_connector_api::connector::ConnectorRequestContext;
pub enum TrinoMvProperties {
    Create {
        statement: Box<TrinoCreateMaterializedView>,
        policy: crate::sql::trino_admission::TrinoMvPolicy,
    },
    Alter {
        name: ObjectName,
        properties: AstVec<StatementProperty>,
    },
}

impl TrinoMvProperties {
    pub fn name(&self) -> &ObjectName {
        match self {
            Self::Create { statement, .. } => &statement.name,
            Self::Alter { name, .. } => name,
        }
    }
}

pub enum MvCommand {
    Rename(ast::TrinoRenameMaterializedView),
    Comment(ast::TrinoComment),
    Authorization(ast::TrinoSetAuthorization),
    Drop(ast::TrinoDropMaterializedView),
    Refresh(
        ast::TrinoRefreshMaterializedView,
        bool,
        std::time::SystemTime,
    ),
}

#[async_trait::async_trait]
pub trait MaterializedViewStatements: Send + Sync {
    fn properties(
        &self,
        pending: TrinoMvProperties,
        input: PropertyStatement<'_>,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError>;
    fn prepare(
        &self,
        command: MvCommand,
        request: &RequestContext,
        context: &CommandContext,
    ) -> Result<Box<dyn GovernedStatementAction>, CommandError>;
    fn maintenance(
        &self,
        access: novarocks_access_control::StatementAccess,
        source: &str,
        node: &ast::TrinoMaterializedViewExecute,
        input: CommandContextInput,
        cpu: PropertyCpuContext,
    ) -> Result<Box<dyn GovernedStatementAction>, CommandError>;
    async fn show_create(
        &self,
        binding: CatalogTableReadBinding,
        context: ConnectorRequestContext,
        source: &str,
        span: novarocks_sql_parser::Span,
        producer: LocalResultProducer,
    ) -> Result<OwnedLocalResult, QueryServiceError>;
    #[cfg(novarocks_dev_controls)]
    fn prepare_document_expiry_call(
        &self,
        statement: &PreparedMaintenanceCall,
        request: &RequestContext,
        command: &CommandContext,
    ) -> Result<Option<Box<dyn GovernedStatementAction>>, CommandError>;
    fn execute_call(
        &self,
        statement: &PreparedMaintenanceCall,
        request: &RequestContext,
        command: &CommandContext,
    ) -> Result<Option<QuerySessionOutput>, CommandError>;
}
