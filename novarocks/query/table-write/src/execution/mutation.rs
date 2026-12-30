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

//! Typed UPDATE/MERGE lowering and the supervised statement action capability.

use std::sync::Arc;

use novarocks_execution_types::query_options::QueryOptions;
use novarocks_sql::planning::dml::IcebergRefSuffix;
use novarocks_sql::semantic::ObjectName;
use novarocks_sql_parser::ast::ObjectName as ParsedObjectName;

/// The write target before Catalog lookup, independent of parser syntax.
#[derive(Clone, Debug)]
pub struct RowMutationTarget {
    pub(super) span: novarocks_sql_parser::Span,
    name: ObjectName,
    reference: Option<IcebergRefSuffix>,
}

impl RowMutationTarget {
    pub fn from_trino(
        name: ParsedObjectName,
        branch: Option<novarocks_sql_parser::ast::Ident>,
    ) -> Self {
        Self {
            span: name.span,
            name: ObjectName {
                parts: name.parts.into_iter().map(|part| part.value).collect(),
            },
            reference: branch.map(|branch| IcebergRefSuffix::Branch(branch.value)),
        }
    }

    pub fn branch_is_explicit(&self) -> bool {
        self.reference.is_some()
    }

    pub fn table_and_reference(&self) -> Result<(&ObjectName, &str), String> {
        let reference = match &self.reference {
            None => "main",
            Some(IcebergRefSuffix::Branch(branch)) => branch,
            Some(IcebergRefSuffix::Tag(tag)) => {
                return Err(format!(
                    "iceberg ref: tag '{tag}' is read-only; use a branch as DML target"
                ));
            }
        };
        Ok((&self.name, reference))
    }
}

/// Original admitted UPDATE or MERGE AST input.
#[derive(Clone, Debug)]
pub enum OwnedMutationStatement {
    Update(Box<crate::execution::mutation_flow::PreparedUpdateStatement>),
    Merge(Box<crate::execution::mutation_flow::PreparedMergeStatement>),
}

pub fn resolve_target(
    state: &crate::kernel::DmlExecutionKernel,
    statement: &OwnedMutationStatement,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<
    (novarocks_catalog::resolver::ResolvedTableTarget, String),
    novarocks_catalog::resolver::TargetResolutionError,
> {
    match statement {
        OwnedMutationStatement::Update(statement) => super::mutation_flow::resolve_update_target(
            state,
            statement,
            current_catalog,
            current_database,
        ),
        OwnedMutationStatement::Merge(statement) => super::mutation_flow::resolve_merge_target(
            state,
            statement,
            current_catalog,
            current_database,
        ),
    }
}

/// Complete admitted UPDATE/MERGE input held by the original statement Source.
pub struct MutationStatementInput {
    pub statement: OwnedMutationStatement,
    pub sql: String,
    pub context: novarocks_query::admitted_query_context::RequestContext,
    pub query_options: QueryOptions,
    pub launcher: Arc<dyn novarocks_query::logical_execution::LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

/// Original mutation syntax and authority consumed for a SchemaOnly description.
pub struct MutationDescriptionInput {
    pub statement: OwnedMutationStatement,
    pub request: novarocks_query::admitted_query_context::RequestContext,
    pub connector: novarocks_connector_api::connector::ConnectorRequestContext,
    pub control: novarocks_sql::compiler::SqlCompileControl,
    pub source: Arc<str>,
}

pub struct PreparedMutationDescription {
    pub query: novarocks_sql_parser::ast::Query,
    pub assignments: Option<Arc<novarocks_sql::compiler::SqlWriteAssignments>>,
    pub overlay: novarocks_catalog::query_materializer::QueryLocalTableOverlay,
}

/// One-to-one capability consumed only by the coordinator DML application owner.
// Design: ADR-0033 (docs/adr/ADR-0033-frontend-update-merge-application-owner.md)
#[async_trait::async_trait]
pub trait MutationEngine: Send + Sync {
    async fn describe_update(
        &self,
        input: MutationDescriptionInput,
    ) -> Result<PreparedMutationDescription, crate::dml::error::DmlExecutionError>;

    async fn describe_merge(
        &self,
        input: MutationDescriptionInput,
    ) -> Result<PreparedMutationDescription, crate::dml::error::DmlExecutionError>;

    fn prepare_statement_action(
        &self,
        input: MutationStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_catalog::resolver::TargetResolutionError,
    >;
}

#[async_trait::async_trait]
impl MutationEngine for crate::kernel::DmlExecutionKernel {
    async fn describe_update(
        &self,
        input: MutationDescriptionInput,
    ) -> Result<PreparedMutationDescription, crate::dml::error::DmlExecutionError> {
        super::mutation_flow::describe_update(self, input).await
    }

    async fn describe_merge(
        &self,
        input: MutationDescriptionInput,
    ) -> Result<PreparedMutationDescription, crate::dml::error::DmlExecutionError> {
        super::mutation_flow::describe_merge(self, input).await
    }

    fn prepare_statement_action(
        &self,
        input: MutationStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_catalog::resolver::TargetResolutionError,
    > {
        crate::actions::mutation_action::prepare(self.clone(), input)
    }
}
