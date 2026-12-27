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
pub(crate) struct RowMutationTarget {
    name: ObjectName,
    reference: Option<IcebergRefSuffix>,
}

impl RowMutationTarget {
    pub(crate) fn from_trino(
        name: ParsedObjectName,
        branch: Option<novarocks_sql_parser::ast::Ident>,
    ) -> Self {
        Self {
            name: ObjectName {
                parts: name.parts.into_iter().map(|part| part.value).collect(),
            },
            reference: branch.map(|branch| IcebergRefSuffix::Branch(branch.value)),
        }
    }

    pub(crate) fn branch_is_explicit(&self) -> bool {
        self.reference.is_some()
    }

    pub(crate) fn table_and_reference(&self) -> Result<(&ObjectName, &str), String> {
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
pub(crate) enum OwnedMutationStatement {
    Update(Box<crate::query_execution::dml::mutation_flow::PreparedUpdateStatement>),
    Merge(Box<crate::query_execution::dml::mutation_flow::PreparedMergeStatement>),
}

pub(crate) fn resolve_target(
    state: &crate::query_execution::kernels::DmlExecutionKernel,
    statement: &OwnedMutationStatement,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<
    (
        crate::catalog_application::resolver::ResolvedTableTarget,
        String,
    ),
    crate::catalog_application::resolver::TargetResolutionError,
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
    pub(crate) statement: OwnedMutationStatement,
    pub(crate) sql: String,
    pub(crate) context: novarocks_query::admitted_query_context::RequestContext,
    pub(crate) query_options: QueryOptions,
    pub(crate) launcher:
        Arc<dyn crate::query_execution::logical_execution::LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) observation:
        Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

/// Original mutation syntax and authority consumed for a SchemaOnly description.
pub struct MutationDescriptionInput {
    pub(crate) statement: OwnedMutationStatement,
    pub(crate) request: novarocks_query::admitted_query_context::RequestContext,
    pub(crate) connector: novarocks_connector_api::connector::ConnectorRequestContext,
    pub(crate) control: novarocks_sql::compiler::SqlCompileControl,
    pub(crate) target_span: novarocks_sql_parser::Span,
    pub(crate) source: Arc<str>,
}

pub struct PreparedMutationDescription {
    pub(crate) query: novarocks_sql_parser::ast::Query,
    pub(crate) assignments: Option<Arc<novarocks_sql::compiler::SqlWriteAssignments>>,
    pub(crate) overlay: crate::catalog_application::query_materializer::QueryLocalTableOverlay,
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
        crate::catalog_application::resolver::TargetResolutionError,
    >;
}

#[async_trait::async_trait]
impl MutationEngine for crate::query_execution::kernels::DmlExecutionKernel {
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
        crate::catalog_application::resolver::TargetResolutionError,
    > {
        crate::query::mutation_action::prepare(self.clone(), input)
    }
}
