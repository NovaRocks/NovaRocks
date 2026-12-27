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

//! Typed DELETE input and preparation for the supervised write action.

pub(crate) mod absorption;
#[cfg(any(test, novarocks_dev_controls))]
pub(crate) mod equality;
mod standard;
pub(crate) use absorption::{DeletePath, select_delete_path};

use std::sync::Arc;

use crate::query_execution::kernels::DmlExecutionKernel;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_rpc_codec::lifecycle::QueryOptions;

/// The authored WHERE and target facts retained by the original DELETE action.
#[derive(Clone, Debug)]
pub(crate) struct PreparedPredicateDelete {
    pub(crate) policies: novarocks_sql::compiler::RelationPolicyFacts,
    pub(crate) target: super::mutation::RowMutationTarget,
    pub(crate) selection: Option<Arc<novarocks_sql_parser::ast::Expr>>,
}

/// The admitted statement retained by the supervised write action.
/// Source text is never reparsed to rediscover the statement or its target.
#[derive(Clone, Debug)]
pub(crate) enum OwnedDeleteStatement {
    Predicate(PreparedPredicateDelete),
    #[cfg(novarocks_dev_controls)]
    TrinoEquality {
        statement: equality::PreparedEqualityDelete,
        resolved: ResolvedEqualityDeleteTarget,
    },
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone)]
pub(crate) struct ResolvedEqualityDeleteTarget {
    pub(crate) target: crate::catalog_application::resolver::ResolvedTableTarget,
    pub(crate) planning: novarocks_connector_api::connector::ConnectorControlPlanningPin,
}

#[cfg(novarocks_dev_controls)]
impl std::fmt::Debug for ResolvedEqualityDeleteTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedEqualityDeleteTarget")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

/// Resolve only local catalog admission and parser-owned target facts. The
/// action calls this before creating its metadata-I/O phase.
pub(crate) fn resolve_target(
    state: &DmlExecutionKernel,
    statement: &OwnedDeleteStatement,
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
        OwnedDeleteStatement::Predicate(statement) => {
            standard::resolve_target(state, statement, current_catalog, current_database)
        }
        #[cfg(novarocks_dev_controls)]
        OwnedDeleteStatement::TrinoEquality { .. } => Err(
            "Trino equality delete requires its retained target and planning pin"
                .to_owned()
                .into(),
        ),
    }
}

/// Frozen preparation facts retained before SQL compilation starts. The
/// session and original request context remain the statement's publication
/// authority even when a later phase fails or is cancelled.
pub(crate) struct PreparedDeleteWrite {
    state: DmlExecutionKernel,
    target: crate::catalog_application::resolver::ResolvedTableTarget,
    delete_query: Arc<novarocks_sql_parser::ast::Query>,
    write_plan: DeleteWritePlan,
    table_bindings: Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    match_read: Option<crate::catalog_application::query_materializer::QueryLocalTableOverlay>,
    execution: QueryExecutionContext,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    write_session: Arc<crate::query_execution::write_session::ConnectorWriteSession>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The statement preparation retains its admitted write input inline."
)]
enum DeleteWritePlan {
    Direct(novarocks_sql::planning::dml::DmlWritePlanInput),
    Materialized(novarocks_connector_api::connector::ConnectorControlPlanningPin),
}

impl PreparedDeleteWrite {
    /// Called only after the action installed this exact Prepared in its stable
    /// source. This future borrows the already retained session and custody.
    pub(crate) async fn prepare_assembly_for_execution_async(
        &self,
        connector_source: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
        query_options: Option<QueryOptions>,
    ) -> Result<
        crate::query_execution::compiler::PreparedDmlWriteAssembly,
        crate::dml::error::DmlExecutionError,
    > {
        use super::mutation_flow::{
            RoutedMutationWrite, bind_change_stream_routes, compile_routed_mutation_write,
        };

        let sql_write_input = match &self.write_plan {
            DeleteWritePlan::Direct(input) => input.clone(),
            DeleteWritePlan::Materialized(pin) => {
                let (routes, statistics_targets) = bind_change_stream_routes(
                    &self.target,
                    &self.write_session,
                    pin,
                    &self.table_bindings,
                )?;
                return compile_routed_mutation_write(
                    RoutedMutationWrite {
                        state: &self.state,
                        target: &self.target,
                        execution: &self.execution,
                        context: &self.connector_context,
                        bindings: &self.table_bindings,
                        match_read: self
                            .match_read
                            .as_ref()
                            .ok_or("position DELETE lost its signed match read")?,
                        session: &self.write_session,
                        query: Arc::clone(&self.delete_query),
                        kind: standard::delete_change_stream_kind(),
                        assertion: None,
                        routes,
                        statistics_targets,
                    },
                    connector_source,
                    query_options,
                )
                .await;
            }
        };
        crate::query_execution::compiler::prepare_query_as_iceberg_write_with_write_session_async(
            &self.state,
            Some(&self.target.catalog),
            &self.target.namespace,
            Arc::clone(&self.delete_query),
            sql_write_input,
            None,
            Arc::clone(&self.table_bindings),
            query_options,
            novarocks_sql::compiler::RootDistributionRequirement::Any,
            &self.execution,
            &self.connector_context,
            Arc::clone(&self.write_session),
            self.match_read.as_slice(),
            connector_source,
            crate::query_execution::completion_facts::SystemTableSourcePolicy::Mutation,
        )
        .await
    }
}

pub(crate) async fn prepare_delete_write_async(
    state: &DmlExecutionKernel,
    statement: &OwnedDeleteStatement,
    target: &crate::catalog_application::resolver::ResolvedTableTarget,
    target_ref: &str,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    retained_target: Option<crate::connector::write_target::ConnectorWriteTargetBinding>,
    execution: QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    operation_id: novarocks_connector_types::ConnectorWriteOperationId,
    begin_receiving: Arc<crate::query_execution::write_session::WriteBeginReceiving>,
) -> Result<PreparedDeleteWrite, crate::dml::error::DmlExecutionError> {
    match statement {
        OwnedDeleteStatement::Predicate(statement) => {
            standard::prepare_delete_statement_async(
                state,
                statement,
                target,
                target_ref,
                retained_target
                    .ok_or_else(|| "DELETE writer lost its original target".to_owned())?,
                execution,
                connector_context,
                operation_id,
                begin_receiving,
            )
            .await
        }
        #[cfg(novarocks_dev_controls)]
        OwnedDeleteStatement::TrinoEquality { statement, .. } => {
            equality::prepare_equality_delete_statement_async(
                state,
                statement,
                target,
                target_ref,
                planning_pin,
                execution,
                connector_context,
                begin_receiving,
            )
            .await
        }
    }
}

/// Load through the already admitted generation, without acquiring a new lease
/// or using a synchronous joining metadata wrapper.
#[cfg(novarocks_dev_controls)]
async fn load_equality_delete_target_async(
    target: &crate::catalog_application::resolver::ResolvedTableTarget,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<crate::connector::write_target::ConnectorWriteTargetBinding, String> {
    let context =
        crate::connector::context_for_planning_pin(&planning_pin, connector_context.clone())?;
    let metadata = crate::connector::schema_creation::load_coordinator_table_async(
        planning_pin.binding().metadata().as_ref(),
        novarocks_connector_api::connector::ConnectorTableRequest {
            table: novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
                namespace: Arc::from(target.namespace.as_str()),
                table: Arc::from(target.table.as_str()),
            },
            resolution:
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            context,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(crate::connector::write_target::ConnectorWriteTargetBinding::new(metadata, planning_pin))
}

async fn begin_delete_write_session_async(
    state: &DmlExecutionKernel,
    planning_pin: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    write_lease: &novarocks_connector_api::connector::ConnectorWrite,
    request: novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest,
    begin_receiving: &crate::query_execution::write_session::WriteBeginReceiving,
) -> Result<Arc<crate::query_execution::write_session::ConnectorWriteSession>, String> {
    let catalog_properties = write_lease.catalog_properties().cloned().ok_or_else(|| {
        "connector write lease has no immutable catalog runtime identity".to_string()
    })?;
    crate::query_execution::write_session::ConnectorWriteSession::begin_async_in(
        crate::connector::write_target::derive_write_stack_lease(
            state.connector_control_host(),
            planning_pin,
        )?,
        catalog_properties,
        request,
        begin_receiving,
    )
    .await
    .map_err(|error| format!("begin connector write session: {error}"))
}

/// Complete original DELETE input retained by its governed statement source.
pub struct DeleteStatementInput {
    pub(crate) statement: OwnedDeleteStatement,
    pub(crate) sql: String,
    pub(crate) context: novarocks_query::admitted_query_context::RequestContext,
    pub(crate) query_options: QueryOptions,
    pub(crate) launcher:
        Arc<dyn crate::query_execution::logical_execution::LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

pub struct DeleteDescriptionInput {
    pub(crate) statement: OwnedDeleteStatement,
    pub(crate) request: novarocks_query::admitted_query_context::RequestContext,
    pub(crate) connector: novarocks_connector_api::connector::ConnectorRequestContext,
    pub(crate) parameters: Arc<novarocks_sql::compiler::SqlPreparedParameters>,
    pub(crate) target_span: novarocks_sql_parser::Span,
    pub(crate) source: Arc<str>,
}

pub struct PreparedDeleteDescription {
    pub(crate) query: novarocks_sql_parser::ast::Query,
    pub(crate) overlay: crate::catalog_application::query_materializer::QueryLocalTableOverlay,
}

/// Original Root and matching-read inputs for a read-only DELETE explanation.
pub struct DeleteExplainStatementInput {
    pub(crate) statement: OwnedDeleteStatement,
    pub(crate) sql: Arc<str>,
    pub(crate) context: novarocks_query::admitted_query_context::RequestContext,
    pub(crate) command: novarocks_query::api::CommandContext,
    pub(crate) query_options: QueryOptions,
    pub(crate) detail: novarocks_query::sql::session::ExplainDetail,
    pub(crate) timing: Option<novarocks_query::session_control::ClientQueryTiming>,
    pub(crate) environment: crate::query::QueryActionEnvironment,
    pub(crate) family: novarocks_result_types::ClientPresentationFamily,
    #[cfg(novarocks_dev_controls)]
    pub(crate) observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

/// One-to-one core capability used only by the coordinator DML application owner.
// Design: ADR-0020 (docs/adr/ADR-0020-frontend-delete-application-owner.md)
#[async_trait::async_trait]
pub trait DeleteEngine: Send + Sync {
    async fn describe_delete(
        &self,
        input: DeleteDescriptionInput,
    ) -> Result<PreparedDeleteDescription, crate::dml::error::DmlExecutionError>;

    fn prepare_statement_action(
        &self,
        input: DeleteStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        crate::catalog_application::resolver::TargetResolutionError,
    >;
    fn prepare_explain_action(
        &self,
        input: DeleteExplainStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    >;
}

#[async_trait::async_trait]
impl DeleteEngine for DmlExecutionKernel {
    async fn describe_delete(
        &self,
        input: DeleteDescriptionInput,
    ) -> Result<PreparedDeleteDescription, crate::dml::error::DmlExecutionError> {
        use crate::dml::error::DmlExecutionError;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_query::session_error::QueryServiceError;
        use novarocks_sql::analyze_error::AnalyzeError;

        let session = input.request.session();
        let (target, reference) = resolve_target(
            self,
            &input.statement,
            session.current_catalog(),
            session.current_database(),
        )?;
        let statement = match &input.statement {
            OwnedDeleteStatement::Predicate(statement) => statement,
            #[cfg(novarocks_dev_controls)]
            OwnedDeleteStatement::TrinoEquality { .. } => {
                return Err("Only predicate DELETE has a description".into());
            }
        };
        let pin = crate::connector::acquire_metadata_planning_pin(
            self.connector_control().as_ref(),
            &target.catalog,
        )?;
        let (query, overlay) = standard::describe_predicate_delete(
            self,
            input.request.execution(),
            statement,
            &target,
            &reference,
            pin,
            &input.connector,
            &input.parameters,
        )
        .await
        .map_err(|error| {
            if let DmlExecutionError::Application(service) = &error
                && let Some(cause) = service.failure_cause()
                && cause
                    .downcast_ref::<ConnectorError>()
                    .is_some_and(|cause| cause.kind() == ConnectorErrorKind::NotFound)
            {
                return QueryServiceError::from_user_error_with_cause(
                    AnalyzeError::unknown_table(
                        format!(
                            "Table '{}.{}.{}' does not exist",
                            target.catalog, target.namespace, target.table
                        ),
                        input.target_span,
                    )
                    .to_user_error(Some(&input.source)),
                    cause.clone(),
                )
                .into();
            }
            error
        })?;
        Ok(PreparedDeleteDescription { query, overlay })
    }

    fn prepare_statement_action(
        &self,
        input: DeleteStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        crate::catalog_application::resolver::TargetResolutionError,
    > {
        crate::query::delete_action::prepare(self.clone(), input)
    }
    fn prepare_explain_action(
        &self,
        input: DeleteExplainStatementInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    > {
        crate::query::prepare_delete_explain(self.clone(), input)
    }
}
