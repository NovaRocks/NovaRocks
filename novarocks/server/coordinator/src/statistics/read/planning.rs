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
// software distributed under the Apache License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The summary and the policy plan share one admitted table binding. Only
//! additional relations in policy expressions require catalog resolution.
use super::{DisplayStatistics, application::StatisticsTableTarget, service_error, work_error};
use crate::catalog_application::{
    query_bindings::{QueryTableBindingKey, QueryTableBindingStore},
    query_catalog::connector_table_materialization_from_metadata,
    query_materializer::connector_query_binding_from_materialization,
};
use crate::query_execution::{
    completion_facts::{
        CompletionFactOwners, CoordinatorCatalogFacts, CoordinatorPlanningCpuSource,
        LogicalFinishInput, StatementFactScope, TableChangesPreparationInput,
        TableChangesPreparationTarget,
    },
    planning::sql_compile_control_from_execution,
};
use novarocks_access_control::StatementAccess;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, StatisticsSummaryReadResult,
};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext, api::StatementBackendHealthFailure,
    preparation::CatalogFactPort, session_error::QueryServiceError,
};
use novarocks_sql::compiler::{
    CatalogRelationFact, SqlCompileError, SqlFunctionCatalog, SqlPlanningEnvironment,
    SqlSessionContext, SqlStatementInput,
};
use novarocks_sql_parser::{ast, build};
use std::sync::Arc;

pub(super) struct PlanningServices {
    pub completion: CompletionFactOwners,
    pub dispatch: novarocks_query::cpu::DispatchExecutor,
    pub functions: Arc<dyn SqlFunctionCatalog>,
    pub interpreter: Arc<crate::RequiredConstantInterpreter>,
    pub policy: novarocks_functions::ConstantValidation,
}

pub(super) struct ReadPlanning {
    services: Arc<PlanningServices>,
    pub cpu: Arc<CoordinatorPlanningCpuSource>,
    execution: QueryExecutionContext,
}

pub(super) fn compile_error(error: SqlCompileError) -> QueryServiceError {
    use crate::query::compiler::CoordinatorQueryCompilerError as Error;
    match Error::from_compile(error) {
        Error::Control(control) => QueryServiceError::from_compile_control(control),
        Error::Source(cause) => QueryServiceError::from_failure_cause(cause),
        Error::Analyze(error) => QueryServiceError::from_user_error(error.to_user_error(None)),
        Error::Application(error) => error,
        Error::Engine(detail) => service_error(detail),
    }
}

// The CPU source retains unhealthy exits for the action and its residual.
fn receive<T>(
    result: Result<Result<T, SqlCompileError>, StatementBackendHealthFailure>,
) -> Result<T, QueryServiceError> {
    result
        .map_err(|failure| service_error(failure.detail()))?
        .map_err(compile_error)
}

pub(super) fn read_input(target: &StatisticsTableTarget) -> SqlStatementInput {
    let name = build::object_name(vec![
        build::ident_from_catalog(&target.catalog),
        build::ident_from_catalog(&target.namespace),
        build::ident_from_catalog(&target.table),
    ])
    .expect("qualified statistics target");
    let select = build::select(
        vec![build::wildcard()],
        Some(build::table(name, None, None)),
        None,
        None,
    )
    .expect("one wildcard projection");
    SqlStatementInput::query_with_admitted_session(Box::new(build::query(ast::SetExpr::Select(
        ast::AstBox::new(select),
    ))))
}

impl ReadPlanning {
    pub(super) fn new(
        services: Arc<PlanningServices>,
        execution: &QueryExecutionContext,
    ) -> Arc<Self> {
        Arc::new(Self {
            cpu: CoordinatorPlanningCpuSource::new(services.dispatch.clone()),
            execution: execution.clone(),
            services,
        })
    }

    pub(super) async fn project(
        &self,
        target: &StatisticsTableTarget,
        access: &StatementAccess,
        result: StatisticsSummaryReadResult,
        pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<DisplayStatistics, QueryServiceError> {
        let execution = &self.execution;
        let capacity = execution
            .result_capacity()
            .expect("original SHOW STATS capacity");
        let control = sql_compile_control_from_execution(execution);
        let bindings = Arc::new(QueryTableBindingStore::try_new().map_err(service_error)?);
        let key =
            QueryTableBindingKey::strict_base(&target.catalog, &target.namespace, &target.table);
        let binding = bindings
            .resolve_or_insert_with_id(key, |id| {
                connector_query_binding_from_materialization(
                    connector_table_materialization_from_metadata(result.binding.metadata, pin)?,
                    &target.catalog,
                    &target.namespace,
                    &target.table,
                    id,
                )
            })
            .map_err(service_error)?;
        let mut logical = receive(
            self.cpu
                .logical_catalog_for_input(
                    read_input(target),
                    SqlSessionContext {
                        sql_semantics: execution.sql_semantics().clone(),
                        current_catalog: Some(target.catalog.clone()),
                        current_database: target.namespace.clone(),
                        optimizer_settings: execution.optimizer_settings().clone(),
                    },
                    control.clone(),
                )
                .await,
        )?;
        let [need] = logical.needs() else {
            return Err(service_error("SHOW STATS must bind its one table"));
        };
        let mut table = CatalogRelationFact::resolved(
            need,
            bindings
                .binding(binding)
                .map_err(service_error)?
                .resolved
                .clone(),
        )
        .map_err(service_error)?;
        table.request_read_policies(access.subject.clone());
        logical = receive(self.cpu.logical_continue(logical, Box::from([table])).await)?;

        let scope = StatementFactScope::governed_read_io(
            execution.view_owners(),
            bindings,
            context.clone(),
            Some(&target.catalog),
            capacity.scope(),
            capacity.clone(),
        )
        .map_err(work_error)?
        .with_statement_time(execution.sql_semantics().statement_time())
        .with_snapshot_planning(
            control.clone(),
            execution.cancellation().clone(),
            self.cpu.clone(),
        );
        let catalog = CoordinatorCatalogFacts::new(self.services.completion.clone(), scope);
        while !logical.needs().is_empty() {
            let facts = catalog
                .resolve_relations(logical.needs())
                .await
                .map_err(compile_error)?;
            logical = receive(
                self.cpu
                    .logical_continue(logical, facts.into_boxed_slice())
                    .await,
            )?;
        }
        let services = &self.services;
        let sealed_functions = services.interpreter.sealed_functions();
        if logical.has_table_changes() {
            let (prepared, needs) = receive(
                self.cpu
                    .prepare_table_changes(TableChangesPreparationInput {
                        target: TableChangesPreparationTarget::Explain(logical),
                        functions: services.functions.clone(),
                        sealed_functions: sealed_functions.clone(),
                        policy: services.policy,
                    })
                    .await,
            )?;
            let TableChangesPreparationTarget::Explain(prepared) = prepared else {
                unreachable!("table_changes retains the original logical plan");
            };
            logical = prepared;
            let session = crate::query_execution::compiler::connector_session(&context)
                .map_err(service_error)?;
            let facts = catalog
                .resolve_table_changes(session, &needs)
                .await
                .map_err(compile_error)?;
            logical
                .continue_table_changes(&needs, facts.into_boxed_slice())
                .map_err(compile_error)?;
        }
        let mut bound = receive(
            self.cpu
                .logical_finish(LogicalFinishInput {
                    logical,
                    table_argument_capacity: capacity.clone(),
                    required_constants: services.interpreter.clone(),
                    functions: services.functions.clone(),
                    sealed_functions,
                    policy: services.policy,
                    environment: SqlPlanningEnvironment::Distributed,
                })
                .await,
        )?;
        if !bound.policy_applied() {
            return Ok(DisplayStatistics::Stored(result.summary));
        }
        catalog
            .check_relation_access(&bound.take_relation_access())
            .await
            .map_err(compile_error)?;
        execution
            .cancellation()
            .within_planning_limit(
                async {
                    let estimates = receive(
                        self.cpu
                            .logical_estimates(bound, binding, result.summary)
                            .await,
                    )?;
                    control.observe_planning_finished();
                    Ok(DisplayStatistics::Projected(estimates))
                },
                compile_error,
            )
            .await
    }
}
