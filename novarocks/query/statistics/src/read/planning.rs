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
use novarocks_access_control::StatementAccess;
use novarocks_catalog::{
    completion_facts::{
        CatalogViews, CompletionFactOwners, CoordinatorCatalogFacts, StatementFactScope,
    },
    query_catalog::connector_table_materialization_from_metadata,
    query_materializer::connector_query_binding_from_materialization,
};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableMetadata,
};
use novarocks_query::read_catalog::LogicalCatalog;
use novarocks_query::{
    admitted_query_context::QueryExecutionContext, api::StatementBackendHealthFailure,
    preparation::CatalogFactPort, session_error::QueryServiceError,
};
use novarocks_query::{
    planning_cpu::{
        CoordinatorPlanningCpuSource, LogicalFinishInput, TableChangesPreparationInput,
        TableChangesPreparationTarget,
    },
    preparation::{bindings::QueryTableBindingKey, planning::sql_compile_control_from_execution},
};
use novarocks_sql::compiler::{
    CatalogRelationFact, SqlCompileError, SqlFunctionCatalog, SqlPlanningEnvironment,
    SqlSessionContext, SqlStatementInput,
};
use novarocks_sql_parser::{ast, build};
use std::sync::Arc;

use novarocks_sql::compiler::{SqlColumnEstimates, SqlEstimateInput, SqlOutputEstimates};
pub(super) struct Observation {
    pub metadata: ConnectorTableMetadata,
    pub input: Option<SqlEstimateInput>,
}

pub(super) fn display(input: SqlEstimateInput) -> DisplayStatistics {
    match input {
        SqlEstimateInput::Stored(s) => DisplayStatistics::Stored(s),
        SqlEstimateInput::Live { names, estimate } => DisplayStatistics::Live(SqlOutputEstimates {
            row_count: estimate.rows.map(|n| n as f64),
            columns: names
                .into_iter()
                .map(|name| {
                    let c = estimate
                        .columns
                        .get(name.as_ref())
                        .copied()
                        .unwrap_or_default();
                    SqlColumnEstimates {
                        name,
                        column_type: None,
                        data_size: None,
                        ndv: c.distinct.map(|n| n as f64),
                        null_fraction: c.null_fraction(),
                        bounds: None,
                    }
                })
                .collect(),
        }),
    }
}

pub(super) struct PlanningServices<V: CatalogViews> {
    pub completion: CompletionFactOwners<V>,
    pub dispatch: novarocks_query::cpu::DispatchExecutor,
    pub functions: Arc<dyn SqlFunctionCatalog>,
    pub interpreter:
        Arc<novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter>,
    pub policy: novarocks_functions::ConstantValidation,
}

pub(super) struct ReadPlanning {
    pub(super) services: Arc<dyn PolicyPlanner>,
    pub cpu: Arc<CoordinatorPlanningCpuSource>,
    execution: QueryExecutionContext,
}

pub(super) fn compile_error(error: SqlCompileError) -> QueryServiceError {
    use novarocks_query::planning_cpu::CoordinatorQueryCompilerError as Error;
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
        services: Arc<dyn PolicyPlanner>,
        execution: &QueryExecutionContext,
    ) -> Arc<Self> {
        Arc::new(Self {
            cpu: CoordinatorPlanningCpuSource::for_statement(
                services.dispatch(),
                execution.cancellation(),
            ),
            execution: execution.clone(),
            services,
        })
    }

    pub(super) async fn project(
        &self,
        target: &StatisticsTableTarget,
        access: &StatementAccess,
        result: Observation,
        pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<DisplayStatistics, QueryServiceError> {
        self.services
            .project(self, target, access, result, pin, context)
            .await
    }
}
#[async_trait::async_trait]
pub(super) trait PolicyPlanner: Send + Sync {
    async fn redirected_pin(
        &self,
        context: ConnectorRequestContext,
        initial: ConnectorControlPlanningPin,
        target: StatisticsTableTarget,
    ) -> Result<Option<ConnectorControlPlanningPin>, QueryServiceError>;
    fn dispatch(&self) -> novarocks_query::cpu::DispatchExecutor;
    async fn project(
        &self,
        read: &ReadPlanning,
        target: &StatisticsTableTarget,
        access: &StatementAccess,
        result: Observation,
        pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<DisplayStatistics, QueryServiceError>;
}
#[async_trait::async_trait]
impl<V: CatalogViews> PolicyPlanner for PlanningServices<V> {
    async fn redirected_pin(
        &self,
        context: ConnectorRequestContext,
        initial: ConnectorControlPlanningPin,
        target: StatisticsTableTarget,
    ) -> Result<Option<ConnectorControlPlanningPin>, QueryServiceError> {
        let app = self
            .completion
            .catalog_application
            .as_deref()
            .ok_or_else(|| service_error("statistics catalog application is unavailable"))?;
        let source = novarocks_catalog_types::naming::TableIdentity::new(
            &target.catalog,
            &target.namespace,
            &target.table,
        );
        novarocks_catalog::query_materializer::redirected_statistics_pin(
            app,
            self.completion.connector_control.as_ref(),
            &context,
            &initial,
            &source,
        )
        .await
        .map_err(compile_error)
    }

    fn dispatch(&self) -> novarocks_query::cpu::DispatchExecutor {
        self.dispatch.clone()
    }
    async fn project(
        &self,
        read: &ReadPlanning,
        target: &StatisticsTableTarget,
        access: &StatementAccess,
        result: Observation,
        pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<DisplayStatistics, QueryServiceError> {
        let fields = result.metadata.schema().fields().clone();
        let execution = &read.execution;
        let capacity = execution
            .result_capacity()
            .expect("original SHOW STATS capacity");
        let control = sql_compile_control_from_execution(execution);
        let bindings = Arc::new(
            novarocks_query::preparation::bindings::BindingScope::try_new()
                .map_err(service_error)?,
        );
        let key =
            QueryTableBindingKey::strict_base(&target.catalog, &target.namespace, &target.table);
        let binding = bindings
            .resolve_or_insert_with_id(key, |id| {
                connector_query_binding_from_materialization(
                    connector_table_materialization_from_metadata(result.metadata, pin)?,
                    &target.catalog,
                    &target.namespace,
                    &target.table,
                    id,
                )
            })
            .map_err(service_error)?;
        let mut logical = receive(
            read.cpu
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
        logical = receive(read.cpu.logical_continue(logical, Box::from([table])).await)?;

        let scope = StatementFactScope::<V>::governed_read_io(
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
            read.cpu.clone(),
        );
        let catalog = CoordinatorCatalogFacts::new(self.completion.clone(), scope);
        while !logical.needs().is_empty() {
            let facts = catalog
                .resolve_relations(logical.needs())
                .await
                .map_err(compile_error)?;
            logical = receive(
                read.cpu
                    .logical_continue(logical, facts.into_boxed_slice())
                    .await,
            )?;
        }
        let services = self;
        let sealed_functions = services.interpreter.sealed_functions();
        if logical.has_table_changes() {
            let (prepared, needs) = receive(
                read.cpu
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
            let session = novarocks_query::preparation::request::connector_session(&context)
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
            read.cpu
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
        if bound.policy_applied() {
            catalog
                .check_relation_access(&bound.take_relation_access())
                .await
                .map_err(compile_error)?;
        }
        let Some(input) = result.input else {
            return Ok(DisplayStatistics::from_read(None, &fields));
        };
        if !bound.policy_applied() {
            return Ok(display(input));
        }
        execution
            .cancellation()
            .within_planning_limit(
                async {
                    let estimates =
                        receive(read.cpu.logical_estimates(bound, binding, input).await)?;
                    Ok(DisplayStatistics::Projected(estimates))
                },
                compile_error,
            )
            .await
    }
}
