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

//! The real EXPLAIN path observes connector facts asynchronously and retains
//! the original pure SQL terminal and closed Profile computation creator.

use super::*;
use crate::query_execution::completion_facts::{
    CompletedReadCpuInput, CoordinatorPlanningCpuSource, LogicalFinishInput, ReadEncodingInput,
    ReadEncodingPurpose,
};

pub(crate) struct ExplainPreparationPorts<'a> {
    pub(crate) connector:
        &'a crate::query_execution::completion_facts::CoordinatorCompletionCustody,
    pub(crate) cpu: &'a Arc<CoordinatorPlanningCpuSource>,
    pub(crate) io: Arc<dyn novarocks_connector_api::connector::ConnectorIoAdmissionPort>,
    pub(crate) timing: Option<novarocks_query::session_control::ClientQueryTiming>,
    pub(crate) query_local_overlays:
        Vec<crate::catalog_application::query_materializer::QueryLocalTableOverlay>,
    pub(crate) original_context:
        Option<novarocks_connector_api::connector::ConnectorPlanningContext>,
}

pub(crate) enum PreparedAsyncExplain {
    Lines(Vec<String>),
    Profile(Box<PreparedAsyncProfile>),
}

pub(crate) use novarocks_query::planning_cpu::PreparedAsyncProfile;
impl CoordinatorQueryCompiler {
    pub(in crate::query) async fn prepare_explain_async(
        &self,
        explain: ExplainInput,
        detail: novarocks_query::sql::session::ExplainDetail,
        context: &RequestContext,
        query_options: Option<QueryOptions>,
        scope: &novarocks_query::cancellation::deadlines::StatementContext,
        mut ports: ExplainPreparationPorts<'_>,
    ) -> Result<
        Result<PreparedAsyncExplain, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let planning_cpu = ports.cpu;
        let execution = context.execution();
        let current_catalog = context.session().current_catalog();
        let current_database = context.session().current_database();
        let connector_planning_context = if let Some(original) = ports.original_context.take() {
            original
        } else {
            match self.connector_planning_context(
                execution,
                query_options.as_ref(),
                Arc::clone(&ports.io),
            ) {
                Ok(value) => value,
                Err(error) => return Ok(Err(error)),
            }
        };
        let connector_context = connector_planning_context.request();
        let analyze = explain.is_analyze();
        let (level, logical_only) = explain.display(detail);
        let query = *explain.query;
        if analyze {
            return self
                .complete_async_profile(
                    &query,
                    level,
                    context,
                    Some(query_options_for_explain_analyze(query_options)),
                    &connector_planning_context,
                    scope,
                    ports,
                )
                .await;
        }
        if logical_only {
            use novarocks_query::preparation::CatalogFactPort;
            let control =
                observe_plan_timing(sql_compile_control_from_execution(execution), ports.timing);
            let bindings = match QueryTableBindingStore::try_new() {
                Ok(bindings) => Arc::new(bindings),
                Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
            };
            if let Some(application) = self.query.catalog_application().cloned() {
                let bindings = Arc::clone(&bindings);
                planning_cpu.install_catalog_qualification_source(move |candidates| {
                    bindings.observe_catalog_qualifications(candidates, Some(application.as_ref()))
                });
            }
            let mut logical = match planning_cpu
                .logical_catalog_for_input(
                    execution.sql_statement_input(Box::new(query), true),
                    SqlSessionContext {
                        sql_semantics: execution.sql_semantics().clone(),
                        current_catalog: current_catalog.map(str::to_owned),
                        current_database: current_database.to_owned(),
                        optimizer_settings: execution.optimizer_settings().clone(),
                    },
                    control.clone(),
                )
                .await?
            {
                Ok(logical) => logical,
                Err(error) => return Ok(Err(CoordinatorQueryCompilerError::from_compile(error))),
            };
            let catalog: Result<_, CoordinatorQueryCompilerError> = async {
                let scope =
                    crate::query_execution::completion_facts::StatementFactScope::governed_read_io(
                        execution.view_owners(),
                        bindings,
                        connector_context.clone(),
                        current_catalog,
                        scope,
                        execution.result_capacity().cloned().ok_or_else(|| {
                            CoordinatorQueryCompilerError::Engine(
                                "logical EXPLAIN requires the admitted result capacity".to_owned(),
                            )
                        })?,
                    )
                    .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?;
                let catalog =
                    crate::query_execution::completion_facts::CoordinatorCatalogFacts::new(
                        self.completion_fact_owners(),
                        scope
                            .with_statement_time(execution.sql_semantics().statement_time())
                            .with_query_local_overlays(ports.query_local_overlays)
                            .with_snapshot_planning(
                                sql_compile_control_from_execution(execution),
                                execution.cancellation().clone(),
                                Arc::clone(planning_cpu),
                            ),
                    );
                Ok(catalog)
            }
            .await;
            let catalog = match catalog {
                Ok(catalog) => catalog,
                Err(error) => return Ok(Err(error)),
            };
            while !logical.needs().is_empty() {
                let facts = match catalog.resolve_relations(logical.needs()).await {
                    Ok(facts) => facts,
                    Err(error) => {
                        return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                    }
                };
                logical = match planning_cpu
                    .logical_continue(logical, facts.into_boxed_slice())
                    .await?
                {
                    Ok(logical) => logical,
                    Err(error) => {
                        return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                    }
                };
            }
            let functions: Arc<dyn novarocks_sql::compiler::SqlFunctionCatalog> =
                self.functions.clone();
            if logical.has_table_changes() {
                use crate::query_execution::completion_facts::{
                    TableChangesPreparationInput, TableChangesPreparationTarget as Target,
                };
                let (target, needs) = match planning_cpu
                    .prepare_table_changes(TableChangesPreparationInput {
                        target: Target::Explain(logical),
                        functions: Arc::clone(&functions),
                        sealed_functions: self.sealed_functions(),
                        policy: self.constant_policy(),
                    })
                    .await?
                {
                    Ok(result) => result,
                    Err(error) => {
                        return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                    }
                };
                let Target::Explain(prepared) = target else {
                    unreachable!("table_changes returned the same EXPLAIN state");
                };
                logical = prepared;
                let session = match novarocks_query::preparation::request::connector_session(
                    connector_context,
                ) {
                    Ok(session) => session,
                    Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
                };
                let facts = match catalog.resolve_table_changes(session, &needs).await {
                    Ok(facts) => facts,
                    Err(error) => {
                        return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                    }
                };
                if let Err(error) = logical.continue_table_changes(&needs, facts.into_boxed_slice())
                {
                    return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                }
            }
            let Some(table_argument_capacity) = execution.result_capacity().cloned() else {
                return Ok(Err(CoordinatorQueryCompilerError::Engine(
                    "logical EXPLAIN requires the admitted result capacity".into(),
                )));
            };
            let result = planning_cpu
                .logical_finish(LogicalFinishInput {
                    logical,
                    table_argument_capacity,
                    required_constants: Arc::new(novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter::new(
                        self.sealed_functions(),
                        self.constant_policy(),
                    )),
                    functions,
                    sealed_functions: self.sealed_functions(),
                    policy: self.constant_policy(),
                    environment: SqlPlanningEnvironment::Distributed,
                })
                .await?;
            let mut bound = match result {
                Ok(value) => value,
                Err(error) => return Ok(Err(CoordinatorQueryCompilerError::from_compile(error))),
            };
            if let Err(error) = catalog
                .check_relation_access(&bound.take_relation_access())
                .await
            {
                return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
            }
            return plan_within_limit(execution.cancellation(), &control, async {
                Ok(planning_cpu
                    .logical_render(bound, level)
                    .await?
                    .map(PreparedAsyncExplain::Lines)
                    .map_err(CoordinatorQueryCompilerError::from_compile))
            })
            .await;
        }
        self.complete_async_explain(
            &query,
            current_catalog,
            current_database,
            query_options,
            connector_planning_context,
            execution,
            scope,
            level,
            ports,
        )
        .await
    }

    async fn complete_async_explain(
        &self,
        query: &Query,
        current_catalog: Option<&str>,
        current_database: &str,
        query_options: Option<QueryOptions>,
        connector_planning_context: novarocks_connector_api::connector::ConnectorPlanningContext,
        execution: &QueryExecutionContext,
        scope: &novarocks_query::cancellation::deadlines::StatementContext,
        level: ExplainLevel,
        ports: ExplainPreparationPorts<'_>,
    ) -> Result<
        Result<PreparedAsyncExplain, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let ExplainPreparationPorts {
            connector: connector_source,
            cpu: planning_cpu,
            timing,
            query_local_overlays,
            ..
        } = ports;
        let bindings = match QueryTableBindingStore::try_new() {
            Ok(bindings) => Arc::new(bindings),
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
        };
        let request: Result<
            novarocks_sql::compiler::SqlFinalPlanCompileRequest,
            CoordinatorQueryCompilerError,
        > = (|| {
            let connector_context = connector_planning_context.request();
            crate::query_execution::completion_facts::install_coordinator_fact_source(
                connector_source,
                self.completion_fact_owners(),
                crate::query_execution::completion_facts::StatementFactScope::governed_read_io(
                    execution.view_owners(),
                    Arc::clone(&bindings),
                    connector_context.clone(),
                    current_catalog,
                    scope,
                    execution.result_capacity().cloned().ok_or_else(|| {
                        CoordinatorQueryCompilerError::Engine(
                            "completion facts require the admitted result capacity".to_owned(),
                        )
                    })?,
                )
                .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?
                .with_query_local_overlays(query_local_overlays)
                .with_statement_time(execution.sql_semantics().statement_time())
                .with_snapshot_planning(
                    sql_compile_control_from_execution(execution),
                    execution.cancellation().clone(),
                    Arc::clone(planning_cpu),
                ),
                novarocks_query::preparation::request::connector_session(connector_context)
                    .map_err(CoordinatorQueryCompilerError::Engine)?,
                Arc::clone(execution.session_property_inputs()),
            )
            .map_err(CoordinatorQueryCompilerError::Engine)?;
            Ok(novarocks_sql::compiler::SqlFinalPlanCompileRequest::new(
                novarocks_query::preparation::physical_encoding::mint_plan_version(),
                execution.sql_statement_input(Box::new(query.clone()), true),
                SqlCompileIntent::Explain {
                    level,
                    analyze: false,
                },
                SqlSessionContext {
                    sql_semantics: execution.sql_semantics().clone(),
                    current_catalog: current_catalog.map(str::to_string),
                    current_database: current_database.to_string(),
                    optimizer_settings: execution.optimizer_settings().clone(),
                },
                SqlPlanningEnvironment::Distributed,
                novarocks_sql::compiler::SqlFunctionCatalog::snapshot(self.functions.as_ref()),
                self.sealed_functions(),
                self.constant_policy(),
                observe_plan_timing(sql_compile_control_from_execution(execution), timing),
                Self::pipeline_dop_domain(query_options.as_ref())?,
                novarocks_sql::compiler::DEFAULT_COMPLETION_LIMITS,
            ))
        })();
        let request = match request {
            Ok(request) => request,
            Err(error) => return Ok(Err(error)),
        };
        let control = request.control().clone();
        if let Some(application) = self.query.catalog_application().cloned() {
            let bindings = Arc::clone(&bindings);
            planning_cpu.install_catalog_qualification_source(move |candidates| {
                bindings.observe_catalog_qualifications(candidates, Some(application.as_ref()))
            });
        }
        let Some(authorized) = connector_source
            .bind_in(request, scope, planning_cpu.as_ref(), &bindings)
            .await?
        else {
            return Ok(Err(bind_error(connector_source)));
        };
        let workers = match novarocks_query::preparation::planning::current_worker_count(execution)
        {
            Ok(workers) => workers,
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Application(error))),
        };
        plan_within_limit(execution.cancellation(), &control, async {
            connector_source
                .plan_in(authorized, workers, scope, planning_cpu.as_ref(), &bindings)
                .await?;
            if let Some(error) = connector_source.completed_error() {
                return Ok(Err(CoordinatorQueryCompilerError::from_completion(&error)));
            }
            if let Err(error) = connector_source.handoff_completed_in(
                planning_cpu,
                &mut Some(CompletedReadCpuInput::ExplainRender {
                    budget: novarocks_sql::compiler::ExplainRenderBudget::default(),
                    control: control.clone(),
                }),
            ) {
                return Ok(Err(CoordinatorQueryCompilerError::Engine(error.to_owned())));
            }
            Ok(planning_cpu
                .explain_render()
                .await?
                .map(PreparedAsyncExplain::Lines)
                .map_err(|error| CoordinatorQueryCompilerError::from_completion(&error)))
        })
        .await
    }

    async fn complete_async_profile(
        &self,
        query: &Query,
        level: ExplainLevel,
        context: &RequestContext,
        query_options: Option<QueryOptions>,
        connector_planning_context: &novarocks_connector_api::connector::ConnectorPlanningContext,
        scope: &novarocks_query::cancellation::deadlines::StatementContext,
        ports: ExplainPreparationPorts<'_>,
    ) -> Result<
        Result<PreparedAsyncExplain, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let execution = context.execution();
        let current_catalog = context.session().current_catalog();
        let current_database = context.session().current_database();
        let family = context.session().presentation().copied();
        let ExplainPreparationPorts {
            connector: connector_source,
            cpu: planning_cpu,
            timing,
            ..
        } = ports;
        let bindings = match QueryTableBindingStore::try_new() {
            Ok(bindings) => Arc::new(bindings),
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
        };
        let request: Result<
            (
                novarocks_sql::compiler::SqlFinalPlanCompileRequest,
                novarocks_physical_plan::PlanVersionId,
            ),
            CoordinatorQueryCompilerError,
        > = (|| {
            crate::query_execution::completion_facts::install_coordinator_fact_source(
                connector_source,
                self.completion_fact_owners(),
                crate::query_execution::completion_facts::StatementFactScope::governed_read_io(
                    execution.view_owners(),
                    Arc::clone(&bindings),
                    connector_planning_context.request().clone(),
                    current_catalog,
                    scope,
                    execution.result_capacity().cloned().ok_or_else(|| {
                        CoordinatorQueryCompilerError::Engine(
                            "completion facts require the admitted result capacity".to_owned(),
                        )
                    })?,
                )
                .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?
                .with_statement_time(execution.sql_semantics().statement_time())
                .with_ordinary_query_reads(execution.prepared_parameters().is_none())
                .with_snapshot_planning(
                    sql_compile_control_from_execution(execution),
                    execution.cancellation().clone(),
                    Arc::clone(planning_cpu),
                ),
                novarocks_query::preparation::request::connector_session(
                    connector_planning_context.request(),
                )
                .map_err(CoordinatorQueryCompilerError::Engine)?,
                Arc::clone(execution.session_property_inputs()),
            )
            .map_err(CoordinatorQueryCompilerError::Engine)?;
            let version = novarocks_query::preparation::physical_encoding::mint_plan_version();
            Ok((
                novarocks_sql::compiler::SqlFinalPlanCompileRequest::new(
                    version,
                    execution.sql_statement_input(Box::new(query.clone()), true),
                    SqlCompileIntent::Explain {
                        level,
                        analyze: true,
                    },
                    SqlSessionContext {
                        sql_semantics: execution.sql_semantics().clone(),
                        current_catalog: current_catalog.map(str::to_string),
                        current_database: current_database.to_string(),
                        optimizer_settings: execution.optimizer_settings().clone(),
                    },
                    SqlPlanningEnvironment::Distributed,
                    novarocks_sql::compiler::SqlFunctionCatalog::snapshot(self.functions.as_ref()),
                    self.sealed_functions(),
                    self.constant_policy(),
                    observe_plan_timing(sql_compile_control_from_execution(execution), timing),
                    Self::pipeline_dop_domain(query_options.as_ref())?,
                    novarocks_sql::compiler::DEFAULT_COMPLETION_LIMITS,
                ),
                version,
            ))
        })();
        let (request, version) = match request {
            Ok(request) => request,
            Err(error) => return Ok(Err(error)),
        };
        let encoding_control = request.control().clone();
        if let Some(application) = self.query.catalog_application().cloned() {
            let bindings = Arc::clone(&bindings);
            planning_cpu.install_catalog_qualification_source(move |candidates| {
                bindings.observe_catalog_qualifications(candidates, Some(application.as_ref()))
            });
        }
        let Some(authorized) = connector_source
            .bind_in(request, scope, planning_cpu.as_ref(), &bindings)
            .await?
        else {
            return Ok(Err(bind_error(connector_source)));
        };
        let workers = match wait_for_workers(execution, &authorized).await {
            Ok(workers) => workers,
            Err(error) => return Ok(Err(error)),
        };
        let planning_started_at = std::time::Instant::now();
        plan_within_limit(execution.cancellation(), &encoding_control, async {
            connector_source
                .plan_in(authorized, workers, scope, planning_cpu.as_ref(), &bindings)
                .await?;
            if let Some(error) = connector_source.completed_error() {
                return Ok(Err(CoordinatorQueryCompilerError::from_completion(&error)));
            }
            if let Err(error) = connector_source.handoff_completed_in(
                planning_cpu,
                &mut Some(CompletedReadCpuInput::Encoding(Box::new(
                    ReadEncodingInput {
                        capacity: execution
                            .result_capacity()
                            .cloned()
                            .expect("validated original statement capacity"),
                        purpose: ReadEncodingPurpose::Profile(planning_started_at),
                        version,
                        options: query_options,
                        family,
                        carrier: self.query.static_plan_carrier().clone(),
                        control: encoding_control.clone(),
                        #[cfg(novarocks_dev_controls)]
                        rewrite: None,
                        #[cfg(novarocks_dev_controls)]
                        statement_observation: None,
                    },
                ))),
            ) {
                return Ok(Err(CoordinatorQueryCompilerError::Engine(error.to_owned())));
            }
            if let Err(error) = planning_cpu.prepare_profile_in().await? {
                return Ok(Err(error));
            }
            let mut profile = None;
            match planning_cpu.take_profile_in(&mut profile) {
                Ok(()) => Ok(Ok(PreparedAsyncExplain::Profile(
                    profile.expect("same original Profile receiving output"),
                ))),
                Err(error) => Ok(Err(CoordinatorQueryCompilerError::Engine(error.to_owned()))),
            }
        })
        .await
    }
}
