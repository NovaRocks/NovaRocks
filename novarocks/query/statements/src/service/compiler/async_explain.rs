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
use crate::planning_cpu::{
    CompletedReadCpuInput, CoordinatorPlanningCpuSource, LogicalFinishInput, ReadEncodingInput,
    ReadEncodingPurpose,
};

pub struct ExplainPreparationPorts<'a> {
    pub connector: &'a crate::completion_custody::CoordinatorCompletionCustody,
    pub cpu: &'a Arc<CoordinatorPlanningCpuSource>,
    pub io: Arc<dyn novarocks_connector_api::connector::ConnectorIoAdmissionPort>,
    pub timing: Option<crate::session_control::ClientQueryTiming>,
    pub query_local_overlays: Vec<crate::read_catalog::QueryLocalTableOverlay>,
    pub original_context: Option<novarocks_connector_api::connector::ConnectorPlanningContext>,
}

pub enum PreparedAsyncExplain {
    Json(String),
    LogicalJson(String),
    Valid,
    Lines(Vec<String>),
    Profile(Box<PreparedAsyncProfile>),
}

pub use crate::planning_cpu::PreparedAsyncProfile;

enum ExplainTarget {
    Validate,
    Io,
    DistributedJson { logical: bool },
    Plan(ExplainLevel),
}

struct BoundExplain {
    authorized: crate::preparation::AuthorizedCompletion,
    bindings: Arc<dyn OriginalCatalog>,
}

impl CoordinatorQueryCompiler {
    pub async fn prepare_explain_async(
        &self,
        explain: ExplainInput,
        detail: crate::sql::session::ExplainDetail,
        context: &RequestContext,
        query_options: Option<QueryOptions>,
        scope: &crate::cancellation::deadlines::StatementContext,
        mut ports: ExplainPreparationPorts<'_>,
    ) -> Result<
        Result<PreparedAsyncExplain, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let execution = context.execution();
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
        let target = match explain.mode {
            ExplainInputMode::Analyze { verbose } => {
                return self
                    .complete_async_profile(
                        &explain.query,
                        ExplainLevel::Analyze { verbose },
                        context,
                        Some(query_options_for_explain_analyze(query_options)),
                        &connector_planning_context,
                        scope,
                        ports,
                    )
                    .await;
            }
            ExplainInputMode::Validate => ExplainTarget::Validate,
            ExplainInputMode::Io => ExplainTarget::Io,
            ExplainInputMode::DistributedJson { logical } => {
                ExplainTarget::DistributedJson { logical }
            }
            ExplainInputMode::SessionDetail => {
                let (level, logical_only) = explain_detail_mode(detail);
                if logical_only {
                    return self
                        .complete_logical_explain(
                            explain.query,
                            level,
                            context,
                            &connector_planning_context,
                            scope,
                            ports,
                        )
                        .await;
                }
                ExplainTarget::Plan(level)
            }
        };
        let connector_source = ports.connector;
        let planning_cpu = ports.cpu;
        let BoundExplain {
            authorized,
            bindings,
        } = match self
            .bind_explain(
                explain.query,
                &target,
                context,
                query_options.as_ref(),
                &connector_planning_context,
                scope,
                ports,
            )
            .await?
        {
            Ok(bound) => bound,
            Err(error) => return Ok(Err(error)),
        };
        let references = authorized.references();
        // These two forms still have to check every name they would print.
        let checks_names = matches!(
            target,
            ExplainTarget::Io | ExplainTarget::DistributedJson { .. }
        );
        if !checks_names {
            execution
                .cancellation()
                .publish_references(references.clone());
        }
        // Design: ADR-0454 (docs/adr/ADR-0454-validate-statements-at-the-authorized-analysis-boundary.md)
        if matches!(target, ExplainTarget::Validate) {
            connector_source
                .finish_analysis(authorized, bindings.as_ref())
                .await?;
            return Ok(Ok(PreparedAsyncExplain::Valid));
        }
        let control = authorized.control().clone();
        let workers = match crate::preparation::planning::current_worker_count(execution) {
            Ok(workers) => workers,
            Err(error) => {
                connector_source
                    .finish_analysis(authorized, bindings.as_ref())
                    .await?;
                return Ok(Err(CoordinatorQueryCompilerError::Application(error)));
            }
        };
        // An already cancelled admission can refuse the planning segment
        // before its future is polled. Keep ownership until planning starts.
        let mut pending = Some(authorized);
        let result = plan_within_limit(execution.cancellation(), async {
            let authorized = pending.take().expect("one planning segment per EXPLAIN");
            if let ExplainTarget::DistributedJson { logical } = target {
                let candidate = match connector_source
                    .json_in(
                        authorized,
                        workers,
                        scope,
                        planning_cpu.as_ref(),
                        bindings.as_ref(),
                    )
                    .await?
                {
                    Ok(candidate) => candidate,
                    Err(error) => {
                        return Ok(Err(CoordinatorQueryCompilerError::from_completion(&error)));
                    }
                };
                execution.cancellation().publish_references(references);
                let encoding_control = control.clone();
                return Ok(planning_cpu
                    .evaluate_with(
                        move || {
                            novarocks_sql::compiler::DistributedJson::new(
                                candidate.plan(),
                                candidate.display_annotations(),
                                &encoding_control,
                            )
                            .and_then(|json| json.encode())
                            .map_err(CoordinatorQueryCompilerError::from_compile)
                        },
                        CoordinatorQueryCompilerError::Source,
                    )
                    .await?
                    .map(|body| {
                        if logical {
                            PreparedAsyncExplain::LogicalJson(body)
                        } else {
                            PreparedAsyncExplain::Json(body)
                        }
                    }));
            }
            if matches!(target, ExplainTarget::Io) {
                let io = match connector_source
                    .io_in(
                        authorized,
                        workers,
                        scope,
                        planning_cpu.as_ref(),
                        bindings.as_ref(),
                    )
                    .await?
                {
                    Ok(io) => io,
                    Err(error) => {
                        return Ok(Err(CoordinatorQueryCompilerError::from_completion(&error)));
                    }
                };
                execution.cancellation().publish_references(references);
                let encoding_control = control.clone();
                return Ok(planning_cpu
                    .evaluate_with(
                        move || {
                            io.encode(&encoding_control)
                                .map_err(CoordinatorQueryCompilerError::from_compile)
                        },
                        CoordinatorQueryCompilerError::Source,
                    )
                    .await?
                    .map(PreparedAsyncExplain::Json));
            }
            connector_source
                .plan_in(
                    authorized,
                    workers,
                    scope,
                    planning_cpu.as_ref(),
                    bindings.as_ref(),
                )
                .await?;
            if let Some(error) = connector_source.completed_error() {
                return Ok(Err(CoordinatorQueryCompilerError::from_completion(&error)));
            }
            if let Err(error) = connector_source.handoff_completed_in(
                planning_cpu,
                &mut Some(CompletedReadCpuInput::ExplainRender {
                    explicit_concurrency: query_options
                        .as_ref()
                        .is_some_and(|o| o.task_concurrency.is_some()),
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
        .await;
        if let Some(authorized) = pending {
            connector_source
                .finish_analysis(authorized, bindings.as_ref())
                .await?;
        }
        result
    }

    async fn complete_logical_explain(
        &self,
        query: Box<Query>,
        level: ExplainLevel,
        context: &RequestContext,
        connector_planning_context: &ConnectorPlanningContext,
        scope: &crate::cancellation::deadlines::StatementContext,
        ports: ExplainPreparationPorts<'_>,
    ) -> Result<
        Result<PreparedAsyncExplain, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let planning_cpu = ports.cpu;
        let execution = context.execution();
        let current_catalog = context.session().current_catalog();
        let current_database = context.session().current_database();
        let connector_context = connector_planning_context.request();
        let control =
            observe_analysis_timing(sql_compile_control_from_execution(execution), ports.timing);
        let bindings = match self.open_bindings() {
            Ok(bindings) => bindings,
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
        };
        bindings.install_qualification_source(planning_cpu);
        let mut logical = match planning_cpu
            .logical_catalog_for_input(
                execution.sql_statement_input(query, true),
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
            let scope = crate::read_catalog::ReadScope::governed_read_io(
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
            let catalog = scope
                .with_statement_time(execution.sql_semantics().statement_time())
                .with_query_local_overlays(ports.query_local_overlays)
                .with_snapshot_planning(
                    sql_compile_control_from_execution(execution),
                    execution.cancellation().clone(),
                    Arc::clone(planning_cpu),
                )
                .logical();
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
            use crate::planning_cpu::{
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
            let session = match crate::preparation::request::connector_session(connector_context) {
                Ok(session) => session,
                Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
            };
            let facts = match catalog.resolve_table_changes(session, &needs).await {
                Ok(facts) => facts,
                Err(error) => {
                    return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                }
            };
            if let Err(error) = logical.continue_table_changes(&needs, facts.into_boxed_slice()) {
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
                required_constants: Arc::new(
                    crate::preparation::required_constant_eval::RequiredConstantInterpreter::new(
                        self.sealed_functions(),
                        self.constant_policy(),
                    ),
                ),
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
        execution
            .cancellation()
            .publish_references(bound.references().clone());
        plan_within_limit(execution.cancellation(), async {
            Ok(planning_cpu
                .logical_render(bound, level)
                .await?
                .map(PreparedAsyncExplain::Lines)
                .map_err(CoordinatorQueryCompilerError::from_compile))
        })
        .await
    }

    /// Validation, IO and distributed plans share the same access decision.
    /// The caller selects the next step on that authorized completion.
    async fn bind_explain(
        &self,
        query: Box<Query>,
        target: &ExplainTarget,
        context: &RequestContext,
        query_options: Option<&QueryOptions>,
        connector_planning_context: &ConnectorPlanningContext,
        scope: &crate::cancellation::deadlines::StatementContext,
        ports: ExplainPreparationPorts<'_>,
    ) -> Result<Result<BoundExplain, CoordinatorQueryCompilerError>, StatementBackendHealthFailure>
    {
        let execution = context.execution();
        let current_catalog = context.session().current_catalog();
        let current_database = context.session().current_database();
        let ExplainPreparationPorts {
            connector: connector_source,
            cpu: planning_cpu,
            timing,
            query_local_overlays,
            ..
        } = ports;
        let bindings = match self.open_bindings() {
            Ok(bindings) => bindings,
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
        };
        let request: Result<
            novarocks_sql::compiler::SqlFinalPlanCompileRequest,
            CoordinatorQueryCompilerError,
        > = (|| {
            let connector_context = connector_planning_context.request();
            crate::read_catalog::install_read(
                connector_source,
                crate::read_catalog::ReadScope::governed_read_io(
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
                crate::preparation::request::connector_session(connector_context)
                    .map_err(CoordinatorQueryCompilerError::Engine)?,
                Arc::clone(execution.session_property_inputs()),
            )
            .map_err(CoordinatorQueryCompilerError::Engine)?;
            Ok(novarocks_sql::compiler::SqlFinalPlanCompileRequest::new(
                crate::preparation::physical_encoding::mint_plan_version(),
                execution.sql_statement_input(query, true),
                match target {
                    ExplainTarget::Validate | ExplainTarget::Io => SqlCompileIntent::Query,
                    ExplainTarget::DistributedJson { .. } => SqlCompileIntent::Explain {
                        level: ExplainLevel::Normal,
                        analyze: false,
                    },
                    ExplainTarget::Plan(level) => SqlCompileIntent::Explain {
                        level: *level,
                        analyze: false,
                    },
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
                observe_analysis_timing(sql_compile_control_from_execution(execution), timing),
                Self::pipeline_dop_domain(query_options)?,
                novarocks_sql::compiler::DEFAULT_COMPLETION_LIMITS,
            ))
        })();
        let request = match request {
            Ok(request) => request,
            Err(error) => return Ok(Err(error)),
        };
        bindings.install_qualification_source(planning_cpu);
        let Some(authorized) = connector_source
            .bind_in(request, scope, planning_cpu.as_ref(), bindings.as_ref())
            .await?
        else {
            return Ok(Err(bind_error(connector_source)));
        };
        Ok(Ok(BoundExplain {
            authorized,
            bindings,
        }))
    }

    async fn complete_async_profile(
        &self,
        query: &Query,
        level: ExplainLevel,
        context: &RequestContext,
        query_options: Option<QueryOptions>,
        connector_planning_context: &novarocks_connector_api::connector::ConnectorPlanningContext,
        scope: &crate::cancellation::deadlines::StatementContext,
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
        let bindings = match self.open_bindings() {
            Ok(bindings) => bindings,
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
        };
        let request: Result<
            (
                novarocks_sql::compiler::SqlFinalPlanCompileRequest,
                novarocks_physical_plan::PlanVersionId,
            ),
            CoordinatorQueryCompilerError,
        > = (|| {
            crate::read_catalog::install_read(
                connector_source,
                crate::read_catalog::ReadScope::governed_read_io(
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
                .with_query_scan(execution.prepared_parameters().is_some())
                .with_snapshot_planning(
                    sql_compile_control_from_execution(execution),
                    execution.cancellation().clone(),
                    Arc::clone(planning_cpu),
                ),
                crate::preparation::request::connector_session(
                    connector_planning_context.request(),
                )
                .map_err(CoordinatorQueryCompilerError::Engine)?,
                Arc::clone(execution.session_property_inputs()),
            )
            .map_err(CoordinatorQueryCompilerError::Engine)?;
            let version = crate::preparation::physical_encoding::mint_plan_version();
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
                    observe_analysis_timing(sql_compile_control_from_execution(execution), timing),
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
        bindings.install_qualification_source(planning_cpu);
        let Some(authorized) = connector_source
            .bind_in(request, scope, planning_cpu.as_ref(), bindings.as_ref())
            .await?
        else {
            return Ok(Err(bind_error(connector_source)));
        };
        execution
            .cancellation()
            .publish_references(authorized.references());
        let workers = match wait_for_workers(execution, &authorized).await {
            Ok(workers) => workers,
            Err(error) => return Ok(Err(error)),
        };
        let planning_started_at = std::time::Instant::now();
        plan_within_limit(execution.cancellation(), async {
            connector_source
                .plan_in(
                    authorized,
                    workers,
                    scope,
                    planning_cpu.as_ref(),
                    bindings.as_ref(),
                )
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
                        carrier: self.carrier.clone(),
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

#[cfg(test)]
mod tests;
