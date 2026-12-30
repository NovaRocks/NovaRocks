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

//! Async ordinary Read completion in the original statement source.
use super::*;

use crate::planning_cpu::{
    CompletedReadCpuInput, CoordinatorPlanningCpuSource, ReadEncodingInput, ReadEncodingPurpose,
};
use novarocks_sql::compiler::SqlStatementInput;

pub enum ReadCompilerInput {
    Query(Box<Query>),
    Show(Box<crate::completion_custody::ShowInput>),
}

pub struct ReadStatementInput {
    pub(crate) query: ReadCompilerInput,
    pub(crate) timing: Option<crate::session_control::ClientQueryTiming>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

struct ReadSqlInput {
    statement: ReadStatementInput,
    current_catalog: Option<String>,
    current_database: String,
    family: Option<novarocks_result_types::ClientPresentationFamily>,
}
impl CoordinatorQueryCompiler {
    pub fn new_planning_cpu_source(&self) -> Arc<CoordinatorPlanningCpuSource> {
        CoordinatorPlanningCpuSource::new(self.owners.dispatch_executor().clone())
    }

    pub fn statement_planning_cpu_source(
        &self,
        statement: &crate::cancellation::QueryCancellationView,
    ) -> Arc<CoordinatorPlanningCpuSource> {
        CoordinatorPlanningCpuSource::for_statement(
            self.owners.dispatch_executor().clone(),
            statement,
        )
    }

    pub async fn prepare_read_async(
        &self,
        statement: ReadStatementInput,
        purpose: CoordinatorQueryPurpose,
        context: &RequestContext,
        query_options: Option<QueryOptions>,
        scope: &crate::cancellation::deadlines::StatementContext,
        ports: CoordinatorCompletionPorts<'_>,
        io: Arc<dyn novarocks_connector_api::connector::ConnectorIoAdmissionPort>,
        #[cfg(novarocks_dev_controls)] rewrite_statement: Option<
            super::super::rewrite::MvRewriteStatementTarget,
        >,
    ) -> Result<
        Result<PreparedQueryOperation, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let planning = match self.connector_planning_context(
            context.execution(),
            query_options.as_ref(),
            io,
        ) {
            Err(error) => return Ok(Err(error)),
            Ok(planning) => planning,
        };
        self.complete_async_read(
            purpose,
            ReadSqlInput {
                statement,
                current_catalog: context.session().current_catalog().map(str::to_owned),
                current_database: context.session().current_database().to_owned(),
                family: context.session().presentation().copied(),
            },
            query_options,
            planning,
            context.execution(),
            ports,
            scope,
            #[cfg(novarocks_dev_controls)]
            rewrite_statement,
        )
        .await
    }
    async fn complete_async_read(
        &self,
        purpose: CoordinatorQueryPurpose,
        sql: ReadSqlInput,
        query_options: Option<QueryOptions>,
        connector_planning_context: novarocks_connector_api::connector::ConnectorPlanningContext,
        execution: &QueryExecutionContext,
        ports: CoordinatorCompletionPorts<'_>,
        scope: &crate::cancellation::deadlines::StatementContext,
        #[cfg(novarocks_dev_controls)] rewrite_statement: Option<
            super::super::rewrite::MvRewriteStatementTarget,
        >,
    ) -> Result<
        Result<PreparedQueryOperation, CoordinatorQueryCompilerError>,
        StatementBackendHealthFailure,
    > {
        let CoordinatorCompletionPorts {
            connector: connector_source,
            cpu: planning_cpu,
        } = ports;
        let ReadSqlInput {
            statement:
                ReadStatementInput {
                    query,
                    timing,
                    #[cfg(novarocks_dev_controls)]
                    observation,
                },
            current_catalog,
            current_database,
            family,
        } = sql;
        let bindings = match self.open_bindings() {
            Ok(bindings) => bindings,
            Err(error) => return Ok(Err(CoordinatorQueryCompilerError::Engine(error))),
        };
        #[cfg(novarocks_dev_controls)]
        let rewrite = match &query {
            ReadCompilerInput::Query(query) => rewrite_statement
                .zip(self.rewrite_controls.clone())
                .map(|(target, controls)| {
                    controls.observe(
                        current_catalog.clone(),
                        current_database.clone(),
                        query.as_ref().clone(),
                        target,
                        execution.cancellation().clone(),
                    )
                }),
            ReadCompilerInput::Show(_) => None,
        };
        #[cfg(novarocks_dev_controls)]
        let statistics_requests = observation
            .as_ref()
            .map(|_| Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        let install = (|| {
            let connector_context = connector_planning_context.request();
            let facts = crate::read_catalog::ReadScope::governed_read_io(
                execution.view_owners(),
                Arc::clone(&bindings),
                connector_context.clone(),
                current_catalog.as_deref(),
                scope,
                execution.result_capacity().cloned().ok_or_else(|| {
                    CoordinatorQueryCompilerError::Engine(
                        "completion facts require the admitted result capacity".to_owned(),
                    )
                })?,
            )
            .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?
            .with_statement_time(execution.sql_semantics().statement_time());
            let facts = if matches!(&query, ReadCompilerInput::Query(_)) {
                facts.with_query_scan(execution.prepared_parameters().is_some())
            } else {
                facts
            }
            .with_snapshot_planning(
                sql_compile_control_from_execution(execution),
                execution.cancellation().clone(),
                Arc::clone(planning_cpu),
            );
            #[cfg(novarocks_dev_controls)]
            let facts = facts
                .with_rewrite_observation(rewrite.clone())
                .with_statistics_requests(statistics_requests.clone());
            crate::read_catalog::install_read(
                connector_source,
                facts,
                crate::preparation::request::connector_session(connector_context)
                    .map_err(CoordinatorQueryCompilerError::Engine)?,
                Arc::clone(execution.session_property_inputs()),
            )
            .map_err(CoordinatorQueryCompilerError::Engine)
        })();
        if let Err(error) = install {
            return Ok(Err(error));
        }
        let (query, statement, is_show) = match query {
            ReadCompilerInput::Query(query) => {
                let statement = execution.sql_statement_input(query.clone(), true);
                (query, statement, false)
            }
            ReadCompilerInput::Show(show) => {
                let prepared = connector_source
                    .prepare_show(
                        *show,
                        self.sealed_functions(),
                        execution.session_property_inputs(),
                    )
                    .await;
                let prepared = match prepared {
                    Ok(prepared) => prepared,
                    Err(error) => return Ok(Err(error)),
                };
                let statement = match prepared.private_relation {
                    Some((kind, declaration)) => {
                        match SqlStatementInput::query_with_statement_system_relation(
                            prepared.query.clone(),
                            kind,
                            declaration,
                        ) {
                            Ok(statement) => statement,
                            Err(error) => {
                                return Ok(Err(CoordinatorQueryCompilerError::from_compile(error)));
                            }
                        }
                    }
                    None => SqlStatementInput::query_with_admitted_session(prepared.query.clone()),
                };
                (prepared.query, statement, true)
            }
        };
        let pipeline_dop = match Self::pipeline_dop_domain(query_options.as_ref()) {
            Ok(dop) => dop,
            Err(error) => return Ok(Err(error)),
        };
        let version = crate::preparation::physical_encoding::mint_plan_version();
        let request = novarocks_sql::compiler::SqlFinalPlanCompileRequest::new(
            version,
            statement,
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: execution.sql_semantics().clone(),
                current_catalog: current_catalog.clone(),
                current_database: current_database.clone(),
                optimizer_settings: execution.optimizer_settings().clone(),
            },
            SqlPlanningEnvironment::Distributed,
            novarocks_sql::compiler::SqlFunctionCatalog::snapshot(self.functions.as_ref()),
            self.sealed_functions(),
            self.constant_policy(),
            observe_analysis_timing(sql_compile_control_from_execution(execution), timing),
            pipeline_dop,
            novarocks_sql::compiler::DEFAULT_COMPLETION_LIMITS,
        );
        let request = if is_show { request.for_show() } else { request };
        drop(query);
        let encoding_control = request.control().clone();
        bindings.install_qualification_source(planning_cpu);
        let Some(authorized) = connector_source
            .bind_in(request, scope, planning_cpu.as_ref(), bindings.as_ref())
            .await?
        else {
            return Ok(Err(bind_error(connector_source)));
        };
        // SHOW names no relation. The query behind it is the engine's own.
        execution.cancellation().publish_references(if is_show {
            Default::default()
        } else {
            authorized.references()
        });
        let workers = match wait_for_workers(execution, &authorized).await {
            Ok(workers) => workers,
            Err(error) => return Ok(Err(error)),
        };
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
            #[cfg(novarocks_dev_controls)]
            if let (Some(observer), Some(requests)) = (&observation, &statistics_requests) {
                observer.observe_planned_statistics_requests(
                    requests.load(std::sync::atomic::Ordering::Relaxed),
                );
            }
            if let Err(error) = connector_source.handoff_completed_in(
                planning_cpu,
                &mut Some(CompletedReadCpuInput::Encoding(Box::new(
                    ReadEncodingInput {
                        capacity: execution
                            .result_capacity()
                            .cloned()
                            .expect("validated original statement capacity"),
                        purpose: ReadEncodingPurpose::Read(purpose),
                        version,
                        options: query_options,
                        family,
                        carrier: self.carrier.clone(),
                        control: encoding_control.clone(),
                        #[cfg(novarocks_dev_controls)]
                        rewrite,
                        #[cfg(novarocks_dev_controls)]
                        statement_observation: execution.test_statement_nomination().cloned(),
                    },
                ))),
            ) {
                return Ok(Err(CoordinatorQueryCompilerError::Engine(error.to_owned())));
            }
            if let Err(error) = planning_cpu.prepare_read_in().await? {
                return Ok(Err(error));
            }
            let mut operation = None;
            match planning_cpu.take_read_in(&mut operation) {
                Ok(()) => Ok(Ok(operation.expect("same original prepared Read"))),
                Err(error) => Ok(Err(CoordinatorQueryCompilerError::Engine(error.to_owned()))),
            }
        })
        .await
    }
}
