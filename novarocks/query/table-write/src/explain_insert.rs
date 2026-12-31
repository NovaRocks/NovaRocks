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

//! Bind the assigned INSERT source with the statement's read-only target.
use crate::{
    actions::dml_result,
    dml::error::DmlExecutionError,
    execution::{insert::InsertDescriptionInput, planning_cpu::WritePlanningCpu},
    kernel::DmlExecutionKernel,
    planning::{WriteScope, WriteSource},
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::{
    command_result::routed_execution_service_error,
    preparation::{
        ConnectorCreatorMode, ReadAccessSink,
        access_checks::{caller_access, check_plan_names},
        contract::completed_plan_dop_domain,
        planning::{current_worker_count, sql_compile_control_from_execution},
        request::connector_session,
        statistics::QueryStatisticsContext,
    },
    service::{
        compiler::PreparedAsyncExplain,
        explain_action::{
            ExplainActionAdmission, ExplainActionSources, PreparedExplain, build_scoped_explain,
        },
        writes::{ExplainInsertInput, ExplainInsertMode},
    },
    session_control::GovernedStatementAction,
    session_error::QueryServiceError,
};
use novarocks_sql::compiler::{
    IoFacts, RootDistributionRequirement, SqlCompileIntent, SqlOptimizeRequest, SqlQueryRootUse,
    SqlSessionContext,
};
use std::sync::Arc;

pub(crate) fn prepare(
    kernel: DmlExecutionKernel,
    explain: ExplainInsertInput,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let prefix = kernel.source();
    let admission = ExplainActionAdmission {
        scope: explain.input.command.scope().clone(),
        cancellation: explain.input.cancellation.clone(),
        family: explain.family,
        planning_cpu: None,
        prefix: Some(prefix.clone()),
        preparation_bytes: std::mem::size_of::<ExplainInsertInput>(),
        #[cfg(novarocks_dev_controls)]
        observation: explain.input.observation.clone(),
    };
    let environment = explain.environment.clone();
    build_scoped_explain(&environment, admission, move |sources| {
        Box::pin(async move {
            let source = explain.source.clone();
            let result = bind(&kernel, explain, sources, prefix.as_ref()).await;
            prefix.close().await?;
            Ok(result
                .map(|value| PreparedExplain { value })
                .map_err(|error| {
                    routed_execution_service_error(
                        dml_result::<()>(Err(error.into_dml_error(Some(&source)))).unwrap_err(),
                    )
                }))
        })
    })
}

// Design: ADR-0454 (docs/adr/ADR-0454-validate-statements-at-the-authorized-analysis-boundary.md)
async fn bind(
    kernel: &DmlExecutionKernel,
    explain: ExplainInsertInput,
    sources: ExplainActionSources,
    prefix: &WriteSource,
) -> Result<PreparedAsyncExplain, DmlExecutionError> {
    let ExplainInsertInput {
        mode,
        source,
        node,
        input,
        ..
    } = explain;
    let target_span = node.table.span;
    let (command, reference) = dml_result(crate::dml::insert::prepare_trino_insert_shape(
        node, &source,
    ))
    .map_err(routed_execution_service_error)?;
    let request = &input.request;
    let execution = request.execution();
    let control = sql_compile_control_from_execution(execution);
    let connector = input
        .command
        .connector_context()
        .clone()
        .with_io_admission(sources.io);
    let prepared = crate::actions::insert_action::describe(
        kernel,
        InsertDescriptionInput {
            command,
            reference,
            request: request.clone(),
            connector: connector.clone(),
            control: control.clone(),
            source,
            target_span,
        },
    )
    .await?;
    let session = request.session();
    let capacity = execution
        .result_capacity()
        .cloned()
        .ok_or("INSERT explanation requires the original result capacity")?;
    let scope = WriteScope::new(
        match mode {
            ExplainInsertMode::Validate => ConnectorCreatorMode::BindingOnly,
            ExplainInsertMode::Io => ConnectorCreatorMode::GovernedReadIo,
        },
        execution.view_owners(),
        prepared.bindings.clone(),
        connector.clone(),
        session.current_catalog(),
        input.command.scope(),
        capacity,
    )
    .map_err(|error| error.to_string())?;
    prefix.install(
        scope.with_snapshot_planning_owned(control, execution.cancellation().clone()),
        connector_session(&connector)?,
        execution.session_property_inputs().clone(),
    )?;
    let cpu = WritePlanningCpu::new(kernel, execution)?;
    let assignments = Arc::new(prepared.assignments);
    let (bound, ()) = cpu
        .bind(
            kernel,
            execution,
            &prepared.bindings,
            prefix,
            crate::execution::planning_cpu::WriteSourceCompilation {
                session: SqlSessionContext {
                    sql_semantics: execution.sql_semantics().clone(),
                    current_catalog: session.current_catalog().map(str::to_owned),
                    current_database: session.current_database().to_owned(),
                    optimizer_settings: execution.optimizer_settings().clone(),
                },
                intent: SqlCompileIntent::IcebergWrite {
                    root_distribution: RootDistributionRequirement::Any,
                },
                root_use: SqlQueryRootUse::WriteSource,
            },
            true,
            move |_| Ok((prepared.query, ())),
            move |_, _| Ok(Some(assignments)),
        )
        .await?;
    if mode == ExplainInsertMode::Validate {
        cpu.publish_references(&bound);
        return Ok(PreparedAsyncExplain::Valid);
    }
    let references = bound.references().clone();
    let planning = async {
        let workers = current_worker_count(execution)?;
        let pipeline_dop = completed_plan_dop_domain(Some(&input.options))?;
        let analyzed = cpu.run("logical", move |_| bound.plan()).await?;
        let statistics =
            QueryStatisticsContext::from_statistics_resolver_with_bindings_async_typed(
                kernel.unified_statistics(),
                prepared.bindings,
                &connector,
            )
            .await
            .map_err(|failure| {
                DmlExecutionError::Compilation(novarocks_failure_types::SharedFailureCause::new(
                    failure.error,
                ))
            })?;
        let settings = execution.optimizer_settings().clone();
        let (source, needs) = cpu
            .run("optimize", move |control| {
                novarocks_sql::planning::dml::begin_insert_io(
                    SqlOptimizeRequest::new(analyzed, &statistics, workers, control),
                    &settings,
                    pipeline_dop,
                )
            })
            .await?;
        let facts = if needs.is_empty() {
            Vec::new()
        } else {
            let taken = ReadAccessSink::new();
            let result = prefix.resolve_connector_reads_typed(&needs, &taken).await;
            // IO consumes the negotiated contracts only. Release every read
            // before checking presentation access, also on partial failure.
            drop(taken.into_taken());
            result.map_err(read_error)?
        };
        let target = prepared.target;
        let io = cpu
            .run("insert_io", move |control| {
                source
                    .finish(facts, &control)
                    .map(|io| io.with_output(&target.catalog, &target.namespace, &target.table))
            })
            .await?;
        let io = visible_io(
            &connector,
            kernel.connector_control_host().access_control(),
            io,
        )
        .await?;
        // Naming a hidden object fails the statement, so nothing is described
        // before that check.
        execution.cancellation().publish_references(references);
        let text = cpu
            .run("encode_io", move |control| io.encode(&control))
            .await?;
        Ok(PreparedAsyncExplain::Json(text))
    };
    execution
        .cancellation()
        .within_planning_limit(planning, DmlExecutionError::from_compile)
        .await
}

fn read_error(
    error: novarocks_query::connector_read_facts::ConnectorReadError,
) -> DmlExecutionError {
    match error.into_original_cause() {
        Ok(cause) => DmlExecutionError::Compilation(cause),
        Err(error) => DmlExecutionError::Engine(error.to_string()),
    }
}

async fn visible_io(
    connector: &ConnectorRequestContext,
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
    io: IoFacts,
) -> Result<IoFacts, novarocks_sql::compiler::SqlCompileError> {
    let access = caller_access(connector, policy)?;
    check_plan_names(connector.stop(), &access, io.names()).await?;
    Ok(io)
}

#[cfg(test)]
mod tests;
