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
use novarocks_query::{
    command_result::routed_execution_service_error,
    preparation::{planning::sql_compile_control_from_execution, request::connector_session},
    service::{
        compiler::PreparedAsyncExplain,
        explain_action::{
            ExplainActionAdmission, ExplainActionSources, PreparedExplain, build_scoped_explain,
        },
        writes::ValidateInsertInput,
    },
    session_control::GovernedStatementAction,
    session_error::QueryServiceError,
};
use novarocks_sql::compiler::{RootDistributionRequirement, SqlCompileIntent, SqlSessionContext};
use std::sync::Arc;

pub(crate) fn prepare(
    kernel: DmlExecutionKernel,
    explain: ValidateInsertInput,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let prefix = kernel.source();
    let admission = ExplainActionAdmission {
        scope: explain.input.command.scope().clone(),
        family: explain.family,
        planning_cpu: None,
        prefix: Some(prefix.clone()),
        preparation_bytes: std::mem::size_of::<ValidateInsertInput>(),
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
                .map(|()| PreparedExplain {
                    value: PreparedAsyncExplain::Valid,
                })
                .map_err(|error| {
                    routed_execution_service_error(
                        dml_result::<()>(Err(error.into_dml_error(Some(&source)))).unwrap_err(),
                    )
                }))
        })
    })
}

// Design: ADR-0441 (docs/adr/ADR-0441-validate-statements-at-the-authorized-analysis-boundary.md)
async fn bind(
    kernel: &DmlExecutionKernel,
    explain: ValidateInsertInput,
    sources: ExplainActionSources,
    prefix: &WriteSource,
) -> Result<(), DmlExecutionError> {
    let ValidateInsertInput {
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
        .with_io_admission(sources.io)
        .with_original_table_preparation_reuse();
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
        .ok_or("INSERT validation requires the original result capacity")?;
    let scope = WriteScope::binding_only(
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
    cpu.bind(
        kernel,
        execution,
        &prepared.bindings,
        prefix,
        SqlSessionContext {
            sql_semantics: execution.sql_semantics().clone(),
            current_catalog: session.current_catalog().map(str::to_owned),
            current_database: session.current_database().to_owned(),
            optimizer_settings: execution.optimizer_settings().clone(),
        },
        SqlCompileIntent::IcebergWrite {
            root_distribution: RootDistributionRequirement::Any,
        },
        true,
        move |_| Ok((prepared.query, ())),
        move |_, _| Ok(Some(assignments)),
    )
    .await?;
    Ok(())
}
