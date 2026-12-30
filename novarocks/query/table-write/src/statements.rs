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

//! The write engines prepare descriptions and actions against the same bindings.
use crate::{
    actions::dml_result,
    dml::DmlService,
    execution::{
        ctas::CtasEngine, delete::DeleteEngine, insert::InsertEngine, mutation::MutationEngine,
        truncate::TruncateEngine,
    },
    explain_delete::{DeleteExplainStatementInput, prepare_delete_explain},
};
use novarocks_query::{
    command_result::routed_execution_service_error,
    protocol_delivery::QuerySessionOutput as StatementResult,
    service::{
        CommandContextInput,
        command_worker::{TypedCommandWorker, WorkerInput, execute_synchronous_stage},
        prepared_description::WriteSyntax,
        writes::{ExplainDeleteInput, TruncateCommand, WriteInput, WriteStatements},
    },
    session_control::GovernedStatementAction,
    session_error::QueryServiceError,
};
use std::sync::Arc;
pub struct WriteEngines {
    pub dml: Arc<DmlService>,
    pub insert_engine: Arc<dyn InsertEngine>,
    pub delete_engine: Arc<dyn DeleteEngine>,
    pub mutation_engine: Arc<dyn MutationEngine>,
    pub ctas_engine: Arc<dyn CtasEngine>,
    pub truncate_engine: Arc<dyn TruncateEngine>,
}
impl WriteStatements for WriteEngines {
    fn prepare(
        &self,
        write: WriteInput<'_>,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
        let WriteInput {
            source,
            command,
            input,
            launcher,
            compiler,
            interpreter,
        } = write;
        use crate::dml::{
            insert::prepare_trino_insert_shape,
            mutation::{prepare_trino_merge_shape, prepare_trino_update_shape},
            prepare_trino_delete_shape,
        };
        use crate::execution::{
            delete::DeleteStatementInput, insert::InsertStatementInput,
            mutation::MutationStatementInput,
        };
        let dml_error =
            |error| routed_execution_service_error(dml_result::<()>(Err(error)).unwrap_err());

        match command {
            WriteSyntax::CreateTableAsSelect(node) => self
                .ctas_engine
                .prepare_trino_statement_action(crate::execution::ctas::TrinoCtasInput {
                    statement: node,
                    execution: crate::actions::ctas_action::CtasExecutionInput {
                        sql: source,
                        context: input.request,
                        query_options: input.options,
                        launcher,
                        #[cfg(novarocks_dev_controls)]
                        observation: input.observation,
                    },
                    command: input.command,
                    deadline: input.deadline,
                    cancellation: input.cancellation,
                    compiler: Arc::new(compiler.clone()),
                    interpreter: interpreter.clone(),
                }),
            WriteSyntax::Insert(node) => {
                let (command, reference) =
                    prepare_trino_insert_shape(node, &source).map_err(dml_error)?;
                self.insert_engine
                    .prepare_statement_action(InsertStatementInput {
                        command,
                        reference,
                        sql: source,
                        context: input.request,
                        query_options: input.options,
                        launcher,
                        #[cfg(novarocks_dev_controls)]
                        observation: input.observation,
                    })
                    .map_err(|error| error.into_service())
            }
            WriteSyntax::Delete(node) => {
                let statement = prepare_trino_delete_shape(node, &source).map_err(dml_error)?;
                self.delete_engine
                    .prepare_statement_action(DeleteStatementInput {
                        statement,
                        sql: source.to_string(),
                        context: input.request,
                        query_options: input.options,
                        launcher,
                        #[cfg(novarocks_dev_controls)]
                        observation: input.observation,
                    })
                    .map_err(|error| error.into_service())
            }
            WriteSyntax::Update(_) | WriteSyntax::Merge(_) => {
                let statement = match command {
                    WriteSyntax::Update(node) => prepare_trino_update_shape(node, &source),
                    WriteSyntax::Merge(node) => prepare_trino_merge_shape(node, &source),
                    _ => unreachable!("selected row mutation"),
                }
                .map_err(dml_error)?;
                self.mutation_engine
                    .prepare_statement_action(MutationStatementInput {
                        statement,
                        sql: source.to_string(),
                        context: input.request,
                        query_options: input.options,
                        launcher,
                        #[cfg(novarocks_dev_controls)]
                        observation: input.observation,
                    })
                    .map_err(|error| error.into_service())
            }
        }
    }
    fn explain_insert(
        &self,
        explain: novarocks_query::service::writes::ExplainInsertInput,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
        crate::explain_insert::prepare(self.insert_engine.explain_kernel(), explain)
    }
    fn explain_delete(
        &self,
        explain: ExplainDeleteInput,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
        let ExplainDeleteInput {
            source,
            node,
            input,
            timing,
            environment,
            family,
        } = explain;
        crate::dml::prepare_trino_delete_shape(node, &source)
            .map_err(|error| {
                routed_execution_service_error(dml_result::<()>(Err(error)).unwrap_err())
            })
            .and_then(|delete| {
                prepare_delete_explain(
                    self.delete_engine.explain_kernel(),
                    DeleteExplainStatementInput {
                        statement: delete,
                        sql: source,
                        context: input.request,
                        command: input.command,
                        query_options: input.options,
                        detail: input.explain_detail,
                        timing: Some(timing),
                        environment,
                        family,
                        #[cfg(novarocks_dev_controls)]
                        observation: input.observation,
                    },
                )
            })
    }
    fn truncate(
        &self,
        command: TruncateCommand,
        input: CommandContextInput,
        worker: WorkerInput,
    ) -> TypedCommandWorker {
        let dml = Arc::clone(&self.dml);
        let engine = Arc::clone(&self.truncate_engine);
        let prepare_dml = Arc::clone(&dml);
        let prepare_engine = Arc::clone(&engine);
        Box::pin(async move {
            let (prepared, owner, window) = execute_synchronous_stage(
                worker.executor.clone(),
                worker.cancellation.clone(),
                worker.owner,
                worker.window,
                worker.start,
                move || {
                    dml_result(prepare_dml.prepare_truncate(
                        prepare_engine.as_ref(),
                        command,
                        &input.request,
                        Some(&input.options),
                    ))
                },
            )
            .await?;
            let prepared = match prepared {
                Ok(p) => p,
                Err(e) => return Ok((Err(e), owner)),
            };
            if let Some(remote) = prepared
                .prepared
                .handle
                .as_any()
                .downcast_ref::<crate::execution::truncate::RemoteTruncate>()
            {
                let result = remote
                    .execute(&owner)
                    .await
                    .map(|()| StatementResult::Ok)
                    .map_err(novarocks_query::command_result::RoutedExecutionError::Application);
                return Ok((result, owner));
            }
            execute_synchronous_stage(
                worker.executor,
                worker.cancellation,
                owner,
                window,
                None,
                move || {
                    dml_result(dml.execute_prepared_truncate(engine.as_ref(), prepared))
                        .map(|()| StatementResult::Ok)
                },
            )
            .await
            .map(|(result, owner, _)| (result, owner))
        })
    }
}
