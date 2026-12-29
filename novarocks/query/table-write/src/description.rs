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

//! Describe the write target and its matching read without publishing any change.
use crate::actions::{ctas_action::trino::CtasDescriptionTarget, dml_result};
use crate::statements::WriteEngines;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    command_result::{internal_error, routed_execution_service_error},
    service::prepared_description::{
        CtasSource, WriteDescription, WriteDescriptionInput, WriteDescriptions, WriteSyntax,
    },
    session_error::QueryServiceError,
};
use std::sync::Arc;
impl CtasSource for CtasDescriptionTarget {
    fn validate_source(
        &self,
        columns: &[novarocks_sql::compiler::SqlDescribedColumn],
    ) -> Result<(), QueryServiceError> {
        self.validate_source(columns)
    }
}
#[async_trait::async_trait]
impl WriteDescriptions for WriteEngines {
    async fn describe(
        &self,
        input: WriteDescriptionInput<'_>,
        health: &mut Option<StatementBackendHealthFailure>,
    ) -> Result<WriteDescription, QueryServiceError> {
        let WriteDescriptionInput {
            syntax,
            request,
            command: command_context,
            connector,
            control,
            source,
            compiler,
            parameters,
            interpreter,
            cpu,
        } = input;
        Ok(match syntax {
            WriteSyntax::Insert(node) => {
                let target_span = node.table.span;
                let (command, reference) =
                    dml_result(crate::dml::insert::prepare_trino_insert_shape(node, source))
                        .map_err(routed_execution_service_error)?;
                let prepared = self
                    .insert_engine
                    .describe_insert(crate::execution::insert::InsertDescriptionInput {
                        command,
                        reference,
                        request: request.clone(),
                        connector: connector.clone(),
                        control: control.clone(),
                        source: source.clone(),
                        target_span,
                    })
                    .await?;
                WriteDescription {
                    bindings: Some(
                        self.insert_engine
                            .explain_kernel()
                            .source()
                            .description_catalog(
                                compiler.catalog_requests.clone(),
                                &prepared.bindings,
                            )
                            .map_err(novarocks_query::command_result::internal_error)?,
                    ),
                    query: prepared.query,
                    assignments: Some(Arc::new(prepared.assignments)),
                    ctas_target: None,
                    overlays: Vec::new(),
                }
            }
            WriteSyntax::Delete(node) => {
                let target_span = node.table.span;
                let statement = dml_result(crate::dml::prepare_trino_delete_shape(node, source))
                    .map_err(routed_execution_service_error)?;
                let preparation = self
                    .delete_engine
                    .describe_delete(crate::execution::delete::DeleteDescriptionInput {
                        statement,
                        request: request.clone(),
                        connector: connector.clone(),
                        parameters: parameters.clone(),
                        target_span,
                        source: source.clone(),
                    })
                    .await
                    .map_err(|error| error.into_dml_error(Some(source)));
                let preparation =
                    dml_result(preparation).map_err(routed_execution_service_error)?;
                WriteDescription {
                    bindings: None,
                    query: preparation.query,
                    assignments: None,
                    ctas_target: None,
                    overlays: vec![preparation.overlay],
                }
            }
            preparation @ (WriteSyntax::Update(_) | WriteSyntax::Merge(_)) => {
                let (statement, target_span) = match preparation {
                    WriteSyntax::Update(node) => {
                        let span = node.table.span;
                        (
                            crate::dml::mutation::prepare_trino_update_shape(node, source),
                            span,
                        )
                    }
                    WriteSyntax::Merge(node) => {
                        let span = node.target.span();
                        (
                            crate::dml::mutation::prepare_trino_merge_shape(node, source),
                            span,
                        )
                    }
                    _ => unreachable!("already matched UPDATE or MERGE preparation"),
                };
                let statement = dml_result(statement).map_err(routed_execution_service_error)?;
                use crate::execution::mutation::{
                    MutationDescriptionInput, OwnedMutationStatement,
                };
                let merge = matches!(statement, OwnedMutationStatement::Merge(_));
                let input = MutationDescriptionInput {
                    statement,
                    request: request.clone(),
                    connector: connector.clone(),
                    control: control.clone(),
                    source: source.clone(),
                    target_span,
                };
                let prepared = if merge {
                    self.mutation_engine.describe_merge(input).await
                } else {
                    self.mutation_engine.describe_update(input).await
                }
                .map_err(|error| error.into_dml_error(Some(source)));
                let prepared = dml_result(prepared).map_err(routed_execution_service_error)?;
                WriteDescription {
                    bindings: None,
                    query: prepared.query,
                    assignments: prepared.assignments,
                    ctas_target: None,
                    overlays: vec![prepared.overlay],
                }
            }
            WriteSyntax::CreateTableAsSelect(node) => {
                let prepared = self
                    .ctas_engine
                    .describe_ctas(crate::execution::ctas::CtasDescriptionInput {
                        statement: node,
                        request: request.clone(),
                        command: command_context.clone(),
                        connector: connector.clone(),
                        source: source.clone(),
                        control: control.clone(),
                        parameters: parameters.clone(),
                        compiler: Arc::new(compiler.clone()),
                        interpreter: interpreter.clone(),
                        cpu,
                    })
                    .await
                    .map_err(|failure| {
                        *health = Some(failure);
                        internal_error("CTAS description preparation has no proven exit")
                    })??;
                WriteDescription {
                    bindings: None,
                    query: prepared.query,
                    assignments: None,
                    ctas_target: prepared
                        .target
                        .map(|target| Box::new(target) as Box<dyn CtasSource>),
                    overlays: Vec::new(),
                }
            }
        })
    }
}
