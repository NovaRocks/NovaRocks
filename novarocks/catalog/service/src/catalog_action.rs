// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! CREATE CATALOG prepares properties on the original planning CPU before
//! handing the evaluated command to the original catalog statement action.

use crate::catalog_properties::CatalogPropertyCpuInput;
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandContext, StatementBackendHealthFailure},
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
};
use novarocks_query::{
    command_result::{internal_error, product_command_error, routed_execution_service_error},
    service::{
        catalog_properties::PropertyStatement, compiler::CoordinatorQueryCompiler,
        property_action_tail::PropertyActionTail,
    },
    session_error::QueryServiceError,
    session_outcome::governed_cancellation_error,
};
use novarocks_sql::{
    compiler::SqlCompileControl,
    semantic::{CatalogSqlCommand, command::CatalogCreateCommand},
};
use novarocks_sql_parser::ast;
use std::{
    sync::Arc,
    task::{Context, Poll},
};

type CatalogTail = PropertyActionTail<CatalogCreateCommand>;

fn start(tail: &mut CatalogTail, input: CatalogPropertyCpuInput) {
    let cpu = tail.cpu.clone();
    tail.start_operation(async move { cpu.evaluate(move || input.run()).await });
}
struct CatalogCreateAction {
    source: Arc<str>,
    pending: Option<ast::TrinoCreateCatalog>,
    compiler: CoordinatorQueryCompiler,
    interpreter: Arc<RequiredConstantInterpreter>,
    catalog: crate::command::CatalogCommandExecutor,
    context: Option<(RequestContext, CommandContext)>,
    control: SqlCompileControl,
    tail: Option<Box<CatalogTail>>,
    error: Option<QueryServiceError>,
    delivered: bool,
}
impl GovernedStatementAction for CatalogCreateAction {
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.tail.as_ref().and_then(|tail| tail.local_health())
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if !self.delivered {
            return Ok(());
        }
        PropertyActionTail::handoff(&mut self.tail, target)
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let tail = self.tail.as_mut().expect("same catalog property residual");
        if tail.local_health().is_some() {
            return Poll::Pending;
        }
        // Once transferred, cancellation stays with the
        // original catalog action until its own real retirement.
        if let Some(inner) = tail.inner.as_mut() {
            let result = inner.poll_action(owner, cx);
            self.delivered |= result.is_ready();
            return result;
        }
        if let Some(reason) = owner.cancellation().reason() {
            self.error
                .get_or_insert_with(|| governed_cancellation_error(reason));
        }
        if self.pending.is_some() && self.error.is_none() {
            match owner.result_window_alias() {
                Some(window) => {
                    let context = &self.context.as_ref().expect("same catalog context").0;
                    let input = CatalogPropertyCpuInput {
                        source: self.source.clone(),
                        statement: self.pending.take().expect("one catalog syntax payload"),
                        context: self.compiler.property_cpu_context(
                            context.session().current_database().to_owned(),
                            context.execution().sql_semantics().clone(),
                            self.interpreter.clone(),
                            self.control.clone(),
                            owner.scope().clone(),
                            window,
                        ),
                    };
                    start(tail, input);
                }
                None => {
                    self.error = Some(internal_error(
                        "catalog properties have no original result window",
                    ))
                }
            }
        }
        if tail.poll_cpu_closed(cx).is_pending() {
            return Poll::Pending;
        }
        if let Some(Err(error)) = tail.prepared.as_ref() {
            self.error.get_or_insert_with(|| error.clone());
        }
        if let Some(error) = self.error.as_ref() {
            self.delivered = true;
            return Poll::Ready(Err(error.clone()));
        }
        let command = tail
            .prepared
            .take()
            .expect("received catalog preparation")
            .expect("property refusal selected above");
        let (_context, command_context) = self.context.take().expect("one catalog command context");
        match crate::statement_action::prepare(
            &self.catalog,
            CatalogSqlCommand::CreateCatalog(command),
            command_context,
        )
        .map_err(novarocks_query::api::CommandError::from_failure_cause)
        {
            Ok(inner) => tail.inner = Some(inner),
            Err(error) => {
                self.delivered = true;
                return Poll::Ready(Err(routed_execution_service_error(product_command_error(
                    error,
                ))));
            }
        }
        let result = tail
            .inner
            .as_mut()
            .expect("original catalog action")
            .poll_action(owner, cx);
        self.delivered |= result.is_ready();
        result
    }
}
pub(crate) fn prepare(
    catalog: crate::command::CatalogCommandExecutor,
    pending: ast::TrinoCreateCatalog,
    input: PropertyStatement<'_>,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let PropertyStatement {
        source,
        compiler,
        interpreter,
        context,
        command: command_context,
        cancellation,
        deadline,
    } = input;
    let action = CatalogCreateAction {
        source,
        pending: Some(pending),
        compiler: compiler.clone(),
        interpreter: interpreter,
        catalog,
        context: Some((context, command_context)),
        control: SqlCompileControl::new(deadline, sql_cancellation_observation(cancellation)),
        tail: Some(Box::new(CatalogTail::new(
            compiler.new_planning_cpu_source(),
        ))),
        error: None,
        delivered: false,
    };
    Ok(Box::new(action))
}
#[cfg(test)]
mod tests;

use novarocks_query::preparation::planning::sql_cancellation_observation;

use novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter;
