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

use super::{
    CoordinatorQuerySession, QueryServiceError, StatementResult, governed_cancellation_error,
    internal_error, product_command_error, routed_execution_service_error,
};
use crate::query::{
    catalog_property_computation::CatalogPropertyCpuInput, compiler::CoordinatorQueryCompiler,
    property_action_tail::PropertyActionTail,
};

use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandContext, StatementBackendHealthFailure},
    session_control::{
        GovernedActionContext, GovernedQueryStatementOwner, GovernedStatementAction,
        GovernedStatementResidual, StatementActionValue,
    },
    sql::ProductCommandRouter,
};
use novarocks_sql::{
    compiler::SqlCompileControl,
    semantic::{CatalogSqlCommand, command::CatalogCreateCommand},
};
use novarocks_sql_parser::ast;
use std::{
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

type CatalogTail = PropertyActionTail<CatalogCreateCommand>;

impl PropertyActionTail<CatalogCreateCommand> {
    fn start(&mut self, input: CatalogPropertyCpuInput) {
        let cpu = self.cpu.clone();
        self.start_operation(async move { cpu.evaluate(move || input.run()).await });
    }
}
struct CatalogCreateAction {
    source: Arc<str>,
    pending: Option<ast::TrinoCreateCatalog>,
    compiler: CoordinatorQueryCompiler,
    interpreter: Arc<RequiredConstantInterpreter>,
    router: ProductCommandRouter,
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
                    tail.start(input);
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
        let (context, command_context) = self.context.take().expect("one catalog command context");
        match self.router.prepare_catalog_statement_action(
            CatalogSqlCommand::CreateCatalog(command),
            context,
            command_context,
        ) {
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
impl CoordinatorQuerySession {
    pub(super) async fn execute_observed_trino_catalog_create(
        &self,
        source: Arc<str>,
        pending: ast::TrinoCreateCatalog,
        context: RequestContext,
        command_context: CommandContext,
        deadline: Option<Instant>,
        statement: GovernedQueryStatementOwner,
    ) -> Result<StatementResult, QueryServiceError> {
        self.execute_catalog_create(
            source,
            pending,
            context,
            command_context,
            deadline,
            statement,
        )
        .await
    }

    async fn execute_catalog_create(
        &self,
        source: Arc<str>,
        pending: ast::TrinoCreateCatalog,
        context: RequestContext,
        command_context: CommandContext,
        deadline: Option<Instant>,
        statement: GovernedQueryStatementOwner,
    ) -> Result<StatementResult, QueryServiceError> {
        let cancellation = statement.query_cancellation();
        let action = CatalogCreateAction {
            source,
            pending: Some(pending),
            compiler: self.service.query_compiler.clone(),
            interpreter: self.service.required_constant_interpreter.clone(),
            router: self.service.product_command_router.clone(),
            context: Some((context, command_context)),
            control: SqlCompileControl::new(deadline, sql_cancellation_observation(cancellation)),
            tail: Some(Box::new(CatalogTail::new(
                self.service.query_compiler.new_planning_cpu_source(),
            ))),
            error: None,
            delivered: false,
        };
        self.execute_observed_statement_action(statement, Box::new(action))
            .await
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, novarocks_dev_controls))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_catalog_errors_retain_the_direct_cause_through_statement_selection() {
    use crate::query::QuerySession;
    use novarocks_catalog::{
        ConnectorControlHost,
        test_support::{register_binding, test_control_binding_for},
    };
    use novarocks_failure_types::connector_reason::CatalogDdlFailure;
    let host = std::sync::Arc::new(ConnectorControlHost::new());
    let existing = "e".repeat(600);
    let absent = "a".repeat(600);
    register_binding(
        &host,
        test_control_binding_for(
            novarocks_connector_types::CatalogName::parse(&existing).unwrap(),
            1,
        ),
    )
    .unwrap();
    crate::server::with_development_catalogs(host, async |service, workload, request| {
        for (sql, expected) in [
            (
                format!("CREATE CATALOG {existing} USING iceberg"),
                CatalogDdlFailure::CatalogAlreadyExists(format!(
                    "Catalog '{existing}' already exists"
                )),
            ),
            (
                format!("DROP CATALOG {absent}"),
                CatalogDdlFailure::CatalogNotFound(format!("Catalog '{absent}' not found")),
            ),
        ] {
            let session = service
                .open_coordinator_statement_session(request(&service.query_control, "root"))
                .unwrap();
            let (result, terminal) = session.execute_statement(&sql).await.unwrap().into_parts();
            assert_eq!(result.external_effect_disposition(), None);
            let StatementResult::GovernedError(error) = result else {
                panic!("expected a governed name error, got {result:?}")
            };
            let (error, mut protocol) = error.into_parts();
            let view = protocol.cancellation();
            let decision = view.decision().unwrap();
            let novarocks_query::cancellation::StatementFailure::Error(first) =
                decision.first().expect("statement failure").cause
            else {
                panic!("name error must be the original failure")
            };
            assert_eq!(first.failure_cause(), error.failure_cause());
            let selected = decision.select_error(error.clone());
            for delivered in [error, selected] {
                let cause = delivered
                    .failure_cause()
                    .unwrap()
                    .downcast_ref::<CatalogDdlFailure>()
                    .unwrap();
                assert_eq!(
                    std::mem::discriminant(cause),
                    std::mem::discriminant(&expected)
                );
                assert_eq!(cause.to_string(), expected.to_string());
            }
            let _ = protocol.fail();
            terminal.complete();
            session.close();
            workload.wait_until_idle().await;
        }
    })
    .await;
}

use novarocks_query::preparation::planning::sql_cancellation_observation;

use novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter;
