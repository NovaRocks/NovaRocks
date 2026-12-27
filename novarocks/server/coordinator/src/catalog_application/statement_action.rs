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

//! Development catalog mutation belongs to the original SQL action.

use super::command::{CatalogCommandExecutor, lower_semantic_create_catalog};
use novarocks_catalog::{CatalogApplicationError, CatalogApplicationErrorKind, CatalogDropCommand};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    api::{CommandContext, StatementBackendHealthFailure},
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_query_results::ResultWindowAlias;
use novarocks_sql::semantic::CatalogSqlCommand;
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

type Business = Pin<Box<dyn Future<Output = Result<(), CatalogApplicationError>> + Send>>;
enum Mutation {
    Create(novarocks_catalog::CatalogCreateCommand),
    Drop(CatalogDropCommand),
}
struct State {
    application: Arc<dyn novarocks_catalog::CatalogApplicationPort>,
    request: novarocks_connector_api::connector::ConnectorRequestContext,
    delivery: Option<ResultWindowAlias>,
    input: Option<Mutation>,
    future: Option<Business>,
    outcome: Option<Result<(), CatalogApplicationError>>,
}
struct Action {
    state: Option<State>,
}
struct Residual {
    state: State,
}
fn invalid(message: impl Into<String>) -> SharedFailureCause {
    SharedFailureCause::new(CatalogApplicationError::new(
        CatalogApplicationErrorKind::InvalidRequest,
        message,
    ))
}
fn health(cause: SharedFailureCause) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        "catalog mutation ownership could not be transferred",
        Arc::new(cause),
    )
}
pub(crate) fn prepare(
    executor: &CatalogCommandExecutor,
    command: CatalogSqlCommand,
    context: CommandContext,
) -> Result<Box<dyn GovernedStatementAction>, SharedFailureCause> {
    let input = match command {
        CatalogSqlCommand::CreateCatalog(command) => {
            Mutation::Create(lower_semantic_create_catalog(&command).map_err(invalid)?)
        }
        CatalogSqlCommand::DropCatalog { name, if_exists } => Mutation::Drop(CatalogDropCommand {
            catalog_name: novarocks_connector_types::CatalogName::parse(&name)
                .map_err(|error| invalid(error.to_string()))?,
            if_exists,
        }),
        _ => {
            return Err(invalid(
                "catalog command does not belong to the asynchronous mutation author",
            ));
        }
    };
    let application = executor
        .original_catalog_application()
        .ok_or_else(|| invalid("catalog application is unavailable"))?;
    application
        .require_catalog_mutation_admission()
        .map_err(SharedFailureCause::new)?;
    let delivery = context
        .result_window_alias()
        .ok_or_else(|| invalid("catalog mutation has no original result window"))?;
    if !delivery.belongs_to(context.scope().results()) {
        return Err(invalid("catalog mutation has a foreign result window"));
    }
    Ok(Box::new(Action {
        state: Some(State {
            application,
            request: context.connector_context().clone(),
            delivery: Some(delivery),
            input: Some(input),
            future: None,
            outcome: None,
        }),
    }))
}
impl State {
    fn poll_business(&mut self, cx: &mut Context<'_>) {
        if let Some(future) = self.future.as_mut()
            && let Poll::Ready(outcome) = future.as_mut().poll(cx)
        {
            // Retain the domain result before projecting the public outcome.
            self.outcome = Some(outcome);
            drop(self.future.take());
        }
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if !self
            .delivery
            .as_ref()
            .is_some_and(|window| window.belongs_to(owner.scope().results()))
        {
            return Poll::Ready(Err(QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "catalog action has a foreign owner",
            )));
        }
        if owner.execution_owner_slot().is_none() {
            return Poll::Ready(Err(QueryServiceError::from_failure_cause(
                SharedFailureCause::from_static_detail(
                    StatementError::NotReady,
                    "catalog original workload operation failed",
                ),
            )));
        }
        if let Some(input) = self.input.take() {
            let application = self.application.clone();
            let cancellation = owner.cancellation().clone();
            let mutation = novarocks_catalog::DevelopmentMutation {
                request: self.request.clone(),
                deadline: cancellation.deadline().map(tokio::time::Instant::into_std),
                cancelled: Box::pin(async move {
                    cancellation.cancelled().await;
                }),
            };
            self.future = Some(Box::pin(async move {
                match input {
                    Mutation::Create(command) => {
                        application
                            .create_catalog_in_memory(command, mutation)
                            .await
                    }
                    Mutation::Drop(command) => {
                        application.drop_catalog_in_memory(command, mutation).await
                    }
                }
            }));
        }
        self.poll_business(cx);
        self.business_result()
    }

    fn business_result(&self) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let Some(outcome) = &self.outcome else {
            return Poll::Pending;
        };
        Poll::Ready(match outcome {
            Ok(()) => Ok(StatementActionValue::Ok(
                novarocks_query::session_control::StatementCommandCompletion::empty(),
            )),
            Err(error) => {
                use novarocks_failure_types::connector_reason::CatalogDdlFailure;
                // The application diagnostic is bounded. Preserve only typed,
                // public catalog names directly for the protocol projection.
                let cause = match error.source_failure() {
                    Some(cause)
                        if matches!(
                            cause.downcast_ref::<CatalogDdlFailure>(),
                            Some(
                                CatalogDdlFailure::CatalogNotFound(_)
                                    | CatalogDdlFailure::CatalogAlreadyExists(_)
                            )
                        ) =>
                    {
                        cause.clone()
                    }
                    _ => SharedFailureCause::new(error.clone()),
                };
                Err(QueryServiceError::from_failure_cause(cause))
            }
        })
    }
}
impl GovernedStatementAction for Action {
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let state = self.state.as_mut().expect("same catalog action");
        state.poll_action(owner, cx)
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(health(SharedFailureCause::new(StatementError::Conflict)));
        }
        if let Some(mut state) = self.state.take() {
            let delivery = state.delivery.take();
            *target = Some(Box::new(Residual { state }));
            drop(delivery);
        }
        Ok(())
    }
}
impl GovernedStatementResidual for Residual {
    fn local_cleanup_pending(&self) -> bool {
        true
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        self.state.poll_business(cx);
        if self.state.future.is_some() {
            Poll::Pending
        } else {
            Poll::Ready(Ok(ResidualDisposition::Retired))
        }
    }
}
