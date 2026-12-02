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

//! Exact-generation Iceberg cascade and private-storage DROP in the original statement.

use super::{
    command::CatalogCommandExecutor,
    resolver::{resolve_existing_table_target, resolve_namespace_target},
    statement::CatalogDropContext,
};
use crate::{
    connector::mutation::command_error_from_connector,
    query::product_command_service_error,
    query_execution::maintenance::io_admission::MetadataIoAdmission,
    state_store::execution::{StateStoreOriginalBinding, StateStoreOriginalOwner},
};
use novarocks_failure_contract::SharedFailureCause;
use novarocks_query_application::{
    admitted_query_context::RequestContext,
    api::{
        CommandContext, CommandError, CommandErrorKind,
        StatementExternalEffectDisposition as Effect, StatementNativeHealthFailure,
    },
    cancellation::QueryCancellationView,
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue, StatementCommandCompletion,
    },
    session_error::QueryServiceError,
};
use novarocks_spi::connector::{
    ConnectorCatalogMutationReceiving, ConnectorCatalogMutationSession,
    ConnectorControlPlanningPin, ConnectorNamespaceIdentity, ConnectorRequestContext,
    ConnectorTableIdentity, ExternalMutationEffect, ExternalMutationOutcome,
    is_private_mv_table_name,
};
use novarocks_sql::semantic::CatalogSqlCommand;
use novarocks_workload_control::WorkError;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

mod publication;
use publication::run;

enum Target {
    PrivateTable(ConnectorTableIdentity),
    Namespace(ConnectorNamespaceIdentity),
}

struct Input {
    executor: CatalogCommandExecutor,
    pin: ConnectorControlPlanningPin,
    lease: ConnectorCatalogMutationSession,
    target: Target,
    cancellation: QueryCancellationView,
    if_exists: bool,
}

pub(crate) fn prepare(
    executor: &CatalogCommandExecutor,
    state_store: Option<StateStoreOriginalBinding>,
    command: &CatalogSqlCommand,
    request: &RequestContext,
    command_context: &CommandContext,
) -> Result<Option<Box<dyn GovernedStatementAction>>, CommandError> {
    let catalog = request.session().current_catalog();
    let database = request.session().current_database();
    let (provider_id, catalog, namespace, table, if_exists) = match command {
        CatalogSqlCommand::DropDatabase {
            name,
            if_exists,
            force: true,
        } if !(catalog.is_none() && name.parts.len() == 1) => {
            let target = resolve_namespace_target(executor, name, catalog)?;
            (
                target.provider_id,
                target.catalog,
                target.namespace,
                None,
                *if_exists,
            )
        }
        CatalogSqlCommand::DropTable { name, if_exists }
            if name.parts.last().is_some_and(|name| {
                novarocks_types::naming::normalize_identifier(name)
                    .is_ok_and(|name| is_private_mv_table_name(&name))
            }) =>
        {
            match resolve_existing_table_target(executor, name, catalog, database) {
                Ok(target) => (
                    target.provider_id,
                    target.catalog,
                    target.namespace,
                    Some(target.table),
                    *if_exists,
                ),
                Err(super::resolver::TargetResolutionError::Message(_))
                    if catalog.is_none() && name.parts.len() <= 2 =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            }
        }
        _ => return Ok(None),
    };
    if provider_id.as_str() != "iceberg" {
        return Ok(None);
    }
    let pin =
        crate::connector::acquire_metadata_planning_pin(executor.connector_control(), &catalog)?;
    let lease = pin
        .derive_mutation_lease()
        .map_err(command_error_from_connector)?;
    let instance_id = pin.binding().descriptor().instance_id.clone();
    let target = match table {
        None => Target::Namespace(ConnectorNamespaceIdentity {
            instance_id,
            namespace: namespace.into(),
        }),
        Some(table) => Target::PrivateTable(ConnectorTableIdentity {
            instance_id,
            namespace: namespace.into(),
            table: table.into(),
        }),
    };
    let state_store = matches!(target, Target::Namespace(_))
        .then_some(state_store)
        .flatten();
    Ok(Some(Box::new(Action(Some(State {
        command: command_context.clone(),
        input: Some(Input {
            executor: executor.clone(),
            pin,
            lease,
            target,
            cancellation: request.execution().cancellation().clone(),
            if_exists,
        }),
        binding: state_store,
        store: None,
        io: None,
        future: None,
        outcome: None,
        progress_failure: None,
        health: None,
        effects: Arc::default(),
    })))))
}

type Business = Pin<Box<dyn Future<Output = Result<(), CommandError>> + Send>>;

#[derive(Default)]
struct Effects {
    completed: Option<Effect>,
    current: Option<Arc<ConnectorCatalogMutationReceiving>>,
}

impl Effects {
    fn current_effect(&self) -> Option<Effect> {
        let observed = self.current.as_ref()?.observation();
        if observed.applied_receipt().is_some() {
            return Some(Effect::KnownCommitted);
        }
        match observed.validated_outcome() {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            })) => Some(Effect::KnownCommitted),
            Some(Ok(ExternalMutationOutcome::KnownCommitted { .. })) => None,
            Some(Ok(ExternalMutationOutcome::KnownUncommitted { .. })) => {
                Some(Effect::KnownUncommitted)
            }
            Some(Ok(ExternalMutationOutcome::CommitUnknown { .. })) => Some(Effect::CommitUnknown),
            Some(Err(_)) | None if observed.dispatched() && observed.provider_exited() => {
                Some(Effect::CommitUnknown)
            }
            _ => None,
        }
    }

    fn provider_exit_unproven(&self) -> bool {
        self.current.as_ref().is_some_and(|receiving| {
            let observed = receiving.observation();
            observed.dispatched() && !observed.provider_exited()
        })
    }

    fn disposition(&self) -> Option<Effect> {
        Effect::combine(self.completed, self.current_effect())
    }
}

struct State {
    command: CommandContext,
    input: Option<Input>,
    binding: Option<StateStoreOriginalBinding>,
    store: Option<StateStoreOriginalOwner>,
    io: Option<Arc<MetadataIoAdmission>>,
    future: Option<Business>,
    outcome: Option<Result<(), CommandError>>,
    progress_failure: Option<QueryServiceError>,
    health: Option<StatementNativeHealthFailure>,
    effects: Arc<Mutex<Effects>>,
}

struct Action(Option<State>);
struct Residual(State);

fn work_error(error: WorkError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
}

fn health(cause: SharedFailureCause) -> StatementNativeHealthFailure {
    StatementNativeHealthFailure::actual_exit_unproven(
        "Iceberg DROP original exit is unproven",
        Arc::new(cause),
    )
}

impl State {
    fn disposition(&self) -> Option<Effect> {
        self.effects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .disposition()
    }

    fn poll_body(&mut self, cx: &mut Context<'_>) {
        if let Some(store) = &self.store
            && let Err(error) = store.poll_progress(cx)
        {
            self.progress_failure
                .get_or_insert_with(|| QueryServiceError::from_failure_cause(error));
        }
        if let Some(io) = &self.io
            && let Err(error) = io.poll_actual_progress_continuing(cx)
        {
            self.progress_failure
                .get_or_insert_with(|| work_error(error));
        }
        if let Some(future) = self.future.as_mut()
            && let Poll::Ready(outcome) = future.as_mut().poll(cx)
        {
            self.outcome = Some(outcome);
            drop(self.future.take());
        }
    }

    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementNativeHealthFailure>> {
        self.poll_body(cx);
        if self.future.is_some() {
            return Poll::Pending;
        }
        if self
            .effects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .provider_exit_unproven()
        {
            return Poll::Ready(Err(health(SharedFailureCause::new(WorkError::Conflict))));
        }
        if let Some(store) = &mut self.store {
            std::task::ready!(store.poll_closed(cx)).map_err(health)?;
            self.store = None;
        }
        if let Some(io) = &self.io {
            if self.outcome.is_none()
                && io
                    .withdraw_unstarted_in()
                    .map_err(|error| health(SharedFailureCause::new(error)))?
                    .is_some()
            {
                self.io = None;
                return Poll::Ready(Ok(()));
            }
            let observed = std::task::ready!(io.poll_actual_quiescent_continuing(cx))?;
            if let Some(error) = observed.into_ordinary_failure() {
                self.progress_failure
                    .get_or_insert_with(|| work_error(error));
            }
            self.io = None;
        }
        Poll::Ready(Ok(()))
    }

    fn start(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.input.is_none() {
            return Poll::Ready(Ok(()));
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| work_error(WorkError::NotReady))?;
        if !work.is_for_scope(self.command.scope()) {
            return Poll::Ready(Err(work_error(WorkError::Conflict)));
        }
        if self.io.is_none() {
            let mut dependencies = self
                .input
                .as_ref()
                .unwrap()
                .lease
                .initial_dependencies()
                .map_err(command_error_from_connector)
                .map_err(product_command_service_error)?;
            if let Some(binding) = &self.binding {
                dependencies.extend_from_slice(binding.blocking_dependency_facts());
            }
            self.io = Some(
                MetadataIoAdmission::for_original_source(work, dependencies).map_err(work_error)?,
            );
        }
        let io = self.io.as_ref().unwrap();
        if !io.poll_progress(work, cx).map_err(work_error)? {
            return Poll::Pending;
        }
        let input = self.input.take().expect("one Iceberg DROP input");
        let context = self
            .command
            .connector_context()
            .clone()
            .with_io_admission(io.clone());
        let requests = if let Some(binding) = &self.binding {
            let store = binding
                .for_root(self.command.scope().clone())
                .map_err(QueryServiceError::from_failure_cause)?;
            let request = store.context(context.deadline());
            self.store = Some(store);
            Some(Arc::new(request)
                as Arc<
                    dyn novarocks_state_store_api::StateStoreExecutionRequests,
                >)
        } else {
            None
        };
        let effects = self.effects.clone();
        self.future = Some(Box::pin(async move {
            run(input, context, requests, effects).await
        }));
        Poll::Ready(Ok(()))
    }
}

impl GovernedStatementAction for Action {
    fn external_effect_disposition(&self) -> Option<Effect> {
        self.0.as_ref().and_then(State::disposition)
    }

    fn local_health_failure(&self) -> Option<StatementNativeHealthFailure> {
        let state = self.0.as_ref()?;
        state
            .health
            .clone()
            .or_else(|| state.io.as_ref().and_then(|io| io.health_failure()))
            .or_else(|| {
                state
                    .store
                    .as_ref()
                    .and_then(|store| store.local_health_failure())
                    .map(health)
            })
    }

    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let state = self.0.as_mut().expect("same Iceberg DROP action");
        std::task::ready!(state.start(owner, cx))?;
        if let Err(failure) = std::task::ready!(state.poll_close(cx)) {
            state.health = Some(failure);
            return Poll::Pending;
        }
        let result = state
            .outcome
            .take()
            .expect("terminal Iceberg DROP business result");
        let failure = result
            .err()
            .map(product_command_service_error)
            .or_else(|| state.progress_failure.take());
        Poll::Ready(match failure {
            Some(error) => Err(match state.disposition() {
                Some(effect) => error.attach_external_effect_disposition(effect),
                None => error,
            }),
            None => Ok(StatementActionValue::Ok(StatementCommandCompletion::empty())),
        })
    }

    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementNativeHealthFailure> {
        if target.is_some() {
            return Err(health(SharedFailureCause::new(WorkError::Conflict)));
        }
        if let Some(state) = self.0.take() {
            *target = Some(Box::new(Residual(state)));
        }
        Ok(())
    }
}

impl GovernedStatementResidual for Residual {
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementNativeHealthFailure>> {
        self.0.poll_close(cx)
    }
}
