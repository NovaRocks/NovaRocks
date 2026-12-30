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

//! Govern Iceberg DROP and catalog-only table transfers in the original statement.

use super::{
    command::CatalogCommandExecutor,
    resolver::{resolve_existing_table_target, resolve_namespace_target},
    statement::CatalogDropContext,
};
use crate::connector::mutation::command_error_from_connector;
use novarocks_connector_api::connector::{ConnectorMetadataCpuPort, is_private_mv_table_name};
use novarocks_connector_types::{ConnectorNamespaceIdentity, ConnectorTableIdentity};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{
        CommandContext, CommandError, StatementBackendHealthFailure,
        StatementExternalEffectDisposition as Effect,
    },
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue, StatementCommandCompletion,
    },
    session_error::QueryServiceError,
};
use novarocks_query::{
    blocking_io::ConnectorBlockingIoSupervisor, command_result::product_command_service_error,
    io_admission::MetadataIoAdmission, session_control::ResidualDisposition,
    wake::StatusIntakeWake,
};
use novarocks_sql::semantic::CatalogSqlCommand;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use crate::drop_publication::{Effects, Input, Target, restrict, run};

pub(crate) fn prepare(
    executor: &CatalogCommandExecutor,
    connector_io: &ConnectorBlockingIoSupervisor,
    command: &CatalogSqlCommand,
    request: &RequestContext,
    command_context: &CommandContext,
) -> Result<Option<Box<dyn GovernedStatementAction>>, CommandError> {
    use novarocks_connector_api::connector::ConnectorCatalogMutationOperation as Mutation;
    let catalog = request.session().current_catalog();
    let database = request.session().current_database();
    let (connector_name, catalog, namespace, table, if_exists, cascade) = match command {
        CatalogSqlCommand::RegisterTable { name, .. }
        | CatalogSqlCommand::UnregisterTable { name }
        | CatalogSqlCommand::RenameTable { name, .. } => {
            let source = super::resolver::resolve_table_target(executor, name, catalog, database)?;
            (
                source.connector_name,
                source.catalog,
                source.namespace,
                Some(source.table),
                false,
                false,
            )
        }
        CatalogSqlCommand::DropDatabase {
            name,
            if_exists,
            force,
        } if !(catalog.is_none() && name.parts.len() == 1) => {
            let target = resolve_namespace_target(executor, name, catalog)?;
            (
                target.connector_name,
                target.catalog,
                target.namespace,
                None,
                *if_exists,
                *force,
            )
        }
        CatalogSqlCommand::DropTable { name, if_exists }
            if name.parts.last().is_some_and(|name| {
                novarocks_catalog_types::naming::normalize_identifier(name)
                    .is_ok_and(|name| is_private_mv_table_name(&name))
            }) =>
        {
            match resolve_existing_table_target(executor, name, catalog, database) {
                Ok(target) => (
                    target.connector_name,
                    target.catalog,
                    target.namespace,
                    Some(target.table),
                    *if_exists,
                    false,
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
    if connector_name.as_str() != "iceberg" {
        return Ok(None);
    }
    let pin =
        crate::connector::acquire_metadata_planning_pin(executor.connector_control(), &catalog)?;
    let lease = pin
        .derive_mutation_lease()
        .map_err(command_error_from_connector)?;
    let catalog_name = pin.binding().descriptor().catalog_name.clone();
    let target = match table {
        None => {
            let identity = ConnectorNamespaceIdentity {
                catalog_name,
                namespace: namespace.into(),
            };
            if cascade {
                Target::CascadeNamespace(identity)
            } else {
                Target::RestrictNamespace(identity)
            }
        }
        Some(table) => {
            let table = ConnectorTableIdentity {
                catalog_name,
                namespace: namespace.into(),
                table: table.into(),
            };
            if matches!(command, CatalogSqlCommand::DropTable { .. }) {
                Target::PrivateTable(table)
            } else {
                if is_private_mv_table_name(&table.table) {
                    return Err("Cannot transfer a materialized view storage table"
                        .to_owned()
                        .into());
                }
                let operation = match command {
                    CatalogSqlCommand::RegisterTable {
                        table_location,
                        metadata_file_name,
                        metadata_location,
                        ..
                    } => Mutation::RegisterTable {
                        table,
                        table_location: table_location.clone(),
                        metadata_file_name: metadata_file_name.clone(),
                        metadata_location: metadata_location.clone(),
                    },
                    CatalogSqlCommand::UnregisterTable { .. } => {
                        Mutation::UnregisterTable { table }
                    }
                    CatalogSqlCommand::RenameTable {
                        target, if_exists, ..
                    } => {
                        let dest = super::resolver::resolve_table_target(
                            executor,
                            target,
                            request.session().current_catalog(),
                            database,
                        )?;
                        if dest.catalog != catalog || is_private_mv_table_name(&dest.table) {
                            return Err(
                                "Cannot rename across catalogs or into materialized view storage"
                                    .to_owned()
                                    .into(),
                            );
                        }
                        let target = ConnectorTableIdentity {
                            catalog_name: table.catalog_name.clone(),
                            namespace: dest.namespace.into(),
                            table: dest.table.into(),
                        };
                        Mutation::RenameTable {
                            table,
                            target,
                            if_exists: *if_exists,
                        }
                    }
                    _ => unreachable!("only catalog table commands have a table target"),
                };
                Target::TableHandoff(Box::new(operation))
            }
        }
    };
    let restrictive = matches!(target, Target::RestrictNamespace(_));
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
        connector_io: restrictive.then(|| connector_io.clone()),
        metadata_cpu: None,
        io: None,
        future: None,
        outcome: None,
        progress_failure: None,
        health: None,
        effects: Arc::default(),
    })))))
}

type Business = Pin<Box<dyn Future<Output = Result<(), CommandError>> + Send>>;

#[derive(Debug, Default)]
struct MetadataCpuWake(futures::task::AtomicWaker);

impl StatusIntakeWake for MetadataCpuWake {
    fn wake(&self) {
        self.0.wake();
    }
}

struct MetadataCpu {
    wake: Arc<MetadataCpuWake>,
    port: Arc<dyn ConnectorMetadataCpuPort>,
}

struct State {
    command: CommandContext,
    input: Option<Input>,
    connector_io: Option<ConnectorBlockingIoSupervisor>,
    metadata_cpu: Option<MetadataCpu>,
    io: Option<Arc<MetadataIoAdmission>>,
    future: Option<Business>,
    outcome: Option<Result<(), CommandError>>,
    progress_failure: Option<QueryServiceError>,
    health: Option<StatementBackendHealthFailure>,
    effects: Arc<Mutex<Effects>>,
}

struct Action(Option<State>);
struct Residual(State);

fn work_error(error: StatementError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
}

fn health(cause: SharedFailureCause) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        "Iceberg catalog publication original exit is unproven",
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
        if let Some(cpu) = &self.metadata_cpu {
            cpu.wake.0.register(cx.waker());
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
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.poll_body(cx);
        if self.future.is_some() {
            return Poll::Pending;
        }
        if self
            .effects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .connector_exit_unproven()
        {
            return Poll::Ready(Err(health(SharedFailureCause::new(
                StatementError::Conflict,
            ))));
        }
        if let Some(cpu) = &self.metadata_cpu {
            std::task::ready!(cpu.port.poll_closed(cx)).map_err(|cause| {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "Iceberg DROP metadata CPU exit is unproven",
                    Arc::new(cause),
                )
            })?;
            self.metadata_cpu = None;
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
            .ok_or_else(|| work_error(StatementError::NotReady))?;
        if !work.same_statement(self.command.scope()) {
            return Poll::Ready(Err(work_error(StatementError::Conflict)));
        }
        if self.io.is_none() {
            let dependencies = self
                .input
                .as_ref()
                .unwrap()
                .lease
                .initial_dependencies()
                .map_err(command_error_from_connector)
                .map_err(product_command_service_error)?;
            self.io = Some(
                MetadataIoAdmission::for_original_source(work, dependencies).map_err(work_error)?,
            );
        }
        let io = self.io.as_ref().unwrap();
        if !io.poll_progress(work, cx).map_err(work_error)? {
            return Poll::Pending;
        }
        let input = self
            .input
            .take()
            .expect("one Iceberg catalog publication input");
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &input.pin,
            self.command
                .connector_context()
                .clone()
                .with_io_admission(io.clone()),
        )
        .map_err(command_error_from_connector)
        .map_err(product_command_service_error)?;
        if let Target::RestrictNamespace(namespace) = &input.target {
            let original = restrict::original_request(
                &input.lease,
                namespace.clone(),
                input.if_exists,
                context,
            );
            if let Err(error) = input.lease.admit_request(&original) {
                self.outcome = Some(Err(command_error_from_connector(error)));
                return Poll::Ready(Ok(()));
            }
            let blocking = self
                .connector_io
                .take()
                .expect("restrictive DROP CPU author");
            let scope = self.command.scope();
            let window = self
                .command
                .result_window_alias()
                .ok_or_else(|| work_error(StatementError::NotReady))?;
            let wake = Arc::new(MetadataCpuWake::default());
            let cpu = blocking
                .connector_creator_cpu()
                .and_then(|cpu| {
                    cpu.planning_metadata_cpu_port(
                        scope,
                        window,
                        &input.pin,
                        input.cancellation.clone(),
                        blocking.runtime().clone(),
                        wake.clone(),
                    )
                })
                .map_err(work_error)?;
            self.metadata_cpu = Some(MetadataCpu {
                wake,
                port: cpu.clone(),
            });
            let effects = self.effects.clone();
            self.future = Some(Box::pin(async move {
                restrict::run(input.pin, input.lease, original, cpu, &effects).await
            }));
            return Poll::Ready(Ok(()));
        }
        let effects = self.effects.clone();
        self.future = Some(Box::pin(async move { run(input, context, effects).await }));
        Poll::Ready(Ok(()))
    }
}

impl GovernedStatementAction for Action {
    fn external_effect_disposition(&self) -> Option<Effect> {
        self.0.as_ref().and_then(State::disposition)
    }

    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        let state = self.0.as_ref()?;
        state
            .health
            .clone()
            .or_else(|| state.io.as_ref().and_then(|io| io.health_failure()))
            .or_else(|| {
                state
                    .metadata_cpu
                    .as_ref()
                    .and_then(|cpu| cpu.port.local_failure())
                    .map(|cause| {
                        StatementBackendHealthFailure::actual_exit_unproven(
                            "Iceberg DROP metadata CPU exit is unproven",
                            cause,
                        )
                    })
            })
    }

    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let state = self
            .0
            .as_mut()
            .expect("same Iceberg catalog publication action");
        std::task::ready!(state.start(owner, cx))?;
        if let Some(Err(error)) = &state.outcome {
            owner
                .query_cancellation()
                .fail(&product_command_service_error(error.clone()));
        } else if let Some(error) = &state.progress_failure {
            owner.query_cancellation().fail(error);
        }
        if let Err(failure) = std::task::ready!(state.poll_close(cx)) {
            state.health = Some(failure);
            return Poll::Pending;
        }
        let result = state
            .outcome
            .take()
            .expect("terminal Iceberg catalog publication business result");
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
    ) -> Result<(), StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(health(SharedFailureCause::new(StatementError::Conflict)));
        }
        if let Some(state) = self.0.take() {
            *target = Some(Box::new(Residual(state)));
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
        self.0
            .poll_close(cx)
            .map_ok(|()| ResidualDisposition::Retired)
    }
}
