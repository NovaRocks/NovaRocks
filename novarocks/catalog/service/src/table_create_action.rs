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

//! Typed CREATE TABLE and SET PROPERTIES preparation under the admitted statement.

use crate::{like_source_read::LikeSourceRead, table_exists_source::TableExistsSource};
use crate::{
    table_mutation_action::{self, AlterTableMvGuard, PreparedTableMutationInput},
    table_property_computation::{
        LikeColumnsCpuInput, PreparedTrinoTableLike, TrinoTablePropertyCpuInput,
        TrinoTablePropertyOutput, TrinoTablePropertySyntax,
    },
};
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{
        CatalogTablePropertyBinding, CatalogTableReadBinding, CommandContext,
        StatementBackendHealthFailure, StatementExternalEffectDisposition,
    },
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue, StatementCommandCompletion,
    },
    sql::{
        dml_admission::DmlAdmissionError, lower_object_name, trino_admission::unsupported_statement,
    },
};
use novarocks_query::{
    cancellation::QueryCancellationView,
    command_result::{internal_error, product_command_service_error},
    service::{
        catalog_properties::{PropertyStatement, TablePropertyInput},
        compiler::CoordinatorQueryCompiler,
    },
    session_error::QueryServiceError,
    session_outcome::{cancellation_error, governed_cancellation_error},
};
use novarocks_query::{
    internal_result_cpu::InternalResultCpu, io_admission::MetadataIoAdmission,
    planning_cpu::CoordinatorPlanningCpuSource,
};
use novarocks_sql::{compiler::SqlCompileControl, semantic::ObjectName};
use novarocks_sql_parser::ast::{StatementSaveMode, TrinoCreateTable};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use novarocks_access_control::{AccessResult, CatalogAction, StatementAccess, TableName};
use novarocks_connector_types::ConnectorTableIdentity;

/// Resolve the target probe before opening any LIKE source or preparing a write.
pub fn should_create(
    source: &str,
    node: &TrinoCreateTable,
    table: &ConnectorTableIdentity,
    exists: bool,
) -> Result<bool, QueryServiceError> {
    if !exists || node.save_mode == StatementSaveMode::Replace {
        return Ok(true);
    }
    if node.save_mode == StatementSaveMode::Ignore {
        return Ok(false);
    }
    Err(QueryServiceError::from_user_error(
        DmlAdmissionError::TableAlreadyExists.to_user_error(
            source,
            node.span,
            format!(
                "Table '{}.{}.{}' already exists",
                table.catalog_name.as_str(),
                table.namespace,
                table.table
            ),
        ),
    ))
}

pub async fn authorize_create(
    access: &StatementAccess,
    target: &ConnectorTableIdentity,
    like: Option<(&ConnectorTableIdentity, &arrow::datatypes::Schema)>,
) -> AccessResult {
    let name = |table: &ConnectorTableIdentity| {
        TableName::new(table.namespace.as_ref(), table.table.as_ref())
    };
    if let Some((source, schema)) = like {
        authorize_like(access, source, schema, false).await?;
    }
    access
        .check_catalog(
            target.catalog_name.as_str(),
            CatalogAction::CreateTable(name(target)),
        )
        .await
}

async fn authorize_like(
    access: &StatementAccess,
    source: &ConnectorTableIdentity,
    schema: &arrow::datatypes::Schema,
    properties: bool,
) -> AccessResult {
    let name = || TableName::new(source.namespace.as_ref(), source.table.as_ref());
    access
        .check_select_from_columns(
            source.catalog_name.as_str(),
            name(),
            None,
            schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect(),
        )
        .await?;
    if properties {
        access
            .check_catalog(
                source.catalog_name.as_str(),
                CatalogAction::ShowCreateTable(name()),
            )
            .await?;
    }
    Ok(())
}

enum Prepared {
    Table(PreparedTableMutationInput),
    Trino(TrinoTablePropertyOutput),
}
type Preparation = Pin<
    Box<
        dyn Future<
                Output = Result<Result<Prepared, QueryServiceError>, StatementBackendHealthFailure>,
            > + Send,
    >,
>;

struct Tail {
    cpu: Arc<CoordinatorPlanningCpuSource>,
    preparation: Option<Preparation>,
    prepared: Option<Result<Prepared, QueryServiceError>>,
    read: Option<LikeSourceRead>,
    inner: Option<Box<dyn GovernedStatementAction>>,
    residual: Option<Box<dyn GovernedStatementResidual>>,
    health: Option<StatementBackendHealthFailure>,
}
impl Tail {
    fn health(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.cpu.local_health_failure())
            .or_else(|| {
                self.read
                    .as_ref()
                    .and_then(LikeSourceRead::local_health_failure)
            })
            .or_else(|| {
                self.inner
                    .as_ref()
                    .and_then(|inner| inner.local_health_failure())
            })
    }
    fn poll_turn(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(future) = self.preparation.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(result)) => self.prepared = Some(result),
                Poll::Ready(Err(health)) => self.health = Some(health),
            }
            // receive() already consumed the original completion and retired
            // this job after actual exit. Keep the same Source open for the
            // next finite CPU phase; poll_closed permanently seals it.
            drop(self.preparation.take());
        }
        if self.health().is_some() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
    fn poll_preparation_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(read) = self.read.as_mut() {
            std::task::ready!(read.poll_close(cx));
        }
        self.poll_cpu_closed(cx)
    }
    fn poll_cpu_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        std::task::ready!(self.poll_turn(cx));
        match self.cpu.poll_closed(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(health)) => {
                self.health = Some(health);
                Poll::Pending
            }
            Poll::Ready(Ok(())) => Poll::Ready(()),
        }
    }
}
impl GovernedStatementResidual for Tail {
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        if let Some(health) = self.health() {
            return Poll::Ready(Err(health));
        }
        let closed = self.poll_preparation_closed(cx);
        if let Some(health) = self.health() {
            return Poll::Ready(Err(health));
        }
        std::task::ready!(closed);
        match self.residual.as_mut() {
            Some(residual) => residual.poll_retirement(cx),
            None => Poll::Ready(Ok(ResidualDisposition::Retired)),
        }
    }
}

enum Phase {
    Start,
    Probe,
    TrinoProperties,
    NoOp,
    Read,
    Properties,
}
struct Action {
    source: Arc<str>,
    pending: Option<TablePropertyInput>,
    target: Option<CatalogTableReadBinding>,
    exists: Option<TableExistsSource>,
    continued_io: Option<Arc<MetadataIoAdmission>>,
    trino_like: Option<Box<PreparedTrinoTableLike>>,
    access: StatementAccess,
    create_target: Option<ConnectorTableIdentity>,
    compiler: CoordinatorQueryCompiler,
    interpreter: Arc<RequiredConstantInterpreter>,
    catalog: crate::command::CatalogCommandExecutor,
    alter_mv_guard: AlterTableMvGuard,
    context: RequestContext,
    command: Option<CommandContext>,
    control: SqlCompileControl,
    cpu: InternalResultCpu,
    cancellation: QueryCancellationView,
    phase: Phase,
    tail: Option<Box<Tail>>,
    error: Option<QueryServiceError>,
    delivered: bool,
}
impl Action {
    fn start_trino_properties(
        &mut self,
        owner: &GovernedActionContext<'_>,
        binding: CatalogTablePropertyBinding,
        replacement: Option<novarocks_connector_api::connector::ConnectorReplacementTarget>,
    ) -> Result<(), QueryServiceError> {
        let syntax = match self.pending.take().expect("one typed table property input") {
            TablePropertyInput::TrinoCreate(statement) => {
                TrinoTablePropertySyntax::Create(statement)
            }
            TablePropertyInput::TrinoSet { properties, .. } => {
                TrinoTablePropertySyntax::Set(properties)
            }
        };
        let window = owner
            .result_window_alias()
            .ok_or_else(|| internal_error("table properties have no original result window"))?;
        self.create_target =
            matches!(&syntax, TrinoTablePropertySyntax::Create(_)).then(|| binding.table().clone());
        let input = TrinoTablePropertyCpuInput {
            replacement,
            source: self.source.clone(),
            syntax,
            binding,
            command: self
                .command
                .as_ref()
                .expect("original table command")
                .clone(),
            context: self.compiler.property_cpu_context(
                self.context.session().current_database().to_owned(),
                self.context.execution().sql_semantics().clone(),
                self.interpreter.clone(),
                self.control.clone(),
                owner.scope().clone(),
                window,
            ),
        };
        let tail = self.tail.as_mut().expect("original table residual");
        let cpu = tail.cpu.clone();
        assert!(tail.preparation.is_none() && tail.prepared.is_none());
        let access = self.access.clone();
        let target = self.create_target.clone();
        let cancellation = self.cancellation.clone();
        tail.preparation = Some(Box::pin(async move {
            let output = cpu.evaluate(move || input.run()).await?;
            if let (Some(target), Ok(TrinoTablePropertyOutput::Mutation(_))) = (target, &output) {
                let result = tokio::select! {
                    biased;
                    reason = cancellation.cancelled() => Err(cancellation_error(reason)),
                    checked = authorize_create(&access, &target, None) => checked.map_err(QueryServiceError::from),
                };
                if let Err(error) = result {
                    return Ok(Err(error));
                }
            }
            Ok(output.map(Prepared::Trino))
        }));
        self.phase = Phase::TrinoProperties;
        Ok(())
    }

    fn start_like(&mut self, source: &ObjectName) -> Result<(), QueryServiceError> {
        let binding = self
            .catalog
            .acquire_table_read_binding(source, &self.context)
            .map_err(product_command_service_error)?;
        let read = LikeSourceRead::try_new(
            binding,
            self.command
                .as_ref()
                .expect("original table command")
                .clone(),
            self.continued_io.take(),
            self.cpu.clone(),
            self.cancellation.clone(),
            self.compiler.connector_runtime().clone(),
        )?;
        self.tail.as_mut().expect("original table residual").read = Some(read);
        self.phase = Phase::Read;
        Ok(())
    }

    fn start_probe(&mut self, name: ObjectName, replace: bool) -> Result<(), QueryServiceError> {
        let target = self
            .catalog
            .acquire_table_read_binding(&name, &self.context)
            .map_err(product_command_service_error)?;
        let source =
            CatalogTableReadBinding::try_new(target.table().clone(), target.planning().clone())
                .map_err(product_command_service_error)?;
        self.exists = Some(
            TableExistsSource::try_new(
                source,
                self.command
                    .as_ref()
                    .expect("original table command")
                    .clone(),
                self.cancellation.clone(),
            )?
            .for_replacement(replace),
        );
        self.target = Some(target);
        self.phase = Phase::Probe;
        Ok(())
    }

    fn poll_probe(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<crate::table_exists_source::TableObservation, QueryServiceError>> {
        let probe = self.exists.as_mut().expect("original target probe");
        let result = std::task::ready!(probe.poll_result(owner, cx));
        if result.as_ref().is_ok_and(|target| {
            !target.exists()
                || matches!(
                    target,
                    crate::table_exists_source::TableObservation::Replace(_)
                )
        }) {
            self.continued_io = Some(
                probe
                    .take_completed_io()
                    .expect("successful target probe source"),
            );
        }
        self.exists.take();
        Poll::Ready(result)
    }

    fn advance(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        loop {
            match self.phase {
                Phase::Start => match self.pending.as_ref().expect("one table input") {
                    TablePropertyInput::TrinoCreate(node) => {
                        self.start_probe(
                            lower_object_name(&node.name),
                            node.save_mode == StatementSaveMode::Replace,
                        )?;
                    }
                    TablePropertyInput::TrinoSet { name, .. } => {
                        let binding = self
                            .catalog
                            .acquire_table_property_binding(&lower_object_name(name), &self.context)
                            .map_err(product_command_service_error)?;
                        self.start_trino_properties(owner, binding, None)?;
                    }
                },
                Phase::Probe => {
                    let original = std::task::ready!(self.poll_probe(owner, cx))?;
                    let Some(TablePropertyInput::TrinoCreate(node)) = self.pending.as_ref() else {
                        unreachable!("same CREATE TABLE for the original target");
                    };
                    let target = self.target.take().expect("original table target");
                    if !should_create(&self.source, node, target.table(), original.exists())? {
                        self.phase = Phase::NoOp;
                        return Poll::Ready(Ok(()));
                    }
                    let (table, pin) = target.into_parts();
                    let binding = CatalogTablePropertyBinding::try_new(table, pin)
                        .map_err(product_command_service_error)?;
                    self.start_trino_properties(owner, binding, original.into_replacement())?;
                }
                Phase::NoOp => return Poll::Ready(Ok(())),
                Phase::TrinoProperties => {
                    let tail = self.tail.as_mut().expect("original table residual");
                    std::task::ready!(tail.poll_turn(cx));
                    let result = tail.prepared.take().expect("typed table property result")?;
                    let Prepared::Trino(result) = result else {
                        unreachable!("same typed table property CPU case");
                    };
                    match result {
                        TrinoTablePropertyOutput::Mutation(input) => {
                            tail.prepared = Some(Ok(Prepared::Table(input)));
                            self.phase = Phase::Properties;
                        }
                        TrinoTablePropertyOutput::Like(input) => {
                            if let Some(read) = tail.read.as_mut() {
                                self.continued_io =
                                    Some(read.take_completed_io().ok_or_else(|| {
                                        internal_error(
                                            "LIKE read lost its original I/O continuation",
                                        )
                                    })?);
                            }
                            self.start_like(&input.next().table)?;
                            self.trino_like = Some(input);
                        }
                    }
                }
                Phase::Read => {
                    let tail = self.tail.as_mut().expect("same table residual");
                    let metadata = std::task::ready!(
                        tail.read
                            .as_mut()
                            .expect("original LIKE read")
                            .poll_read(owner, cx)
                    )?;
                    let table = self.trino_like.take().expect("original typed LIKE input");
                    let include = table.next().including_properties;
                    let target = self
                        .create_target
                        .clone()
                        .expect("CREATE TABLE LIKE target");
                    if include && target.catalog_name != metadata.identity.catalog_name {
                        return Poll::Ready(Err(unsupported_statement(
                            &self.source,
                            novarocks_sql_parser::SYNTHETIC,
                            "LIKE INCLUDING PROPERTIES across catalogs",
                        )));
                    }
                    let planning = tail
                        .read
                        .as_ref()
                        .expect("original LIKE read")
                        .planning()
                        .clone();
                    let command = self
                        .command
                        .as_ref()
                        .expect("original table command")
                        .clone();
                    let input = LikeColumnsCpuInput {
                        metadata,
                        control: self.control.clone(),
                    };
                    let cpu = tail.cpu.clone();
                    let access = self.access.clone();
                    let cancellation = self.cancellation.clone();
                    tail.preparation = Some(Box::pin(async move {
                        let result = tokio::select! {
                            biased;
                            reason = cancellation.cancelled()=>Err(cancellation_error(reason)),
                            checked=authorize_like(&access,&input.metadata.identity,input.metadata.schema(),include)=>checked.map_err(QueryServiceError::from),
                        };
                        if let Err(error) = result {
                            return Ok(Err(error));
                        }
                        let output=cpu.evaluate(move || {
                            let inherited=if include {
                                let context=novarocks_query::preparation::request::context_for_planning_pin_typed(
                                    &planning,command.connector_context().clone()
                                ).map_err(crate::like_source_read::connector)?;
                                planning.binding().metadata().table_definition_properties(&input.metadata,&context)
                                    .map_err(crate::like_source_read::connector)?
                            } else {
                                Vec::new()
                            };
                            table.append(input.run()?,inherited)
                        }).await?;
                        if let Ok(TrinoTablePropertyOutput::Mutation(_)) = &output {
                            let result = tokio::select! {
                                biased;
                                reason=cancellation.cancelled()=>Err(cancellation_error(reason)),
                                checked=authorize_create(&access,&target,None)=>checked.map_err(QueryServiceError::from),
                            };
                            if let Err(error) = result {
                                return Ok(Err(error));
                            }
                        }
                        Ok(output.map(Prepared::Trino))
                    }));
                    self.phase = Phase::TrinoProperties;
                }
                Phase::Properties => {
                    let tail = self.tail.as_mut().expect("same table residual");
                    std::task::ready!(tail.poll_cpu_closed(cx));
                    let prepared = tail.prepared.take().expect("original table CPU response")?;
                    let Prepared::Table(prepared) = prepared else {
                        unreachable!("same finite table CPU case")
                    };
                    let continued_io = match tail.read.as_mut() {
                        Some(read) => Some(read.take_completed_io().ok_or_else(|| {
                            internal_error("LIKE read lost its original I/O continuation")
                        })?),
                        None => self.continued_io.take(),
                    };
                    let inner = table_mutation_action::prepare(
                        prepared,
                        continued_io,
                        self.command.take().expect("one original table command"),
                        self.cpu.clone(),
                        self.cancellation.clone(),
                        self.compiler.connector_runtime().clone(),
                        &self.alter_mv_guard,
                    )
                    .map_err(product_command_service_error)?;
                    tail.inner = Some(inner);
                    return Poll::Ready(Ok(()));
                }
            }
        }
    }
}
impl GovernedStatementAction for Action {
    fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        self.tail
            .as_ref()
            .and_then(|tail| tail.inner.as_ref())
            .and_then(|inner| inner.external_effect_disposition())
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.exists
            .as_ref()
            .and_then(TableExistsSource::local_health_failure)
            .or_else(|| self.tail.as_ref().and_then(|tail| tail.health()))
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if !self.delivered {
            return Ok(());
        }
        if target.is_some() {
            return Err(StatementBackendHealthFailure::actual_exit_unproven(
                "table preparation residual receiver is occupied",
                Arc::new(StatementError::Conflict),
            ));
        }
        let tail = self.tail.as_mut().expect("same original table residual");
        if let Some(inner) = tail.inner.as_mut() {
            inner.handoff_residual_in(&mut tail.residual)?;
        }
        *target = Some(self.tail.take().expect("same original table residual"));
        Ok(())
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        if let Some(inner) = self
            .tail
            .as_mut()
            .expect("same table residual")
            .inner
            .as_mut()
        {
            let result = inner.poll_action(owner, cx);
            self.delivered |= result.is_ready();
            return result;
        }
        if let Some(reason) = owner.cancellation().reason() {
            self.error
                .get_or_insert_with(|| governed_cancellation_error(reason));
        }
        if self.error.is_none() {
            match self.advance(owner, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => self.error = Some(error),
                Poll::Ready(Ok(())) if matches!(self.phase, Phase::NoOp) => {
                    let tail = self.tail.as_mut().expect("original table residual");
                    std::task::ready!(tail.poll_preparation_closed(cx));
                    self.delivered = true;
                    return Poll::Ready(Ok(StatementActionValue::Ok(
                        StatementCommandCompletion::empty(),
                    )));
                }
                Poll::Ready(Ok(())) => {
                    let result = self
                        .tail
                        .as_mut()
                        .expect("same table residual")
                        .inner
                        .as_mut()
                        .expect("prepared original action")
                        .poll_action(owner, cx);
                    self.delivered |= result.is_ready();
                    return result;
                }
            }
        }
        if self.exists.is_some() {
            let _ = std::task::ready!(self.poll_probe(owner, cx));
        }
        std::task::ready!(
            self.tail
                .as_mut()
                .expect("same table residual")
                .poll_preparation_closed(cx)
        );
        self.delivered = true;
        Poll::Ready(Err(self
            .error
            .as_ref()
            .expect("selected original table failure")
            .clone()))
    }
}

pub(crate) fn prepare(
    catalog: crate::command::CatalogCommandExecutor,
    pending: TablePropertyInput,
    access: StatementAccess,
    input: PropertyStatement<'_>,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let PropertyStatement {
        compiler,
        interpreter,
        source,
        context,
        command,
        deadline,
        cancellation,
    } = input;
    let cpu = compiler.table_metadata_cpu().map_err(|error| {
        QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
            error,
        ))
    })?;
    let action = Action {
        source,
        pending: Some(pending),
        target: None,
        exists: None,
        continued_io: None,
        trino_like: None,
        access,
        create_target: None,
        compiler: compiler.clone(),
        interpreter,
        alter_mv_guard: AlterTableMvGuard::new(catalog.protection.clone()),
        catalog,
        context,
        command: Some(command),
        control: SqlCompileControl::new(
            deadline,
            sql_cancellation_observation(cancellation.clone()),
        ),
        cpu,
        cancellation,
        phase: Phase::Start,
        tail: Some(Box::new(Tail {
            cpu: compiler.new_planning_cpu_source(),
            preparation: None,
            prepared: None,
            read: None,
            inner: None,
            residual: None,
            health: None,
        })),
        error: None,
        delivered: false,
    };
    Ok(Box::new(action))
}
use novarocks_query::preparation::planning::sql_cancellation_observation;

use novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter;
