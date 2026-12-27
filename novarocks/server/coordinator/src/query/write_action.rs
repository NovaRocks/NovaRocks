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

//! Governed write execution over the original statement-family authors.
//! Publication never runs inside a blocking worker.

use super::statement_computation::{StatementComputation, StatementTail};
use super::statement_publication::StatementPublication;
use super::*;
use crate::dml::attempt::DmlPublicationAttempt;
use crate::query_execution::{
    compiler::PreparedDmlWriteAssembly,
    completion_facts::CoordinatorCompletionCustody,
    internal_consumer::write::ReadyWriteComputation,
    logical_execution::InitialComputationReservation,
    maintenance::io_admission::MetadataIoAdmission,
    write_session::{ConnectorWriteSession, WriteBeginReceiving},
};
use novarocks_connector_api::connector::{
    ConnectorMetadataCleanupResponsibility, ConnectorRequestContext, ExternalMutationEffect,
    ExternalMutationFinalization,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LakePublicationDisposition};
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::statement_error::StatementError;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
};
use std::{
    sync::Mutex,
    task::{Context, Poll},
};

/// Protocol completion nature selected by the original typed statement family.
/// It does not change the domain's received row count or publication outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WriteCompletion {
    Counted,
    Empty,
}

/// Internal statement-family authors provide preparation and compilation;
/// the shared action retains the original governed execution policy.
pub(crate) trait WriteStatementFamily: Send + Sync + 'static {
    type Input: Send + Sync + 'static;
    type Prepared: Send + Sync + 'static;

    fn completion(input: &Self::Input) -> WriteCompletion;

    fn prepare(
        input: Arc<Self::Input>,
    ) -> impl Future<Output = Result<Arc<Self::Prepared>, crate::dml::error::DmlExecutionError>> + Send;

    fn compile(
        prepared: Arc<Self::Prepared>,
        source: Arc<CoordinatorCompletionCustody>,
        options: QueryOptions,
    ) -> impl Future<Output = Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError>>
    + Send;
}

pub(crate) struct WriteStatementStart<P: WriteStatementFamily> {
    pub(crate) kernel: crate::query_execution::kernels::DmlExecutionKernel,
    pub(crate) root: StatementContext,
    pub(crate) io: Arc<MetadataIoAdmission>,
    pub(crate) initial: InitialComputationReservation,
    pub(crate) credentials:
        Arc<crate::query_execution::logical_execution::InitialComputationCredentials>,
    pub(crate) input: Arc<P::Input>,
    pub(crate) context: ConnectorRequestContext,
    pub(crate) session_receiving: Arc<Mutex<Option<Arc<ConnectorWriteSession>>>>,
    pub(crate) begin_receiving: Arc<WriteBeginReceiving>,
    pub(crate) sql: String,
    pub(crate) query_options: QueryOptions,
    pub(crate) attempt: DmlPublicationAttempt,
    pub(crate) workers: Arc<novarocks_query::statement_workers::StatementWorkers>,
    pub(crate) launcher: Arc<dyn LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) observation:
        Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

type Preparation<P> = Pin<
    Box<
        dyn Future<
                Output = Result<
                    Arc<<P as WriteStatementFamily>::Prepared>,
                    crate::dml::error::DmlExecutionError,
                >,
            > + Send,
    >,
>;
type Compilation = Pin<
    Box<
        dyn Future<Output = Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError>>
            + Send,
    >,
>;
type ConnectorClose =
    Pin<Box<dyn Future<Output = Result<(), StatementBackendHealthFailure>> + Send>>;
use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteNeededReady, ConnectorWritePublicationCompletion,
};
pub(super) type WriteOutcome = Result<ConnectorWritePublicationCompletion, ConnectorError>;

async fn close_original(
    source: Arc<CoordinatorCompletionCustody>,
) -> Result<(), StatementBackendHealthFailure> {
    source.close().await
}

pub(crate) fn prepare<P: WriteStatementFamily>(
    start: WriteStatementStart<P>,
) -> Box<dyn GovernedStatementAction> {
    let WriteStatementStart {
        kernel,
        root,
        io,
        initial,
        credentials,
        input,
        context,
        session_receiving,
        begin_receiving,
        sql,
        query_options,
        attempt,
        workers,
        launcher,
        #[cfg(novarocks_dev_controls)]
        observation,
    } = start;
    let completion = P::completion(&input);
    let computation = StatementComputation::new(
        root.clone(),
        initial,
        workers,
        launcher,
        #[cfg(novarocks_dev_controls)]
        observation.clone(),
    );
    Box::new(WriteStatementAction::<P> {
        #[cfg(novarocks_dev_controls)]
        finish_observer: observation,
        kernel,
        root,
        io: Some(io),
        _credentials: credentials,
        input: Some(input),
        context: Some(context),
        session_receiving,
        begin_receiving,
        preparation: None,
        preparation_result: None,
        prepared: None,
        compilation: None,
        assembly: None,
        compilation_error: None,
        connector: CoordinatorCompletionCustody::new(),
        connector_close: None,
        connector_closed: false,
        pre_stage_io_closed: false,
        computation,
        assembly_installed: false,
        backend_tail: None,
        ready: None,
        publication: Some(StatementPublication::new(attempt)),
        sql,
        query_options,
        selected: None,
        affected_rows: None,
        completion,
        close_failure: None,
    })
}

struct WriteStatementAction<P: WriteStatementFamily> {
    #[cfg(novarocks_dev_controls)]
    finish_observer: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
    kernel: crate::query_execution::kernels::DmlExecutionKernel,
    root: StatementContext,
    io: Option<Arc<MetadataIoAdmission>>,
    _credentials: Arc<crate::query_execution::logical_execution::InitialComputationCredentials>,
    input: Option<Arc<P::Input>>,
    context: Option<ConnectorRequestContext>,
    session_receiving: Arc<Mutex<Option<Arc<ConnectorWriteSession>>>>,
    begin_receiving: Arc<WriteBeginReceiving>,
    preparation: Option<Preparation<P>>,
    preparation_result: Option<Result<Arc<P::Prepared>, crate::dml::error::DmlExecutionError>>,
    prepared: Option<Arc<P::Prepared>>,
    compilation: Option<Compilation>,
    assembly: Option<PreparedDmlWriteAssembly>,
    compilation_error: Option<crate::dml::error::DmlExecutionError>,
    connector: Arc<CoordinatorCompletionCustody>,
    connector_close: Option<ConnectorClose>,
    connector_closed: bool,
    pre_stage_io_closed: bool,
    computation: StatementComputation<PreparedDmlWriteAssembly>,
    assembly_installed: bool,
    backend_tail: Option<StatementTail>,
    ready: Option<ReadyWriteComputation>,
    publication: Option<StatementPublication>,
    sql: String,
    query_options: QueryOptions,
    selected: Option<Result<(), QueryServiceError>>,
    affected_rows: Option<u64>,
    completion: WriteCompletion,
    close_failure: Option<StatementBackendHealthFailure>,
}

impl<P: WriteStatementFamily> WriteStatementAction<P> {
    fn poll_computation(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.backend_tail.is_some() {
            return Poll::Ready(Ok(()));
        }
        if !self.assembly_installed {
            let root_owner = owner
                .execution_owner_slot()
                .as_ref()
                .ok_or_else(|| internal_error("write statement lost its original Root owner"))?;
            match self
                .computation
                .poll_admit(self.io.as_ref().unwrap(), root_owner, cx)
            {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result?,
            }
            if let Some(reason) = owner.query_cancellation().reason() {
                return Poll::Ready(Err(cancellation_error(reason)));
            }
            self.computation
                .install_assembly(self.assembly.take().ok_or_else(|| {
                    internal_error("write statement has no original frozen assembly")
                })?)?;
            self.assembly_installed = true;
        }
        if self.ready.is_none() {
            match self.computation.poll_ready(
                &self.kernel.write_runtime().map_err(internal_error)?.0,
                self.io.as_ref().unwrap(),
                owner,
                cx,
            ) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result?,
            }
            self.ready = self.computation.take_ready();
            if self.ready.is_none() {
                return Poll::Ready(Err(internal_error(
                    "write statement has no actual ready result",
                )));
            }
        }
        match self.computation.poll_ready_local_exit(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(health)) => {
                self.close_failure = Some(health);
                return Poll::Pending;
            }
            Poll::Ready(Ok(())) => {}
        }
        let session = self.session();
        let ready = self.ready.as_ref();
        match self
            .computation
            .transfer_tail_then(&mut self.backend_tail, || {
                let session =
                    session.ok_or_else(|| internal_error("write Ready has no original session"))?;
                let ready = ready
                    .ok_or_else(|| internal_error("write statement has no actual Ready write"))?;
                if !Arc::ptr_eq(&ready.session, &session) || !ready.accepted.belongs_to(&session) {
                    return Err(internal_error("write Ready replaced the original session"));
                }
                session.freeze_received_row_count().map_err(|error| {
                    QueryServiceError::from_failure_cause(
                        novarocks_failure_types::SharedFailureCause::new(error),
                    )
                })
            }) {
            Ok(rows) => self.affected_rows = Some(rows?),
            Err(health) => {
                self.close_failure = Some(health);
                return Poll::Pending;
            }
        }
        Poll::Ready(Ok(()))
    }
    fn session(&self) -> Option<Arc<ConnectorWriteSession>> {
        self.session_receiving
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
    fn fail(&mut self, error: QueryServiceError) {
        if self.selected.is_none() {
            self.selected = Some(Err(error));
        }
    }
    fn poll_source(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        let cancellation = owner.query_cancellation();
        let root_owner = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| internal_error("write statement lost its original Root owner"))?;
        if !root_owner.same_statement(&self.root) {
            return Poll::Ready(Err(internal_error(
                "write statement has a foreign original Root",
            )));
        }
        let io = self.io.as_ref().expect("same original IO source");
        match io.poll_progress(root_owner, cx) {
            Ok(false) => return Poll::Pending,
            Ok(true) => {}
            Err(error) => self.fail(internal_error(error.to_string())),
        }
        if self.preparation.is_none()
            && self.preparation_result.is_none()
            && self.prepared.is_none()
            && self.selected.is_none()
        {
            if let Some(reason) = cancellation.reason() {
                self.fail(cancellation_error(reason));
            } else {
                self.preparation = Some(Box::pin(P::prepare(Arc::clone(
                    self.input.as_ref().expect("original preparation input"),
                ))));
            }
        }
        if let Some(future) = self.preparation.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => self.preparation_result = Some(result),
            }
            drop(self.preparation.take());
        }
        if let Some(result) = self.preparation_result.take() {
            match result {
                Ok(prepared) => self.prepared = Some(prepared),
                Err(error) => self.fail(routed_execution_service_error(
                    dml_result::<()>(Err(error.into_dml_error(Some(&self.sql)))).unwrap_err(),
                )),
            }
        }
        if let Some(prepared) = self.prepared.as_ref()
            && self.assembly.is_none()
            && self.compilation.is_none()
            && !self.connector_closed
            && self.selected.is_none()
        {
            self.compilation = Some(Box::pin(P::compile(
                Arc::clone(prepared),
                Arc::clone(&self.connector),
                self.query_options.clone(),
            )));
        }
        if let Some(future) = self.compilation.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(value)) => self.assembly = Some(value),
                Poll::Ready(Err(error)) => self.compilation_error = Some(error),
            }
            if self.connector.local_health_failure().is_some() {
                return Poll::Pending;
            }
            drop(self.compilation.take());
        }
        if let Some(error) = self.compilation_error.take() {
            self.fail(routed_execution_service_error(
                dml_result::<()>(Err(error.into_dml_error(Some(&self.sql)))).unwrap_err(),
            ));
        }
        if self.preparation.is_none() && !self.connector_closed {
            if self.connector_close.is_none() {
                self.connector_close = Some(Box::pin(close_original(Arc::clone(&self.connector))));
            }
            let future = self.connector_close.as_mut().unwrap();
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(_)) => return Poll::Pending,
                Poll::Ready(Ok(())) => self.connector_closed = true,
            }
            drop(self.connector_close.take());
        }
        if !self.pre_stage_io_closed {
            // Metadata's old physical actions have actually exited before a
            // later manifest extends this Root's dependency union.
            let root_owner = owner.execution_owner_slot().as_ref().unwrap();
            match self.io.as_ref().unwrap().poll_quiescent(root_owner, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => self.pre_stage_io_closed = true,
                Poll::Ready(Err(error)) => {
                    self.pre_stage_io_closed = true;
                    self.fail(internal_error(error.to_string()));
                }
            }
        }
        if self.selected.is_none() {
            match self.poll_computation(owner, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => self.fail(error),
                Poll::Ready(Ok(())) => {}
            }
        }
        if let Some(Err(error)) = &self.selected {
            cancellation.fail(error);
        }
        if self.selected.is_some() && self.ready.is_none() {
            // Refusal retains both actual CPU and observers until
            // their original exits; it cannot authorize an early abort.
            match self.computation.poll_refused_exit(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(health)) => {
                    self.close_failure = Some(health);
                    return Poll::Pending;
                }
                Poll::Ready(Ok(())) => {}
            }
        }
        // Only this original session's Call crosses the publication frontier.
        // Its business result and later physical retirement remain separate.
        if self.publication.as_ref().unwrap().call.is_none()
            && self.selected.is_none()
            && let Some(error) = self
                .backend_tail
                .as_mut()
                .and_then(|tail| tail.poll_supervision_failure(cx))
        {
            self.fail(governed_query_execution_error(error));
        }
        if self.publication.as_ref().unwrap().call.is_none()
            && self.selected.is_none()
            && let Some(reason) = cancellation.reason()
        {
            self.fail(cancellation_error(reason));
        }
        let session = self.session();
        if let Some(Err(error)) = &self.selected {
            cancellation.fail(error);
        }
        let abort = self.selected.is_some();
        if let Some(decision) = cancellation.decision() {
            decision.waiting_for_publication(abort);
        }
        let context = self.context.as_ref().expect("original write context");
        if self
            .publication
            .as_mut()
            .unwrap()
            .poll_settle(session.as_ref(), context, abort, cx)
            .is_pending()
        {
            return Poll::Pending;
        }
        if self.selected.is_none() {
            self.selected = Some(
                self.publication
                    .as_ref()
                    .unwrap()
                    .select(cancellation.reason()),
            );
        }
        if let Some(Err(error)) = &self.selected {
            cancellation.fail(error);
        }
        self.publication.as_mut().unwrap().freeze_terminal()?;
        #[cfg(novarocks_dev_controls)]
        if let (Some(observer), Some(session)) = (self.finish_observer.take(), session.as_ref()) {
            observer.observe_finish_invocations(session.finish_invocations());
        }
        let root_owner = owner.execution_owner_slot().as_ref().unwrap();
        match self.io.as_ref().unwrap().poll_quiescent(root_owner, cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => self.fail(internal_error(e.to_string())),
            Poll::Ready(Ok(())) => {}
        }
        if self.selected.is_none() {
            self.selected = Some(Ok(()));
        }
        Poll::Ready(selected_write_completion(
            self.selected.take().unwrap(),
            self.affected_rows,
            self.completion,
        ))
    }
}

/// Only an already selected business success may expose the original count.
/// A missing count is a contract refusal, never an implicit zero-row success.
pub(super) fn selected_command_completion(
    selected: Result<(), QueryServiceError>,
    affected_rows: Option<u64>,
) -> Result<StatementActionValue, QueryServiceError> {
    selected_write_completion(selected, affected_rows, WriteCompletion::Counted)
}

fn selected_write_completion(
    selected: Result<(), QueryServiceError>,
    affected_rows: Option<u64>,
    completion: WriteCompletion,
) -> Result<StatementActionValue, QueryServiceError> {
    selected?;
    // Control statements still keep and validate their actual domain count;
    // only the original typed family's protocol completion nature differs.
    let rows = affected_rows
        .ok_or_else(|| internal_error("successful write has no original affected-row count"))?;
    Ok(StatementActionValue::Ok(match completion {
        WriteCompletion::Counted => {
            novarocks_query::session_control::StatementCommandCompletion::new(rows)
        }
        WriteCompletion::Empty => {
            novarocks_query::session_control::StatementCommandCompletion::empty()
        }
    }))
}

pub(super) fn disposition(outcome: &WriteOutcome) -> LakePublicationDisposition {
    match outcome {
        Ok(ConnectorWritePublicationCompletion::KnownCommitted { .. }) => {
            LakePublicationDisposition::KnownCommitted
        }
        Ok(ConnectorWritePublicationCompletion::KnownUncommitted { .. }) => {
            LakePublicationDisposition::KnownUncommitted
        }
        Ok(ConnectorWritePublicationCompletion::CommitUnknown { .. }) | Err(_) => {
            LakePublicationDisposition::CommitUnknown
        }
    }
}
/// Keep the originating connector fact and same shared source. A Connector
/// refusal is not a compiler-control result, even when its cause is control.
pub(super) fn publication_failure<E>(error: &E) -> QueryServiceError
where
    E: novarocks_failure_types::FailureProjection
        + std::error::Error
        + Clone
        + Send
        + Sync
        + 'static,
{
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(actual) = source {
        if let Some(cause) = actual.downcast_ref::<novarocks_failure_types::SharedFailureCause>() {
            return QueryServiceError::from_failure_cause(cause.clone());
        }
        source = actual.source();
    }
    QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
        error.clone(),
    ))
}

pub(super) fn select_needed_publication(
    needed: &ConnectorWriteNeededReady,
    finalization: Option<&Result<(), String>>,
    cancellation: Option<QueryCancellationReason>,
) -> Result<(), QueryServiceError> {
    if let ExternalMutationFinalization::Failed(failure) = needed.finalization() {
        return Err(publication_failure(failure));
    }
    if let Some(Err(error)) = finalization {
        return Err(internal_error(error.clone()));
    }
    match (needed.effect(), cancellation) {
        (ExternalMutationEffect::NoOp, Some(reason)) => Err(cancellation_error(reason)),
        _ => Ok(()),
    }
}
pub(super) fn select_publication(
    outcome: &WriteOutcome,
    finalization: Option<&Result<(), String>>,
    cancellation: Option<QueryCancellationReason>,
) -> Result<(), QueryServiceError> {
    match outcome {
        Ok(ConnectorWritePublicationCompletion::KnownCommitted { needed, .. }) => {
            select_needed_publication(needed, finalization, cancellation)
        }
        Ok(ConnectorWritePublicationCompletion::KnownUncommitted { failure, .. })
        | Ok(ConnectorWritePublicationCompletion::CommitUnknown { failure, .. }) => {
            Err(publication_failure(failure))
        }
        Err(error) => Err(publication_failure(error)),
    }
}
impl<P: WriteStatementFamily> GovernedStatementAction for WriteStatementAction<P> {
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.poll_source(owner, cx).map(|result| {
            result.map_err(
                |error| match self.publication.as_ref().unwrap().attempt.terminal() {
                    Some(terminal) => error.attach_publication_terminal(terminal.clone()),
                    None => error,
                },
            )
        })
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.close_failure
            .clone()
            .or_else(|| self.begin_receiving.local_health_failure())
            .or_else(|| self.connector.local_health_failure())
            .or_else(|| self.computation.local_health_failure())
            .or_else(|| {
                self.backend_tail
                    .as_ref()
                    .and_then(StatementTail::local_health_failure)
            })
            .or_else(|| {
                self.publication
                    .as_ref()
                    .and_then(StatementPublication::local_health_failure)
            })
            .or_else(|| self.io.as_ref().and_then(|io| io.health_failure()))
    }
    fn external_effect_disposition(
        &self,
    ) -> Option<novarocks_query::api::StatementExternalEffectDisposition> {
        self.publication
            .as_ref()
            .and_then(StatementPublication::disposition)
            .map(novarocks_query::preparation::request::external_effect_from_lake)
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(health("write statement residual target is occupied"));
        }
        let session = self.session();
        if session.is_none() && self.backend_tail.is_none() {
            return Ok(());
        }
        let mut residual = Box::new(WriteCleanupResidual {
            local_pending: false,
            publication: None,
            backend_tail: None,
            continuation_error: None,
            cleanup_refusal: None,
            session: None,
            io: None,
        });
        residual.publication = self.publication.take();
        residual.backend_tail = self.backend_tail.take();
        residual.session = session;
        residual.io = self.io.take();
        *target = Some(residual);
        // The stable residual is installed before releasing computation/result
        // aliases. It does not retain the statement's result window.
        drop(self.ready.take());
        drop(self.input.take());
        drop(self.prepared.take());
        drop(self.context.take());
        let retired = self
            .session_receiving
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        drop(retired);
        Ok(())
    }
}
fn health(detail: &'static str) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        detail,
        Arc::new(ConnectorError::new(ConnectorErrorKind::Internal, detail)),
    )
}
struct WriteCleanupResidual {
    local_pending: bool,
    // Original stage amount only; never a new grant. Consumed after actual
    // Action destruction and Connector/MIO retirement, before unknown custody.
    publication: Option<StatementPublication>,
    backend_tail: Option<StatementTail>,
    continuation_error: Option<StatementError>,
    cleanup_refusal: Option<novarocks_connector_types::ConnectorError>,
    session: Option<Arc<ConnectorWriteSession>>,
    io: Option<Arc<MetadataIoAdmission>>,
}
impl GovernedStatementResidual for WriteCleanupResidual {
    fn local_cleanup_pending(&self) -> bool {
        self.local_pending
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        self.local_pending = false;
        if let Some(io) = &self.io {
            // An ordinary refusal, such as a request stopped by the planning
            // limit, does not show that the original I/O is still running.
            // The actual quiescence below decides that.
            if let Err(error) = io.poll_actual_progress_continuing(cx) {
                self.continuation_error.get_or_insert(error);
            }
            if let Some(health) = io.health_failure() {
                return Poll::Ready(Err(health));
            }
        }
        let mut pending = false;
        if let Some(publication) = self.publication.as_mut() {
            self.local_pending = publication.poll_retirement(cx).is_pending();
            if let Some(health) = publication.local_health_failure() {
                return Poll::Ready(Err(health));
            }
        }
        if let Some(tail) = self.backend_tail.as_mut()
            && tail.poll_exit(cx).is_pending()
        {
            if let Some(health) = tail.local_health_failure() {
                return Poll::Ready(Err(health));
            }
            pending = true;
        }
        if self.local_pending {
            return Poll::Pending;
        }
        if let Some(io) = &self.io {
            match io.poll_actual_exit(cx) {
                Poll::Pending => {
                    self.local_pending = true;
                    return Poll::Pending;
                }
                Poll::Ready(Err(error)) => {
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(Ok(observed)) => {
                    if self.continuation_error.is_none() {
                        self.continuation_error = observed.into_ordinary_failure();
                    }
                }
            }
        }
        if pending {
            return Poll::Pending;
        }
        if let Some(session) = &self.session {
            match session.cleanup_responsibility() {
                Ok(ConnectorMetadataCleanupResponsibility::Disposed) => {}
                observed => {
                    self.cleanup_refusal = observed.err();

                    return Poll::Ready(Ok(ResidualDisposition::Retained));
                }
            }
        }
        drop(self.publication.take());
        drop(self.backend_tail.take());
        drop(self.session.take());
        drop(self.io.take());
        Poll::Ready(Ok(ResidualDisposition::Retired))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::query_execution::maintenance::io_admission::fixtures::refused_statement_io;
    use novarocks_connector_api::connector::{
        ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationOutcome,
    };

    // Test-only composition within the query module. The observer comes from
    // the original supervisor fixture; this constructor creates no observer.
    pub(in crate::query) fn residual_without_session(
        tail: StatementTail,
    ) -> Box<dyn GovernedStatementResidual> {
        Box::new(WriteCleanupResidual {
            local_pending: false,
            publication: None,
            backend_tail: Some(tail),
            continuation_error: None,
            cleanup_refusal: None,
            session: None,
            io: None,
        })
    }

    #[test]
    fn failed_gc_after_commit_keeps_only_undisposed_inventory_without_resending() {
        use crate::query_execution::{
            write_result::DecodedPreparedWriteSet,
            write_session::tests::{
                commit_fragment_bytes, fixture_with_outcome, known_committed, request_context,
            },
        };
        use novarocks_connector_types::WriteTargetOrdinal;
        for mutation in [false, true] {
            for retain in [false, true] {
                let fixture = fixture_with_outcome(1, 16, known_committed());
                fixture
                    .session
                    .receive_for_test(DecodedPreparedWriteSet::for_test(
                        3,
                        vec![(
                            WriteTargetOrdinal::try_new(0).unwrap(),
                            commit_fragment_bytes(),
                        )],
                    ))
                    .unwrap();
                {
                    let mut state = fixture.recorded.lock().unwrap();
                    state.defer_finish_cleanup = true;
                    state.enforce_cleanup_responsibility = retain;
                }
                let mut publication = StatementPublication::new(
                    super::super::statement_publication::original_attempt(),
                );
                let mut cx = Context::from_waker(std::task::Waker::noop());
                assert!(
                    publication
                        .poll_settle(Some(&fixture.session), &request_context(), false, &mut cx)
                        .is_ready()
                );
                publication.freeze_terminal().unwrap();
                assert!(publication.select(None).is_ok());
                let mut residual: Box<dyn GovernedStatementResidual> = if mutation {
                    super::super::mutation_action::cleanup_for_test(
                        fixture.session.clone(),
                        publication,
                    )
                } else {
                    Box::new(WriteCleanupResidual {
                        local_pending: false,
                        publication: Some(publication),
                        backend_tail: None,
                        continuation_error: None,
                        cleanup_refusal: None,
                        session: Some(fixture.session.clone()),
                        io: None,
                    })
                };
                assert!(residual.poll_retirement(&mut cx).is_pending());
                assert!(residual.local_cleanup_pending());
                {
                    let mut state = fixture.recorded.lock().unwrap();
                    state.fail_safe_cleanup = true;
                    state.allow_cleanup_exit = true;
                }
                let Poll::Ready(Ok(disposition)) = residual.poll_retirement(&mut cx) else {
                    panic!("completed GC must leave scheduling");
                };
                assert_eq!(matches!(disposition, ResidualDisposition::Retained), retain);
                let before = Arc::strong_count(&fixture.session);
                drop(residual);
                assert_eq!(before > Arc::strong_count(&fixture.session), retain);
                assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
            }
        }
    }

    #[test]
    fn exact_commit_cleanup_and_business_finalization_are_independent() {
        let mut outcome = crate::query_execution::write_session::tests::known_committed();
        let ExternalMutationOutcome::KnownCommitted { cleanup, .. } = &mut outcome else {
            unreachable!()
        };
        *cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "exact owned cleanup remains",
        ));
        assert!(
            select_publication(
                &Ok(ConnectorWritePublicationCompletion::from_outcome(outcome)),
                Some(&Ok(())),
                None
            )
            .is_ok()
        );
        let mut outcome = crate::query_execution::write_session::tests::known_committed();
        let ExternalMutationOutcome::KnownCommitted { finalization, .. } = &mut outcome else {
            unreachable!()
        };
        *finalization = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "necessary cache barrier failed",
        ));
        let error = select_publication(
            &Ok(ConnectorWritePublicationCompletion::from_outcome(outcome)),
            Some(&Ok(())),
            Some(QueryCancellationReason::ClientDisconnected),
        )
        .unwrap_err();
        assert!(error.message().contains("necessary cache barrier failed"));
    }

    #[test]
    fn no_op_does_not_gain_applied_commit_late_cancel_immunity() {
        let applied = Ok(ConnectorWritePublicationCompletion::from_outcome(
            crate::query_execution::write_session::tests::known_committed(),
        ));
        assert!(
            select_publication(
                &applied,
                Some(&Ok(())),
                Some(QueryCancellationReason::ClientDisconnected)
            )
            .is_ok()
        );
        let mut noop = crate::query_execution::write_session::tests::known_committed();
        let ExternalMutationOutcome::KnownCommitted { effect, .. } = &mut noop else {
            unreachable!()
        };
        *effect = ExternalMutationEffect::NoOp;
        assert!(
            select_publication(
                &Ok(ConnectorWritePublicationCompletion::from_outcome(noop)),
                Some(&Ok(())),
                Some(QueryCancellationReason::ClientDisconnected)
            )
            .is_err()
        );
    }

    #[test]
    fn residual_keeps_the_actual_session_until_its_connector_disposal_observation() {
        let fixture = crate::query_execution::write_session::tests::fixture_with_outcome(
            1,
            16,
            crate::query_execution::write_session::tests::known_committed(),
        );
        let same = Arc::downgrade(&fixture.session);
        let mut residual = WriteCleanupResidual {
            local_pending: false,
            publication: None,
            backend_tail: None,
            continuation_error: None,
            cleanup_refusal: None,
            session: Some(Arc::clone(&fixture.session)),
            io: None,
        };
        drop(fixture);
        assert!(
            same.upgrade().is_some(),
            "original session is owned after business observer exit"
        );
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            residual.poll_retirement(&mut cx),
            Poll::Ready(Ok(ResidualDisposition::Retired))
        ));
        assert!(
            same.upgrade().is_none(),
            "actual same session exited after its author reported disposed"
        );
    }

    #[test]
    fn residual_retires_after_an_ordinary_io_refusal() {
        refused_statement_io(|io| {
            Box::new(WriteCleanupResidual {
                local_pending: false,
                publication: None,
                backend_tail: None,
                continuation_error: None,
                cleanup_refusal: None,
                session: None,
                io: Some(io),
            })
        });
    }
}

#[cfg(test)]
mod original_publication_failure_tests {
    use super::*;
    use novarocks_connector_api::connector::ConnectorMutationFailure;
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};

    #[test]
    fn selected_publication_refusal_preserves_the_actual_connector_source() {
        let error = ConnectorError::from_domain(
            ConnectorErrorKind::ResourceExhausted,
            novarocks_query::statement_error::StatementError::Capacity(
                "original publication resource",
            ),
        );
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let selected = select_publication(&Err(error.clone()), None, None).unwrap_err();
        assert_eq!(selected.failure_cause(), Some(&source));
        assert_eq!(
            selected.failure_cause().unwrap().failure_fact(),
            error.failure_fact()
        );
        assert!(selected.compile_control_error().is_none());
        let failure = ConnectorMutationFailure::from_connector(error);
        let selected = publication_failure(&failure);
        assert_eq!(selected.failure_cause(), Some(&source));
        assert!(selected.compile_control_error().is_none());
    }
}

#[cfg(test)]
mod command_completion_tests {
    use super::*;
    #[test]
    fn missing_count_is_not_zero_and_refusal_keeps_its_original_error() {
        assert!(selected_command_completion(Ok(()), None).is_err());
        let failure = internal_error("original unsuccessful publication");
        let Err(selected) = selected_command_completion(Err(failure), Some(17)) else {
            panic!("an unsuccessful publication cannot become command success")
        };
        assert!(
            selected
                .message()
                .contains("original unsuccessful publication")
        );
    }
    #[test]
    fn control_completion_keeps_domain_count_validation_without_publishing_count_rows() {
        use novarocks_query::session_control::StatementCommandCompletion;
        assert!(selected_write_completion(Ok(()), None, WriteCompletion::Empty).is_err());
        let StatementActionValue::Ok(empty) =
            selected_write_completion(Ok(()), Some(17), WriteCompletion::Empty).unwrap()
        else {
            panic!("selected control success must retain its Empty nature");
        };
        assert_eq!(empty, StatementCommandCompletion::Empty);
        let StatementActionValue::Ok(counted) =
            selected_write_completion(Ok(()), Some(17), WriteCompletion::Counted).unwrap()
        else {
            panic!("selected row mutation must retain its actual count");
        };
        assert_eq!(counted.count(), Some(17));
    }
    #[test]
    fn control_completion_preserves_original_failure_and_committed_effect() {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind,
        };
        use novarocks_failure_types::SharedFailureCause;
        use novarocks_query::api::StatementExternalEffectDisposition;
        let cause = SharedFailureCause::new(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Internal,
            "original control finalization failure",
        ));
        let error = QueryServiceError::from_failure_cause(cause.clone())
            .attach_external_effect_disposition(StatementExternalEffectDisposition::KnownCommitted);
        let Err(selected) =
            selected_write_completion(Err(error.clone()), Some(17), WriteCompletion::Empty)
        else {
            panic!("committed publication failure must not become control success");
        };
        assert_eq!(selected, error);
        assert_eq!(selected.failure_cause(), Some(&cause));
        assert_eq!(
            selected.external_effect_disposition(),
            Some(StatementExternalEffectDisposition::KnownCommitted)
        );
    }
    #[test]
    fn successful_empty_write_preserves_its_explicit_zero() {
        let StatementActionValue::Ok(rows) = selected_command_completion(Ok(()), Some(0)).unwrap()
        else {
            panic!("successful empty write must carry its explicit count")
        };
        assert_eq!(rows.count(), Some(0));
    }
}
