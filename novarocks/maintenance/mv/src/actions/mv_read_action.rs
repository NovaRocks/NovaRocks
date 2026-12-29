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

//! Read-only MV commands borrow their original Root and Local delivery.
use super::mv_action::MvExecutionServices;
use crate::domain::application::MvApplicationError;
use crate::execution::refresh_explain::MvExplainPreparationInput;
use crate::execution::refresh_preparation::async_original::MvRefreshPreparationOriginal;
use crate::execution::refresh_preparation::async_original::MvRefreshPreparationOutput;
use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationIo;
use crate::execution::refresh_preparation::io_gate::MvRefreshPreparationServices;
use crate::execution::refresh_preparation::turn_custody::MvRefreshTurnCustody;
use crate::execution::refresh_preparation::turn_custody::MvTurnFailure;
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::internal_result_cpu::CreatorCpuJob as MvCpuJob;
use novarocks_query::internal_result_cpu::InternalResultCpu;
use novarocks_query::io_admission::MetadataIoAdmission;
use novarocks_query::session_control::ResidualDisposition;
use novarocks_query::statement_error::StatementError;
use novarocks_query::wake::StatusIntakeWake;
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::{
        CommandError, CommandErrorKind, LocalResultProducer, OwnedLocalResult,
        StatementBackendHealthFailure,
    },
    execution_error::ExecutionFailureInput,
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        StatementActionValue,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

#[derive(Clone, Copy, Eq, PartialEq)]
enum Turn {
    Explain,
    ExplainFinish,
    Done,
}
struct Body {
    explain_lines: Option<Vec<String>>,
    turn: Turn,
    producer: Option<LocalResultProducer>,
    result: Option<Result<OwnedLocalResult, QueryServiceError>>,
}
impl Body {
    fn refuse(&mut self, error: QueryServiceError) {
        if !matches!(self.result, Some(Err(_))) {
            let retired = self.result.replace(Err(error));
            drop(retired);
        }
        self.turn = Turn::Done;
    }
}
/// One stable input/result, independent of its borrowed F and worker packet.
/// The whole body returns on normal exit and unwind; no foreign Drop is run
/// under its receiving lock.
pub(crate) struct MvReadOriginal {
    body: Mutex<Option<Body>>,
    cpu_unreturned: AtomicBool,
}
struct BodyLoan {
    source: Arc<MvReadOriginal>,
    body: Option<Body>,
}
impl BodyLoan {
    fn take(source: &Arc<MvReadOriginal>) -> Self {
        let body = source.body.lock().unwrap_or_else(|p| p.into_inner()).take();
        assert!(body.is_some(), "one original MV read phase owns its body");
        Self {
            source: source.clone(),
            body,
        }
    }
}
impl Drop for BodyLoan {
    fn drop(&mut self) {
        let mut destination = self.source.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(destination.is_none(), "same MV read body returns once");
        *destination = self.body.take();
    }
}
impl MvReadOriginal {
    fn turn(&self) -> Turn {
        self.body
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .expect("MV read phase exited before observation")
            .turn
    }
    pub(crate) fn run_once(self: &Arc<Self>) {
        self.cpu_unreturned.store(true, Ordering::Release);
        let mut loan = BodyLoan::take(self);
        let body = loan.body.as_mut().unwrap();
        match body.turn {
            Turn::ExplainFinish => {
                let lines = body.explain_lines.take().expect("original Explain output");
                let result = body
                    .producer
                    .take()
                    .expect("positive original Local producer")
                    .string_result("Explain String", &lines);
                body.result = Some(result);
                body.turn = Turn::Done;
            }
            _ => panic!("MV Explain CPU cannot poll preparation I/O"),
        }
        drop(loan);
        self.cpu_unreturned.store(false, Ordering::Release);
    }
    fn receive_explain(self: &Arc<Self>, result: Result<Vec<String>, QueryServiceError>) {
        let mut loan = BodyLoan::take(self);
        let body = loan.body.as_mut().unwrap();
        assert!(body.turn == Turn::Explain, "one original Explain receipt");
        match result {
            Ok(lines) => {
                body.explain_lines = Some(lines);
                body.turn = Turn::ExplainFinish;
            }
            Err(error) => body.refuse(error),
        }
    }
    fn reject_in(self: &Arc<Self>, error: QueryServiceError) {
        let mut loan = BodyLoan::take(self);
        loan.body.as_mut().unwrap().refuse(error);
    }
    fn take_result(self: &Arc<Self>) -> Result<OwnedLocalResult, QueryServiceError> {
        let mut loan = BodyLoan::take(self);
        let body = loan.body.as_mut().unwrap();
        // An unsuccessful collector has no delivery graph. Retire it before
        // releasing its positive Local allowance, while the primary is stable.
        drop(body.producer.take());
        body.result
            .take()
            .ok_or_else(|| contract("MV read original result was already transferred"))?
    }
}
#[derive(Default)]
struct Wake(futures::task::AtomicWaker);
impl std::fmt::Debug for Wake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MvReadWake")
    }
}
impl StatusIntakeWake for Wake {
    fn wake(&self) {
        self.0.wake();
    }
}
fn contract(detail: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, detail)
}
fn work(error: StatementError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::from_static_detail(
        error,
        "MV read original workload operation refused",
    ))
}

fn domain_error(error: MvApplicationError) -> QueryServiceError {
    novarocks_query::command_result::routed_execution_service_error(
        novarocks_query::command_result::product_command_error(
            crate::command::mv_application_command_error(error),
        ),
    )
}
fn health(cause: Arc<dyn std::error::Error + Send + Sync>) -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        "MV read original physical exit is unproven",
        cause,
    )
}
#[derive(Debug)]
struct Unreturned;
impl std::fmt::Display for Unreturned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MV read original poll or Drop did not return normally")
    }
}
impl std::error::Error for Unreturned {}
struct Explain {
    reader: Arc<MvRefreshPreparationOriginal>,
    // Same gate and reader are retained after business-ready and through close.
    turn: MvRefreshTurnCustody,
    result: Option<Result<MvRefreshPreparationOutput, MvApplicationError>>,
    received: bool,
}
struct State {
    family: novarocks_result_types::ClientPresentationFamily,
    runtime: tokio::runtime::Handle,
    cancellation: novarocks_query::cancellation::QueryCancellationView,
    scope: StatementContext,
    origin: Option<ResultWindowAlias>,
    producer: Option<LocalResultProducer>,
    statement_time: Option<novarocks_scalar_types::StatementTimeEnvironment>,
    view_owners: novarocks_query::admitted_query_context::ViewOwners,
    workers: Arc<novarocks_query::statement_workers::StatementWorkers>,
    input: Option<Box<MvExplainPreparationInput>>,
    explain: Option<Explain>,
    io: Option<Arc<MetadataIoAdmission>>,
    original: Option<Arc<MvReadOriginal>>,
    job: Option<MvCpuJob>,
    marker: Option<Result<(), ExecutionFailureInput>>,
    cpu: InternalResultCpu,
    raw_health: Option<StatementBackendHealthFailure>,
    ordinary_io: Option<StatementError>,
    wake: Arc<Wake>,
    in_foreign: bool,
    selected: bool,
    closed: bool,
}
struct Action {
    state: Option<State>,
}
struct Residual {
    state: State,
}
pub(crate) fn prepare(
    services: MvExecutionServices,
    request: Box<MvExplainPreparationInput>,
    execution: QueryExecutionContext,
    family: novarocks_result_types::ClientPresentationFamily,
) -> Result<Box<dyn GovernedStatementAction>, CommandError> {
    let capacity = execution.result_capacity().ok_or_else(|| {
        CommandError::new(
            CommandErrorKind::Failed,
            "MV read has no original Local capacity",
        )
    })?;
    let origin = capacity
        .try_window_alias()
        .map_err(|error| CommandError::from_failure_cause(SharedFailureCause::new(error)))?;
    if origin.class() != ResultWindowClass::Local
        || !origin.belongs_to(capacity.root_scope().results())
    {
        return Err(CommandError::new(
            CommandErrorKind::Failed,
            "MV read requires its original SQL Local declaration",
        ));
    }
    let cpu = services
        .blocking
        .connector_creator_cpu()
        .map_err(|error| CommandError::from_failure_cause(SharedFailureCause::new(error)))?;
    let scope = capacity.root_scope().clone();
    Ok(Box::new(Action {
        state: Some(State {
            family,
            runtime: services.data.clone(),
            cancellation: execution.cancellation().clone(),
            scope,
            origin: Some(origin),
            producer: None,
            statement_time: execution.sql_semantics().statement_time(),
            view_owners: execution.view_owners().clone(),
            workers: Arc::clone(execution.workers()),
            input: Some(request),
            explain: None,
            io: None,
            original: None,
            job: None,
            marker: None,
            cpu,
            raw_health: None,
            ordinary_io: None,
            wake: Arc::new(Wake::default()),
            in_foreign: false,
            selected: false,
            closed: false,
        }),
    }))
}
impl State {
    fn local_health(&self) -> Option<StatementBackendHealthFailure> {
        self.raw_health
            .clone()
            .or_else(|| self.job.as_ref().and_then(MvCpuJob::local_health_failure))
            .or_else(|| {
                self.explain
                    .as_ref()
                    .and_then(|explain| explain.turn.local_health_failure())
            })
            .or_else(|| self.io.as_ref().and_then(|io| io.health_failure()))
            .or_else(|| {
                (self.in_foreign
                    || (self.job.is_none()
                        && self
                            .original
                            .as_ref()
                            .is_some_and(|source| source.cpu_unreturned.load(Ordering::Acquire))))
                .then(|| health(Arc::new(Unreturned)))
            })
    }
    fn progress(&mut self, cx: &mut Context<'_>) {
        if let Some(io) = &self.io
            && let Err(error) = io.poll_continuing(cx)
        {
            self.ordinary_io.get_or_insert(error);
        }
    }

    fn poll_explain(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let explain = self.explain.as_mut().unwrap();
        self.in_foreign = true;
        let polled = explain.turn.poll_ready(cx);
        self.in_foreign = false;
        let selected = match std::task::ready!(polled) {
            Ok(()) => {
                assert!(
                    explain
                        .turn
                        .preparation_original()
                        .take_result_in(&mut explain.result),
                    "same original Explain output"
                );
                match explain.result.as_mut().unwrap() {
                    Ok(MvRefreshPreparationOutput::Explain(lines)) => Ok(std::mem::take(lines)),
                    Err(error) => Err(domain_error(error.clone())),
                    Ok(_) => Err(contract(
                        "MV Explain reader returned another operation's output",
                    )),
                }
            }
            Err(MvTurnFailure::Admission(error)) => Err(work(error)),
            Err(MvTurnFailure::Cpu(error)) => {
                Err(QueryServiceError::from_execution_failure((*error).clone()))
            }
            Err(MvTurnFailure::Health(error)) => {
                self.raw_health = Some(error);
                return Poll::Pending;
            }
        };
        self.original.as_ref().unwrap().receive_explain(selected);
        explain.received = true;
        Poll::Ready(())
    }
    fn poll_explain_closed(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        let Some(explain) = self.explain.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        self.in_foreign = true;
        let closed = explain.turn.poll_closed(cx);
        self.in_foreign = false;
        closed
    }
    fn poll_cpu(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(job) = self.job.as_mut() else {
            return Poll::Ready(());
        };
        self.in_foreign = true;
        let polled = job.poll_finish_in(cx, &mut self.marker);
        self.in_foreign = false;
        match polled {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(error)) => {
                self.raw_health = Some(health(error));
                return Poll::Pending;
            }
            Poll::Ready(Ok(())) => {}
        }
        if let Some(Err(error)) = self.marker.take() {
            self.original
                .as_ref()
                .unwrap()
                .reject_in(QueryServiceError::from_execution_failure(error));
        }
        self.in_foreign = true;
        drop(self.job.take());
        self.in_foreign = false;
        self.marker = None;
        Poll::Ready(())
    }
    fn initialize(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.original.is_some() {
            return Poll::Ready(Ok(()));
        }
        if !self
            .origin
            .as_ref()
            .is_some_and(|origin| origin.belongs_to(owner.scope().results()))
        {
            return Poll::Ready(Err(contract("MV read borrowed a foreign original Root")));
        }
        if self.producer.is_none() {
            self.producer = Some(LocalResultProducer::try_new_with_error(
                owner.scope(),
                owner
                    .result_window_alias()
                    .ok_or_else(|| contract("MV read Local delivery is absent"))?,
                self.family,
            )?);
        }
        let work_owner = owner
            .execution_owner_slot()
            .as_ref()
            .ok_or_else(|| work(StatementError::NotReady))?;
        if self.io.is_none() {
            self.io = Some(
                MetadataIoAdmission::for_original_source(work_owner, Vec::new()).map_err(work)?,
            );
        }
        if !self
            .io
            .as_ref()
            .unwrap()
            .poll_progress(work_owner, cx)
            .map_err(work)?
        {
            return Poll::Pending;
        }
        self.install_original()?;
        Poll::Ready(Ok(()))
    }
    fn install_original(&mut self) -> Result<(), QueryServiceError> {
        self.io.as_ref().unwrap().root_capacity().map_err(work)?;
        let mut input = *self.input.take().expect("one original MV Explain request");
        let io = self.io.as_ref().unwrap();
        let capacity = io.root_capacity().map_err(work)?;
        let window = capacity.try_window_alias().map_err(work)?;
        input.context = input.context.with_io_admission(io.clone());
        let original = io.original_result_scope(&input.context).map_err(|error| {
            QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
        })?;
        let gate = Arc::new(
            MvRefreshPreparationIo::new(
                MvRefreshPreparationServices {
                    workers: Arc::clone(&self.workers),
                    view_owners: self.view_owners.clone(),
                    cpu: self.cpu.clone(),
                    scope: self.scope.clone(),
                    window: window.clone(),
                    cancellation: self.cancellation.clone(),
                    runtime: self.runtime.clone(),
                    wake: self.wake.clone(),
                },
                original,
            )
            .with_statement_time(self.statement_time),
        );
        let reader = MvRefreshPreparationOriginal::for_explain(input, gate.clone());
        let custody = MvRefreshTurnCustody::new(
            gate,
            self.cpu.clone(),
            self.scope.clone(),
            window,
            self.cancellation.clone(),
            self.runtime.clone(),
            self.wake.clone(),
        );
        self.explain = Some(Explain {
            reader: reader.clone(),
            turn: custody,
            result: None,
            received: false,
        });
        self.explain
            .as_mut()
            .unwrap()
            .turn
            .install_preparation(reader)
            .map_err(|returned| {
                debug_assert!(Arc::ptr_eq(
                    &returned,
                    &self.explain.as_ref().unwrap().reader
                ));
                contract("MV Explain reader already installed")
            })?;
        self.original = Some(Arc::new(MvReadOriginal {
            body: Mutex::new(Some(Body {
                explain_lines: None,
                turn: Turn::Explain,
                producer: self.producer.take(),
                result: None,
            })),
            cpu_unreturned: AtomicBool::new(false),
        }));
        Ok(())
    }

    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if self.selected {
            return Poll::Ready(Err(contract("MV read result was already selected")));
        }
        self.wake.0.register(cx.waker());
        std::task::ready!(self.initialize(owner, cx))?;
        self.poll_prepared(cx)
    }
    fn poll_prepared(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        loop {
            self.progress(cx);
            let polled = if self
                .explain
                .as_ref()
                .is_some_and(|explain| !explain.received)
            {
                self.poll_explain(cx)
            } else {
                self.poll_cpu(cx)
            };
            self.progress(cx);
            if polled.is_pending() {
                return Poll::Pending;
            }
            if self.local_health().is_some() {
                return Poll::Pending;
            }
            let original = self.original.as_ref().unwrap().clone();
            if original.turn() != Turn::Done
                && let Some(reason) = self.cancellation.reason()
            {
                original.reject_in(novarocks_query::session_outcome::cancellation_error(reason));
            }
            let turn = original.turn();
            if turn == Turn::Done {
                break;
            }
            let admission = (|| {
                let capacity = self.io.as_ref().unwrap().root_capacity().map_err(work)?;
                let source = self
                    .cpu
                    .connector_creator_source(&self.scope)
                    .map_err(work)?;
                Ok::<_, QueryServiceError>((capacity.try_window_alias().map_err(work)?, source))
            })();
            match admission {
                Ok((window, source)) => {
                    self.job = Some(self.cpu.submit_metadata_turn(
                        ReadTurn(original),
                        window,
                        source,
                        self.cancellation.clone(),
                        &self.runtime,
                        self.wake.clone(),
                    ));
                }
                Err(error) => original.reject_in(error),
            }
        }
        match std::task::ready!(self.poll_explain_closed(cx)) {
            Ok(()) => {}
            Err(error) => {
                self.raw_health = Some(error);
                return Poll::Pending;
            }
        }
        match std::task::ready!(
            self.io
                .as_ref()
                .unwrap()
                .poll_actual_quiescent_continuing(cx)
        ) {
            Ok(observed) => {
                if let Some(error) = observed.into_ordinary_failure() {
                    self.ordinary_io.get_or_insert(error);
                }
            }
            Err(error) => {
                self.raw_health = Some(error);
                return Poll::Pending;
            }
        }
        let original = self.original.as_ref().unwrap();
        if let Some(error) = self.ordinary_io.take() {
            original.reject_in(work(error));
        }
        self.selected = true;
        Poll::Ready(original.take_result().map(StatementActionValue::Local))
    }
    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if self.closed {
            return Poll::Ready(Ok(()));
        }
        self.progress(cx);
        let cpu_done = self.poll_cpu(cx).is_ready();
        self.progress(cx);
        if !cpu_done {
            return Poll::Pending;
        }
        if let Some(error) = self.local_health() {
            return Poll::Ready(Err(error));
        }
        std::task::ready!(self.poll_explain_closed(cx))?;
        if let Some(io) = &self.io
            && io
                .withdraw_unstarted_in()
                .map_err(|error| health(Arc::new(error)))?
                .is_none()
        {
            let _ = io.poll_continuing(cx);
            std::task::ready!(io.poll_actual_quiescent_continuing(cx))?;
        }
        self.closed = true;
        Poll::Ready(Ok(()))
    }
}
impl GovernedStatementAction for Action {
    fn reports_progress(&self) -> bool {
        true
    }
    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        self.state.as_mut().unwrap().poll_action(owner, cx)
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.state.as_ref().and_then(State::local_health)
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(health(Arc::new(StatementError::Conflict)));
        }
        if let Some(mut state) = self.state.take() {
            let delivery = state.origin.take();
            let unused_producer = state.producer.take();
            *target = Some(Box::new(Residual { state }));
            drop(delivery);
            drop(unused_producer);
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
        self.state
            .poll_close(cx)
            .map_ok(|()| ResidualDisposition::Retired)
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests;

impl novarocks_query::internal_result_cpu::MetadataTurn for ReadTurn {
    fn run_once(&mut self) {
        self.0.run_once();
    }
}

struct ReadTurn(Arc<MvReadOriginal>);
