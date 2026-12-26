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

//! The original statement's execution scope and actual computation.

use super::*;
use crate::query_execution::{
    compiler::PreparedDmlWriteAssembly,
    internal_consumer::{
        decoded::{
            DecodedConsumerRuntime, ReadyStatisticsComputation, StatisticsComputationOutput,
        },
        domain_cpu::DomainCpuCustody,
        write::{ReadyWriteComputation, WriteComputationOutput},
    },
    logical_execution::{
        InitialComputationReservation, OriginalComputationStart, PreparedLogicalComputation,
    },
    maintenance::io_admission::MetadataIoAdmission,
};
use novarocks_coordination::delivery::ComputationReadyToken;
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{ExecutionOutputObligation, ReservedExecutionIdentity, StatementBackendHealthFailure},
    session_control::GovernedActionContext,
    statement_workers::{StatementWorkers, WorkerRequirement, WorkerWaitError},
};
use novarocks_workload_control::{WorkError, WorkOwner, WorkScope};
use std::{
    num::NonZeroU32,
    task::{Context, Poll},
};

pub(super) fn statement_work_error(error: WorkError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(
        novarocks_failure_types::SharedFailureCause::from_static_detail(
            error,
            "statement original workload operation refused",
        ),
    )
}

pub(crate) struct StatementStageAdmission {
    client_window: Option<novarocks_workload_control::ResultWindowAlias>,
    root: WorkScope,
    admitted: bool,
    capacity_transferred: bool,
    owner: Option<WorkOwner>,
    capacity: Option<QueryResultCapacityBinding>,
    busy: bool,
    health: StatementBackendHealthFailure,
}
impl StatementStageAdmission {
    pub(crate) fn new(root: WorkScope) -> Self {
        Self {
            client_window: None,
            root,
            admitted: false,
            capacity_transferred: false,
            owner: None,
            capacity: None,
            busy: false,
            health: health(),
        }
    }
    pub(crate) fn with_client_window(
        mut self,
        window: &novarocks_workload_control::ResultWindowAlias,
    ) -> Result<Self, WorkError> {
        if window.class() != novarocks_workload_control::ResultWindowClass::Client
            || !window.is_for_scope(&self.root)
        {
            return Err(WorkError::Conflict);
        }
        self.client_window = Some(window.try_clone()?);
        Ok(self)
    }
    pub(crate) fn poll_admit(
        &mut self,
        io: &MetadataIoAdmission,
        root_owner: &WorkOwner,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.busy {
            return Poll::Pending;
        }
        if !root_owner.is_for_scope(&self.root) {
            return Poll::Ready(Err(internal_error(
                "statement stage has a foreign original Root",
            )));
        }
        if self.admitted {
            return Poll::Ready(Ok(()));
        }
        self.busy = true;
        let result = (|| {
            if !io
                .poll_progress(root_owner, cx)
                .map_err(statement_work_error)?
            {
                return Poll::Pending;
            }
            self.owner = Some(self.root.child_inherited().map_err(statement_work_error)?);
            self.admitted = true;
            Poll::Ready(Ok(()))
        })();
        self.busy = false;
        result
    }
    fn materialize_internal_capacity(
        &mut self,
        io: &MetadataIoAdmission,
    ) -> Result<(), QueryServiceError> {
        if !self.admitted || self.capacity_transferred {
            return Err(internal_error(
                "statement stage is not admitted for Internal capacity",
            ));
        }
        if self.capacity.is_none() {
            self.capacity = Some(
                io.stage_capacity(self.owner.as_ref().unwrap())
                    .map_err(statement_work_error)?,
            );
        }
        Ok(())
    }
    pub(crate) fn capacity(&self) -> Option<&QueryResultCapacityBinding> {
        self.capacity.as_ref()
    }
    pub(crate) fn install_internal_read_capacity_in(
        &mut self,
        io: &MetadataIoAdmission,
        target: &mut Option<QueryResultCapacityBinding>,
    ) -> Result<(), QueryServiceError> {
        if !self.admitted || self.capacity_transferred {
            return Err(internal_error(
                "Internal read computation was not owned by this stage",
            ));
        }
        io.install_streaming_capacity_in(
            self.owner
                .as_ref()
                .ok_or_else(|| internal_error("statement stage owner is not installed"))?,
            None,
            target,
        )
        .map_err(statement_work_error)?;
        self.capacity_transferred = true;
        Ok(())
    }

    pub(crate) fn install_client_capacity_in(
        &mut self,
        io: &MetadataIoAdmission,
        window: &novarocks_workload_control::ResultWindowAlias,
        target: &mut Option<QueryResultCapacityBinding>,
    ) -> Result<(), QueryServiceError> {
        if !self.admitted || self.capacity_transferred {
            return Err(internal_error(
                "Client computation was not owned by this stage",
            ));
        }
        if !self
            .client_window
            .as_ref()
            .is_some_and(|original| original.shares_capacity_with(window))
        {
            return Err(internal_error(
                "Client window belongs to a different statement",
            ));
        }
        io.install_streaming_capacity_in(
            self.owner
                .as_ref()
                .ok_or_else(|| internal_error("statement stage owner is not installed"))?,
            Some(window),
            target,
        )
        .map_err(statement_work_error)?;
        self.capacity_transferred = true;
        // The exact Client computation and its window are now stable in target.
        // This preparation-only alias must not follow unrelated residual work.
        drop(self.client_window.take());
        Ok(())
    }
    pub(crate) fn owner_slot(&mut self) -> &mut Option<WorkOwner> {
        &mut self.owner
    }

    pub(crate) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.busy.then(|| self.health.clone())
    }
    /// Requires the original launcher/consumer's actual exit, or no launch.
    pub(crate) fn retire_unlaunched(&mut self) {
        if let Some(owner) = self.owner.take() {
            // No launcher remains to consume a Cancel for this stage.
            owner.complete_after_terminal_cancel_settled();
        }
        drop(self.client_window.take());
    }
    /// The original stream/result receiver must already own its exact aliases.
    pub(crate) fn release_capacity_alias(&mut self) {
        drop(self.capacity.take());
    }
}

pub(crate) trait StatementComputationOutput: Send + 'static {
    type Ready: Send + 'static;
    fn cpu_custody(&self) -> Arc<DomainCpuCustody>;
    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError>;
}
impl StatementComputationOutput for WriteComputationOutput {
    type Ready = ReadyWriteComputation;
    fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        self.cpu_custody()
    }
    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError> {
        self.take_ready(token)
    }
}

impl StatementComputationOutput for StatisticsComputationOutput {
    type Ready = ReadyStatisticsComputation;
    fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        StatisticsComputationOutput::cpu_custody(self)
    }
    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError> {
        StatisticsComputationOutput::take_ready(self, token)
    }
}

pub(crate) trait StatementComputationAssembly: Send + 'static {
    type Output: StatementComputationOutput;
    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    >;
}
impl StatementComputationAssembly for PreparedDmlWriteAssembly {
    type Output = WriteComputationOutput;
    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    > {
        self.prepare_computation(initial, runtime)
    }
}

impl StatementComputationAssembly
    for crate::query_execution::statistics::preparation::PreparedStatisticsComputationAssembly
{
    type Output = StatisticsComputationOutput;
    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    > {
        self.prepare_computation(initial, runtime)
    }
}

type WorkerWait = Pin<Box<dyn Future<Output = Result<NonZeroU32, WorkerWaitError>> + Send>>;

pub(crate) struct StatementComputation<A: StatementComputationAssembly> {
    admission: StatementStageAdmission,
    initial: Option<InitialComputationReservation>,
    assembly: Option<A>,
    computation: Option<PreparedLogicalComputation>,
    output: Option<A::Output>,
    original: OriginalComputationStart,
    execution: Option<Result<ExecutionOutputObligation, QueryExecutionError>>,
    ready: Option<<A::Output as StatementComputationOutput>::Ready>,
    exit_receipt:
        Option<Result<novarocks_query::api::LogicalExecutionExitReceipt, QueryExecutionError>>,
    close_failure: Option<StatementBackendHealthFailure>,
    ready_confirmed: bool,
    local_exit_observed: bool,
    tail_taken: bool,
    busy: bool,
    workers: Arc<StatementWorkers>,
    worker_wait: Option<WorkerWait>,
    launcher: Arc<dyn LogicalExecutionLauncher>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}
impl<A: StatementComputationAssembly> StatementComputation<A> {
    pub(crate) fn poll_supervision_failure(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Option<QueryExecutionError> {
        poll_original_supervision_failure(
            self.original.exit.as_mut(),
            self.exit_receipt.as_mut(),
            cx,
        )
    }
    pub(crate) fn new(
        root: WorkScope,
        initial: InitialComputationReservation,
        workers: Arc<StatementWorkers>,
        launcher: Arc<dyn LogicalExecutionLauncher>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Self {
        Self {
            admission: StatementStageAdmission::new(root),
            initial: Some(initial),
            assembly: None,
            computation: None,
            output: None,
            original: OriginalComputationStart::default(),
            execution: None,
            ready: None,
            exit_receipt: None,
            close_failure: None,
            ready_confirmed: false,
            local_exit_observed: false,
            tail_taken: false,
            busy: false,
            workers,
            worker_wait: None,
            launcher,
            #[cfg(novarocks_dev_controls)]
            observation,
        }
    }
    pub(crate) fn poll_admit(
        &mut self,
        io: &MetadataIoAdmission,
        root_owner: &WorkOwner,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        match self.admission.poll_admit(io, root_owner, cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                Poll::Ready(result.and_then(|()| self.admission.materialize_internal_capacity(io)))
            }
        }
    }
    pub(crate) fn capacity(&self) -> Option<&QueryResultCapacityBinding> {
        self.admission.capacity()
    }
    /// The original paid negative health cause; cloning conveys no exit fact.
    pub(crate) fn retained_health(&self) -> StatementBackendHealthFailure {
        self.admission.health.clone()
    }
    pub(crate) fn preparation_connector_context(
        &self,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
        #[cfg(novarocks_dev_controls)] nomination: Option<
            &Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>,
        >,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorRequestContext,
        crate::query_execution::contract::DistributedQueryError,
    > {
        self.initial
            .as_ref()
            .ok_or_else(|| {
                crate::query_execution::contract::DistributedQueryError::new(
                    crate::query_execution::contract::DistributedQueryErrorKind::Rejected,
                    "computation preparation no longer owns its initial reservation",
                )
            })?
            .connector_request_context(
                context,
                #[cfg(novarocks_dev_controls)]
                nomination,
            )
    }

    pub(crate) fn computation_context(
        &self,
        original: &novarocks_query::admitted_query_context::QueryExecutionContext,
    ) -> Result<novarocks_query::admitted_query_context::QueryExecutionContext, WorkError> {
        original.for_internal_computation(
            self.admission
                .capacity()
                .cloned()
                .ok_or(WorkError::Conflict)?,
        )
    }
    pub(crate) fn use_as_auxiliary(&mut self) {
        self.original.use_as_auxiliary();
    }

    pub(crate) fn install_assembly(&mut self, assembly: A) -> Result<(), QueryServiceError> {
        if self.assembly.is_some() || self.initial.is_none() {
            return Err(internal_error(
                "statement computation assembly is already installed or consumed",
            ));
        }
        self.assembly = Some(assembly);
        Ok(())
    }
    pub(crate) fn take_ready(
        &mut self,
    ) -> Option<<A::Output as StatementComputationOutput>::Ready> {
        self.ready.take()
    }
    pub(crate) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.close_failure
            .clone()
            .or_else(|| self.admission.local_health_failure())
            .or_else(|| self.busy.then(|| self.admission.health.clone()))
    }
    pub(crate) fn poll_ready(
        &mut self,
        runtime: &(
            crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
            crate::rpc::data_runtime::CoordinatorDataRuntime,
        ),
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.busy || self.close_failure.is_some() {
            return Poll::Pending;
        }
        self.busy = true;
        let polled = self.poll_ready_inner(runtime, io, owner, cx);
        self.busy = false;
        polled
    }
    fn poll_workers(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), QueryServiceError>> {
        let wait = self.worker_wait.get_or_insert_with(|| {
            let workers = Arc::clone(&self.workers);
            Box::pin(async move { workers.ready(WorkerRequirement::Configured).await })
        });
        let result = std::task::ready!(wait.as_mut().poll(cx));
        self.worker_wait = None;
        Poll::Ready(result.map(drop).map_err(QueryServiceError::from))
    }
    fn poll_ready_inner(
        &mut self,
        runtime: &(
            crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
            crate::rpc::data_runtime::CoordinatorDataRuntime,
        ),
        io: &Arc<MetadataIoAdmission>,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), QueryServiceError>> {
        if self.ready_confirmed {
            return Poll::Ready(Ok(()));
        }
        if self.initial.is_some() && self.computation.is_none() && self.original.ready.is_none() {
            // A statement that planned for its worker count has already waited.
            // Its count is kept, so this returns without reading the topology.
            std::task::ready!(self.poll_workers(cx))?;
            let root_owner = owner
                .execution_owner_slot()
                .as_ref()
                .ok_or_else(|| internal_error("statement lost its original Root"))?;
            match self.poll_admit(io, root_owner, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result?,
            }
            let (blocking, data) = runtime;
            let runtime = DecodedConsumerRuntime {
                binding: self.admission.capacity().unwrap().clone(),
                cpu: blocking
                    .connector_creator_cpu()
                    .map_err(|e| internal_error(e.to_string()))?,
                runtime: data.clone(),
                cancellation: owner.query_cancellation(),
                #[cfg(novarocks_dev_controls)]
                observation: self.observation.clone(),
            };
            let assembly = self
                .assembly
                .take()
                .expect("one original frozen write statement assembly");
            let (computation, reservation, output) = assembly
                .prepare(self.initial.take().unwrap(), runtime)
                .map_err(governed_query_execution_error)?;
            self.computation = Some(computation);
            self.original.reservation = Some(reservation);
            self.output = Some(output);
        }
        if self.computation.is_some() {
            let capacity = self.admission.capacity().unwrap().clone();
            self.original.bind_statement_execution(owner);
            self.launcher
                .start_computation_in(
                    &mut self.computation,
                    self.admission.owner_slot(),
                    &capacity,
                    io,
                    &mut self.original,
                    #[cfg(novarocks_dev_controls)]
                    self.observation.clone(),
                )
                .map_err(governed_query_execution_error)?;
        }
        if let Some(future) = self.original.ready.as_mut() {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => self.execution = Some(result),
            }
            drop(self.original.ready.take());
        }
        if let Some(result) = self.execution.take() {
            match result {
                Err(error) => return Poll::Ready(Err(governed_query_execution_error(error))),
                Ok(execution) => {
                    let token = *execution.ready_token().ok_or_else(|| {
                        internal_error("write statement has no actual ComputationReady")
                    })?;
                    self.ready = Some(
                        self.output
                            .as_mut()
                            .unwrap()
                            .take_ready(token)
                            .map_err(governed_query_execution_error)?,
                    );
                    self.ready_confirmed = true;
                    drop(execution);
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    /// A real Ready and the actual local CPU join permit the next business
    /// phase. The original exit observer stays in this same Source.
    pub(crate) fn poll_ready_local_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if self.busy || self.close_failure.is_some() {
            return Poll::Pending;
        }
        if !self.ready_confirmed {
            return Poll::Ready(Err(self.admission.health.clone()));
        }
        if self.local_exit_observed {
            return Poll::Ready(Ok(()));
        }
        self.busy = true;
        let polled = self.poll_local_cpu_exit(cx);
        self.busy = false;
        if matches!(polled, Poll::Ready(Ok(()))) {
            self.local_exit_observed = true;
        }
        polled
    }
    fn poll_local_cpu_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if self.local_exit_observed {
            return Poll::Ready(Ok(()));
        }
        if self.output.is_none()
            && (self.original.ready.is_some()
                || self.original.exit.is_some()
                || self.ready_confirmed)
        {
            self.close_failure = Some(self.admission.health.clone());
            return Poll::Pending;
        }
        if let Some(output) = &self.output {
            let cpu = output.cpu_custody();
            cpu.begin_close();
            match cpu.poll_statement_closed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(cause)) => {
                    self.close_failure = Some(StatementBackendHealthFailure::actual_exit_unproven(
                        "statement local computation exit is unproven",
                        cause,
                    ));
                    return Poll::Pending;
                }
                Poll::Ready(Ok(())) => {}
            }
        }
        Poll::Ready(Ok(()))
    }
    pub(crate) fn poll_actual_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        self.poll_refused_exit(cx)
    }
    pub(crate) fn poll_refused_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if self.busy || self.close_failure.is_some() {
            return Poll::Pending;
        }
        self.busy = true;
        let polled = self.poll_refused_exit_inner(cx);
        self.busy = false;
        polled
    }
    fn poll_refused_exit_inner(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        match self.poll_local_cpu_exit(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result?,
        }
        self.local_exit_observed = true;
        if let Some(exit) = self.original.exit.as_mut() {
            match exit.poll_exit(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(value) => self.exit_receipt = Some(value),
            }
            drop(self.original.exit.take());
        }
        if self.exit_receipt.as_ref().is_some_and(Result::is_err) {
            // The exact original failure remains in exit_receipt.
            self.close_failure = Some(self.admission.health.clone());
            return Poll::Pending;
        }
        drop(self.computation.take());
        self.admission.retire_unlaunched();
        Poll::Ready(Ok(()))
    }

    pub(crate) fn release_result_aliases(&mut self) -> Result<(), StatementBackendHealthFailure> {
        if !self.local_exit_observed || self.ready.is_some() {
            return Err(self.admission.health.clone());
        }
        drop(self.output.take());
        drop(self.assembly.take());
        self.admission.release_capacity_alias();
        Ok(())
    }
    /// Install the exact original observer before a fallible domain observation.
    /// Refusal and unwind leave that observer in the caller's stable tail slot.
    pub(crate) fn transfer_tail_then<T, E>(
        &mut self,
        target: &mut Option<StatementTail>,
        observe: impl FnOnce() -> Result<T, E>,
    ) -> Result<Result<T, E>, StatementBackendHealthFailure> {
        if target.is_some() {
            return Err(self.admission.health.clone());
        }
        self.release_result_aliases()?;
        *target = Some(self.take_tail()?);
        Ok(observe())
    }
    pub(crate) fn take_tail(&mut self) -> Result<StatementTail, StatementBackendHealthFailure> {
        if self.tail_taken
            || !self.local_exit_observed
            || !self.ready_confirmed
            || self.ready.is_some()
            || self.output.is_some()
            || self.assembly.is_some()
            || self.admission.capacity().is_some()
            || self.original.ready.is_some()
            || self.original.input.is_some()
            || self.original.request.is_some()
            || self.original.reservation.is_some()
            || (self.original.exit.is_none() && self.exit_receipt.is_none())
            || self.busy
            || self.close_failure.is_some()
        {
            return Err(self.admission.health.clone());
        }
        self.tail_taken = true;
        Ok(StatementTail {
            exit: self.original.exit.take(),
            receipt: self.exit_receipt.take(),
            health: self.admission.health.clone(),
            busy: false,
            failed: false,
        })
    }
}
/// Same exact original observer after the actual local Ready handoff.
/// It carries no computation grant, CPU observer or second task owner.
pub(crate) struct StatementTail {
    exit: Option<novarocks_query::api::LogicalExecutionExitObserver>,
    receipt: Option<Result<novarocks_query::api::LogicalExecutionExitReceipt, QueryExecutionError>>,
    health: StatementBackendHealthFailure,
    busy: bool,
    failed: bool,
}
impl StatementTail {
    pub(crate) fn supervision_observation(
        &self,
    ) -> Option<novarocks_query::api::LogicalOwnerFailureObservation> {
        original_supervision_observation(self.exit.as_ref(), self.receipt.as_ref())
    }
    pub(crate) fn poll_supervision_failure(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Option<QueryExecutionError> {
        poll_original_supervision_failure(self.exit.as_mut(), self.receipt.as_mut(), cx)
    }
    pub(crate) fn poll_exit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        if self.busy || self.failed {
            return Poll::Pending;
        }
        if self.exit.is_none() && self.receipt.is_none() {
            self.failed = true;
            return Poll::Pending;
        }
        self.busy = true;
        if let Some(exit) = self.exit.as_mut() {
            match exit.poll_exit(cx) {
                Poll::Pending => {
                    self.busy = false;
                    return Poll::Pending;
                }
                Poll::Ready(value) => self.receipt = Some(value),
            }
            drop(self.exit.take());
        }
        self.failed = self.receipt.as_ref().is_some_and(Result::is_err);
        self.busy = false;
        if self.failed {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
    pub(crate) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        (self.busy || self.failed).then(|| self.health.clone())
    }
}
fn original_supervision_observation(
    exit: Option<&novarocks_query::api::LogicalExecutionExitObserver>,
    receipt: Option<
        &Result<novarocks_query::api::LogicalExecutionExitReceipt, QueryExecutionError>,
    >,
) -> Option<novarocks_query::api::LogicalOwnerFailureObservation> {
    exit.and_then(|original| original.owner_failure_observation())
        .or_else(|| {
            receipt
                .and_then(|result| result.as_ref().ok())
                .map(|original| original.owner_failure_observation())
        })
}
fn poll_original_supervision_failure(
    exit: Option<&mut novarocks_query::api::LogicalExecutionExitObserver>,
    receipt: Option<
        &mut Result<novarocks_query::api::LogicalExecutionExitReceipt, QueryExecutionError>,
    >,
    cx: &mut Context<'_>,
) -> Option<QueryExecutionError> {
    if let Some(original) = exit {
        return original.poll_owner_failure(cx);
    }
    receipt
        .and_then(|result| result.as_mut().ok())
        .and_then(|original| original.poll_owner_failure(cx))
}

#[derive(Debug)]
struct SourceExitUnproven;
impl std::fmt::Display for SourceExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("statement computation poll or Future Drop did not return normally")
    }
}
impl std::error::Error for SourceExitUnproven {}
fn health() -> StatementBackendHealthFailure {
    StatementBackendHealthFailure::actual_exit_unproven(
        "statement computation local exit is unproven",
        Arc::new(SourceExitUnproven),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_execution::{
        internal_consumer::domain_state::InternalDomainState,
        internal_result_cpu::{InternalResultCpuOwner, admitted_internal_fixture},
        statistics::StatisticsRootResultDecoder,
    };
    use novarocks_query::cancellation::QueryCancellationSource;
    struct NoLaunch;
    impl LogicalExecutionLauncher for NoLaunch {
        #[cfg(novarocks_dev_controls)]
        fn resolve_statement_observation(
            &self,
            _: &novarocks_dev_controls::target_binding::StatementWorkNomination,
        ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
            panic!("this fixture cannot resolve a Statement execution observation")
        }

        fn start_read_in(
            &self,
            _: &mut Option<crate::query_execution::completion::PreparedLogicalRead>,
            _: &mut Option<WorkOwner>,
            _: &QueryResultCapacityBinding,
            _: &Arc<crate::query::read_action::io_source::ReadMetadataIoSource>,
            _: &mut OriginalComputationStart,
            #[cfg(novarocks_dev_controls)] _: Option<
                crate::preparation_diagnostics::StatementObservationHandle,
            >,
        ) -> Result<(), QueryExecutionError> {
            panic!("the CPU-exit fixture cannot start a distributed read")
        }
        fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
            panic!("Local EXPLAIN cannot reserve Work")
        }
        fn start_computation_in(
            &self,
            _: &mut Option<crate::query_execution::logical_execution::PreparedLogicalComputation>,
            _: &mut Option<WorkOwner>,
            _: &QueryResultCapacityBinding,
            _: &Arc<MetadataIoAdmission>,
            _: &mut OriginalComputationStart,
            #[cfg(novarocks_dev_controls)] _: Option<
                crate::preparation_diagnostics::StatementObservationHandle,
            >,
        ) -> Result<(), QueryExecutionError> {
            panic!("Local EXPLAIN cannot start backend work")
        }
    }

    struct OriginalCpuOutput {
        cpu: Arc<DomainCpuCustody>,
    }
    impl StatementComputationOutput for OriginalCpuOutput {
        type Ready = ();
        fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
            self.cpu.clone()
        }
        fn take_ready(&mut self, _: ComputationReadyToken) -> Result<(), QueryExecutionError> {
            unreachable!("the actual local-close boundary test does not fabricate a Ready token")
        }
    }
    struct OriginalCpuAssembly;
    impl StatementComputationAssembly for OriginalCpuAssembly {
        type Output = OriginalCpuOutput;
        fn prepare(
            self,
            _: InitialComputationReservation,
            _: DecodedConsumerRuntime,
        ) -> Result<
            (
                PreparedLogicalComputation,
                ReservedExecutionIdentity,
                Self::Output,
            ),
            QueryExecutionError,
        > {
            unreachable!("this test exercises the retained actual CPU observer")
        }
    }
    fn unstarted(
        root: WorkScope,
        workers: Arc<StatementWorkers>,
    ) -> StatementComputation<OriginalCpuAssembly> {
        StatementComputation {
            admission: StatementStageAdmission::new(root),
            initial: None,
            assembly: None,
            computation: None,
            output: None,
            original: OriginalComputationStart::default(),
            execution: None,
            ready: None,
            exit_receipt: None,
            close_failure: None,
            ready_confirmed: false,
            local_exit_observed: false,
            tail_taken: false,
            busy: false,
            workers,
            worker_wait: None,
            launcher: Arc::new(NoLaunch),
            #[cfg(novarocks_dev_controls)]
            observation: None,
        }
    }

    /// ANALYZE and OPTIMIZE reach the computation without an earlier wait.
    #[tokio::test(start_paused = true)]
    async fn a_computation_waits_for_workers_unless_its_statement_already_did() {
        use novarocks_query::{
            cancellation::QueryCancellationReason,
            statement_workers::{WorkerWaitPolicy, testkit::TestWorkerTopology},
        };
        let (_control, root, binding, _) = admitted_internal_fixture();
        let topology = TestWorkerTopology::new(0);
        let cancellation = QueryCancellationSource::new();
        let statement = || {
            Arc::new(StatementWorkers::new(
                topology.clone(),
                WorkerWaitPolicy::default(),
                None,
                cancellation.view(),
            ))
        };

        let workers = statement();
        let mut first = unstarted(root.owner.scope(), Arc::clone(&workers));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(first.poll_workers(&mut cx).is_pending());
        topology.set_active(1);
        std::future::poll_fn(|cx| first.poll_workers(cx))
            .await
            .unwrap();
        let reads = topology.reads();
        topology.set_active(0);
        let mut later = unstarted(root.owner.scope(), workers);
        assert!(matches!(later.poll_workers(&mut cx), Poll::Ready(Ok(()))));
        assert_eq!(topology.reads(), reads);

        let mut refused = unstarted(root.owner.scope(), statement());
        let error = std::future::poll_fn(|cx| refused.poll_workers(cx))
            .await
            .unwrap_err();
        assert!(error.execution_failure().unwrap().is_insufficient_workers());

        let mut cancelled = unstarted(root.owner.scope(), statement());
        assert!(cancelled.poll_workers(&mut cx).is_pending());
        cancellation.request(QueryCancellationReason::ClientDisconnected);
        let error = std::future::poll_fn(|cx| cancelled.poll_workers(cx))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            novarocks_query::session_error::QueryServiceErrorKind::Interrupted
        );
        drop((first, later, refused, cancelled, binding));
        root.owner.complete();
        root.business.release();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn actual_local_join_is_required_and_does_not_fabricate_a_rpc_exit_observer() {
        let (_control, root, binding, capacity) = admitted_internal_fixture();
        let mut cpu_owner = InternalResultCpuOwner::try_new_for_test().unwrap();
        let cancellation = QueryCancellationSource::new();
        let cpu =
            DomainCpuCustody::try_new(
                InternalDomainState::Statistics(
                    StatisticsRootResultDecoder::for_test_with_capacity([], &binding),
                ),
                binding.clone(),
                cpu_owner.runtime(),
                crate::rpc::data_runtime::CoordinatorDataRuntime::new(
                    tokio::runtime::Handle::current(),
                ),
                cancellation.view(),
            )
            .unwrap();
        // The Ready boundary is already recorded; this test exercises its
        // distinct actual local-CPU join and the absent rpc-observer guard.
        let mut helper = unstarted(
            root.owner.scope(),
            novarocks_query::statement_workers::testkit::statement_workers(1),
        );
        helper.output = Some(OriginalCpuOutput { cpu: cpu.clone() });
        helper.ready_confirmed = true;
        assert!(helper.release_result_aliases().is_err());
        assert!(helper.output.is_some());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            helper.poll_ready_local_exit(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(helper.release_result_aliases().is_ok());
        assert!(helper.output.is_none());
        assert!(helper.take_tail().is_err());
        cpu.join_closed().await.unwrap();
        drop(helper);
        drop(cpu);
        drop(binding);
        root.owner.complete();
        root.business.release();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        cpu_owner
            .shutdown_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }
    #[test]
    fn absent_rpc_observer_and_absent_receipt_never_report_actual_exit() {
        let mut tail = StatementTail {
            exit: None,
            receipt: None,
            health: health(),
            busy: false,
            failed: false,
        };
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(tail.poll_exit(&mut cx).is_pending());
        assert!(tail.local_health_failure().is_some());
    }
    #[test]
    fn internal_read_transfers_the_same_stage_once_through_original_io() {
        use novarocks_workload_control::{WorkloadConfig, WorkloadControl};
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        let result_capacity = control.result_handles();
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(
                novarocks_workload_control::WorkClass::Query,
            ))
            .unwrap();
        let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
        let mut stage = StatementStageAdmission::new(root.owner.scope());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut admitted = false;
        for _ in 0..10000 {
            if !io.poll_progress(&root.owner, &mut cx).unwrap() {
                continue;
            }
            match stage.poll_admit(&io, &root.owner, &mut cx) {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    result.unwrap();
                    admitted = true;
                    break;
                }
            }
        }
        assert!(
            admitted,
            "the actual Root/MIO stage must admit its real position"
        );
        assert_eq!(result_capacity.snapshot().held_positions, [0; 4]);
        let mut target = Some(QueryResultCapacityBinding::from_root_owner(&root.owner).unwrap());
        assert!(
            stage
                .install_internal_read_capacity_in(&io, &mut target)
                .is_err()
        );
        assert!(!stage.capacity_transferred);
        assert!(
            target
                .as_ref()
                .unwrap()
                .window_alias()
                .is_for_scope(&root.owner.scope())
        );
        drop(target.take());
        stage
            .install_internal_read_capacity_in(&io, &mut target)
            .unwrap();
        assert!(stage.capacity_transferred);
        let binding = target.as_ref().unwrap();
        assert_eq!(
            binding.class(),
            novarocks_workload_control::ResultWindowClass::Internal
        );
        assert_eq!(
            binding.scope().id(),
            stage.owner.as_ref().unwrap().scope().id()
        );
        assert!(
            binding
                .window_alias()
                .is_for_root_scope(&root.owner.scope())
        );
        assert!(
            stage
                .install_internal_read_capacity_in(&io, &mut target)
                .is_err()
        );
        // This stage never launched work. Its original receiving value
        // actually exits before its positive position and stage owner retire.
        drop(target.take());
        assert_eq!(result_capacity.snapshot().held_positions, [0; 4]);
        stage.retire_unlaunched();
        assert!(matches!(
            io.poll_actual_quiescent_continuing(&mut cx),
            Poll::Ready(Ok(_))
        ));
        drop((stage, io));
        root.business.release();
        root.owner.complete();
        control.close_admission();
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn retired_unlaunched_client_stage_settles_its_inherited_deadline_cancel() {
        use novarocks_workload_control::{
            CancellationReason, ResultWindowClass, WorkloadConfig, WorkloadControl,
        };
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        control.mark_ready().unwrap();
        let capacity = control.result_handles();
        let root = control
            .try_begin_root(WorkRequest::new(
                novarocks_workload_control::WorkClass::Query,
            ))
            .unwrap();
        let window = capacity
            .try_acquire(&root.owner.scope(), ResultWindowClass::Client)
            .unwrap();
        let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
        let mut stage = StatementStageAdmission::new(root.owner.scope())
            .with_client_window(&window.retain_alias())
            .unwrap();
        drop(window);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut admitted = false;
        for _ in 0..10000 {
            if io.poll_progress(&root.owner, &mut cx).unwrap()
                && let Poll::Ready(result) = stage.poll_admit(&io, &root.owner, &mut cx)
            {
                result.unwrap();
                admitted = true;
                break;
            }
        }
        assert!(admitted, "the original Client stage must actually admit");
        assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
        let stage_scope = stage.owner.as_ref().unwrap().scope();
        let stage_id = stage_scope.id();

        root.owner.cancel(CancellationReason::DeadlineExceeded);
        // Run the actual expiry owner after downward cancellation. The same
        // finite frontier publishes the inherited Cancel on the stage.
        control.deadline_expiry_handle().expire_deadlines();
        assert_eq!(
            stage_scope.check(),
            Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
        );
        assert!(
            control
                .snapshot()
                .scopes
                .iter()
                .any(|scope| scope.id == stage_id)
        );
        assert!(matches!(
            io.poll_actual_quiescent_continuing(&mut cx),
            Poll::Ready(Ok(_))
        ));

        stage.retire_unlaunched();
        drop((stage, stage_scope, io));
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();

        let snapshot = control.snapshot();
        assert!(snapshot.scopes.is_empty(), "the stage and Root must retire");
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        control.close_admission();
        assert!(control.shutdown().is_ok());
    }

    include!("statement_computation_count_handoff_tests.rs");
}
