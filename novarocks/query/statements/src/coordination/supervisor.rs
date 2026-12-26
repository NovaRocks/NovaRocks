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

//! Process-owned logical execution supervision.
//!
//! The supervisor drives statement actions and observes original exits.
//! The FE runtime owns each accepted execution. Dropping a caller reply
//! cannot detach the original frame or input.
//!
//! Design: ADR-0198 (docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md).

use super::LogicalExecutionExitObserver;
use super::original_exit::OriginalLogicalExit;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_execution_types::{
    AttemptId, LocalQuerySequence, QueryExecutionId, QueryIdAttribution, QueryProcessNamespace,
};
use novarocks_workload_control::{CancellationReason, WorkError, WorkOwner};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::api::logical_runtime::{
    AcceptedExecution, LogicalInstallRefusal, LogicalRuntimeInstall,
};
use crate::api::{
    LogicalExecutionBackendPort, QueryExecutionClient, QueryExecutionDriver, QueryExecutionError,
    QueryExecutionErrorKind, QueryExecutionFuture, QueryExecutionRequest,
    ReservedExecutionIdentity,
};
use crate::cpu::DispatchExecutor;
use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};

use super::{
    LogicalExecutionRuntimeRegistry, LogicalExecutionRuntimeRegistryError,
    LogicalExecutionRuntimeRegistryHandle, LogicalExecutionRuntimeShutdownError,
    assert_shutdown_complete,
};
use novarocks_coordination_types::MonotonicClock;

static NEXT_PROCESS_QUERY_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Explicit process bounds used by the logical execution supervisor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalExecutionSupervisorConfig {
    pub(super) operation_wait_caps: novarocks_execution_types::OperationWaitCaps,
    pub(super) rows: LogicalExecutionRowsConfig,
    pub(super) remote_cleanup_timeout: Duration,
}

/// Process-fixed bounds for every row-producing logical execution.
///
/// The carrier capacity is fixed by role composition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalExecutionRowsConfig {
    pub(super) delivery_capacity: NonZeroUsize,
}

impl LogicalExecutionRowsConfig {
    pub const fn new(delivery_capacity: NonZeroUsize) -> Self {
        Self { delivery_capacity }
    }
}

impl LogicalExecutionSupervisorConfig {
    /// Cleanup starts with its own full remote error budget. The client
    /// counter window has its own clock. Every other observation of the
    /// attempt ends with this same budget.
    pub const fn new(
        max_error_duration: Duration,
        operation_wait_caps: novarocks_execution_types::OperationWaitCaps,
        rows: LogicalExecutionRowsConfig,
    ) -> Self {
        assert!(
            !max_error_duration.is_zero(),
            "remote error duration must be nonzero"
        );
        Self {
            operation_wait_caps,
            rows,
            remote_cleanup_timeout: max_error_duration,
        }
    }

    pub const fn remote_cleanup_timeout(self) -> Duration {
        self.remote_cleanup_timeout
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LogicalExecutionSupervisorShutdownError {
    DeadlineExceeded,
    Registry(LogicalExecutionRuntimeRegistryError),
    ShutdownCancelled,
}

impl fmt::Display for LogicalExecutionSupervisorShutdownError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeadlineExceeded => {
                formatter.write_str("logical execution supervisor shutdown deadline exceeded")
            }
            Self::Registry(error) => write!(
                formatter,
                "logical execution supervisor Registry shutdown failed: {error}"
            ),
            Self::ShutdownCancelled => {
                formatter.write_str("logical execution supervisor cancelled during shutdown")
            }
        }
    }
}

impl std::error::Error for LogicalExecutionSupervisorShutdownError {}

/// Unique process owner for logical execution admission, tasks, and Registry.
///
/// Shutdown borrows this owner. A timed-out or cancelled wait leaves the exact
/// join handle and Registry owner here so a later call resumes the same
/// convergence.
// Design: ADR-0198 (docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md)
pub struct LogicalExecutionSupervisor {
    shutdown: watch::Sender<bool>,
    join: Option<JoinHandle<()>>,
    original_root_failure: Option<tokio::task::JoinError>,
    registry: LogicalExecutionRuntimeRegistry,
    statements: Arc<crate::session_control::StatementProgressSlot>,
    shutdown_complete: bool,
}

/// Created before spawning so even cancellation before the first poll
/// closes statement admission. The supervisor keeps the original sources.
struct SupervisorGuard {
    statements: Arc<crate::session_control::StatementProgressSlot>,
    shutdown: watch::Receiver<bool>,
    completed: bool,
}

impl Drop for SupervisorGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if catch_unwind(AssertUnwindSafe(|| self.statements.close())).is_err() {
            stop_supervisor("supervisor destruction panicked");
        }
        if !*self.shutdown.borrow() {
            stop_supervisor("supervisor cancelled before shutdown");
        }
    }
}

impl fmt::Debug for LogicalExecutionSupervisor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LogicalExecutionSupervisor")
            .field("shutdown_requested", &*self.shutdown.borrow())
            .field("shutdown_complete", &self.shutdown_complete)
            .finish_non_exhaustive()
    }
}

impl Drop for LogicalExecutionSupervisor {
    fn drop(&mut self) {
        assert_shutdown_complete(self.shutdown_complete, "logical execution supervisor");
    }
}

impl LogicalExecutionSupervisor {
    pub fn memory_registry(&self) -> LogicalExecutionRuntimeRegistryHandle {
        self.registry.handle()
    }

    #[cfg(novarocks_dev_controls)]
    pub fn inject_shared_panic(&self) {
        self.statements.inject_shared_panic();
    }

    /// Observe the original service task without joining or consuming its
    /// retained outcome. Role readiness must reject an already exited root.
    pub fn service_has_exited(&self) -> bool {
        self.join.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Borrows the original source's same cause; no absence or root task
    /// completion is projected as action exit.
    pub fn statement_action_failure(
        &self,
    ) -> Option<Arc<crate::session_control::StatementActionFailure>> {
        self.statements.failure()
    }

    /// Serial composition before statement publication/Ready. The same root
    /// polls original statement actions without mounting their root twice.
    pub fn install_statement_control(
        &mut self,
        service: crate::session_control::QueryControlService,
    ) -> Result<(), crate::session_control::QueryControlError> {
        let reclaimer = service.reclaimer().cloned();
        self.statements.install(service)?;
        if let Some(port) = reclaimer {
            assert!(
                self.registry.recovery().port.set(port).is_ok(),
                "one role reclaimer"
            );
        }
        Ok(())
    }

    /// Starts process-local statement and original exit supervision.
    pub fn new(
        turn_budget: NonZeroUsize,
        runtime: Handle,
        dispatch: DispatchExecutor,
        backend: Arc<dyn LogicalExecutionBackendPort>,
        namespace: QueryProcessNamespace,
        coordinator_process_id: CoordinatorProcessId,
        config: LogicalExecutionSupervisorConfig,
    ) -> (Self, QueryExecutionClient) {
        Self::with_clock(
            turn_budget,
            runtime,
            dispatch,
            backend,
            namespace,
            coordinator_process_id,
            config,
            Arc::new(super::ProcessMonotonicClock::new()),
        )
    }

    /// The turn budget bounds service work between yields. It grants no capacity.
    pub fn with_clock(
        turn_budget: NonZeroUsize,
        runtime: Handle,
        dispatch: DispatchExecutor,
        backend: Arc<dyn LogicalExecutionBackendPort>,
        namespace: QueryProcessNamespace,
        coordinator_process_id: CoordinatorProcessId,
        config: LogicalExecutionSupervisorConfig,
        clock: Arc<dyn MonotonicClock>,
    ) -> (Self, QueryExecutionClient) {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let registry = LogicalExecutionRuntimeRegistry::new();
        let registry_handle = registry.handle();
        let query_ids = Arc::new(ProcessQueryIdAllocator::new(namespace));
        let driver = QueryExecutionDriverHandle {
            dispatch,
            shutdown: shutdown_rx.clone(),
            query_ids,
            backend,
            coordinator_process_id,
            config,
            clock,
            registry: registry_handle.clone(),
        };
        let statements = crate::session_control::StatementProgressSlot::empty();
        #[expect(
            clippy::disallowed_methods,
            reason = "The process supervisor service retains its original shutdown channel and JoinHandle; execution effects use the credentialed host."
        )]
        let join = runtime.spawn(run_supervisor_owned(
            registry_handle,
            turn_budget,
            shutdown_rx,
            Arc::clone(&statements),
        ));
        (
            Self {
                shutdown,
                join: Some(join),
                original_root_failure: None,
                registry,
                statements,
                shutdown_complete: false,
            },
            QueryExecutionClient::new(driver),
        )
    }

    /// A cancelled root is not evidence that any statement has exited.
    pub fn original_root_join_failure(&self) -> Option<&tokio::task::JoinError> {
        self.original_root_failure.as_ref()
    }

    pub async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), LogicalExecutionSupervisorShutdownError> {
        self.shutdown.send_replace(true);
        if self.shutdown_complete {
            return Ok(());
        }
        if let Some(join) = self.join.as_mut() {
            match tokio::time::timeout_at(deadline.into(), join).await {
                Err(_) => return Err(LogicalExecutionSupervisorShutdownError::DeadlineExceeded),
                Ok(Err(error)) if error.is_cancelled() => self.original_root_failure = Some(error),
                Ok(Err(_)) => stop_supervisor("supervisor JoinHandle failed"),
                Ok(Ok(())) => {}
            }
            self.join.take();
        }

        match self.registry.shutdown_until(deadline).await {
            Ok(()) => {}
            Err(LogicalExecutionRuntimeShutdownError::DeadlineExceeded { .. }) => {
                return Err(LogicalExecutionSupervisorShutdownError::DeadlineExceeded);
            }
            Err(LogicalExecutionRuntimeShutdownError::Registry(error)) => {
                return Err(LogicalExecutionSupervisorShutdownError::Registry(error));
            }
        }

        if self.original_root_failure.is_some() {
            return Err(LogicalExecutionSupervisorShutdownError::ShutdownCancelled);
        }
        self.shutdown_complete = true;
        Ok(())
    }

    /// Ends process-local ownership after bounded graceful convergence failed
    /// and the FE runner has irrevocably committed to process exit.
    ///
    /// This does not abort Tokio tasks. Their join handles are released only at
    /// the process boundary, where the runtime and every process-local task are
    /// about to cease together. Ordinary callers must keep using
    /// [`Self::shutdown_until`] and may not use this as a detach path.
    pub fn abandon_for_process_exit(&mut self) {
        self.shutdown.send_replace(true);
        self.join.take();
        self.registry.abandon_for_process_exit();
        self.original_root_failure.take();
        self.shutdown_complete = true;
    }

    #[cfg(test)]
    fn inject_registry_shutdown_error_once(&mut self, error: LogicalExecutionRuntimeRegistryError) {
        self.registry.inject_shutdown_error_once(error);
    }
}

struct QueryExecutionDriverHandle {
    dispatch: DispatchExecutor,
    shutdown: watch::Receiver<bool>,
    query_ids: Arc<ProcessQueryIdAllocator>,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    coordinator_process_id: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
    clock: Arc<dyn MonotonicClock>,
    registry: LogicalExecutionRuntimeRegistryHandle,
}

impl fmt::Debug for QueryExecutionDriverHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryExecutionDriverHandle")
            .field("shutdown_requested", &*self.shutdown.borrow())
            .finish_non_exhaustive()
    }
}

impl QueryExecutionDriver for QueryExecutionDriverHandle {
    fn reserve_identity(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::Rejected,
                "logical execution supervisor is shutting down",
            ));
        }
        self.query_ids.reserve()
    }

    fn prepare_observed_start(
        &self,
        request: QueryExecutionRequest,
        reserved: Option<ReservedExecutionIdentity>,
    ) -> Result<
        OriginalLogicalStartInput,
        (
            QueryExecutionError,
            QueryExecutionRequest,
            Option<ReservedExecutionIdentity>,
        ),
    > {
        let installer = match request.logical_installer() {
            Ok(installer) => installer,
            Err(error) => return Err((error, request, reserved)),
        };
        let internal_cut = request.description().finish_boundary()
            == crate::preparation::ExecutionFinishBoundary::ComputationReady;
        let source = OriginalLogicalExit::with_backend(request, Arc::clone(&self.backend));
        Ok(OriginalLogicalStartInput {
            source,
            installer,
            reserved,
            internal_cut,
            issuer: Arc::clone(&self.query_ids.issuer),
        })
    }

    fn start_observed_in(
        &self,
        input: &mut Option<OriginalLogicalStartInput>,
        owner: &mut Option<WorkOwner>,
        ready: &mut Option<QueryExecutionFuture>,
        exit: &mut Option<LogicalExecutionExitObserver>,
    ) -> Result<(), QueryExecutionError> {
        if ready.is_some() || exit.is_some() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original observed-start receiver is occupied",
            ));
        }
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::Rejected,
                "logical execution supervisor is shutting down",
            ));
        }
        let original = input.as_ref().ok_or_else(|| {
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original start source is absent",
            )
        })?;
        if !Arc::ptr_eq(&original.issuer, &self.query_ids.issuer) {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original start source belongs to another supervisor",
            ));
        }
        let work = owner.as_ref().ok_or_else(|| {
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original work owner is absent",
            )
        })?;
        let cancellation = work.scope().cancellation().map_err(work_error)?;
        let execution = self.query_ids.identity(original.reserved.as_ref())?;
        let (accepted, materials) = oneshot::channel();
        original
            .installer
            .accept(
                execution,
                AcceptedExecution {
                    cancel: work.cancellation_requester(),
                    task: Box::pin(super::execution_task::run(materials)),
                },
            )
            .map_err(acceptance_error)?;
        // The task is registered. From here on only it can end the execution.
        let original = input.take().expect("checked start source");
        let owner = owner.take().expect("checked work owner");
        let (reply, response) = oneshot::channel();
        let source = Arc::clone(&original.source);
        let start = super::execution_task::ExecutionStart {
            dispatch: self.dispatch.clone(),
            source: original.source,
            reply,
            execution,
            coordinator_process_id: self.coordinator_process_id,
            config: self.config,
            clock: Arc::clone(&self.clock),
            registry: self.registry.clone(),
        };
        // The runtime can drop a registered task only at process exit. The
        // send then fails and releases the owner here.
        let _ = accepted.send((owner, start));
        let internal_cut = original.internal_cut;
        let future: QueryExecutionFuture = Box::pin(async move {
            if internal_cut {
                return response.await.unwrap_or_else(|_| {
                    Err(QueryExecutionError::new(
                        QueryExecutionErrorKind::Failed,
                        "logical execution supervisor closed without an internal verdict",
                    ))
                });
            }
            tokio::select! {
                biased;
                result = response => result.unwrap_or_else(|_| Err(QueryExecutionError::new(
                    QueryExecutionErrorKind::Failed, "logical execution supervisor closed without a start verdict"))),
                reason = cancellation.cancelled() => Err(start_cancellation_error(cancellation.reason().unwrap_or(reason))),
            }
        });
        *ready = Some(future);
        *exit = Some(LogicalExecutionExitObserver::new(source));
        Ok(())
    }

    fn start(
        &self,
        request: QueryExecutionRequest,
        owner: WorkOwner,
        reserved: Option<ReservedExecutionIdentity>,
    ) -> QueryExecutionFuture {
        let mut source = match self.prepare_observed_start(request, reserved) {
            Ok(source) => Some(source),
            Err((error, request, _reserved)) => {
                drop(request);
                owner.complete_after_terminal_cancel_settled();
                return Box::pin(async move { Err(error) });
            }
        };
        let mut owner = Some(owner);
        let mut ready = None;
        let mut exit = None;
        if let Err(error) = self.start_observed_in(&mut source, &mut owner, &mut ready, &mut exit) {
            drop(source);
            if let Some(owner) = owner {
                owner.complete_after_terminal_cancel_settled();
            }
            return Box::pin(async move { Err(error) });
        }
        let ready = ready.unwrap();
        let observer = exit.unwrap();
        Box::pin(async move {
            let result = ready.await;
            match result {
                Ok(mut handle) => {
                    handle.retain_original_exit(observer);
                    Ok(handle)
                }
                Err(error) => {
                    drop(observer);
                    Err(error)
                }
            }
        })
    }
}

/// Original prepared input; not an identity, quota or execution grant.
/// Keep this move-only value in the caller's stable original source field.
pub struct OriginalLogicalStartInput {
    source: Arc<OriginalLogicalExit>,
    installer: Arc<dyn LogicalRuntimeInstall>,
    reserved: Option<ReservedExecutionIdentity>,
    internal_cut: bool,
    issuer: Arc<()>,
}

/// Why a start never reached its verdict.
///
/// A statement whose deadline ran out and a statement someone killed reach
/// this point the same way, and the caller acts on the difference: one is the
/// query's own budget, the other is a decision about it. Naming both
/// `Cancelled` here made the answer depend on which of two futures the
/// runtime happened to poll first, since the same expiry also reaches the
/// pre-install wait, which has always classified it.
fn start_cancellation_error(reason: CancellationReason) -> QueryExecutionError {
    cancellation_error(
        reason,
        "logical execution start was cancelled before its start verdict",
    )
}

/// Project only the actual workload cancellation verdict, without inventing a Task phase.
pub(super) fn cancellation_error(
    reason: CancellationReason,
    detail: &'static str,
) -> QueryExecutionError {
    let reason = match reason {
        CancellationReason::ClusterMemory(_)
        | CancellationReason::PlanningTimeExceeded { .. }
        | CancellationReason::CoordinatorDrainDeadlineExceeded => {
            return QueryExecutionError::from_execution(
                crate::session_outcome::governed_cancellation_failure_input(reason),
            );
        }
        CancellationReason::DeadlineExceeded => QueryFailureReason::DeadlineExceeded,
        _ => QueryFailureReason::Cancelled,
    };
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    ))
}

// Design: ADR-0092 (docs/adr/ADR-0092-process-scoped-query-execution-attribution.md)
#[derive(Debug)]
struct ProcessQueryIdAllocator {
    namespace: QueryProcessNamespace,
    issuer: Arc<()>,
}

impl ProcessQueryIdAllocator {
    fn new(namespace: QueryProcessNamespace) -> Self {
        Self {
            namespace,
            issuer: Arc::new(()),
        }
    }

    fn reserve(&self) -> Result<ReservedExecutionIdentity, QueryExecutionError> {
        Ok(ReservedExecutionIdentity::issued(
            self.first_execution()?,
            Arc::clone(&self.issuer),
        ))
    }

    fn identity(
        &self,
        reserved: Option<&ReservedExecutionIdentity>,
    ) -> Result<QueryExecutionId, QueryExecutionError> {
        match reserved {
            Some(reserved) => reserved.issued_by(&self.issuer),
            None => self.first_execution(),
        }
    }

    fn first_execution(&self) -> Result<QueryExecutionId, QueryExecutionError> {
        self.first_execution_from(&NEXT_PROCESS_QUERY_SEQUENCE)
    }

    fn first_execution_from(
        &self,
        sequence: &AtomicU64,
    ) -> Result<QueryExecutionId, QueryExecutionError> {
        let previous = sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current
                    .checked_add(1)
                    .filter(|next| *next <= i64::MAX as u64)
            })
            .map_err(|_| {
                QueryExecutionError::new(
                    QueryExecutionErrorKind::Failed,
                    "logical execution query id sequence is exhausted",
                )
            })?;
        let sequence = LocalQuerySequence::new(previous + 1).expect("validated nonzero sequence");
        QueryExecutionId::new(
            QueryIdAttribution::new(self.namespace, sequence).into_query_id(),
            AttemptId::new(1).expect("initial attempt id is nonzero"),
        )
        .map_err(|error| {
            QueryExecutionError::new(QueryExecutionErrorKind::Failed, error.to_string())
        })
    }
}

#[cold]
fn stop_supervisor(detail: &'static str) -> ! {
    novarocks_process_stop::stop(
        novarocks_process_stop::Category::SharedCorruption,
        "logical_execution_supervisor",
        detail,
    )
}

fn run_supervisor_owned(
    registry: LogicalExecutionRuntimeRegistryHandle,
    turn_budget: NonZeroUsize,
    shutdown: watch::Receiver<bool>,
    statements: Arc<crate::session_control::StatementProgressSlot>,
) -> impl Future<Output = ()> + Send + 'static {
    let mut guard = SupervisorGuard {
        statements,
        shutdown: shutdown.clone(),
        completed: false,
    };
    async move {
        let mut service = Box::pin(run_supervisor(
            registry,
            turn_budget,
            shutdown,
            Arc::clone(&guard.statements),
        ));
        std::future::poll_fn(|cx| {
            match catch_unwind(AssertUnwindSafe(|| service.as_mut().poll(cx))) {
                Ok(result) => result,
                Err(_) => stop_supervisor("supervisor poll panicked"),
            }
        })
        .await;
        if catch_unwind(AssertUnwindSafe(|| drop(service))).is_err() {
            stop_supervisor("supervisor service destruction panicked");
        }
        guard.completed = true;
        drop(guard);
    }
}

async fn run_supervisor(
    registry: LogicalExecutionRuntimeRegistryHandle,
    turn_budget: NonZeroUsize,
    mut shutdown: watch::Receiver<bool>,
    statements: Arc<crate::session_control::StatementProgressSlot>,
) {
    let mut stopping = false;
    let mut original_exit_cursor = super::runtime_registry::OriginalExitCursor::default();
    let mut statement_cursor = crate::session_control::StatementProgressCursor::default();
    loop {
        if !stopping && (*shutdown.borrow() || shutdown.has_changed().is_err()) {
            statements.close();
            stopping = true;
        }

        std::future::poll_fn(|cx| {
            let _ = statements.poll_turn(&mut statement_cursor, turn_budget, cx);
            let _ = registry.poll_original_exit_turn(&mut original_exit_cursor, turn_budget, cx);
            Poll::Ready(())
        })
        .await;
        if stopping && !registry.original_exit_pending() && !statements.has_sources() {
            break;
        }

        // Both sources make progress before a busy turn yields.
        tokio::task::yield_now().await;
        tokio::select! {
            biased;
            _ = shutdown.changed(), if !stopping => {}
            _ = registry.original_exit_changed() => {}
            _ = std::future::poll_fn(|cx| statements.poll_turn(&mut statement_cursor, turn_budget, cx)) => {}
            _ = std::future::poll_fn(|cx| registry.poll_original_exit_turn(
                &mut original_exit_cursor, turn_budget, cx)) => {}
        }
    }
}

fn acceptance_error(refusal: LogicalInstallRefusal) -> QueryExecutionError {
    match refusal {
        LogicalInstallRefusal::Resource(error) => error,
        LogicalInstallRefusal::RuntimeClosed => QueryExecutionError::new(
            QueryExecutionErrorKind::Rejected,
            "logical execution supervisor is shutting down",
        ),
        refusal => QueryExecutionError::new(
            QueryExecutionErrorKind::Failed,
            format!("logical execution was not accepted: {refusal:?}"),
        ),
    }
}

pub(super) fn work_error(error: WorkError) -> QueryExecutionError {
    if let WorkError::Cancelled(CancellationReason::ClusterMemory(reason)) = error {
        return QueryExecutionError::from_execution(ExecutionFailureInput::cluster_memory(reason));
    }
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        SafeDetail::truncating("query workload control refused the operation"),
        ExecutionFailureSite::Coordinator,
    ))
}

#[cfg(test)]
mod tests {
    use super::super::execution_task::{
        backend_open_error, backend_prepare_error, pre_install_cancellation_error,
    };
    use super::{
        LogicalExecutionRowsConfig, LogicalExecutionSupervisor, LogicalExecutionSupervisorConfig,
        LogicalExecutionSupervisorShutdownError, ProcessQueryIdAllocator,
        QueryExecutionDriverHandle, run_supervisor_owned, start_cancellation_error,
    };
    use crate::api::{
        AttemptPreparationFailure, AttemptPreparationPort, LogicalBackendOpenError,
        LogicalBackendOpenRequest, LogicalBackendSession, LogicalExecutionBackendPort,
        QueryExecutionClient, QueryExecutionError, QueryExecutionErrorKind, QueryExecutionRequest,
        StatementBackendHealthFailure,
    };
    use crate::coordination::original_exit::OriginalLogicalExit;
    use crate::coordination::{
        LogicalExecutionRuntimeRegistry, LogicalExecutionRuntimeRegistryError,
    };
    use crate::execution_error::{
        ExecutionFailureInput, ExecutionFailurePresentation, ExecutionFailureSite,
        QueryFailureReason,
    };
    use crate::preparation::{
        ExecutionResourceRequirements, FrozenCostEstimate, FrozenEstimateUnknownReason,
        FrozenExecutionDescription, OutputContract,
    };
    use novarocks_cluster_types::CoordinatorProcessId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryProcessNamespace};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    use novarocks_workload_control::{
        CancellationReason, ResourceConfig, RootWork, WorkClass, WorkError, WorkOwner, WorkRequest,
        WorkloadConfig, WorkloadControl,
    };
    use std::{
        num::NonZeroUsize,
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::{Duration, Instant},
    };
    use tokio::{runtime::Handle, sync::watch, task::JoinHandle};

    include!("supervisor_neutral_support.rs");
    include!("supervisor_fixture.rs");
    include!("supervisor_preinstall_tests.rs");
    include!("supervisor_original_exit_tests.rs");
}
