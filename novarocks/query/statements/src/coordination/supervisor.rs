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
//! The supervisor is the sole constructor of [`QueryExecutionClient`]. An
//! original fixed role cell receives one governed work owner before returning
//! a future to the caller. The role prepares and installs logical execution;
//! the FE runtime then owns its progress. Dropping a caller reply cannot detach
//! its original frame or input. Original exit and Backend custody stay separate.
//!
//! Design: ADR-0198 (docs/adr/ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md).

use super::LogicalExecutionExitObserver;
use super::feedback::{ReclaimerSlot, RoleRecovery, StatementFeedback};
use super::original_exit::OriginalLogicalExit;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::Poll;
use std::time::{Duration, Instant};

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_execution_types::{
    AttemptId, LocalQuerySequence, QueryExecutionId, QueryIdAttribution, QueryProcessNamespace,
};
use novarocks_workload_control::{
    CancellationReason, PollCompletion, PollTurnCompletion, RoleBackingRetirementObserver,
    RoleIngress, RolePollBank, WorkError, WorkOwner, WorkloadControl,
};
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
    SupervisorFailed(QueryExecutionError),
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
            Self::SupervisorFailed(error) => {
                write!(formatter, "logical execution supervisor failed: {error}")
            }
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
    reclaimer: ReclaimerSlot,
    shutdown: watch::Sender<bool>,
    join: Option<JoinHandle<OriginalRootOutcome>>,
    run_outcome: Option<SupervisorRunOutcome>,
    original_root_failure: std::mem::ManuallyDrop<Option<Arc<tokio::task::JoinError>>>,
    original_root_panic: std::mem::ManuallyDrop<Option<OriginalRootPanic>>,
    registry: LogicalExecutionRuntimeRegistry,
    statements: Arc<crate::session_control::StatementProgressSlot>,
    role_retirement: RoleBackingRetirementObserver,
    shutdown_complete: bool,
}

enum OriginalRootOutcome {
    Completed(Result<(), QueryExecutionError>),
}
#[derive(Clone)]
struct OriginalRootPanic {
    // One original root packet shared only by its Supervisor and task guard.
    // It never points to Registry/health. An unresolved packet's implicit
    // destruction must not destroy its bank, opaque panic or raw join cause.
    shared: Arc<OriginalRootRetirement>,
}
struct OriginalRootRetirement {
    custody: std::sync::Mutex<std::mem::ManuallyDrop<Option<OriginalRootPanicCustody>>>,
    join_failure: std::sync::OnceLock<std::mem::ManuallyDrop<Arc<tokio::task::JoinError>>>,
}
struct OriginalRootPanicCustody {
    _bank: Box<dyn std::any::Any + Send>,
    bank_layout: std::alloc::Layout,
    // Cancellation is reported by the genuine original JoinError, not a
    // synthetic panic payload. A caught service panic remains unchanged here.
    primary: Option<Box<dyn std::any::Any + Send>>,
    cleanup: [Option<Box<dyn std::any::Any + Send>>; 3],
    cancelled: bool,
}
impl OriginalRootPanic {
    fn empty() -> Self {
        Self {
            shared: Arc::new(OriginalRootRetirement {
                custody: std::sync::Mutex::new(std::mem::ManuallyDrop::new(None)),
                join_failure: std::sync::OnceLock::new(),
            }),
        }
    }
    fn custody(&self) -> OriginalRootBankView<'_> {
        OriginalRootBankView {
            guard: self
                .shared
                .custody
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        }
    }
    fn has_failure(&self) -> bool {
        self.shared
            .custody
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_some()
            || self.shared.join_failure.get().is_some()
    }
    fn retain(&self, original: OriginalRootPanicCustody) {
        let mut original = Some(original);
        {
            let mut target = self
                .shared
                .custody
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if target.is_none() {
                **target = original.take();
            }
        }
        // A second bank cannot be normally destroyed on an invariant failure.
        if let Some(original) = original {
            std::panic::panic_any(std::mem::ManuallyDrop::new(original));
        }
    }
    fn retain_join_failure(&self, original: Arc<tokio::task::JoinError>) {
        if let Err(original) = self
            .shared
            .join_failure
            .set(std::mem::ManuallyDrop::new(original))
        {
            std::panic::panic_any(original);
        }
    }
    fn dispose_for_process_exit(self) {
        // The normal joined root leaves only this original Supervisor alias.
        // If an illegal live alias remains, preserve it to process exit rather
        // than pretending that the task's actual sources have exited.
        if let Ok(mut shared) = Arc::try_unwrap(self.shared) {
            let original = shared
                .custody
                .into_inner()
                .unwrap_or_else(|error| error.into_inner());
            drop(std::mem::ManuallyDrop::into_inner(original));
            if let Some(original) = shared.join_failure.take() {
                drop(std::mem::ManuallyDrop::into_inner(original));
            }
        }
    }
}
struct OriginalRootBankView<'a> {
    guard: std::sync::MutexGuard<'a, std::mem::ManuallyDrop<Option<OriginalRootPanicCustody>>>,
}
impl std::ops::Deref for OriginalRootBankView<'_> {
    type Target = OriginalRootPanicCustody;
    fn deref(&self) -> &Self::Target {
        self.guard.as_ref().expect("retained original root")
    }
}
/// A borrow from the original root owner, never a take/projected panic string.
/// Do not retain this view while requesting the same owner's shutdown.
pub struct LogicalExecutionRootFailureView<'a> {
    original: OriginalRootBankView<'a>,
}
impl LogicalExecutionRootFailureView<'_> {
    pub fn primary(&self) -> Option<&(dyn std::any::Any + Send)> {
        self.original.primary.as_deref()
    }
    pub fn cleanup(&self, index: usize) -> Option<&(dyn std::any::Any + Send)> {
        self.original.cleanup.get(index).and_then(Option::as_deref)
    }
    pub fn retained_bank_layout(&self) -> std::alloc::Layout {
        self.original.bank_layout
    }
    pub fn was_cancelled(&self) -> bool {
        self.original.cancelled
    }
}

type LogicalRootRoleBank<F, M> = RolePollBank<BackgroundRoleInput, F, M, Arc<OriginalLogicalExit>>;

/// The unique original bank, outside the caught borrowed service. Drop closes
/// the same ingress even before the root's first poll, then retains the whole
/// bank in the original Supervisor packet. It never ordinarily drops sources.
struct OriginalRootBank<F, M>
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
    M: Fn(WorkOwner, BackgroundRoleInput) -> F + Send + 'static,
{
    bank: std::mem::ManuallyDrop<Option<LogicalRootRoleBank<F, M>>>,
    retirement: OriginalRootPanic,
    shutdown: watch::Receiver<bool>,
    statements: Arc<crate::session_control::StatementProgressSlot>,
}
impl<F, M> OriginalRootBank<F, M>
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
    M: Fn(WorkOwner, BackgroundRoleInput) -> F + Send + 'static,
{
    fn bank_mut(&mut self) -> &mut LogicalRootRoleBank<F, M> {
        self.bank.as_mut().expect("original root bank")
    }
    fn take(&mut self) -> LogicalRootRoleBank<F, M> {
        self.bank
            .take()
            .expect("original root bank transferred once")
    }
}
impl<F, M> Drop for OriginalRootBank<F, M>
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
    M: Fn(WorkOwner, BackgroundRoleInput) -> F + Send + 'static,
{
    fn drop(&mut self) {
        if let Some(bank) = self.bank.take() {
            // stop_ingress publishes the original State cut; the catch retains
            // any real exceptional tail without replacing the task JoinError.
            let statement_closing =
                catch_unwind(AssertUnwindSafe(|| self.statements.close())).err();
            let bank_closing = catch_unwind(AssertUnwindSafe(|| bank.stop_ingress())).err();
            if statement_closing.is_some() || bank_closing.is_some() {
                stop_supervisor("supervisor destruction panicked");
            }
            if !*self.shutdown.borrow() {
                stop_supervisor("supervisor cancelled before shutdown");
            }
            self.retirement.retain(OriginalRootPanicCustody {
                _bank: Box::new((bank, Arc::clone(&self.statements))),
                bank_layout: std::alloc::Layout::new::<(
                    RolePollBank<BackgroundRoleInput, F, M, Arc<OriginalLogicalExit>>,
                    Arc<crate::session_control::StatementProgressSlot>,
                )>(),
                primary: None,
                cleanup: [statement_closing, bank_closing, None],
                cancelled: true,
            });
        }
    }
}

enum SupervisorRunOutcome {
    Completed,
    Failed(Box<QueryExecutionError>),
    ShutdownCancelled,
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
        if self.shutdown_complete {
            drop(self.original_root_failure.take());
            drop(self.original_root_panic.take());
        }
        // Illegal owner loss leaves the SAME original finite failure custody
        // intact. This is not successful or normal product shutdown.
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
                self.reclaimer.set(port.clone()).is_ok()
                    && self
                        .registry
                        .recovery()
                        .port
                        .set(Arc::new(RoleRecovery(port)))
                        .is_ok(),
                "one role reclaimer"
            );
        }
        Ok(())
    }

    /// Register the process role before serving statements.
    pub fn try_new(
        control: &mut WorkloadControl,
        role: usize,
        turn_budget: NonZeroUsize,
        runtime: Handle,
        dispatch: DispatchExecutor,
        backend: Arc<dyn LogicalExecutionBackendPort>,
        namespace: QueryProcessNamespace,
        coordinator_process_id: CoordinatorProcessId,
        config: LogicalExecutionSupervisorConfig,
    ) -> Result<(Self, QueryExecutionClient), WorkError> {
        Self::try_with_clock(
            control,
            role,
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

    /// Uses the original role-local timeline and one bank across all classes.
    /// turn_budget bounds service work between yields; it grants no capacity.
    pub fn try_with_clock(
        control: &mut WorkloadControl,
        role: usize,
        turn_budget: NonZeroUsize,
        runtime: Handle,
        dispatch: DispatchExecutor,
        backend: Arc<dyn LogicalExecutionBackendPort>,
        namespace: QueryProcessNamespace,
        coordinator_process_id: CoordinatorProcessId,
        config: LogicalExecutionSupervisorConfig,
        clock: Arc<dyn MonotonicClock>,
    ) -> Result<(Self, QueryExecutionClient), WorkError> {
        // Finish fallible inventory registration before constructing any task
        // or Registry owner requiring asynchronous shutdown.
        let bank = RolePollBank::<_, _, _, Arc<OriginalLogicalExit>>::install_with_context(
            control,
            role,
            make_background_role,
        )?;
        Self::start_installed_bank(
            bank,
            turn_budget,
            runtime,
            dispatch,
            backend,
            namespace,
            coordinator_process_id,
            config,
            clock,
        )
    }

    // Only the original installer or its private unit fixture can provide a
    // bank. This is not an ownerless registration or public admission API.
    fn start_installed_bank<F, M>(
        bank: RolePollBank<BackgroundRoleInput, F, M, Arc<OriginalLogicalExit>>,
        turn_budget: NonZeroUsize,
        runtime: Handle,
        dispatch: DispatchExecutor,
        backend: Arc<dyn LogicalExecutionBackendPort>,
        namespace: QueryProcessNamespace,
        coordinator_process_id: CoordinatorProcessId,
        config: LogicalExecutionSupervisorConfig,
        clock: Arc<dyn MonotonicClock>,
    ) -> Result<(Self, QueryExecutionClient), WorkError>
    where
        F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
        M: Fn(WorkOwner, BackgroundRoleInput) -> F + Send + 'static,
    {
        let ingress = bank.ingress()?;
        let role_retirement = bank.retirement_observer();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let registry = LogicalExecutionRuntimeRegistry::new();
        let registry_handle = registry.handle();
        let query_ids = Arc::new(ProcessQueryIdAllocator::new(namespace));
        let reclaimer = ReclaimerSlot::default();
        let driver = QueryExecutionDriverHandle {
            reclaimer: reclaimer.clone(),
            ingress,
            dispatch,
            shutdown: shutdown_rx.clone(),
            query_ids,
            backend,
            coordinator_process_id,
            config,
            clock,
            registry: registry_handle.clone(),
        };
        let original_root = OriginalRootPanic::empty();
        let statements = crate::session_control::StatementProgressSlot::empty();
        #[expect(
            clippy::disallowed_methods,
            reason = "The process supervisor service retains its original shutdown channel and JoinHandle; execution effects use the credentialed host."
        )]
        let join = runtime.spawn(run_supervisor_owned(
            registry_handle,
            bank,
            turn_budget,
            shutdown_rx,
            original_root.clone(),
            Arc::clone(&statements),
        ));
        Ok((
            Self {
                shutdown,
                join: Some(join),
                run_outcome: None,
                original_root_failure: std::mem::ManuallyDrop::new(None),
                original_root_panic: std::mem::ManuallyDrop::new(Some(original_root)),
                registry,
                reclaimer,
                statements,
                role_retirement,
                shutdown_complete: false,
            },
            QueryExecutionClient::new(driver),
        ))
    }

    /// Observe only original bank retirement after separately joining this root.
    /// The composing owner keeps the original progress service alive. A packet
    /// handed to the reclaimer can keep its footer charged beyond this root.
    pub fn role_retirement(&self) -> &RoleBackingRetirementObserver {
        &self.role_retirement
    }

    /// Safe borrow; the original failure remains with the actual root owner.
    pub fn original_root_join_failure(&self) -> Option<&tokio::task::JoinError> {
        self.original_root_failure.as_deref()
    }

    pub fn original_root_panic(&self) -> Option<LogicalExecutionRootFailureView<'_>> {
        let original = self.original_root_panic.as_ref()?;
        let view = original.custody();
        if view.guard.is_none() {
            return None;
        }
        Some(LogicalExecutionRootFailureView { original: view })
    }

    pub async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), LogicalExecutionSupervisorShutdownError> {
        self.shutdown.send_replace(true);
        if self.shutdown_complete {
            return Ok(());
        }
        if self.run_outcome.is_none() {
            let join = self
                .join
                .as_mut()
                .expect("unfinished supervisor retains its join handle");
            self.run_outcome = match tokio::time::timeout_at(deadline.into(), join).await {
                Err(_) => return Err(LogicalExecutionSupervisorShutdownError::DeadlineExceeded),
                Ok(Err(error)) => Some(self.receive_original_root_join_failure(error)),
                Ok(Ok(OriginalRootOutcome::Completed(Err(error)))) => {
                    Some(SupervisorRunOutcome::Failed(Box::new(error)))
                }
                Ok(Ok(OriginalRootOutcome::Completed(Ok(())))) => {
                    Some(SupervisorRunOutcome::Completed)
                }
            };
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

        if self.original_root_failure.is_some()
            || self
                .original_root_panic
                .as_ref()
                .is_some_and(OriginalRootPanic::has_failure)
        {
            return Err(LogicalExecutionSupervisorShutdownError::ShutdownCancelled);
        }
        self.shutdown_complete = true;
        match self
            .run_outcome
            .take()
            .expect("registry shutdown follows a collected supervisor outcome")
        {
            SupervisorRunOutcome::Completed => Ok(()),
            SupervisorRunOutcome::Failed(error) => Err(
                LogicalExecutionSupervisorShutdownError::SupervisorFailed(*error),
            ),
            SupervisorRunOutcome::ShutdownCancelled => {
                Err(LogicalExecutionSupervisorShutdownError::ShutdownCancelled)
            }
        }
    }

    fn receive_original_root_join_failure(
        &mut self,
        error: tokio::task::JoinError,
    ) -> SupervisorRunOutcome {
        if error.is_panic() || !error.is_cancelled() || !*self.shutdown.borrow() {
            stop_supervisor("supervisor JoinHandle failed");
        }
        let original = Arc::new(error);
        *self.original_root_failure = Some(Arc::clone(&original));
        self.original_root_panic
            .as_ref()
            .unwrap()
            .retain_join_failure(Arc::clone(&original));
        SupervisorRunOutcome::ShutdownCancelled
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
        self.run_outcome.take();
        self.registry.abandon_for_process_exit();
        // The process owner has irrevocably selected actual process exit.
        // Dispose whole original packets here, never on a normal health reject.
        drop(self.original_root_failure.take());
        if let Some(original) = self.original_root_panic.take() {
            original.dispose_for_process_exit();
        }
        self.shutdown_complete = true;
    }

    #[cfg(test)]
    fn inject_registry_shutdown_error_once(&mut self, error: LogicalExecutionRuntimeRegistryError) {
        self.registry.inject_shutdown_error_once(error);
    }
}

struct QueryExecutionDriverHandle {
    reclaimer: ReclaimerSlot,
    dispatch: DispatchExecutor,
    ingress: RoleIngress<BackgroundRoleInput, Arc<OriginalLogicalExit>>,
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
        let decision = StatementFeedback::bind(request.decision.as_ref(), &self.reclaimer);
        let source =
            OriginalLogicalExit::with_backend(request, decision, Arc::clone(&self.backend));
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
            dispatch: Box::new(super::placement_dispatch::PlacementDispatch {
                executor: self.dispatch.clone(),
                cancellation: cancellation.clone(),
            }),
            source: original.source,
            reply: novarocks_coordination::delivery::StartSink::new(move |started| {
                let _ = reply.send(started.map(crate::api::ExecutionOutputObligation::from_start));
            }),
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

    fn prepare_background_action_in(
        &self,
        owner: &Option<WorkOwner>,
        context: &mut Option<crate::admitted_query_context::QueryExecutionContext>,
        permit: &mut Option<novarocks_workload_control::QueryConcurrencyPermit>,
        action: &mut Option<Box<dyn crate::session_control::GovernedBackgroundAction>>,
        destination: &mut Option<OriginalBackgroundActionInput>,
    ) -> Result<(), QueryExecutionError> {
        use crate::session_control::{BackgroundActionCustody, StatementActionSource};
        if destination.is_some() || action.is_none() || context.is_none() || permit.is_none() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "background original source or destination is unavailable",
            ));
        }
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::Rejected,
                "logical execution supervisor is shutting down",
            ));
        }
        let owner = owner.as_ref().ok_or_else(|| {
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original background Root is absent",
            )
        })?;
        let timeout = BackgroundActionCustody::validate(
            owner,
            context.as_ref().unwrap(),
            permit.as_ref().unwrap(),
        )
        .map_err(work_error)?;
        let requester = owner.cancellation_requester();
        // Allocate all fixed shared headers while the caller's original slots
        // remain intact. There is no callback or asynchronous work here.
        let source = StatementActionSource::empty_background();
        let mut original = OriginalLogicalExit::with_background(Arc::clone(&source));
        Arc::get_mut(&mut original).unwrap().decision = StatementFeedback::bind(
            context.as_ref().unwrap().cancellation().decision(),
            &self.reclaimer,
        );
        let custody = BackgroundActionCustody::take_in(owner, context, permit, timeout)
            .map_err(work_error)?;
        source.install_background(custody, requester, action);
        *destination = Some(OriginalBackgroundActionInput {
            input: Some(BackgroundRoleInput {
                original_exit: Arc::downgrade(&original),
                shutdown: self.shutdown.clone(),
            }),
            context: Some(original),
            issuer: Arc::clone(&self.query_ids.issuer),
        });
        Ok(())
    }
    fn start_background_action_in(
        &self,
        input: &mut Option<OriginalBackgroundActionInput>,
        owner: &mut Option<WorkOwner>,
        ready: &mut Option<crate::session_control::BackgroundActionReady>,
        exit: &mut Option<LogicalExecutionExitObserver>,
    ) -> Result<LogicalExecutionStartAttempt, QueryExecutionError> {
        if ready.is_some() || exit.is_some() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original background receiver is occupied",
            ));
        }
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::Rejected,
                "logical execution supervisor is shutting down",
            ));
        }
        let original = input.as_mut().ok_or_else(|| {
            QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original background source is absent",
            )
        })?;
        if !Arc::ptr_eq(&original.issuer, &self.query_ids.issuer)
            || original.input.is_none()
            || original.context.is_none()
        {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "original background source belongs to another supervisor or is mounted",
            ));
        }
        let context = Arc::clone(original.context.as_ref().unwrap());
        let source = Arc::clone(
            context
                .background
                .as_ref()
                .expect("typed background context"),
        );
        if !owner
            .as_ref()
            .is_some_and(|owner| source.validate_background_owner(owner))
        {
            return Err(QueryExecutionError::new(
                QueryExecutionErrorKind::InvalidRequest,
                "background source requires its exact original Root",
            ));
        }
        let cancellation = owner
            .as_ref()
            .unwrap()
            .scope()
            .cancellation()
            .map_err(work_error)?;
        let attempt = self
            .ingress
            .try_mount_in(owner, &mut original.input, &mut original.context);
        if attempt.result().is_err() {
            return Ok(LogicalExecutionStartAttempt {
                attempt: Some(attempt),
                cancellation: Some(cancellation),
                header: None,
            });
        }
        *ready = Some(crate::session_control::BackgroundActionReady {
            source,
            completed: false,
        });
        *exit = Some(LogicalExecutionExitObserver::new(context));
        Ok(LogicalExecutionStartAttempt {
            attempt: Some(attempt),
            cancellation: None,
            header: input.take(),
        })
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

/// Move-only original background preparation. Keep this in the job's stable
/// input field through acceptance; it owns no second Root or runtime.
pub struct OriginalBackgroundActionInput {
    input: Option<BackgroundRoleInput>,
    context: Option<Arc<OriginalLogicalExit>>,
    issuer: Arc<()>,
}

#[must_use = "Finish the original publication tail after caller locks exit"]
pub struct LogicalExecutionStartAttempt {
    attempt: Option<
        novarocks_workload_control::MountAttempt<BackgroundRoleInput, Arc<OriginalLogicalExit>>,
    >,
    cancellation: Option<novarocks_workload_control::CancellationView>,
    header: Option<OriginalBackgroundActionInput>,
}
impl LogicalExecutionStartAttempt {
    pub fn result(&self) -> Result<(), QueryExecutionError> {
        self.attempt
            .as_ref()
            .unwrap()
            .result()
            .as_ref()
            .map(|_| ())
            .map_err(|e| work_error(e.clone()))
    }
    pub fn finish(mut self) -> Result<(), QueryExecutionError> {
        let result = self.attempt.take().unwrap().finish().map_err(work_error);
        drop(self.cancellation.take());
        drop(self.header.take());
        result
    }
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

/// Input to the one background role factory. The original WorkOwner is
/// supplied separately; these aliases retain their existing runtime owners.
struct BackgroundRoleInput {
    original_exit: Weak<OriginalLogicalExit>,
    shutdown: watch::Receiver<bool>,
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

fn observe_background_completion(
    registry: &LogicalExecutionRuntimeRegistryHandle,
    completion: PollTurnCompletion<Arc<OriginalLogicalExit>, Result<(), QueryExecutionError>>,
) {
    let source = Arc::clone(completion.context());
    let error = match completion.completion() {
        PollCompletion::Ready(output) => output.value().as_ref().err().cloned(),
        PollCompletion::Panicked(_) => Some(QueryExecutionError::from_execution(
            ExecutionFailureInput::new(
                QueryFailureReason::LogicalFailureUnspecified.failure_fact(),
                SafeDetail::truncating("logical execution role panicked"),
                ExecutionFailureSite::Coordinator,
            ),
        )),
    };
    source.role_ended_silent(matches!(
        completion.completion(),
        PollCompletion::Panicked(_)
    ));
    source.retire_background_after_bank_exit_silent(completion.completion());
    let (_, result) = completion.into_parts();
    source.receive_role_silent(&mut Some(result));
    if let Some(error) = error {
        source.report_failure(error);
    }
    source.report_exit(registry.recovery());
    registry.mark_original_exit_ready();
    source.notify();
}

#[cold]
fn stop_supervisor(detail: &'static str) -> ! {
    novarocks_process_stop::stop(
        novarocks_process_stop::Category::SharedCorruption,
        "logical_execution_supervisor",
        detail,
    )
}

/// The bank is an original wrapper local OUTSIDE the caught borrowed service.
/// Generator cleanup inside run_supervisor can never own/drop this bank.
fn run_supervisor_owned<F, M>(
    registry: LogicalExecutionRuntimeRegistryHandle,
    bank: RolePollBank<BackgroundRoleInput, F, M, Arc<OriginalLogicalExit>>,
    turn_budget: NonZeroUsize,
    shutdown: watch::Receiver<bool>,
    retirement: OriginalRootPanic,
    statements: Arc<crate::session_control::StatementProgressSlot>,
) -> impl Future<Output = OriginalRootOutcome> + Send + 'static
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
    M: Fn(WorkOwner, BackgroundRoleInput) -> F + Send + 'static,
{
    // This guard is constructed before returning the root Future. Ordinary
    // cancellation/first-poll loss therefore closes ingress too.
    let mut original_bank = OriginalRootBank {
        bank: std::mem::ManuallyDrop::new(Some(bank)),
        shutdown: shutdown.clone(),
        retirement,
        statements,
    };
    async move {
        let (outcome, cleanup) = {
            let statements = Arc::clone(&original_bank.statements);
            let mut service = Box::pin(run_supervisor(
                registry,
                original_bank.bank_mut(),
                turn_budget,
                shutdown,
                statements,
            ));
            let outcome = std::future::poll_fn(|cx| {
                match catch_unwind(AssertUnwindSafe(|| service.as_mut().poll(cx))) {
                    Ok(Poll::Ready(result)) => Poll::Ready(Ok(result)),
                    Ok(Poll::Pending) => Poll::Pending,
                    Err(primary) => Poll::Ready(Err(primary)),
                }
            })
            .await;
            let cleanup = catch_unwind(AssertUnwindSafe(|| drop(service))).err();
            (outcome, cleanup)
        };
        if outcome.is_err() || cleanup.is_some() {
            stop_supervisor("supervisor poll or service destruction panicked");
        }
        if catch_unwind(AssertUnwindSafe(|| drop(original_bank.take()))).is_err() {
            stop_supervisor("supervisor bank destruction panicked");
        }
        OriginalRootOutcome::Completed(outcome.unwrap_or_else(|_| unreachable!()))
    }
}

async fn run_supervisor<F, M>(
    registry: LogicalExecutionRuntimeRegistryHandle,
    bank: &mut RolePollBank<BackgroundRoleInput, F, M, Arc<OriginalLogicalExit>>,
    turn_budget: NonZeroUsize,
    mut shutdown: watch::Receiver<bool>,
    statements: Arc<crate::session_control::StatementProgressSlot>,
) -> Result<(), QueryExecutionError>
where
    F: Future<Output = Result<(), QueryExecutionError>> + Send + 'static,
    M: Fn(WorkOwner, BackgroundRoleInput) -> F + Send + 'static,
{
    let mut stopping = false;
    let mut original_exit_cursor = super::runtime_registry::OriginalExitCursor::default();
    let mut statement_cursor = crate::session_control::StatementProgressCursor::default();
    loop {
        if !stopping && (*shutdown.borrow() || shutdown.has_changed().is_err()) {
            // The original State serializes this cut with publication. Every
            // already accepted input is visible; later attempts must refuse.
            bank.stop_ingress();
            statements.close();
            stopping = true;
        }

        std::future::poll_fn(|cx| {
            let _ = statements.poll_turn(&mut statement_cursor, turn_budget, cx);
            Poll::Ready(())
        })
        .await;
        if let Some(completion) = bank.progress_turn(turn_budget) {
            observe_background_completion(&registry, completion);
        }
        std::future::poll_fn(|cx| {
            let _ = registry.poll_original_exit_turn(&mut original_exit_cursor, turn_budget, cx);
            Poll::Ready(())
        })
        .await;
        if stopping
            && !bank.has_owned_sources_after_stop().map_err(work_error)?
            && !registry.original_exit_pending()
            && !statements.has_sources()
        {
            break;
        }

        // Every finite service turn yields, including a continuously ready
        // FIFO. None from progress_turn is not an idle certificate: poll_ready
        // registers its original waiter then checks the actual FIFO level.
        tokio::task::yield_now().await;
        tokio::select! {
            biased;
            _ = shutdown.changed(), if !stopping => {}
            _ = registry.original_exit_changed() => {}
            _ = std::future::poll_fn(|cx| statements.poll_turn(&mut statement_cursor, turn_budget, cx)) => {}
            _ = std::future::poll_fn(|cx| registry.poll_original_exit_turn(
                &mut original_exit_cursor, turn_budget, cx)) => {}
            _ = std::future::poll_fn(|cx| bank.poll_ready(cx)) => {}
        }
    }
    Ok(())
}

// This noncapturing function item is the actual production future factory.
// Its concrete input, future and output can be quoted and installed together;
// no dummy future type or caller-provided async closure describes this role.
fn make_background_role(
    owner: WorkOwner,
    input: BackgroundRoleInput,
) -> impl Future<Output = Result<(), QueryExecutionError>> + Send {
    let BackgroundRoleInput {
        original_exit,
        shutdown,
    } = input;
    let source = original_exit
        .upgrade()
        .expect("original background bank context");
    let action = Arc::clone(
        source
            .background
            .as_ref()
            .expect("background source installed"),
    );
    // Synchronous pure move from MountedInput to the stable context,
    // before the borrowed role F exists or any background action poll.
    action.install_background_owner(&mut Some(owner));
    run_background_action_role(action, shutdown)
}
async fn run_background_action_role(
    source: Arc<crate::session_control::StatementActionSource>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), QueryExecutionError> {
    let mut stopping = false;
    loop {
        if !stopping && (*shutdown.borrow() || shutdown.has_changed().is_err()) {
            stopping = true;
            source.stop_background();
        }
        tokio::select! {
            biased;
            result = std::future::poll_fn(|cx| source.poll_background(cx)) => return result,
            _ = shutdown.changed(), if !stopping => {},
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
        BackgroundRoleInput, LogicalExecutionRowsConfig, LogicalExecutionSupervisor,
        LogicalExecutionSupervisorConfig, LogicalExecutionSupervisorShutdownError,
        OriginalRootOutcome, OriginalRootPanic, ProcessQueryIdAllocator,
        QueryExecutionDriverHandle, make_background_role, observe_background_completion,
        run_supervisor_owned, start_cancellation_error,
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
    use novarocks_coordination_types::MonotonicClock;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryProcessNamespace};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    use novarocks_workload_control::{
        CancellationReason, PollCompletion, ResourceConfig, RolePollBank, RootWork, WorkClass,
        WorkError, WorkOwner, WorkRequest, WorkloadConfig, WorkloadControl,
    };
    use std::{
        future::Future,
        num::NonZeroUsize,
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
        task::Poll,
        time::{Duration, Instant},
    };
    use tokio::{runtime::Handle, sync::watch, task::JoinHandle};

    include!("supervisor_neutral_support.rs");
    include!("supervisor_role_bank_fixture.rs");
    include!("supervisor_preinstall_tests.rs");
    include!("supervisor_background_tests.rs");
    include!("supervisor_original_exit_tests.rs");
}
