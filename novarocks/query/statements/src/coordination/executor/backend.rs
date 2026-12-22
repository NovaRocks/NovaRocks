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

//! Backend actions retain the original tickets, owners and borrowed-future causes.
//! The FE carrier supplies work credentials and observes actual work joins.

use super::ExecutorStep;
use crate::api::{
    AttemptStartupOutcome, BackendRowsAttemptRuntime, BoundedRootReadPort, LogicalFuture,
    QueryExecutionError, QueryExecutionErrorKind,
};
#[cfg(test)]
use crate::coordination::schedule::build_attempt_schedule;
use crate::coordination::{
    AttemptSchedule, LogicalExecutionRegistration, LogicalExecutionRuntimeRegistryHandle,
    backend_active_custody::BackendActivationReturnObligation,
    original_exit::{OriginalBackendPreparation, OriginalLogicalExit},
};
use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionFailureInput, ExecutionFailureSite, MonotonicClock,
    MonotonicInstant, QueryFailureReason,
};
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::{SafeDetail, TaskIdentity, failure::FailureProjection};
use novarocks_logical_execution::{
    effect::BackendEffect,
    input::{BackendFact, FailureReport},
};
use novarocks_workload_control::CancellationView;
use std::{
    any::Any,
    collections::{BTreeMap, VecDeque},
    error::Error,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll, Waker},
    time::Instant,
};
use tokio::sync::Mutex as AsyncMutex;

mod cleanup;
pub use cleanup::{
    BackendCleanupActive, BackendCleanupInventory, BackendCleanupPreparation,
    LogicalOwnerFailureObserver,
};

type ActivationKey = (u64, QueryExecutionId, u64);
fn activation_key(identity: AttemptActivationIdentity) -> ActivationKey {
    (
        identity.actor().get(),
        identity.execution(),
        identity.generation(),
    )
}

type PanicPayload = Box<dyn Any + Send>;
type OriginalJoinFailure = Arc<dyn Error + Send + Sync>;
/// Original per-attempt consumer input, not an execution grant or identity.
struct OriginalConsumerStart {
    consumer: Arc<dyn crate::api::InternalComputationConsumer>,
    activation: crate::api::InternalConsumerActivation,
    exit: crate::api::InternalConsumerExitReporter,
    activity: Option<crate::admitted_query_context::ResultCapacityActivityLease>,
}
pub(crate) type RootAckFuture = LogicalFuture<
    'static,
    Result<crate::api::RetainedRootReply, crate::coordination::RootResultFetchFailure>,
>;

/// Exactly two causes per original future: factory/poll and subsequent destruction.
#[derive(Default)]
struct FutureCauses {
    primary: Mutex<Option<PanicPayload>>,
    cleanup: Mutex<Option<PanicPayload>>,
}
impl FutureCauses {
    fn retain(&self, payload: PanicPayload, cleanup: bool) {
        let mut slot = if cleanup {
            &self.cleanup
        } else {
            &self.primary
        }
        .lock()
        .unwrap_or_else(|e| e.into_inner());
        assert!(slot.is_none(), "one cause for each original future phase");
        *slot = Some(payload);
    }
    fn cleanup_failed(&self) -> bool {
        self.cleanup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }
    fn failed(&self) -> bool {
        let primary = self
            .primary
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        primary || self.cleanup_failed()
    }
}

impl fmt::Debug for FutureCauses {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original backend future causes")
    }
}
impl fmt::Display for FutureCauses {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original backend future failed; raw causes retained")
    }
}
impl Error for FutureCauses {}

#[derive(Default)]
struct CleanupFailure {
    reported: Mutex<Option<crate::api::StatementBackendHealthFailure>>,
}
impl fmt::Debug for CleanupFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original installed Cleanup failure")
    }
}
impl fmt::Display for CleanupFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original installed Cleanup failed; typed cause retained")
    }
}
impl Error for CleanupFailure {}

#[derive(Clone, Debug, Eq, PartialEq)]
enum WaitFailure {
    Panicked,
}

/// Ready values reach their original destination before the borrowed F is dropped.
/// The carrier never aborts this wrapper: its actual Join is a separate receipt.
async fn poll_original<T>(
    mut future: LogicalFuture<'_, T>,
    causes: &FutureCauses,
    mut receive: impl FnMut(T),
) -> Result<(), WaitFailure> {
    let result = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(Poll::Ready(value)) => {
                receive(value);
                Poll::Ready(Ok(()))
            }
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => {
                causes.retain(payload, false);
                Poll::Ready(Err(WaitFailure::Panicked))
            }
        }
    })
    .await;
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(future))) {
        causes.retain(payload, true);
    }
    result
}

struct PreparedAttempt {
    schedule: Arc<AttemptSchedule>,
    activation_started: Option<AttemptActivationIdentity>,
    terminal_cut: Option<(
        AttemptActivationIdentity,
        MonotonicInstant,
        MonotonicInstant,
    )>,
}
struct OriginalRootRead {
    port: Arc<dyn BoundedRootReadPort>,
    root: TaskIdentity,
    attempted: bool,
    closing: bool,
    sealed: bool,
    failure: Option<QueryExecutionError>,
    // The sole failed-owner continuation may await the original action.
    // This inline observer grants no second callback or execution capacity.
    close_waiter: Option<Waker>,
}
impl OriginalRootRead {
    fn from_rows(rows: &BackendRowsAttemptRuntime) -> Self {
        Self {
            port: rows.binding.port.clone(),
            root: rows.binding.frontier.root(),
            attempted: false,
            closing: false,
            sealed: false,
            failure: None,
            close_waiter: None,
        }
    }
}
struct OriginalReadCloseProgress<'a> {
    backend: &'a BackendExecutor,
    activation: AttemptActivationIdentity,
}
impl Drop for OriginalReadCloseProgress<'_> {
    fn drop(&mut self) {
        let waiter = {
            let mut storage = self.backend.lock();
            let original = storage
                .active_mut(self.activation)
                .and_then(|active| active.read.as_mut())
                .expect("same original in-flight read close");
            original.closing = false;
            original.close_waiter.take()
        };
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}
struct ActiveOriginal {
    owner: Arc<AsyncMutex<BackendActivationReturnObligation>>,
    rows: Option<BackendRowsAttemptRuntime>,
    read: Option<OriginalRootRead>,
    terminal_cut: Option<(MonotonicInstant, MonotonicInstant)>,
    streamed_success: bool,
    computation_ready: Option<crate::api::ComputationReadyToken>,
    run_started: bool,
    resources_exited: bool,
    cleanup_adopted: bool,
    dormant_retired_for_cleanup: bool,
    cleanup_failure: Arc<CleanupFailure>,
}
struct Storage {
    prepared: PreparedAttempt,
    dormant_execution: Option<QueryExecutionId>,
    cleaned_dormant_execution: Option<QueryExecutionId>,
    active: Option<ActiveOriginal>,
    causes: BTreeMap<(QueryExecutionId, u8), Arc<FutureCauses>>,
    tails: BTreeMap<(ActivationKey, OriginalTailKind), Arc<OriginalTailSlot>>,
    ready_tails: VecDeque<(ActivationKey, OriginalTailKind)>,
}

impl Storage {
    fn record_terminal_cut(
        &mut self,
        initial: AttemptActivationIdentity,
        activation: AttemptActivationIdentity,
        cut: MonotonicInstant,
        deadline: MonotonicInstant,
    ) -> Result<(), QueryExecutionError> {
        if activation != initial {
            return Err(protocol(
                "terminal cut has another original activation identity",
            ));
        }
        let prepared = &mut self.prepared;
        let original = prepared
            .terminal_cut
            .get_or_insert((activation, cut, deadline));
        if original.0 != activation {
            return Err(protocol(
                "terminal cut belongs to another prepared generation",
            ));
        }
        original.2 = original.2.min(deadline);
        if let Some(active) = self.active.as_mut() {
            let current = active.terminal_cut.get_or_insert((original.1, original.2));
            current.1 = current.1.min(original.2);
        }
        Ok(())
    }
    fn active(&self, activation: AttemptActivationIdentity) -> Option<&ActiveOriginal> {
        self.active
            .as_ref()
            .filter(|_| self.prepared.activation_started == Some(activation))
    }
    fn active_mut(&mut self, activation: AttemptActivationIdentity) -> Option<&mut ActiveOriginal> {
        self.active
            .as_mut()
            .filter(|_| self.prepared.activation_started == Some(activation))
    }
    fn original_terminal_cut(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Option<(MonotonicInstant, MonotonicInstant)> {
        self.prepared
            .terminal_cut
            .filter(|(identity, _, _)| *identity == activation)
            .map(|(_, cut, deadline)| (cut, deadline))
    }
}

/// Owns application originals only. It never creates an execution identity.
/// Construction consumes references to the originals already established before install.
pub struct BackendExecutor {
    installed: Arc<dyn crate::api::BackendInstalledAttemptPort>,
    body: Arc<AsyncMutex<OriginalBackendPreparation>>,
    original_exit: Weak<OriginalLogicalExit>,
    registry: LogicalExecutionRuntimeRegistryHandle,
    registration: Arc<LogicalExecutionRegistration>,
    initial_activation: AttemptActivationIdentity,
    clock: Arc<dyn MonotonicClock>,
    cancellation: CancellationView,
    storage: Mutex<Storage>,
    tail_ready: futures::task::AtomicWaker,
}
impl BackendExecutor {
    /// Adopt only an already successful original output for physical cleanup.
    /// None means no pending output was present, never that resources exited.
    /// The passive identity comes from the original Activate action, while the
    /// actual owner/rows come from its same Pending and original custody slot.
    pub fn adopt_pending_activation_for_cleanup(
        &self,
    ) -> LogicalFuture<'_, Result<Option<AttemptActivationIdentity>, QueryExecutionError>> {
        Box::pin(async move {
            let mut body = self.body.lock().await;
            let Some(pending) = body.pending_activated.as_ref() else {
                return Ok(None);
            };
            let execution = pending.staged_execution().ok_or_else(|| {
                super::super::PendingBackendCleanupRefusal::NotStaged.query_error()
            })?;
            let activation = {
                let storage = self.lock();
                let activation = storage
                    .prepared
                    .activation_started
                    .filter(|a| a.execution() == execution)
                    .ok_or_else(|| {
                        protocol("staged cleanup has no original Activate action identity")
                    })?;
                if storage.active(activation).is_some() {
                    return Err(protocol(
                        "staged cleanup already has an active original owner",
                    ));
                }
                activation
            };
            let original_exit = self.original_exit.upgrade().ok_or_else(|| {
                super::super::PendingBackendCleanupRefusal::ForeignSource.query_error()
            })?;
            let (owner, rows) = self
                .registry
                .take_pending_backend_for_cleanup(
                    &self.registration,
                    &original_exit,
                    &self.body,
                    &mut body.pending_activated,
                )
                .map_err(super::super::PendingBackendCleanupRefusal::query_error)?;
            let mut storage = self.lock();
            let terminal_cut = storage.original_terminal_cut(activation);
            if storage.active(activation).is_some() {
                // The unique original body loan excludes a second transfer.
                // A carrier invariant must not replace/drop an existing owner.
                std::mem::forget((owner, rows));
                std::process::abort();
            }
            storage.active = Some(ActiveOriginal {
                owner: Arc::new(AsyncMutex::new(owner)),
                read: rows.as_ref().map(OriginalRootRead::from_rows),
                rows,
                terminal_cut,
                streamed_success: false,
                computation_ready: None,
                run_started: false,
                resources_exited: false,
                cleanup_adopted: true,
                dormant_retired_for_cleanup: false,
                cleanup_failure: Arc::new(CleanupFailure::default()),
            });
            // No AttemptActivated, registry activation, dormant-converged or
            // local/remote exit fact is emitted by this cleanup-only transfer.
            Ok(Some(activation))
        })
    }
    /// Physically retire only the original dormant wrapper left beside an
    /// adopted output. No converge/RPC is rerun and no remote fact is emitted.
    /// An earlier unproven Drop stays unproven; owner absence is not success.
    pub fn retire_adopted_dormant_for_cleanup(
        &self,
        activation: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async move {
            let mut body = self.body.lock().await;
            {
                let storage = self.lock();
                let original = storage
                    .active(activation)
                    .filter(|original| original.cleanup_adopted)
                    .ok_or_else(|| {
                        protocol("dormant cleanup has no exact adopted original owner")
                    })?;
                if original.dormant_retired_for_cleanup {
                    return Ok(());
                }
                if storage.dormant_execution != Some(activation.execution()) {
                    return Err(protocol(
                        "adopted dormant cleanup has another original execution",
                    ));
                }
            }
            let causes = self.causes(activation.execution(), 24);
            match catch_unwind(AssertUnwindSafe(|| body.dormant.retire())) {
                Ok(Ok(())) => {
                    let mut storage = self.lock();
                    storage
                        .active_mut(activation)
                        .expect("same original adopted owner")
                        .dormant_retired_for_cleanup = true;
                    storage.dormant_execution = None;
                    Ok(())
                }
                Ok(Err(())) => Err(panic_error(
                    "original adopted dormant Drop remains unproven",
                )),
                Err(original) => {
                    causes.retain(original, true);
                    Err(panic_error("original adopted dormant Drop panicked"))
                }
            }
        })
    }
    /// Notify the same original outer owner without replacing Ready, result
    /// delivery, a physical Join, or encoding this typed cause as a panic.
    pub fn record_owner_failure(&self, error: QueryExecutionError) -> bool {
        self.owner_failure_observer().report(error)
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "the constructor receives distinct original owners"
    )]
    pub(in crate::coordination) fn new(
        installed: Arc<dyn crate::api::BackendInstalledAttemptPort>,
        body: Arc<AsyncMutex<OriginalBackendPreparation>>,
        original_exit: Weak<OriginalLogicalExit>,
        registry: LogicalExecutionRuntimeRegistryHandle,
        registration: Arc<LogicalExecutionRegistration>,
        initial_activation: AttemptActivationIdentity,
        initial_schedule: Arc<AttemptSchedule>,
        clock: Arc<dyn MonotonicClock>,
        cancellation: CancellationView,
    ) -> Self {
        let storage = Storage {
            dormant_execution: Some(initial_schedule.execution()),
            active: None,
            cleaned_dormant_execution: None,
            causes: BTreeMap::new(),
            tails: BTreeMap::new(),
            ready_tails: VecDeque::new(),
            prepared: PreparedAttempt {
                schedule: initial_schedule,
                terminal_cut: None,
                activation_started: None,
            },
        };
        Self {
            installed,
            body,
            original_exit,
            registry,
            registration,
            initial_activation,
            clock,
            cancellation,
            storage: Mutex::new(storage),
            tail_ready: futures::task::AtomicWaker::new(),
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Storage> {
        self.storage.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Original recorded metadata only; absence grants no exit or promise.
    pub fn original_computation_ready(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<Option<crate::api::ComputationReadyToken>, QueryExecutionError> {
        let original = self
            .lock()
            .active(activation)
            .and_then(|row| row.computation_ready);
        if original.is_some_and(|cut| cut.activation() != activation) {
            return Err(protocol(
                "original recorded computation cut has a foreign activation",
            ));
        }
        Ok(original)
    }
    fn causes(&self, execution: QueryExecutionId, kind: u8) -> Arc<FutureCauses> {
        Arc::clone(self.lock().causes.entry((execution, kind)).or_default())
    }
    pub(crate) fn take_rows(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<Option<BackendRowsAttemptRuntime>, QueryExecutionError> {
        self.lock()
            .active_mut(activation)
            .map(|active| active.rows.take())
            .ok_or_else(|| protocol("backend rows belong to another activation"))
    }
    fn original_backend_failed(&self, execution: QueryExecutionId) -> bool {
        self.lock()
            .causes
            .range((execution, 0)..=(execution, u8::MAX))
            .any(|(_, causes)| causes.failed())
    }
    pub fn has_unhandled_failure(&self) -> bool {
        let storage = self.lock();
        storage.causes.values().any(|cause| cause.failed())
            || storage.active.iter().any(|active| {
                active
                    .cleanup_failure
                    .reported
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_some()
            })
            || storage.tails.values().any(|tail| tail.failed())
    }
    /// Shares only the already-allocated original cause slot with health custody.
    /// The packet has no strong edge back to this executor or the registry.
    pub fn failure_source(&self) -> Option<Arc<dyn Error + Send + Sync>> {
        let storage = self.lock();
        for causes in storage.causes.values() {
            if causes.failed() {
                return Some(Arc::clone(causes) as Arc<dyn Error + Send + Sync>);
            }
        }
        for active in storage.active.iter() {
            if active
                .cleanup_failure
                .reported
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
            {
                return Some(Arc::clone(&active.cleanup_failure) as Arc<dyn Error + Send + Sync>);
            }
        }
        for tail in storage.tails.values() {
            if tail.failed() {
                return Some(Arc::clone(tail) as Arc<dyn Error + Send + Sync>);
            }
        }
        None
    }
    /// The writer starts the protocol and registers Ready on the attempt
    /// after this executor has recorded the matching application ownership.
    pub fn start(self: &Arc<Self>, effect: BackendEffect) -> ExecutorStep<'static, BackendFact> {
        match effect {
            BackendEffect::ActivateAttempt { .. }
            | BackendEffect::FinishResources { .. }
            | BackendEffect::AbandonResources { .. }
            | BackendEffect::RetirePreparation => {
                let owner = Arc::clone(self);
                ExecutorStep::Wait(Box::pin(async move { owner.execute(effect).await }))
            }
            BackendEffect::SealRootRead { activation, .. } => {
                let fact = catch_unwind(AssertUnwindSafe(|| self.apply(effect))).unwrap_or_else(
                    |payload| {
                        self.causes(activation.execution(), 24)
                            .retain(payload, false);
                        failed(activation.execution(), panic_error("Action panicked"))
                    },
                );
                ExecutorStep::Done(fact)
            }
            _ => ExecutorStep::Done(self.apply(effect)),
        }
    }

    fn apply(&self, effect: BackendEffect) -> BackendFact {
        match effect {
            BackendEffect::RecordTerminalCut {
                activation,
                cut,
                remote_deadline,
            } => {
                match self.lock().record_terminal_cut(
                    self.initial_activation,
                    activation,
                    cut,
                    remote_deadline,
                ) {
                    Ok(()) => BackendFact::Applied,
                    Err(error) => failed(activation.execution(), error),
                }
            }
            BackendEffect::RecordStreamingSuccess { activation } => {
                let mut storage = self.lock();
                match storage.active_mut(activation) {
                    Some(active) => {
                        active.streamed_success = true;
                        BackendFact::Applied
                    }
                    None => failed(
                        activation.execution(),
                        protocol("streaming success has no original active owner"),
                    ),
                }
            }
            BackendEffect::RecordComputationReady { cut } => {
                let token = crate::api::ComputationReadyToken::from_runtime_cut(cut);
                {
                    let mut storage = self.lock();
                    if cut.activation != self.initial_activation
                        || storage.prepared.schedule.root() != cut.root
                    {
                        return failed(
                            cut.activation.execution(),
                            protocol("computation cut has another original root"),
                        );
                    }
                    let Some(active) = storage.active_mut(cut.activation) else {
                        return failed(
                            cut.activation.execution(),
                            protocol("computation cut has no exact original activation"),
                        );
                    };
                    if active
                        .computation_ready
                        .is_some_and(|original| original != token)
                    {
                        return failed(
                            cut.activation.execution(),
                            protocol("computation readiness differs from its original frozen cut"),
                        );
                    }
                    active.computation_ready = Some(token);
                    let terminal = active
                        .terminal_cut
                        .get_or_insert((cut.cut, cut.convergence_deadline));
                    terminal.1 = terminal.1.min(cut.convergence_deadline);
                }
                BackendFact::Applied
            }
            BackendEffect::RunAttempt { activation } => match self.register_run(activation) {
                BackendFact::Applied => BackendFact::RunCompleted { activation },
                result => result,
            },
            BackendEffect::SealRootRead { activation, sealed } => {
                match self.begin_seal(activation, sealed, None) {
                    Poll::Ready(port) => self.complete_seal(activation, sealed, port),
                    Poll::Pending => unreachable!("a writer does not register a concurrent waiter"),
                }
            }
            BackendEffect::ActivateAttempt { .. }
            | BackendEffect::FinishResources { .. }
            | BackendEffect::AbandonResources { .. }
            | BackendEffect::RetirePreparation => {
                unreachable!("waiting action routed as a synchronous action")
            }
        }
    }
    pub fn execute(&self, effect: BackendEffect) -> LogicalFuture<'_, BackendFact> {
        let (execution, kind, run) = match &effect {
            BackendEffect::ActivateAttempt { activation, .. } => {
                (activation.execution(), 10, false)
            }
            BackendEffect::RunAttempt { activation } => (activation.execution(), 11, true),
            BackendEffect::SealRootRead { activation, .. } => (activation.execution(), 24, false),
            BackendEffect::FinishResources { activation } => (activation.execution(), 17, false),
            BackendEffect::AbandonResources { activation } => (activation.execution(), 18, false),
            BackendEffect::RecordTerminalCut { activation, .. } => {
                (activation.execution(), 20, false)
            }
            BackendEffect::RecordStreamingSuccess { activation } => {
                (activation.execution(), 21, false)
            }
            BackendEffect::RetirePreparation => (self.registration.initial_execution(), 22, false),
            BackendEffect::RecordComputationReady { cut } => {
                (cut.activation.execution(), 23, false)
            }
        };
        let run_activation = match &effect {
            BackendEffect::RunAttempt { activation } => Some(*activation),
            _ => None,
        };
        Box::pin(async move {
            let causes = self.causes(execution, kind);
            let mut result = None;
            let outcome = poll_original(self.execute_inner(effect), &causes, |fact| {
                result = Some(fact)
            })
            .await;
            if run && causes.failed() {
                let activation =
                    run_activation.expect("RunAttempt carries its original activation");
                return match result {
                    Some(BackendFact::Failed { failure, .. })
                    | Some(BackendFact::RunFailed { failure, .. }) => BackendFact::RunFailed {
                        activation,
                        failure,
                    },
                    _ => BackendFact::RunFailed {
                        activation,
                        failure: report(panic_error("Attempt run panicked")),
                    },
                };
            }
            match (outcome, result) {
                (Ok(()), Some(fact)) => fact,
                _ if run => BackendFact::RunFailed {
                    activation: run_activation.expect("RunAttempt carries its original activation"),
                    failure: report(panic_error("Attempt run panicked")),
                },
                _ => failed(execution, panic_error("Action panicked")),
            }
        })
    }
    fn execute_inner(&self, effect: BackendEffect) -> LogicalFuture<'_, BackendFact> {
        Box::pin(async move {
            match effect {
                BackendEffect::ActivateAttempt { activation } => self.activate(activation).await,
                BackendEffect::RunAttempt { activation } => self.run(activation).await,
                BackendEffect::SealRootRead { activation, sealed } => {
                    self.seal_root_read(activation, sealed).await
                }
                BackendEffect::FinishResources { activation }
                | BackendEffect::AbandonResources { activation } => {
                    self.finish_resources(activation).await
                }
                BackendEffect::RecordComputationReady { cut } => {
                    if let failure @ BackendFact::Failed { .. } =
                        self.apply(BackendEffect::RecordComputationReady { cut })
                    {
                        return failure;
                    }
                    let token = crate::api::ComputationReadyToken::from_runtime_cut(cut);
                    let causes = self.causes(cut.activation.execution(), 25);
                    let installed = &self.installed;
                    let future =
                        match catch_unwind(AssertUnwindSafe(move || installed.record_ready(token)))
                        {
                            Ok(future) => future,
                            Err(payload) => {
                                causes.retain(payload, false);
                                return failed(
                                    cut.activation.execution(),
                                    panic_error("backend computation-ready registration panicked"),
                                );
                            }
                        };
                    let mut returned = None;
                    let outcome =
                        poll_original(future, &causes, |result| returned = Some(result)).await;
                    match returned {
                        Some(Err(error)) => failed(cut.activation.execution(), error),
                        Some(Ok(())) if outcome.is_ok() && !causes.failed() => BackendFact::Applied,
                        _ => failed(
                            cut.activation.execution(),
                            panic_error("backend computation-ready registration remains unproven"),
                        ),
                    }
                }
                immediate @ (BackendEffect::RecordTerminalCut { .. }
                | BackendEffect::RecordStreamingSuccess { .. }) => self.apply(immediate),
                BackendEffect::RetirePreparation => {
                    let mut body = self.body.lock().await;
                    let Some(session) = body.session.as_mut() else {
                        return failed(
                            self.registration.initial_execution(),
                            protocol("original Session is absent"),
                        );
                    };
                    let causes = self.causes(self.registration.initial_execution(), 5);
                    match catch_unwind(AssertUnwindSafe(|| session.retire_preparation())) {
                        Ok(()) => BackendFact::Applied,
                        Err(payload) => {
                            causes.retain(payload, false);
                            failed(
                                self.registration.initial_execution(),
                                panic_error("Preparation destruction panicked"),
                            )
                        }
                    }
                }
            }
        })
    }

    async fn activate(&self, activation: AttemptActivationIdentity) -> BackendFact {
        let execution = activation.execution();
        if activation != self.initial_activation {
            return failed(
                execution,
                protocol("Activate has a foreign activation identity"),
            );
        }
        let schedule = {
            let mut storage = self.lock();
            if storage.prepared.activation_started.is_some() {
                return failed(
                    execution,
                    protocol("the original Activate action was already issued"),
                );
            }
            storage.prepared.activation_started = Some(activation);
            Arc::clone(&storage.prepared.schedule)
        };
        let mut reservation = match self.registry.reserve_active_backend_owner(
            &self.registration,
            execution,
            schedule.node_executions(),
        ) {
            Ok(reservation) => reservation,
            Err(error) => {
                return failed(
                    execution,
                    projected(error.failure_fact(), error.safe_detail()),
                );
            }
        };
        let causes = self.causes(execution, 0);
        let mut body = self.body.lock().await;
        let OriginalBackendPreparation {
            dormant,
            pending_activated,
            ..
        } = &mut *body;
        if pending_activated.is_some() {
            return failed(
                execution,
                protocol("an original activation output is already staged"),
            );
        }
        let Some((owner, original_panic, original_health)) = dormant.activation_parts() else {
            return failed(
                execution,
                protocol("original dormant activation owner is unavailable"),
            );
        };
        let future = match start_activation(
            owner,
            activation,
            &schedule,
            self.cancellation.clone(),
            original_panic,
        ) {
            Ok(future) => future,
            Err(error) => return failed(execution, error),
        };
        let mut refusal = None;
        let outcome = poll_original(future, &causes, |result| match result {
            Ok(activated) => reservation.receive_activated_in(pending_activated, activated),
            Err(error) => match error.into_result() {
                Ok(original) => refusal = Some(original),
                Err(original) => {
                    assert!(
                        original_health.is_none(),
                        "one original activation health result"
                    );
                    *original_health =
                        Some(crate::api::DormantConvergenceFailure::Reported(original));
                }
            },
        })
        .await;
        if let Some(original) = dormant.convergence_failure().cloned() {
            let detail = original.detail();
            drop(body);
            if let Some(source) = self.original_exit.upgrade() {
                source.report_failure(protocol(detail));
                source.retain_original(self.registry.recovery(), Some(Box::new(original)));
            }
            return failed(
                execution,
                QueryExecutionError::new(QueryExecutionErrorKind::Failed, detail),
            );
        }
        if let Some(failure) = refusal {
            return BackendFact::Failed {
                execution,
                failure: FailureReport::from_attempt(&failure),
            };
        }
        if outcome.is_err() || causes.failed() {
            // If Ready succeeded, the same output is still in its original stable slot.
            if pending_activated.is_some() {
                let _ =
                    reservation.stage_activated_in(activation, schedule.root(), pending_activated);
            }
            return failed(execution, panic_error("Attempt activation panicked"));
        }
        if let Err(error) =
            reservation.stage_activated_in(activation, schedule.root(), pending_activated)
        {
            return failed(execution, error);
        }
        match catch_unwind(AssertUnwindSafe(|| dormant.retire())) {
            Ok(Ok(())) => (),
            Ok(Err(())) => {
                return failed(
                    execution,
                    panic_error("backend dormant owner destruction is unproven"),
                );
            }
            Err(payload) => {
                causes.retain(payload, false);
                return failed(
                    execution,
                    panic_error("backend dormant owner destruction panicked"),
                );
            }
        }
        let (owner, rows) = match reservation.finish_activated_in(pending_activated) {
            Ok(parts) => parts,
            Err(error) => return failed(execution, error),
        };
        let root = rows.as_ref().map(|_| schedule.root());
        {
            let mut storage = self.lock();
            let terminal_cut = storage.original_terminal_cut(activation);
            storage.dormant_execution = None;
            storage.active = Some(ActiveOriginal {
                owner: Arc::new(AsyncMutex::new(owner)),
                read: rows.as_ref().map(OriginalRootRead::from_rows),
                rows,
                terminal_cut,
                streamed_success: false,
                computation_ready: None,
                run_started: false,
                resources_exited: false,
                cleanup_adopted: false,
                dormant_retired_for_cleanup: false,
                cleanup_failure: Arc::new(CleanupFailure::default()),
            });
        }
        if let Err(error) = self
            .registry
            .register_runtime_activation(&self.registration, activation)
        {
            return failed(
                execution,
                projected(error.failure_fact(), error.safe_detail()),
            );
        }
        BackendFact::AttemptActivated { activation, root }
    }

    fn register_run(&self, activation: AttemptActivationIdentity) -> BackendFact {
        let exited = {
            let mut storage = self.lock();
            let Some(active) = storage.active_mut(activation) else {
                return failed(
                    activation.execution(),
                    protocol("backend run has no exact original activation"),
                );
            };
            if active.run_started {
                return failed(
                    activation.execution(),
                    protocol("backend run was already issued"),
                );
            }
            active.run_started = true;
            active.resources_exited
        };
        if exited {
            BackendFact::RunCompleted { activation }
        } else {
            BackendFact::Applied
        }
    }

    async fn run(&self, activation: AttemptActivationIdentity) -> BackendFact {
        match self.register_run(activation) {
            BackendFact::Applied => {}
            result => return result,
        }
        let causes = self.causes(activation.execution(), 1);
        let installed = &self.installed;
        let future = match catch_unwind(AssertUnwindSafe(move || installed.start(activation))) {
            Ok(future) => future,
            Err(payload) => {
                causes.retain(payload, false);
                return BackendFact::RunFailed {
                    activation,
                    failure: report(panic_error("Attempt run panicked")),
                };
            }
        };
        let mut result = None;
        let outcome = poll_original(future, &causes, |value| result = Some(value)).await;
        let supervision_failed = outcome.is_err() || causes.failed();
        if supervision_failed && let Some(source) = self.original_exit.upgrade() {
            for cleanup in [false, true] {
                let mut payload = if cleanup {
                    &causes.cleanup
                } else {
                    &causes.primary
                }
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
                source.retain_run_panic_silent(&mut payload, cleanup);
                if let Some(payload) = payload {
                    causes.retain(payload, cleanup);
                }
            }
        }
        project_start_result(activation, result, supervision_failed)
    }

    pub(crate) fn retained_read_root(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Option<TaskIdentity> {
        self.lock()
            .active(activation)
            .and_then(|active| active.read.as_ref())
            .map(|read| read.root)
    }
    async fn seal_root_read(
        &self,
        activation: AttemptActivationIdentity,
        sealed: novarocks_execution_types::root_lifetime::RootReadSealed,
    ) -> BackendFact {
        let port = std::future::poll_fn(|cx| {
            self.begin_seal(activation, sealed, Some(cx.waker().clone()))
        })
        .await;
        self.complete_seal(activation, sealed, port)
    }

    fn begin_seal(
        &self,
        activation: AttemptActivationIdentity,
        sealed: novarocks_execution_types::root_lifetime::RootReadSealed,
        waiter: Option<Waker>,
    ) -> Poll<Result<Option<Arc<dyn BoundedRootReadPort>>, QueryExecutionError>> {
        let mut previous = None;
        let result = {
            let mut storage = self.lock();
            let Some(original) = storage
                .active_mut(activation)
                .and_then(|active| active.read.as_mut())
            else {
                return Poll::Ready(Err(protocol(
                    "original read close has no exact retained port",
                )));
            };
            if original.root != sealed.task()
                || sealed.task().query_execution_id() != activation.execution()
            {
                return Poll::Ready(Err(protocol("original read close has a foreign root")));
            }
            if original.closing {
                let Some(waiter) = waiter else {
                    return Poll::Ready(Err(protocol("original read close is still in progress")));
                };
                previous = original.close_waiter.replace(waiter);
                Poll::Pending
            } else if original.sealed {
                Poll::Ready(Ok(None))
            } else if original.attempted {
                Poll::Ready(Err(original.failure.clone().unwrap_or_else(|| {
                    protocol("original read close remains unproven")
                })))
            } else {
                // Never repeat a possibly partial opaque callback after refusal or
                // panic. The original action's custody retains its raw outcome.
                original.attempted = true;
                original.closing = true;
                Poll::Ready(Ok(Some(original.port.clone())))
            }
        };
        drop(previous);
        result
    }

    fn complete_seal(
        &self,
        activation: AttemptActivationIdentity,
        sealed: novarocks_execution_types::root_lifetime::RootReadSealed,
        port: Result<Option<Arc<dyn BoundedRootReadPort>>, QueryExecutionError>,
    ) -> BackendFact {
        let port = match port {
            Ok(Some(port)) => port,
            Ok(None) => return BackendFact::Applied,
            Err(error) => return failed(activation.execution(), error),
        };
        let _original_progress = OriginalReadCloseProgress {
            backend: self,
            activation,
        };
        if let Err(error) = port.seal(sealed) {
            self.lock()
                .active_mut(activation)
                .and_then(|active| active.read.as_mut())
                .expect("same original refused read close")
                .failure = Some(error.clone());
            return failed(activation.execution(), error);
        }
        self.lock()
            .active_mut(activation)
            .expect("same original read-close record")
            .read
            .as_mut()
            .expect("same original read port")
            .sealed = true;
        BackendFact::Applied
    }
    async fn finish_resources(&self, activation: AttemptActivationIdentity) -> BackendFact {
        if activation != self.initial_activation {
            return failed(
                activation.execution(),
                protocol("Resource cleanup has a foreign activation identity"),
            );
        }
        if self
            .lock()
            .active(activation)
            .is_some_and(|active| active.read.as_ref().is_some_and(|read| !read.sealed))
        {
            return failed(
                activation.execution(),
                protocol("original root read admission has not closed"),
            );
        }
        let active = {
            let mut storage = self.lock();
            storage.active_mut(activation).map(|active| {
                (
                    Arc::clone(&active.owner),
                    active.rows.take(),
                    active.terminal_cut,
                    Arc::clone(&active.cleanup_failure),
                    active.resources_exited,
                )
            })
        };
        if let Some((owner, rows, terminal, reported, exited)) = active {
            if exited {
                return BackendFact::Applied;
            }
            if let Some(failure) = reported
                .reported
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            {
                return failed(
                    activation.execution(),
                    QueryExecutionError::new(QueryExecutionErrorKind::Failed, failure.detail()),
                );
            }
            let Some(_) = terminal else {
                return failed(
                    activation.execution(),
                    protocol("active cleanup has no original absolute terminal cut"),
                );
            };
            drop(rows);
            let mut original = owner.lock().await;
            let causes = self.causes(activation.execution(), 7);
            if causes.failed() {
                return failed(
                    activation.execution(),
                    panic_error("Installed resource cleanup remains unproven"),
                );
            }
            let future = match catch_unwind(AssertUnwindSafe(|| {
                self.installed.resources_exited(activation)
            })) {
                Ok(future) => future,
                Err(payload) => {
                    causes.retain(payload, false);
                    return failed(
                        activation.execution(),
                        panic_error("Installed resource cleanup panicked"),
                    );
                }
            };
            let mut completed = false;
            let outcome = poll_original(future, &causes, |value| match value {
                Ok(()) => completed = true,
                Err(failure) => {
                    *reported.reported.lock().unwrap_or_else(|e| e.into_inner()) = Some(failure)
                }
            })
            .await;
            let received_failure = reported
                .reported
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(failure) = received_failure {
                let detail = failure.detail();
                original.retain_unclosed(failure);
                drop(original);
                return failed(
                    activation.execution(),
                    QueryExecutionError::new(QueryExecutionErrorKind::Failed, detail),
                );
            }
            if outcome.is_err() || causes.failed() || !completed {
                return failed(
                    activation.execution(),
                    panic_error("Installed resource cleanup is unproven"),
                );
            }
            let progress = original.retire_local();
            if let Some(active) = self.lock().active_mut(activation) {
                active.resources_exited = true;
            }
            drop(original);
            progress.notify_waiters();
            BackendFact::Applied
        } else {
            let dormant = self.lock().dormant_execution;
            if dormant != Some(activation.execution()) {
                return failed(
                    activation.execution(),
                    protocol("resource cleanup has no exact original Owner"),
                );
            }
            // The deadline controls remote tracking only. Never time out a local
            // original owner and call its resources exited.
            self.cleanup_dormant(activation.execution()).await
        }
    }
    async fn cleanup_dormant(&self, execution: QueryExecutionId) -> BackendFact {
        {
            let storage = self.lock();
            if storage.active.is_some() || storage.dormant_execution != Some(execution) {
                return failed(
                    execution,
                    protocol("dormant cleanup requires the original unactivated owner"),
                );
            }
        }
        let causes = self.causes(execution, 6);
        let mut body = self.body.lock().await;
        if body.pending_activated.is_some() {
            return failed(
                execution,
                protocol("dormant cleanup still retains a successful original active output"),
            );
        }
        let custody = &mut body.dormant;
        if custody.convergence_completed() {
            return if custody.has_failure() || self.original_backend_failed(execution) {
                failed(
                    execution,
                    panic_error("backend dormant cleanup retains an original failure"),
                )
            } else {
                BackendFact::DormantConverged { execution }
            };
        }
        if let Some(original) = custody.convergence_failure() {
            return failed(
                execution,
                QueryExecutionError::new(QueryExecutionErrorKind::Failed, original.detail()),
            );
        }
        if causes.failed() {
            custody.record_convergence_unproven();
            return failed(
                execution,
                panic_error("original dormant cleanup remains unproven"),
            );
        }
        if custody.convergence_panic().is_some() {
            return failed(
                execution,
                protocol("original dormant cleanup remains unproven"),
            );
        }
        let Some((owner, original)) = custody.convergence_parts() else {
            return failed(
                execution,
                protocol("original dormant cleanup source is unavailable"),
            );
        };
        let cancellation = self.cancellation.clone();
        let future = match catch_unwind(AssertUnwindSafe(move || owner.converge(cancellation))) {
            Ok(future) => future,
            Err(payload) => {
                *original = Some(crate::api::DormantConvergenceFailure::PollPanic(payload));
                return failed(
                    execution,
                    panic_error("backend dormant attempt convergence panicked"),
                );
            }
        };
        let mut succeeded = false;
        let outcome = poll_original(future, &causes, |result| match result {
            Ok(()) => succeeded = true,
            Err(failure) => {
                *original = Some(crate::api::DormantConvergenceFailure::Reported(failure))
            }
        })
        .await;
        if succeeded && outcome.is_ok() && !causes.failed() {
            custody.record_convergence_completed();
        } else {
            custody.record_convergence_unproven();
        }
        if outcome.is_err()
            || causes.failed()
            || custody.has_failure()
            || self.original_backend_failed(execution)
            || !succeeded
        {
            if let Some(original) = custody.convergence_failure() {
                return failed(
                    execution,
                    QueryExecutionError::new(QueryExecutionErrorKind::Failed, original.detail()),
                );
            }
            return failed(
                execution,
                panic_error("backend dormant attempt convergence is unproven"),
            );
        }
        // This is local cleanup only. The logical ledger alone classifies an
        // unissued node execution as NeverEstablished; partial activation is possible.
        BackendFact::DormantConverged { execution }
    }
}

/// Startup is mechanical work; AP terminal facts arrive through its original port.
/// Protocol closure settles this callback without authoring Ready, successful
/// execution, resource exit or an independent Backend failure.
fn project_start_result(
    activation: AttemptActivationIdentity,
    result: Option<Result<AttemptStartupOutcome, QueryExecutionError>>,
    supervision_failed: bool,
) -> BackendFact {
    match result {
        Some(Err(error)) => BackendFact::RunFailed {
            activation,
            failure: report(error),
        },
        Some(Ok(AttemptStartupOutcome::Ready | AttemptStartupOutcome::ClosedByProtocol))
            if !supervision_failed =>
        {
            BackendFact::RunCompleted { activation }
        }
        _ => BackendFact::RunFailed {
            activation,
            failure: report(if supervision_failed {
                panic_error("Attempt startup panicked")
            } else {
                protocol("Original startup returned without its result")
            }),
        },
    }
}
fn start_activation<'a>(
    owner: &'a mut dyn crate::api::DormantAttemptOwner,
    activation_identity: AttemptActivationIdentity,
    schedule: &'a AttemptSchedule,
    cancellation: CancellationView,
    original_panic: &mut Option<PanicPayload>,
) -> Result<crate::api::AttemptActivationFuture<'a>, QueryExecutionError> {
    match catch_unwind(AssertUnwindSafe(move || {
        owner.activate(activation_identity, schedule, cancellation)
    })) {
        Ok(future) => Ok(future),
        Err(payload) => {
            *original_panic = Some(payload);
            Err(panic_error("Attempt activation panicked"))
        }
    }
}
fn absolute_deadline(clock: &dyn MonotonicClock, deadline: MonotonicInstant) -> Instant {
    let observed = clock.now();
    let now = tokio::time::Instant::now().into_std();
    if deadline >= observed {
        now.checked_add(deadline.saturating_duration_since(observed))
            .unwrap_or(now)
    } else {
        now.checked_sub(observed.saturating_duration_since(deadline))
            .unwrap_or(now)
    }
}
fn projected(
    fact: novarocks_execution_types::failure::FailureFact,
    detail: SafeDetail,
) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        fact,
        detail,
        ExecutionFailureSite::Coordinator,
    ))
}
fn protocol(detail: &'static str) -> QueryExecutionError {
    projected(
        QueryFailureReason::ResultProtocol.failure_fact(),
        SafeDetail::truncating(detail),
    )
}
fn panic_error(detail: &'static str) -> QueryExecutionError {
    projected(
        QueryFailureReason::BackendFuturePanicked.failure_fact(),
        SafeDetail::truncating(detail),
    )
}
fn report(error: QueryExecutionError) -> FailureReport {
    let original_attempt_failure = error.execution_failure().cloned().map(Box::new);
    FailureReport {
        error,
        original_attempt_failure,
    }
}
fn failed(execution: QueryExecutionId, error: QueryExecutionError) -> BackendFact {
    BackendFact::Failed {
        execution,
        failure: report(error),
    }
}

// Original tail work is defined below; its fixed slots retain results through actual Join.

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum OriginalTailKind {
    RootAck,
    Consumer,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TailPhase {
    Queued,
    Claimed,
    Running,
    Returned,
    Joined,
}
enum OriginalTailInput {
    RootAck(RootAckFuture),
    Consumer(Box<OriginalConsumerStart>),
}
struct OriginalTailState {
    phase: TailPhase,
    input: Option<OriginalTailInput>,
    ack_result:
        Option<Result<crate::api::RetainedRootReply, crate::coordination::RootResultFetchFailure>>,
    ack_failure: Option<crate::coordination::RootResultFetchFailure>,
    consumer_result: Option<Result<(), QueryExecutionError>>,
    activity: Option<crate::admitted_query_context::ResultCapacityActivityLease>,
    cleanup_returned: bool,
    join_failure: Option<OriginalJoinFailure>,
}
struct OriginalTailSlot {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    kind: OriginalTailKind,
    state: Mutex<OriginalTailState>,
    causes: FutureCauses,
    original_exit: Weak<OriginalLogicalExit>,
}
impl OriginalTailSlot {
    fn lock(&self) -> std::sync::MutexGuard<'_, OriginalTailState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn failed(&self) -> bool {
        // A health check can race the original consumer's return. Never
        // hold the state lock while checking a panic payload, or vice versa.
        let join_failed = self.lock().join_failure.is_some();
        join_failed || self.causes.failed()
    }
}

impl fmt::Debug for OriginalTailSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("original Tail")
            .field("activation", &self.activation)
            .field("root", &self.root)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}
impl fmt::Display for OriginalTailSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original Tail failed; original input and causes retained")
    }
}
impl Error for OriginalTailSlot {}

/// A checked original slot must be consumed by FA's credentialed run_future.
/// Its future may return before actual Join; only tail_joined closes that slot.
/// Dropping an unconsumed obligation leaves the original queued input unproven.
#[must_use = "original tail work must be run and its actual Join reported"]
pub struct OriginalTailWorkObligation {
    slot: Arc<OriginalTailSlot>,
}
/// Retained by FA until the original credentialed work's actual Join. This
/// obligation has no public constructor or Clone; leaving it unconsumed keeps
/// the same tail unjoined, so tails_exited remains false (runtime checked).
#[must_use = "the original tail Join must return to its same backend slot"]
pub struct OriginalTailJoinObligation {
    slot: Arc<OriginalTailSlot>,
}
impl OriginalTailWorkObligation {
    pub fn activation(&self) -> AttemptActivationIdentity {
        self.slot.activation
    }
    pub fn kind(&self) -> OriginalTailKind {
        self.slot.kind
    }
    pub fn into_future(self) -> (LogicalFuture<'static, ()>, OriginalTailJoinObligation) {
        let joined = OriginalTailJoinObligation {
            slot: Arc::clone(&self.slot),
        };
        let future: LogicalFuture<'static, ()> = Box::pin(async move {
            let slot = self.slot;
            let input = {
                let mut state = slot.lock();
                assert_eq!(
                    state.phase,
                    TailPhase::Claimed,
                    "the exact tail obligation is consumed once"
                );
                state.phase = TailPhase::Running;
                state
                    .input
                    .take()
                    .expect("original never-polled input remains in its slot")
            };
            match input {
                OriginalTailInput::RootAck(future) => {
                    let outcome = poll_original(future, &slot.causes, |result| {
                        let mut state = slot.lock();
                        if let Err(failure) = &result {
                            state.ack_failure = Some(failure.clone());
                        }
                        state.ack_result = Some(result);
                    })
                    .await;
                    let _ = outcome;
                    let cleanup_returned = !slot.causes.cleanup_failed();
                    let mut state = slot.lock();
                    state.cleanup_returned = cleanup_returned;
                    state.phase = TailPhase::Returned;
                }
                OriginalTailInput::Consumer(input) => {
                    let OriginalConsumerStart {
                        consumer,
                        activation,
                        exit,
                        activity,
                    } = *input;
                    assert!(
                        activity.is_none(),
                        "activity stays in the original slot through actual Join"
                    );
                    let mut outcome = None;
                    match catch_unwind(AssertUnwindSafe(|| consumer.consume(activation))) {
                        Err(payload) => {
                            slot.causes.retain(payload, false);
                            outcome = Some(Err(consumer_panic()));
                        }
                        Ok(future) => {
                            let result = poll_original(future, &slot.causes, |result| {
                                // Original domain outcome is stable before original future Drop.
                                slot.lock().consumer_result = Some(result.clone());
                                outcome = Some(result);
                            })
                            .await;
                            if result.is_err() {
                                outcome = Some(Err(consumer_panic()));
                            }
                        }
                    }
                    let cleanup_returned = !slot.causes.cleanup_failed();
                    let outcome = outcome
                        .expect("the original consumer factory/poll returns or reports panic");
                    {
                        let mut state = slot.lock();
                        state.cleanup_returned = cleanup_returned;
                        state.consumer_result = Some(outcome.clone());
                        state.phase = TailPhase::Returned;
                    }
                    if slot.causes.failed()
                        && let Some(original) = slot.original_exit.upgrade()
                    {
                        let error = outcome
                            .as_ref()
                            .err()
                            .cloned()
                            .unwrap_or_else(consumer_panic);
                        original.consumer_failed(Box::new(slot.clone()), error);
                    }
                    // A reporter-notification panic is caught by FA's actual Join and
                    // reported to this original tail's separate join-failure position.
                    exit.complete(outcome);
                }
            }
        });
        (future, joined)
    }
}
impl BackendExecutor {
    /// Rejection leaves the original ACK future in the caller's fixed position.
    pub(crate) fn stage_root_ack_in(
        &self,
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        incoming: &mut Option<RootAckFuture>,
    ) -> Result<(), QueryExecutionError> {
        let mut storage = self.lock();
        if incoming.is_none()
            || storage.active(activation).is_none()
            || storage.prepared.schedule.root() != root
            || storage
                .tails
                .contains_key(&(activation_key(activation), OriginalTailKind::RootAck))
        {
            return Err(protocol(
                "ACK tail does not belong to an unused original attempt slot",
            ));
        }
        let original = incoming.take().expect("validated original ACK future");
        storage.tails.insert(
            (activation_key(activation), OriginalTailKind::RootAck),
            Arc::new(OriginalTailSlot {
                activation,
                root,
                kind: OriginalTailKind::RootAck,
                state: Mutex::new(OriginalTailState {
                    phase: TailPhase::Queued,
                    input: Some(OriginalTailInput::RootAck(original)),
                    ack_result: None,
                    ack_failure: None,
                    consumer_result: None,
                    activity: None,
                    cleanup_returned: false,
                    join_failure: None,
                }),
                causes: FutureCauses::default(),
                original_exit: self.original_exit.clone(),
            }),
        );
        storage
            .ready_tails
            .push_back((activation_key(activation), OriginalTailKind::RootAck));
        drop(storage);
        self.tail_ready.wake();
        Ok(())
    }
    pub(crate) async fn streamed_computation_cut_handle(
        &self,
    ) -> Option<crate::admitted_query_context::StreamedComputationCutHandle> {
        // Business Ready can retire preparation before Relay completes. The
        // original Backend producer still owns the same activity source.
        self.body
            .lock()
            .await
            .streamed_computation
            .as_ref()
            .map(|producer| producer.cut_handle())
    }
    /// The caller installs the original exit receiver before acknowledging source
    /// registration. Refusal preserves the activation and reporter in `incoming`.
    pub(crate) async fn stage_supervised_consumer_in(
        &self,
        identity: AttemptActivationIdentity,
        incoming: &mut Option<(
            crate::api::InternalConsumerActivation,
            crate::api::InternalConsumerExitReporter,
        )>,
    ) -> Result<(), QueryExecutionError> {
        let matching = incoming.as_ref().is_some_and(|(activation, _)| {
            activation.source.activation() == identity && activation.stream.activation() == identity
        });
        if !matching {
            return Err(protocol("bound consumer has another activation identity"));
        }
        let (consumer, activity) = {
            let body = self.body.lock().await;
            let consumer = body
                .consumer
                .as_ref()
                .cloned()
                .ok_or_else(|| protocol("original internal computation consumer is absent"))?;
            let activity = body
                .session
                .as_ref()
                .and_then(|session| session.streamed_computation_cut_handle())
                .map(|source| source.begin_consumer_activity())
                .transpose()
                .map_err(|error| {
                    projected(
                        error.failure_fact(),
                        SafeDetail::truncating("query workload control refused the operation"),
                    )
                })?;
            (consumer, activity)
        };
        let (activation, exit) = incoming
            .take()
            .expect("validated original supervised consumer input");
        let mut staged = Some(OriginalConsumerStart {
            consumer,
            activation,
            exit,
            activity,
        });
        match self.stage_consumer_in(identity, &mut staged) {
            Ok(()) => Ok(()),
            Err(error) => {
                let OriginalConsumerStart {
                    consumer,
                    activation,
                    exit,
                    activity,
                } = staged
                    .take()
                    .expect("refusal preserves the entire original consumer input");
                *incoming = Some((activation, exit));
                // The original input is stable before a capacity-release callback.
                drop((consumer, activity));
                Err(error)
            }
        }
    }
    /// Refusals preserve the exact consumer/stream/reporter/activity in `incoming`.
    fn stage_consumer_in(
        &self,
        activation: AttemptActivationIdentity,
        incoming: &mut Option<OriginalConsumerStart>,
    ) -> Result<(), QueryExecutionError> {
        let input = incoming
            .as_ref()
            .ok_or_else(|| protocol("original consumer input is absent"))?;
        let root = input.activation.source.root();
        if input.activation.source.activation() != activation
            || input.activation.stream.activation() != activation
        {
            return Err(protocol(
                "original consumer stream and source have different activation identities",
            ));
        }
        // Reserve while the original incoming position still owns every field.
        let mut storage = self.lock();
        if storage.active(activation).is_none()
            || storage.prepared.schedule.root() != root
            || storage
                .tails
                .contains_key(&(activation_key(activation), OriginalTailKind::Consumer))
        {
            return Err(protocol(
                "consumer does not belong to an unused original attempt tail",
            ));
        }
        let mut input = incoming.take().expect("validated original consumer input");
        let activity = input.activity.take();
        storage.tails.insert(
            (activation_key(activation), OriginalTailKind::Consumer),
            Arc::new(OriginalTailSlot {
                activation,
                root,
                kind: OriginalTailKind::Consumer,
                state: Mutex::new(OriginalTailState {
                    phase: TailPhase::Queued,
                    input: Some(OriginalTailInput::Consumer(Box::new(input))),
                    ack_result: None,
                    ack_failure: None,
                    consumer_result: None,
                    activity,
                    cleanup_returned: false,
                    join_failure: None,
                }),
                causes: FutureCauses::default(),
                original_exit: self.original_exit.clone(),
            }),
        );
        storage
            .ready_tails
            .push_back((activation_key(activation), OriginalTailKind::Consumer));
        drop(storage);
        self.tail_ready.wake();
        Ok(())
    }
    pub fn poll_tail_work(&self, cx: &mut Context<'_>) -> Poll<OriginalTailWorkObligation> {
        self.tail_ready.register(cx.waker());
        let mut storage = self.lock();
        if let Some(key) = storage.ready_tails.pop_front() {
            let slot = storage
                .tails
                .get(&key)
                .expect("ready index names an original fixed slot");
            let mut state = slot.lock();
            assert_eq!(
                state.phase,
                TailPhase::Queued,
                "one ready entry per original tail"
            );
            state.phase = TailPhase::Claimed;
            return Poll::Ready(OriginalTailWorkObligation {
                slot: Arc::clone(slot),
            });
        }
        Poll::Pending
    }
    /// Called by FA only after consuming the original credentialed task Join.
    /// Returned is not Join, and a failed Join does not fabricate original F Drop.
    pub fn tail_joined(
        &self,
        original: OriginalTailJoinObligation,
        outcome: Result<(), Arc<dyn Error + Send + Sync>>,
    ) -> Result<(), QueryExecutionError> {
        let slot = original.slot;
        let registered = self
            .lock()
            .tails
            .get(&(activation_key(slot.activation), slot.kind))
            .is_some_and(|expected| Arc::ptr_eq(expected, &slot));
        if !registered {
            return Err(protocol(
                "tail Join does not belong to this original backend executor",
            ));
        }
        receive_tail_join(&slot, outcome)?;
        if slot.kind == OriginalTailKind::Consumer
            && slot.failed()
            && let Some(source) = self.original_exit.upgrade()
        {
            source.report_exit(self.registry.recovery());
        }
        Ok(())
    }
    pub fn tails_exited(&self, activation: AttemptActivationIdentity) -> bool {
        self.lock()
            .tails
            .iter()
            .filter(|((identity, _), _)| *identity == activation_key(activation))
            .all(|(_, slot)| {
                let state = slot.lock();
                state.phase == TailPhase::Joined && state.cleanup_returned
            })
    }
}
fn receive_tail_join(
    slot: &Arc<OriginalTailSlot>,
    outcome: Result<(), OriginalJoinFailure>,
) -> Result<(), QueryExecutionError> {
    let (activity, ack) = {
        let mut state = slot.lock();
        if state.phase == TailPhase::Joined {
            return Err(protocol("the original tail Join was already consumed"));
        }
        if let Err(failure) = outcome {
            state.join_failure = Some(failure);
        }
        if state.join_failure.is_none() && state.phase != TailPhase::Returned {
            return Err(protocol("tail Join does not prove original future cleanup"));
        }
        state.phase = TailPhase::Joined;
        // Failed/unproven cleanup retains the original activity and inputs.
        let released = state.cleanup_returned;
        (
            if released {
                state.activity.take()
            } else {
                None
            },
            if released {
                state.ack_result.take()
            } else {
                None
            },
        )
    };
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop((activity, ack)))) {
        slot.causes.retain(payload, true);
    }
    if slot.kind == OriginalTailKind::Consumer
        && slot.failed()
        && let Some(source) = slot.original_exit.upgrade()
    {
        source.consumer_failed(Box::new(slot.clone()), consumer_panic());
    }
    Ok(())
}
fn consumer_panic() -> QueryExecutionError {
    projected(
        QueryFailureReason::InternalConsumerPanicked.failure_fact(),
        SafeDetail::truncating("internal computation consumer panicked"),
    )
}

#[cfg(test)]
#[path = "backend/tests.rs"]
mod tests;

#[cfg(test)]
mod cleanup_tests;

/// Fixtures which do not install an AP must refuse every installed operation.
/// They cannot produce a startup, Ready registration, or actual-exit receipt.
#[cfg(test)]
struct UnboundInstalledAttemptPort;
#[cfg(test)]
impl crate::api::BackendInstalledAttemptPort for UnboundInstalledAttemptPort {
    fn start(
        &self,
        _: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<AttemptStartupOutcome, QueryExecutionError>> {
        Box::pin(async { Err(protocol("original test attempt sources are not installed")) })
    }
    fn record_ready(
        &self,
        _: crate::api::ComputationReadyToken,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async { Err(protocol("original test attempt publisher is not installed")) })
    }
    fn resources_exited(
        &self,
        _: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), crate::api::StatementBackendHealthFailure>> {
        Box::pin(async {
            Err(
                crate::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "original test attempt sources are not installed",
                    Arc::new(protocol("original test attempt sources are not installed")),
                ),
            )
        })
    }
}
