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

//! Process-owned logical-execution runtime registration.
//!
//! Reservation precedes installation in the FE runtime. The same registration
//! retains original ingress, actual runtime exit and Backend return custody.
//! Cancellation of a wait never replaces these original retirement facts.

mod memory;
mod runtime_installed;
use crate::api::logical_runtime::{
    InstalledLogicalExecution as InstalledRuntime, LogicalExit, LogicalSourceKind,
};
#[cfg(test)]
use crate::api::logical_runtime::{LogicalHostFact, LogicalJoinReadiness};
pub use memory::*;
use runtime_installed::{RuntimeCarrier, RuntimeInstalledEntry};

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;
use std::time::Instant;

use super::original_exit::{OriginalAssociation, OriginalLogicalExit};
use novarocks_execution_types::NodeExecutionRef;
use novarocks_execution_types::{QueryExecutionId, QueryId};
use tokio::sync::Notify;

use crate::coordination::assert_shutdown_complete;
use novarocks_coordination_types::LogicalExecutionActorId;
use novarocks_logical_execution::input::RegistryClose;

#[cfg(test)]
use novarocks_logical_execution::input::RegistryNodeExecutionConvergence;

static NEXT_REGISTRY_ID: AtomicU64 = AtomicU64::new(1);

pub struct LogicalExecutionRuntimeRegistry {
    handle: LogicalExecutionRuntimeRegistryHandle,
    shutdown_complete: bool,
    #[cfg(test)]
    injected_shutdown_error: Option<LogicalExecutionRuntimeRegistryError>,
}

#[derive(Clone)]
pub struct LogicalExecutionRuntimeRegistryHandle {
    inner: Arc<RegistryInner>,
}

impl fmt::Debug for LogicalExecutionRuntimeRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LogicalExecutionRuntimeRegistry")
            .field("registry_id", &self.handle.inner.id)
            .field("entries", &self.handle.lock().entries.len())
            .finish()
    }
}

impl fmt::Debug for LogicalExecutionRuntimeRegistryHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LogicalExecutionRuntimeRegistryHandle")
            .field("registry_id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl std::ops::Deref for LogicalExecutionRuntimeRegistry {
    type Target = LogicalExecutionRuntimeRegistryHandle;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

impl Drop for LogicalExecutionRuntimeRegistry {
    fn drop(&mut self) {
        assert_shutdown_complete(
            self.shutdown_complete,
            "logical execution runtime registry owner",
        );
    }
}

struct RegistryInner {
    memory_failures: Arc<memory::MemoryFailureCounts>,
    id: u64,
    state: Mutex<RegistryState>,
    progress: Arc<Notify>,
    original_exit_ready: AtomicBool,
    recovery: Arc<super::original_exit::LogicalReclaimer>,
    active_backend: super::BackendActiveCustodyRegistry,
}

struct RegistryState {
    accepting: bool,
    next_generation: u64,
    entries: BTreeMap<QueryId, RegistryEntry>,
}

#[derive(Default)]
pub(super) struct OriginalExitCursor {
    key: Option<QueryId>,
    active: bool,
}

impl Default for RegistryState {
    fn default() -> Self {
        Self {
            accepting: true,
            next_generation: 0,
            entries: BTreeMap::new(),
        }
    }
}

/// Inline facts for one actual original registry record, not a map quote.
/// Installed and Joined are alternate phases of this same enum.
/// Independent consumer/cause pointees and BTree backing are not quoted here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalExecutionRegistryEntryGeometry {
    record: std::alloc::Layout,
    backend_active_slot: std::alloc::Layout,
}
impl LogicalExecutionRegistryEntryGeometry {
    pub const fn record_layout(self) -> std::alloc::Layout {
        self.record
    }
    pub const fn backend_active_slot_layout(self) -> std::alloc::Layout {
        self.backend_active_slot
    }

    /// The caller supplies its actual bounded original entry inventory.
    /// This neither establishes that bound nor pays for map nodes/pointees.
    pub fn inline_bytes_for_entries(
        self,
        entries: usize,
    ) -> Result<usize, novarocks_scalar_types::owned_resources::layout::LayoutResourceError> {
        self.record
            .size()
            .checked_mul(entries)
            .ok_or(novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic)
    }
}
impl Default for LogicalExecutionRuntimeRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl LogicalExecutionRuntimeRegistry {
    /// No registry, actor, consumer or allocation is created by this getter.
    pub fn entry_geometry() -> LogicalExecutionRegistryEntryGeometry {
        LogicalExecutionRegistryEntryGeometry {
            record: std::alloc::Layout::new::<RegistryEntry>(),
            backend_active_slot: super::BackendActiveCustodyRegistry::slot_layout(),
        }
    }
}

enum RegistryEntry {
    Reserved(ReservedEntry),
    RuntimeInstalled(RuntimeInstalledEntry),
    Joined(JoinedEntry),
}

struct ReservedEntry {
    #[cfg(novarocks_dev_controls)]
    initial_execution: QueryExecutionId,
    generation: u64,
    node_executions: BTreeSet<NodeExecutionRef>,
    original_exit: Option<Arc<OriginalLogicalExit>>,
    spawn_started: bool,
}

struct JoinedEntry {
    generation: u64,
    initial_execution: QueryExecutionId,
    actor_id: LogicalExecutionActorId,
    outcome: LogicalExecutionJoinOutcome,
    original_result: LogicalExit,
    original_exit: Option<Arc<OriginalLogicalExit>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalExecutionRuntimeRegistryError {
    AlreadyRegistered,
    RegistryClosing,
    RegistryNotEmpty,
    UnknownRegistration,
    ForeignRegistry,
    StaleGeneration,
    InvalidNodeExecutionSet,
    NodeExecutionNotRegistered,
    ConfigDoesNotMatchReservation,
    JoinNotReady,
    JoinAlreadyCompleted,
    OriginalExitFailureUnresolved,
    RuntimeSourceClosed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalExecutionRuntimeShutdownError {
    DeadlineExceeded { remaining_entries: usize },
    Registry(LogicalExecutionRuntimeRegistryError),
}

impl fmt::Display for LogicalExecutionRuntimeShutdownError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeadlineExceeded { remaining_entries } => write!(
                formatter,
                "logical execution runtime shutdown deadline exceeded with {remaining_entries} entries remaining"
            ),
            Self::Registry(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for LogicalExecutionRuntimeShutdownError {}

impl From<LogicalExecutionRuntimeRegistryError> for LogicalExecutionRuntimeShutdownError {
    fn from(value: LogicalExecutionRuntimeRegistryError) -> Self {
        Self::Registry(value)
    }
}

impl fmt::Display for LogicalExecutionRuntimeRegistryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "logical execution runtime registry error: {self:?}"
        )
    }
}

impl std::error::Error for LogicalExecutionRuntimeRegistryError {}

impl novarocks_execution_types::failure::FailureProjection
    for LogicalExecutionRuntimeRegistryError
{
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureReason, domain,
        };
        let (class, code, observed_stop) = match self {
            Self::AlreadyRegistered => (FailureClass::Invariant, 61, false),
            Self::RegistryClosing => (FailureClass::Control, 62, true),
            Self::RegistryNotEmpty => (FailureClass::Control, 63, false),
            Self::UnknownRegistration => (FailureClass::Control, 64, true),
            Self::ForeignRegistry => (FailureClass::Invariant, 65, false),
            Self::StaleGeneration => (FailureClass::Control, 66, true),
            Self::InvalidNodeExecutionSet => (FailureClass::Invariant, 67, false),
            Self::NodeExecutionNotRegistered => (FailureClass::Invariant, 68, false),
            Self::ConfigDoesNotMatchReservation => (FailureClass::Invariant, 69, false),
            Self::JoinNotReady => (FailureClass::Control, 70, false),
            Self::JoinAlreadyCompleted => (FailureClass::Control, 71, true),
            Self::RuntimeSourceClosed => (FailureClass::Control, 92, true),
            Self::OriginalExitFailureUnresolved => {
                return crate::execution_error::QueryFailureReason::LogicalFailureUnspecified
                    .failure_fact();
            }
        };
        let reason = FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(code).unwrap());
        if observed_stop {
            FailureFact::stop_observation(reason)
        } else {
            FailureFact::new(class, reason)
        }
    }
}

impl LogicalExecutionRuntimeRegistryError {
    /// Bounded diagnostic authored here; no foreign Display becomes safe detail.
    pub fn safe_detail(&self) -> novarocks_execution_types::SafeDetail {
        let message = match self {
            Self::AlreadyRegistered => "logical query already has a runtime registration",
            Self::RegistryClosing => "logical execution runtime registry is closing",
            Self::RegistryNotEmpty => "logical execution runtime still has registered work",
            Self::UnknownRegistration => {
                "logical execution runtime registration is no longer present"
            }
            Self::ForeignRegistry => {
                "logical execution registration belongs to a different registry"
            }
            Self::StaleGeneration => {
                "logical execution registration generation is no longer current"
            }
            Self::InvalidNodeExecutionSet => {
                "runtime reservation has duplicate node executions or entries for another execution"
            }
            Self::NodeExecutionNotRegistered => {
                "node execution convergence names an unregistered node execution"
            }
            Self::ConfigDoesNotMatchReservation => {
                "actor configuration does not match its runtime reservation"
            }
            Self::JoinNotReady => "logical execution runtime join is not ready",
            Self::JoinAlreadyCompleted => "logical execution runtime join already completed",
            Self::RuntimeSourceClosed => "original logical runtime Registry source closed",
            Self::OriginalExitFailureUnresolved => "original owner failure not established",
        };
        novarocks_execution_types::SafeDetail::truncating(message)
    }
}

pub(crate) struct LogicalExecutionRuntimeReservation {
    registry: LogicalExecutionRuntimeRegistryHandle,
    initial_execution: QueryExecutionId,
    generation: u64,
    active: bool,
    memory: Option<MemoryTarget>,
    runtime_registration: Option<Arc<LogicalExecutionRegistration>>,
}

impl fmt::Debug for LogicalExecutionRuntimeReservation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LogicalExecutionRuntimeReservation")
            .field("registry_id", &self.registry.inner.id)
            .field("initial_execution", &self.initial_execution)
            .field("generation", &self.generation)
            .finish()
    }
}

impl Drop for LogicalExecutionRuntimeReservation {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let query = self.initial_execution.query_id();
        let mut state = self.registry.lock();
        let removable = matches!(state.entries.get(&query),
            Some(RegistryEntry::Reserved(entry)) if entry.generation == self.generation
                && !(entry.spawn_started && entry.original_exit.is_some()));
        let removed = if removable {
            state.entries.remove(&query)
        } else {
            None
        };
        if let Some(RegistryEntry::Reserved(entry)) = &removed
            && let Some(source) = &entry.original_exit
        {
            source.unreserve_silent(OriginalAssociation {
                registry: self.registry.inner.id,
                initial: self.initial_execution,
                generation: self.generation,
            });
        }
        drop(state);
        if let Some(RegistryEntry::Reserved(entry)) = &removed
            && let Some(source) = &entry.original_exit
        {
            source.notify();
        }
        drop(removed);
        self.registry.inner.progress.notify_one();
    }
}

#[derive(Debug)]
pub(crate) struct LogicalExecutionRegistration {
    registry_id: u64,
    initial_execution: QueryExecutionId,
    generation: u64,
}

impl LogicalExecutionRegistration {
    pub const fn initial_execution(&self) -> QueryExecutionId {
        self.initial_execution
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalExecutionJoinReadiness {
    WaitingForConvergence,
    Ready,
}

#[derive(Debug)]
#[must_use = "an observed actor join must be consumed by exact registry retirement"]
pub(crate) struct LogicalExecutionJoinReceipt {
    registry_id: u64,
    initial_execution: QueryExecutionId,
    generation: u64,
    actor_id: LogicalExecutionActorId,
    outcome: LogicalExecutionJoinOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalExecutionJoinOutcome {
    Completed,
    Cancelled,
    Panicked,
    RuntimeOwnerFailed,
}

impl LogicalExecutionJoinReceipt {
    #[cfg(test)]
    pub const fn outcome(&self) -> LogicalExecutionJoinOutcome {
        self.outcome
    }
}

impl LogicalExecutionRuntimeRegistry {
    pub fn new() -> Self {
        let id = NEXT_REGISTRY_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .expect("logical execution runtime registry identity exhausted");
        let recovery = Arc::new(super::original_exit::LogicalReclaimer::default());
        let progress = Arc::new(Notify::new());
        Self {
            handle: LogicalExecutionRuntimeRegistryHandle {
                inner: Arc::new(RegistryInner {
                    memory_failures: Arc::default(),
                    id,
                    state: Mutex::new(RegistryState::default()),
                    progress: Arc::clone(&progress),
                    original_exit_ready: AtomicBool::new(false),
                    active_backend: super::BackendActiveCustodyRegistry::new(
                        recovery.clone(),
                        progress,
                    ),
                    recovery,
                }),
            },
            shutdown_complete: false,
            #[cfg(test)]
            injected_shutdown_error: None,
        }
    }

    pub fn handle(&self) -> LogicalExecutionRuntimeRegistryHandle {
        self.handle.clone()
    }

    /// Closes reservation admission and drives every installed actor through
    /// its normal convergence, join, and exact retirement path until the
    /// absolute deadline.
    ///
    /// This method borrows the unique owner so cancelling the wait or reaching
    /// the deadline cannot detach an actor task or lose its join handle. On an
    /// error the caller must retain this owner and may retry with a later
    /// deadline after additional node-execution-convergence facts arrive.
    pub async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), LogicalExecutionRuntimeShutdownError> {
        self.handle.begin_shutdown();
        if self.shutdown_complete {
            return Ok(());
        }

        // This broadcast is synchronous and independent of actor mailbox
        // capacity, so even an already-expired deadline records shutdown on
        // every actor that was installed when shutdown began.
        self.handle.request_close_for_installed();
        #[cfg(test)]
        if let Some(error) = self.injected_shutdown_error.take() {
            if self.handle.entry_count() == 0 {
                self.shutdown_complete = true;
            }
            return Err(error.into());
        }
        let drain = self.handle.drain_registrations_for_shutdown();
        match tokio::time::timeout_at(deadline.into(), drain).await {
            Ok(Ok(())) => {
                debug_assert!(self.handle.lock().entries.is_empty());
                self.shutdown_complete = true;
                Ok(())
            }
            Ok(Err(error)) => {
                // An invariant failure after the Registry has already retired
                // every entry is a terminal cleanup diagnostic, not evidence
                // that runtime ownership remains live. Remember convergence
                // before returning the diagnostic so the process owner can
                // accumulate it and continue releasing later owners. When an
                // entry remains, retain this exact owner for a later retry.
                if self.handle.entry_count() == 0 {
                    self.shutdown_complete = true;
                }
                Err(error.into())
            }
            Err(_) => Err(LogicalExecutionRuntimeShutdownError::DeadlineExceeded {
                remaining_entries: self.handle.entry_count(),
            }),
        }
    }

    /// Explicitly releases process-local supervision when the owning FE
    /// process is committed to exit after bounded graceful shutdown failed.
    ///
    /// This is deliberately separate from ordinary shutdown: dropping actor
    /// joins is sound only because no process-local execution can survive the
    /// process boundary. Callers that continue serving must retain this owner
    /// and retry [`Self::shutdown_until`] instead.
    pub fn abandon_for_process_exit(&mut self) {
        self.handle.begin_shutdown();
        self.handle.request_close_for_installed();
        let entries = std::mem::take(&mut self.handle.lock().entries);
        drop(entries);
        self.handle.inner.active_backend.abandon_for_process_exit();
        self.handle.inner.progress.notify_waiters();
        self.shutdown_complete = true;
    }

    #[cfg(test)]
    pub(crate) fn inject_shutdown_error_once(
        &mut self,
        error: LogicalExecutionRuntimeRegistryError,
    ) {
        assert!(self.injected_shutdown_error.replace(error).is_none());
    }

    /// Closes reservation admission and succeeds only after every installed
    /// runtime has produced and retired its exact join receipt.
    pub fn shutdown(
        mut self,
    ) -> Result<
        (),
        (
            LogicalExecutionRuntimeRegistryError,
            LogicalExecutionRuntimeRegistry,
        ),
    > {
        self.handle.begin_shutdown();
        if self.handle.entry_count() != 0 {
            return Err((LogicalExecutionRuntimeRegistryError::RegistryNotEmpty, self));
        }
        self.shutdown_complete = true;
        Ok(())
    }
}

impl LogicalExecutionRuntimeRegistryHandle {
    fn begin_shutdown(&self) {
        self.lock().accepting = false;
    }

    pub(super) fn recovery(&self) -> &Arc<super::original_exit::LogicalReclaimer> {
        &self.inner.recovery
    }

    /// Reserve the exact original registration/attempt custody before Backend
    /// activation. This grants no new work, actor, permit, or dispatch authority.
    // Design: ADR-0187 (docs/adr/ADR-0187-receiver-owned-steps-and-single-task-conclusion.md)
    pub(crate) fn reserve_active_backend_owner(
        &self,
        registration: &LogicalExecutionRegistration,
        execution: QueryExecutionId,
        node_executions: &[NodeExecutionRef],
    ) -> Result<super::BackendActivationReservationObligation, LogicalExecutionRuntimeRegistryError>
    {
        self.validate_registry(registration)?;
        // Serialize the original custody insertion with begin_shutdown's
        // admission cut. No Backend activation can acquire a slot after close
        // has observed that this exact registration has no retained owner.
        // Lock order is Registry state -> Backend custody; neither invokes
        // foreign code or awaits while held.
        let state = self.lock();
        if !state.accepting {
            return Err(LogicalExecutionRuntimeRegistryError::RegistryClosing);
        }
        let (generation, original_exit) = match state
            .entries
            .get(&registration.initial_execution.query_id())
        {
            Some(RegistryEntry::RuntimeInstalled(entry)) => {
                (entry.registration.generation, entry.original_exit.as_ref())
            }
            _ => return Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration),
        };
        validate_generation(generation, registration.generation)?;
        if execution.query_id() != registration.initial_execution.query_id() {
            return Err(LogicalExecutionRuntimeRegistryError::InvalidNodeExecutionSet);
        }
        let reserved = self.inner.active_backend.reserve_with_original_exit(
            super::BackendActiveCustodyKey {
                initial: registration.initial_execution,
                generation: registration.generation,
                execution,
            },
            node_executions,
            original_exit.map_or_else(std::sync::Weak::new, Arc::downgrade),
        );
        if reserved.is_some()
            && let Some(source) = original_exit
        {
            source.backend_reserved_silent();
        }
        drop(state);
        reserved.ok_or(LogicalExecutionRuntimeRegistryError::InvalidNodeExecutionSet)
    }

    /// Cleanup-only recovery of the same successful activation output. Existing
    /// custody remains claimable during Closing; no new slot or activation is
    /// admitted and no original backend-return count is incremented.
    pub(in crate::coordination) fn take_pending_backend_for_cleanup(
        &self,
        registration: &LogicalExecutionRegistration,
        original_exit: &Arc<OriginalLogicalExit>,
        original_body: &Arc<tokio::sync::Mutex<super::original_exit::OriginalBackendPreparation>>,
        pending: &mut Option<super::backend_active_custody::PendingBackendActivationObligation>,
    ) -> Result<
        (
            super::BackendActivationReturnObligation,
            Option<crate::api::BackendRowsAttemptRuntime>,
        ),
        super::PendingBackendCleanupRefusal,
    > {
        use super::PendingBackendCleanupRefusal as Refusal;
        self.validate_registry(registration)
            .map_err(Refusal::Registry)?;
        let state = self.lock();
        let (initial, generation, source) = match state
            .entries
            .get(&registration.initial_execution.query_id())
        {
            Some(RegistryEntry::RuntimeInstalled(entry)) => (
                entry.registration.initial_execution,
                entry.registration.generation,
                entry.original_exit.as_ref(),
            ),
            Some(RegistryEntry::Joined(entry)) => (
                entry.initial_execution,
                entry.generation,
                entry.original_exit.as_ref(),
            ),
            _ => {
                return Err(Refusal::Registry(
                    LogicalExecutionRuntimeRegistryError::UnknownRegistration,
                ));
            }
        };
        validate_generation(generation, registration.generation).map_err(Refusal::Registry)?;
        if initial != registration.initial_execution
            || !source.is_some_and(|source| Arc::ptr_eq(source, original_exit))
            || !Arc::ptr_eq(&original_exit.backend, original_body)
        {
            return Err(Refusal::ForeignSource);
        }
        // Lock order stays Registry -> original custody map -> original owner.
        // The caller keeps its unique original-body loan through this transfer.
        self.inner.active_backend.take_staged_for_cleanup(
            initial,
            generation,
            original_exit,
            pending,
        )
    }

    async fn wait_active_backend_custody(&self, registration: &LogicalExecutionRegistration) {
        loop {
            let changed = self.inner.progress.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self
                .inner
                .active_backend
                .blocks_registration(registration.initial_execution, registration.generation)
            {
                return;
            }
            changed.await;
        }
    }

    /// Inspect the original identity through reservation, installation and join.
    #[cfg(novarocks_dev_controls)]
    pub fn contains_execution(&self, execution: QueryExecutionId) -> bool {
        match self.lock().entries.get(&execution.query_id()) {
            Some(RegistryEntry::Reserved(row)) => row.initial_execution == execution,
            Some(RegistryEntry::RuntimeInstalled(row)) => {
                row.registration.initial_execution == execution
            }
            Some(RegistryEntry::Joined(row)) => row.initial_execution == execution,
            None => false,
        }
    }

    /// Transfer a failed actor which cannot progress. Keep its original
    /// carrier and any pending local returns together without inventing a join.
    pub(super) fn retain_failed_registration(
        &self,
        source: &Arc<OriginalLogicalExit>,
        original: Box<dyn Send>,
    ) {
        source.retain_original(self.recovery(), Some(original));
        let Some(OriginalAssociation {
            registry,
            initial,
            generation,
        }) = source.association()
        else {
            return;
        };
        if registry != self.inner.id {
            return;
        }
        let query = initial.query_id();
        let mut state = self.lock();
        let Some(RegistryEntry::RuntimeInstalled(entry)) = state.entries.get_mut(&query) else {
            return;
        };
        if entry.registration.generation != generation
            || entry.registration.initial_execution != initial
            || !entry
                .original_exit
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(source, s))
        {
            return;
        }
        // The same source will hold the carrier. Remove its reverse link
        // while the matching registration is still exclusively borrowed.
        entry.original_exit.take();
        let slots = self
            .inner
            .active_backend
            .take_failed_registration(initial, generation);
        let entry = state
            .entries
            .remove(&query)
            .expect("original installed registration");
        // The receiver already holds this source. Appending to its existing
        // custody calls no foreign code or destructor under the registry lock.
        source.append_retained(Box::new((entry, slots)));
        drop(state);
        self.inner.progress.notify_waiters();
    }

    #[cfg(test)]
    pub(crate) fn active_backend_custody_count(&self) -> usize {
        self.inner.active_backend.len()
    }

    fn entry_count(&self) -> usize {
        self.lock().entries.len() + self.inner.active_backend.len()
    }

    fn request_close_for_installed(&self) {
        let runtime = {
            let state = self.lock();
            state
                .entries
                .values()
                .filter_map(|entry| match entry {
                    RegistryEntry::RuntimeInstalled(entry) => Some(entry.carrier.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        for carrier in runtime {
            carrier
                .installed
                .request_close(novarocks_logical_execution::input::RegistryClose::Shutdown);
        }
    }

    async fn drain_registrations_for_shutdown(
        &self,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        loop {
            let progress = self.inner.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            let (registrations, joined) = {
                let state = self.lock();
                if state.entries.is_empty() {
                    return Ok(());
                }
                let joined = state
                    .entries
                    .values()
                    .filter_map(|entry| match entry {
                        RegistryEntry::Joined(entry) => Some(LogicalExecutionJoinReceipt {
                            registry_id: self.inner.id,
                            initial_execution: entry.initial_execution,
                            generation: entry.generation,
                            actor_id: entry.actor_id,
                            outcome: entry.outcome,
                        }),
                        RegistryEntry::Reserved(_) | RegistryEntry::RuntimeInstalled(_) => None,
                    })
                    .collect::<Vec<_>>();
                let registrations = state
                    .entries
                    .values()
                    .filter_map(|entry| match entry {
                        RegistryEntry::RuntimeInstalled(entry) => {
                            Some(LogicalExecutionRegistration {
                                registry_id: self.inner.id,
                                initial_execution: entry.registration.initial_execution,
                                generation: entry.registration.generation,
                            })
                        }
                        RegistryEntry::Reserved(_) | RegistryEntry::Joined(_) => None,
                    })
                    .collect::<Vec<_>>();
                (registrations, joined)
            };
            // Reuse a completed join. No second join notification will arrive.
            for receipt in joined {
                self.retire(receipt).map_err(|(error, _)| error)?;
            }
            if registrations.is_empty() && self.entry_count() == 0 {
                return Ok(());
            }

            // The original progress waiter was enabled before the snapshot.
            // A normal custody removal wakes this same loop, including when
            // the initial shutdown broadcast had to skip that registration.
            let registrations = registrations
                .into_iter()
                .filter(|registration| {
                    !self.inner.active_backend.blocks_registration(
                        registration.initial_execution,
                        registration.generation,
                    )
                })
                .collect::<Vec<_>>();
            if registrations.is_empty() {
                progress.await;
                continue;
            }

            for mut registration in registrations {
                // A local refusal may transfer the original carrier while
                // shutdown is awaiting ingress or exit. Admission is closed,
                // so a removed registration cannot be replaced during drain.
                let query = registration.initial_execution.query_id();
                let transferred = async {
                    loop {
                        let changed = self.inner.progress.notified();
                        tokio::pin!(changed);
                        changed.as_mut().enable();
                        if !self.lock().entries.contains_key(&query) {
                            return;
                        }
                        changed.await;
                    }
                };
                let joined = tokio::select! {
                    biased;
                    _ = transferred => continue,
                    result = self.join(&mut registration) => result,
                };
                let receipt = match joined {
                    Err(
                        LogicalExecutionRuntimeRegistryError::UnknownRegistration
                        | LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted,
                    ) if !self.lock().entries.contains_key(&query) => continue,
                    other => other?,
                };
                self.retire(receipt).map_err(|(error, _)| error)?;
            }
        }
    }

    fn record_ingress_closed(
        &self,
        registration: &LogicalExecutionRegistration,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        let mut state = self.lock();
        match state
            .entries
            .get_mut(&registration.initial_execution.query_id())
        {
            Some(RegistryEntry::RuntimeInstalled(entry)) => {
                validate_generation(entry.registration.generation, registration.generation)?;
                entry.ingress_closed = true;
                Ok(())
            }
            Some(RegistryEntry::Joined(entry)) => {
                validate_generation(entry.generation, registration.generation)?;
                Err(LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted)
            }
            Some(RegistryEntry::Reserved(entry)) => {
                validate_generation(entry.generation, registration.generation)?;
                Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration)
            }
            None => Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration),
        }
    }

    #[cfg(test)]
    pub(crate) fn reserve(
        &self,
        initial_execution: QueryExecutionId,
        frozen_node_executions: Vec<NodeExecutionRef>,
    ) -> Result<LogicalExecutionRuntimeReservation, LogicalExecutionRuntimeRegistryError> {
        self.reserve_with_original_exit(initial_execution, frozen_node_executions, None)
    }

    pub(super) fn reserve_with_original_exit(
        &self,
        initial_execution: QueryExecutionId,
        frozen_node_executions: Vec<NodeExecutionRef>,
        original_exit: Option<Arc<OriginalLogicalExit>>,
    ) -> Result<LogicalExecutionRuntimeReservation, LogicalExecutionRuntimeRegistryError> {
        let node_executions: BTreeSet<_> = frozen_node_executions.iter().copied().collect();
        if node_executions.len() != frozen_node_executions.len()
            || node_executions
                .iter()
                .any(|node_execution| node_execution.query_execution_id() != initial_execution)
        {
            return Err(LogicalExecutionRuntimeRegistryError::InvalidNodeExecutionSet);
        }
        let query = initial_execution.query_id();
        let mut state = self.lock();
        if !state.accepting {
            return Err(LogicalExecutionRuntimeRegistryError::RegistryClosing);
        }
        if state.entries.contains_key(&query) {
            return Err(LogicalExecutionRuntimeRegistryError::AlreadyRegistered);
        }
        state.next_generation = state
            .next_generation
            .checked_add(1)
            .expect("logical execution runtime registration generation exhausted");
        let generation = state.next_generation;
        if let Some(source) = &original_exit {
            source.reserve_silent(OriginalAssociation {
                registry: self.inner.id,
                initial: initial_execution,
                generation,
            });
        }
        state.entries.insert(
            query,
            RegistryEntry::Reserved(ReservedEntry {
                #[cfg(novarocks_dev_controls)]
                initial_execution,
                generation,
                node_executions,
                original_exit,
                spawn_started: false,
            }),
        );
        Ok(LogicalExecutionRuntimeReservation {
            registry: self.clone(),
            initial_execution,
            generation,
            active: true,
            memory: None,
            runtime_registration: None,
        })
    }

    #[cfg(test)]
    pub(crate) async fn observe_node_execution_never_established(
        &self,
        registration: &LogicalExecutionRegistration,
        node_execution: NodeExecutionRef,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.observe_node_execution_convergence(
            registration,
            node_execution,
            RegistryNodeExecutionConvergence::NeverEstablished,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn join_readiness(
        &self,
        registration: &LogicalExecutionRegistration,
    ) -> Result<LogicalExecutionJoinReadiness, LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        let Some(carrier) = self.runtime_carrier(registration)? else {
            let state = self.lock();
            return match state
                .entries
                .get(&registration.initial_execution.query_id())
            {
                Some(RegistryEntry::Joined(entry)) => {
                    validate_generation(entry.generation, registration.generation)?;
                    Err(LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted)
                }
                _ => Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration),
            };
        };
        carrier
            .readiness(false)
            .await
            .map(|value| match value {
                LogicalJoinReadiness::Ready
                    if self.inner.active_backend.blocks_registration(
                        registration.initial_execution,
                        registration.generation,
                    ) =>
                {
                    LogicalExecutionJoinReadiness::WaitingForConvergence
                }
                LogicalJoinReadiness::Ready => LogicalExecutionJoinReadiness::Ready,
                LogicalJoinReadiness::WaitingForConvergence => {
                    LogicalExecutionJoinReadiness::WaitingForConvergence
                }
            })
            .map_err(|_| LogicalExecutionRuntimeRegistryError::RuntimeSourceClosed)
    }

    /// Close only this original runtime ingress after its actual logical
    /// owner failed. This never claims the Join or waits for the caller's own
    /// actor exit; ordinary join/retirement still require the real HostExit.
    pub(in crate::coordination) async fn close_runtime_ingress_after_owner_failure(
        &self,
        registration: &LogicalExecutionRegistration,
        original: &Arc<OriginalLogicalExit>,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        if original.owner_failure().is_none() {
            return Err(LogicalExecutionRuntimeRegistryError::OriginalExitFailureUnresolved);
        }
        let carrier = {
            let state = self.lock();
            let Some(RegistryEntry::RuntimeInstalled(entry)) = state
                .entries
                .get(&registration.initial_execution.query_id())
            else {
                return Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration);
            };
            validate_generation(entry.registration.generation, registration.generation)?;
            if !entry
                .original_exit
                .as_ref()
                .is_some_and(|source| Arc::ptr_eq(source, original))
            {
                return Err(LogicalExecutionRuntimeRegistryError::OriginalExitFailureUnresolved);
            }
            Arc::clone(&entry.carrier)
        };
        carrier
            .close_ingress_after_owner_failure()
            .await
            .map_err(|_| LogicalExecutionRuntimeRegistryError::RuntimeSourceClosed)?;
        let mut state = self.lock();
        let Some(RegistryEntry::RuntimeInstalled(entry)) = state
            .entries
            .get_mut(&registration.initial_execution.query_id())
        else {
            return Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration);
        };
        validate_generation(entry.registration.generation, registration.generation)?;
        if !Arc::ptr_eq(&entry.carrier, &carrier)
            || !entry
                .original_exit
                .as_ref()
                .is_some_and(|source| Arc::ptr_eq(source, original))
            || !carrier.source_idle()
        {
            return Err(LogicalExecutionRuntimeRegistryError::RuntimeSourceClosed);
        }
        entry.ingress_closed = true;
        drop(state);
        self.inner.progress.notify_waiters();
        Ok(())
    }

    pub(crate) async fn close_ingress_for_join(
        &self,
        registration: &LogicalExecutionRegistration,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        let Some(carrier) = self.runtime_carrier(registration)? else {
            let state = self.lock();
            return match state
                .entries
                .get(&registration.initial_execution.query_id())
            {
                Some(RegistryEntry::Joined(entry)) => {
                    validate_generation(entry.generation, registration.generation)?;
                    Err(LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted)
                }
                _ => Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration),
            };
        };
        self.claim_runtime_join(registration)?;
        {
            let state = self.lock();
            if matches!(state.entries.get(&registration.initial_execution.query_id()),
                Some(RegistryEntry::RuntimeInstalled(entry)) if entry.ingress_closed)
            {
                return Ok(());
            }
        }
        self.wait_active_backend_custody(registration).await;
        carrier.installed.request_close(RegistryClose::Retire);
        carrier.wait_ingress().await;
        self.record_ingress_closed(registration)
    }

    /// Waits on the same installed runtime carrier. Cancelling this future
    /// leaves its actual exit and the exclusive retirement claim in custody.
    pub(crate) async fn join(
        &self,
        registration: &mut LogicalExecutionRegistration,
    ) -> Result<LogicalExecutionJoinReceipt, LogicalExecutionRuntimeRegistryError> {
        self.claim_runtime_join(registration)?;
        self.wait_active_backend_custody(registration).await;
        self.close_ingress_for_join(registration).await?;
        let query = registration.initial_execution.query_id();
        let generation = registration.generation;
        let joined = loop {
            // Both the original role and shutdown may observe this SAME join.
            // Its completion event wakes each original waiter; no last-waker
            // overwrite can strand the role future in the fixed bank.
            let changed = self.inner.progress.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            tokio::select! {
                biased;
                result = std::future::poll_fn(|context| self.poll_original_join(query, generation, context)) => break result?,
                _ = &mut changed => {},
            }
        };
        Ok(LogicalExecutionJoinReceipt {
            registry_id: self.inner.id,
            initial_execution: joined.0,
            generation: joined.1,
            actor_id: joined.2,
            outcome: joined.3,
        })
    }

    fn poll_original_join(
        &self,
        query: QueryId,
        generation: u64,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<
        Result<
            (
                QueryExecutionId,
                u64,
                LogicalExecutionActorId,
                LogicalExecutionJoinOutcome,
            ),
            LogicalExecutionRuntimeRegistryError,
        >,
    > {
        if let Some(carrier) = match self.runtime_carrier_for_query(query, generation) {
            Ok(carrier) => carrier,
            Err(error) => return Poll::Ready(Err(error)),
        } {
            return self.poll_runtime_join(query, generation, carrier, false, cx);
        }
        let state = self.lock();
        match state.entries.get(&query) {
            Some(RegistryEntry::Joined(entry)) => {
                validate_generation(entry.generation, generation)?;
                Poll::Ready(Err(
                    LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted,
                ))
            }
            _ => Poll::Ready(Err(
                LogicalExecutionRuntimeRegistryError::UnknownRegistration,
            )),
        }
    }

    pub(super) fn original_exit_pending(&self) -> bool {
        self.lock().entries.values().any(|entry| match entry {
            RegistryEntry::Reserved(entry) => entry
                .original_exit
                .as_ref()
                .is_some_and(|s| s.pending_actor()),
            // Runtime actor custody belongs to this Registry. Its install-only
            // role ending cannot keep the old supervisor role loop alive;
            // process shutdown drains the same runtime entries afterwards.
            RegistryEntry::RuntimeInstalled(_) => false,
            RegistryEntry::Joined(_) => false,
        })
    }

    pub(super) fn mark_original_exit_ready(&self) {
        self.inner
            .original_exit_ready
            .store(true, Ordering::Release);
        self.inner.progress.notify_one();
    }
    pub(super) async fn original_exit_changed(&self) {
        self.inner.progress.notified().await;
    }

    /// The original map and service cursor only; no new task or completion map.
    pub(super) fn poll_original_exit_turn(
        &self,
        cursor: &mut OriginalExitCursor,
        budget: std::num::NonZeroUsize,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<()> {
        use std::ops::Bound::{Excluded, Unbounded};
        if !cursor.active {
            if !self.inner.original_exit_ready.swap(false, Ordering::AcqRel) {
                return Poll::Pending;
            }
            cursor.active = true;
            cursor.key = None;
        }
        for _ in 0..budget.get() {
            let selected = {
                let state = self.lock();
                state
                    .entries
                    .range((cursor.key.map_or(Unbounded, Excluded), Unbounded))
                    .next()
                    .map(|(&query, entry)| {
                        (
                            query,
                            match entry {
                                RegistryEntry::RuntimeInstalled(entry) => Some((
                                    entry.registration.generation,
                                    entry.registration.initial_execution,
                                )),
                                _ => None,
                            },
                        )
                    })
            };
            let Some((query, selected)) = selected else {
                cursor.key = None;
                cursor.active = false;
                return Poll::Pending;
            };
            cursor.key = Some(query);
            let Some((generation, initial)) = selected else {
                continue;
            };
            if let Ok(Some(carrier)) = self.runtime_carrier_for_query(query, generation) {
                carrier.poll_source(cx);
                // The installed handle keeps this observer registered for
                // protocol-ready progress as well as final Scope removal.
                let actually_exited = carrier.poll_exit(cx).is_ready();
                if carrier.explicit_join_claimed() {
                    // The explicit borrower owns the original receipt. Service
                    // progress may stabilize its actual exit but cannot steal it.
                    continue;
                }
                if !actually_exited {
                    let may_close = !self
                        .inner
                        .active_backend
                        .blocks_registration(initial, generation);
                    match carrier.poll_natural_retirement(cx, may_close) {
                        Poll::Pending | Poll::Ready(Err(_)) => continue,
                        Poll::Ready(Ok(())) => {}
                    }
                }
                if let Poll::Ready(Ok(proof)) =
                    self.poll_runtime_join(query, generation, carrier, true, cx)
                {
                    let receipt = LogicalExecutionJoinReceipt {
                        registry_id: self.inner.id,
                        initial_execution: proof.0,
                        generation: proof.1,
                        actor_id: proof.2,
                        outcome: proof.3,
                    };
                    let _retained = self.retire(receipt);
                    return Poll::Ready(());
                }
                continue;
            }
        }
        Poll::Ready(())
    }

    /// Requests original ingress closure, waits for actual runtime exit and
    /// consumes the exact retirement receipt. Cancelling this borrower leaves
    /// the same carrier, source and exclusive claim in the Registry.
    #[cfg(test)]
    pub(crate) async fn join_and_retire(
        &self,
        mut registration: LogicalExecutionRegistration,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.claim_runtime_join(&registration)?;
        self.wait_active_backend_custody(&registration).await;
        self.close_ingress_for_join(&registration).await?;
        let receipt = self.join(&mut registration).await?;
        self.retire(receipt).map_err(|(error, _)| error)
    }

    pub(crate) fn retire(
        &self,
        receipt: LogicalExecutionJoinReceipt,
    ) -> Result<
        (),
        (
            LogicalExecutionRuntimeRegistryError,
            LogicalExecutionJoinReceipt,
        ),
    > {
        let fail = |error, receipt| Err((error, receipt));
        if receipt.registry_id != self.inner.id {
            return fail(
                LogicalExecutionRuntimeRegistryError::ForeignRegistry,
                receipt,
            );
        }
        let query = receipt.initial_execution.query_id();
        let mut state = self.lock();
        match state.entries.get(&query) {
            Some(RegistryEntry::Joined(entry))
                if entry.generation == receipt.generation
                    && entry.initial_execution == receipt.initial_execution
                    && entry.actor_id == receipt.actor_id
                    && entry.outcome == receipt.outcome
                    && entry.outcome == original_exit_outcome(&entry.original_result) =>
            {
                let removed = state.entries.remove(&query);
                drop(state);
                drop(removed);
                self.inner.progress.notify_one();
                Ok(())
            }
            Some(RegistryEntry::Joined(_)) => fail(
                LogicalExecutionRuntimeRegistryError::StaleGeneration,
                receipt,
            ),
            Some(RegistryEntry::RuntimeInstalled(_) | RegistryEntry::Reserved(_)) => {
                fail(LogicalExecutionRuntimeRegistryError::JoinNotReady, receipt)
            }
            None => fail(
                LogicalExecutionRuntimeRegistryError::UnknownRegistration,
                receipt,
            ),
        }
    }

    #[cfg(test)]
    async fn observe_node_execution_convergence(
        &self,
        registration: &LogicalExecutionRegistration,
        node_execution: NodeExecutionRef,
        convergence: RegistryNodeExecutionConvergence,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        if let Some(carrier) = self.runtime_carrier(registration)? {
            let activation = {
                let state = self.lock();
                let Some(RegistryEntry::RuntimeInstalled(entry)) = state
                    .entries
                    .get(&registration.initial_execution.query_id())
                else {
                    return Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration);
                };
                *entry
                    .activations
                    .get(&node_execution.query_execution_id())
                    .ok_or(LogicalExecutionRuntimeRegistryError::NodeExecutionNotRegistered)?
            };
            let reply = carrier.enqueue_fact(LogicalHostFact::RegistryNodeExecution {
                activation,
                node_execution,
                convergence,
            });
            return carrier
                .wait_reply(&reply)
                .await
                .map(|_| ())
                .map_err(|_| LogicalExecutionRuntimeRegistryError::RuntimeSourceClosed);
        }

        Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration)
    }

    fn validate_registry(
        &self,
        registration: &LogicalExecutionRegistration,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        if registration.registry_id == self.inner.id {
            Ok(())
        } else {
            Err(LogicalExecutionRuntimeRegistryError::ForeignRegistry)
        }
    }

    fn lock(&self) -> MutexGuard<'_, RegistryState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn validate_generation(
    actual: u64,
    supplied: u64,
) -> Result<(), LogicalExecutionRuntimeRegistryError> {
    if actual == supplied {
        Ok(())
    } else {
        Err(LogicalExecutionRuntimeRegistryError::StaleGeneration)
    }
}

fn original_exit_outcome(result: &LogicalExit) -> LogicalExecutionJoinOutcome {
    match result {
        LogicalExit::Completed => LogicalExecutionJoinOutcome::Completed,
        LogicalExit::OwnerFailed(_) => LogicalExecutionJoinOutcome::RuntimeOwnerFailed,
    }
}

/// Passive proof that this exact installed carrier was committed to its
/// original Registry entry. Only this Registry constructs it. It owns no Work,
/// capacity, Scope or checked obligation, and promises no future liveness.
pub struct LogicalRegistryCommit {
    original: std::sync::Weak<dyn InstalledRuntime>,
}
impl LogicalRegistryCommit {
    pub fn matches(&self, original: &dyn InstalledRuntime) -> bool {
        self.original.strong_count() != 0
            && std::ptr::addr_eq(
                self.original.as_ptr(),
                original as *const dyn InstalledRuntime,
            )
    }
}
// The returned commit value retains the SAME aliases until its caller returns.
// Their presence is custody, not another registration or exit authority.
pub(crate) struct RuntimeInstalledLogicalExecution {
    pub _registration: Arc<LogicalExecutionRegistration>,
    pub _installed: Arc<dyn InstalledRuntime>,
}

/// An unsuccessful commit keeps the exact reserved registration and any
/// already installed original Scope under its installer, never a fake join.
pub(crate) struct RuntimeInstallRefusal {
    pub error: LogicalExecutionRuntimeRegistryError,
    pub reservation: LogicalExecutionRuntimeReservation,
    pub installed: Arc<dyn InstalledRuntime>,
}
impl fmt::Debug for RuntimeInstallRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeInstallRefusal")
            .field("error", &self.error)
            .field("reservation", &self.reservation)
            .finish_non_exhaustive()
    }
}

impl LogicalExecutionRuntimeReservation {
    /// Mint the original registration allocation once, before building Backend
    /// executors which must retain this SAME allocation across installation.
    pub(crate) fn runtime_registration(&mut self) -> Arc<LogicalExecutionRegistration> {
        self.runtime_registration
            .get_or_insert_with(|| {
                Arc::new(LogicalExecutionRegistration {
                    registry_id: self.registry.inner.id,
                    initial_execution: self.initial_execution,
                    generation: self.generation,
                })
            })
            .clone()
    }

    pub(crate) fn actor_instance(&self) -> LogicalExecutionActorId {
        LogicalExecutionActorId::from_raw(self.generation)
    }

    /// Commit a previously installed FE carrier to its reserved original slot.
    /// The installer retains its executors on any refusal and owns cleanup.
    pub(crate) fn install_runtime(
        mut self,
        start: &novarocks_logical_execution::start::LogicalStart,
        installed: Arc<dyn InstalledRuntime>,
    ) -> Result<RuntimeInstalledLogicalExecution, RuntimeInstallRefusal> {
        let invalid = {
            let state = self.registry.lock();
            match state.entries.get(&self.initial_execution.query_id()) {
                Some(RegistryEntry::Reserved(entry)) if entry.generation == self.generation => {
                    start.validate().is_err()
                        || start.first_attempt.activation.execution() != self.initial_execution
                        || start.actor_instance != self.actor_instance()
                        || start.first_attempt.node_executions.len() != entry.node_executions.len()
                        || start
                            .first_attempt
                            .node_executions
                            .iter()
                            .any(|p| !entry.node_executions.contains(p))
                }
                _ => true,
            }
        };
        if invalid {
            return Err(RuntimeInstallRefusal {
                error: LogicalExecutionRuntimeRegistryError::ConfigDoesNotMatchReservation,
                reservation: self,
                installed,
            });
        }
        let source = match installed.source(LogicalSourceKind::Registry) {
            Ok(source) => source,
            Err(_) => {
                return Err(RuntimeInstallRefusal {
                    error: LogicalExecutionRuntimeRegistryError::RuntimeSourceClosed,
                    reservation: self,
                    installed,
                });
            }
        };
        let registration = self.runtime_registration();
        let carrier = RuntimeCarrier::new(
            installed.clone(),
            source,
            Arc::downgrade(&self.registry.inner),
        );
        let query = self.initial_execution.query_id();
        let closing = {
            let mut state = self.registry.lock();
            let reserved = match state.entries.remove(&query) {
                Some(RegistryEntry::Reserved(entry)) if entry.generation == self.generation => {
                    entry
                }
                _ => unreachable!("the unique original reservation retains its exact slot"),
            };
            if let Some(original) = &reserved.original_exit {
                original.runtime_installed_silent(OriginalAssociation {
                    registry: self.registry.inner.id,
                    initial: self.initial_execution,
                    generation: self.generation,
                });
            }
            let closing = !state.accepting;
            state.entries.insert(
                query,
                RegistryEntry::RuntimeInstalled(RuntimeInstalledEntry {
                    memory: self.memory.take(),
                    registration: registration.clone(),
                    actor_id: start.actor_instance,
                    carrier: carrier.clone(),
                    original_exit: reserved.original_exit,
                    ingress_closed: false,
                    activations: BTreeMap::from([(
                        start.first_attempt.activation.execution(),
                        start.first_attempt.activation,
                    )]),
                }),
            );
            closing
        };
        self.active = false;
        self.registry.inner.progress.notify_waiters();
        if closing {
            installed.request_close(novarocks_logical_execution::input::RegistryClose::Shutdown);
        }
        // All original association/map metadata is committed before this
        // foreign notification, and no Registry lock is held across it.
        installed.registry_committed(LogicalRegistryCommit {
            original: Arc::downgrade(&installed),
        });
        Ok(RuntimeInstalledLogicalExecution {
            _registration: registration,
            _installed: installed,
        })
    }
}

impl LogicalExecutionRuntimeRegistryHandle {
    fn claim_runtime_join(
        &self,
        registration: &LogicalExecutionRegistration,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        let state = self.lock();
        if let Some(RegistryEntry::RuntimeInstalled(entry)) = state
            .entries
            .get(&registration.initial_execution.query_id())
        {
            validate_generation(entry.registration.generation, registration.generation)?;
            entry.carrier.claim_explicit_join();
        }
        Ok(())
    }

    fn runtime_carrier(
        &self,
        registration: &LogicalExecutionRegistration,
    ) -> Result<Option<Arc<RuntimeCarrier>>, LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        self.runtime_carrier_for_query(
            registration.initial_execution.query_id(),
            registration.generation,
        )
    }
    fn runtime_carrier_for_query(
        &self,
        query: QueryId,
        generation: u64,
    ) -> Result<Option<Arc<RuntimeCarrier>>, LogicalExecutionRuntimeRegistryError> {
        let state = self.lock();
        match state.entries.get(&query) {
            Some(RegistryEntry::RuntimeInstalled(entry)) => {
                validate_generation(entry.registration.generation, generation)?;
                Ok(Some(entry.carrier.clone()))
            }
            Some(RegistryEntry::Reserved(entry)) => {
                validate_generation(entry.generation, generation)?;
                Ok(None)
            }
            Some(RegistryEntry::Joined(entry)) => {
                validate_generation(entry.generation, generation)?;
                Ok(None)
            }
            None => Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration),
        }
    }

    /// Installation/activation author records the exact activation once. This
    /// does not freeze a successor to the initial backend node execution count.
    pub(crate) fn register_runtime_activation(
        &self,
        registration: &LogicalExecutionRegistration,
        activation: novarocks_coordination_types::AttemptActivationIdentity,
    ) -> Result<(), LogicalExecutionRuntimeRegistryError> {
        self.validate_registry(registration)?;
        let mut state = self.lock();
        let Some(RegistryEntry::RuntimeInstalled(entry)) = state
            .entries
            .get_mut(&registration.initial_execution.query_id())
        else {
            return Err(LogicalExecutionRuntimeRegistryError::UnknownRegistration);
        };
        validate_generation(entry.registration.generation, registration.generation)?;
        if activation.actor() != entry.actor_id
            || activation.execution().query_id() != registration.initial_execution.query_id()
        {
            return Err(LogicalExecutionRuntimeRegistryError::NodeExecutionNotRegistered);
        }
        match entry.activations.entry(activation.execution()) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(activation);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(slot) if *slot.get() == activation => {
                Ok(())
            }
            _ => Err(LogicalExecutionRuntimeRegistryError::StaleGeneration),
        }
    }

    fn poll_runtime_join(
        &self,
        query: QueryId,
        generation: u64,
        carrier: Arc<RuntimeCarrier>,
        natural: bool,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<
        Result<
            (
                QueryExecutionId,
                u64,
                LogicalExecutionActorId,
                LogicalExecutionJoinOutcome,
            ),
            LogicalExecutionRuntimeRegistryError,
        >,
    > {
        carrier.poll_source(cx);
        let result = std::task::ready!(carrier.poll_exit(cx));
        let initial = {
            let state = self.lock();
            let Some(RegistryEntry::RuntimeInstalled(entry)) = state.entries.get(&query) else {
                return Poll::Ready(Err(
                    LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted,
                ));
            };
            validate_generation(entry.registration.generation, generation)?;
            entry.registration.initial_execution
        };
        if self
            .inner
            .active_backend
            .blocks_registration(initial, generation)
            || !carrier.source_idle()
        {
            return Poll::Pending;
        }
        let original_result = result.clone();
        let outcome = original_exit_outcome(&original_result);
        let (proof, removed, source) = {
            let mut state = self.lock();
            let Some(RegistryEntry::RuntimeInstalled(entry)) = state.entries.get_mut(&query) else {
                return Poll::Ready(Err(
                    LogicalExecutionRuntimeRegistryError::JoinAlreadyCompleted,
                ));
            };
            validate_generation(entry.registration.generation, generation)?;
            if natural && carrier.explicit_join_claimed() {
                return Poll::Pending;
            }
            let source = entry.original_exit.clone();
            let proof = (initial, generation, entry.actor_id, outcome);
            if let Some(source) = &source {
                source.runtime_joined_silent(
                    OriginalAssociation {
                        registry: self.inner.id,
                        initial,
                        generation,
                    },
                    result,
                );
            }
            let joined = JoinedEntry {
                generation,
                initial_execution: initial,
                actor_id: entry.actor_id,
                outcome,
                original_result,
                original_exit: source.clone(),
            };
            let removed = state.entries.insert(query, RegistryEntry::Joined(joined));
            (proof, removed, source)
        };
        drop(removed);
        if let Some(source) = source {
            // The install-only role's earlier completion deferred this body.
            // Actual runtime Actor/Scope exit now permits its original tail.
            source.retire_backend_body_silent();
            source.report_exit(self.recovery());
            source.notify();
        }
        self.inner.progress.notify_waiters();
        Poll::Ready(Ok(proof))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(in crate::coordination) use tests::{
    install_backend_component_runtime, install_backend_component_runtime_for_original,
};
