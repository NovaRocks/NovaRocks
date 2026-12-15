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

//! Read-only original inventory for supervised physical cleanup. A snapshot
//! authorizes no dispatch, settlement, positive remote fact or actual exit.

use super::*;

/// Weak notification of the SAME original outer owner, independent of the
/// application executor's final Drop. It grants no publication, Work or exit.
#[derive(Clone)]
pub struct LogicalOwnerFailureObserver {
    original: Weak<OriginalLogicalExit>,
}
impl LogicalOwnerFailureObserver {
    pub fn report(&self, error: QueryExecutionError) -> bool {
        let Some(original) = self.original.upgrade() else {
            return false;
        };
        let first = original.retain_owner_failure_silent(error);
        original.notify();
        if first {
            original.notify_owner_failure();
        }
        true
    }
}

#[derive(Clone)]
pub struct BackendCleanupPreparation {
    pub execution: QueryExecutionId,
    pub schedule: Arc<AttemptSchedule>,
    pub activation_started: Option<AttemptActivationIdentity>,
    pub terminal_cut: Option<(
        AttemptActivationIdentity,
        MonotonicInstant,
        MonotonicInstant,
    )>,
    pub dormant: bool,
}
#[derive(Clone, Copy, Debug)]
pub struct BackendCleanupActive {
    pub activation: AttemptActivationIdentity,
    /// Passive facts from the same retained port, never a new read capability.
    pub read_root: Option<novarocks_execution_types::TaskIdentity>,
    pub read_closing: bool,
    pub read_sealed: bool,
    pub resources_exited: bool,
    pub adopted: bool,
    pub dormant_retired: bool,
    pub terminal_cut: Option<(MonotonicInstant, MonotonicInstant)>,
}
#[derive(Clone)]
pub struct BackendCleanupInventory {
    pub initial_activation: AttemptActivationIdentity,
    pub preparation: Option<BackendCleanupPreparation>,
    pub active: Option<BackendCleanupActive>,
}
impl BackendExecutor {
    /// Called only by the original credentialed failure job after its Source
    /// has observed OTHER original jobs/captures exiting. This closes the same
    /// RPC body, not the App aliases, current job, actor or Registry Join.
    /// All local markers below belong to real original cleanup operations;
    /// absent resource Options alone never grant this close.
    pub fn close_original_body_for_cleanup(
        &self,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async move {
            use crate::coordination::original_exit::OriginalBackendBodyCloseRefusal as Refusal;
            let original = self
                .original_exit
                .upgrade()
                .ok_or_else(|| protocol("backend body cleanup lost its original logical source"))?;
            if !Arc::ptr_eq(&original.backend, &self.body) {
                return Err(protocol(Refusal::ForeignSource.detail()));
            }
            // This existing operation verifies the SAME Registry entry,
            // typed owner failure and actual FA receiver failure fence. It
            // closes ingress without waiting for this caller's own HostExit.
            self.registry
                .close_runtime_ingress_after_owner_failure(&self.registration, &original)
                .await
                .map_err(|error| projected(error.failure_fact(), error.safe_detail()))?;
            original
                .close_runtime_backend_body_for_cleanup(
                    &self.body,
                    self.registration.initial_execution(),
                    |body| self.qualify_original_body_cleanup(body),
                )
                .await
                .map_err(|refusal| match refusal {
                    Refusal::BodyUnproven | Refusal::BodyDropPanicked => {
                        panic_error(refusal.detail())
                    }
                    _ => protocol(refusal.detail()),
                })
        })
    }

    pub(super) fn qualify_original_body_cleanup(
        &self,
        body: &OriginalBackendPreparation,
    ) -> Result<(), crate::coordination::original_exit::OriginalBackendBodyCloseRefusal> {
        use crate::coordination::original_exit::OriginalBackendBodyCloseRefusal as Refusal;
        let session = body.session.as_ref().ok_or(Refusal::BodyUnproven)?;
        if !session.preparation_retired_for_cleanup() {
            return Err(Refusal::LocalWorkPending);
        }
        let storage = self.lock();
        // A separately recovered output is not proof that its original future
        // destructor returned. Preserve that independent local UNKNOWN even
        // after the known dormant/active Box has actually been cleaned.
        if storage.causes.values().any(|causes| {
            causes
                .cleanup
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some()
        }) {
            return Err(Refusal::BodyUnproven);
        }
        if storage.dormant_execution.is_some()
            || !body.dormant.owner_retired_for_cleanup()
                && storage.cleaned_dormant_execution.is_none()
        {
            return Err(Refusal::LocalWorkPending);
        }
        if let Some(original) = &storage.active {
            if !original.resources_exited
                || original.cleanup_adopted && !original.dormant_retired_for_cleanup
            {
                return Err(Refusal::LocalWorkPending);
            }
        } else if storage.cleaned_dormant_execution != Some(self.initial_activation.execution()) {
            return Err(Refusal::LocalWorkPending);
        }
        if !storage.ready_tails.is_empty() {
            return Err(Refusal::LocalWorkPending);
        }
        for slot in storage.tails.values() {
            let state = slot.lock();
            if state.phase != TailPhase::Joined || !state.cleanup_returned {
                return Err(Refusal::LocalWorkPending);
            }
            if state.join_failure.is_some() || slot.causes.failed() {
                return Err(Refusal::BodyUnproven);
            }
        }
        Ok(())
    }

    pub fn owner_failure_observer(&self) -> LogicalOwnerFailureObserver {
        LogicalOwnerFailureObserver {
            original: self.original_exit.clone(),
        }
    }

    /// Physically converge/drop the SAME unactivated original. This reports
    /// only local cleanup, never DormantConverged or positive remote closure to
    /// the dead LP. Old raw activation/preparation causes remain retained.
    pub fn converge_dormant_for_owner_failure(
        &self,
        execution: QueryExecutionId,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async move {
            if self.lock().cleaned_dormant_execution == Some(execution) {
                return Ok(());
            }
            if execution != self.initial_activation.execution() {
                return Err(protocol("dormant cleanup has another execution"));
            }
            let mut body = self.body.lock().await;
            let dormant = {
                let storage = self.lock();
                if storage.active.is_some() || body.pending_activated.is_some() {
                    return Err(protocol("dormant cleanup has an original active output"));
                }
                storage.dormant_execution
            };
            if dormant != Some(execution) {
                return Err(protocol(
                    "dormant cleanup lacks the exact original owner binding",
                ));
            }
            let causes = self.causes(execution, 25);
            if causes.failed() {
                return Err(panic_error(
                    "original dormant cleanup source remains unproven",
                ));
            }
            if !body.dormant.convergence_completed() {
                let (owner, original) = body
                    .dormant
                    .convergence_parts()
                    .ok_or_else(|| panic_error("original dormant convergence is unavailable"))?;
                let cancellation = self.cancellation.clone();
                let future = match catch_unwind(AssertUnwindSafe(move || {
                    owner.converge(cancellation)
                })) {
                    Ok(future) => future,
                    Err(payload) => {
                        *original = Some(crate::api::DormantConvergenceFailure::PollPanic(payload));
                        return Err(panic_error("original dormant cleanup factory panicked"));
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
                if !succeeded || outcome.is_err() || causes.failed() {
                    body.dormant.record_convergence_unproven();
                    return Err(panic_error("original dormant convergence is unproven"));
                }
                body.dormant.record_convergence_completed();
            }
            if body.dormant.convergence_failure().is_some()
                || body.dormant.drop_unproven() && !body.dormant.has_owner_for_cleanup()
            {
                return Err(panic_error("original dormant destruction remains unproven"));
            }
            let drop_causes = self.causes(execution, 26);
            match catch_unwind(AssertUnwindSafe(|| {
                body.dormant.retire_after_convergence_for_cleanup()
            })) {
                Ok(Ok(())) => {}
                Ok(Err(())) => return Err(panic_error("original dormant destruction is unproven")),
                Err(original) => {
                    drop_causes.retain(original, true);
                    return Err(panic_error("original dormant destruction panicked"));
                }
            }
            let mut storage = self.lock();
            storage.dormant_execution = None;
            storage.cleaned_dormant_execution = Some(execution);
            Ok(())
        })
    }

    /// Convert the immutable original failure deadline once when its cleanup
    /// owner starts. Reusing this returned instant never renews the budget.
    pub fn original_cleanup_deadline(&self, deadline: MonotonicInstant) -> Instant {
        self.absolute(deadline)
    }

    /// Request and settle the SAME Registry ingress after original owner
    /// failure. This does not join/retire the Registry or report a local exit.
    pub fn close_registry_ingress_after_owner_failure(
        &self,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async move {
            let original = self
                .original_exit
                .upgrade()
                .ok_or_else(|| protocol("failed ingress close lost its original logical source"))?;
            self.registry
                .close_runtime_ingress_after_owner_failure(&self.registration, &original)
                .await
                .map_err(|error| projected(error.failure_fact(), error.safe_detail()))
        })
    }

    /// Inspect only retained original rows. This linear snapshot belongs in the
    /// credentialed cleanup job, never the bounded actor/Source poller. It does
    /// not wait for a borrowed Backend owner or infer any missing owner exited.
    pub fn cleanup_inventory(&self) -> Result<BackendCleanupInventory, QueryExecutionError> {
        let storage = self.lock();
        let prepared = &storage.prepared;
        let execution = self.initial_activation.execution();
        if prepared.schedule.execution() != execution {
            return Err(protocol(
                "cleanup inventory has another original prepared execution",
            ));
        }
        let preparation = BackendCleanupPreparation {
            execution,
            schedule: Arc::clone(&prepared.schedule),
            activation_started: prepared.activation_started,
            terminal_cut: prepared.terminal_cut,
            dormant: storage.dormant_execution == Some(execution),
        };
        let active = if let Some(row) = storage.active.as_ref() {
            let activation = prepared
                .activation_started
                .filter(|a| *a == self.initial_activation)
                .ok_or_else(|| {
                    protocol("cleanup inventory lacks the exact original Activate identity")
                })?;
            Some(BackendCleanupActive {
                activation,
                read_root: row.read.as_ref().map(|read| read.root),
                read_closing: row.read.as_ref().is_some_and(|read| read.closing),
                read_sealed: row.read.as_ref().is_some_and(|read| read.sealed),
                resources_exited: row.resources_exited,
                adopted: row.cleanup_adopted,
                dormant_retired: row.dormant_retired_for_cleanup,
                terminal_cut: row.terminal_cut,
            })
        } else {
            None
        };
        Ok(BackendCleanupInventory {
            initial_activation: self.initial_activation,
            preparation: Some(preparation),
            active,
        })
    }
}
