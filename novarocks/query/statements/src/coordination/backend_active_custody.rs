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

//! Original activation-return custody under the same runtime registration.
//! Live Backend resources belong to the installed Source. This table records
//! only the original return and its checked local disposition, never protocol
//! dispatch, remote closure, Work or an active execution behavior.

use super::original_exit::LogicalReclaimer;
use crate::api::{
    ActivatedAttempt, BackendRowsAttemptRuntime, QueryExecutionError, QueryExecutionErrorKind,
    StatementBackendHealthFailure,
};
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct BackendActiveCustodyKey {
    pub(crate) initial: QueryExecutionId,
    pub(crate) generation: u64,
    pub(crate) execution: QueryExecutionId,
}
impl BackendActiveCustodyKey {
    fn registration_lower_bound(initial: QueryExecutionId, generation: u64) -> Self {
        Self {
            initial,
            generation,
            execution: QueryExecutionId::new(
                QueryId::new(i64::MIN, i64::MIN),
                AttemptId::new(1).expect("lowest nonzero attempt"),
            )
            .expect("signed-min query halves are nonzero"),
        }
    }
}
// A completion-only return still occupies Returned. Absence of rows never
// means Reserved, actual Backend resource exit, or permission to remove a slot.
enum ReturnState {
    Reserved,
    Received(AttemptActivationIdentity),
    Returned(AttemptActivationIdentity),
    Borrowed(AttemptActivationIdentity),
    // This is retained custody, not another failure decision. Keep the exact
    // activation and raw failure alive in the original query receiver.
    Unproven {
        _activation: AttemptActivationIdentity,
        _failure: StatementBackendHealthFailure,
    },
    Closed,
}
struct ActiveSlot {
    original_exit: Weak<super::original_exit::OriginalLogicalExit>,
    node_executions: BTreeSet<NodeExecutionRef>,
    state: Mutex<ReturnState>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PendingBackendCleanupRefusal {
    Registry(super::LogicalExecutionRuntimeRegistryError),
    ForeignSource,
    NotStaged,
    SlotUnavailable,
    ForeignSlot,
    OwnerUnavailable,
}
impl PendingBackendCleanupRefusal {
    pub(crate) fn query_error(self) -> QueryExecutionError {
        use crate::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        let (fact, detail) = match self {
            Self::Registry(error) => (error.failure_fact(), error.safe_detail()),
            other => (
                QueryFailureReason::ResultProtocol.failure_fact(),
                SafeDetail::truncating(match other {
                    Self::ForeignSource => "pending Cleanup has another original Source",
                    Self::NotStaged => "pending Cleanup has no original staged output",
                    Self::SlotUnavailable => "pending Cleanup lost its original slot",
                    Self::ForeignSlot => "pending Cleanup has another original slot",
                    Self::OwnerUnavailable => "pending Cleanup has no staged original return",
                    Self::Registry(_) => unreachable!("registry refusal projected separately"),
                }),
            ),
        };
        QueryExecutionError::from_execution(ExecutionFailureInput::new(
            fact,
            detail,
            ExecutionFailureSite::Coordinator,
        ))
    }
}
#[derive(Clone)]
pub(crate) struct BackendActiveCustodyRegistry {
    slots: Arc<Mutex<BTreeMap<BackendActiveCustodyKey, Arc<ActiveSlot>>>>,
    recovery: Arc<LogicalReclaimer>,
    progress: Arc<Notify>,
}
impl BackendActiveCustodyRegistry {
    pub(super) fn new(recovery: Arc<LogicalReclaimer>, progress: Arc<Notify>) -> Self {
        Self {
            slots: Arc::new(Mutex::new(BTreeMap::new())),
            recovery,
            progress,
        }
    }
    pub(super) fn reserve_with_original_exit(
        &self,
        key: BackendActiveCustodyKey,
        node_executions: &[NodeExecutionRef],
        original_exit: Weak<super::original_exit::OriginalLogicalExit>,
    ) -> Option<BackendActivationReservationObligation> {
        let exact = node_executions.iter().copied().collect::<BTreeSet<_>>();
        if exact.is_empty()
            || exact.len() != node_executions.len()
            || exact
                .iter()
                .any(|p| p.query_execution_id() != key.execution)
        {
            return None;
        }
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        if slots.contains_key(&key) {
            return None;
        }
        let slot = Arc::new(ActiveSlot {
            original_exit,
            node_executions: exact,
            state: Mutex::new(ReturnState::Reserved),
        });
        slots.insert(key, slot.clone());
        Some(BackendActivationReservationObligation {
            custody: Some(BackendActivationReturnCustody {
                storage: self.clone(),
                key,
                slot,
            }),
        })
    }
    pub(super) fn take_staged_for_cleanup(
        &self,
        initial: QueryExecutionId,
        generation: u64,
        original_exit: &Arc<super::original_exit::OriginalLogicalExit>,
        pending: &mut Option<PendingBackendActivationObligation>,
    ) -> Result<
        (
            BackendActivationReturnObligation,
            Option<BackendRowsAttemptRuntime>,
        ),
        PendingBackendCleanupRefusal,
    > {
        let Some(PendingBackendActivationObligation {
            state:
                PendingActivationState::Staged {
                    key,
                    slot,
                    activation,
                    ..
                },
        }) = pending.as_ref()
        else {
            return Err(PendingBackendCleanupRefusal::NotStaged);
        };
        let key = *key;
        let activation = *activation;
        if key.initial != initial
            || key.generation != generation
            || key.execution.query_id() != initial.query_id()
            || activation.execution() != key.execution
        {
            return Err(PendingBackendCleanupRefusal::ForeignSlot);
        }
        let slot = slot
            .upgrade()
            .ok_or(PendingBackendCleanupRefusal::SlotUnavailable)?;
        let slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        if !slots
            .get(&key)
            .is_some_and(|original| Arc::ptr_eq(original, &slot))
            || !slot.original_exit.ptr_eq(&Arc::downgrade(original_exit))
        {
            return Err(PendingBackendCleanupRefusal::ForeignSlot);
        }
        let mut state = slot.state.lock().unwrap_or_else(|p| p.into_inner());
        if !matches!(*state, ReturnState::Returned(original) if original == activation) {
            return Err(PendingBackendCleanupRefusal::OwnerUnavailable);
        }
        let Some(PendingBackendActivationObligation {
            state: PendingActivationState::Staged { rows, .. },
        }) = pending.take()
        else {
            unreachable!()
        };
        *state = ReturnState::Borrowed(activation);
        drop(state);
        drop(slots);
        Ok((
            BackendActivationReturnObligation {
                custody: BackendActivationReturnCustody {
                    storage: self.clone(),
                    key,
                    slot,
                },
                activation,
                consumed: false,
            },
            rows,
        ))
    }
    fn remove_reserved(&self, custody: &BackendActivationReturnCustody) {
        let removed = {
            let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
            if !slots
                .get(&custody.key)
                .is_some_and(|s| Arc::ptr_eq(s, &custody.slot))
            {
                return;
            }
            let state = custody.slot.state.lock().unwrap_or_else(|p| p.into_inner());
            if !matches!(*state, ReturnState::Reserved) {
                return;
            }
            drop(state);
            slots.remove(&custody.key)
        };
        if let Some(removed) = removed {
            if let Some(source) = removed.original_exit.upgrade() {
                source.backend_return_silent(
                    custody.key,
                    super::LocalExecutionDisposition::ActualSourcesExited,
                );
            }
            drop(removed);
            self.progress.notify_waiters();
        }
    }
    fn complete_silent(
        &self,
        custody: &BackendActivationReturnCustody,
        activation: AttemptActivationIdentity,
    ) {
        let removed = {
            let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
            assert!(
                slots
                    .get(&custody.key)
                    .is_some_and(|s| Arc::ptr_eq(s, &custody.slot)),
                "the original backend return slot remains registered until actual local closure"
            );
            let mut state = custody.slot.state.lock().unwrap_or_else(|p| p.into_inner());
            assert!(
                matches!(*state, ReturnState::Borrowed(original) if original == activation),
                "only the original borrowed activation return can complete"
            );
            *state = ReturnState::Closed;
            drop(state);
            slots.remove(&custody.key)
        };
        if let Some(source) = custody.slot.original_exit.upgrade() {
            source.backend_return_silent(
                custody.key,
                super::LocalExecutionDisposition::OriginalPaidOwnerReturn,
            );
        }
        drop(removed);
    }
    pub(super) fn take_failed_registration(
        &self,
        initial: QueryExecutionId,
        generation: u64,
    ) -> Box<dyn Send> {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        let mut held = Vec::new();
        while let Some(key) = slots
            .range(BackendActiveCustodyKey::registration_lower_bound(initial, generation)..)
            .next()
            .map(|(&key, _)| key)
            .filter(|key| key.initial == initial && key.generation == generation)
        {
            held.push((key, slots.remove(&key).unwrap()));
        }
        Box::new(held)
    }

    pub(crate) fn blocks_registration(&self, initial: QueryExecutionId, generation: u64) -> bool {
        self.slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .range(BackendActiveCustodyKey::registration_lower_bound(initial, generation)..)
            .next()
            .is_some_and(|(key, _)| key.initial == initial && key.generation == generation)
    }
    pub(crate) fn len(&self) -> usize {
        self.slots.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
    #[cfg(test)]
    pub(crate) fn registration_health(
        &self,
        initial: QueryExecutionId,
        generation: u64,
    ) -> Option<QueryExecutionError> {
        self.slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .range(BackendActiveCustodyKey::registration_lower_bound(initial, generation)..)
            .take_while(|(key, _)| key.initial == initial && key.generation == generation)
            .find_map(|(_, slot)| {
                let state = slot.state.lock().unwrap_or_else(|p| p.into_inner());
                match &*state {
                    ReturnState::Received(_) | ReturnState::Returned(_) => {
                        Some(QueryExecutionError::new(
                            QueryExecutionErrorKind::Failed,
                            "successful Activation still awaits its original handoff",
                        ))
                    }
                    ReturnState::Unproven {
                        _failure: failure, ..
                    } => Some(QueryExecutionError::new(
                        QueryExecutionErrorKind::Failed,
                        failure.detail(),
                    )),
                    _ => None,
                }
            })
    }
    pub(crate) fn abandon_for_process_exit(&self) {
        let slots = std::mem::take(&mut *self.slots.lock().unwrap_or_else(|p| p.into_inner()));
        drop(slots);
    }
    pub(super) fn slot_layout() -> std::alloc::Layout {
        novarocks_scalar_types::owned_resources::layout::arc_layout(std::alloc::Layout::new::<
            ActiveSlot,
        >())
        .expect("fixed original backend return slot layout")
    }
}
struct BackendActivationReturnCustody {
    storage: BackendActiveCustodyRegistry,
    key: BackendActiveCustodyKey,
    slot: Arc<ActiveSlot>,
}
/// Checked by the original RPC body close: a pending output prevents close.
/// This obligation has no Drop exit check and cannot author actual resource exit.
#[must_use = "Adopt or finish the same successful original activation return"]
pub(crate) struct PendingBackendActivationObligation {
    state: PendingActivationState,
}
enum PendingActivationState {
    Unbound {
        original: ActivatedAttempt,
        key: BackendActiveCustodyKey,
        slot: Weak<ActiveSlot>,
    },
    Staged {
        key: BackendActiveCustodyKey,
        slot: Weak<ActiveSlot>,
        activation: AttemptActivationIdentity,
        rows: Option<BackendRowsAttemptRuntime>,
    },
}
impl PendingBackendActivationObligation {
    pub(crate) fn staged_execution(&self) -> Option<QueryExecutionId> {
        match &self.state {
            PendingActivationState::Staged { key, .. } => Some(key.execution),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) fn staged_slot_address(&self) -> Option<usize> {
        match &self.state {
            PendingActivationState::Staged { slot, .. } => {
                slot.upgrade().map(|s| Arc::as_ptr(&s) as usize)
            }
            _ => None,
        }
    }
}
/// Drop removes only an unused Reserved slot. Returned outputs remain in their
/// same canonical slot until the original Backend cleanup consumes them.
#[must_use = "Stage the original activation return or release an unused reservation"]
pub(crate) struct BackendActivationReservationObligation {
    custody: Option<BackendActivationReturnCustody>,
}
impl BackendActivationReservationObligation {
    /// Receive into the original stable body and canonical slot BEFORE the
    /// borrowed Future can be destroyed. No identity refusal can turn a
    /// received output back into an unused reservation.
    pub(crate) fn receive_activated_in(
        &self,
        source: &mut Option<PendingBackendActivationObligation>,
        original: ActivatedAttempt,
    ) {
        assert!(source.is_none(), "one original activation output");
        let custody = self
            .custody
            .as_ref()
            .expect("same original activation reservation");
        let activation = original.activation();
        *source = Some(PendingBackendActivationObligation {
            state: PendingActivationState::Unbound {
                original,
                key: custody.key,
                slot: Arc::downgrade(&custody.slot),
            },
        });
        let mut state = custody.slot.state.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            matches!(*state, ReturnState::Reserved),
            "receive into the original unused slot"
        );
        *state = ReturnState::Received(activation);
    }
    pub(crate) fn stage_activated_in(
        &self,
        expected: AttemptActivationIdentity,
        expected_root: TaskIdentity,
        source: &mut Option<PendingBackendActivationObligation>,
    ) -> Result<(), QueryExecutionError> {
        let custody = self
            .custody
            .as_ref()
            .ok_or_else(|| protocol("original activation reservation is absent"))?;
        let Some(PendingBackendActivationObligation {
            state:
                PendingActivationState::Unbound {
                    original,
                    key,
                    slot,
                },
        }) = source.as_ref()
        else {
            return Err(protocol(
                "original successful activation source is absent or already staged",
            ));
        };
        if *key != custody.key || !slot.ptr_eq(&Arc::downgrade(&custody.slot)) {
            return Err(protocol(
                "original activation output belongs to another exact slot",
            ));
        }
        if original.activation() != expected
            || expected.execution() != custody.key.execution
            || expected_root.query_execution_id() != expected.execution()
        {
            return Err(protocol(
                "returned activation differs from the original action",
            ));
        }
        if let Some(rows) = original.rows()
            && (rows.binding.frontier.root() != expected_root
                || !custody.slot.node_executions.iter().any(|p| {
                    p.worker_process_id() == rows.binding.frontier.root().worker_process_id()
                }))
        {
            return Err(protocol(
                "returned root binding differs from its original roster",
            ));
        }
        let mut state = custody.slot.state.lock().unwrap_or_else(|p| p.into_inner());
        if !matches!(*state, ReturnState::Received(activation) if activation == original.activation())
        {
            return Err(protocol(
                "original activation slot has no same received output",
            ));
        }
        let Some(PendingBackendActivationObligation {
            state: PendingActivationState::Unbound { original, .. },
        }) = source.take()
        else {
            unreachable!()
        };
        let (activation, rows) = original.into_parts();
        *state = ReturnState::Returned(activation);
        *source = Some(PendingBackendActivationObligation {
            state: PendingActivationState::Staged {
                key: custody.key,
                slot: Arc::downgrade(&custody.slot),
                activation,
                rows,
            },
        });
        drop(state);
        Ok(())
    }
    pub(crate) fn finish_activated_in(
        &mut self,
        source: &mut Option<PendingBackendActivationObligation>,
    ) -> Result<
        (
            BackendActivationReturnObligation,
            Option<BackendRowsAttemptRuntime>,
        ),
        QueryExecutionError,
    > {
        let custody = self
            .custody
            .as_ref()
            .ok_or_else(|| protocol("original activation reservation is absent"))?;
        let Some(PendingBackendActivationObligation {
            state:
                PendingActivationState::Staged {
                    key,
                    slot,
                    activation,
                    ..
                },
        }) = source.as_ref()
        else {
            return Err(protocol("original activation output is not staged"));
        };
        let activation = *activation;
        if *key != custody.key || !slot.ptr_eq(&Arc::downgrade(&custody.slot)) {
            return Err(protocol(
                "original activation output belongs to another exact slot",
            ));
        }
        let mut state = custody.slot.state.lock().unwrap_or_else(|p| p.into_inner());
        if !matches!(*state, ReturnState::Returned(original) if original == activation) {
            return Err(protocol("original activation slot has no staged return"));
        }
        let Some(PendingBackendActivationObligation {
            state: PendingActivationState::Staged { rows, .. },
        }) = source.take()
        else {
            unreachable!()
        };
        *state = ReturnState::Borrowed(activation);
        drop(state);
        Ok((
            BackendActivationReturnObligation {
                custody: self.custody.take().expect("validated original reservation"),
                activation,
                consumed: false,
            },
            rows,
        ))
    }
}
impl Drop for BackendActivationReservationObligation {
    fn drop(&mut self) {
        if let Some(custody) = self.custody.take() {
            custody.storage.remove_reserved(&custody);
        }
    }
}
/// Drop checks that actual installed resource closure completed the original
/// return. An unfinished return preserves the same slot in the query receiver;
/// it never reports Backend, AP or remote closure from passive data alone.
#[must_use = "Complete the original return only after installed resources actually exit"]
pub(crate) struct BackendActivationReturnObligation {
    custody: BackendActivationReturnCustody,
    activation: AttemptActivationIdentity,
    consumed: bool,
}
impl fmt::Debug for BackendActivationReturnObligation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackendActivationReturnObligation")
            .field("activation", &self.activation)
            .field("consumed", &self.consumed)
            .finish_non_exhaustive()
    }
}
impl BackendActivationReturnObligation {
    #[cfg(test)]
    pub(crate) fn slot_address(&self) -> usize {
        Arc::as_ptr(&self.custody.slot) as usize
    }
    #[must_use = "Notify original registry progress after caller metadata is stable"]
    pub(crate) fn retire_local(&mut self) -> Arc<Notify> {
        assert!(!self.consumed, "the original backend return retires once");
        self.custody
            .storage
            .complete_silent(&self.custody, self.activation);
        self.consumed = true;
        // The caller records its actual-exit observation before any wake.
        self.custody.storage.progress.clone()
    }
}
#[derive(Debug)]
struct UnclosedBackendActivationReturn;
impl fmt::Display for UnclosedBackendActivationReturn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original Activation return has no proven local closure")
    }
}
impl std::error::Error for UnclosedBackendActivationReturn {}
impl Drop for BackendActivationReturnObligation {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        self.retain_unclosed(StatementBackendHealthFailure::actual_exit_unproven(
            "Activation return left supervision before actual local closure",
            Arc::new(UnclosedBackendActivationReturn),
        ));
    }
}

impl BackendActivationReturnObligation {
    pub(super) fn retain_unclosed(&mut self, failure: StatementBackendHealthFailure) {
        if self.consumed {
            return;
        }
        self.consumed = true;
        {
            let mut state = self
                .custody
                .slot
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            assert!(
                matches!(*state, ReturnState::Borrowed(original) if original == self.activation),
                "the same original backend return remains borrowed"
            );
            *state = ReturnState::Unproven {
                _activation: self.activation,
                _failure: failure.clone(),
            };
        }
        let storage = &self.custody.storage;
        let slot = &self.custody.slot;
        if let Some(source) = slot.original_exit.upgrade() {
            source.retain_original(&storage.recovery, Some(Box::new(slot.clone())));
            source.report_failure(protocol(failure.detail()));
        } else {
            // Even a lost Source cannot turn an unclosed slot into a receipt.
            storage.recovery.retain(
                crate::reclaim::DetachedQuery {
                    query_id: Arc::from(format!("{:?}", self.activation.execution().query_id())),
                    kind: crate::reclaim::QueryWorkKind::LogicalCleanup,
                    waited: std::time::Duration::ZERO,
                    effects: Default::default(),
                },
                Box::new(slot.clone()),
            );
        }
        let mut slots = storage.slots.lock().unwrap_or_else(|p| p.into_inner());
        if slots
            .get(&self.custody.key)
            .is_some_and(|original| Arc::ptr_eq(original, slot))
        {
            slots.remove(&self.custody.key);
        }
        drop(slots);
        storage.progress.notify_waiters();
        storage.progress.notify_one();
    }
}
fn protocol(detail: &'static str) -> QueryExecutionError {
    QueryExecutionError::new(QueryExecutionErrorKind::Failed, detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::{StageId, TaskId};

    fn execution(query: QueryId) -> QueryExecutionId {
        QueryExecutionId::new(query, AttemptId::new(1).unwrap()).unwrap()
    }
    fn fixture() -> (
        BackendActiveCustodyRegistry,
        Arc<super::super::original_exit::OriginalLogicalExit>,
        BackendActiveCustodyKey,
        NodeExecutionRef,
        AttemptActivationIdentity,
        TaskIdentity,
    ) {
        let initial = execution(QueryId::new(71, 72));
        let key = BackendActiveCustodyKey {
            initial,
            generation: 7,
            execution: initial,
        };
        let node_execution = NodeExecutionRef::new(
            initial,
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let activation = AttemptActivationIdentity::from_parts(19, initial, 23);
        let root = TaskIdentity::new(
            initial,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            node_execution.worker_process_id(),
        );
        let table = BackendActiveCustodyRegistry::new(Arc::default(), Arc::new(Notify::new()));
        (
            table,
            super::super::original_exit::OriginalLogicalExit::new(),
            key,
            node_execution,
            activation,
            root,
        )
    }

    #[test]
    fn received_completion_with_wrong_full_activation_never_becomes_an_unused_reservation() {
        let (table, source, key, node_execution, expected, root) = fixture();
        let reservation = table
            .reserve_with_original_exit(key, &[node_execution], Arc::downgrade(&source))
            .unwrap();
        let returned =
            AttemptActivationIdentity::from_parts(expected.actor().get(), expected.execution(), 24);
        let mut pending = None;
        reservation.receive_activated_in(&mut pending, ActivatedAttempt::completion(returned));
        assert!(
            reservation
                .stage_activated_in(expected, root, &mut pending)
                .is_err()
        );
        assert!(
            matches!(pending.as_ref().unwrap().state, PendingActivationState::Unbound { ref original, .. } if original.activation() == returned)
        );
        drop(reservation);
        assert_eq!(table.len(), 1);
        assert!(table.blocks_registration(key.initial, key.generation));
        let slots = table.slots.lock().unwrap();
        assert!(
            matches!(*slots[&key].state.lock().unwrap(), ReturnState::Received(actual) if actual == returned)
        );
        drop(slots);
        // A task-free table fixture has no installed Source to close. Only
        // explicit process-exit disposal releases this unresolved test state.
        table.abandon_for_process_exit();
        drop(pending);
    }

    #[test]
    fn staged_completion_adopts_same_slot_and_keeps_unproven_return_without_positive_exit() {
        let (table, source, key, node_execution, activation, root) = fixture();
        let reservation = table
            .reserve_with_original_exit(key, &[node_execution], Arc::downgrade(&source))
            .unwrap();
        let mut pending = None;
        reservation.receive_activated_in(&mut pending, ActivatedAttempt::completion(activation));
        reservation
            .stage_activated_in(activation, root, &mut pending)
            .unwrap();
        let address = pending.as_ref().unwrap().staged_slot_address().unwrap();
        assert_ne!(activation.generation(), key.generation);
        drop(reservation);
        assert!(matches!(
            table.take_staged_for_cleanup(
                key.initial,
                activation.generation(),
                &source,
                &mut pending
            ),
            Err(PendingBackendCleanupRefusal::ForeignSlot)
        ));
        let foreign = super::super::original_exit::OriginalLogicalExit::new();
        assert!(matches!(
            table.take_staged_for_cleanup(key.initial, key.generation, &foreign, &mut pending),
            Err(PendingBackendCleanupRefusal::ForeignSlot)
        ));
        assert_eq!(
            pending.as_ref().unwrap().staged_slot_address(),
            Some(address)
        );
        let (original, rows) = table
            .take_staged_for_cleanup(key.initial, key.generation, &source, &mut pending)
            .unwrap();
        assert!(rows.is_none());
        assert_eq!(original.activation, activation);
        assert_eq!(Arc::as_ptr(&original.custody.slot) as usize, address);
        assert!(pending.is_none());
        assert!(matches!(
            table.take_staged_for_cleanup(key.initial, key.generation, &source, &mut pending),
            Err(PendingBackendCleanupRefusal::NotStaged)
        ));
        // This fixture proves no installed Backend/AP resource exit. Dropping
        // the checked return must keep its exact slot and original failure.
        let original_slot = Arc::downgrade(&original.custody.slot);
        drop(original);
        assert_eq!(table.len(), 0);
        assert!(!table.blocks_registration(key.initial, key.generation));
        assert_eq!(table.recovery.count(), 1);
        let held = original_slot
            .upgrade()
            .expect("the receiver holds the original slot");
        assert_eq!(Arc::as_ptr(&held) as usize, address);
        let state = held.state.lock().unwrap();
        assert!(
            matches!(&*state, ReturnState::Unproven { _activation: actual, _failure: failure } if *actual == activation && failure.detail() == "Activation return left supervision before actual local closure")
        );
        drop(state);
        drop(held);
        drop(source);
        table.recovery.release_fixture();
        assert!(original_slot.upgrade().is_none());
    }

    #[test]
    fn health_search_stays_in_exact_prefix_and_keeps_first_held_source_order() {
        let (registry, _, _, original_node_execution, _, _) = fixture();
        let original_execution = |attempt| {
            QueryExecutionId::new(QueryId::new(91, 71), AttemptId::new(attempt).unwrap()).unwrap()
        };
        let initial = original_execution(3);
        let key = |generation, attempt| BackendActiveCustodyKey {
            initial,
            generation,
            execution: original_execution(attempt),
        };
        let before = key(6, 3);
        let unheld = key(7, 3);
        let first_held = key(7, 4);
        let later_held = key(7, 5);
        let after = key(8, 3);
        let cause: Arc<dyn std::error::Error + Send + Sync> =
            Arc::new(UnclosedBackendActivationReturn);
        let mut reservations = Vec::new();
        for (key, detail) in [
            (before, Some("foreign earlier prefix health")),
            (unheld, None),
            (first_held, Some("first exact prefix health")),
            (later_held, Some("later exact prefix health")),
            (after, Some("foreign later prefix health")),
        ] {
            let node_execution = NodeExecutionRef::new(
                key.execution,
                original_node_execution.coordinator_process_id(),
                original_node_execution.worker_process_id(),
            );
            reservations.push(
                registry
                    .reserve_with_original_exit(key, &[node_execution], Weak::new())
                    .unwrap(),
            );
            if let Some(detail) = detail {
                // Passive private-table input, at the original metadata tier.
                // No Backend future, physical exit or health publication is forged.
                let slots = registry.slots.lock().unwrap();
                *slots[&key].state.lock().unwrap() = ReturnState::Unproven {
                    _activation: AttemptActivationIdentity::from_parts(19, key.execution, 23),
                    _failure: StatementBackendHealthFailure::actual_exit_unproven(
                        detail,
                        Arc::clone(&cause),
                    ),
                };
            }
        }
        assert!(
            registry.registration_health(initial, 5).is_none(),
            "the next prefix cannot supply missing-prefix health"
        );
        assert!(
            registry
                .registration_health(original_execution(2), 7)
                .is_none(),
            "the same QueryId with another initial attempt is a different registration"
        );
        assert_eq!(
            registry.registration_health(initial, 7).unwrap().message(),
            "first exact prefix health"
        );
        let retained = registry
            .slots
            .lock()
            .unwrap()
            .get(&first_held)
            .cloned()
            .unwrap();
        let retained_cause = {
            let state = retained.state.lock().unwrap();
            let ReturnState::Unproven {
                _failure: original, ..
            } = &*state
            else {
                panic!("the exact passive slot keeps its original failure");
            };
            original.clone().into_parts().1
        };
        assert!(
            Arc::ptr_eq(&retained_cause, &cause),
            "read-only health lookup retains the original typed source Arc"
        );
        // Remove only this private test's passive metadata entries. This is not
        // Backend resource closure, a Source exit, or checked-return completion.
        assert!(registry.slots.lock().unwrap().remove(&first_held).is_some());
        assert_eq!(
            registry.registration_health(initial, 7).unwrap().message(),
            "later exact prefix health"
        );
        assert!(registry.slots.lock().unwrap().remove(&later_held).is_some());
        assert!(
            registry.blocks_registration(initial, 7),
            "the same unheld reservation remains"
        );
        assert!(
            registry.registration_health(initial, 7).is_none(),
            "an unheld own slot cannot leak the next prefix's health"
        );
        registry.slots.lock().unwrap().clear();
        drop(reservations);
    }

    #[test]
    fn registration_prefix_keeps_signed_extremes_and_generation_boundaries() {
        let (table, _, key, _, _, _) = fixture();
        let mut reservations = Vec::new();
        for query in [
            QueryId::new(i64::MIN, i64::MIN),
            QueryId::new(i64::MAX, i64::MAX),
        ] {
            let exact = execution(query);
            let node_execution = NodeExecutionRef::new(
                exact,
                novarocks_cluster_types::testkit::coordinator_process_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            );
            reservations.push(
                table
                    .reserve_with_original_exit(
                        BackendActiveCustodyKey {
                            execution: exact,
                            ..key
                        },
                        &[node_execution],
                        Weak::new(),
                    )
                    .unwrap(),
            );
        }
        assert!(table.blocks_registration(key.initial, key.generation));
        assert!(!table.blocks_registration(key.initial, key.generation - 1));
        assert!(!table.blocks_registration(key.initial, key.generation + 1));
        assert!(!table.blocks_registration(execution(QueryId::new(70, 72)), key.generation));
        drop(reservations.pop());
        assert!(table.blocks_registration(key.initial, key.generation));
        drop(reservations);
        assert!(!table.blocks_registration(key.initial, key.generation));
        assert_eq!(table.len(), 0);
    }
}
