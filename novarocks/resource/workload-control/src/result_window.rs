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

//! Live result data follows its original statement. A data reference cannot
//! grant a place in the resource group or authorize a new execution.

use crate::{
    WorkError, WorkId, WorkScope, WorkloadControl,
    scope::{Inner, State},
};

pub(crate) mod retained_bytes;
use retained_bytes::RetainedBytes;
pub use retained_bytes::{ResponseBytes, ResultPayloadBytes, ResultReplayBytes, ResultReplayUsage};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultWindowClass {
    Client,
    Local,
    Internal,
    Closing,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultClosingCut {
    AcceptedCancellation,
    OriginatingFailure,
}
impl ResultWindowClass {
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Client => 0,
            Self::Local => 1,
            Self::Internal => 2,
            Self::Closing => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ResultCapacitySnapshot {
    /// Actual live holders by class. Byte observations are shared by the
    /// original statement, including delegated work and immutable replies.
    pub held_positions: [usize; 4],
    pub retained_bytes: u64,
    pub peak_retained_bytes: u64,
    /// Buffers, system snapshots, internal data, immutable pages and socket
    /// responses. The last two measure wire references and can overlap.
    pub current_bytes: [u64; 5],
    pub peak_bytes: [u64; 5],
}

#[derive(Clone)]
pub struct ResultCapacityHandle {
    inner: Arc<Inner>,
}
impl WorkloadControl {
    pub fn result_handles(&self) -> ResultCapacityHandle {
        ResultCapacityHandle {
            inner: self.inner.clone(),
        }
    }
}
impl ResultCapacityHandle {
    pub fn snapshot(&self) -> ResultCapacitySnapshot {
        let state = self.inner.state.lock().unwrap();
        state.result_usage.snapshot(state.result_windows)
    }

    /// Bind an original data holder without changing execution admission.
    pub fn try_acquire(
        &self,
        scope: &WorkScope,
        class: ResultWindowClass,
    ) -> Result<ResultWindowGrant, WorkError> {
        if !Arc::ptr_eq(&self.inner, &scope.inner) {
            return Err(WorkError::ForeignAuthority);
        }
        if class == ResultWindowClass::Closing {
            return Err(WorkError::Conflict);
        }
        self.inner
            .update(|state| reserve_window(state, scope, class))
    }
    pub fn try_acquire_closing(
        &self,
        scope: &WorkScope,
        cut: ResultClosingCut,
    ) -> Result<ResultWindowGrant, WorkError> {
        if !Arc::ptr_eq(&self.inner, &scope.inner) {
            return Err(WorkError::ForeignAuthority);
        }
        self.inner.update(|state| {
            let node = state.nodes.get(&scope.id).ok_or(WorkError::Released)?;
            if cut == ResultClosingCut::AcceptedCancellation
                && state
                    .cancellations
                    .cell(node.cancellation)
                    .check_reason()
                    .is_none()
            {
                return Err(WorkError::Conflict);
            }
            let mut grant = reserve_window(state, scope, ResultWindowClass::Closing)?;
            grant.closing_cut = Some(cut);
            Ok(grant)
        })
    }
}

impl WorkScope {
    pub fn result_capacity(&self) -> Result<ResultCapacityHandle, WorkError> {
        if !self
            .inner
            .state
            .lock()
            .unwrap()
            .nodes
            .contains_key(&self.id)
        {
            return Err(WorkError::Released);
        }
        Ok(ResultCapacityHandle {
            inner: Arc::clone(&self.inner),
        })
    }
}

pub(crate) fn reserve_window(
    state: &mut State,
    scope: &WorkScope,
    class: ResultWindowClass,
) -> Result<ResultWindowGrant, WorkError> {
    // Admission closure rejects new computation; an existing owner's bounded
    // terminal delivery still requires its independent Closing position.
    if state.closed && class != ResultWindowClass::Closing {
        return Err(WorkError::Closed);
    }
    let node = state.nodes.get(&scope.id).ok_or(WorkError::Released)?;
    // Closing keeps the original responsibility after cancellation. It does
    // not admit new computation and must not clear its cancellation reason.
    if class != ResultWindowClass::Closing {
        node.check(&state.cancellations)?;
    }
    count_window(state, scope.id, class)?;
    Ok(adopt_window(state, scope, class))
}

pub(crate) fn count_window(
    state: &mut State,
    scope: WorkId,
    class: ResultWindowClass,
) -> Result<(), WorkError> {
    let index = class.index();
    let node = state.nodes.get_mut(&scope).ok_or(WorkError::Released)?;
    node.resource_holders = node
        .resource_holders
        .checked_add(1)
        .ok_or(WorkError::ArithmeticOverflow)?;
    node.result_windows.held_positions[index] += 1;
    state.result_windows.held_positions[index] += 1;
    Ok(())
}

/// Retire the data holder on last exit.
pub(crate) fn uncount_window(state: &mut State, scope: WorkId, class: ResultWindowClass) {
    state.result_windows.held_positions[class.index()] -= 1;
    let node = state
        .nodes
        .get_mut(&scope)
        .expect("a counted window retains its responsibility");
    node.resource_holders -= 1;
    node.result_windows.held_positions[class.index()] -= 1;
}

/// Bind data observations to the statement that owns this scope.
pub(crate) fn adopt_window(
    state: &State,
    scope: &WorkScope,
    class: ResultWindowClass,
) -> ResultWindowGrant {
    ResultWindowGrant {
        holder: Arc::new(WindowHolder {
            scope: scope.clone(),
            class,
            retained_bytes: Arc::new(RetainedBytes::new(scope.id, state)),
        }),
        closing_cut: None,
    }
}

pub(crate) struct WindowHolder {
    retained_bytes: Arc<RetainedBytes>,
    scope: WorkScope,
    class: ResultWindowClass,
}
impl Drop for WindowHolder {
    fn drop(&mut self) {
        self.scope.inner.update(|state| {
            uncount_window(state, self.scope.id, self.class);
            state.collect(self.scope.id);
        });
    }
}

/// A unique owning grant, retained through fetch/codec/transport actual exit.
/// Moving a writer into closing requires a separately acquired Closing grant.
/// Dropping a timeout or JoinHandle is not evidence that its aliases exited.
#[must_use = "every result backing and physical alias must retain its grant"]
pub struct ResultWindowGrant {
    holder: Arc<WindowHolder>,
    closing_cut: Option<ResultClosingCut>,
}
impl ResultWindowGrant {
    pub fn scope_id(&self) -> WorkId {
        self.holder.scope.id()
    }
    pub fn class(&self) -> ResultWindowClass {
        self.holder.class
    }
    pub fn closing_cut(&self) -> Option<ResultClosingCut> {
        self.closing_cut
    }
    pub fn has_retained_aliases(&self) -> bool {
        Arc::strong_count(&self.holder) != 1
    }
    pub fn is_for_scope(&self, scope: &WorkScope) -> bool {
        self.holder.scope.id == scope.id && Arc::ptr_eq(&self.holder.scope.inner, &scope.inner)
    }
    pub fn retain_alias(&self) -> ResultWindowAlias {
        ResultWindowAlias {
            backing: AliasBacking::Window {
                holder: Arc::clone(&self.holder),
                execution_scope: None,
            },
        }
    }
}
/// A view of the original result owner's data budget and retained lifetime.
/// Internal Root pins do not acquire a delegated Node/control holder for an
/// attributed execution scope, nor does retention take a computation position.
pub struct ResultWindowAlias {
    backing: AliasBacking,
}

enum AliasBacking {
    Window {
        holder: Arc<WindowHolder>,
        execution_scope: Option<Arc<WindowExecutionScope>>,
    },
    RootRetention {
        budget: Arc<RetainedBytes>,
        pin: Arc<WindowExecutionScope>,
        execution: WorkScope,
    },
}

// One existing scope resource pin. Root data and legacy window attribution
// keep this original scope live independently of any computation position.
struct WindowExecutionScope {
    scope: WorkScope,
}
impl Drop for WindowExecutionScope {
    fn drop(&mut self) {
        self.scope.inner.update(|state| {
            let node = state
                .nodes
                .get_mut(&self.scope.id)
                .expect("result retention keeps its original scope");
            node.resource_holders -= 1;
            state.collect(self.scope.id);
        });
    }
}
fn internal_root_budget(state: &mut State, root: WorkId) -> Result<Arc<RetainedBytes>, WorkError> {
    let node = state.nodes.get(&root).ok_or(WorkError::Released)?;
    Ok(match node.internal_result_bytes.upgrade() {
        Some(budget) => budget,
        None => {
            let budget = Arc::new(RetainedBytes::new(root, state));
            let node = state.nodes.get_mut(&root).expect("checked original Root");
            node.internal_result_bytes = Arc::downgrade(&budget);
            budget
        }
    })
}

impl ResultWindowAlias {
    /// Retain actual data under this unique active Root owner. This borrows
    /// the original per-Root usage counters. The alias grants no execution rights.
    pub fn from_root_owner(owner: &crate::WorkOwner) -> Result<Self, WorkError> {
        Self::from_root_scope(&owner.scope())
    }
    /// Retain data for this exact active statement without creating another permit.
    pub fn from_root_scope(root: &WorkScope) -> Result<Self, WorkError> {
        root.inner.update(|state| {
            let node = state.nodes.get(&root.id).ok_or(WorkError::Released)?;
            node.check(&state.cancellations)?;
            if node.owner != crate::OwnerState::Active
                || node.parent.is_some()
                || node.root != root.id
            {
                return Err(WorkError::Conflict);
            }
            let holders = node
                .resource_holders
                .checked_add(1)
                .ok_or(WorkError::ArithmeticOverflow)?;
            let budget = internal_root_budget(state, root.id)?;
            state.nodes.get_mut(&root.id).unwrap().resource_holders = holders;
            Ok(Self {
                backing: AliasBacking::RootRetention {
                    budget,
                    pin: Arc::new(WindowExecutionScope {
                        scope: root.clone(),
                    }),
                    execution: root.clone(),
                },
            })
        })
    }

    pub fn is_root_backed_internal(&self) -> bool {
        matches!(self.backing, AliasBacking::RootRetention { .. })
    }
    /// The physical payload owner remains the statement/job Root.
    pub fn root_scope(&self) -> &WorkScope {
        match &self.backing {
            AliasBacking::Window { holder, .. } => &holder.scope,
            AliasBacking::RootRetention { pin, .. } => &pin.scope,
        }
    }
    pub fn is_for_scope(&self, scope: &WorkScope) -> bool {
        self.execution_scope().id == scope.id
            && Arc::ptr_eq(&self.execution_scope().inner, &scope.inner)
    }
    pub fn into_root_retention(mut self) -> Result<Self, WorkError> {
        match &mut self.backing {
            AliasBacking::RootRetention { pin, execution, .. } => {
                pin.scope.check()?;
                *execution = pin.scope.clone();
            }
            AliasBacking::Window { .. } => return Err(WorkError::Conflict),
        }
        Ok(self)
    }

    /// Exact original Root identity, including its owning authority. This
    /// comparison grants no payload or computation capacity.
    pub fn is_for_root_scope(&self, root: &WorkScope) -> bool {
        let original = self.root_scope();
        original.id == root.id && Arc::ptr_eq(&original.inner, &root.inner)
    }
    pub fn shares_capacity_with(&self, other: &Self) -> bool {
        match (&self.backing, &other.backing) {
            (AliasBacking::Window { holder: a, .. }, AliasBacking::Window { holder: b, .. }) => {
                Arc::ptr_eq(a, b)
            }
            (
                AliasBacking::RootRetention { budget: a, .. },
                AliasBacking::RootRetention { budget: b, .. },
            ) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
    pub fn scope_id(&self) -> WorkId {
        self.execution_scope().id()
    }
    fn execution_scope(&self) -> &WorkScope {
        match &self.backing {
            AliasBacking::Window {
                holder,
                execution_scope,
                ..
            } => execution_scope
                .as_ref()
                .map_or(&holder.scope, |value| &value.scope),
            AliasBacking::RootRetention { execution, .. } => execution,
        }
    }
    pub fn try_clone(&self) -> Result<Self, WorkError> {
        let backing = match &self.backing {
            AliasBacking::Window {
                holder,
                execution_scope,
            } => AliasBacking::Window {
                holder: Arc::clone(holder),
                execution_scope: execution_scope.clone(),
            },
            AliasBacking::RootRetention {
                budget,
                pin,
                execution,
            } => AliasBacking::RootRetention {
                budget: Arc::clone(budget),
                pin: Arc::clone(pin),
                execution: execution.clone(),
            },
        };
        Ok(Self { backing })
    }
    pub fn for_child(&self, child: &WorkScope) -> Result<Self, WorkError> {
        let parent = self.execution_scope();
        if !Arc::ptr_eq(&parent.inner, &child.inner) {
            return Err(WorkError::ForeignAuthority);
        }
        if self.class() == ResultWindowClass::Closing {
            return Err(WorkError::Conflict);
        }
        if let AliasBacking::RootRetention { budget, pin, .. } = &self.backing {
            {
                let state = parent.inner.state.lock().unwrap();
                let original = state.nodes.get(&parent.id).ok_or(WorkError::Released)?;
                original.check(&state.cancellations)?;
                let current = state.nodes.get(&child.id).ok_or(WorkError::Released)?;
                current.check(&state.cancellations)?;
                if current.parent != Some(parent.id) || current.class != original.class {
                    return Err(WorkError::Conflict);
                }
            }
            return Ok(Self {
                backing: AliasBacking::RootRetention {
                    budget: Arc::clone(budget),
                    pin: Arc::clone(pin),
                    execution: child.clone(),
                },
            });
        }
        let AliasBacking::Window { holder, .. } = &self.backing else {
            unreachable!()
        };
        child.inner.update(|state| {
            state
                .nodes
                .get(&parent.id)
                .ok_or(WorkError::Released)?
                .check(&state.cancellations)?;
            let node = state.nodes.get_mut(&child.id).ok_or(WorkError::Released)?;
            node.check(&state.cancellations)?;
            if node.parent != Some(parent.id) {
                return Err(WorkError::Conflict);
            }
            node.resource_holders = node
                .resource_holders
                .checked_add(1)
                .ok_or(WorkError::ArithmeticOverflow)?;
            Ok(Self {
                backing: AliasBacking::Window {
                    holder: Arc::clone(holder),
                    execution_scope: Some(Arc::new(WindowExecutionScope {
                        scope: child.clone(),
                    })),
                },
            })
        })
    }
    pub fn class(&self) -> ResultWindowClass {
        match &self.backing {
            AliasBacking::Window { holder, .. } => holder.class,
            AliasBacking::RootRetention { .. } => ResultWindowClass::Internal,
        }
    }
}
// Existing callers still have an infallible Clone contract. Typed Internal
// producers use try_clone; overflow preserves the original pin then fails fast.
impl Clone for ResultWindowAlias {
    fn clone(&self) -> Self {
        self.try_clone()
            .expect("original result backing pin clone failed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WorkClass, WorkRequest, WorkloadConfig};
    fn control() -> (WorkloadControl, ResultCapacityHandle) {
        let control = WorkloadControl::try_new_counted(WorkloadConfig {
            query_concurrency_limit: 1,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let handle = control.result_handles();
        assert!(matches!(control.resources(), Err(WorkError::NotReady)));
        assert_eq!(control.snapshot().resource_limit_bytes, None);
        control.mark_ready().unwrap();
        (control, handle)
    }
    #[test]
    fn physical_window_equality_survives_child_attribution_but_refuses_other_allowances() {
        let (control, _) = control();
        let (root, window) = control
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Internal,
            )
            .unwrap();
        let alias = window.retain_alias();
        let child = root
            .owner
            .scope()
            .child(WorkRequest::new(WorkClass::Management))
            .unwrap();
        let delegated = alias.for_child(&child.scope()).unwrap();
        assert!(alias.shares_capacity_with(&delegated));
        assert!(!alias.is_for_scope(&child.scope()));
        assert!(delegated.is_for_scope(&child.scope()));
        let (foreign_control, _) = self::control();
        let (foreign, foreign_window) = foreign_control
            .root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Internal,
            )
            .unwrap();
        assert_eq!(alias.scope_id(), foreign_window.scope_id());
        assert!(!alias.shares_capacity_with(&foreign_window.retain_alias()));
        drop(delegated);
        child.complete();
        drop(alias);
        drop(window);
        root.owner.complete();
        root.business.release();
        drop(foreign_window);
        foreign.owner.complete();
        foreign.business.release();
    }

    #[test]
    fn nonqueued_aliases_keep_the_root_without_blocking_other_results() {
        let (control, capacity) = control();
        let admission = control.root_admission();
        let (root, window) = admission
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let alias = window.retain_alias();
        root.owner.complete();
        root.business.release();
        drop(window);
        assert_eq!(control.snapshot().businesses, 0);
        assert_eq!(control.snapshot().root_responsibilities, 1);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(alias);
        assert_eq!(control.snapshot().root_responsibilities, 0);
        let (next, window) = admission
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        next.owner.complete();
        next.business.release();
        drop(window);
        assert_eq!(control.snapshot().root_responsibilities, 0);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }

    #[test]
    fn nonqueued_root_rejects_closing_or_query_class_without_work() {
        let (control, capacity) = control();
        assert!(matches!(
            control.root_admission().try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Closing
            ),
            Err(WorkError::Conflict)
        ));
        assert_eq!(control.snapshot().root_responsibilities, 0);
        assert_eq!(control.snapshot().businesses, 0);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert!(matches!(
            control.root_admission().try_begin_root_with_result(
                WorkRequest::new(WorkClass::Query),
                ResultWindowClass::Client
            ),
            Err(WorkError::Conflict)
        ));
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    #[test]
    fn delegated_window_keeps_exact_child_and_one_position_until_last_alias_exit() {
        let (control, capacity) = control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let child = root
            .owner
            .scope()
            .child(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let sibling = root
            .owner
            .scope()
            .child(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let child_scope = child.scope();
        let window = capacity
            .try_acquire(&root.owner.scope(), ResultWindowClass::Internal)
            .unwrap();
        let alias = window.retain_alias().for_child(&child_scope).unwrap();
        assert!(alias.is_for_scope(&child_scope));
        assert!(!alias.is_for_scope(&root.owner.scope()));
        assert!(alias.for_child(&sibling.scope()).is_err());
        let (foreign, _) = self::control();
        let other = foreign
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        assert!(alias.for_child(&other.owner.scope()).is_err());
        assert_eq!(
            capacity.snapshot().held_positions[ResultWindowClass::Internal.index()],
            1
        );
        child.complete();
        assert!(
            child_scope
                .inner
                .state
                .lock()
                .unwrap()
                .nodes
                .contains_key(&child_scope.id)
        );
        drop(window);
        let late = alias.clone();
        drop(alias);
        assert_eq!(
            capacity.snapshot().held_positions[ResultWindowClass::Internal.index()],
            1
        );
        drop(late);
        assert!(
            !child_scope
                .inner
                .state
                .lock()
                .unwrap()
                .nodes
                .contains_key(&child_scope.id)
        );
        assert_eq!(
            capacity.snapshot().held_positions[ResultWindowClass::Internal.index()],
            0
        );
        sibling.complete();
        root.owner.complete();
        root.business.release();
        other.owner.complete();
        other.business.release();
    }

    #[test]
    fn alias_rejects_same_numeric_scope_from_a_different_host() {
        let (first, capacity) = control();
        let (second, _) = control();
        let a = first
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let b = second
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        assert_eq!(a.owner.scope().id(), b.owner.scope().id());
        let window = capacity
            .try_acquire(&a.owner.scope(), ResultWindowClass::Client)
            .unwrap();
        let alias = window.retain_alias();
        assert!(alias.is_for_scope(&a.owner.scope()));
        assert!(!alias.is_for_scope(&b.owner.scope()));
        assert!(alias.is_for_root_scope(&a.owner.scope()));
        assert!(!alias.is_for_root_scope(&b.owner.scope()));
    }

    #[test]
    fn root_drain_keeps_existing_windows_until_cancellation_or_execution_close() {
        for hard_close in [false, true] {
            let (control, capacity) = control();
            let root = control
                .try_begin_root(WorkRequest::new(WorkClass::Query))
                .unwrap();
            let scope = root.owner.scope();
            control.close_root_admission();
            control.close_root_admission();
            assert!(control.snapshot().admission_closed);
            assert_eq!(control.snapshot().serving, crate::ServingState::Closed);
            assert_eq!(control.mark_ready(), Err(WorkError::Closed));
            assert!(matches!(
                control.try_begin_root(WorkRequest::new(WorkClass::Management)),
                Err(WorkError::Closed)
            ));
            assert!(matches!(
                control.begin_warehouse_root(WorkRequest::new(WorkClass::Query)),
                Err(WorkError::Closed)
            ));
            let original = capacity
                .try_acquire(&scope, ResultWindowClass::Internal)
                .unwrap();
            let alias = original.retain_alias();
            drop(original);
            assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
            if hard_close {
                control.close_admission();
                assert!(matches!(
                    capacity.try_acquire(&scope, ResultWindowClass::Local),
                    Err(WorkError::Closed)
                ));
            } else {
                root.owner
                    .cancel(crate::CancellationReason::CoordinatorDrainDeadlineExceeded);
                assert!(matches!(
                    capacity.try_acquire(&scope, ResultWindowClass::Local),
                    Err(WorkError::Cancelled(
                        crate::CancellationReason::CoordinatorDrainDeadlineExceeded
                    ))
                ));
            }
            assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
            root.owner.complete_after_terminal_cancel_settled();
            root.business.release();
            assert_eq!(control.snapshot().root_responsibilities, 1);
            drop(alias);
            assert_eq!(capacity.snapshot().held_positions, [0; 4]);
            assert_eq!(control.snapshot().root_responsibilities, 0);
            assert_eq!(
                control
                    .snapshot()
                    .root_lifecycle
                    .completed_after_admission_closed
                    .query,
                1
            );
        }
    }

    #[test]
    fn closed_admission_preserves_only_bounded_existing_cancel_delivery() {
        let (control, capacity) = control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        control.close_admission();
        assert!(matches!(
            control.try_begin_root(WorkRequest::new(WorkClass::Management)),
            Err(WorkError::Closed)
        ));
        // Internal also covers scalar result delivery. None of the ordinary
        // classes can admit fresh backing after the root gate has closed.
        for class in [
            ResultWindowClass::Client,
            ResultWindowClass::Local,
            ResultWindowClass::Internal,
        ] {
            assert!(matches!(
                capacity.try_acquire(&scope, class),
                Err(WorkError::Closed)
            ));
        }
        assert!(matches!(
            capacity.try_acquire(&scope, ResultWindowClass::Closing),
            Err(WorkError::Conflict)
        ));
        assert!(matches!(
            capacity.try_acquire_closing(&scope, ResultClosingCut::AcceptedCancellation),
            Err(WorkError::Conflict)
        ));
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert_eq!(
            control
                .cancel_active_roots(crate::CancellationReason::CoordinatorDrainDeadlineExceeded),
            1
        );
        let closing = capacity
            .try_acquire_closing(&scope, ResultClosingCut::AcceptedCancellation)
            .unwrap();
        assert_eq!(closing.class(), ResultWindowClass::Closing);
        assert_eq!(
            closing.closing_cut(),
            Some(ResultClosingCut::AcceptedCancellation)
        );
        assert!(closing.is_for_scope(&scope));
        assert_eq!(capacity.snapshot().held_positions, [0, 0, 0, 1]);

        let alias = closing.retain_alias();
        root.owner.complete_after_terminal_cancel_settled();
        root.business.release();
        drop(closing);
        assert_eq!(control.snapshot().businesses, 0);
        assert_eq!(control.snapshot().root_responsibilities, 1);
        assert_eq!(capacity.snapshot().held_positions, [0, 0, 0, 1]);
        drop(alias);
        assert_eq!(control.snapshot().root_responsibilities, 0);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert!(matches!(
            capacity.try_acquire_closing(&scope, ResultClosingCut::AcceptedCancellation),
            Err(WorkError::Released)
        ));
    }

    #[test]
    fn closed_admission_originating_failure_delivery_preserves_no_cancel_fact() {
        let (control, capacity) = control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        control.close_admission();
        let closing = capacity
            .try_acquire_closing(&scope, ResultClosingCut::OriginatingFailure)
            .unwrap();
        assert_eq!(
            closing.closing_cut(),
            Some(ResultClosingCut::OriginatingFailure)
        );
        assert!(scope.cancellation().unwrap().reason().is_none());
        assert!(matches!(
            capacity.try_acquire_closing(&scope, ResultClosingCut::AcceptedCancellation),
            Err(WorkError::Conflict)
        ));
        root.owner.complete();
        root.business.release();
        assert_eq!(control.snapshot().root_responsibilities, 1);
        drop(closing);
        assert_eq!(control.snapshot().root_responsibilities, 0);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert!(matches!(
            capacity.try_acquire_closing(&scope, ResultClosingCut::OriginatingFailure),
            Err(WorkError::Released)
        ));
    }

    #[test]
    fn closed_admission_closing_refuses_foreign_numeric_scope_identity() {
        let (first, capacity) = control();
        let (second, _) = control();
        let own = first
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let foreign = second
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        assert_eq!(own.owner.scope().id(), foreign.owner.scope().id());
        first.close_admission();
        for cut in [
            ResultClosingCut::AcceptedCancellation,
            ResultClosingCut::OriginatingFailure,
        ] {
            assert!(matches!(
                capacity.try_acquire_closing(&foreign.owner.scope(), cut),
                Err(WorkError::ForeignAuthority)
            ));
        }
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        own.owner.complete();
        own.business.release();
        foreign.owner.complete();
        foreign.business.release();
        assert_eq!(first.snapshot().root_responsibilities, 0);
        assert_eq!(second.snapshot().root_responsibilities, 0);
    }

    #[test]
    fn position_and_scope_survive_timeout_and_late_alias_exit() {
        let (control, capacity) = control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope().clone();
        let window = capacity
            .try_acquire(&scope, ResultWindowClass::Client)
            .unwrap();
        assert!(
            window
                .retain_alias()
                .track_payload_bytes(8 * 1024 * 1024 + 1)
                .is_ok()
        );
        let alias = window.retain_alias();
        drop(window);
        let second = capacity
            .try_acquire(&scope, ResultWindowClass::Client)
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [2, 0, 0, 0]);
        drop(second);
        assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
        // A separate protocol closing position does not borrow the ordinary
        // window; its release cannot settle the fetch/transport alias.
        assert!(
            capacity
                .try_acquire(&scope, ResultWindowClass::Closing)
                .is_err()
        );
        assert!(
            capacity
                .try_acquire_closing(&scope, ResultClosingCut::AcceptedCancellation)
                .is_err()
        );
        drop(root);
        drop(
            capacity
                .try_acquire_closing(&scope, ResultClosingCut::AcceptedCancellation)
                .unwrap(),
        );
        assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
        assert!(
            scope
                .inner
                .state
                .lock()
                .unwrap()
                .nodes
                .contains_key(&scope.id)
        );
        drop(alias);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }
    fn two_permit_control() -> (WorkloadControl, ResultCapacityHandle) {
        let control = WorkloadControl::try_new_counted(WorkloadConfig {
            query_concurrency_limit: 2,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let handle = control.result_handles();
        assert!(matches!(control.resources(), Err(WorkError::NotReady)));
        assert_eq!(control.snapshot().resource_limit_bytes, None);
        control.mark_ready().unwrap();
        (control, handle)
    }
    fn admitted_queries(control: &WorkloadControl) -> usize {
        control.inner.state.lock().unwrap().admitted_queries
    }
    async fn pending<F: std::future::Future + Unpin>(future: &mut F) -> bool {
        tokio::time::timeout(std::time::Duration::from_millis(20), future)
            .await
            .is_err()
    }

    #[tokio::test]
    async fn only_the_running_group_limits_dequeue_while_old_data_is_still_live() {
        let (control, capacity) = two_permit_control();
        let first = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let second = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let other = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let held = capacity
            .try_acquire(&other.owner.scope(), ResultWindowClass::Client)
            .unwrap();
        let (permit, window) = first
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Client)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(window.class(), ResultWindowClass::Client);
        assert!(window.is_for_scope(&first.owner.scope()));
        assert_eq!(capacity.snapshot().held_positions, [2, 0, 0, 0]);
        assert_eq!(admitted_queries(&control), 1);
        let (second_permit, second_window) = second
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Client)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(admitted_queries(&control), 2);
        assert_eq!(capacity.snapshot().held_positions, [3, 0, 0, 0]);
        let mut waiting = other
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Local)
            .unwrap();
        assert!(pending(&mut waiting).await);
        drop(permit);
        let (local_permit, local) = waiting.await.unwrap();
        assert_eq!(capacity.snapshot().held_positions, [3, 1, 0, 0]);
        drop((window, local_permit, local));
        assert!(second_window.is_for_scope(&second.owner.scope()));
        assert_eq!(capacity.snapshot().held_positions, [2, 0, 0, 0]);
        drop((second_permit, second_window, held));
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert_eq!(admitted_queries(&control), 0);
    }

    #[tokio::test]
    async fn abandoned_or_cancelled_admission_returns_both_parts() {
        let (control, capacity) = two_permit_control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        // Granted by dispatch but never received: dropping returns both.
        let admission = root
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Client)
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
        assert_eq!(admitted_queries(&control), 1);
        drop(admission);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert_eq!(admitted_queries(&control), 0);
        // Cancelled while granted but unreceived.
        let admission = root
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Internal)
            .unwrap();
        assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
        root.owner.cancel(crate::CancellationReason::Requested);
        assert!(matches!(admission.await, Err(WorkError::Cancelled(_))));
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        assert_eq!(admitted_queries(&control), 0);
    }

    #[tokio::test]
    async fn query_results_bind_without_startup_profile_and_reject_closing() {
        let (control, _) = two_permit_control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        assert!(matches!(
            root.owner
                .scope()
                .admit_query_with_result(ResultWindowClass::Closing),
            Err(WorkError::Conflict)
        ));
        let pending = root
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Client)
            .unwrap();
        // One query admission per root: this one was already granted.
        assert!(matches!(
            root.owner.scope().admit_query(),
            Err(WorkError::AlreadyAdmitted)
        ));
        drop(pending);
        let unconfigured = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        unconfigured.mark_ready().unwrap();
        let root = unconfigured
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let (permit, window) = root
            .owner
            .scope()
            .admit_query_with_result(ResultWindowClass::Client)
            .unwrap()
            .await
            .unwrap();
        drop((permit, window));
        root.business.release();
        root.owner.complete();
    }

    #[test]
    fn replay_is_observed_after_holder_exit_and_root_peak_is_shared_with_nested_results() {
        let (control, usage) = control();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        let local = usage
            .try_acquire(&scope, ResultWindowClass::Local)
            .unwrap()
            .retain_alias();
        let client = usage
            .try_acquire(&scope, ResultWindowClass::Client)
            .unwrap()
            .retain_alias();
        let data = local.track_snapshot_bytes(48).unwrap();
        let page = client.replay_usage().page(32);
        let first = page.response();
        let retry = page.response();
        let replay = Arc::new(client.replay_usage().track(32).unwrap());
        let frame = replay.clone();
        let stats = client.replay_usage().track_stage_tree(16).unwrap();
        assert_eq!(usage.snapshot().retained_bytes, 96);
        assert_eq!(usage.snapshot().current_bytes, [32, 48, 0, 32, 64]);
        drop((first, page));
        drop((data, replay, local, client));
        let query = control
            .snapshot()
            .scopes
            .into_iter()
            .find(|row| row.id == scope.id())
            .unwrap();
        assert_eq!(query.result_windows.retained_bytes, 48);
        assert_eq!(query.result_windows.peak_retained_bytes, 96);
        root.owner.complete();
        root.business.release();
        assert_eq!(control.snapshot().root_responsibilities, 0);
        assert_eq!(usage.snapshot().held_positions, [0; 4]);
        assert_eq!(usage.snapshot().retained_bytes, 48);
        assert_eq!(usage.snapshot().current_bytes, [32, 0, 0, 0, 32]);
        drop((frame, retry));
        assert_eq!(usage.snapshot().retained_bytes, 16);
        assert_eq!(usage.snapshot().current_bytes, [0; 5]);
        drop(stats);
        assert_eq!(usage.snapshot().current_bytes, [0; 5]);
        assert_eq!(usage.snapshot().peak_bytes, [32, 48, 0, 32, 64]);
        assert_eq!(usage.snapshot().retained_bytes, 0);
        assert_eq!(usage.snapshot().peak_retained_bytes, 96);
    }

    #[test]
    fn original_result_handles_reject_foreign_scopes() {
        let (_owner, capacity) = control();
        let (other, other_capacity) = control();
        let root = other
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        assert!(matches!(
            capacity.try_acquire(&root.owner.scope(), ResultWindowClass::Client),
            Err(WorkError::ForeignAuthority)
        ));
        let scoped_capacity = root.owner.scope().result_capacity().unwrap();
        let window = scoped_capacity
            .try_acquire(&root.owner.scope(), ResultWindowClass::Client)
            .unwrap();
        assert_eq!(other_capacity.snapshot().held_positions, [1, 0, 0, 0]);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        drop(window);
        assert_eq!(other_capacity.snapshot().held_positions, [0; 4]);
    }
}

#[cfg(test)]
mod internal_root_tests;
