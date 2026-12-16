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

//! Synchronous handoff into the original role.
//! Both outcomes retain their real sender tail until the caller unlocks.

use super::*;
use std::sync::Mutex;

pub(super) struct MountedInput<I, C = ()> {
    pub(super) owner: WorkOwner,
    pub(super) input: I,
    // Actual input/owner destruction precedes context, then the same footer.
    pub(super) context: C,
    pub(super) footer: Footer,
}

pub(super) struct SharedIngress<I, C = ()> {
    pub(super) inner: Arc<Inner>,
    pub(super) role: usize,
    pub(super) stopped: AtomicBool,
    pub(super) ready: Arc<ReadyQueue>,
    pub(super) inputs: Mutex<BTreeMap<WorkId, MountedInput<I, C>>>,
    // Every accepted input and original sender exits before late registration.
    pub(super) _registration: BankRegistration,
}

pub struct RoleIngress<I, C = ()> {
    pub(super) shared: Weak<SharedIngress<I, C>>,
}
impl<I, C> Clone for RoleIngress<I, C> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
        }
    }
}

/// Contains the actual original sender on refusal too. Its destruction may
/// execute registration/input destructors: carry BOTH outcomes out of every
/// receiving/source lock before finish or Drop. Drop supplies no rollback,
/// completion or settlement; the original committed level facts remain.
#[must_use = "Finish or drop the original sender only after all caller locks exit"]
pub struct MountAttempt<I, C = ()> {
    result: Result<(), WorkError>,
    shared: Option<Arc<SharedIngress<I, C>>>,
    notification_pending: bool,
}
impl<I, C> MountAttempt<I, C> {
    pub fn result(&self) -> &Result<(), WorkError> {
        &self.result
    }

    fn notify(&mut self) {
        if self.notification_pending {
            // A callback may unwind. Do not invoke it again from Drop.
            self.notification_pending = false;
            let shared = self
                .shared
                .as_ref()
                .expect("committed mount retains its sender");
            shared.ready.notify();
            shared.inner.changed.notify_waiters();
        }
    }

    pub fn finish(mut self) -> Result<(), WorkError> {
        self.notify();
        // Refusal can be the last strong sender after bank teardown. Its
        // implicit callbacks run here, outside the caller's receiving locks.
        drop(self.shared.take());
        std::mem::replace(&mut self.result, Ok(()))
    }
}
impl<I, C> Drop for MountAttempt<I, C> {
    fn drop(&mut self) {
        // Accepted input also progresses when its publisher unwinds before
        // finish. Both paths must run after every caller lock has exited.
        self.notify();
    }
}

impl<I, C> RoleIngress<I, C> {
    /// The original caller must keep all three source fields outside destructible
    /// publication futures. Refusal preserves every source even if its sender
    /// tail panics. Success moves all three into the original shared cell before
    /// notification, including when a notification callback panics.
    pub fn try_mount_in(
        &self,
        owner: &mut Option<WorkOwner>,
        input: &mut Option<I>,
        context: &mut Option<C>,
    ) -> MountAttempt<I, C> {
        let Some(shared) = self.shared.upgrade() else {
            return MountAttempt {
                result: Err(WorkError::Closed),
                shared: None,
                notification_pending: false,
            };
        };
        let result = shared.commit(owner, input, context);
        MountAttempt {
            notification_pending: result.is_ok(),
            result,
            shared: Some(shared),
        }
    }
}

impl<I, C> SharedIngress<I, C> {
    fn commit(
        &self,
        owner: &mut Option<WorkOwner>,
        input: &mut Option<I>,
        context: &mut Option<C>,
    ) -> Result<(), WorkError> {
        let scope = owner.as_ref().ok_or(WorkError::Released)?.scope();
        if input.is_none() || context.is_none() {
            return Err(WorkError::Released);
        }
        if !Arc::ptr_eq(&scope.inner, &self.inner) {
            return Err(WorkError::Conflict);
        }
        let mut state = self.inner.state.lock().unwrap();
        if state.closed {
            return Err(WorkError::Closed);
        }
        if !state.ready {
            return Err(WorkError::NotReady);
        }
        let mut inputs = self.inputs.lock().unwrap();
        if self.stopped.load(Ordering::Acquire) {
            return Err(WorkError::Closed);
        }
        let node = state.nodes.get_mut(&scope.id).ok_or(WorkError::Released)?;
        if inputs.contains_key(&scope.id) || node.mounted {
            return Err(WorkError::Conflict);
        }
        let wake = Arc::new(PollWake {
            queued: AtomicBool::new(false),
            work: scope.id,
            changed: Arc::downgrade(&self.ready),
        });
        let footer = Footer {
            wake: wake.clone(),
            _pin: MountPin {
                inner: self.inner.clone(),
                work: scope.id,
                role: self.role,
                registration: self._registration.live.clone(),
            },
        };
        node.mounted = true;
        inputs.insert(
            scope.id,
            MountedInput {
                owner: owner.take().unwrap(),
                input: input.take().unwrap(),
                context: context.take().unwrap(),
                footer,
            },
        );
        assert!(self.ready.publish(&wake));
        state.advance_progress_revision();
        Ok(())
    }
    pub(super) fn take_input(&self, id: WorkId) -> Option<MountedInput<I, C>> {
        self.inputs.lock().unwrap().remove(&id)
    }
    pub(super) fn stop(&self) {
        let guard = self.inputs.lock().unwrap();
        let changed = !self.stopped.swap(true, Ordering::AcqRel);
        drop(guard);
        if changed {
            self.ready.notify();
        }
    }
}
