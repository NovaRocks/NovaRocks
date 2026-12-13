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

//! Process-local serialization for activity against one materialized view.
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::Notify;

pub use crate::product::MvTarget as CanonicalMvTarget;

/// Admission can no longer be granted because process shutdown has started.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvActivityGateError {
    Stopping,
}

/// Terminal result of a foreground transition's product-owned FIFO admission.
/// The caller remains responsible only for mapping its own cancellation/error
/// vocabulary and executing the provider/effect after obtaining the permit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvActivityAdmissionError {
    Stopping,
    Cancelled,
}

/// A diagnostic snapshot of one target's place in the gate. It is never an
/// admission decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MvActivityObservation {
    pub stopping: bool,
    pub active: bool,
    pub waiting: usize,
}

/// A process-local FIFO shared by DDL, refresh and repartition.
#[derive(Clone, Default)]
pub struct MvActivityGate {
    inner: Arc<GateInner>,
}

#[derive(Default)]
struct GateInner {
    state: Mutex<GateState>,
    changed: Notify,
}

impl MvActivityGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers one attempt without taking an execution permit.
    pub fn request(
        &self,
        target: CanonicalMvTarget,
    ) -> Result<MvActivityTicket, MvActivityGateError> {
        let mut state = lock(&self.inner.state);
        if state.stopping {
            return Err(MvActivityGateError::Stopping);
        }
        let ticket_id = state.next_ticket_id;
        state.next_ticket_id = state
            .next_ticket_id
            .checked_add(1)
            .unwrap_or_else(|| panic!("MV activity ticket ID overflow"));
        state
            .entries
            .entry(target.clone())
            .or_default()
            .waiters
            .push_back(ticket_id);

        Ok(MvActivityTicket {
            inner: Arc::downgrade(&self.inner),
            target,
            ticket_id,
            claimed: false,
        })
    }

    /// What this gate can currently say about one target, for diagnosis only.
    ///
    /// It is a snapshot of a concurrent structure, so it may be stale the
    /// moment it returns. Nothing may admit, refuse, or settle work from it;
    /// `request` and the lease transitions remain the only decisions.
    pub fn observe(&self, target: &CanonicalMvTarget) -> MvActivityObservation {
        let state = lock(&self.inner.state);
        let entry = state.entries.get(target);
        MvActivityObservation {
            stopping: state.stopping,
            active: entry.is_some_and(|entry| entry.active.is_some()),
            waiting: entry.map_or(0, |entry| entry.waiters.len()),
        }
    }

    pub(crate) fn has_active_activity(&self) -> bool {
        lock(&self.inner.state)
            .entries
            .values()
            .any(|entry| entry.active.is_some())
    }

    /// Wake queued statements outside the lock. Active statements retain their permits.
    pub fn begin_stopping(&self) {
        lock(&self.inner.state).stopping = true;
        self.inner.changed.notify_waiters();
    }

    pub async fn acquire_foreground_async(
        &self,
        target: CanonicalMvTarget,
        cancelled: impl Future<Output = ()>,
    ) -> Result<MvActivityPermit, MvActivityAdmissionError> {
        let mut ticket = self
            .request(target)
            .map_err(|_| MvActivityAdmissionError::Stopping)?;
        match ticket.acquire_waiting_async(cancelled).await {
            Ok(Some(permit)) => Ok(permit),
            Ok(None) => Err(MvActivityAdmissionError::Cancelled),
            Err(_) => Err(MvActivityAdmissionError::Stopping),
        }
    }

    #[cfg(test)]
    fn tracked_target_count(&self) -> usize {
        lock(&self.inner.state).entries.len()
    }
}

/// A queued request. Dropping an unclaimed ticket removes it from the FIFO
/// queue, preventing cancelled pre-dispatch work from stranding later work.
pub struct MvActivityTicket {
    inner: Weak<GateInner>,
    target: CanonicalMvTarget,
    ticket_id: u64,
    claimed: bool,
}

impl MvActivityTicket {
    /// Acquires only when this ticket is the head of its target's FIFO queue.
    pub fn try_acquire(&mut self) -> Result<Option<MvActivityPermit>, MvActivityGateError> {
        if self.claimed {
            return Ok(None);
        }
        let Some(inner) = self.inner.upgrade() else {
            return Err(MvActivityGateError::Stopping);
        };
        let mut state = lock(&inner.state);
        if state.stopping {
            remove_waiter(&mut state, &self.target, self.ticket_id);
            drop(state);
            inner.changed.notify_waiters();
            return Err(MvActivityGateError::Stopping);
        }
        let Some(entry) = state.entries.get_mut(&self.target) else {
            return Ok(None);
        };
        if entry.active.is_some() || entry.waiters.front() != Some(&self.ticket_id) {
            return Ok(None);
        }
        entry.waiters.pop_front();
        entry.active = Some(self.ticket_id);
        self.claimed = true;
        Ok(Some(MvActivityPermit {
            inner: Arc::downgrade(&inner),
            target: self.target.clone(),
            ticket_id: self.ticket_id,
        }))
    }

    /// Await the FIFO head and the original caller's cancellation/deadline.
    /// Cancellation is a wakeable future, not a probe requiring a poll timer.
    /// Dropping this borrow leaves the same ticket queued until its owner
    /// retries or drops it; it never creates another waiter or grants a permit.
    pub async fn acquire_waiting_async(
        &mut self,
        cancelled: impl Future<Output = ()>,
    ) -> Result<Option<MvActivityPermit>, MvActivityGateError> {
        if self.claimed {
            return Ok(None);
        }
        let Some(inner) = self.inner.upgrade() else {
            return Err(MvActivityGateError::Stopping);
        };
        tokio::pin!(cancelled);
        tokio::select! {
            biased;
            () = &mut cancelled => {
                {
                    let mut state = lock(&inner.state);
                    remove_waiter(&mut state, &self.target, self.ticket_id);
                }
                inner.changed.notify_waiters();
                Ok(None)
            }
            result = async {
                loop {
                    let changed = inner.changed.notified();
                    tokio::pin!(changed);
                    // Register before checking the FIFO level. A release
                    // between the check and await cannot strand this ticket.
                    changed.as_mut().enable();
                    if let Some(permit) = self.try_acquire()? {
                        return Ok(Some(permit));
                    }
                    changed.await;
                }
            } => result,
        }
    }
}

impl Drop for MvActivityTicket {
    fn drop(&mut self) {
        if self.claimed {
            return;
        }
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        remove_waiter(&mut lock(&inner.state), &self.target, self.ticket_id);
        inner.changed.notify_waiters();
    }
}

/// Exclusive ownership of one MV activity slot. Dropping it releases the slot.
pub struct MvActivityPermit {
    inner: Weak<GateInner>,
    target: CanonicalMvTarget,
    ticket_id: u64,
}

impl Drop for MvActivityPermit {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut state = lock(&inner.state);
        let mut remove_entry = false;
        if let Some(entry) = state.entries.get_mut(&self.target) {
            if entry.active == Some(self.ticket_id) {
                entry.active = None;
            }
            remove_entry = entry.active.is_none() && entry.waiters.is_empty();
        }
        if remove_entry {
            state.entries.remove(&self.target);
        }
        drop(state);
        inner.changed.notify_waiters();
    }
}

#[derive(Default)]
struct GateState {
    stopping: bool,
    next_ticket_id: u64,
    entries: BTreeMap<CanonicalMvTarget, TargetEntry>,
}

#[derive(Default)]
struct TargetEntry {
    waiters: VecDeque<u64>,
    active: Option<u64>,
}

fn remove_waiter(state: &mut GateState, target: &CanonicalMvTarget, ticket_id: u64) {
    let mut remove_entry = false;
    if let Some(entry) = state.entries.get_mut(target) {
        if let Some(position) = entry.waiters.iter().position(|waiter| *waiter == ticket_id) {
            entry.waiters.remove(position);
        }
        remove_entry = entry.active.is_none() && entry.waiters.is_empty();
    }
    if remove_entry {
        state.entries.remove(target);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests;
