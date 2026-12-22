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

//! One process service observes the original topology port. Its original Join
//! belongs to CoordinatorControlRuntime; it is not a per-attempt query Work.
//! The delivery gate closes before attempt drain. Already-filled standing
//! inputs still require their actual retirement and close_after_exit.

use super::actor::{CoordinatorActor, CoordinatorInput};
use novarocks_attempt::input::{MembershipObservation, MembershipView};
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorTurnError},
    coalescing_input::{CoalescingInput, Merge},
};
use novarocks_control_runtime_core::identity::{InputId, ScopeId};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_execution_types::NodeExecutionRef;
#[cfg(test)]
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_query::api::{
    WorkerProcessObservation, WorkerProcessObservationPort, WorkerTopologyError,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock, Weak},
    time::Instant,
};
use tokio::sync::{Notify, oneshot};

#[derive(Clone, Debug)]
pub(crate) struct MembershipUpdate(pub(crate) MembershipView);
impl Merge for MembershipUpdate {
    fn merge(&mut self, newer: Self) {
        if newer.0.revision >= self.0.revision {
            *self = newer;
        }
    }
    fn unit() -> Self {
        Self(MembershipView {
            revision: 0,
            processes: BTreeMap::new(),
        })
    }
}
pub(crate) fn membership_input(update: &MembershipUpdate) -> CoordinatorInput {
    CoordinatorInput::Membership(update.clone())
}
pub(crate) use crate::task_execution::members::FrozenMember;

pub(crate) type ObservationErrors = Vec<(NodeExecutionRef, WorkerTopologyError)>;

/// The logical receiver retains the rich original errors. The observer
/// replaces them off the poller; the host only owns bounded membership facts.
pub(crate) struct MembershipErrors {
    _original: Arc<Mutex<ObservationErrors>>,
}

#[cfg(test)]
impl MembershipErrors {
    pub(crate) fn take(&self) -> ObservationErrors {
        std::mem::take(
            &mut *self
                ._original
                .lock()
                .expect("coordinator membership errors lock"),
        )
    }
}

pub(crate) struct MembershipTarget {
    pub(crate) registration: ActorRegistration,
    pub(crate) members: Arc<[FrozenMember]>,
    pub(crate) input: CoalescingInput<CoordinatorActor, MembershipUpdate>,
    errors: Weak<Mutex<ObservationErrors>>,
}

pub(crate) struct MembershipRegistration {
    pub(crate) target: Arc<MembershipTarget>,
    pub(crate) errors: MembershipErrors,
}

impl MembershipTarget {
    pub(crate) fn register(
        registration: ActorRegistration,
        members: Arc<[FrozenMember]>,
        input: CoalescingInput<CoordinatorActor, MembershipUpdate>,
    ) -> MembershipRegistration {
        let errors = Arc::new(Mutex::new(Vec::new()));
        MembershipRegistration {
            target: Arc::new(Self {
                registration,
                members,
                input,
                errors: Arc::downgrade(&errors),
            }),
            errors: MembershipErrors { _original: errors },
        }
    }

    #[cfg(test)]
    fn after_retire(&self) -> Result<(), ActorTurnError> {
        self.input.after_retire().map(|_| ())
    }

    pub(crate) fn close_after_exit(&self) -> Result<(), ActorTurnError> {
        self.input.close_after_exit()
    }
}

/// The installed host is the only owner that retires this standing role.
pub(crate) struct AttemptMembershipSource {
    registry: Arc<MembershipRegistry>,
    target: Arc<MembershipTarget>,
    indexed: Option<InputId>,
    startup_complete: bool,
    open: bool,
    closing: bool,
    closed: bool,
    original_errors: Option<std::mem::ManuallyDrop<MembershipErrors>>,
}

impl AttemptMembershipSource {
    pub(crate) fn new(registry: Arc<MembershipRegistry>, target: Arc<MembershipTarget>) -> Self {
        Self {
            registry,
            target,
            indexed: None,
            startup_complete: false,
            open: false,
            closing: false,
            closed: false,
            original_errors: None,
        }
    }

    /// The same observer error owner follows its installed membership Source
    /// until the real standing input closes. Drop never disposes its raw errors.
    pub(crate) fn with_original_errors(mut self, original: MembershipErrors) -> Self {
        assert!(
            self.target
                .errors
                .upgrade()
                .is_some_and(|value| Arc::ptr_eq(&value, &original._original))
        );
        self.original_errors = Some(std::mem::ManuallyDrop::new(original));
        self
    }
    pub(crate) fn has_original_errors(&self) -> bool {
        self.original_errors.is_some()
    }
    pub(crate) fn take_original_errors_after_exit(&mut self) -> Option<MembershipErrors> {
        assert!(self.closed);
        self.original_errors
            .take()
            .map(std::mem::ManuallyDrop::into_inner)
    }

    pub(crate) fn matches(&self, registration: &ActorRegistration) -> bool {
        self.target.registration.same_registration(registration)
    }

    pub(crate) fn startup_complete(&mut self) {
        self.startup_complete = true;
    }

    pub(crate) fn index_committed(&mut self, inputs: &[InputId]) -> Result<bool, ActorTurnError> {
        if self.closed || inputs.is_empty() {
            return Ok(false);
        }
        let Some(input) = self
            .target
            .input
            .in_flight()?
            .filter(|input| inputs.contains(input))
        else {
            return Ok(false);
        };
        assert!(self.indexed.replace(input).is_none());
        Ok(true)
    }

    pub(crate) fn needs_progress(&self, failed: bool, closing: bool) -> bool {
        if self.closed {
            return self.has_original_errors();
        }
        self.indexed.is_some()
            || (self.startup_complete && !self.open && !self.closing)
            || self.closing
            || closing
            || failed
    }

    pub(crate) fn visit_units(&self) -> usize {
        if self.closed {
            // No roster or Kernel access remains. The host separately charges
            // the one-unit transfer of the same retained error owner.
            return 0;
        }
        // Refilling, closing or disposing a view can visit its entire roster.
        self.target.members.len().saturating_add(1)
    }

    pub(crate) fn progress(&mut self, failed: bool, closing: bool) -> Result<bool, ActorTurnError> {
        if self.closed {
            return Ok(false);
        }
        if !failed && !closing && self.startup_complete && !self.open && !self.closing {
            match self.registry.insert(self.target.clone()) {
                Ok(()) => {
                    self.open = true;
                    return Ok(false);
                }
                Err((ActorTurnError::Closed, _)) => self.fence(),
                Err((error, _)) => return Err(error),
            }
        }
        if failed || closing {
            self.fence();
        }
        if failed {
            if let Some(original) = self.target.input.take_failed_role_payload()? {
                // This is the one bounded neutral view from the original FIFO.
                original.dispose()?;
                return Ok(true);
            }
            self.target.input.retire_failed_after_exit()?;
            self.indexed = None;
        } else if let Some(input) = self.indexed {
            match self.target.input.retire_indexed_after_exit(input) {
                Ok(false) => return Ok(false),
                Ok(true) | Err(ActorTurnError::Closed | ActorTurnError::ActorFailed) => {
                    self.indexed = None;
                    return Ok(self.closing);
                }
                Err(error) => return Err(error),
            }
        }
        if self.closing && self.target.input.in_flight()?.is_none() {
            self.target.close_after_exit()?;
            self.closed = true;
        }
        Ok(false)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    fn fence(&mut self) {
        if self.closing {
            return;
        }
        if self.open {
            let original = self
                .registry
                .remove(&self.target.registration)
                .expect("installed original membership route");
            assert!(Arc::ptr_eq(&original, &self.target));
            self.open = false;
        }
        // Removal excludes the observer's already-started fill. Closing the
        // role preserves any actual input for indexed retirement.
        self.target.input.close();
        self.closing = true;
    }
}

pub(crate) struct MembershipRegistry {
    delivery_open: RwLock<bool>,
    targets: Mutex<BTreeMap<ScopeId, Arc<MembershipTarget>>>,
    changed: Notify,
}
impl MembershipRegistry {
    pub(crate) fn new() -> Self {
        Self {
            delivery_open: RwLock::new(true),
            targets: Mutex::new(BTreeMap::new()),
            changed: Notify::new(),
        }
    }
    pub(crate) fn insert(
        &self,
        target: Arc<MembershipTarget>,
    ) -> Result<(), (ActorTurnError, Arc<MembershipTarget>)> {
        let open = self
            .delivery_open
            .read()
            .expect("coordinator membership delivery gate");
        if !*open {
            return Err((ActorTurnError::Closed, target));
        }
        let mut targets = self
            .targets
            .lock()
            .expect("coordinator membership targets lock");
        if targets.contains_key(&target.registration.scope_id()) {
            return Err((ActorTurnError::InvalidConfig, target));
        }
        targets.insert(target.registration.scope_id(), target);
        drop(targets);
        drop(open);
        self.changed.notify_one();
        Ok(())
    }
    pub(crate) fn remove(&self, registration: &ActorRegistration) -> Option<Arc<MembershipTarget>> {
        let _delivery = self
            .delivery_open
            .write()
            .expect("coordinator membership delivery gate");
        let mut targets = self
            .targets
            .lock()
            .expect("coordinator membership targets lock");
        if targets
            .get(&registration.scope_id())
            .is_some_and(|target| target.registration.same_registration(registration))
        {
            targets.remove(&registration.scope_id())
        } else {
            None
        }
    }
    pub(crate) fn close_delivery(&self) {
        let mut open = self
            .delivery_open
            .write()
            .expect("coordinator membership delivery gate");
        *open = false;
        let targets = self
            .targets
            .lock()
            .expect("coordinator membership targets lock")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        drop(open);
        for target in targets {
            target.input.close();
        }
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.targets
            .lock()
            .expect("coordinator membership targets lock")
            .is_empty()
    }
    #[cfg(test)]
    pub(crate) fn publish_for_test(&self, revision: u64, port: &dyn WorkerProcessObservationPort) {
        self.publish(revision, port);
    }

    pub(super) fn publish(&self, revision: u64, port: &dyn WorkerProcessObservationPort) {
        // Clone only frozen neutral facts and the exact registration witness,
        // never an input/Source holder across an external observer call. A slow
        // service observation may outlive query Scope drain without pinning a
        // standing input role that has already stopped accepting deliveries.
        let observations = self
            .targets
            .lock()
            .expect("coordinator membership targets lock")
            .values()
            .map(|target| (target.registration.clone(), target.members.clone()))
            .collect::<Vec<_>>();
        for (registration, members) in observations {
            let mut processes = BTreeMap::new();
            let mut errors = Vec::new();
            for frozen in members.iter() {
                let observation = match frozen.observe(port) {
                    Ok(WorkerProcessObservation::Current) => MembershipObservation::ExactOriginal,
                    Ok(WorkerProcessObservation::Replaced { current_process }) => {
                        MembershipObservation::ExactReplacement(current_process)
                    }
                    Ok(WorkerProcessObservation::Unobservable) => MembershipObservation::Unobserved,
                    Err(error) => {
                        errors.push((frozen.node_execution, error));
                        MembershipObservation::Unobserved
                    }
                };
                processes.insert(frozen.node_execution, observation);
            }
            let open = self
                .delivery_open
                .read()
                .expect("coordinator membership delivery gate");
            if !*open {
                return;
            }
            let target = self
                .targets
                .lock()
                .expect("coordinator membership targets lock")
                .get(&registration.scope_id())
                .filter(|target| target.registration.same_registration(&registration))
                .cloned();
            let Some(target) = target else {
                continue;
            };
            if let Some(original) = target.errors.upgrade() {
                *original.lock().expect("coordinator membership errors lock") = errors;
            }
            // Both this original input holder and its fill are inside the read
            // gate. The holder drops before close obtains the write barrier.
            match target.input.notify(MembershipUpdate(MembershipView {
                revision,
                processes,
            })) {
                Ok(_) | Err(ActorTurnError::Closed | ActorTurnError::ActorFailed) => {}
                Err(error) => panic!("coordinator prepaid membership input failed: {error:?}"),
            }
            drop(target);
            drop(open);
        }
    }
}
#[derive(Debug)]
pub(crate) enum MembershipShutdownError {
    Pending,
    SourceClosed,
    Join(tokio::task::JoinError),
}
impl std::fmt::Display for MembershipShutdownError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending => formatter.write_str("coordinator membership observer exit is pending"),
            Self::SourceClosed => {
                formatter.write_str("coordinator membership observation source closed")
            }
            Self::Join(error) => write!(
                formatter,
                "coordinator membership observer join failed: {error}"
            ),
        }
    }
}
impl std::error::Error for MembershipShutdownError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Join(error) => Some(error),
            _ => None,
        }
    }
}

pub(crate) struct MembershipObserver {
    stop: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), MembershipShutdownError>>>,
}
impl MembershipObserver {
    pub(crate) fn start(
        coordination: &CoordinationExecutor,
        port: Arc<dyn WorkerProcessObservationPort>,
        registry: Arc<MembershipRegistry>,
    ) -> Self {
        start_membership_service(coordination, port, registry)
    }
    pub(crate) fn has_exited(&self) -> bool {
        self.join
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
    }
    pub(crate) fn request_stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
    pub(crate) async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), MembershipShutdownError> {
        self.request_stop();
        let Some(join) = self.join.as_mut() else {
            return Ok(());
        };
        let result = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), join)
            .await
            .map_err(|_| MembershipShutdownError::Pending)?;
        self.join.take();
        result.map_err(MembershipShutdownError::Join)?
    }
}
/// The only member-observer service entry. It accepts no arbitrary query
/// future or identity. The returned original Join remains with the FE owner
/// through timeout; this service never invents a ledger Work or reports exit
/// merely because cancellation/stop was requested (ADR-0218 service boundary).
fn start_membership_service(
    coordination: &CoordinationExecutor,
    port: Arc<dyn WorkerProcessObservationPort>,
    registry: Arc<MembershipRegistry>,
) -> MembershipObserver {
    let mut changes = port.subscribe_process_changes();
    let (stop, mut stopped) = oneshot::channel();
    let join=coordination.spawn_supervisor(async move {
        let initial=*changes.borrow_and_update();registry.publish(initial,port.as_ref());
        loop {
            tokio::select! {
                _=&mut stopped=>return Ok(()),
                result=changes.changed()=>{if result.is_err(){return Err(MembershipShutdownError::SourceClosed);}let revision=*changes.borrow_and_update();registry.publish(revision,port.as_ref());},
                _=registry.changed.notified()=>{let revision=*changes.borrow_and_update();registry.publish(revision,port.as_ref());},
            }
        }
    });
    MembershipObserver {
        stop: Some(stop),
        join: Some(join),
    }
}
