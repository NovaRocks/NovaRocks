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
use novarocks_execution_types::{NodeExecutionRef, RuntimeEndpoint};
use novarocks_query::api::{
    WorkerProcessObservation, WorkerProcessObservationBinding, WorkerProcessObservationPort,
    WorkerTopologyError,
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
#[derive(Clone)]
pub(crate) struct FrozenMember {
    pub(crate) node_execution: NodeExecutionRef,
    pub(crate) endpoint: RuntimeEndpoint,
    pub(crate) observation: Option<Arc<dyn WorkerProcessObservationBinding>>,
}

impl FrozenMember {
    pub(crate) fn observe(
        &self,
        port: &dyn WorkerProcessObservationPort,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        match &self.observation {
            Some(binding) => binding.observe(),
            None => port.observe_process_at_endpoint(
                self.node_execution.worker_process_id(),
                &self.endpoint,
            ),
        }
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control_runtime::actor::TestActor;
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_control_runtime::{
        actor::{ActorConfig, ActorStep},
        actor_turn::ActorRuntime,
        transaction::RuntimeLedger,
    };
    use novarocks_control_runtime_core::{
        capacity::ResourceVector,
        identity::{ActorId, Generation, Tick},
        mailbox::{InputClass, InputEnvelope},
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    struct Recorder(Arc<Mutex<Vec<MembershipView>>>);
    impl TestActor for Recorder {
        fn handle(
            &mut self,
            _: Tick,
            _: InputEnvelope,
            value: CoordinatorInput,
            _: &mut ActorStep<'_, super::super::actor::CoordinatorEffect>,
        ) {
            if let CoordinatorInput::Membership(update) = value {
                self.0.lock().unwrap().push(update.0);
            }
        }
    }
    struct ObservationPort {
        expected: WorkerProcessId,
        endpoint: RuntimeEndpoint,
        value: Mutex<WorkerProcessObservation>,
    }
    impl WorkerProcessObservationPort for ObservationPort {
        fn observe_process_at_endpoint(
            &self,
            process: WorkerProcessId,
            endpoint: &RuntimeEndpoint,
        ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
            assert_eq!(process, self.expected);
            assert_eq!(endpoint, &self.endpoint);
            Ok(*self.value.lock().unwrap())
        }
    }
    struct Fixture {
        ledger: RuntimeLedger,
        scope: novarocks_control_runtime::transaction::ScopeHandle,
        runtime: ActorRuntime<CoordinatorActor>,
        registry: Arc<MembershipRegistry>,
        target: Arc<MembershipTarget>,
        _errors: Option<MembershipErrors>,
        seen: Arc<Mutex<Vec<MembershipView>>>,
        port: ObservationPort,
        node_execution: NodeExecutionRef,
    }
    fn fixture() -> Fixture {
        let generation = Generation::new(1).unwrap();
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let scope = ledger.open_scope_next(None, generation).unwrap();
        let runtime = ActorRuntime::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let actor = ActorId::new(1).unwrap();
        let registration = runtime
            .register_bound(
                actor,
                scope.clone(),
                CoordinatorActor::Test(Box::new(Recorder(seen.clone()))),
                ActorConfig {
                    mailbox: [8; 4],
                    max_batches: 8,
                    max_effects_per_step: 1,
                    max_dependencies_per_effect: 0,
                    turn_budget: 8,
                    max_step_work: 1,
                },
            )
            .unwrap_or_else(|_| panic!("original test actor admission"));
        let standing = runtime
            .reserve_input(actor, actor, InputClass::Ordinary)
            .unwrap()
            .into_standing_input()
            .unwrap_or_else(|_| panic!("one original ordinary standing input"));
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let endpoint = RuntimeEndpoint::new("127.0.0.1", 19091).unwrap();
        let node_execution = NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(1, 1), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        );
        let MembershipRegistration { target, errors } = MembershipTarget::register(
            registration,
            Arc::from([FrozenMember {
                node_execution,
                endpoint: endpoint.clone(),
                observation: None,
            }]),
            CoalescingInput::new(standing, membership_input),
        );
        let registry = Arc::new(MembershipRegistry::new());
        assert!(registry.insert(target.clone()).is_ok());
        Fixture {
            ledger,
            scope,
            runtime,
            registry,
            target,
            _errors: Some(errors),
            seen,
            port: ObservationPort {
                expected: backend,
                endpoint,
                value: Mutex::new(WorkerProcessObservation::Current),
            },
            node_execution,
        }
    }
    fn consume(f: &Fixture) {
        let input = f.target.input.in_flight().unwrap().unwrap();
        assert!(f.runtime.poll_one(Tick(1)).unwrap());
        f.runtime
            .retire_input(f.target.registration.actor(), input)
            .unwrap();
        f.target.after_retire().unwrap();
    }
    fn finish(f: Fixture) {
        f.registry.close_delivery();
        f.target.close_after_exit().unwrap();
        assert!(f.registry.remove(&f.target.registration).is_some());
        while let Some(turn) = f.runtime.claim_host_actor() {
            turn.release(false).unwrap();
        }
        f.scope.close_external().unwrap();
        assert!(
            f.runtime
                .remove_actor(f.target.registration.actor())
                .is_ok()
        );
        f.ledger.remove_scope(f.scope.id()).unwrap();
        assert!(f.ledger.is_empty());
    }
    #[test]
    fn membership_revisions_coalesce_to_the_latest_real_exact_process_view() {
        let f = fixture();
        f.registry.publish(1, &f.port);
        f.registry.publish(2, &f.port);
        let replacement = novarocks_cluster_types::testkit::worker_process_id();
        *f.port.value.lock().unwrap() = WorkerProcessObservation::Replaced {
            current_process: replacement,
        };
        f.registry.publish(3, &f.port);
        consume(&f);
        consume(&f);
        let seen = f.seen.lock().unwrap();
        assert_eq!(
            seen.iter().map(|view| view.revision).collect::<Vec<_>>(),
            [1, 3]
        );
        assert_eq!(
            seen[0].processes[&f.node_execution],
            MembershipObservation::ExactOriginal
        );
        assert_eq!(
            seen[1].processes[&f.node_execution],
            MembershipObservation::ExactReplacement(replacement)
        );
        drop(seen);
        finish(f);
    }
    #[test]
    fn closing_member_delivery_preserves_the_in_flight_input_until_real_retirement() {
        let f = fixture();
        f.registry.publish(1, &f.port);
        f.registry.close_delivery();
        f.registry.publish(2, &f.port);
        assert!(matches!(
            f.target.close_after_exit(),
            Err(ActorTurnError::StandingInputBusy)
        ));
        assert!(!f.registry.is_empty());
        assert!(!f.runtime.is_empty());
        consume(&f);
        assert!(f.target.input.in_flight().unwrap().is_none());
        assert_eq!(f.seen.lock().unwrap().len(), 1);
        finish(f);
    }

    mod closed {
        //! The same Source may outlive its retired role while the host owes one paid
        //! error-owner handoff. These are component proofs, not a simulated HostExit.
        use super::*;
        use crate::task_execution::host::custody::{CustodyRefusal, HostDisposal};
        use novarocks_control_runtime::{
            completion::ReportSlot, obligation::WorkRetirementObserver, reported_work::ReportedWork,
        };
        use novarocks_control_runtime_core::{
            capacity::ReservationResources,
            completion::ConsumerKind,
            identity::ConsumerId,
            owned_storage::OwnedSlotNeed,
            scope::{WorkAdmission, WorkKind},
        };
        use std::{
            ops::{Deref, DerefMut},
            sync::OnceLock,
            time::Duration,
        };

        struct OriginalCase {
            fixture: Fixture,
            source: Option<AttemptMembershipSource>,
            work: Option<ReportedWork>,
            header: Option<WorkRetirementObserver>,
            disposal: Option<HostDisposal<MembershipErrors>>,
            transferred_errors: Option<MembershipErrors>,
            refusal: Option<CustodyRefusal>,
        }
        struct RetainedCase(Option<Box<OriginalCase>>);
        impl Deref for RetainedCase {
            type Target = OriginalCase;
            fn deref(&self) -> &OriginalCase {
                self.0.as_deref().unwrap()
            }
        }
        impl DerefMut for RetainedCase {
            fn deref_mut(&mut self) -> &mut OriginalCase {
                self.0.as_deref_mut().unwrap()
            }
        }
        impl Drop for RetainedCase {
            fn drop(&mut self) {
                static ORIGINALS: OnceLock<Mutex<Vec<OriginalCase>>> = OnceLock::new();
                if let Some(original) = self.0.take() {
                    ORIGINALS
                        .get_or_init(Mutex::default)
                        .lock()
                        .unwrap()
                        .push(*original);
                }
            }
        }
        impl RetainedCase {
            fn new() -> Self {
                let mut case = Self(Some(Box::new(OriginalCase {
                    fixture: fixture(),
                    source: None,
                    work: None,
                    header: None,
                    disposal: None,
                    transferred_errors: None,
                    refusal: None,
                })));
                let f = &mut case.fixture;
                assert!(f.registry.remove(&f.target.registration).is_some());
                let mut source = AttemptMembershipSource::new(f.registry.clone(), f.target.clone())
                    .with_original_errors(f._errors.take().unwrap());
                source.startup_complete();
                assert!(!source.progress(false, false).unwrap());
                case.source = Some(source);
                let epoch = Generation::new(1).unwrap();
                let (work, mut payer) = case
                    .fixture
                    .scope
                    .reserve_next(
                        epoch,
                        ReservationResources::new(
                            ResourceVector::default(),
                            OwnedSlotNeed {
                                work_headers: 1,
                                completions: 1,
                                captures: 1,
                                ..Default::default()
                            },
                        ),
                        WorkKind::Cleanup,
                        WorkAdmission::External,
                    )
                    .unwrap()
                    .bind(WorkKind::Cleanup)
                    .unwrap();
                case.header = Some(work.retirement_observer());
                let report = ReportSlot::reserve_next(
                    &mut payer,
                    epoch,
                    1,
                    [(ConsumerId::new(1).unwrap(), ConsumerKind::Observer)],
                )
                .unwrap();
                case.work = Some(ReportedWork::try_new(work, payer, report).unwrap());
                case
            }
            async fn dispose_and_finish(mut self) {
                self.transferred_errors = self
                    .source
                    .as_mut()
                    .unwrap()
                    .take_original_errors_after_exit();
                assert!(self.transferred_errors.is_some());
                assert!(!self.source.as_ref().unwrap().needs_progress(false, true));
                assert!(!self.source.as_ref().unwrap().has_original_errors());
                let work = self.work.take().unwrap();
                let original = self.transferred_errors.take().unwrap();
                match HostDisposal::start(
                    &tokio::runtime::Handle::current(),
                    work,
                    ConsumerId::new(1).unwrap(),
                    original,
                    drop,
                ) {
                    Ok(disposal) => self.disposal = Some(disposal),
                    Err((refusal, original)) => {
                        self.transferred_errors = Some(original);
                        self.refusal = Some(refusal);
                        panic!("original membership disposal refused");
                    }
                }
                tokio::time::timeout(
                    Duration::from_secs(2),
                    std::future::poll_fn(|cx| self.disposal.as_ref().unwrap().poll_complete(cx)),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(
                    self.fixture
                        .scope
                        .reap_observed_header(self.header.as_ref().unwrap())
                        .unwrap()
                );
                drop(self.disposal.take());
                assert!(self.fixture.registry.is_empty());
                assert_eq!(
                    self.fixture
                        .runtime
                        .snapshot(self.fixture.target.registration.actor())
                        .unwrap()
                        .standing_inputs,
                    0
                );
                self.fixture.scope.close_external().unwrap();
                while let Some(turn) = self.fixture.runtime.claim_host_actor() {
                    turn.release(false).unwrap();
                }
                self.fixture
                    .runtime
                    .remove_actor(self.fixture.target.registration.actor())
                    .unwrap();
                self.fixture
                    .ledger
                    .remove_scope(self.fixture.scope.id())
                    .unwrap();
                assert!(self.fixture.runtime.is_empty() && self.fixture.ledger.is_empty());
                drop(self.0.take());
            }
        }

        struct FailingObserver;
        impl WorkerProcessObservationPort for FailingObserver {
            fn observe_process_at_endpoint(
                &self,
                _: WorkerProcessId,
                _: &RuntimeEndpoint,
            ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
                Err(WorkerTopologyError::Unavailable {
                    message: "original membership observation refusal".to_owned(),
                })
            }
        }

        #[tokio::test]
        async fn retired_membership_role_remains_closed_while_exact_turn_budget_defers_original_errors()
         {
            let mut case = RetainedCase::new();
            case.fixture.registry.publish(1, &FailingObserver);
            let input = case.fixture.target.input.in_flight().unwrap().unwrap();
            assert!(case.fixture.runtime.poll_one(Tick(1)).unwrap());
            assert!(
                case.source
                    .as_mut()
                    .unwrap()
                    .index_committed(&[input])
                    .unwrap()
            );
            assert!(
                !case
                    .source
                    .as_mut()
                    .unwrap()
                    .progress(false, false)
                    .unwrap()
            );
            let errors = case.fixture.target.errors.clone();
            let expected = WorkerTopologyError::Unavailable {
                message: "original membership observation refusal".to_owned(),
            };
            assert_eq!(
                errors.upgrade().unwrap().lock().unwrap().as_slice(),
                [(case.fixture.node_execution, expected)]
            );
            let mut budget = case.source.as_ref().unwrap().visit_units();
            assert_eq!(budget, case.fixture.target.members.len() + 1);
            budget -= case.source.as_ref().unwrap().visit_units();
            assert!(!case.source.as_mut().unwrap().progress(false, true).unwrap());
            assert_eq!(
                budget, 0,
                "this turn cannot pay the separate original-owner handoff"
            );
            assert!(case.source.as_ref().unwrap().is_closed());
            assert!(case.source.as_ref().unwrap().has_original_errors());
            assert!(case.source.as_ref().unwrap().needs_progress(false, true));
            assert!(matches!(
                case.fixture.target.input.in_flight(),
                Err(ActorTurnError::UnknownStandingInput)
            ));
            assert!(!case.fixture.scope.snapshot().unwrap().join_ready);
            for _ in 0..2 {
                assert!(
                    !case
                        .source
                        .as_mut()
                        .unwrap()
                        .index_committed(&[input])
                        .unwrap()
                );
                assert!(!case.source.as_mut().unwrap().progress(false, true).unwrap());
                assert_eq!(case.source.as_ref().unwrap().visit_units(), 0);
                assert!(
                    errors.upgrade().is_some(),
                    "deferred handoff retains the same original error owner"
                );
            }
            let source = case.source.as_ref().unwrap();
            let retained = &source.original_errors.as_ref().unwrap()._original;
            assert!(Arc::ptr_eq(retained, &errors.upgrade().unwrap()));
            assert_eq!(
                1 - source.visit_units(),
                1,
                "a one-unit next turn can pay the host's existing transfer"
            );
            case.dispose_and_finish().await;
            assert!(
                errors.upgrade().is_none(),
                "only actual controlled disposal releases the original error container"
            );
        }
    }
}
