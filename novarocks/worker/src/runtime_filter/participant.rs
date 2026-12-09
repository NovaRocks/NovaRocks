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

//! Worker-owned process-local runtime-filter participant state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use novarocks_execution::runtime::mem_tracker::{MemTracker, process_mem_tracker};
use novarocks_execution::runtime::task::ExecutionFailure;
use novarocks_execution::runtime_filter::{
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterContractViolation,
    RuntimeFilterContractViolationKind, RuntimeFilterRowEffect, RuntimeFilterSessionRef,
};
use novarocks_execution_contract::failure::{BoundedDetail, SharedFailureCause};
use novarocks_memory::{Account, MemoryScope, WorkPublicationError};
use novarocks_memory_failure::WorkPublicationFailure;
use novarocks_types::UniqueId;

use crate::RuntimeFilterContractError;

use super::domain::{
    BackendChannelIdentity, BackendConsumerSubscriptionIdentity, BackendIngressDedupe,
    BackendIngressResult, BackendMaterializedDeliverySink, BackendParticipantInstall,
    WorkerCoordinatorFeedbackSink, WorkerRuntimeFilterEvent, WorkerRuntimeFilterEventObserver,
    WorkerRuntimeFilterSession,
};
use super::execution_session::{
    RuntimeFilterParticipantOutbound, WorkerRuntimeFilterExecutionSession,
};
use super::observation::{RuntimeFilterObservationEmitter, RuntimeFilterObservationSnapshot};
use super::participant_ingress::{
    DeliveryIngressFrame, DeliveryIngressRoute, ProducerIngressCommand, ProducerIngressRoute,
    dispatch_delivery_frame, dispatch_producer_failure, dispatch_producer_frame,
};

const MAX_DELIVERY_IDENTITIES_PER_CHANNEL: usize = 16_384;
type ReportDeliveryFailure = Arc<dyn Fn(SharedFailureCause) + Send + Sync>;

#[derive(Default)]
struct RuntimeFilterDeliveryFailure {
    first: Mutex<Option<SharedFailureCause>>,
    report: OnceLock<ReportDeliveryFailure>,
}

/// Retained runtime-filter results use the exact installed sender Work.
#[derive(Clone)]
pub struct RuntimeFilterWorkDelivery {
    source: RuntimeFilterMemorySource,
    failure: Arc<RuntimeFilterDeliveryFailure>,
}

#[derive(Clone)]
enum RuntimeFilterMemorySource {
    Work(Account),
    Scope(MemoryScope),
}

impl RuntimeFilterWorkDelivery {
    pub fn new(account: Account) -> Self {
        Self {
            source: RuntimeFilterMemorySource::Work(account),
            failure: Arc::new(RuntimeFilterDeliveryFailure::default()),
        }
    }

    pub fn for_scope(scope: MemoryScope) -> Self {
        Self {
            source: RuntimeFilterMemorySource::Scope(scope),
            failure: Arc::new(RuntimeFilterDeliveryFailure::default()),
        }
    }

    pub fn install_failure_reporter(&self, report: ReportDeliveryFailure) {
        assert!(
            self.failure.report.set(report).is_ok(),
            "one original RF sender failure outlet"
        );
    }

    pub fn failure(&self) -> Option<SharedFailureCause> {
        self.failure
            .first
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn prepare<T, E>(
        &self,
        produce: impl FnOnce() -> Result<T, E>,
    ) -> Result<Result<T, E>, SharedFailureCause> {
        if let Some(cause) = self.failure() {
            return Err(cause);
        }
        let candidate = match &self.source {
            RuntimeFilterMemorySource::Work(account) => account.run_work_scope(produce),
            RuntimeFilterMemorySource::Scope(scope) => scope
                .run(produce)
                .map_err(|_| WorkPublicationError::BindingUnavailable),
        }
        .map_err(|error| self.record_work_failure(error))?;
        if candidate.is_ok() {
            self.check_publication()?;
        }
        Ok(candidate)
    }

    pub fn check_publication(&self) -> Result<(), SharedFailureCause> {
        match &self.source {
            RuntimeFilterMemorySource::Work(account) => account
                .check_work_publication()
                .map_err(|error| self.record_work_failure(error.into())),
            RuntimeFilterMemorySource::Scope(scope) => scope.check_limit().map_err(|exceeded| {
                let error = ExecutionFailure::task_memory_limit(scope, exceeded);
                let detail = BoundedDetail::truncating(error.safe_detail().as_str());
                self.record_failure(SharedFailureCause::from_bounded_detail(error, detail))
            }),
        }
    }

    pub fn run<T>(
        &self,
        produce: impl FnOnce() -> Result<T, RuntimeFilterContractViolation>,
    ) -> Result<T, RuntimeFilterContractViolation> {
        self.prepare(produce).map_err(|cause| {
            RuntimeFilterContractViolation::from_domain(
                RuntimeFilterContractViolationKind::ResourceLimit,
                cause,
            )
        })?
    }

    fn record_work_failure(&self, error: WorkPublicationError) -> SharedFailureCause {
        self.record_failure(SharedFailureCause::new(WorkPublicationFailure(error)))
    }

    pub fn report_unavailable_scope(&self) {
        self.record_work_failure(WorkPublicationError::BindingUnavailable);
    }

    fn record_failure(&self, cause: SharedFailureCause) -> SharedFailureCause {
        let mut first = self
            .failure
            .first
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(cause) = &*first {
            return cause.clone();
        }
        *first = Some(cause.clone());
        drop(first);
        if let Some(report) = self.failure.report.get() {
            report(cause.clone());
        }
        cause
    }
}

/// One sealed runtime-filter participant's local domain state.
///
/// RPC adapters retain wire decoding and their transport egress, but cannot
/// own or recreate installed routing, session, observation, dedupe, or
/// cancellation state.
pub struct WorkerRuntimeFilterParticipant {
    install: BackendParticipantInstall,
    observation: Arc<RuntimeFilterObservationEmitter>,
    producer_sessions: BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
    consumer_sessions: BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
    delivery_dedupe: Arc<BackendIngressDedupe>,
    cancelled: Arc<AtomicBool>,
    _memory: Option<Arc<MemTracker>>,
    memory_delivery: Option<RuntimeFilterWorkDelivery>,
}

impl WorkerRuntimeFilterParticipant {
    /// Builds the complete local state for one already-decoded sealed install.
    ///
    /// The RPC adapter supplies neither session maps nor lifecycle state:
    /// those are derived once from the Worker-owned installation authority.
    ///
    /// The participant's memory tracker attaches to the process root, because
    /// this seam holds no query tracker. It is never a root of its own: a
    /// disconnected root hides every runtime-filter byte from the process
    /// memory boundary. Use `from_install_under` when the query tracker is
    /// available.
    pub fn from_install(
        install: BackendParticipantInstall,
    ) -> Result<Self, RuntimeFilterContractError> {
        // Fallback parent, deliberately the process root and never a new root.
        //
        // The observation-only sender still uses the original process
        // hierarchy. The governed sender uses `from_install_for_work`.
        Self::from_install_under(install, &process_mem_tracker())
    }

    /// Builds the local state and attributes its memory to `memory_parent`.
    ///
    /// `memory_parent` is the caller's query tracker wherever one is held, so
    /// runtime-filter memory counts against that query's limit instead of only
    /// against the process total.
    pub fn from_install_under(
        install: BackendParticipantInstall,
        memory_parent: &Arc<MemTracker>,
    ) -> Result<Self, RuntimeFilterContractError> {
        Self::build_install(install, Some(memory_parent), None)
    }

    pub fn from_install_for_work(
        install: &BackendParticipantInstall,
        delivery: RuntimeFilterWorkDelivery,
    ) -> Result<Self, RuntimeFilterContractError> {
        delivery
            .prepare(|| Self::build_install(install.clone(), None, Some(delivery.clone())))
            .map_err(RuntimeFilterContractError::from_work_publication)?
    }

    fn build_install(
        install: BackendParticipantInstall,
        memory_parent: Option<&Arc<MemTracker>>,
        memory_delivery: Option<RuntimeFilterWorkDelivery>,
    ) -> Result<Self, RuntimeFilterContractError> {
        let participant = install.participant();
        let observation = RuntimeFilterObservationEmitter::from_install(&install, None);
        observation.record(WorkerRuntimeFilterEvent::DeploymentInstalled { participant });
        let events: Arc<dyn WorkerRuntimeFilterEventObserver> = observation.clone();
        let mut producer_sessions = BTreeMap::new();
        let mut consumer_sessions = BTreeMap::new();
        for channel in install.channels().values() {
            let session = Arc::new(
                WorkerRuntimeFilterSession::from_channel_install(
                    participant,
                    channel.clone(),
                    Arc::clone(&events),
                )
                .map_err(|error| RuntimeFilterContractError::invalid_contract(error.to_string()))?
                .with_memory_delivery(memory_delivery.clone()),
            );
            for binding_id in channel.producers().keys() {
                if producer_sessions
                    .insert(*binding_id, Arc::clone(&session))
                    .is_some()
                {
                    return Err(RuntimeFilterContractError::invalid_contract(
                        "runtime filter producer binding is installed by multiple channels",
                    ));
                }
            }
            for binding_id in channel.consumers().keys() {
                if consumer_sessions
                    .insert(*binding_id, Arc::clone(&session))
                    .is_some()
                {
                    return Err(RuntimeFilterContractError::invalid_contract(
                        "runtime filter consumer binding is installed by multiple channels",
                    ));
                }
            }
        }
        let query_id = participant.query_id();
        let memory = memory_parent.map(|parent| {
            MemTracker::new_child(
                format!(
                    "runtime_filter_participant_{:x}_{:x}_{}",
                    query_id.high(),
                    query_id.low(),
                    participant.deployment_epoch()
                ),
                parent,
            )
        });
        let mut state = Self::new(
            install,
            observation,
            producer_sessions,
            consumer_sessions,
            Arc::new(BackendIngressDedupe::new(
                MAX_DELIVERY_IDENTITIES_PER_CHANNEL,
            )),
            Arc::new(AtomicBool::new(false)),
            memory,
        );
        state.memory_delivery = memory_delivery;
        Ok(state)
    }

    pub fn new(
        install: BackendParticipantInstall,
        observation: Arc<RuntimeFilterObservationEmitter>,
        producer_sessions: BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
        consumer_sessions: BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
        delivery_dedupe: Arc<BackendIngressDedupe>,
        cancelled: Arc<AtomicBool>,
        memory: impl Into<Option<Arc<MemTracker>>>,
    ) -> Self {
        Self {
            install,
            observation,
            producer_sessions,
            consumer_sessions,
            delivery_dedupe,
            cancelled,
            _memory: memory.into(),
            memory_delivery: None,
        }
    }

    pub const fn participant(&self) -> super::domain::BackendParticipantIdentity {
        self.install.participant()
    }

    pub fn memory_delivery(&self) -> Option<&RuntimeFilterWorkDelivery> {
        self.memory_delivery.as_ref()
    }

    pub fn observation_emitter(&self) -> Arc<RuntimeFilterObservationEmitter> {
        Arc::clone(&self.observation)
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn session_for_fragment(
        &self,
        task_key: UniqueId,
        outbound: Arc<dyn RuntimeFilterParticipantOutbound>,
    ) -> RuntimeFilterSessionRef {
        Arc::new(WorkerRuntimeFilterExecutionSession::new(
            task_key,
            self.install.participant(),
            self.producer_sessions.clone(),
            self.consumer_sessions.clone(),
            outbound,
            Arc::clone(&self.observation),
            Arc::clone(&self.cancelled),
        )) as RuntimeFilterSessionRef
    }

    pub fn dispatch_delivery(
        &self,
        route: DeliveryIngressRoute,
        frame: DeliveryIngressFrame<'_>,
    ) -> BackendIngressResult {
        dispatch_delivery_frame(
            &self.install,
            &self.consumer_sessions,
            &self.delivery_dedupe,
            self.memory_delivery.as_ref(),
            route,
            frame,
        )
    }

    pub fn dispatch_producer(
        &self,
        route: ProducerIngressRoute,
        command: ProducerIngressCommand,
    ) -> BackendIngressResult {
        dispatch_producer_frame(
            &self.install,
            &self.producer_sessions,
            &self.observation,
            route,
            command,
        )
    }

    pub fn dispatch_producer_failure(
        &self,
        channel_id: RuntimeFilterChannelId,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
    ) -> BackendIngressResult {
        dispatch_producer_failure(
            &self.install,
            &self.producer_sessions,
            channel_id,
            binding_id,
            task_key,
        )
    }

    pub fn set_materialized_delivery_sink(&self, sink: Arc<dyn BackendMaterializedDeliverySink>) {
        for session in self.producer_sessions.values() {
            session.set_materialized_delivery_sink(Arc::clone(&sink));
        }
    }

    pub fn close(&self) {
        self.cancelled.store(true, Ordering::Release);
        for session in self.producer_sessions.values() {
            session.clear_coordinator_feedback_sink();
        }
    }

    pub fn set_coordinator_feedback_sink(&self, sink: Weak<dyn WorkerCoordinatorFeedbackSink>) {
        for session in self.producer_sessions.values() {
            session.set_coordinator_feedback_sink(sink.clone());
        }
    }

    pub fn capture_observation(&self) -> RuntimeFilterObservationSnapshot {
        self.observation.capture()
    }

    pub fn prepare_terminal_capture(
        &self,
        coordinator_finalize: bool,
    ) -> RuntimeFilterObservationSnapshot {
        if coordinator_finalize {
            self.observation.seal()
        } else {
            self.observation.cancel_open_channels_and_seal()
        }
    }

    pub fn record_row_effect(&self, task_key: UniqueId, effect: RuntimeFilterRowEffect) {
        let Some(identity) = self.consumer_identity(effect.binding_id(), task_key) else {
            return;
        };
        self.observation
            .record(WorkerRuntimeFilterEvent::ConsumerRowsEvaluated {
                identity,
                logical_version: effect.logical_version(),
                input_rows: effect.input_rows(),
                output_rows: effect.output_rows(),
            });
    }

    fn consumer_identity(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
    ) -> Option<BackendConsumerSubscriptionIdentity> {
        let session = self.consumer_sessions.get(&binding_id)?;
        Some(BackendConsumerSubscriptionIdentity::new(
            BackendChannelIdentity::new(
                self.install.participant(),
                binding_id,
                session.channel().channel_id(),
            ),
            binding_id,
            task_key,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_filter::domain::{BackendParticipantIdentity, BackendRoutingShard};

    fn install_for(query_id: UniqueId, deployment_epoch: u64) -> BackendParticipantInstall {
        let participant = BackendParticipantIdentity::new(query_id, deployment_epoch);
        let routing = BackendRoutingShard::new(participant, 1, [])
            .expect("empty routing is sufficient for memory-hierarchy tests");
        BackendParticipantInstall::new(participant, 1, [], routing)
            .expect("channel-less install is a valid sealed install")
    }

    fn expected_label(query_id: UniqueId, deployment_epoch: u64) -> String {
        format!(
            "runtime_filter_participant_{:x}_{:x}_{deployment_epoch}",
            query_id.high(),
            query_id.low()
        )
    }

    #[test]
    fn m03b_rf_work_rejection_keeps_the_original_capacity_error() {
        use novarocks_execution_contract::failure::{FailureClass, FailureProjection};
        use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, AttributingAllocator};
        use novarocks_memory::{AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority};
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::error::Error;
        use std::num::NonZeroU64;
        use std::sync::atomic::AtomicPtr;

        let mut config = AuthorityConfig::new(128 * 1024, 64 * 1024, 64 * 1024);
        config.max_accounts = 32;
        config.metadata_budget_bytes = 16 * 1024;
        config.max_active_owners = 4;
        let authority = MemoryAuthority::new(config).unwrap();
        let allocation_bytes = ATTRIBUTION_THRESHOLD_BYTES * 2;
        let limit = (allocation_bytes + allocation_bytes / 2) as u64;
        let account = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
            .unwrap();
        let delivery = RuntimeFilterWorkDelivery::new(account.clone());
        let allocator = AttributingAllocator::new(System);
        struct Backing<'a>(&'a AttributingAllocator<System>, AtomicPtr<u8>, Layout);
        impl Drop for Backing<'_> {
            fn drop(&mut self) {
                // SAFETY: this unique guard owns the original allocation.
                unsafe { self.0.dealloc(*self.1.get_mut(), self.2) };
            }
        }
        let allocate = |bytes| {
            let layout = Layout::from_size_align(bytes, 8).unwrap();
            // SAFETY: the layout is valid and the guard owns the result.
            let ptr = unsafe { allocator.alloc(layout) };
            assert!(!ptr.is_null());
            Ok::<_, ()>(Arc::new(Backing(&allocator, AtomicPtr::new(ptr), layout)))
        };
        let accepted = delivery
            .prepare(|| allocate(allocation_bytes))
            .unwrap()
            .unwrap();
        let retained = account.work_committed_bytes().unwrap();
        assert!(retained >= allocation_bytes as u64);
        let alias = accepted.clone();
        drop(accepted);
        assert_eq!(account.work_committed_bytes(), Some(retained));

        let failure = delivery
            .prepare(|| allocate(allocation_bytes))
            .err()
            .expect("the retained output exceeds the original Work limit");
        assert_eq!(account.work_committed_bytes(), Some(retained));
        drop(alias);
        assert_eq!(account.work_committed_bytes(), Some(0));
        assert_eq!(allocator.snapshot().live_bytes, 0);
        assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
        let original = failure
            .source()
            .unwrap()
            .downcast_ref::<WorkPublicationFailure>()
            .unwrap();
        assert!(
            matches!(&original.0, WorkPublicationError::Capacity(CapacityError::QueryLimit(cause))
            if cause.limit == limit && cause.committed > cause.limit)
        );
        assert_eq!(delivery.failure(), Some(failure.clone()));
        let rejected = delivery
            .run(|| -> Result<(), RuntimeFilterContractViolation> {
                panic!("stopped Work must refuse before invoking another publisher")
            })
            .unwrap_err();
        assert_eq!(rejected.failure_fact(), failure.failure_fact());
        assert_eq!(delivery.failure(), Some(failure));
    }

    #[test]
    fn participant_memory_is_a_child_of_the_supplied_query_tracker() {
        let query_id = UniqueId::new(0x7e57_0001, 0x7e57_0002);
        let query = MemTracker::new_child(
            novarocks_execution::runtime::mem_tracker::query_tracker_label(
                query_id.high(),
                query_id.low(),
            ),
            &process_mem_tracker(),
        );

        let participant =
            WorkerRuntimeFilterParticipant::from_install_under(install_for(query_id, 23), &query)
                .expect("install builds participant state");

        let children = query.children();
        assert_eq!(
            children.len(),
            1,
            "the participant must own exactly one tracker under its query"
        );
        assert_eq!(children[0].label(), expected_label(query_id, 23));

        // A root would keep this charge out of the query subtree entirely.
        children[0].consume(64);
        assert_eq!(query.current(), 64);
        children[0].release(64);
        assert_eq!(query.current(), 0);
        drop(participant);
    }

    #[test]
    fn participant_memory_falls_back_to_the_process_root_never_to_a_new_root() {
        let query_id = UniqueId::new(0x7e57_0003, 0x7e57_0004);
        let label = expected_label(query_id, 29);

        let participant = WorkerRuntimeFilterParticipant::from_install(install_for(query_id, 29))
            .expect("install builds participant state");

        let matches: Vec<_> = process_mem_tracker()
            .children()
            .into_iter()
            .filter(|child| child.label() == label)
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "the fallback must attach to the process root, not mint a second root"
        );
        drop(participant);
    }
}
