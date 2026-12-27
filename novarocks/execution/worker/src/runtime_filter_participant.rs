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

//! RPC bridge for one attempt-scoped Worker runtime-filter participant.
//!
//! Fragment sessions resolve only sealed Execution contracts. Backend keeps
//! route authority, expected instances, reduction state, and subscriptions in
//! the installed channel sessions; no Core runtime-filter service is retained
//! by this participant.

#[cfg(novarocks_dev_controls)]
use crate::test_controls::RpcFaultClaim;
#[cfg(novarocks_dev_controls)]
use novarocks_dev_controls::target_binding::ReplayExit;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
#[cfg(novarocks_dev_controls)]
use std::sync::Condvar;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterContractViolation,
    RuntimeFilterContractViolationKind, RuntimeFilterSessionRef,
};
use novarocks_rpc_codec::lifecycle::{QueryExecutionId, QueryTerminationReason};

use crate::{
    runtime_filter_envelope::{
        BackendRpcDeliveryRouteIdentity, BackendRpcProducerInstanceRouteIdentity,
        WorkerRpcContributionRouteIdentity, WorkerRpcRouteIdentity, WorkerRuntimeFilterEnvelope,
        WorkerRuntimeFilterEnvelopeIngress, runtime_filter_envelope_encoded_len,
    },
    runtime_filter_install::DecodedRuntimeFilterContribution,
    runtime_filter_sender::{
        BackendRpcRuntimeFilterTransportEnvelope, RuntimeFilterSenderFactory,
        WorkerRuntimeFilterEnvelopeSink, WorkerRuntimeFilterRetryPolicy,
        WorkerRuntimeFilterSinkCompletion, WorkerRuntimeFilterSinkSubmitOutcome,
        WorkerRuntimeFilterTransportFailureReason,
    },
};
use novarocks_worker::runtime_filter::domain::{
    BackendChannelIdentity, BackendEnvelopeKind, BackendFilterDeliverySink, BackendIngressResult,
    BackendMaterializedDelivery, BackendParticipantInstall, BackendRouteDecision,
    BackendRoutingError, BackendTransportEventIdentity, BackendTransportEventKind,
    BackendTransportFailOpenReason, WorkerCoordinatorFeedbackSink, WorkerRuntimeFilterEvent,
    WorkerRuntimeFilterEventObserver,
};
use novarocks_worker::runtime_filter::execution_session::RuntimeFilterParticipantOutbound;
use novarocks_worker::runtime_filter::observation::{
    RuntimeFilterObservationEmitter, RuntimeFilterObservationSnapshot,
};
use novarocks_worker::runtime_filter::participant::{
    RuntimeFilterMemoryDelivery, WorkerRuntimeFilterParticipant,
};
use novarocks_worker::runtime_filter::participant_ingress;
use novarocks_worker::{
    RuntimeFilterContractError, RuntimeFilterContractErrorCode,
    runtime_filter::codec::producer as producer_codec,
};

const QUERY_UNAVAILABLE_REJECTION: &str = "runtime filter ingress rejected [query-unavailable]: runtime filter query is not active or in delivery grace";
const ACK_UNSUPPORTED_REJECTION: &str = "runtime filter ingress rejected [ack-unsupported]: runtime filter ack ingress is not supported";
const DELIVERY_REJECTION: &str = "runtime filter ingress rejected [artifact-delivery]: delivery violates the installed artifact contract";
/// Installs a participant and binds its injected sender for this attempt.
///
/// The node execution host owns the registry and exact participant lookup.
pub struct WorkerRuntimeFilterParticipantFactory {
    sender: Arc<dyn RuntimeFilterSenderFactory>,
}

impl WorkerRuntimeFilterParticipantFactory {
    pub fn new(sender: Arc<dyn RuntimeFilterSenderFactory>) -> Self {
        Self { sender }
    }

    // Design: ADR-0044 (docs/adr/ADR-0044-backend-runtime-filter-participant-domain.md)
    pub fn install(
        &self,
        execution_id: QueryExecutionId,
        contribution: DecodedRuntimeFilterContribution,
        launch: crate::runtime_filter_sender::RuntimeFilterLaunch,
    ) -> Result<Arc<RuntimeFilterParticipant>, RuntimeFilterContractError> {
        let query_id = UniqueId::new(
            execution_id.query_id().high(),
            execution_id.query_id().low(),
        );
        let lifecycle = contribution.lifecycle;
        let install = contribution.install;
        if install.participant().query_id() != query_id
            || install.participant().deployment_epoch() != execution_id.attempt_id().get()
        {
            return Err(RuntimeFilterContractError::invalid_contract(
                "runtime filter install does not match the query execution attempt",
            ));
        }
        let transport_policy = WorkerRuntimeFilterRetryPolicy::new(
            lifecycle.transport_retry_interval,
            lifecycle.transport_max_attempts,
            lifecycle.transport_deadline,
        )
        .map_err(|error| {
            RuntimeFilterContractError::invalid_contract(format!(
                "invalid runtime filter transport policy: {error:?}"
            ))
        })?;
        let scope = &launch.memory;
        let delivery = RuntimeFilterMemoryDelivery::for_context(scope.clone());
        let state =
            WorkerRuntimeFilterParticipant::from_install_with_memory(&install, delivery.clone())?;
        let prepare = || {
            let transport = self.sender.prepare();
            let participant = RuntimeFilterParticipant::from_installed(
                execution_id,
                install,
                Arc::new(state),
                transport_policy,
                transport.sink(),
            )?;
            let reporter = launch.delivery_failure_reporter();
            Ok::<_, RuntimeFilterContractError>((participant, transport, reporter))
        };
        let (participant, transport, reporter) = delivery
            .prepare(prepare)
            .map_err(RuntimeFilterContractError::from_memory_failure)??;
        delivery.install_failure_reporter(reporter);
        transport.start_with_memory(launch, delivery);
        Ok(participant)
    }
}

/// Index the authorized producer bindings by their original local task.
#[derive(Default)]
struct InstalledTaskBindings {
    by_task: BTreeMap<UniqueId, BTreeSet<u32>>,
    feedback: BTreeMap<UniqueId, Vec<RuntimeFilterBindingId>>,
}

impl InstalledTaskBindings {
    fn new(install: &BackendParticipantInstall) -> Self {
        let mut index = Self::default();
        for channel in install.channels().values() {
            if let Some(producer) = channel.producer() {
                let id = producer.contract().binding_id();
                if let Some(publication) = channel.coordinator_feedback_publication() {
                    index
                        .feedback
                        .entry(publication.task_key())
                        .or_default()
                        .push(id);
                }
                for &task in producer.expected_tasks() {
                    index.by_task.entry(task).or_default().insert(id.get());
                }
            }
            for (id, consumer) in channel.consumers() {
                for &task in consumer.expected_tasks() {
                    index.by_task.entry(task).or_default().insert(id.get());
                }
            }
        }
        index
    }
}

/// One sealed Backend participant for exactly one query execution attempt.
pub struct RuntimeFilterParticipant {
    execution_id: QueryExecutionId,
    state: Arc<WorkerRuntimeFilterParticipant>,
    bindings: Arc<InstalledTaskBindings>,
    outbound: Arc<BackendParticipantOutbound>,
    dispatch_closed: Arc<RwLock<bool>>,
    close_hook: RuntimeFilterParticipantCloseHook,
    #[cfg(novarocks_dev_controls)]
    retry: Arc<AcceptedMembershipRetryRendezvous>,
}

/// Runner-only synchronization for the Accepted-after-ACK-drop scenario.
///
/// The receiver must remain installed until the sender's exact retry reaches
/// its ordinary dedupe owner.  This lives on the participant rather than in a
/// registry or a transport fallback, so ordinary builds and all non-faulted
/// attempts retain their normal release/no-op behavior.
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct AcceptedMembershipRetryRendezvous {
    state: Mutex<RetryState>,
    changed: Condvar,
}

#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct RetryState {
    sealing: bool,
    armed: Option<AcceptedMembership>,
    exit: Option<ReplayExit>,
}

#[cfg(novarocks_dev_controls)]
struct AcceptedMembership {
    channel_id: RuntimeFilterChannelId,
    route: BackendRpcProducerInstanceRouteIdentity,
    claim: RpcFaultClaim,
}

#[cfg(novarocks_dev_controls)]
struct RetryReceipt {
    claim: RpcFaultClaim,
    reason: ReplayExit,
}

#[cfg(novarocks_dev_controls)]
impl RetryReceipt {
    // Only the winner owns this publication. The session retains any error
    // even when the original RPC has already returned to its caller.
    fn publish(self) {
        if let Err(error) = self.claim.record_replay_exit(self.reason) {
            tracing::warn!(%error, "failed to publish runtime filter replay exit");
        }
    }
}

#[cfg(novarocks_dev_controls)]
impl RetryState {
    fn finish(&mut self, event: Option<ReplayExit>) -> Option<RetryReceipt> {
        let claim = &self.armed.as_ref()?.claim;
        let reason = if !claim.cancellation().is_active() {
            ReplayExit::AuthorizationEnded
        } else {
            match claim.action_ended() {
                Ok(true) => ReplayExit::ActionEnded,
                Ok(false) => event?,
                Err(error) => {
                    claim.retain_failure(&error);
                    ReplayExit::RolledBack
                }
            }
        };
        self.exit = Some(reason);
        let claim = self
            .armed
            .take()
            .expect("the original contribution is armed")
            .claim;
        Some(RetryReceipt { claim, reason })
    }
}

#[cfg(novarocks_dev_controls)]
impl AcceptedMembershipRetryRendezvous {
    fn arm(&self, contribution: AcceptedMembership) -> Result<(), String> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.sealing || state.exit.is_some() || state.armed.is_some() {
            return Err("runtime filter retry rendezvous is already armed or sealed".into());
        }
        state.armed = Some(contribution);
        Ok(())
    }

    fn observe_duplicate(
        &self,
        kind: BackendEnvelopeKind,
        channel_id: RuntimeFilterChannelId,
        route: WorkerRpcRouteIdentity,
    ) -> Option<RetryReceipt> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let armed = state.armed.as_ref()?;
        let matches = kind == BackendEnvelopeKind::TaskMembership
            && channel_id == armed.channel_id
            && route == WorkerRpcRouteIdentity::ProducerInstance(armed.route);
        let receipt = state.finish(matches.then_some(ReplayExit::Matched))?;
        drop(state);
        self.changed.notify_all();
        Some(receipt)
    }

    // Seal and installation contend for this same transition. No authority
    // registry, dispatch gate or snapshot initializer is held while waiting.
    fn begin_seal(&self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.sealing = true;
        #[cfg(test)]
        self.changed.notify_all();
        while state.armed.is_some() {
            if let Some(receipt) = state.finish(None) {
                drop(state);
                self.changed.notify_all();
                receipt.publish();
                return;
            }
            // Only the original action and session determine the deadline.
            state = self
                .changed
                .wait_timeout(state, std::time::Duration::from_millis(20))
                .unwrap_or_else(|error| error.into_inner())
                .0;
        }
    }

    fn close(&self) -> Option<RetryReceipt> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.sealing = true;
        let receipt = state.finish(Some(ReplayExit::Closed))?;
        drop(state);
        self.changed.notify_all();
        Some(receipt)
    }
}

pub type RuntimeFilterParticipantCloseHook = Arc<
    dyn Fn(
            &RuntimeFilterParticipant,
            QueryTerminationReason,
        ) -> Result<(), RuntimeFilterContractError>
        + Send
        + Sync,
>;

impl RuntimeFilterParticipant {
    fn from_installed(
        execution_id: QueryExecutionId,
        install: BackendParticipantInstall,
        state: Arc<WorkerRuntimeFilterParticipant>,
        transport_policy: WorkerRuntimeFilterRetryPolicy,
        transport_sink: Arc<dyn WorkerRuntimeFilterEnvelopeSink>,
    ) -> Result<Arc<Self>, RuntimeFilterContractError> {
        let outbound = Arc::new(BackendParticipantOutbound::new(
            install,
            transport_policy,
            transport_sink,
            state.observation_emitter(),
            state.memory_delivery().cloned(),
        ));
        let sink = Arc::clone(&outbound) as Arc<dyn BackendFilterDeliverySink>;
        state.set_filter_delivery_sink(sink);
        Ok(Arc::new(Self {
            execution_id,
            state,
            bindings: Arc::new(InstalledTaskBindings::new(&outbound.install)),
            outbound,
            dispatch_closed: Arc::new(RwLock::new(false)),
            close_hook: Arc::new(|_, _| Ok(())),
            #[cfg(novarocks_dev_controls)]
            retry: Arc::default(),
        }))
    }

    pub fn session_for_task(
        &self,
        execution_id: QueryExecutionId,
        task_key: UniqueId,
        required: bool,
    ) -> Result<Option<RuntimeFilterSessionRef>, RuntimeFilterContractError> {
        if execution_id != self.execution_id {
            return Err(RuntimeFilterContractError::new(
                RuntimeFilterContractErrorCode::ParticipantClosed,
                "runtime filter participant does not belong to this execution attempt",
            ));
        }
        if !required {
            return Ok(None);
        }
        let outbound: Arc<dyn RuntimeFilterParticipantOutbound> = self.outbound.clone();
        Ok(Some(self.state.session_for_fragment(task_key, outbound)))
    }

    /// The bindings this participant installed for one fragment instance:
    /// every producer and consumer binding whose expected fragment instances
    /// name it.
    pub fn task_bindings(&self, task_key: UniqueId) -> BTreeSet<u32> {
        self.bindings
            .by_task
            .get(&task_key)
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn feedback_bindings(
        &self,
        task_key: UniqueId,
    ) -> Option<&[RuntimeFilterBindingId]> {
        self.bindings.feedback.get(&task_key).map(Vec::as_slice)
    }

    /// The session of a fragment whose program binds exactly `bindings`.
    ///
    /// The coordinator deploys every binding of a fragment to each of its
    /// instances, so the program's bindings and the ones installed here for
    /// this instance must be the same set. A program binding this participant
    /// does not host would find no channel to bind, and a hosted binding the
    /// program does not bind would leave its channel waiting for an endpoint
    /// that never opens; both are refused before anything is prepared. An
    /// empty set is answered `None`.
    pub fn session_for_task_bindings(
        &self,
        execution_id: QueryExecutionId,
        task_key: UniqueId,
        bindings: &BTreeSet<u32>,
    ) -> Result<Option<RuntimeFilterSessionRef>, RuntimeFilterContractError> {
        if execution_id != self.execution_id {
            return Err(RuntimeFilterContractError::new(
                RuntimeFilterContractErrorCode::ParticipantClosed,
                "runtime filter participant does not belong to this execution attempt",
            ));
        }
        let empty = BTreeSet::new();
        let hosted = self.bindings.by_task.get(&task_key).unwrap_or(&empty);
        if hosted != bindings {
            return Err(RuntimeFilterContractError::invalid_contract(format!(
                "fragment instance {task_key} binds runtime filters {bindings:?}, but \
                 this backend's participant installed {hosted:?} for it"
            )));
        }
        self.session_for_task(execution_id, task_key, !bindings.is_empty())
    }

    pub fn dispatch_envelope(&self, envelope: WorkerRuntimeFilterEnvelope) -> BackendIngressResult {
        let closed = self
            .dispatch_closed
            .read()
            .expect("runtime filter dispatch gate");
        if *closed {
            return rejected(QUERY_UNAVAILABLE_REJECTION);
        }
        let query_id = UniqueId::new(
            self.execution_id.query_id().high(),
            self.execution_id.query_id().low(),
        );
        if self.state.is_cancelled()
            || envelope.query_id() != query_id
            || envelope.deployment_epoch() != self.state.participant().deployment_epoch()
        {
            return rejected(QUERY_UNAVAILABLE_REJECTION);
        }
        let kind = envelope.kind();
        #[cfg(novarocks_dev_controls)]
        let (channel_id, route) = (envelope.channel_id(), *envelope.route_identity());
        let result = match kind {
            BackendEnvelopeKind::Contribution | BackendEnvelopeKind::ProducerClosed => {
                self.dispatch_producer_envelope(envelope)
            }
            BackendEnvelopeKind::ProducerUnavailable | BackendEnvelopeKind::TaskMembership => {
                self.dispatch_task_result(envelope)
            }
            BackendEnvelopeKind::Ack => rejected(ACK_UNSUPPORTED_REJECTION),
            BackendEnvelopeKind::Artifact
            | BackendEnvelopeKind::FinalArtifact
            | BackendEnvelopeKind::Unavailable
            | BackendEnvelopeKind::CompletedWithoutArtifact
            | BackendEnvelopeKind::DegradedLogical => self.dispatch_delivery_envelope(envelope),
        };
        #[cfg(novarocks_dev_controls)]
        if result.status()
            == novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Duplicate
        {
            let receipt = self.retry.observe_duplicate(kind, channel_id, route);
            drop(closed);
            if let Some(receipt) = receipt {
                receipt.publish();
            }
        }
        result
    }

    /// Arms the system-test-only receiver rendezvous after this participant
    /// has accepted the contribution whose unary response is being dropped.
    #[cfg(novarocks_dev_controls)]
    pub fn arm_accepted_membership_retry_rendezvous(
        &self,
        channel_id: RuntimeFilterChannelId,
        route: BackendRpcProducerInstanceRouteIdentity,
        claim: RpcFaultClaim,
    ) -> Result<(), String> {
        let closed = self
            .dispatch_closed
            .read()
            .expect("runtime filter dispatch gate");
        if *closed || self.state.is_cancelled() || claim.execution_id != self.execution_id {
            return Err("runtime filter retry requires the original live participant".into());
        }
        self.retry.arm(AcceptedMembership {
            channel_id,
            route,
            claim,
        })
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn begin_runtime_filter_seal(&self) {
        self.retry.begin_seal();
    }

    fn dispatch_delivery_envelope(
        &self,
        envelope: WorkerRuntimeFilterEnvelope,
    ) -> BackendIngressResult {
        let Some(identity) = envelope.route_identity().as_delivery() else {
            return rejected(DELIVERY_REJECTION);
        };
        let result = self.state.dispatch_delivery(
            participant_ingress::DeliveryIngressRoute::new(
                envelope.channel_id(),
                identity.route_edge_id(),
                identity.sequence(),
            ),
            participant_ingress::DeliveryIngressFrame::new(
                envelope.kind(),
                *envelope.schema_digest(),
                envelope.payload(),
            ),
        );
        #[cfg(novarocks_dev_controls)]
        if result.status()
            == novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Accepted
        {
            self.outbound
                .handoff
                .received(&self.outbound.install, &envelope, identity);
        }
        result
    }

    fn dispatch_producer_envelope(
        &self,
        envelope: WorkerRuntimeFilterEnvelope,
    ) -> BackendIngressResult {
        let Some(identity) = envelope.route_identity().as_contribution() else {
            return rejected(
                "runtime filter ingress rejected [route-identity]: contribution route identity is required",
            );
        };
        let Some(open) = envelope.producer_open() else {
            return rejected(
                "runtime filter ingress rejected [producer-open]: producer open metadata is required",
            );
        };
        let route = participant_ingress::ProducerIngressRoute::new(
            envelope.channel_id(),
            identity.producer_binding_id(),
            identity.task_key(),
            novarocks_execution::runtime_filter::PartitionId::new(identity.partition_id().get()),
            novarocks_execution::runtime_filter::ProducerSequence::new(identity.sequence().get()),
            open.local_partition_count().get(),
        );
        let command = match envelope.kind() {
            BackendEnvelopeKind::Contribution => {
                participant_ingress::ProducerIngressCommand::Contribution {
                    schema_digest: *envelope.schema_digest(),
                    payload: envelope.payload_carrier().clone_for_local_ingress(),
                }
            }
            BackendEnvelopeKind::ProducerClosed => {
                participant_ingress::ProducerIngressCommand::Closed
            }
            _ => unreachable!("caller selects producer envelope kinds"),
        };
        self.state.dispatch_producer(route, command)
    }

    fn dispatch_task_result(&self, envelope: WorkerRuntimeFilterEnvelope) -> BackendIngressResult {
        let Some(identity) = envelope.route_identity().as_producer_instance() else {
            return rejected(
                "runtime filter ingress rejected [route-identity]: producer-instance route identity is required",
            );
        };
        if envelope.kind() == BackendEnvelopeKind::TaskMembership {
            return self.state.dispatch_membership(
                envelope.channel_id(),
                identity.producer_binding_id(),
                identity.task_key(),
                *envelope.schema_digest(),
                envelope.payload(),
            );
        }
        self.state.dispatch_producer_failure(
            envelope.channel_id(),
            identity.producer_binding_id(),
            identity.task_key(),
            envelope.payload(),
        )
    }

    /// The terminal snapshot has been captured. Stop accepting new sends
    /// while preserving the installed participant until the sender joins.
    pub(crate) fn shutdown_sender(&self) {
        self.outbound.transport_sink.shutdown();
    }

    pub fn close(&self, reason: QueryTerminationReason) -> Result<(), RuntimeFilterContractError> {
        let mut closed = self
            .dispatch_closed
            .write()
            .expect("runtime filter dispatch gate");
        *closed = true;
        #[cfg(novarocks_dev_controls)]
        let receipt = self.retry.close();
        self.state.close();
        self.outbound.transport_sink.shutdown();
        drop(closed);
        #[cfg(novarocks_dev_controls)]
        if let Some(receipt) = receipt {
            receipt.publish();
        }
        (self.close_hook)(self, reason)
    }

    /// The attempt owner installs a weak egress only after control attachment.
    /// A participant never owns that queue, so lifecycle retirement cannot form
    /// a query-retention cycle through a background feedback publisher.
    pub(crate) fn set_coordinator_feedback_sink(
        &self,
        bindings: &[RuntimeFilterBindingId],
        sink: Weak<dyn WorkerCoordinatorFeedbackSink>,
    ) {
        self.state.set_coordinator_feedback_sink(bindings, sink);
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn capture_runtime_filter_observation(&self) -> RuntimeFilterObservationSnapshot {
        self.state.capture_observation()
    }

    /// Drains sender-side completions, records the required terminal facts, and
    /// freezes the only runtime-filter observation snapshot eligible for query
    /// terminalization. Repeated calls intentionally return that same proof.
    pub fn prepare_terminal_capture(
        &self,
        reason: QueryTerminationReason,
    ) -> RuntimeFilterObservationSnapshot {
        // Teardown can freeze the observation without a normal seal. Retire
        // any outstanding retry before that snapshot, without waiting.
        #[cfg(novarocks_dev_controls)]
        if let Some(receipt) = self.retry.close() {
            receipt.publish();
        }
        self.outbound.drain_transport_completions();
        self.state.prepare_terminal_capture(
            reason == QueryTerminationReason::QueryTerminationCoordinatorFinalize,
        )
    }

    pub fn record_row_effect(
        &self,
        task_key: UniqueId,
        effect: novarocks_execution::runtime_filter::RuntimeFilterRowEffect,
    ) {
        self.state.record_row_effect(task_key, effect);
    }

    #[cfg(any(test, novarocks_dev_controls))]
    #[doc(hidden)]
    pub fn with_close_hook_for_test(
        &self,
        close_hook: RuntimeFilterParticipantCloseHook,
    ) -> Arc<Self> {
        Arc::new(Self {
            execution_id: self.execution_id,
            state: Arc::clone(&self.state),
            bindings: Arc::clone(&self.bindings),
            outbound: Arc::clone(&self.outbound),
            dispatch_closed: Arc::clone(&self.dispatch_closed),
            close_hook,
            #[cfg(novarocks_dev_controls)]
            retry: Arc::clone(&self.retry),
        })
    }
}

impl WorkerRuntimeFilterEnvelopeIngress for RuntimeFilterParticipant {
    fn accept(&self, envelope: WorkerRuntimeFilterEnvelope) -> BackendIngressResult {
        self.dispatch_envelope(envelope)
    }
}

#[cfg(novarocks_dev_controls)]
mod handoff;

struct BackendParticipantOutbound {
    #[cfg(novarocks_dev_controls)]
    handoff: handoff::HandoffControl,
    install: BackendParticipantInstall,
    transport_policy: WorkerRuntimeFilterRetryPolicy,
    transport_sink: Arc<dyn WorkerRuntimeFilterEnvelopeSink>,
    next_delivery_sequence: AtomicU64,
    observation: Arc<RuntimeFilterObservationEmitter>,
    memory_delivery: Option<RuntimeFilterMemoryDelivery>,
    pending_transport:
        Mutex<BTreeMap<WorkerRpcRouteIdentity, VecDeque<(BackendTransportEventIdentity, usize)>>>,
}

impl BackendParticipantOutbound {
    fn new(
        install: BackendParticipantInstall,
        transport_policy: WorkerRuntimeFilterRetryPolicy,
        transport_sink: Arc<dyn WorkerRuntimeFilterEnvelopeSink>,
        observation: Arc<RuntimeFilterObservationEmitter>,
        memory_delivery: Option<RuntimeFilterMemoryDelivery>,
    ) -> Self {
        Self {
            install,
            transport_policy,
            transport_sink,
            next_delivery_sequence: AtomicU64::new(1),
            #[cfg(novarocks_dev_controls)]
            handoff: Default::default(),
            observation,
            memory_delivery,
            pending_transport: Mutex::new(BTreeMap::new()),
        }
    }

    fn forward_producer_contribution(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: novarocks_execution::runtime_filter::PartitionId,
        sequence: novarocks_execution::runtime_filter::ProducerSequence,
        local_partition_count: u32,
        contribution: novarocks_execution::runtime_filter::RuntimeFilterContribution,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let envelope = WorkerRuntimeFilterEnvelope::new(
            BackendEnvelopeKind::Contribution,
            self.install.participant(),
            channel_id,
            WorkerRpcRouteIdentity::contribution(WorkerRpcContributionRouteIdentity::new(
                binding_id,
                task_key,
                partition,
                novarocks_worker::runtime_filter::domain::BackendTransportSequence::new(
                    sequence.get(),
                ),
            )),
            Some(
                novarocks_worker::runtime_filter::domain::BackendProducerOpenMetadata::try_new(
                    local_partition_count,
                )
                .map_err(outbound_domain_violation)?,
            ),
            None,
            contribution.contract_digest(),
            contribution.canonical_bytes().clone(),
        )
        .map_err(outbound_domain_violation)?;
        self.forward_producer(
            channel_id,
            binding_id,
            BackendEnvelopeKind::Contribution,
            envelope,
        )
    }

    fn forward_producer_close(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: novarocks_execution::runtime_filter::PartitionId,
        sequence: novarocks_execution::runtime_filter::ProducerSequence,
        local_partition_count: u32,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let envelope = WorkerRuntimeFilterEnvelope::new(
            BackendEnvelopeKind::ProducerClosed,
            self.install.participant(),
            channel_id,
            WorkerRpcRouteIdentity::contribution(WorkerRpcContributionRouteIdentity::new(
                binding_id,
                task_key,
                partition,
                novarocks_worker::runtime_filter::domain::BackendTransportSequence::new(
                    sequence.get(),
                ),
            )),
            Some(
                novarocks_worker::runtime_filter::domain::BackendProducerOpenMetadata::try_new(
                    local_partition_count,
                )
                .map_err(outbound_domain_violation)?,
            ),
            None,
            [0; 32],
            Arc::<[u8]>::from([]),
        )
        .map_err(outbound_domain_violation)?;
        self.forward_producer(
            channel_id,
            binding_id,
            BackendEnvelopeKind::ProducerClosed,
            envelope,
        )
    }

    fn forward_producer_failure(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        task_key: UniqueId,
        reason: novarocks_execution::runtime_filter::RuntimeFilterProducerFailure,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let envelope = WorkerRuntimeFilterEnvelope::new(
            BackendEnvelopeKind::ProducerUnavailable,
            self.install.participant(),
            channel_id,
            WorkerRpcRouteIdentity::producer_instance(
                BackendRpcProducerInstanceRouteIdentity::new(binding_id, task_key),
            ),
            None,
            None,
            [0; 32],
            Arc::<[u8]>::from(producer_codec::encode_producer_failure(reason)),
        )
        .map_err(outbound_domain_violation)?;
        self.forward_producer(
            channel_id,
            binding_id,
            BackendEnvelopeKind::ProducerUnavailable,
            envelope,
        )
    }

    fn forward_producer(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        kind: BackendEnvelopeKind,
        envelope: WorkerRuntimeFilterEnvelope,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let decision = match self
            .install
            .routing()
            .route_producer(channel_id, binding_id, kind)
        {
            Ok(decision) => decision,
            Err(BackendRoutingError::ForbiddenOutboundKind { .. }) => return Ok(()),
            Err(error) => return Err(outbound_violation(error.to_string())),
        };
        self.send_to_remote_routes(&decision, envelope, binding_id)
    }

    fn send_materialized(
        &self,
        delivery: BackendMaterializedDelivery,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let decision = self
            .install
            .routing()
            .route_delivery(
                delivery.channel_id(),
                delivery.route_edge_ids(),
                delivery.kind(),
            )
            .map_err(|error| outbound_violation(error.to_string()))?;
        let binding_id = self
            .transport_binding_id(delivery.channel_id())
            .ok_or_else(|| {
                outbound_violation("runtime-filter transport channel has no installed binding")
            })?;
        for route in decision.remote_routes() {
            let envelope =
                self.delivery_envelope(&delivery, route.edge_id(), self.next_delivery_sequence())?;
            self.submit_remote(route.clone(), envelope, binding_id)?;
        }
        Ok(())
    }

    fn delivery_envelope(
        &self,
        delivery: &BackendMaterializedDelivery,
        route_edge_id: novarocks_worker::runtime_filter::domain::BackendRouteEdgeId,
        sequence: novarocks_worker::runtime_filter::domain::BackendTransportSequence,
    ) -> Result<WorkerRuntimeFilterEnvelope, RuntimeFilterContractViolation> {
        WorkerRuntimeFilterEnvelope::new(
            delivery.kind(),
            self.install.participant(),
            delivery.channel_id(),
            WorkerRpcRouteIdentity::delivery(BackendRpcDeliveryRouteIdentity::new(
                route_edge_id,
                sequence,
            )),
            None,
            None,
            delivery.schema_digest(),
            delivery.payload().clone(),
        )
        .map_err(outbound_domain_violation)
    }

    fn next_delivery_sequence(
        &self,
    ) -> novarocks_worker::runtime_filter::domain::BackendTransportSequence {
        novarocks_worker::runtime_filter::domain::BackendTransportSequence::new(
            self.next_delivery_sequence.fetch_add(1, Ordering::Relaxed),
        )
    }

    fn send_to_remote_routes(
        &self,
        decision: &BackendRouteDecision,
        envelope: WorkerRuntimeFilterEnvelope,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
    ) -> Result<(), RuntimeFilterContractViolation> {
        for route in decision.remote_routes() {
            self.submit_remote(route.clone(), envelope.clone(), binding_id)?;
        }
        Ok(())
    }

    fn submit_remote(
        &self,
        route: novarocks_worker::runtime_filter::domain::BackendRemoteRoute,
        envelope: WorkerRuntimeFilterEnvelope,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
    ) -> Result<(), RuntimeFilterContractViolation> {
        self.drain_transport_completions();
        let identity = BackendTransportEventIdentity::new(
            BackendChannelIdentity::new(
                self.install.participant(),
                binding_id,
                envelope.channel_id(),
            ),
            route.edge_id(),
        );
        let bytes = runtime_filter_envelope_encoded_len(&envelope)
            .map_err(|error| outbound_violation(error.to_string()))?;
        let route_identity = *envelope.route_identity();
        let prepare = || {
            BackendRpcRuntimeFilterTransportEnvelope::new(Arc::new(envelope), self.transport_policy)
        };
        let envelope = match &self.memory_delivery {
            Some(delivery) => delivery.prepare(prepare).map_err(|cause| {
                RuntimeFilterContractViolation::from_domain(
                    RuntimeFilterContractViolationKind::ResourceLimit,
                    cause,
                )
            })?,
            None => prepare(),
        };
        let Ok(envelope) = envelope else {
            self.record_transport(
                identity,
                BackendTransportEventKind::FailedOpen(
                    BackendTransportFailOpenReason::ContractRejected,
                ),
                bytes,
            );
            return Ok(());
        };
        // A peer can respond before this caller returns from try_send.
        // Serialize the nonblocking queue operations with their route
        // bookkeeping, never with result construction or the RPC itself.
        let mut pending = self
            .pending_transport
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match self.transport_sink.try_send(route, envelope) {
            WorkerRuntimeFilterSinkSubmitOutcome::Submitted => {
                pending
                    .entry(route_identity)
                    .or_default()
                    .push_back((identity, bytes));
                self.record_transport(identity, BackendTransportEventKind::Sent, bytes);
            }
            WorkerRuntimeFilterSinkSubmitOutcome::QueueFull
            | WorkerRuntimeFilterSinkSubmitOutcome::Shutdown => {
                self.record_transport(
                    identity,
                    BackendTransportEventKind::FailedOpen(BackendTransportFailOpenReason::Deadline),
                    bytes,
                );
            }
        }
        Ok(())
    }

    fn transport_binding_id(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
    ) -> Option<novarocks_execution::runtime_filter::RuntimeFilterBindingId> {
        self.install
            .channels()
            .get(&channel_id)?
            .binding_ids()
            .next()
    }

    fn record_transport(
        &self,
        identity: BackendTransportEventIdentity,
        kind: BackendTransportEventKind,
        bytes: usize,
    ) {
        self.observation
            .record(WorkerRuntimeFilterEvent::TransportEnvelope {
                identity,
                kind,
                bytes,
            });
    }

    fn drain_transport_completions(&self) {
        loop {
            let mut pending = self
                .pending_transport
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(completion) = self.transport_sink.try_recv_completion() else {
                break;
            };
            let (route_identity, kind, terminal) = match completion {
                WorkerRuntimeFilterSinkCompletion::Ack(route_identity, status) => (
                    route_identity,
                    BackendTransportEventKind::Acked(status),
                    true,
                ),
                WorkerRuntimeFilterSinkCompletion::Retried(route_identity) => {
                    (route_identity, BackendTransportEventKind::Retried, false)
                }
                WorkerRuntimeFilterSinkCompletion::TransportFailure(route_identity, _, reason) => {
                    let reason = match reason {
                        WorkerRuntimeFilterTransportFailureReason::Deadline => {
                            BackendTransportFailOpenReason::Deadline
                        }
                        WorkerRuntimeFilterTransportFailureReason::AttemptsExhausted => {
                            BackendTransportFailOpenReason::AttemptsExhausted
                        }
                        WorkerRuntimeFilterTransportFailureReason::ContractRejected => {
                            BackendTransportFailOpenReason::ContractRejected
                        }
                    };
                    (
                        route_identity,
                        BackendTransportEventKind::FailedOpen(reason),
                        true,
                    )
                }
            };
            let Some(queue) = pending.get_mut(&route_identity) else {
                continue;
            };
            if !terminal {
                let Some((identity, bytes)) = queue.front().copied() else {
                    pending.remove(&route_identity);
                    continue;
                };
                self.record_transport(identity, kind, bytes);
                continue;
            }
            let Some((identity, bytes)) = queue.pop_front() else {
                pending.remove(&route_identity);
                continue;
            };
            if queue.is_empty() {
                pending.remove(&route_identity);
            }
            self.record_transport(identity, kind, bytes);
        }
    }
}

impl RuntimeFilterParticipantOutbound for BackendParticipantOutbound {
    fn forward_producer_contribution(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: novarocks_execution::runtime_filter::PartitionId,
        sequence: novarocks_execution::runtime_filter::ProducerSequence,
        local_partition_count: u32,
        contribution: novarocks_execution::runtime_filter::RuntimeFilterContribution,
    ) -> Result<(), RuntimeFilterContractViolation> {
        BackendParticipantOutbound::forward_producer_contribution(
            self,
            channel_id,
            binding_id,
            task_key,
            partition,
            sequence,
            local_partition_count,
            contribution,
        )
    }

    fn forward_producer_close(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: novarocks_execution::runtime_filter::PartitionId,
        sequence: novarocks_execution::runtime_filter::ProducerSequence,
        local_partition_count: u32,
    ) -> Result<(), RuntimeFilterContractViolation> {
        BackendParticipantOutbound::forward_producer_close(
            self,
            channel_id,
            binding_id,
            task_key,
            partition,
            sequence,
            local_partition_count,
        )
    }

    fn forward_producer_failure(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        task_key: UniqueId,
        reason: novarocks_execution::runtime_filter::RuntimeFilterProducerFailure,
    ) -> Result<(), RuntimeFilterContractViolation> {
        BackendParticipantOutbound::forward_producer_failure(
            self, channel_id, binding_id, task_key, reason,
        )
    }
}

impl BackendFilterDeliverySink for BackendParticipantOutbound {
    #[cfg(novarocks_dev_controls)]
    fn before_handoff(
        &self,
        channel: RuntimeFilterChannelId,
        task: UniqueId,
        members: &mut novarocks_execution::runtime_filter::membership::MembershipCollector,
    ) -> Result<
        novarocks_worker::runtime_filter::domain::MembershipHandoff,
        RuntimeFilterContractViolation,
    > {
        self.handoff.before(self, channel, task, members)
    }
    fn send_membership(
        &self,
        channel: RuntimeFilterChannelId,
        binding: RuntimeFilterBindingId,
        task: UniqueId,
        digest: [u8; 32],
        payload: Arc<[u8]>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let kind = BackendEnvelopeKind::TaskMembership;
        let envelope = WorkerRuntimeFilterEnvelope::new(
            kind,
            self.install.participant(),
            channel,
            WorkerRpcRouteIdentity::producer_instance(
                BackendRpcProducerInstanceRouteIdentity::new(binding, task),
            ),
            None,
            None,
            digest,
            payload,
        )
        .map_err(outbound_domain_violation)?;
        let decision = self
            .install
            .routing()
            .route_producer(channel, binding, kind)
            .map_err(|error| outbound_violation(error.to_string()))?;
        self.send_to_remote_routes(&decision, envelope, binding)
    }

    fn send(
        &self,
        delivery: BackendMaterializedDelivery,
    ) -> Result<(), RuntimeFilterContractViolation> {
        self.send_materialized(delivery)
    }
}

fn rejected(reason: &'static str) -> BackendIngressResult {
    BackendIngressResult::rejected(reason).expect("runtime-filter rejection reason is non-empty")
}

fn violation(
    kind: RuntimeFilterContractViolationKind,
    detail: impl Into<Arc<str>>,
) -> RuntimeFilterContractViolation {
    RuntimeFilterContractViolation::new(kind, detail)
}

fn outbound_domain_violation<E>(source: E) -> RuntimeFilterContractViolation
where
    E: std::error::Error
        + novarocks_execution_types::failure::FailureProjection
        + Send
        + Sync
        + 'static,
{
    RuntimeFilterContractViolation::from_domain(
        RuntimeFilterContractViolationKind::ContractMismatch,
        source,
    )
}

fn outbound_violation(detail: impl Into<Arc<str>>) -> RuntimeFilterContractViolation {
    violation(RuntimeFilterContractViolationKind::ContractMismatch, detail)
}

#[cfg(test)]
pub(crate) mod tests;
