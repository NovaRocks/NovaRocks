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
    RuntimeFilterChannelId, RuntimeFilterContractViolation, RuntimeFilterContractViolationKind,
    RuntimeFilterSessionRef,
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
    BackendChannelIdentity, BackendEnvelopeKind, BackendIngressResult, BackendMaterializedDelivery,
    BackendMaterializedDeliverySink, BackendParticipantInstall, BackendRouteDecision,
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
            lifecycle.transport_max_pending_entries,
            lifecycle.transport_max_pending_bytes,
        )
        .map_err(|error| {
            RuntimeFilterContractError::invalid_contract(format!(
                "invalid runtime filter transport policy: {error:?}"
            ))
        })?;
        let scope = launch.memory_context().ok_or_else(|| {
            RuntimeFilterContractError::invalid_contract(
                "runtime filter installation requires the NodeExecution memory scope",
            )
        })?;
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

/// Indexed once per install. A missing publication permits any carrier.
#[derive(Default)]
struct InstalledTaskBindings {
    by_task: BTreeMap<UniqueId, BTreeSet<u32>>,
    feedback_carriers: Option<BTreeSet<UniqueId>>,
}

impl InstalledTaskBindings {
    fn new(install: &BackendParticipantInstall) -> Self {
        let mut index = Self::default();
        for channel in install.channels().values() {
            let mut carriers = channel
                .coordinator_feedback_publication()
                .map(|_| index.feedback_carriers.get_or_insert_default());
            for (id, producer) in channel.producers() {
                for &task in producer.expected_tasks() {
                    index.by_task.entry(task).or_default().insert(id.get());
                    // A scan may terminate before the producer can publish its domain.
                    if let Some(tasks) = carriers.as_mut() {
                        tasks.insert(task);
                    }
                }
            }
            for (id, consumer) in channel.consumers() {
                for &task in consumer.expected_tasks() {
                    index.by_task.entry(task).or_default().insert(id.get());
                }
            }
        }
        if let Some(required) = install.required_scope_feedback_task() {
            index.feedback_carriers = Some(BTreeSet::from([required]));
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
    retry: Arc<AcceptedContributionRetryRendezvous>,
}

/// Runner-only synchronization for the Accepted-after-ACK-drop scenario.
///
/// The receiver must remain installed until the sender's exact retry reaches
/// its ordinary dedupe owner.  This lives on the participant rather than in a
/// registry or a transport fallback, so ordinary builds and all non-faulted
/// attempts retain their normal release/no-op behavior.
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct AcceptedContributionRetryRendezvous {
    state: Mutex<RetryState>,
    changed: Condvar,
}

#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct RetryState {
    sealing: bool,
    armed: Option<AcceptedContribution>,
    exit: Option<ReplayExit>,
}

#[cfg(novarocks_dev_controls)]
struct AcceptedContribution {
    channel_id: RuntimeFilterChannelId,
    route: WorkerRpcContributionRouteIdentity,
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
impl AcceptedContributionRetryRendezvous {
    fn arm(&self, contribution: AcceptedContribution) -> Result<(), String> {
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
        let matches = kind == BackendEnvelopeKind::Contribution
            && channel_id == armed.channel_id
            && route == WorkerRpcRouteIdentity::Contribution(armed.route);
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
        let sink = Arc::clone(&outbound) as Arc<dyn BackendMaterializedDeliverySink>;
        state.set_materialized_delivery_sink(sink);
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

    pub(crate) fn admits_coordinator_feedback_carrier(&self, task_key: UniqueId) -> bool {
        self.bindings
            .feedback_carriers
            .as_ref()
            .is_none_or(|tasks| tasks.contains(&task_key))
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
            BackendEnvelopeKind::ProducerUnavailable => self.dispatch_producer_failure(envelope),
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
    pub fn arm_accepted_contribution_retry_rendezvous(
        &self,
        channel_id: RuntimeFilterChannelId,
        route: WorkerRpcContributionRouteIdentity,
        claim: RpcFaultClaim,
    ) -> Result<(), String> {
        let closed = self
            .dispatch_closed
            .read()
            .expect("runtime filter dispatch gate");
        if *closed || self.state.is_cancelled() || claim.execution_id != self.execution_id {
            return Err("runtime filter retry requires the original live participant".into());
        }
        self.retry.arm(AcceptedContribution {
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
        self.state.dispatch_delivery(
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
        )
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

    fn dispatch_producer_failure(
        &self,
        envelope: WorkerRuntimeFilterEnvelope,
    ) -> BackendIngressResult {
        let Some(identity) = envelope.route_identity().as_producer_instance() else {
            return rejected(
                "runtime filter ingress rejected [route-identity]: producer-instance route identity is required",
            );
        };
        self.state.dispatch_producer_failure(
            envelope.channel_id(),
            identity.producer_binding_id(),
            identity.task_key(),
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
    pub fn set_coordinator_feedback_sink(&self, sink: Weak<dyn WorkerCoordinatorFeedbackSink>) {
        self.state.set_coordinator_feedback_sink(sink);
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

struct BackendParticipantOutbound {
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
        match self.transport_sink.try_send(route, envelope) {
            WorkerRuntimeFilterSinkSubmitOutcome::Submitted => {
                self.pending_transport
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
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
        let channel = self.install.channels().get(&channel_id)?;
        channel
            .producers()
            .keys()
            .next()
            .copied()
            .or_else(|| channel.consumers().keys().next().copied())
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
        while let Some(completion) = self.transport_sink.try_recv_completion() {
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
            let pending = &mut *self
                .pending_transport
                .lock()
                .unwrap_or_else(|error| error.into_inner());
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

impl BackendMaterializedDeliverySink for BackendParticipantOutbound {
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
pub(crate) mod tests {
    #[cfg(novarocks_dev_controls)]
    pub(crate) mod retry;

    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use arrow::datatypes::DataType;
    use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
    use novarocks_execution::runtime_filter::{
        LogicalVersion, RuntimeFilterBindOutcome, RuntimeFilterChannelId,
        RuntimeFilterConsumerContract, RuntimeFilterExecutionContract, RuntimeFilterFinalDomain,
        RuntimeFilterFinalDomainOpenRequest, RuntimeFilterMembershipSchema,
        RuntimeFilterNullSemantics, RuntimeFilterProducerContract, RuntimeFilterProducerFailure,
        RuntimeFilterProducerOpenRequest, RuntimeFilterSubscriptionPin,
        RuntimeFilterSubscriptionRequest, SharedRuntimeFilterFinalDomainCompletion,
        SnapshotAcquireOutcome, UnavailableReason, contribution,
    };
    use novarocks_execution_types::QueryId;
    use novarocks_rpc_codec::lifecycle::AttemptId;

    use super::*;
    use crate::runtime_filter_sender::{
        WorkerRuntimeFilterSinkCompletion, WorkerRuntimeFilterSinkSubmitOutcome,
    };
    use novarocks_worker::runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile};
    use novarocks_worker::runtime_filter::codec::artifact as artifact_codec;
    use novarocks_worker::runtime_filter::domain::{
        BackendChannelInstall, BackendChannelLifecycle, BackendConsumerInstall, BackendCoverage,
        BackendIngressDedupe, BackendMaterializationOwner, BackendMaterializationPolicy,
        BackendOutboundMaterializationGroup, BackendParticipantIdentity,
        BackendProducerOpenMetadata, BackendRemoteRoute, BackendRouteEdgeId, BackendRouteEndpoint,
        BackendRoutePeer, BackendRouteRole, BackendRoutingChannel, BackendRoutingEdge,
        BackendRoutingShard, WorkerRuntimeFilterSession,
    };
    use novarocks_worker::runtime_filter::fixture::WorkerRuntimeFilterFixture;

    impl RuntimeFilterParticipant {
        fn from_test_parts(
            execution_id: QueryExecutionId,
            install: BackendParticipantInstall,
            observation: Arc<RuntimeFilterObservationEmitter>,
            transport_policy: WorkerRuntimeFilterRetryPolicy,
            producer_sessions: BTreeMap<
                novarocks_execution::runtime_filter::RuntimeFilterBindingId,
                Arc<WorkerRuntimeFilterSession>,
            >,
            consumer_sessions: BTreeMap<
                novarocks_execution::runtime_filter::RuntimeFilterBindingId,
                Arc<WorkerRuntimeFilterSession>,
            >,
            transport_sink: Arc<dyn WorkerRuntimeFilterEnvelopeSink>,
        ) -> Result<Arc<Self>, RuntimeFilterContractError> {
            let state = Arc::new(WorkerRuntimeFilterParticipant::new(
                install.clone(),
                observation,
                producer_sessions,
                consumer_sessions,
                Arc::new(BackendIngressDedupe::new(16_384)),
                Arc::new(AtomicBool::new(false)),
            ));
            Self::from_installed(
                execution_id,
                install,
                state,
                transport_policy,
                transport_sink,
            )
        }
    }

    struct ForwardingSink {
        target: Arc<RuntimeFilterParticipant>,
    }

    impl WorkerRuntimeFilterEnvelopeSink for ForwardingSink {
        fn try_send(
            &self,
            _route: BackendRemoteRoute,
            envelope: BackendRpcRuntimeFilterTransportEnvelope,
        ) -> WorkerRuntimeFilterSinkSubmitOutcome {
            let (envelope, _) = envelope.into_parts();
            let result = self.target.dispatch_envelope((*envelope).clone());
            assert!(
                matches!(
                    result.status(),
                    novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Accepted
                        | novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Duplicate
                ),
                "remote envelope rejected: {:?}",
                result.rejection_reason()
            );
            let replay = self.target.dispatch_envelope((*envelope).clone());
            assert!(
                matches!(
                    replay.status(),
                    novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Accepted
                        | novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Duplicate
                ),
                "replayed remote envelope rejected: {:?}",
                replay.rejection_reason()
            );
            WorkerRuntimeFilterSinkSubmitOutcome::Submitted
        }

        fn try_recv_completion(&self) -> Option<WorkerRuntimeFilterSinkCompletion> {
            None
        }

        fn shutdown(&self) {}
    }

    struct DiscardSink;

    impl WorkerRuntimeFilterEnvelopeSink for DiscardSink {
        fn try_send(
            &self,
            _route: BackendRemoteRoute,
            _envelope: BackendRpcRuntimeFilterTransportEnvelope,
        ) -> WorkerRuntimeFilterSinkSubmitOutcome {
            WorkerRuntimeFilterSinkSubmitOutcome::Submitted
        }

        fn try_recv_completion(&self) -> Option<WorkerRuntimeFilterSinkCompletion> {
            None
        }

        fn shutdown(&self) {}
    }

    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(17, 19),
            AttemptId::new(23).expect("nonzero attempt"),
        )
        .expect("valid execution id")
    }

    fn transport_policy() -> WorkerRuntimeFilterRetryPolicy {
        WorkerRuntimeFilterRetryPolicy::new(
            Duration::from_millis(1),
            3,
            Duration::from_secs(1),
            64,
            64 * 1024,
        )
        .expect("test transport policy")
    }

    fn endpoint(port: i32) -> RuntimeEndpoint {
        RuntimeEndpoint::new("127.0.0.1", port).expect("valid endpoint")
    }

    fn final_domain_channel(
        binding_id: u32,
        channel_id: u32,
        tasks: impl IntoIterator<Item = UniqueId>,
        max_contribution_bytes: usize,
    ) -> (RuntimeFilterProducerContract, BackendChannelInstall) {
        let schema = RuntimeFilterMembershipSchema::new(
            &DataType::Int64,
            RuntimeFilterNullSemantics::NeverMatches,
        )
        .expect("Int64 membership schema is supported");
        let contract = RuntimeFilterExecutionContract::Membership(schema);
        let producer = RuntimeFilterProducerContract::final_domain(
            novarocks_execution::runtime_filter::RuntimeFilterBindingId::new(binding_id),
            RuntimeFilterChannelId::new(channel_id),
            contract.clone(),
        )
        .expect("FinalDomain producer contract is valid");
        let coverage_witness =
            novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(79);
        let coverage = BackendCoverage::witness(coverage_witness);
        let channel = BackendChannelInstall::new(
            producer.channel_id(),
            contract,
            BackendChannelLifecycle::CompleteOnce,
            coverage.clone(),
            coverage,
            BackendMaterializationPolicy::new(8, 3, 5, 1, 4096, 4096, 1)
                .expect("materialization policy"),
            max_contribution_bytes,
            4096,
            [
                novarocks_worker::runtime_filter::domain::BackendProducerInstall::new(
                    producer.clone(),
                    coverage_witness,
                    tasks,
                    max_contribution_bytes,
                )
                .expect("FinalDomain producer install"),
            ],
            [],
            [],
        )
        .expect("FinalDomain channel install");
        (producer, channel)
    }

    fn final_domain_participant(
        max_contribution_bytes: usize,
    ) -> (
        Arc<RuntimeFilterParticipant>,
        RuntimeFilterProducerContract,
        UniqueId,
    ) {
        let participant_identity = BackendParticipantIdentity::new(UniqueId::new(701, 703), 23);
        let task_key = UniqueId::new(709, 711);
        let (producer, channel) = final_domain_channel(71, 73, [task_key], max_contribution_bytes);
        let routing = BackendRoutingShard::new(
            participant_identity,
            1,
            [BackendRoutingChannel::new(
                producer.channel_id(),
                [BackendRouteRole::Producer(producer.binding_id())],
                [],
                [],
                [((producer.binding_id(), task_key), 1)],
            )
            .expect("FinalDomain routing channel")],
        )
        .expect("FinalDomain routing install");
        let install = BackendParticipantInstall::new(participant_identity, 1, [channel], routing)
            .expect("FinalDomain participant install");
        let observation = RuntimeFilterObservationEmitter::from_install(&install, None);
        let session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                participant_identity,
                install.channels()[&producer.channel_id()].clone(),
                observation.clone(),
            )
            .expect("FinalDomain Backend session"),
        );
        let participant = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            install,
            observation,
            transport_policy(),
            BTreeMap::from([(producer.binding_id(), session)]),
            BTreeMap::new(),
            Arc::new(DiscardSink),
        )
        .expect("FinalDomain participant");
        (participant, producer, task_key)
    }

    fn open_final_domain_completion(
        participant: &Arc<RuntimeFilterParticipant>,
        producer: RuntimeFilterProducerContract,
        task_key: UniqueId,
        local_partition_count: u32,
    ) -> SharedRuntimeFilterFinalDomainCompletion {
        let session = participant
            .session_for_task(execution_id(), task_key, true)
            .expect("participant session")
            .expect("required participant session");
        let RuntimeFilterBindOutcome::Bound(completion) = session
            .open_final_domain_completion(RuntimeFilterFinalDomainOpenRequest::new(
                producer,
                local_partition_count,
            ))
            .expect("FinalDomain completion binding")
        else {
            panic!("installed FinalDomain completion must bind");
        };
        completion
    }

    fn final_domain(
        values: impl IntoIterator<Item = i64>,
        digest: [u8; 32],
        max_canonical_bytes: usize,
    ) -> RuntimeFilterFinalDomain {
        RuntimeFilterFinalDomain::from_value_domain(
            &contribution::ValueDomainDelta::new(
                contribution::MembershipValues::int64(values),
                false,
            ),
            digest,
            max_canonical_bytes,
        )
        .expect("FinalDomain payload is canonical")
    }

    // A compiled fragment binds the session only for exactly the bindings
    // installed for its own instance: the participant hosts producer 71 for
    // instance (709, 711) and nothing for any other instance.
    #[test]
    fn a_fragment_session_requires_exactly_the_bindings_installed_for_its_instance() {
        let (participant, producer, task_key) = final_domain_participant(1024);
        let binding = producer.binding_id().get();
        assert_eq!(
            participant.task_bindings(task_key),
            BTreeSet::from([binding])
        );

        let session = participant
            .session_for_task_bindings(execution_id(), task_key, &BTreeSet::from([binding]))
            .expect("the program binds exactly the installed binding");
        assert!(session.is_some(), "a binding program receives its session");

        let other = UniqueId::new(709, 712);
        assert!(
            participant
                .session_for_task_bindings(execution_id(), other, &BTreeSet::new())
                .expect("an instance with no installed binding binds none")
                .is_none()
        );

        for (instance, bindings) in [
            // The program drops the installed producer.
            (task_key, BTreeSet::new()),
            // The program binds one the participant never installed.
            (task_key, BTreeSet::from([binding, binding + 1])),
            // Another instance claims this instance's binding.
            (other, BTreeSet::from([binding])),
        ] {
            let error =
                match participant.session_for_task_bindings(execution_id(), instance, &bindings) {
                    Ok(_) => panic!("{bindings:?} on {instance} is not what was installed"),
                    Err(error) => error,
                };
            assert_eq!(
                error.code(),
                RuntimeFilterContractErrorCode::InvalidContract
            );
            assert!(
                error
                    .to_string()
                    .contains("this backend's participant installed"),
                "{error}"
            );
        }

        let foreign = QueryExecutionId::new(
            QueryId::new(17, 19),
            AttemptId::new(24).expect("nonzero attempt"),
        )
        .expect("valid execution id");
        match participant.session_for_task_bindings(foreign, task_key, &BTreeSet::from([binding])) {
            Ok(_) => panic!("another attempt's fragment binds nothing here"),
            Err(error) => {
                assert_eq!(
                    error.code(),
                    RuntimeFilterContractErrorCode::ParticipantClosed
                )
            }
        }
    }

    #[test]
    fn sparse_task_sessions_share_only_the_current_install_and_keep_task_authority() {
        let identity = BackendParticipantIdentity::new(UniqueId::new(701, 703), 23);
        let first = UniqueId::new(709, 711);
        let second = UniqueId::new(709, 712);
        let shared = UniqueId::new(709, 713);
        let (left, left_channel) = final_domain_channel(71, 73, [first, shared], 1024);
        let (right, right_channel) = final_domain_channel(u32::MAX, 97, [second, shared], 1024);
        let routing = BackendRoutingShard::new(
            identity,
            1,
            [(&left, first), (&right, second)].map(|(producer, task)| {
                let id = producer.binding_id();
                BackendRoutingChannel::new(
                    producer.channel_id(),
                    [BackendRouteRole::Producer(id)],
                    [],
                    [],
                    [((id, task), 1), ((id, shared), 1)],
                )
                .unwrap()
            }),
        )
        .unwrap();
        let install =
            BackendParticipantInstall::new(identity, 1, [left_channel, right_channel], routing)
                .unwrap();
        let observation = RuntimeFilterObservationEmitter::from_install(&install, None);
        let producers = [&left, &right]
            .into_iter()
            .map(|producer| {
                let session = WorkerRuntimeFilterSession::from_channel_install(
                    identity,
                    install.channels()[&producer.channel_id()].clone(),
                    observation.clone(),
                )
                .unwrap();
                (producer.binding_id(), Arc::new(session))
            })
            .collect();
        let participant = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            install,
            observation,
            transport_policy(),
            producers,
            BTreeMap::new(),
            Arc::new(DiscardSink),
        )
        .unwrap();
        let mut sessions = Vec::new();
        for (task, expected) in [
            (first, BTreeSet::from([71])),
            (second, BTreeSet::from([u32::MAX])),
            (shared, BTreeSet::from([71, u32::MAX])),
        ] {
            assert_eq!(participant.task_bindings(task), expected);
            sessions.push(
                participant
                    .session_for_task_bindings(execution_id(), task, &expected)
                    .unwrap()
                    .unwrap(),
            );
        }
        assert!(
            participant
                .session_for_task_bindings(execution_id(), shared, &BTreeSet::from([71]))
                .is_err()
        );
        assert!(
            participant
                .session_for_task_bindings(execution_id(), first, &BTreeSet::from([u32::MAX]))
                .is_err()
        );
        assert!(
            sessions[0]
                .open_final_domain_completion(RuntimeFilterFinalDomainOpenRequest::new(right, 1))
                .is_err()
        );

        let old_index = Arc::downgrade(&participant.bindings);
        participant
            .close(QueryTerminationReason::QueryTerminationLocalFailure)
            .unwrap();
        drop(participant);
        assert!(old_index.upgrade().is_none());
        let (replacement, producer, task) = final_domain_participant(1024);
        assert!(
            replacement
                .session_for_task_bindings(execution_id(), second, &BTreeSet::new())
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            sessions[0]
                .open_final_domain_completion(RuntimeFilterFinalDomainOpenRequest::new(left, 1))
                .unwrap(),
            RuntimeFilterBindOutcome::Unavailable(UnavailableReason::RouteUnavailable)
        ));
        let _completion = open_final_domain_completion(&replacement, producer, task, 1);
    }

    #[test]
    fn final_domain_completion_requires_every_partition_to_seal_and_close() {
        let (participant, producer, task_key) = final_domain_participant(1024);
        let completion = open_final_domain_completion(&participant, producer, task_key, 2);

        let mut first = completion
            .claim_partition(novarocks_execution::runtime_filter::PartitionId::new(0))
            .expect("first partition claim");
        let error = first.close().expect_err("close before seal is rejected");
        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        first
            .seal(final_domain(
                [3, 9],
                completion.contract_digest(),
                completion.max_domain_canonical_bytes(),
            ))
            .expect("first partition seal");
        first.close().expect("first partition close");
        assert!(
            participant
                .capture_runtime_filter_observation()
                .channels()
                .iter()
                .all(|channel| channel.completed() == 0)
        );

        let mut second = completion
            .claim_partition(novarocks_execution::runtime_filter::PartitionId::new(1))
            .expect("second partition claim");
        second
            .seal(final_domain(
                [11],
                completion.contract_digest(),
                completion.max_domain_canonical_bytes(),
            ))
            .expect("second partition seal");
        second.close().expect("second partition close");

        let snapshot = participant.capture_runtime_filter_observation();
        assert!(
            snapshot
                .channels()
                .iter()
                .any(|channel| channel.completed() == 1)
        );
        assert!(snapshot.producer_streams().iter().all(|stream| {
            stream.latest_accepted_sequence() == Some(0) && stream.accepted() == 1
        }));
    }

    #[test]
    fn final_domain_completion_rejects_duplicate_and_out_of_range_claims() {
        let (participant, producer, task_key) = final_domain_participant(1024);
        let completion = open_final_domain_completion(&participant, producer, task_key, 2);

        completion
            .claim_partition(novarocks_execution::runtime_filter::PartitionId::new(0))
            .expect("first claim");
        let Err(duplicate) =
            completion.claim_partition(novarocks_execution::runtime_filter::PartitionId::new(0))
        else {
            panic!("duplicate partition claim must be rejected");
        };
        assert_eq!(
            duplicate.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        let Err(out_of_range) =
            completion.claim_partition(novarocks_execution::runtime_filter::PartitionId::new(2))
        else {
            panic!("partition outside the declared count must be rejected");
        };
        assert_eq!(
            out_of_range.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        assert!(
            participant
                .capture_runtime_filter_observation()
                .channels()
                .iter()
                .all(|channel| channel.completed() == 0)
        );
    }

    #[test]
    fn terminal_prepare_seals_one_idempotent_observation_proof() {
        let (participant, producer, _) = final_domain_participant(1024);
        let first = participant
            .prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
        assert!(
            first
                .channels()
                .iter()
                .all(|channel| channel.cancelled() == 1),
            "local failure must record cancellation before sealing"
        );

        let late_channel = BackendChannelIdentity::new(
            participant.outbound.install.participant(),
            producer.binding_id(),
            producer.channel_id(),
        );
        participant
            .outbound
            .observation
            .record(WorkerRuntimeFilterEvent::ChannelCancelled {
                channel: late_channel,
            });

        let second = participant
            .prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
        assert_eq!(second, first, "terminal proof is frozen exactly once");
        assert_eq!(
            participant.capture_runtime_filter_observation(),
            first,
            "late writes cannot alter the retained terminal proof"
        );
    }

    #[test]
    fn terminal_prepare_preserves_completed_channel_during_cancellation() {
        let (participant, producer, _) = final_domain_participant(1024);
        let channel = BackendChannelIdentity::new(
            participant.outbound.install.participant(),
            producer.binding_id(),
            producer.channel_id(),
        );
        participant
            .outbound
            .observation
            .record(WorkerRuntimeFilterEvent::ChannelCompleted {
                channel,
                version: LogicalVersion::FIRST,
            });

        let first = participant
            .prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
        let channel = first
            .channels()
            .iter()
            .find(|candidate| candidate.identity() == channel)
            .expect("installed channel is retained");
        assert_eq!(
            channel.terminal(),
            Some(
                novarocks_worker::runtime_filter::observation::RuntimeFilterChannelTerminal::Completed(
                    LogicalVersion::FIRST
                )
            )
        );
        assert_eq!(channel.completed(), 1);
        assert_eq!(channel.cancelled(), 0);

        let second = participant
            .prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
        assert_eq!(
            second, first,
            "repeated cancellation capture preserves the same completed proof"
        );
    }

    #[test]
    fn final_domain_completion_rejects_double_seal_and_schema_or_digest_drift() {
        let (participant, producer, task_key) = final_domain_participant(1024);
        let completion = open_final_domain_completion(&participant, producer, task_key, 3);

        let mut schema_drift = completion
            .claim_partition(novarocks_execution::runtime_filter::PartitionId::new(0))
            .expect("schema-drift partition claim");
        let wrong_schema = RuntimeFilterFinalDomain::from_value_domain(
            &contribution::ValueDomainDelta::new(contribution::MembershipValues::int32([3]), false),
            completion.contract_digest(),
            completion.max_domain_canonical_bytes(),
        )
        .expect("Int32 FinalDomain payload is canonical");
        let error = schema_drift
            .seal(wrong_schema)
            .expect_err("schema drift is rejected");
        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        schema_drift
            .seal(final_domain(
                [3],
                completion.contract_digest(),
                completion.max_domain_canonical_bytes(),
            ))
            .expect("valid seal after schema rejection");
        let double_seal = schema_drift
            .seal(final_domain(
                [5],
                completion.contract_digest(),
                completion.max_domain_canonical_bytes(),
            ))
            .expect_err("second seal is rejected");
        assert_eq!(
            double_seal.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        schema_drift.close().expect("schema-drift partition close");

        let mut digest_drift = completion
            .claim_partition(novarocks_execution::runtime_filter::PartitionId::new(1))
            .expect("digest-drift partition claim");
        let error = digest_drift
            .seal(final_domain(
                [7],
                [99; 32],
                completion.max_domain_canonical_bytes(),
            ))
            .expect_err("digest drift is rejected");
        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        digest_drift
            .seal(final_domain(
                [7],
                completion.contract_digest(),
                completion.max_domain_canonical_bytes(),
            ))
            .expect("valid seal after digest rejection");
        digest_drift.close().expect("digest-drift partition close");

        assert!(
            participant
                .capture_runtime_filter_observation()
                .channels()
                .iter()
                .all(|channel| channel.completed() == 0)
        );
    }

    #[test]
    fn final_domain_completion_rejects_payload_above_installed_canonical_budget() {
        let (participant, producer, task_key) = final_domain_participant(64);
        let completion = open_final_domain_completion(&participant, producer, task_key, 1);
        let mut partition = completion
            .claim_partition(novarocks_execution::runtime_filter::PartitionId::new(0))
            .expect("partition claim");
        let oversized = final_domain(0_i64..128, completion.contract_digest(), 16 * 1024);
        assert!(oversized.canonical_bytes().len() > completion.max_domain_canonical_bytes());
        let error = partition
            .seal(oversized)
            .expect_err("payload above installed canonical budget is rejected");
        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        assert!(
            participant
                .capture_runtime_filter_observation()
                .channels()
                .iter()
                .all(|channel| channel.completed() == 0)
        );
    }

    #[test]
    fn final_domain_completion_fail_opens_after_failure_or_participant_cancellation() {
        let (participant, producer, task_key) = final_domain_participant(1024);
        let completion = open_final_domain_completion(&participant, producer.clone(), task_key, 1);
        assert_eq!(
            completion
                .fail(RuntimeFilterProducerFailure::Cancelled)
                .expect("producer failure is admitted"),
            novarocks_execution::runtime_filter::RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
        );

        participant
            .close(QueryTerminationReason::QueryTerminationLocalFailure)
            .expect("participant cancellation");
        let session = participant
            .session_for_task(execution_id(), task_key, true)
            .expect("participant session")
            .expect("required participant session");
        assert!(matches!(
            session
                .open_final_domain_completion(RuntimeFilterFinalDomainOpenRequest::new(producer, 1))
                .expect("cancelled participant fails open"),
            RuntimeFilterBindOutcome::Unavailable(UnavailableReason::RouteUnavailable)
        ));
    }

    #[test]
    fn direct_source_materialization_reaches_remote_blocking_consumer() {
        use novarocks_worker::runtime_filter::domain::WorkerCoordinatorFeedbackPublication;

        let fixture = WorkerRuntimeFilterFixture::membership();
        let identity = fixture.identity();
        let source_instance = UniqueId::new(101, 102);
        let consumer_instance = UniqueId::new(201, 202);
        let producer = fixture.producer_contract();
        let execution_contract = producer.contract().clone();
        let RuntimeFilterExecutionContract::Membership(schema) = &execution_contract else {
            panic!("expected membership contract");
        };
        let publication = WorkerCoordinatorFeedbackPublication::new(
            BackendMaterializationOwner::DirectSource,
            schema.digest(),
            4096,
        )
        .expect("direct feedback publication");
        let consumer_contract = RuntimeFilterConsumerContract::membership_blocking(
            novarocks_execution::runtime_filter::RuntimeFilterBindingId::new(70),
            producer.channel_id(),
            execution_contract.clone(),
        )
        .expect("consumer contract");
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .expect("membership profile");
        let policy = BackendMaterializationPolicy::new(8, 3, 5, 1, 4096, 4096, 1)
            .expect("materialization policy");
        let edge_id = BackendRouteEdgeId::new(501);
        let source_endpoint =
            BackendRouteEndpoint::new(1, BackendRouteRole::Producer(producer.binding_id()))
                .expect("source endpoint");
        let target_endpoint = BackendRouteEndpoint::new(
            2,
            BackendRouteRole::Consumer(consumer_contract.binding_id()),
        )
        .expect("target endpoint");
        let source_edge = BackendRoutingEdge::new(
            edge_id,
            source_endpoint.clone(),
            target_endpoint.clone(),
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: 2,
                endpoint: endpoint(9072),
            },
            [
                BackendEnvelopeKind::Artifact,
                BackendEnvelopeKind::FinalArtifact,
            ],
        )
        .expect("source route");
        let target_edge = BackendRoutingEdge::new(
            edge_id,
            source_endpoint,
            target_endpoint,
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: 1,
                endpoint: endpoint(9071),
            },
            [
                BackendEnvelopeKind::Artifact,
                BackendEnvelopeKind::FinalArtifact,
            ],
        )
        .expect("target route");
        let source_channel = BackendChannelInstall::new(
            producer.channel_id(),
            execution_contract.clone(),
            BackendChannelLifecycle::CompleteOnce,
            fixture.coverage(),
            fixture.coverage(),
            policy.clone(),
            4096,
            4096,
            [
                novarocks_worker::runtime_filter::domain::BackendProducerInstall::new(
                    producer.clone(),
                    novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(29),
                    [source_instance],
                    4096,
                )
                .expect("source producer"),
            ],
            [],
            [BackendOutboundMaterializationGroup::new(
                BackendMaterializationOwner::DirectSource,
                profile.clone(),
                [edge_id],
            )
            .expect("direct materialization group")],
        )
        .expect("source channel")
        .with_coordinator_feedback_publication(publication)
        .expect("publishing source channel");
        let target_channel = BackendChannelInstall::new(
            producer.channel_id(),
            execution_contract,
            BackendChannelLifecycle::CompleteOnce,
            BackendCoverage::witness(
                novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(29),
            ),
            BackendCoverage::witness(
                novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(29),
            ),
            policy,
            4096,
            4096,
            [],
            [BackendConsumerInstall::new(
                consumer_contract.clone(),
                profile,
                [edge_id],
                [consumer_instance],
            )
            .expect("target consumer")],
            [],
        )
        .expect("target channel");
        let source_routing = BackendRoutingShard::new(
            identity,
            1,
            [BackendRoutingChannel::new(
                producer.channel_id(),
                [BackendRouteRole::Producer(producer.binding_id())],
                [],
                [source_edge],
                [((producer.binding_id(), source_instance), 1)],
            )
            .expect("source routing channel")],
        )
        .expect("source routing");
        let target_routing = BackendRoutingShard::new(
            identity,
            2,
            [BackendRoutingChannel::new(
                producer.channel_id(),
                [BackendRouteRole::Consumer(consumer_contract.binding_id())],
                [target_edge],
                [],
                [],
            )
            .expect("target routing channel")],
        )
        .expect("target routing");
        let source_install =
            BackendParticipantInstall::new(identity, 1, [source_channel], source_routing)
                .expect("source install");
        let target_install =
            BackendParticipantInstall::new(identity, 2, [target_channel], target_routing)
                .expect("target install");
        let target_observation =
            RuntimeFilterObservationEmitter::from_install(&target_install, None);
        let target_session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                identity,
                target_install.channels()[&producer.channel_id()].clone(),
                target_observation.clone(),
            )
            .expect("target session"),
        );
        let target = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            target_install,
            target_observation,
            transport_policy(),
            BTreeMap::new(),
            BTreeMap::from([(consumer_contract.binding_id(), target_session)]),
            Arc::new(DiscardSink),
        )
        .expect("target participant");
        let source_observation =
            RuntimeFilterObservationEmitter::from_install(&source_install, None);
        let source_session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                identity,
                source_install.channels()[&producer.channel_id()].clone(),
                source_observation.clone(),
            )
            .expect("source session"),
        );
        let source = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            source_install,
            source_observation,
            transport_policy(),
            BTreeMap::from([(producer.binding_id(), source_session)]),
            BTreeMap::new(),
            Arc::new(ForwardingSink {
                target: Arc::clone(&target),
            }),
        )
        .expect("source participant");

        // A build scan can arrive before the join and exit before it reduces.
        let scan_instance = UniqueId::new(301, 302);
        assert!(!source.admits_coordinator_feedback_carrier(scan_instance));
        assert!(source.admits_coordinator_feedback_carrier(source_instance));

        let target_context = target
            .session_for_task(execution_id(), consumer_instance, true)
            .expect("target context")
            .expect("required target context");
        let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(subscription)) =
            target_context
                .subscribe(RuntimeFilterSubscriptionRequest::new(consumer_contract))
                .expect("target subscription")
        else {
            panic!("target consumer must bind a blocking subscription");
        };
        let source_context = source
            .session_for_task(execution_id(), source_instance, true)
            .expect("source context")
            .expect("required source context");
        let RuntimeFilterBindOutcome::Bound(producer_handle) = source_context
            .open_producer(RuntimeFilterProducerOpenRequest::new(producer, 1))
            .expect("source producer")
        else {
            panic!("source producer must bind");
        };
        producer_handle
            .submit(
                novarocks_execution::runtime_filter::PartitionId::new(0),
                novarocks_execution::runtime_filter::ProducerSequence::new(0),
                fixture.membership_contribution(),
            )
            .expect("source contribution");
        producer_handle
            .close_partition(
                novarocks_execution::runtime_filter::PartitionId::new(0),
                novarocks_execution::runtime_filter::ProducerSequence::new(1),
            )
            .expect("source close");

        let outcome = subscription.try_outcome().expect("published outcome");
        assert!(matches!(outcome, SnapshotAcquireOutcome::Published(_)));
        // The consumer records what it acted on, as its gate does.
        subscription.record_consumer_outcome(&outcome);
        let source_snapshot = source.capture_runtime_filter_observation();
        assert_eq!(source_snapshot.producer_streams().len(), 1);
        assert_eq!(
            source_snapshot.producer_streams()[0].latest_accepted_sequence(),
            Some(0)
        );
        assert_eq!(source_snapshot.producer_streams()[0].accepted(), 1);
        assert!(
            source_snapshot
                .channels()
                .iter()
                .any(|channel| channel.completed() == 1)
        );
        assert!(
            source_snapshot
                .transport_routes()
                .iter()
                .any(|route| route.sent() == 1 && route.sent_bytes() > 0)
        );
        let target_snapshot = target.capture_runtime_filter_observation();
        assert!(
            target_snapshot
                .channels()
                .iter()
                .any(|channel| channel.completed() == 1)
        );
        assert!(target_snapshot.consumers().iter().any(|consumer| {
            consumer.latest_delivered_version().is_some()
                && matches!(
                    consumer.outcome(),
                    Some(novarocks_worker::runtime_filter::observation::RuntimeFilterConsumerOutcome::Acquired)
                )
        }));
    }

    pub(crate) fn inbound_contribution_install(
        identity: BackendParticipantIdentity,
    ) -> (BackendParticipantInstall, WorkerRuntimeFilterEnvelope) {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let producer = fixture.producer_contract();
        let source_instance = UniqueId::new(101, 102);
        let witness = novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(29);
        let source_endpoint =
            BackendRouteEndpoint::new(1, BackendRouteRole::Producer(producer.binding_id()))
                .expect("source endpoint");
        let target_endpoint =
            BackendRouteEndpoint::new(2, BackendRouteRole::Aggregator).expect("target endpoint");
        let edge_id = BackendRouteEdgeId::new(501);
        let inbound_edge = BackendRoutingEdge::new(
            edge_id,
            source_endpoint,
            target_endpoint,
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: 1,
                endpoint: endpoint(9071),
            },
            [BackendEnvelopeKind::Contribution],
        )
        .expect("inbound contribution route");
        let channel = BackendChannelInstall::new(
            producer.channel_id(),
            producer.contract().clone(),
            BackendChannelLifecycle::CompleteOnce,
            BackendCoverage::witness(witness),
            BackendCoverage::witness(witness),
            BackendMaterializationPolicy::new(8, 3, 5, 1, 4096, 4096, 1)
                .expect("materialization policy"),
            4096,
            4096,
            [
                novarocks_worker::runtime_filter::domain::BackendProducerInstall::new(
                    producer.clone(),
                    witness,
                    [source_instance],
                    4096,
                )
                .expect("producer install"),
            ],
            [],
            [],
        )
        .expect("aggregator channel");
        let routing = BackendRoutingShard::new(
            identity,
            2,
            [BackendRoutingChannel::new(
                producer.channel_id(),
                [BackendRouteRole::Aggregator],
                [inbound_edge],
                [],
                [((producer.binding_id(), source_instance), 1)],
            )
            .expect("aggregator routing channel")],
        )
        .expect("aggregator routing");
        let install = BackendParticipantInstall::new(identity, 2, [channel], routing)
            .expect("aggregator install");
        let contribution = fixture.membership_contribution();
        let envelope = {
            WorkerRuntimeFilterEnvelope::new(
                BackendEnvelopeKind::Contribution,
                identity,
                producer.channel_id(),
                WorkerRpcRouteIdentity::contribution(WorkerRpcContributionRouteIdentity::new(
                    producer.binding_id(),
                    source_instance,
                    novarocks_execution::runtime_filter::PartitionId::new(0),
                    novarocks_worker::runtime_filter::domain::BackendTransportSequence::new(0),
                )),
                Some(BackendProducerOpenMetadata::try_new(1).expect("producer open")),
                None,
                contribution.contract_digest(),
                contribution.canonical_bytes().clone(),
            )
            .expect("contribution envelope")
        };

        (install, envelope)
    }

    fn inbound_contribution_participant(
        observer: Option<Arc<dyn WorkerRuntimeFilterEventObserver>>,
    ) -> (Arc<RuntimeFilterParticipant>, WorkerRuntimeFilterEnvelope) {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let identity = fixture.identity();
        let (install, envelope) = inbound_contribution_install(identity);
        let producer = fixture.producer_contract();
        let observation = RuntimeFilterObservationEmitter::from_install(&install, observer);
        let session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                identity,
                install.channels()[&producer.channel_id()].clone(),
                observation.clone(),
            )
            .expect("aggregator session"),
        );
        let execution_id = QueryExecutionId::new(
            QueryId::new(identity.query_id().high(), identity.query_id().low()),
            AttemptId::new(identity.deployment_epoch()).expect("deployment epoch"),
        )
        .expect("execution id");
        let participant = RuntimeFilterParticipant::from_test_parts(
            execution_id,
            install,
            observation,
            transport_policy(),
            BTreeMap::from([(producer.binding_id(), session)]),
            BTreeMap::new(),
            Arc::new(DiscardSink),
        )
        .expect("aggregator participant");
        (participant, envelope)
    }

    #[test]
    fn inbound_contribution_retry_is_folded_as_the_same_producer_stream_duplicate() {
        let (participant, envelope) = inbound_contribution_participant(None);
        let source_instance = envelope
            .route_identity()
            .as_contribution()
            .unwrap()
            .task_key();

        assert_eq!(
            participant.dispatch_envelope(envelope.clone()).status(),
            novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Accepted
        );
        assert_eq!(
            participant.dispatch_envelope(envelope.clone()).status(),
            novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Duplicate
        );

        let snapshot = participant.capture_runtime_filter_observation();
        assert_eq!(snapshot.producer_streams().len(), 1);
        let stream = &snapshot.producer_streams()[0];
        assert_eq!(stream.identity().task_key(), source_instance);
        assert_eq!(stream.latest_accepted_sequence(), Some(0));
        assert_eq!(stream.accepted(), 1);
        assert_eq!(stream.duplicate(), 1);
    }

    #[test]
    fn close_waits_for_the_original_dispatch_callback_and_refuses_later_envelopes() {
        struct BlockingObserver {
            entered: std::sync::mpsc::SyncSender<()>,
            proceed: Mutex<std::sync::mpsc::Receiver<()>>,
        }
        impl WorkerRuntimeFilterEventObserver for BlockingObserver {
            fn record(&self, event: WorkerRuntimeFilterEvent) {
                if matches!(event, WorkerRuntimeFilterEvent::ContributionAccepted { .. }) {
                    self.entered.send(()).unwrap();
                    self.proceed
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                }
            }
        }
        let (entered, callback_entered) = std::sync::mpsc::sync_channel(1);
        let (proceed, callback_proceed) = std::sync::mpsc::sync_channel(1);
        let (participant, envelope) =
            inbound_contribution_participant(Some(Arc::new(BlockingObserver {
                entered,
                proceed: Mutex::new(callback_proceed),
            })));
        let original = participant.clone();
        let incoming = envelope.clone();
        let dispatch = std::thread::spawn(move || original.dispatch_envelope(incoming));
        callback_entered
            .recv_timeout(Duration::from_secs(10))
            .unwrap();

        // The close-hook alias shares the same actual dispatch gate, as it
        // already shares the original Worker state and transport sink.
        let closing = participant.with_close_hook_for_test(Arc::new(|_, _| Ok(())));
        let (started, close_started) = std::sync::mpsc::sync_channel(1);
        let (done, close_done) = std::sync::mpsc::sync_channel(1);
        let close = std::thread::spawn(move || {
            started.send(()).unwrap();
            let result = closing.close(QueryTerminationReason::QueryTerminationLocalFailure);
            done.send(()).unwrap();
            result
        });
        close_started.recv_timeout(Duration::from_secs(10)).unwrap();
        let closed_before_callback_exited =
            close_done.recv_timeout(Duration::from_millis(50)).is_ok();
        // Release and join both original calls before asserting the negative
        // observation, including when a regression lets close finish early.
        proceed.send(()).unwrap();
        assert_eq!(
            dispatch.join().unwrap().status(),
            novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Accepted,
        );
        close.join().unwrap().unwrap();
        assert!(!closed_before_callback_exited);
        let refused = participant.dispatch_envelope(envelope);
        assert_eq!(
            refused.status(),
            novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Rejected,
        );
        assert_eq!(
            refused.rejection_reason(),
            Some(QUERY_UNAVAILABLE_REJECTION)
        );
    }

    #[test]
    fn unavailable_artifact_frame_reaches_remote_blocking_consumer() {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let identity = fixture.identity();
        let consumer_instance = UniqueId::new(201, 202);
        let producer = fixture.producer_contract();
        let consumer_contract = RuntimeFilterConsumerContract::membership_blocking(
            novarocks_execution::runtime_filter::RuntimeFilterBindingId::new(70),
            producer.channel_id(),
            producer.contract().clone(),
        )
        .expect("consumer contract");
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .expect("membership profile");
        let policy = BackendMaterializationPolicy::new(8, 3, 5, 1, 4096, 4096, 1)
            .expect("materialization policy");
        let edge_id = BackendRouteEdgeId::new(501);
        let source_endpoint =
            BackendRouteEndpoint::new(1, BackendRouteRole::Producer(producer.binding_id()))
                .expect("source endpoint");
        let target_endpoint = BackendRouteEndpoint::new(
            2,
            BackendRouteRole::Consumer(consumer_contract.binding_id()),
        )
        .expect("target endpoint");
        let wrong_target = BackendRoutingEdge::new(
            edge_id,
            source_endpoint.clone(),
            BackendRouteEndpoint::new(
                2,
                BackendRouteRole::Consumer(
                    novarocks_execution::runtime_filter::RuntimeFilterBindingId::new(77),
                ),
            )
            .unwrap(),
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: 1,
                endpoint: endpoint(9071),
            },
            [BackendEnvelopeKind::Unavailable],
        )
        .unwrap();
        let target_edge = BackendRoutingEdge::new(
            edge_id,
            source_endpoint,
            target_endpoint,
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: 1,
                endpoint: endpoint(9071),
            },
            [BackendEnvelopeKind::Unavailable],
        )
        .expect("target route");
        let target_channel = BackendChannelInstall::new(
            producer.channel_id(),
            producer.contract().clone(),
            BackendChannelLifecycle::CompleteOnce,
            BackendCoverage::witness(
                novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(29),
            ),
            BackendCoverage::witness(
                novarocks_worker::runtime_filter::domain::BackendCoverageWitnessId::new(29),
            ),
            policy,
            4096,
            4096,
            [],
            [BackendConsumerInstall::new(
                consumer_contract.clone(),
                profile.clone(),
                [edge_id],
                [consumer_instance],
            )
            .expect("target consumer")],
            [],
        )
        .expect("target channel");
        // The installed consumer lists this edge, but the authorized route
        // targets a different binding. An edge-only session search would misdeliver.
        let inconsistent = BackendParticipantInstall::new(
            identity,
            2,
            [target_channel.clone()],
            BackendRoutingShard::new(
                identity,
                2,
                [BackendRoutingChannel::new(
                    producer.channel_id(),
                    [BackendRouteRole::Consumer(consumer_contract.binding_id())],
                    [wrong_target],
                    [],
                    [],
                )
                .unwrap()],
            )
            .unwrap(),
        )
        .unwrap();
        let target_routing = BackendRoutingShard::new(
            identity,
            2,
            [BackendRoutingChannel::new(
                producer.channel_id(),
                [BackendRouteRole::Consumer(consumer_contract.binding_id())],
                [target_edge],
                [],
                [],
            )
            .expect("target routing channel")],
        )
        .expect("target routing");
        let target_install =
            BackendParticipantInstall::new(identity, 2, [target_channel], target_routing)
                .expect("target install");
        let target_observation =
            RuntimeFilterObservationEmitter::from_install(&target_install, None);
        let target_session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                identity,
                target_install.channels()[&producer.channel_id()].clone(),
                target_observation.clone(),
            )
            .expect("target session"),
        );
        let rejected_target = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            inconsistent,
            target_observation.clone(),
            transport_policy(),
            BTreeMap::new(),
            BTreeMap::from([(consumer_contract.binding_id(), target_session.clone())]),
            Arc::new(DiscardSink),
        )
        .unwrap();
        let target = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            target_install,
            target_observation,
            transport_policy(),
            BTreeMap::new(),
            BTreeMap::from([(consumer_contract.binding_id(), target_session)]),
            Arc::new(DiscardSink),
        )
        .expect("target participant");
        let target_context = target
            .session_for_task(execution_id(), consumer_instance, true)
            .expect("target context")
            .expect("required target context");
        let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(subscription)) =
            target_context
                .subscribe(RuntimeFilterSubscriptionRequest::new(consumer_contract))
                .expect("target subscription")
        else {
            panic!("target consumer must bind a blocking subscription");
        };
        let frame = artifact_codec::encode_unavailable(
            novarocks_execution::runtime_filter::UnavailableReason::MaterializationFailed,
            &profile,
            4096,
        )
        .expect("unavailable artifact frame");
        let envelope = WorkerRuntimeFilterEnvelope::new(
            BackendEnvelopeKind::Unavailable,
            identity,
            producer.channel_id(),
            WorkerRpcRouteIdentity::delivery(BackendRpcDeliveryRouteIdentity::new(
                edge_id,
                novarocks_worker::runtime_filter::domain::BackendTransportSequence::new(1),
            )),
            None,
            None,
            *frame.profile_digest(),
            Arc::<[u8]>::from(frame.payload()),
        )
        .expect("delivery envelope");

        assert!(matches!(
            rejected_target.dispatch_envelope(envelope.clone()).status(),
            novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Rejected
        ));
        assert!(subscription.try_outcome().is_none());
        assert!(matches!(
            target.dispatch_envelope(envelope).status(),
            novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Accepted
        ));
        assert!(matches!(
            subscription.try_outcome(),
            Some(SnapshotAcquireOutcome::Unavailable(
                novarocks_execution::runtime_filter::UnavailableReason::MaterializationFailed
            ))
        ));
    }
}
