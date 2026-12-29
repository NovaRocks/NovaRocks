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

//! Backend-private runtime-filter session for one installed channel.
//!
//! Execution owns the producer/consumer contracts and contribution format.
//! Backend owns the installed binding/instance/route authority, reduction
//! lifetime, producer completion, materialization, and subscription fan-out.  It
//! never evaluates Arrow rows or scan facts.

mod membership;
use membership::MembershipUnion;
use novarocks_execution::runtime_filter::membership::{MembershipCollector, MembershipLimits};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::runtime_filter::participant::RuntimeFilterMemoryDelivery;
use crate::{
    runtime_filter as worker_runtime_filter,
    runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile},
};
use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    LiveTerminal, PartitionId, ProducerSequence, RuntimeFilterBindOutcome, RuntimeFilterBindingId,
    RuntimeFilterConsumerContract, RuntimeFilterContractViolation,
    RuntimeFilterContractViolationKind, RuntimeFilterContribution, RuntimeFilterExecutionContract,
    RuntimeFilterProducer, RuntimeFilterProducerFailure, RuntimeFilterProducerOpenRequest,
    RuntimeFilterSnapshot, RuntimeFilterSubmitOutcome, RuntimeFilterSubscriptionPin,
    RuntimeFilterSubscriptionRequest, SharedRuntimeFilterProducer, SnapshotAcquireOutcome,
    UnavailableReason,
};
use novarocks_execution_types::{
    feedback_domain::RuntimeFilterFeedbackDomain, feedback_domain::RuntimeFilterFeedbackDomainError,
};

use super::reduction_state::{BoundedMembershipCompletion, BoundedMembershipLimits};
use super::{
    BackendChannelIdentity, BackendChannelInstall, BackendConsumerInstall, BackendInstallPolicy,
    BackendInstallPolicyError, BackendMaterializationOwner, BackendOutboundMaterializationGroup,
    BackendParticipantIdentity, BackendProducerInstall, BackendProducerStreamIdentity,
    BackendReducedLogicalDomain, BackendReducedLogicalSnapshot, BackendReductionApply,
    BackendReductionState, BackendReductionStateError, BackendRouteEdgeId,
    BackendSubscriptionError, BackendSubscriptionGroup,
    MAX_RUNTIME_FILTER_PRODUCER_PARTITIONS_PER_INSTANCE, WorkerCoordinatorFeedbackPublication,
    WorkerRuntimeFilterEvent, WorkerRuntimeFilterEventObserver,
};

/// A Backend-owned encoded delivery ready for the participant's route authority.
/// Session materializes exactly one consumer profile; the participant chooses
/// the physical loopback or remote leg for the sealed route set.
#[derive(Clone, Debug)]
pub struct BackendMaterializedDelivery {
    channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
    route_edge_ids: Arc<[BackendRouteEdgeId]>,
    kind: super::BackendEnvelopeKind,
    schema_digest: [u8; 32],
    payload: Arc<[u8]>,
}

impl BackendMaterializedDelivery {
    pub fn new(
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        route_edge_ids: impl Into<Arc<[BackendRouteEdgeId]>>,
        kind: super::BackendEnvelopeKind,
        schema_digest: [u8; 32],
        payload: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self {
            channel_id,
            route_edge_ids: route_edge_ids.into(),
            kind,
            schema_digest,
            payload: payload.into(),
        }
    }

    pub const fn channel_id(&self) -> novarocks_execution::runtime_filter::RuntimeFilterChannelId {
        self.channel_id
    }

    pub const fn route_edge_ids(&self) -> &Arc<[BackendRouteEdgeId]> {
        &self.route_edge_ids
    }

    pub const fn kind(&self) -> super::BackendEnvelopeKind {
        self.kind
    }

    pub const fn schema_digest(&self) -> [u8; 32] {
        self.schema_digest
    }

    pub const fn payload(&self) -> &Arc<[u8]> {
        &self.payload
    }
}

#[cfg(novarocks_dev_controls)]
pub enum MembershipHandoff {
    Deliver,
    Fail,
    Lose,
}

/// The participant owns physical fanout and the route to the aggregator.
/// Only a cross-worker Task result needs a wire payload.
pub trait BackendFilterDeliverySink: Send + Sync {
    #[cfg(novarocks_dev_controls)]
    fn before_handoff(
        &self,
        _: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        _: UniqueId,
        _: &mut MembershipCollector,
    ) -> Result<MembershipHandoff, RuntimeFilterContractViolation> {
        Ok(MembershipHandoff::Deliver)
    }

    fn send_membership(
        &self,
        channel: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        binding: RuntimeFilterBindingId,
        task: UniqueId,
        digest: [u8; 32],
        payload: Arc<[u8]>,
    ) -> Result<(), RuntimeFilterContractViolation>;
    fn send(
        &self,
        delivery: BackendMaterializedDelivery,
    ) -> Result<(), RuntimeFilterContractViolation>;
}

/// The terminal feedback path is intentionally independent from physical
/// artifact routing.  Its implementation belongs to the attempt-local query
/// lifecycle owner, which may drop it at cancellation without retaining this
/// runtime-filter session.
pub trait WorkerCoordinatorFeedbackSink: Send + Sync {
    fn try_publish(
        &self,
        channel_id: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        deployment_epoch: u64,
        publication: &WorkerCoordinatorFeedbackPublication,
        outcome: WorkerCoordinatorFeedbackOutcome,
    );
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerCoordinatorFeedbackOutcome {
    CanonicalDomain(Arc<[u8]>),
    DomainBudget,
    TypeUnsupported,
    ReductionUnavailable,
    ProducerUnavailable,
}

#[derive(Debug)]
pub enum WorkerRuntimeFilterSessionError {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    MissingProducer,
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    InstallPolicy(BackendInstallPolicyError),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    Reduction(BackendReductionStateError),
    ProducerShapeMismatch,
    ConsumerContractMismatch,
}

impl fmt::Display for WorkerRuntimeFilterSessionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid Backend runtime-filter channel session: {self:?}"
        )
    }
}

impl std::error::Error for WorkerRuntimeFilterSessionError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerRuntimeFilterSessionSubmission {
    outcome: RuntimeFilterSubmitOutcome,
    publication: Option<BackendReducedLogicalSnapshot>,
}

impl WorkerRuntimeFilterSessionSubmission {
    pub const fn outcome(&self) -> RuntimeFilterSubmitOutcome {
        self.outcome
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn publication(&self) -> Option<&BackendReducedLogicalSnapshot> {
        self.publication.as_ref()
    }
}

#[derive(Debug)]
struct BackendOpenedProducer {
    members: Arc<Mutex<MembershipUnion<PartitionId>>>,
    partition_count: u32,
    terminal_partitions: HashMap<PartitionId, ProducerSequence>,
}

impl BackendOpenedProducer {
    fn new(partition_count: u32) -> Self {
        Self {
            partition_count,
            members: Arc::default(),
            terminal_partitions: HashMap::new(),
        }
    }

    fn contains_partition(&self, partition: PartitionId) -> bool {
        partition.get() < self.partition_count
    }

    fn is_closed(&self) -> bool {
        self.terminal_partitions.len() == self.partition_count as usize
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BackendProducerBindingTerminal {
    Closed,
    Failed,
}

#[derive(Default)]
struct BackendProducerBindingProgress {
    instances: HashMap<UniqueId, BackendOpenedProducer>,
    terminal: Option<BackendProducerBindingTerminal>,
}

struct BackendInstalledConsumer {
    contract: RuntimeFilterConsumerContract,
    profile: ConsumerArtifactProfile,
    routes: BTreeSet<BackendRouteEdgeId>,
    subscriptions: BackendSubscriptionGroup,
}

// A remote contribution can finish the reduction before the selected task
// binds its sink. Whichever arrives second takes the only delivery.
enum FeedbackDelivery {
    Waiting,
    Bound(Weak<dyn WorkerCoordinatorFeedbackSink>),
    Pending(WorkerCoordinatorFeedbackOutcome),
    Closed,
}

/// A channel-wide Backend session. Every expected task of the producer binding
/// contributes to a single union or ordered reduction.
pub struct WorkerRuntimeFilterSession {
    // A participant that only consumes a remotely materialized artifact has
    // no local producer/reducer authority. Its subscription state remains a
    // first-class installed session, but every producer-side field is absent.
    policy: Option<BackendInstallPolicy>,
    participant: BackendParticipantIdentity,
    channel: BackendChannelInstall,
    producer_progress: Mutex<BackendProducerBindingProgress>,
    membership_tasks: Mutex<MembershipUnion<UniqueId>>,
    consumers: BTreeMap<RuntimeFilterBindingId, BackendInstalledConsumer>,
    reduction: Option<Mutex<BackendReductionState>>,
    filter_delivery_sink: Mutex<Option<Arc<dyn BackendFilterDeliverySink>>>,
    feedback: Mutex<FeedbackDelivery>,
    events: Arc<dyn WorkerRuntimeFilterEventObserver>,
    memory_delivery: Option<RuntimeFilterMemoryDelivery>,
}

impl WorkerRuntimeFilterSession {
    // Design: ADR-0044 (docs/adr/ADR-0044-backend-runtime-filter-participant-domain.md)
    /// Builds a session from one sealed channel installation. The caller
    /// supplies only the Backend event observer; no Core transition adapter is
    /// involved in construction.
    pub fn from_channel_install(
        participant: BackendParticipantIdentity,
        channel: BackendChannelInstall,
        events: Arc<dyn WorkerRuntimeFilterEventObserver>,
    ) -> Result<Self, WorkerRuntimeFilterSessionError> {
        let (policy, reduction) = if let Some(producer) = channel.producer() {
            validate_producer_shape(&channel, producer)?;
            let policy = BackendInstallPolicy::new(
                participant,
                producer.contract().clone(),
                producer.max_contribution_bytes(),
            )
            .map_err(WorkerRuntimeFilterSessionError::InstallPolicy)?;
            if channel.membership_collection().is_some() {
                (Some(policy), None)
            } else {
                let accepts = |kind| {
                    channel
                        .outbound_materialization_groups()
                        .values()
                        .any(|group| group.profile().accepts(kind))
                };
                let limits = BoundedMembershipLimits {
                    artifact_budget: accepts(ArtifactKind::ValueSet)
                        .then_some(channel.max_artifact_bytes()),
                    accepts_empty_artifact: accepts(ArtifactKind::EmptyDomain),
                    coordinator_budget: channel
                        .coordinator_feedback_publication()
                        .map(WorkerCoordinatorFeedbackPublication::max_encoded_domain_bytes),
                };
                let reduction = BackendReductionState::new(policy.clone(), limits)
                    .map_err(WorkerRuntimeFilterSessionError::Reduction)?;
                (Some(policy), Some(Mutex::new(reduction)))
            }
        } else {
            (None, None)
        };

        let mut consumers = BTreeMap::new();
        for (binding_id, consumer) in channel.consumers() {
            validate_consumer_shape(&channel, consumer)?;
            let session_channel =
                BackendChannelIdentity::new(participant, *binding_id, channel.channel_id());
            consumers.insert(
                *binding_id,
                BackendInstalledConsumer {
                    contract: consumer.contract().clone(),
                    profile: consumer.profile().clone(),
                    routes: consumer.route_edge_ids().clone(),
                    subscriptions: BackendSubscriptionGroup::new(
                        session_channel,
                        *binding_id,
                        consumer.contract().activation(),
                        consumer.route_edge_ids().iter().copied(),
                        consumer.expected_tasks().iter().copied(),
                        Arc::clone(&events),
                    ),
                },
            );
        }

        for binding_id in channel.binding_ids() {
            events.record(WorkerRuntimeFilterEvent::ChannelPlanned {
                channel: BackendChannelIdentity::new(participant, binding_id, channel.channel_id()),
            });
        }

        Ok(Self {
            policy,
            participant,
            channel,
            producer_progress: Mutex::default(),
            membership_tasks: Mutex::default(),
            consumers,
            reduction,
            filter_delivery_sink: Mutex::new(None),
            feedback: Mutex::new(FeedbackDelivery::Waiting),
            events,
            memory_delivery: None,
        })
    }

    pub(crate) fn with_memory_delivery(
        mut self,
        delivery: Option<RuntimeFilterMemoryDelivery>,
    ) -> Self {
        self.memory_delivery = delivery;
        self
    }

    fn prepare_delivery<T>(
        &self,
        prepare: impl FnOnce() -> Result<T, RuntimeFilterContractViolation>,
    ) -> Result<T, RuntimeFilterContractViolation> {
        match &self.memory_delivery {
            Some(delivery) => delivery.run(prepare),
            None => prepare(),
        }
    }

    fn check_publication(&self) -> Result<(), RuntimeFilterContractViolation> {
        if let Some(delivery) = &self.memory_delivery {
            delivery.check_publication().map_err(|cause| {
                RuntimeFilterContractViolation::from_domain(
                    RuntimeFilterContractViolationKind::ResourceLimit,
                    cause,
                )
            })?;
        }
        Ok(())
    }

    pub fn set_filter_delivery_sink(&self, sink: Arc<dyn BackendFilterDeliverySink>) {
        *self
            .filter_delivery_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(sink);
    }

    pub fn set_coordinator_feedback_sink(&self, sink: Weak<dyn WorkerCoordinatorFeedbackSink>) {
        let mut delivery = self
            .feedback
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match &*delivery {
            FeedbackDelivery::Waiting => *delivery = FeedbackDelivery::Bound(sink),
            FeedbackDelivery::Pending(_) => {
                let FeedbackDelivery::Pending(outcome) =
                    std::mem::replace(&mut *delivery, FeedbackDelivery::Closed)
                else {
                    unreachable!()
                };
                drop(delivery);
                self.send_feedback(sink, outcome);
            }
            FeedbackDelivery::Bound(_) | FeedbackDelivery::Closed => {}
        }
    }

    pub fn clear_coordinator_feedback_sink(&self) {
        *self
            .feedback
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = FeedbackDelivery::Closed;
    }

    pub const fn policy(&self) -> &BackendInstallPolicy {
        self.policy
            .as_ref()
            .expect("only an installed producer binding can request a contribution budget")
    }

    pub const fn channel(&self) -> &BackendChannelInstall {
        &self.channel
    }

    /// Opens one authorized producer binding/instance. Binding and
    /// expected instance authority both come from the sealed channel install.
    pub fn open_producer(
        self: &Arc<Self>,
        task_key: UniqueId,
        request: RuntimeFilterProducerOpenRequest,
    ) -> Result<RuntimeFilterBindOutcome<SharedRuntimeFilterProducer>, RuntimeFilterContractViolation>
    {
        let binding_id = request.contract().binding_id();
        self.register_producer(binding_id, task_key, request)?;
        self.prepare_delivery(|| {
            let producer: SharedRuntimeFilterProducer = Arc::new(WorkerRuntimeFilterProducer {
                session: Arc::clone(self),
                binding_id,
                task_key,
            });
            Ok(RuntimeFilterBindOutcome::Bound(producer))
        })
    }

    /// Resolves an installed consumer by its exact Execution binding contract
    /// and fragment instance. The sealed installation authorizes both values;
    /// an unexpected fragment instance is a contract violation, not a
    /// runtime route-unavailable outcome.
    pub fn subscribe(
        &self,
        task_key: UniqueId,
        request: RuntimeFilterSubscriptionRequest,
    ) -> Result<
        RuntimeFilterBindOutcome<RuntimeFilterSubscriptionPin>,
        RuntimeFilterContractViolation,
    > {
        let binding_id = request.contract().binding_id();
        let consumer = self.consumers.get(&binding_id).ok_or_else(|| {
            contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "consumer binding is not installed in this Backend channel session",
            )
        })?;
        if request.contract() != &consumer.contract {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "consumer execution contract does not match the installed Backend binding",
            ));
        }
        let subscription = consumer.subscriptions.subscription_pin(task_key).ok_or_else(|| {
            contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "consumer fragment instance is not authorized by the sealed Backend installation",
            )
        })?;
        Ok(RuntimeFilterBindOutcome::Bound(subscription))
    }

    /// Strictly reduces one canonical Execution contribution. A participant
    /// artifact owner may consume `publication`; this session never turns it
    /// into an artifact bundle itself.
    pub fn submit(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
        sequence: ProducerSequence,
        contribution: RuntimeFilterContribution,
    ) -> Result<WorkerRuntimeFilterSessionSubmission, RuntimeFilterContractViolation> {
        self.require_stream()?;
        let stream = self.open_stream(binding_id, task_key, partition)?;
        // Keep reduction and publication in one ordered critical section.
        // Otherwise two producer threads can reduce v1 then v2 under this
        // mutex but publish them as v2 then v1 after releasing it.
        let mut reduction = self.reduction()?;
        let candidate = self.prepare_delivery(|| {
            reduction
                .prepare(
                    stream,
                    sequence,
                    contribution,
                    self.requires_scope_presence(),
                )
                .map_err(reduction_violation)
        })?;
        let (apply, publication) = reduction.publish(candidate);
        if let Some(snapshot) = publication.as_ref() {
            self.publish_snapshot_to_consumers(snapshot, None)?;
        }
        drop(reduction);
        Ok(WorkerRuntimeFilterSessionSubmission {
            outcome: match apply {
                BackendReductionApply::Applied { .. } => RuntimeFilterSubmitOutcome::Published,
                BackendReductionApply::Duplicate => RuntimeFilterSubmitOutcome::Duplicate,
                BackendReductionApply::Stale => RuntimeFilterSubmitOutcome::Stale,
                BackendReductionApply::SequenceAdvancedEqual => {
                    RuntimeFilterSubmitOutcome::SequenceAdvancedEqual
                }
                BackendReductionApply::StreamAcceptedNoGlobalChange => {
                    RuntimeFilterSubmitOutcome::StreamAcceptedNoGlobalChange
                }
            },
            publication,
        })
    }

    /// Closes one producer partition. The filter completes once every expected
    /// task has opened and closed all of its declared local partitions.
    ///
    /// `terminal` is the number of batches the producer sent. Each sender waits
    /// for one message before sending the next, so a membership partition that
    /// accepted fewer batches has lost them for good. Publishing the remaining
    /// keys would discard matching rows, so the whole filter is abandoned.
    pub fn close_partition(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
        terminal: ProducerSequence,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let install = self.producer_install(binding_id)?;
        self.require_stream()?;
        let binding_closed = {
            let mut binding = self.progress();
            let binding = &mut *binding;
            if binding.terminal.is_some() {
                return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
            }
            let instance = binding.instances.get_mut(&task_key).ok_or_else(|| {
                contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "producer fragment instance has not been opened in this Backend session",
                )
            })?;
            validate_open_partition(instance, partition)?;
            if self.requires_scope_presence() {
                let stream = self.producer_stream(binding_id, task_key, partition);
                let accepted = self.reduction.as_ref().is_some_and(|reduction| {
                    reduction
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .validates_required_presence_close(stream, terminal)
                });
                if !accepted {
                    return Err(contract_violation(
                        RuntimeFilterContractViolationKind::ContractMismatch,
                        "required scope presence closed without its exact contribution extent",
                    ));
                }
            }
            match instance.terminal_partitions.get(&partition) {
                Some(previous) if *previous == terminal => {
                    return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
                }
                Some(_) => {
                    return Err(contract_violation(
                        RuntimeFilterContractViolationKind::ContractMismatch,
                        "producer partition closed with a conflicting terminal sequence",
                    ));
                }
                None => {
                    self.prepare_delivery(|| {
                        instance.terminal_partitions.reserve(1);
                        Ok(())
                    })?;
                    let stream = self.producer_stream(binding_id, task_key, partition);
                    if self.is_missing_batches(&stream, terminal) {
                        binding.terminal = Some(BackendProducerBindingTerminal::Failed);
                        None
                    } else {
                        instance.terminal_partitions.insert(partition, terminal);
                        let closed = install.expected_tasks().iter().all(|expected| {
                            binding
                                .instances
                                .get(expected)
                                .is_some_and(BackendOpenedProducer::is_closed)
                        });
                        if closed {
                            binding.terminal = Some(BackendProducerBindingTerminal::Closed);
                        }
                        Some(closed)
                    }
                }
            }
        };
        match binding_closed {
            None => return self.abandon(UnavailableReason::IncompleteCoverage),
            Some(false) => return Ok(RuntimeFilterSubmitOutcome::AwaitingProducers),
            Some(true) => {}
        }
        match self.channel.execution_contract() {
            RuntimeFilterExecutionContract::Membership(_) => self.complete_membership(),
            RuntimeFilterExecutionContract::Ordered(_) => self.complete_ordered_bound(),
        }
    }

    /// An ordered bound holds without the updates that were lost, and required
    /// scope presence already verified its exact extent.
    fn is_missing_batches(
        &self,
        stream: &BackendProducerStreamIdentity,
        terminal: ProducerSequence,
    ) -> bool {
        matches!(
            self.channel.execution_contract(),
            RuntimeFilterExecutionContract::Membership(_)
        ) && !self.requires_scope_presence()
            && self.reduction.as_ref().is_some_and(|reduction| {
                reduction
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .accepted_batches(stream)
                    != terminal.get()
            })
    }

    fn complete_membership(
        &self,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let exact_empty_membership = self
            .channel
            .coordinator_feedback_publication()
            .is_some_and(WorkerCoordinatorFeedbackPublication::publishes_exact_empty_membership);
        let completed = {
            let mut reduction = self.reduction()?;
            if reduction.bounded_membership_sealed() {
                return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
            }
            let completed = self.prepare_delivery(|| {
                reduction
                    .prepare_bounded_completion(exact_empty_membership)
                    .map_err(reduction_violation)
            })?;
            reduction.publish_bounded_completion();
            completed
        };
        if let Some(completed) = completed {
            return self.publish_completed_membership(completed);
        }
        self.publish_coordinator_feedback(WorkerCoordinatorFeedbackOutcome::ReductionUnavailable);
        self.publish_terminal(LiveTerminal::CompletedWithoutArtifact)?;
        Ok(RuntimeFilterSubmitOutcome::CompletedWithoutArtifact)
    }

    fn complete_ordered_bound(
        &self,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let last = self.prepare_delivery(|| Ok(self.reduction()?.latest_snapshot()))?;
        if let Some(snapshot) = last {
            self.publish_snapshot_to_consumers(&snapshot, Some(LiveTerminal::Completed))?;
            return Ok(RuntimeFilterSubmitOutcome::PendingFinalSnapshot);
        }
        self.publish_terminal(LiveTerminal::CompletedWithoutArtifact)?;
        Ok(RuntimeFilterSubmitOutcome::CompletedWithoutArtifact)
    }

    fn reduction(
        &self,
    ) -> Result<MutexGuard<'_, BackendReductionState>, RuntimeFilterContractViolation> {
        self.reduction
            .as_ref()
            .map(|reduction| reduction.lock().unwrap_or_else(|error| error.into_inner()))
            .ok_or_else(|| {
                contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "consumer-only Backend channel cannot accept a producer contribution",
                )
            })
    }

    fn publish_completed_membership(
        &self,
        completed: BoundedMembershipCompletion,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        if let Some(publication) = self.channel.coordinator_feedback_publication() {
            let required = publication.publishes_required_scope_presence();
            let outcome = self.prepare_delivery(|| {
                let budget = publication.max_encoded_domain_bytes();
                let domain = completed
                    .coordinator
                    .filter(|domain| {
                        !required || matches!(domain, RuntimeFilterFeedbackDomain::Exact(_))
                    })
                    .ok_or(RuntimeFilterFeedbackDomainError::ResourceLimit);
                Ok(coordinator_feedback_outcome(domain, budget))
            })?;
            let exact_receipt = matches!(
                &outcome,
                WorkerCoordinatorFeedbackOutcome::CanonicalDomain(_)
            );
            self.publish_coordinator_feedback(outcome);
            if required {
                // The producer completes with the exact Coordinator receipt. Its
                // install authorizes no artifact consumers or routes.
                return Ok(if exact_receipt {
                    RuntimeFilterSubmitOutcome::Completed
                } else {
                    RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
                });
            }
        }
        if let Some(snapshot) = completed.artifact {
            self.publish_snapshot_to_consumers(&snapshot, Some(LiveTerminal::Completed))?;
            return Ok(RuntimeFilterSubmitOutcome::PendingFinalSnapshot);
        }

        let reason = if completed.artifact_over_limit {
            UnavailableReason::ResourceLimit
        } else {
            UnavailableReason::MaterializationFailed
        };
        self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelUnavailable {
            channel,
            reason,
        });
        for consumer in self.consumers.values() {
            let outcome = if completed.artifact_over_limit
                && consumer.profile.accepts(ArtifactKind::ValueSet)
            {
                SnapshotAcquireOutcome::Unavailable(UnavailableReason::ResourceLimit)
            } else {
                SnapshotAcquireOutcome::Unsupported(
                    novarocks_execution::runtime_filter::ArtifactUnsupportedReason::NoAcceptedRepresentation,
                )
            };
            for route in &consumer.routes {
                if self.owns_outbound_materialization_route(*route) {
                    consumer
                        .subscriptions
                        .publish(*route, outcome.clone(), None)
                        .map_err(subscription_violation)?;
                }
            }
        }
        self.send_outbound_terminal(LiveTerminal::Unavailable(reason))?;
        Ok(RuntimeFilterSubmitOutcome::CompletedWithoutArtifact)
    }

    /// Fails one producer binding and fail-opens its consumers via the typed
    /// Execution unavailable outcome. No evaluator effect is made. An expected
    /// task may fail before it opened a partition or sent a batch.
    pub fn fail(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        reason: RuntimeFilterProducerFailure,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let install = self.producer_install(binding_id)?;
        if !install.expected_tasks().contains(&task_key) {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "producer fragment instance is not authorized by the Backend installation",
            ));
        }
        if self.channel.membership_collection().is_some() {
            let mut tasks = self
                .membership_tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !tasks.remember(task_key, Err(reason))? {
                return Ok(RuntimeFilterSubmitOutcome::Duplicate);
            }
            tasks.sealed = true;
        }
        {
            let mut binding = self.progress();
            if binding.terminal.is_some() {
                return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
            }
            binding.terminal = Some(BackendProducerBindingTerminal::Failed);
        }
        self.release_partial_memberships();
        self.abandon(UnavailableReason::ProducerFailed)
    }

    /// Announces that this filter will never have a complete result. The
    /// aggregator is the only source for its remote consumers, so it tells them
    /// too. A direct sender stays silent because another participant may still
    /// send them a complete copy.
    fn abandon(
        &self,
        reason: UnavailableReason,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelUnavailable {
            channel,
            reason,
        });
        self.publish_coordinator_feedback(WorkerCoordinatorFeedbackOutcome::ProducerUnavailable);
        for consumer in self.consumers.values() {
            for route in &consumer.routes {
                consumer
                    .subscriptions
                    .publish(*route, SnapshotAcquireOutcome::Unavailable(reason), None)
                    .map_err(subscription_violation)?;
            }
        }
        self.send_terminal_to_groups(LiveTerminal::Unavailable(reason), |group| {
            group.owner() == BackendMaterializationOwner::Aggregator
        })?;
        Ok(RuntimeFilterSubmitOutcome::CompletedWithoutArtifact)
    }

    /// Injects an immutable artifact-owner result for its authorized consumer
    /// route. It accepts neither Arrow values nor row/scan evaluator facts.
    pub fn publish_materialized(
        &self,
        binding_id: RuntimeFilterBindingId,
        route_edge_id: BackendRouteEdgeId,
        outcome: SnapshotAcquireOutcome,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let consumer = self
            .consumers
            .get(&binding_id)
            .filter(|consumer| consumer.routes.contains(&route_edge_id))
            .ok_or_else(|| {
                contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "materialized artifact route is not installed in this Backend session",
                )
            })?;
        self.check_publication()?;
        consumer
            .subscriptions
            .publish(route_edge_id, outcome.clone(), terminal)
            .map_err(subscription_violation)?;
        match &outcome {
            SnapshotAcquireOutcome::Published(snapshot) => {
                let version = snapshot.logical_version();
                self.record_channel_event(|channel| {
                    WorkerRuntimeFilterEvent::LogicalVersionPublished { channel, version }
                });
                if terminal == Some(LiveTerminal::Completed) {
                    self.record_channel_event(|channel| {
                        WorkerRuntimeFilterEvent::ChannelCompleted { channel, version }
                    });
                }
            }
            SnapshotAcquireOutcome::Unavailable(reason) => {
                let reason = *reason;
                self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelUnavailable {
                    channel,
                    reason,
                });
            }
            SnapshotAcquireOutcome::Cancelled => self.record_channel_event(|channel| {
                WorkerRuntimeFilterEvent::ChannelCancelled { channel }
            }),
            SnapshotAcquireOutcome::Unsupported(_) | SnapshotAcquireOutcome::TimedOut => {}
        }
        Ok(())
    }

    /// Materialize a reduced semantic snapshot into each accepted Backend
    /// profile and publish only an immutable Execution snapshot or a typed
    /// fail-open outcome. No Arrow batch or scan fact crosses this boundary.
    fn publish_snapshot_to_consumers(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let logical_version = snapshot.logical_version();
        self.record_channel_event(
            |channel| WorkerRuntimeFilterEvent::LogicalVersionPublished {
                channel,
                version: logical_version,
            },
        );
        for consumer in self.consumers.values() {
            let outcome = self.prepare_delivery(|| Ok(match (snapshot.domain(), consumer.contract.contract()) {
                (
                    BackendReducedLogicalDomain::Membership(domain),
                    RuntimeFilterExecutionContract::Membership(schema),
                ) => match worker_runtime_filter::materializer::materialize_membership(
                    snapshot.channel_id().get(),
                    domain,
                    schema,
                    logical_version,
                    &consumer.profile,
                    worker_runtime_filter::materializer::MaterializationAdmission::new(
                        self.channel.max_artifact_bytes(),
                    ),
                ) {
                    worker_runtime_filter::materializer::MaterializationOutcome::Published(bundle) => {
                        match worker_runtime_filter::artifact_query::WorkerMembershipQuery::membership_typed(&bundle, schema) {
                            Ok(query) => SnapshotAcquireOutcome::Published(Arc::new(
                                RuntimeFilterSnapshot::new(
                                    consumer.contract.binding_id(),
                                    logical_version,
                                    schema.digest(),
                                    novarocks_execution::runtime_filter::RuntimeFilterQuery::Membership(Arc::new(query)),
                                ),
                            )),
                            Err(error) => artifact_query_failure(error)?,
                        }
                    }
                    worker_runtime_filter::materializer::MaterializationOutcome::Unsupported(_) => {
                        SnapshotAcquireOutcome::Unsupported(
                            novarocks_execution::runtime_filter::ArtifactUnsupportedReason::NoAcceptedRepresentation,
                        )
                    }
                    worker_runtime_filter::materializer::MaterializationOutcome::Unavailable(reason) => {
                        SnapshotAcquireOutcome::Unavailable(materialization_unavailable_reason(reason))
                    }
                },
                (
                    BackendReducedLogicalDomain::OrderedBound(bound),
                    RuntimeFilterExecutionContract::Ordered(order),
                ) => match worker_runtime_filter::materializer::range::materialize_range(
                    snapshot.channel_id().get(),
                    order,
                    bound,
                    logical_version,
                    &consumer.profile,
                    &worker_runtime_filter::materializer::MaterializationAdmission::new(
                        self.channel.max_artifact_bytes(),
                    ),
                ) {
                    Ok(bundle) => match worker_runtime_filter::artifact_query::WorkerOrderedQuery::ordered(
                        &bundle,
                        order,
                    ) {
                        Ok(query) => SnapshotAcquireOutcome::Published(Arc::new(
                            RuntimeFilterSnapshot::new(
                                consumer.contract.binding_id(),
                                logical_version,
                                order.digest(),
                                novarocks_execution::runtime_filter::RuntimeFilterQuery::Ordered(Arc::new(query)),
                            ),
                        )),
                        Err(error) => artifact_query_failure(error)?,
                    },
                    Err(_) => SnapshotAcquireOutcome::Unavailable(
                        UnavailableReason::MaterializationFailed,
                    ),
                },
                _ => SnapshotAcquireOutcome::Unavailable(UnavailableReason::MaterializationFailed),
            }))?;
            for route in &consumer.routes {
                if !self.owns_outbound_materialization_route(*route) {
                    continue;
                }
                consumer
                    .subscriptions
                    .publish(*route, outcome.clone(), terminal)
                    .map_err(subscription_violation)?;
                if self.owns_outbound_materialization_route(*route) {
                    self.events
                        .record(WorkerRuntimeFilterEvent::LoopbackDelivered {
                            channel: BackendChannelIdentity::new(
                                self.participant,
                                consumer.contract.binding_id(),
                                self.channel.channel_id(),
                            ),
                            consumer_binding_id: consumer.contract.binding_id(),
                            route_edge_id: *route,
                            version: logical_version,
                        });
                }
            }
        }
        if terminal == Some(LiveTerminal::Completed) {
            self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelCompleted {
                channel,
                version: logical_version,
            });
        }
        self.send_outbound_snapshot(snapshot, terminal)?;
        Ok(())
    }

    fn publish_terminal(
        &self,
        terminal: LiveTerminal,
    ) -> Result<(), RuntimeFilterContractViolation> {
        if matches!(
            terminal,
            LiveTerminal::Completed | LiveTerminal::CompletedWithoutArtifact
        ) {
            self.check_publication()?;
        }
        match terminal {
            LiveTerminal::CompletedWithoutArtifact => {
                self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelUnavailable {
                    channel,
                    reason: UnavailableReason::IncompleteCoverage,
                })
            }
            LiveTerminal::Unavailable(reason) => self.record_channel_event(|channel| {
                WorkerRuntimeFilterEvent::ChannelUnavailable { channel, reason }
            }),
            LiveTerminal::Cancelled => self.record_channel_event(|channel| {
                WorkerRuntimeFilterEvent::ChannelCancelled { channel }
            }),
            LiveTerminal::Completed => {}
        }
        for consumer in self.consumers.values() {
            for route in &consumer.routes {
                if !self.owns_outbound_materialization_route(*route) {
                    continue;
                }
                consumer
                    .subscriptions
                    .publish_terminal(*route, terminal)
                    .map_err(subscription_violation)?;
            }
        }
        self.send_outbound_terminal(terminal)?;
        Ok(())
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn record_cancelled_if_open(&self) {
        self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelCancelled { channel });
    }

    fn record_channel_event(
        &self,
        event: impl Fn(BackendChannelIdentity) -> WorkerRuntimeFilterEvent,
    ) {
        for binding_id in self.channel.binding_ids() {
            self.events.record(event(BackendChannelIdentity::new(
                self.participant,
                binding_id,
                self.channel.channel_id(),
            )));
        }
    }

    fn owns_outbound_materialization_route(&self, route: BackendRouteEdgeId) -> bool {
        self.channel
            .outbound_materialization_groups()
            .values()
            .any(|group| group.route_edge_ids().contains(&route))
    }

    fn requires_scope_presence(&self) -> bool {
        self.channel
            .coordinator_feedback_publication()
            .is_some_and(WorkerCoordinatorFeedbackPublication::publishes_required_scope_presence)
    }

    fn publish_coordinator_feedback(&self, outcome: WorkerCoordinatorFeedbackOutcome) {
        if self.channel.coordinator_feedback_publication().is_none() {
            return;
        }
        let mut delivery = self
            .feedback
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match &*delivery {
            FeedbackDelivery::Waiting => *delivery = FeedbackDelivery::Pending(outcome),
            FeedbackDelivery::Bound(sink) => {
                let sink = sink.clone();
                *delivery = FeedbackDelivery::Closed;
                drop(delivery);
                self.send_feedback(sink, outcome);
            }
            FeedbackDelivery::Pending(_) | FeedbackDelivery::Closed => {}
        }
    }

    fn send_feedback(
        &self,
        sink: Weak<dyn WorkerCoordinatorFeedbackSink>,
        outcome: WorkerCoordinatorFeedbackOutcome,
    ) {
        if let Some(sink) = sink.upgrade() {
            sink.try_publish(
                self.channel.channel_id(),
                self.participant.deployment_epoch(),
                self.channel
                    .coordinator_feedback_publication()
                    .expect("feedback selected for publication"),
                outcome,
            );
        }
    }

    fn send_outbound_snapshot(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let Some(sink) = self
            .filter_delivery_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        else {
            return Ok(());
        };
        let logical_version = snapshot.logical_version();
        for group in self.channel.outbound_materialization_groups().values() {
            let delivery = self.prepare_delivery(|| {
            let frame = match (snapshot.domain(), self.channel.execution_contract()) {
                (
                    BackendReducedLogicalDomain::Membership(domain),
                    RuntimeFilterExecutionContract::Membership(schema),
                ) => match worker_runtime_filter::materializer::materialize_membership(
                    snapshot.channel_id().get(),
                    domain,
                    schema,
                    logical_version,
                    group.profile(),
                    worker_runtime_filter::materializer::MaterializationAdmission::new(
                        self.channel.max_artifact_bytes(),
                    ),
                ) {
                    worker_runtime_filter::materializer::MaterializationOutcome::Published(bundle) => {
                        worker_runtime_filter::codec::artifact::encode_artifact_bundle(
                            &bundle,
                            worker_runtime_filter::codec::artifact::ArtifactDecodeExpectation {
                                profile: group.profile(),
                                schema,
                                order_contract: None,
                            },
                            worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                                self.channel.max_artifact_bytes(),
                            )
                            .map_err(|error| materialization_violation(error.to_string()))?,
                        )
                        .map_err(|error| materialization_violation(error.to_string()))?
                    }
                    worker_runtime_filter::materializer::MaterializationOutcome::Unsupported(_) => {
                        worker_runtime_filter::codec::artifact::encode_unavailable(
                            UnavailableReason::MaterializationFailed,
                            group.profile(),
                            worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                                self.channel.max_artifact_bytes(),
                            )
                            .map_err(|error| materialization_violation(error.to_string()))?,
                        )
                        .map_err(|error| materialization_violation(error.to_string()))?
                    }
                    worker_runtime_filter::materializer::MaterializationOutcome::Unavailable(reason) => {
                        worker_runtime_filter::codec::artifact::encode_unavailable(
                            materialization_unavailable_reason(reason),
                            group.profile(),
                            worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                                self.channel.max_artifact_bytes(),
                            )
                            .map_err(|error| materialization_violation(error.to_string()))?,
                        )
                        .map_err(|error| materialization_violation(error.to_string()))?
                    }
                },
                (
                    BackendReducedLogicalDomain::OrderedBound(bound),
                    RuntimeFilterExecutionContract::Ordered(order),
                ) => match worker_runtime_filter::materializer::range::materialize_range(
                    snapshot.channel_id().get(),
                    order,
                    bound,
                    logical_version,
                    group.profile(),
                    &worker_runtime_filter::materializer::MaterializationAdmission::new(
                        self.channel.max_artifact_bytes(),
                    ),
                ) {
                    Ok(bundle) => {
                        let placeholder = placeholder_membership_schema()?;
                        worker_runtime_filter::codec::artifact::encode_artifact_bundle(
                            &bundle,
                            worker_runtime_filter::codec::artifact::ArtifactDecodeExpectation {
                                profile: group.profile(),
                                schema: &placeholder,
                                order_contract: Some(order),
                            },
                            worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                                self.channel.max_artifact_bytes(),
                            )
                            .map_err(|error| materialization_violation(error.to_string()))?,
                        )
                        .map_err(|error| materialization_violation(error.to_string()))?
                    }
                    Err(_) => worker_runtime_filter::codec::artifact::encode_unavailable(
                        UnavailableReason::MaterializationFailed,
                        group.profile(),
                        worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                            self.channel.max_artifact_bytes(),
                        )
                        .map_err(|error| materialization_violation(error.to_string()))?,
                    )
                    .map_err(|error| materialization_violation(error.to_string()))?,
                },
                _ => worker_runtime_filter::codec::artifact::encode_unavailable(
                    UnavailableReason::MaterializationFailed,
                    group.profile(),
                    worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                        self.channel.max_artifact_bytes(),
                    )
                    .map_err(|error| materialization_violation(error.to_string()))?,
                )
                .map_err(|error| materialization_violation(error.to_string()))?,
            };
            let is_artifact_bundle = frame.payload().get(6) == Some(&1);
            let kind = if is_artifact_bundle && terminal == Some(LiveTerminal::Completed) {
                super::BackendEnvelopeKind::FinalArtifact
            } else if is_artifact_bundle {
                super::BackendEnvelopeKind::Artifact
            } else {
                super::BackendEnvelopeKind::Unavailable
            };
            Ok(BackendMaterializedDelivery::new(
                snapshot.channel_id(),
                group.route_edge_ids().iter().copied().collect::<Vec<_>>(),
                kind,
                *frame.profile_digest(),
                Arc::<[u8]>::from(frame.payload()),
            ))
            })?;
            if delivery.kind() == super::BackendEnvelopeKind::Unavailable
                && self.is_broadcast_membership()
            {
                // This group may still receive another replica's complete artifact.
                continue;
            }
            sink.send(delivery)?;
        }
        Ok(())
    }

    fn is_broadcast_membership(&self) -> bool {
        self.channel
            .membership_collection()
            .is_some_and(|policy| policy.broadcast)
    }

    fn send_outbound_terminal(
        &self,
        terminal: LiveTerminal,
    ) -> Result<(), RuntimeFilterContractViolation> {
        self.send_terminal_to_groups(terminal, |_| true)
    }

    fn send_terminal_to_groups(
        &self,
        terminal: LiveTerminal,
        notifies: impl Fn(&BackendOutboundMaterializationGroup) -> bool,
    ) -> Result<(), RuntimeFilterContractViolation> {
        if self.is_broadcast_membership()
            || !matches!(
                terminal,
                LiveTerminal::CompletedWithoutArtifact | LiveTerminal::Unavailable(_)
            )
        {
            return Ok(());
        }
        let Some(sink) = self
            .filter_delivery_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        else {
            return Ok(());
        };
        for group in self
            .channel
            .outbound_materialization_groups()
            .values()
            .filter(|group| notifies(group))
        {
            let delivery = self.prepare_delivery(|| {
                let (kind, digest, payload) = if let LiveTerminal::Unavailable(reason) = terminal {
                    let reason = if group.profile().accepts(ArtifactKind::ValueSet) {
                        reason
                    } else {
                        UnavailableReason::MaterializationFailed
                    };
                    let limit = worker_runtime_filter::codec::artifact::max_encoded_len_for_artifact_budget(
                        self.channel.max_artifact_bytes(),
                    )
                    .map_err(|error| materialization_violation(error.to_string()))?;
                    let frame = worker_runtime_filter::codec::artifact::encode_unavailable(
                        reason,
                        group.profile(),
                        limit,
                    )
                    .map_err(|error| materialization_violation(error.to_string()))?;
                    (
                        super::BackendEnvelopeKind::Unavailable,
                        *frame.profile_digest(),
                        Arc::<[u8]>::from(frame.payload()),
                    )
                } else {
                    (
                        super::BackendEnvelopeKind::CompletedWithoutArtifact,
                        group.profile().id().bytes(),
                        Arc::<[u8]>::from([]),
                    )
                };
                Ok(BackendMaterializedDelivery::new(
                    self.channel.channel_id(),
                    group.route_edge_ids().iter().copied().collect::<Vec<_>>(),
                    kind,
                    digest,
                    payload,
                ))
            })?;
            sink.send(delivery)?;
        }
        Ok(())
    }

    pub(crate) fn register_producer(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        request: RuntimeFilterProducerOpenRequest,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let install = self.producer_install(binding_id)?;
        if request.contract() != install.contract() {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "producer execution contract does not match the installed Backend binding",
            ));
        }
        if request.local_partition_count() == 0 {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::InvalidPartitionCount,
                "producer requires a non-zero local partition count",
            ));
        }
        if request.local_partition_count() > MAX_RUNTIME_FILTER_PRODUCER_PARTITIONS_PER_INSTANCE {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::InvalidPartitionCount,
                "producer local partition count exceeds the Backend observation bound",
            ));
        }
        if !install.expected_tasks().contains(&task_key) {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "producer fragment instance is not authorized by the Backend installation",
            ));
        }
        let mut binding = self.progress();
        if binding.terminal.is_some() {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::SessionClosed,
                "producer binding is already terminal",
            ));
        }
        if let Some(existing) = binding.instances.get(&task_key) {
            if existing.partition_count == request.local_partition_count() {
                return Ok(());
            }
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "producer instance was reopened with a different local partition count",
            ));
        }
        self.prepare_delivery(|| {
            binding.instances.reserve(1);
            Ok(())
        })?;
        binding.instances.insert(
            task_key,
            BackendOpenedProducer::new(request.local_partition_count()),
        );
        Ok(())
    }

    fn open_stream(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
    ) -> Result<BackendProducerStreamIdentity, RuntimeFilterContractViolation> {
        self.producer_install(binding_id)?;
        let binding = self.progress();
        if binding.terminal.is_some() {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::SessionClosed,
                "producer binding is already terminal",
            ));
        }
        let instance = binding.instances.get(&task_key).ok_or_else(|| {
            contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "producer fragment instance has not been opened in this Backend session",
            )
        })?;
        validate_open_partition(instance, partition)?;
        if self.requires_scope_presence() && instance.terminal_partitions.contains_key(&partition) {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::SessionClosed,
                "required scope presence partition is already closed",
            ));
        }
        Ok(self.producer_stream(binding_id, task_key, partition))
    }

    fn producer_stream(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
    ) -> BackendProducerStreamIdentity {
        BackendProducerStreamIdentity::new(
            BackendChannelIdentity::new(self.participant, binding_id, self.channel.channel_id()),
            task_key,
            partition,
        )
    }

    fn require_stream(&self) -> Result<(), RuntimeFilterContractViolation> {
        if self.channel.membership_collection().is_some() {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::RoleMismatch,
                "join membership requires a complete partition result",
            ));
        }
        Ok(())
    }

    fn producer_install(
        &self,
        binding_id: RuntimeFilterBindingId,
    ) -> Result<&BackendProducerInstall, RuntimeFilterContractViolation> {
        self.channel
            .producer()
            .filter(|producer| producer.contract().binding_id() == binding_id)
            .ok_or_else(|| {
                contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "producer binding is not installed in this Backend channel session",
                )
            })
    }

    fn progress(&self) -> MutexGuard<'_, BackendProducerBindingProgress> {
        self.producer_progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
}

struct WorkerRuntimeFilterProducer {
    session: Arc<WorkerRuntimeFilterSession>,
    binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
}

impl RuntimeFilterProducer for WorkerRuntimeFilterProducer {
    fn membership_limits(&self) -> Option<MembershipLimits> {
        self.session.membership_limits()
    }

    fn finish_membership(
        &self,
        partition: PartitionId,
        members: MembershipCollector,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        self.session
            .finish_partition(self.binding_id, self.task_key, partition, members)
    }

    fn max_contribution_bytes(&self) -> usize {
        self.session.policy().max_contribution_bytes()
    }

    fn submit(
        &self,
        partition: PartitionId,
        sequence: ProducerSequence,
        contribution: RuntimeFilterContribution,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        self.session
            .submit(
                self.binding_id,
                self.task_key,
                partition,
                sequence,
                contribution,
            )
            .map(|submission| submission.outcome())
    }

    fn close_partition(
        &self,
        partition: PartitionId,
        terminal: ProducerSequence,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        self.session
            .close_partition(self.binding_id, self.task_key, partition, terminal)
    }

    fn fail(
        &self,
        reason: RuntimeFilterProducerFailure,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        self.session
            .fail_open_task(self.binding_id, self.task_key, reason)
    }
}

fn validate_producer_shape(
    channel: &BackendChannelInstall,
    producer: &BackendProducerInstall,
) -> Result<(), WorkerRuntimeFilterSessionError> {
    if producer.contract().channel_id() != channel.channel_id()
        || producer.contract().contract() != channel.execution_contract()
    {
        return Err(WorkerRuntimeFilterSessionError::ProducerShapeMismatch);
    }
    Ok(())
}

fn validate_consumer_shape(
    channel: &BackendChannelInstall,
    consumer: &BackendConsumerInstall,
) -> Result<(), WorkerRuntimeFilterSessionError> {
    if consumer.contract().channel_id() != channel.channel_id()
        || consumer.contract().contract() != channel.execution_contract()
    {
        return Err(WorkerRuntimeFilterSessionError::ConsumerContractMismatch);
    }
    Ok(())
}

fn validate_open_partition(
    producer: &BackendOpenedProducer,
    partition: PartitionId,
) -> Result<(), RuntimeFilterContractViolation> {
    if !producer.contains_partition(partition) {
        return Err(contract_violation(
            RuntimeFilterContractViolationKind::InvalidPartitionCount,
            "producer partition is outside its opened local partition count",
        ));
    }
    if producer.terminal_partitions.contains_key(&partition) {
        return Err(contract_violation(
            RuntimeFilterContractViolationKind::SessionClosed,
            "producer partition is already terminal",
        ));
    }
    Ok(())
}

fn coordinator_feedback_outcome(
    projection: Result<RuntimeFilterFeedbackDomain, RuntimeFilterFeedbackDomainError>,
    budget: usize,
) -> WorkerCoordinatorFeedbackOutcome {
    match projection.and_then(|domain| domain.encode(budget)) {
        Ok(encoded) => WorkerCoordinatorFeedbackOutcome::CanonicalDomain(Arc::from(encoded)),
        Err(RuntimeFilterFeedbackDomainError::ResourceLimit) => {
            WorkerCoordinatorFeedbackOutcome::DomainBudget
        }
        Err(_) => WorkerCoordinatorFeedbackOutcome::TypeUnsupported,
    }
}

fn reduction_violation(error: BackendReductionStateError) -> RuntimeFilterContractViolation {
    let kind = match &error {
        BackendReductionStateError::Install(BackendInstallPolicyError::ContributionTooLarge)
        | BackendReductionStateError::Reducer(super::ReducerError::SizeOverflow) => {
            RuntimeFilterContractViolationKind::ResourceLimit
        }
        _ => RuntimeFilterContractViolationKind::ContractMismatch,
    };
    contract_violation(
        kind,
        format!("Backend reduction rejected the Execution contribution: {error:?}"),
    )
}

fn subscription_violation(error: BackendSubscriptionError) -> RuntimeFilterContractViolation {
    contract_violation(
        RuntimeFilterContractViolationKind::UnauthorizedBinding,
        format!("Backend subscription publication was not installed: {error:?}"),
    )
}

fn materialization_violation(detail: impl Into<Arc<str>>) -> RuntimeFilterContractViolation {
    contract_violation(
        RuntimeFilterContractViolationKind::ContractMismatch,
        format!(
            "Backend materialization could not encode an outbound artifact: {}",
            detail.into()
        ),
    )
}

fn materialization_unavailable_reason(
    reason: worker_runtime_filter::materializer::MaterializationUnavailable,
) -> UnavailableReason {
    match reason {
        worker_runtime_filter::materializer::MaterializationUnavailable::ResourceLimit => {
            UnavailableReason::ResourceLimit
        }
        worker_runtime_filter::materializer::MaterializationUnavailable::MaterializationFailed => {
            UnavailableReason::MaterializationFailed
        }
    }
}

fn artifact_query_failure(
    error: novarocks_execution::runtime_filter::RuntimeFilterArtifactQueryError,
) -> Result<SnapshotAcquireOutcome, RuntimeFilterContractViolation> {
    use novarocks_execution::runtime_filter::RuntimeFilterArtifactQueryError;
    match error {
        RuntimeFilterArtifactQueryError::Unsupported => Ok(SnapshotAcquireOutcome::Unsupported(
            novarocks_execution::runtime_filter::ArtifactUnsupportedReason::NoAcceptedRepresentation,
        )),
        RuntimeFilterArtifactQueryError::ResourceUnavailable => Ok(SnapshotAcquireOutcome::Unavailable(
            UnavailableReason::ResourceLimit,
        )),
        RuntimeFilterArtifactQueryError::ContractViolation => Err(contract_violation(
            RuntimeFilterContractViolationKind::ContractMismatch,
            "materialized runtime-filter artifact query violates the frozen consumer contract",
        )),
    }
}

fn placeholder_membership_schema() -> Result<
    novarocks_execution::runtime_filter::RuntimeFilterMembershipSchema,
    RuntimeFilterContractViolation,
> {
    novarocks_execution::runtime_filter::RuntimeFilterMembershipSchema::new(
        &DataType::Int8,
        novarocks_execution::runtime_filter::RuntimeFilterNullSemantics::NeverMatches,
    )
    .map_err(|error| materialization_violation(error.to_string()))
}

fn contract_violation(
    kind: RuntimeFilterContractViolationKind,
    detail: impl Into<Arc<str>>,
) -> RuntimeFilterContractViolation {
    RuntimeFilterContractViolation::new(kind, detail)
}

#[cfg(test)]
mod tests;
