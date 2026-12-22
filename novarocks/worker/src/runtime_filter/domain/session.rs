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
//! lifetime, coverage fences, materialization, and subscription fan-out.  It
//! never evaluates Arrow rows or scan facts.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::runtime_filter::participant::RuntimeFilterMemoryDelivery;
use crate::{
    runtime_filter as worker_runtime_filter,
    runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile},
};
use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    LiveTerminal, LogicalVersion, PartitionId, ProducerSequence, RuntimeFilterBindOutcome,
    RuntimeFilterBindingId, RuntimeFilterConsumerContract, RuntimeFilterContractViolation,
    RuntimeFilterContractViolationKind, RuntimeFilterContribution, RuntimeFilterExecutionContract,
    RuntimeFilterProducer, RuntimeFilterProducerFailure, RuntimeFilterProducerKind,
    RuntimeFilterProducerOpenRequest, RuntimeFilterSnapshot, RuntimeFilterSubmitOutcome,
    RuntimeFilterSubscriptionPin, RuntimeFilterSubscriptionRequest, SharedRuntimeFilterProducer,
    SnapshotAcquireOutcome, UnavailableReason,
    feedback_domain::{RuntimeFilterFeedbackDomain, RuntimeFilterFeedbackDomainError},
};

use super::reduction_state::{BoundedMembershipCompletion, BoundedMembershipLimits};
use super::{
    BackendChannelIdentity, BackendChannelInstall, BackendConsumerInstall, BackendCoverageProgress,
    BackendCoverageState, BackendInstallPolicy, BackendInstallPolicyError,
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

/// Participant-private physical fanout. It deliberately receives only an
/// encoded artifact frame and cannot observe reducer or evaluator state.
pub trait BackendMaterializedDeliverySink: Send + Sync {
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
    partition_count: u32,
    terminal_partitions: HashMap<PartitionId, ProducerSequence>,
}

impl BackendOpenedProducer {
    fn new(partition_count: u32) -> Self {
        Self {
            partition_count,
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

/// A channel-wide Backend session.  A single strict reduction state is shared
/// by every installed producer binding only after construction verifies they
/// have identical Execution semantics and contribution budget.
pub struct WorkerRuntimeFilterSession {
    // A participant that only consumes a remotely materialized artifact has
    // no local producer/reducer authority. Its subscription state remains a
    // first-class installed session, but every producer-side field is absent.
    policy: Option<BackendInstallPolicy>,
    participant: BackendParticipantIdentity,
    channel: BackendChannelInstall,
    producers: BTreeMap<RuntimeFilterBindingId, BackendProducerInstall>,
    producer_progress: Mutex<HashMap<RuntimeFilterBindingId, BackendProducerBindingProgress>>,
    consumers: BTreeMap<RuntimeFilterBindingId, BackendInstalledConsumer>,
    reduction: Option<Mutex<BackendReductionState>>,
    availability: Option<Mutex<BackendCoverageState>>,
    terminal: Option<Mutex<BackendCoverageState>>,
    materialized_delivery_sink: Mutex<Option<Arc<dyn BackendMaterializedDeliverySink>>>,
    coordinator_feedback_sink: Mutex<Option<Weak<dyn WorkerCoordinatorFeedbackSink>>>,
    coordinator_feedback_published: AtomicBool,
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
        let first = channel.producers().values().next();
        let (policy, reduction, availability, terminal) = if let Some(first) = first {
            validate_producer_shape(&channel, first, first)?;
            for producer in channel.producers().values() {
                validate_producer_shape(&channel, first, producer)?;
            }
            let policy = BackendInstallPolicy::new(
                participant,
                first.contract().clone(),
                channel.availability_coverage().clone(),
                first.max_contribution_bytes(),
            )
            .map_err(WorkerRuntimeFilterSessionError::InstallPolicy)?;
            let mut reduction = BackendReductionState::new(policy.clone())
                .map_err(WorkerRuntimeFilterSessionError::Reduction)?;
            if channel.lifecycle() == super::BackendChannelLifecycle::CompleteOnce
                && first.contract().kind() == RuntimeFilterProducerKind::Membership
            {
                let accepts = |kind| {
                    channel
                        .outbound_materialization_groups()
                        .values()
                        .any(|group| group.profile().accepts(kind))
                };
                reduction
                    .enable_bounded_membership(BoundedMembershipLimits {
                        artifact_budget: accepts(ArtifactKind::ValueSet)
                            .then_some(channel.max_artifact_bytes()),
                        accepts_empty_artifact: accepts(ArtifactKind::EmptyDomain),
                        coordinator_budget: channel
                            .coordinator_feedback_publication()
                            .map(WorkerCoordinatorFeedbackPublication::max_encoded_domain_bytes),
                    })
                    .map_err(WorkerRuntimeFilterSessionError::Reduction)?;
            }
            let availability = BackendCoverageState::new(channel.availability_coverage())
                .expect("BackendChannelInstall has validated coverage");
            let terminal = BackendCoverageState::new(channel.terminal_coverage())
                .expect("BackendChannelInstall has validated coverage");
            (
                Some(policy),
                Some(Mutex::new(reduction)),
                Some(Mutex::new(availability)),
                Some(Mutex::new(terminal)),
            )
        } else {
            (None, None, None, None)
        };

        let mut consumers = BTreeMap::new();
        for (binding_id, consumer) in channel.consumers() {
            if let Some(first) = first {
                validate_consumer_shape(&channel, first, consumer)?;
            } else {
                validate_consumer_only_shape(&channel, consumer)?;
            }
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

        for binding_id in channel.producers().keys().chain(channel.consumers().keys()) {
            events.record(WorkerRuntimeFilterEvent::ChannelPlanned {
                channel: BackendChannelIdentity::new(
                    participant,
                    *binding_id,
                    channel.channel_id(),
                ),
            });
        }

        Ok(Self {
            policy,
            participant,
            producers: channel.producers().clone(),
            channel,
            producer_progress: Mutex::new(HashMap::new()),
            consumers,
            reduction,
            availability,
            terminal,
            materialized_delivery_sink: Mutex::new(None),
            coordinator_feedback_sink: Mutex::new(None),
            coordinator_feedback_published: AtomicBool::new(false),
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

    pub fn set_materialized_delivery_sink(&self, sink: Arc<dyn BackendMaterializedDeliverySink>) {
        *self
            .materialized_delivery_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(sink);
    }

    pub fn set_coordinator_feedback_sink(&self, sink: Weak<dyn WorkerCoordinatorFeedbackSink>) {
        *self
            .coordinator_feedback_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(sink);
    }

    pub fn clear_coordinator_feedback_sink(&self) {
        *self
            .coordinator_feedback_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = None;
    }

    pub const fn policy(&self) -> &BackendInstallPolicy {
        self.policy
            .as_ref()
            .expect("only an installed producer binding can request a contribution budget")
    }

    pub const fn channel(&self) -> &BackendChannelInstall {
        &self.channel
    }

    pub fn availability_progress(&self) -> BackendCoverageProgress {
        self.availability
            .as_ref()
            .map_or(BackendCoverageProgress::Satisfied, |availability| {
                availability
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .progress(self.channel.availability_coverage())
            })
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn terminal_progress(&self) -> BackendCoverageProgress {
        self.terminal
            .as_ref()
            .map_or(BackendCoverageProgress::Satisfied, |terminal| {
                terminal
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .progress(self.channel.terminal_coverage())
            })
    }

    /// Opens one authorized producer binding/instance. Binding, witness, and
    /// expected instance authority all come from the sealed channel install.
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
        let stream = self.open_stream(binding_id, task_key, partition)?;
        let reduction = self.reduction.as_ref().ok_or_else(|| {
            contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "consumer-only Backend channel cannot accept a producer contribution",
            )
        })?;
        // Keep reduction and publication in one ordered critical section.
        // Otherwise two producer threads can reduce v1 then v2 under this
        // mutex but publish them as v2 then v1 after releasing it.
        let mut reduction = reduction.lock().unwrap_or_else(|error| error.into_inner());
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
        if let Some(snapshot) = publication.as_ref()
            && self.channel.lifecycle() == super::BackendChannelLifecycle::MonotonicUpdates
        {
            self.publish_reduced_snapshot(snapshot, None)?;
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

    /// Closes one producer partition. Its witness is marked satisfied only
    /// when every expected fragment instance for that same producer binding
    /// has opened and closed every declared local partition.
    pub fn close_partition(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
        terminal: ProducerSequence,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let install = self.producer_install(binding_id)?;
        let binding_closed = {
            let mut progress = self
                .producer_progress
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let binding = progress.get_mut(&binding_id).ok_or_else(|| {
                contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "producer binding has not been opened in this Backend session",
                )
            })?;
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
                    closed
                }
            }
        };
        if !binding_closed {
            return Ok(RuntimeFilterSubmitOutcome::CoverageStillPossible);
        }
        self.mark_satisfied(install.coverage_witness());
        Ok(match self.availability_progress() {
            BackendCoverageProgress::Satisfied => {
                let exact_empty_membership = self
                    .channel
                    .coordinator_feedback_publication()
                    .is_some_and(|publication| publication.publishes_exact_empty_membership());
                if let Some(outcome) = self.complete_bounded_membership(exact_empty_membership)? {
                    return Ok(outcome);
                }
                let publication = self.prepare_delivery(|| {
                    Ok(self.reduction.as_ref().and_then(|reduction| {
                        reduction
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .completed_membership_snapshot(exact_empty_membership)
                    }))
                })?;
                match publication {
                    Some(snapshot) => {
                        let terminal = Some(LiveTerminal::Completed);
                        self.publish_reduced_snapshot(&snapshot, terminal)?;
                        RuntimeFilterSubmitOutcome::PendingFinalSnapshot
                    }
                    None => {
                        self.publish_coordinator_feedback(
                            WorkerCoordinatorFeedbackOutcome::ReductionUnavailable,
                        );
                        self.publish_terminal(LiveTerminal::CompletedWithoutArtifact)?;
                        RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
                    }
                }
            }
            BackendCoverageProgress::Pending => RuntimeFilterSubmitOutcome::CoverageStillPossible,
            BackendCoverageProgress::Impossible => {
                RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
            }
        })
    }

    fn complete_bounded_membership(
        &self,
        exact_empty_membership: bool,
    ) -> Result<Option<RuntimeFilterSubmitOutcome>, RuntimeFilterContractViolation> {
        let Some(reduction) = &self.reduction else {
            return Ok(None);
        };
        let completed = {
            let mut reduction = reduction.lock().unwrap_or_else(|error| error.into_inner());
            if !reduction.is_bounded_membership() {
                return Ok(None);
            }
            if reduction.bounded_membership_sealed() {
                return Ok(Some(RuntimeFilterSubmitOutcome::TerminalNoop));
            }
            let completed = self.prepare_delivery(|| {
                reduction
                    .prepare_bounded_completion(exact_empty_membership)
                    .map_err(reduction_violation)
            })?;
            reduction.publish_bounded_completion();
            completed
        };
        let outcome = match completed {
            Some(completed) => self.publish_completed_membership(completed)?,
            None => {
                self.publish_coordinator_feedback(
                    WorkerCoordinatorFeedbackOutcome::ReductionUnavailable,
                );
                self.publish_terminal(LiveTerminal::CompletedWithoutArtifact)?;
                RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
            }
        };
        Ok(Some(outcome))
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

    /// Fails one producer binding and fail-opens every installed consumer via
    /// the typed Execution unavailable outcome. No evaluator effect is made.
    pub fn fail(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        _reason: RuntimeFilterProducerFailure,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let install = self.producer_install(binding_id)?;
        {
            let mut progress = self
                .producer_progress
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let binding = progress.get_mut(&binding_id).ok_or_else(|| {
                contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "producer binding has not been opened in this Backend session",
                )
            })?;
            if !binding.instances.contains_key(&task_key) {
                return Err(contract_violation(
                    RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "producer fragment instance has not been opened in this Backend session",
                ));
            }
            if binding.terminal.is_some() {
                return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
            }
            binding.terminal = Some(BackendProducerBindingTerminal::Failed);
        }
        self.mark_impossible(install.coverage_witness());
        self.record_channel_event(|channel| WorkerRuntimeFilterEvent::ChannelUnavailable {
            channel,
            reason: UnavailableReason::ProducerFailed,
        });
        self.publish_coordinator_feedback(WorkerCoordinatorFeedbackOutcome::ProducerUnavailable);
        for consumer in self.consumers.values() {
            for route in &consumer.routes {
                consumer
                    .subscriptions
                    .publish(
                        *route,
                        SnapshotAcquireOutcome::Unavailable(UnavailableReason::ProducerFailed),
                        None,
                    )
                    .map_err(subscription_violation)?;
            }
        }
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
    fn publish_reduced_snapshot(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        if terminal == Some(LiveTerminal::Completed) {
            self.publish_coordinator_feedback_for_snapshot(snapshot)?;
        }
        self.publish_snapshot_to_consumers(snapshot, terminal)
    }

    fn publish_snapshot_to_consumers(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let logical_version = self.materialized_logical_version(snapshot);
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
                        match worker_runtime_filter::artifact_query::WorkerRuntimeFilterArtifactQuery::membership_typed(&bundle, schema) {
                            Ok(query) => SnapshotAcquireOutcome::Published(Arc::new(
                                RuntimeFilterSnapshot::new(
                                    consumer.contract.binding_id(),
                                    logical_version,
                                    schema.digest(),
                                    Arc::new(query),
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
                    Ok(bundle) => match worker_runtime_filter::artifact_query::WorkerRuntimeFilterArtifactQuery::ordered(
                        &bundle,
                        order,
                    ) {
                        Ok(query) => SnapshotAcquireOutcome::Published(Arc::new(
                            RuntimeFilterSnapshot::new(
                                consumer.contract.binding_id(),
                                logical_version,
                                order.digest(),
                                Arc::new(query),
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
        for binding_id in self
            .channel
            .producers()
            .keys()
            .chain(self.channel.consumers().keys())
        {
            self.events.record(event(BackendChannelIdentity::new(
                self.participant,
                *binding_id,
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

    fn materialized_logical_version(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
    ) -> LogicalVersion {
        match self.channel.lifecycle() {
            super::BackendChannelLifecycle::CompleteOnce => LogicalVersion::FIRST,
            super::BackendChannelLifecycle::MonotonicUpdates => snapshot.logical_version(),
        }
    }

    fn requires_scope_presence(&self) -> bool {
        self.channel
            .coordinator_feedback_publication()
            .is_some_and(WorkerCoordinatorFeedbackPublication::publishes_required_scope_presence)
    }

    /// Attempts exactly one terminal feedback publication through a weak receiver.
    /// Missing optional feedback widens pruning. Missing required feedback
    /// leaves the original repair scope unavailable to the Coordinator.
    fn publish_coordinator_feedback(&self, outcome: WorkerCoordinatorFeedbackOutcome) {
        let Some(publication) = self.channel.coordinator_feedback_publication() else {
            return;
        };
        if self
            .coordinator_feedback_published
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let sink = self
            .coordinator_feedback_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(sink) = sink {
            sink.try_publish(
                self.channel.channel_id(),
                self.participant.deployment_epoch(),
                publication,
                outcome,
            );
        }
    }

    fn publish_coordinator_feedback_for_snapshot(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let Some(publication) = self.channel.coordinator_feedback_publication() else {
            return Ok(());
        };
        let outcome = self.prepare_delivery(|| {
            Ok(match snapshot.domain() {
                BackendReducedLogicalDomain::Membership(domain) => {
                    let budget = publication.max_encoded_domain_bytes();
                    coordinator_feedback_outcome(
                        RuntimeFilterFeedbackDomain::project(domain, budget),
                        budget,
                    )
                }
                BackendReducedLogicalDomain::OrderedBound(_) => {
                    WorkerCoordinatorFeedbackOutcome::TypeUnsupported
                }
            })
        })?;
        self.publish_coordinator_feedback(outcome);
        Ok(())
    }

    fn send_outbound_snapshot(
        &self,
        snapshot: &BackendReducedLogicalSnapshot,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        let Some(sink) = self
            .materialized_delivery_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        else {
            return Ok(());
        };
        let logical_version = self.materialized_logical_version(snapshot);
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
            sink.send(delivery)?;
        }
        Ok(())
    }

    fn send_outbound_terminal(
        &self,
        terminal: LiveTerminal,
    ) -> Result<(), RuntimeFilterContractViolation> {
        if !matches!(
            terminal,
            LiveTerminal::CompletedWithoutArtifact | LiveTerminal::Unavailable(_)
        ) {
            return Ok(());
        }
        let Some(sink) = self
            .materialized_delivery_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        else {
            return Ok(());
        };
        for group in self.channel.outbound_materialization_groups().values() {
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
        let mut progress = self
            .producer_progress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let binding = progress.get_mut(&binding_id);
        if binding
            .as_ref()
            .is_some_and(|binding| binding.terminal.is_some())
        {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::SessionClosed,
                "producer binding is already terminal",
            ));
        }
        if let Some(existing) = binding
            .as_ref()
            .and_then(|binding| binding.instances.get(&task_key))
        {
            if existing.partition_count == request.local_partition_count() {
                return Ok(());
            }
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "producer instance was reopened with a different local partition count",
            ));
        }
        let instance = BackendOpenedProducer::new(request.local_partition_count());
        if let Some(binding) = binding {
            self.prepare_delivery(|| {
                binding.instances.reserve(1);
                Ok(())
            })?;
            binding.instances.insert(task_key, instance);
        } else {
            let first = self.prepare_delivery(|| {
                progress.reserve(1);
                let mut binding = BackendProducerBindingProgress::default();
                binding.instances.insert(task_key, instance);
                Ok(binding)
            })?;
            progress.insert(binding_id, first);
        }
        Ok(())
    }

    fn open_stream(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
    ) -> Result<BackendProducerStreamIdentity, RuntimeFilterContractViolation> {
        self.producer_install(binding_id)?;
        let progress = self
            .producer_progress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let binding = progress.get(&binding_id).ok_or_else(|| {
            contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "producer binding has not been opened in this Backend session",
            )
        })?;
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

    fn producer_install(
        &self,
        binding_id: RuntimeFilterBindingId,
    ) -> Result<&BackendProducerInstall, RuntimeFilterContractViolation> {
        self.producers.get(&binding_id).ok_or_else(|| {
            contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "producer binding is not installed in this Backend channel session",
            )
        })
    }

    fn mark_satisfied(&self, witness: super::BackendCoverageWitnessId) {
        if let Some(availability) = &self.availability {
            availability
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .mark_satisfied(witness);
        }
        if let Some(terminal) = &self.terminal {
            terminal
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .mark_satisfied(witness);
        }
    }

    fn mark_impossible(&self, witness: super::BackendCoverageWitnessId) {
        if let Some(availability) = &self.availability {
            availability
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .mark_impossible(witness);
        }
        if let Some(terminal) = &self.terminal {
            terminal
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .mark_impossible(witness);
        }
    }
}

struct WorkerRuntimeFilterProducer {
    session: Arc<WorkerRuntimeFilterSession>,
    binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
}

impl RuntimeFilterProducer for WorkerRuntimeFilterProducer {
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
        self.session.fail(self.binding_id, self.task_key, reason)
    }
}

fn validate_producer_shape(
    channel: &BackendChannelInstall,
    expected: &BackendProducerInstall,
    producer: &BackendProducerInstall,
) -> Result<(), WorkerRuntimeFilterSessionError> {
    if producer.contract().channel_id() != channel.channel_id()
        || producer.contract().contract() != channel.execution_contract()
        || producer.contract().kind() != expected.contract().kind()
        || producer.contract().reduction() != expected.contract().reduction()
        || producer.contract().completion() != expected.contract().completion()
        || producer.max_contribution_bytes() != expected.max_contribution_bytes()
    {
        return Err(WorkerRuntimeFilterSessionError::ProducerShapeMismatch);
    }
    Ok(())
}

fn validate_consumer_shape(
    channel: &BackendChannelInstall,
    producer: &BackendProducerInstall,
    consumer: &BackendConsumerInstall,
) -> Result<(), WorkerRuntimeFilterSessionError> {
    if consumer.contract().channel_id() != channel.channel_id()
        || consumer.contract().contract() != channel.execution_contract()
        || consumer.contract().reduction() != producer.contract().reduction()
    {
        return Err(WorkerRuntimeFilterSessionError::ConsumerContractMismatch);
    }
    Ok(())
}

fn validate_consumer_only_shape(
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
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    use std::thread;
    use std::time::Duration;

    use novarocks_execution::runtime_filter::{
        RuntimeFilterChannelId, RuntimeFilterConsumerContract, RuntimeFilterLateApplyGranularity,
        RuntimeFilterSubscriptionRequest,
    };

    use super::*;
    use crate::runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile};
    use crate::runtime_filter::{
        domain::{
            BackendChannelLifecycle, BackendCoverage, BackendCoverageWitnessId,
            BackendMaterializationPolicy, BackendProducerInstall,
            CollectingWorkerRuntimeFilterEventObserver,
        },
        fixture::WorkerRuntimeFilterFixture,
    };

    fn instance(raw: i64) -> UniqueId {
        UniqueId::new(raw, raw + 1)
    }

    fn channel_with_lifecycle(
        lifecycle: BackendChannelLifecycle,
    ) -> (BackendChannelInstall, WorkerRuntimeFilterFixture) {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let schema = fixture.producer_contract().contract().clone();
        let first = BackendProducerInstall::new(
            fixture.producer_contract(),
            BackendCoverageWitnessId::new(29),
            [instance(37), instance(41)],
            1024,
        )
        .unwrap();
        let second_contract =
            novarocks_execution::runtime_filter::RuntimeFilterProducerContract::membership(
                RuntimeFilterBindingId::new(8),
                RuntimeFilterChannelId::new(11),
                schema.clone(),
            )
            .unwrap();
        let second = BackendProducerInstall::new(
            second_contract,
            BackendCoverageWitnessId::new(31),
            [instance(43)],
            1024,
        )
        .unwrap();
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .unwrap();
        let blocking = BackendConsumerInstall::new(
            RuntimeFilterConsumerContract::membership_blocking(
                RuntimeFilterBindingId::new(70),
                RuntimeFilterChannelId::new(11),
                schema.clone(),
            )
            .unwrap(),
            profile.clone(),
            [BackendRouteEdgeId::new(101)],
            [instance(51)],
        )
        .unwrap();
        let live = BackendConsumerInstall::new(
            RuntimeFilterConsumerContract::membership_live(
                RuntimeFilterBindingId::new(71),
                RuntimeFilterChannelId::new(11),
                RuntimeFilterLateApplyGranularity::Row,
                schema.clone(),
            )
            .unwrap(),
            profile,
            [BackendRouteEdgeId::new(102)],
            [instance(53)],
        )
        .unwrap();
        let coverage = BackendCoverage::all_of([
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            BackendCoverage::witness(BackendCoverageWitnessId::new(31)),
        ])
        .unwrap();
        let channel = BackendChannelInstall::new(
            RuntimeFilterChannelId::new(11),
            schema,
            lifecycle,
            coverage.clone(),
            coverage,
            BackendMaterializationPolicy::new(8, 3, 5, 1, 1024, 1024, 1).unwrap(),
            1024,
            1024,
            [first, second],
            [blocking, live],
            [],
        )
        .unwrap();
        (channel, fixture)
    }

    fn channel() -> (BackendChannelInstall, WorkerRuntimeFilterFixture) {
        channel_with_lifecycle(BackendChannelLifecycle::CompleteOnce)
    }

    fn session() -> (Arc<WorkerRuntimeFilterSession>, WorkerRuntimeFilterFixture) {
        let (channel, fixture) = channel();
        (
            Arc::new(
                WorkerRuntimeFilterSession::from_channel_install(
                    fixture.identity(),
                    channel,
                    Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
                )
                .unwrap(),
            ),
            fixture,
        )
    }

    #[test]
    fn consumer_only_channel_installs_and_accepts_remote_publication() {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let schema = fixture.producer_contract().contract().clone();
        let consumer = BackendConsumerInstall::new(
            RuntimeFilterConsumerContract::membership_blocking(
                RuntimeFilterBindingId::new(70),
                RuntimeFilterChannelId::new(11),
                schema.clone(),
            )
            .unwrap(),
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap(),
            [BackendRouteEdgeId::new(101)],
            [instance(51)],
        )
        .unwrap();
        let channel = BackendChannelInstall::new(
            RuntimeFilterChannelId::new(11),
            schema.clone(),
            BackendChannelLifecycle::CompleteOnce,
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            BackendMaterializationPolicy::new(8, 3, 5, 1, 1024, 1024, 1).unwrap(),
            1024,
            1024,
            [],
            [consumer],
            [],
        )
        .unwrap();
        let session = WorkerRuntimeFilterSession::from_channel_install(
            fixture.identity(),
            channel,
            Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
        )
        .expect("consumer-only channel is a valid remote artifact endpoint");
        let binding = RuntimeFilterConsumerContract::membership_blocking(
            RuntimeFilterBindingId::new(70),
            RuntimeFilterChannelId::new(11),
            schema,
        )
        .unwrap();
        let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(
            subscription_pin,
        )) = session
            .subscribe(instance(51), RuntimeFilterSubscriptionRequest::new(binding))
            .unwrap()
        else {
            panic!("installed consumer-only binding must subscribe")
        };
        for (binding_id, edge_id) in [(70, 105), (71, 101)] {
            let error = session
                .publish_materialized(
                    RuntimeFilterBindingId::new(binding_id),
                    BackendRouteEdgeId::new(edge_id),
                    SnapshotAcquireOutcome::Unavailable(UnavailableReason::ProducerFailed),
                    None,
                )
                .unwrap_err();
            assert_eq!(
                error.kind(),
                RuntimeFilterContractViolationKind::UnauthorizedBinding
            );
            assert!(subscription_pin.try_outcome().is_none());
        }
        session
            .publish_materialized(
                RuntimeFilterBindingId::new(70),
                BackendRouteEdgeId::new(101),
                SnapshotAcquireOutcome::Unavailable(UnavailableReason::ProducerFailed),
                None,
            )
            .unwrap();
        assert!(matches!(
            subscription_pin.try_outcome(),
            Some(SnapshotAcquireOutcome::Unavailable(
                UnavailableReason::ProducerFailed
            ))
        ));
    }

    #[test]
    fn consumer_subscription_rejects_an_uninstalled_binding_at_bind_time() {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let schema = fixture.producer_contract().contract().clone();
        let consumer = BackendConsumerInstall::new(
            RuntimeFilterConsumerContract::membership_blocking(
                RuntimeFilterBindingId::new(70),
                RuntimeFilterChannelId::new(11),
                schema.clone(),
            )
            .unwrap(),
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap(),
            [BackendRouteEdgeId::new(101)],
            [instance(51)],
        )
        .unwrap();
        let channel = BackendChannelInstall::new(
            RuntimeFilterChannelId::new(11),
            schema.clone(),
            BackendChannelLifecycle::CompleteOnce,
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            BackendMaterializationPolicy::new(8, 3, 5, 1, 1024, 1024, 1).unwrap(),
            1024,
            1024,
            [],
            [consumer],
            [],
        )
        .unwrap();
        let session = WorkerRuntimeFilterSession::from_channel_install(
            fixture.identity(),
            channel,
            Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
        )
        .unwrap();
        let error = match session.subscribe(
            instance(51),
            RuntimeFilterSubscriptionRequest::new(
                RuntimeFilterConsumerContract::membership_blocking(
                    RuntimeFilterBindingId::new(71),
                    RuntimeFilterChannelId::new(11),
                    schema,
                )
                .unwrap(),
            ),
        ) {
            Ok(_) => panic!("uninstalled binding must fail before execution starts"),
            Err(error) => error,
        };
        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::UnauthorizedBinding
        );
    }

    #[test]
    fn consumer_subscription_rejects_an_unexpected_fragment_instance() {
        let (session, _) = session();
        let binding = RuntimeFilterConsumerContract::membership_blocking(
            RuntimeFilterBindingId::new(70),
            RuntimeFilterChannelId::new(11),
            session.channel().execution_contract().clone(),
        )
        .unwrap();

        let error =
            match session.subscribe(instance(52), RuntimeFilterSubscriptionRequest::new(binding)) {
                Ok(_) => panic!("an unsealed consumer fragment instance must be rejected"),
                Err(error) => error,
            };

        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::UnauthorizedBinding
        );
        assert!(error.detail().contains("fragment instance"));
    }

    #[test]
    fn binding_witness_waits_for_every_expected_instance_and_partition() {
        let (session, fixture) = session();
        let RuntimeFilterBindOutcome::Bound(first) = session
            .open_producer(
                instance(37),
                RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
            )
            .unwrap()
        else {
            panic!("installed producer must bind")
        };
        first
            .submit(
                PartitionId::new(0),
                ProducerSequence::new(0),
                fixture.membership_contribution(),
            )
            .unwrap();
        assert_eq!(
            first
                .close_partition(PartitionId::new(0), ProducerSequence::new(1))
                .unwrap(),
            RuntimeFilterSubmitOutcome::CoverageStillPossible
        );
        let RuntimeFilterBindOutcome::Bound(second_instance) = session
            .open_producer(
                instance(41),
                RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
            )
            .unwrap()
        else {
            panic!("second expected producer instance must bind")
        };
        second_instance
            .close_partition(PartitionId::new(0), ProducerSequence::new(0))
            .unwrap();
        assert_eq!(
            session.availability_progress(),
            BackendCoverageProgress::Pending
        );
        let second_binding =
            novarocks_execution::runtime_filter::RuntimeFilterProducerContract::membership(
                RuntimeFilterBindingId::new(8),
                RuntimeFilterChannelId::new(11),
                fixture.producer_contract().contract().clone(),
            )
            .unwrap();
        let RuntimeFilterBindOutcome::Bound(second_binding_producer) = session
            .open_producer(
                instance(43),
                RuntimeFilterProducerOpenRequest::new(second_binding, 1),
            )
            .unwrap()
        else {
            panic!("second installed producer binding must bind")
        };
        assert_eq!(
            second_binding_producer
                .close_partition(PartitionId::new(0), ProducerSequence::new(0))
                .unwrap(),
            RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
        );
        assert_eq!(
            session.availability_progress(),
            BackendCoverageProgress::Satisfied
        );
    }

    #[test]
    fn only_authorized_content_demand_emits_empty_after_every_producer_closes() {
        use crate::runtime_filter::domain::{
            BackendMaterializationOwner, BackendOutboundMaterializationGroup,
            WorkerCoordinatorFeedbackPublication,
        };
        use novarocks_execution::runtime_filter::{
            RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
            RuntimeFilterProducerContract, feedback_domain::RuntimeFilterFeedbackDomain,
        };

        #[derive(Default)]
        struct Feedback(Mutex<Vec<WorkerCoordinatorFeedbackOutcome>>);
        impl WorkerCoordinatorFeedbackSink for Feedback {
            fn try_publish(
                &self,
                _channel_id: RuntimeFilterChannelId,
                _deployment_epoch: u64,
                _publication: &WorkerCoordinatorFeedbackPublication,
                outcome: WorkerCoordinatorFeedbackOutcome,
            ) {
                self.0.lock().unwrap().push(outcome);
            }
        }

        for authorized in [false, true] {
            let schema = RuntimeFilterMembershipSchema::new(
                &DataType::Int64,
                RuntimeFilterNullSemantics::NullSafeEqual,
            )
            .unwrap();
            let id = RuntimeFilterChannelId::new(11);
            let digest = schema.digest();
            let schema = RuntimeFilterExecutionContract::Membership(schema);
            let producer = RuntimeFilterProducerContract::membership(
                RuntimeFilterBindingId::new(7),
                id,
                schema.clone(),
            )
            .unwrap();
            let witness = BackendCoverageWitnessId::new(29);
            let coverage = BackendCoverage::all_of([BackendCoverage::witness(witness)]).unwrap();
            let profile =
                ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::EmptyDomain]), None)
                    .unwrap();
            let channel = BackendChannelInstall::new(
                id,
                schema,
                BackendChannelLifecycle::CompleteOnce,
                coverage.clone(),
                coverage,
                BackendMaterializationPolicy::new(8, 3, 5, 1, 1024, 1024, 1).unwrap(),
                1024,
                1024,
                [BackendProducerInstall::new(
                    producer.clone(),
                    witness,
                    [instance(37), instance(41)],
                    1024,
                )
                .unwrap()],
                [],
                [BackendOutboundMaterializationGroup::new(
                    BackendMaterializationOwner::Aggregator,
                    profile,
                    [BackendRouteEdgeId::new(101)],
                )
                .unwrap()],
            )
            .unwrap()
            .with_coordinator_feedback_publication(
                WorkerCoordinatorFeedbackPublication::new(
                    BackendMaterializationOwner::Aggregator,
                    digest,
                    1024,
                )
                .unwrap()
                .with_empty_content_demand(authorized),
            )
            .unwrap();
            let session = Arc::new(
                WorkerRuntimeFilterSession::from_channel_install(
                    WorkerRuntimeFilterFixture::membership().identity(),
                    channel,
                    Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
                )
                .unwrap(),
            );
            let feedback = Arc::new(Feedback::default());
            let sink: Arc<dyn WorkerCoordinatorFeedbackSink> = feedback.clone();
            session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
            for (position, task) in [instance(37), instance(41)].into_iter().enumerate() {
                let RuntimeFilterBindOutcome::Bound(local) = session
                    .open_producer(
                        task,
                        RuntimeFilterProducerOpenRequest::new(producer.clone(), 1),
                    )
                    .unwrap()
                else {
                    panic!("the authorized producer binds")
                };
                local
                    .close_partition(PartitionId::new(0), ProducerSequence::new(0))
                    .unwrap();
                if position == 0 {
                    assert!(feedback.0.lock().unwrap().is_empty());
                }
            }
            let outcomes = feedback.0.lock().unwrap();
            if authorized {
                let [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] =
                    outcomes.as_slice()
                else {
                    panic!("the completed empty demand must have a canonical domain")
                };
                assert!(
                    matches!(RuntimeFilterFeedbackDomain::decode(bytes, &DataType::Int64, 1024).unwrap(),
                    RuntimeFilterFeedbackDomain::Exact(domain)
                        if domain.values().is_empty() && !domain.contains_null())
                );
            } else {
                assert!(matches!(
                    outcomes.as_slice(),
                    [WorkerCoordinatorFeedbackOutcome::ReductionUnavailable]
                ));
            }
        }
    }

    #[test]
    fn required_scope_presence_accepts_exact_terminal_boolean_after_all_driver_closes() {
        use crate::runtime_filter::domain::{
            BackendMaterializationOwner, BackendParticipantInstall, BackendRouteRole,
            BackendRoutingChannel, BackendRoutingShard, WorkerCoordinatorFeedbackPublication,
        };
        use novarocks_execution::runtime_filter::{
            FunctionValueType, RuntimeFilterContributionKind, RuntimeFilterMembershipSchema,
            RuntimeFilterNullSemantics, RuntimeFilterProducerContract,
            contribution::{
                ContributionCodecExpectation, MembershipValues,
                RuntimeFilterContribution as TypedContribution, ValueDomainDelta,
                encode_contribution,
            },
            feedback_domain::RuntimeFilterFeedbackDomain,
        };
        use novarocks_local_program::{FilterMembershipSchema, FilterNullSemantics};
        #[derive(Default)]
        struct Feedback(Mutex<Vec<WorkerCoordinatorFeedbackOutcome>>);
        impl WorkerCoordinatorFeedbackSink for Feedback {
            fn try_publish(
                &self,
                _id: RuntimeFilterChannelId,
                _epoch: u64,
                _publication: &WorkerCoordinatorFeedbackPublication,
                outcome: WorkerCoordinatorFeedbackOutcome,
            ) {
                self.0.lock().unwrap().push(outcome);
            }
        }

        for (present, budget) in [(false, 1024), (true, 1024), (false, 6), (true, 6)] {
            let canonical = FilterMembershipSchema::try_new(
                &DataType::Boolean,
                FilterNullSemantics::NullSafeEqual,
            )
            .unwrap();
            let schema = RuntimeFilterMembershipSchema::from_canonical_value_type(
                canonical,
                FunctionValueType::new(DataType::Boolean, false),
            )
            .unwrap();
            assert_eq!(
                schema.null_semantics(),
                RuntimeFilterNullSemantics::NullSafeEqual
            );
            let id = RuntimeFilterChannelId::new(11);
            let binding = RuntimeFilterBindingId::new(7);
            let digest = schema.digest();
            let schema = RuntimeFilterExecutionContract::Membership(schema);
            let producer =
                RuntimeFilterProducerContract::membership(binding, id, schema.clone()).unwrap();
            let witness = BackendCoverageWitnessId::new(29);
            let coverage = BackendCoverage::all_of([BackendCoverage::witness(witness)]).unwrap();
            let task = instance(37);
            let identity = WorkerRuntimeFilterFixture::membership().identity();
            let channel = BackendChannelInstall::new(
                id,
                schema,
                BackendChannelLifecycle::CompleteOnce,
                coverage.clone(),
                coverage,
                BackendMaterializationPolicy::new(8, 3, 5, 1, 1024, 1024, 1).unwrap(),
                1024,
                1024,
                [BackendProducerInstall::new(producer.clone(), witness, [task], 1024).unwrap()],
                [],
                [],
            )
            .unwrap();
            let publication = WorkerCoordinatorFeedbackPublication::new(
                BackendMaterializationOwner::DirectSource,
                digest,
                budget,
            )
            .unwrap();
            assert!(
                publication
                    .clone()
                    .with_empty_content_demand(true)
                    .with_required_scope_presence()
                    .is_err()
            );
            let channel = channel
                .with_coordinator_feedback_publication(
                    publication.with_required_scope_presence().unwrap(),
                )
                .unwrap();
            for owner in [1, 2] {
                let routing = BackendRoutingShard::new(
                    identity,
                    1,
                    [BackendRoutingChannel::new(
                        id,
                        [BackendRouteRole::Producer(binding)],
                        [],
                        [],
                        [((binding, task), owner)],
                    )
                    .unwrap()],
                )
                .unwrap();
                let install =
                    BackendParticipantInstall::new(identity, 1, [channel.clone()], routing);
                if owner == 1 {
                    assert_eq!(install.unwrap().required_scope_feedback_task(), Some(task));
                } else {
                    assert!(install.is_err());
                }
            }

            let session = Arc::new(
                WorkerRuntimeFilterSession::from_channel_install(
                    identity,
                    channel,
                    Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
                )
                .unwrap(),
            );
            let feedback = Arc::new(Feedback::default());
            let sink: Arc<dyn WorkerCoordinatorFeedbackSink> = feedback.clone();
            session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
            let RuntimeFilterBindOutcome::Bound(local) = session
                .open_producer(task, RuntimeFilterProducerOpenRequest::new(producer, 2))
                .unwrap()
            else {
                panic!("expected both local build drivers to bind");
            };
            let contribution = |value, contains_null| {
                let typed = TypedContribution::membership(ValueDomainDelta::new(
                    MembershipValues::boolean([value]),
                    contains_null,
                ));
                let (digest, bytes) = encode_contribution(
                    &typed,
                    ContributionCodecExpectation::membership(&DataType::Boolean, digest),
                    1024,
                )
                .unwrap()
                .into_parts();
                RuntimeFilterContribution::new(
                    RuntimeFilterContributionKind::Membership,
                    digest,
                    bytes,
                )
            };

            let zero = ProducerSequence::new(0);
            let one = ProducerSequence::new(1);
            let first = PartitionId::new(0);
            let second = PartitionId::new(1);
            assert!(
                local
                    .submit(first, zero, contribution(false, false))
                    .is_err()
            );
            assert!(local.submit(first, zero, contribution(true, true)).is_err());
            assert!(local.close_partition(first, one).is_err());
            assert!(feedback.0.lock().unwrap().is_empty());

            let terminal = if present {
                local
                    .submit(first, zero, contribution(true, false))
                    .unwrap();
                assert!(local.close_partition(first, zero).is_err());
                one
            } else {
                zero
            };
            local.close_partition(first, terminal).unwrap();
            assert!(
                local
                    .submit(first, zero, contribution(true, false))
                    .is_err()
            );
            assert!(feedback.0.lock().unwrap().is_empty());
            let completion = local.close_partition(second, zero).unwrap();

            let emitted = feedback.0.lock().unwrap();
            match emitted.as_slice() {
                [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] => {
                    assert_eq!(completion, RuntimeFilterSubmitOutcome::Completed);
                    let expected = ValueDomainDelta::new(
                        MembershipValues::boolean(present.then_some(true)),
                        false,
                    );
                    assert_eq!(
                        RuntimeFilterFeedbackDomain::decode(bytes, &DataType::Boolean, budget)
                            .unwrap(),
                        RuntimeFilterFeedbackDomain::Exact(expected),
                    );
                }
                [WorkerCoordinatorFeedbackOutcome::DomainBudget] if budget == 6 => {
                    assert_eq!(
                        completion,
                        RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
                    );
                }
                other => panic!("expected exact Boolean domain or typed budget refusal: {other:?}"),
            }
        }
    }

    #[test]
    fn complete_once_never_submits_partial_snapshots_and_seals_once() {
        use crate::runtime_filter::codec::artifact;

        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .unwrap();
        let (session, fixture, deliveries) =
            owned_complete_once_session(4096, profile.clone(), None);
        let contract = fixture.producer_contract();
        let binding_id = contract.binding_id();
        let RuntimeFilterExecutionContract::Membership(schema) = contract.contract() else {
            panic!("expected membership contract");
        };
        let task = instance(37);
        let partition = PartitionId::new(0);
        let RuntimeFilterBindOutcome::Bound(producer) = session
            .open_producer(
                task,
                RuntimeFilterProducerOpenRequest::new(contract.clone(), 1),
            )
            .unwrap()
        else {
            panic!("installed producer must bind");
        };
        for (sequence, values) in [[3, 9], [12, 18]].into_iter().enumerate() {
            let submission = session
                .submit(
                    binding_id,
                    task,
                    partition,
                    ProducerSequence::new(sequence as u64),
                    fixture.membership_contribution_with_values(values),
                )
                .unwrap();
            assert!(submission.publication().is_none());
            assert!(deliveries.0.lock().unwrap().is_empty());
        }

        assert_eq!(
            producer
                .close_partition(partition, ProducerSequence::new(2))
                .unwrap(),
            RuntimeFilterSubmitOutcome::PendingFinalSnapshot
        );
        assert_eq!(
            producer
                .close_partition(partition, ProducerSequence::new(2))
                .unwrap(),
            RuntimeFilterSubmitOutcome::TerminalNoop
        );
        let deliveries = deliveries.0.lock().unwrap();
        let [delivery] = deliveries.as_slice() else {
            panic!("one immutable publication must reach the original route");
        };
        let bundle = artifact::decode_artifact_bundle(
            delivery.payload(),
            &delivery.schema_digest(),
            artifact::ArtifactDecodeExpectation {
                profile: &profile,
                schema,
                order_contract: None,
            },
            artifact::max_encoded_len_for_artifact_budget(4096).unwrap(),
        )
        .unwrap();
        assert_eq!(bundle.version(), LogicalVersion::FIRST);
    }

    #[derive(Default)]
    struct CollectingMaterializedDeliveries(Mutex<Vec<BackendMaterializedDelivery>>);

    impl BackendMaterializedDeliverySink for CollectingMaterializedDeliveries {
        fn send(
            &self,
            delivery: BackendMaterializedDelivery,
        ) -> Result<(), RuntimeFilterContractViolation> {
            self.0.lock().unwrap().push(delivery);
            Ok(())
        }
    }

    fn owned_complete_once_session(
        max_artifact_bytes: usize,
        profile: ConsumerArtifactProfile,
        coordinator_budget: Option<usize>,
    ) -> (
        Arc<WorkerRuntimeFilterSession>,
        WorkerRuntimeFilterFixture,
        Arc<CollectingMaterializedDeliveries>,
    ) {
        use crate::runtime_filter::domain::{
            BackendMaterializationOwner, BackendOutboundMaterializationGroup,
        };
        let fixture = WorkerRuntimeFilterFixture::membership();
        let schema = fixture.producer_contract().contract().clone();
        let witness = BackendCoverageWitnessId::new(29);
        let route = BackendRouteEdgeId::new(101);
        let producer =
            BackendProducerInstall::new(fixture.producer_contract(), witness, [instance(37)], 1024)
                .unwrap();
        let consumer = BackendConsumerInstall::new(
            RuntimeFilterConsumerContract::membership_live(
                RuntimeFilterBindingId::new(71),
                RuntimeFilterChannelId::new(11),
                RuntimeFilterLateApplyGranularity::Batch,
                schema.clone(),
            )
            .unwrap(),
            profile.clone(),
            [route],
            [instance(53)],
        )
        .unwrap();
        let channel = BackendChannelInstall::new(
            RuntimeFilterChannelId::new(11),
            schema,
            BackendChannelLifecycle::CompleteOnce,
            BackendCoverage::witness(witness),
            BackendCoverage::witness(witness),
            BackendMaterializationPolicy::new(8, 3, 5, 1, 4096, 4096, 1).unwrap(),
            4096,
            max_artifact_bytes,
            [producer],
            [consumer],
            [BackendOutboundMaterializationGroup::new(
                BackendMaterializationOwner::DirectSource,
                profile,
                [route],
            )
            .unwrap()],
        )
        .unwrap();
        let channel = if let Some(budget) = coordinator_budget {
            let RuntimeFilterExecutionContract::Membership(schema) = channel.execution_contract()
            else {
                panic!("expected membership contract");
            };
            let publication = WorkerCoordinatorFeedbackPublication::new(
                BackendMaterializationOwner::DirectSource,
                schema.digest(),
                budget,
            )
            .unwrap();
            channel
                .with_coordinator_feedback_publication(publication)
                .unwrap()
        } else {
            channel
        };
        let session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                fixture.identity(),
                channel,
                Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
            )
            .unwrap(),
        );
        let deliveries = Arc::new(CollectingMaterializedDeliveries::default());
        session.set_materialized_delivery_sink(deliveries.clone());
        (session, fixture, deliveries)
    }

    #[test]
    fn complete_once_final_artifact_or_resource_unavailable_agrees_locally_and_remotely() {
        use crate::runtime_filter::{
            codec::{artifact, leaf},
            domain::BackendEnvelopeKind,
        };
        use novarocks_execution::runtime_filter::LivePollOutcome;
        for budget in [128, 4096] {
            let profile = ConsumerArtifactProfile::new(
                BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
                None,
            )
            .unwrap();
            let (session, fixture, deliveries) =
                owned_complete_once_session(budget, profile.clone(), None);
            let contract = fixture.producer_contract().contract().clone();
            let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Live(subscription)) =
                session
                    .subscribe(
                        instance(53),
                        RuntimeFilterSubscriptionRequest::new(
                            RuntimeFilterConsumerContract::membership_live(
                                RuntimeFilterBindingId::new(71),
                                RuntimeFilterChannelId::new(11),
                                RuntimeFilterLateApplyGranularity::Batch,
                                contract.clone(),
                            )
                            .unwrap(),
                        ),
                    )
                    .unwrap()
            else {
                panic!("installed live consumer must bind")
            };
            let RuntimeFilterExecutionContract::Membership(schema) = contract else {
                panic!("membership fixture must declare a membership schema")
            };
            let RuntimeFilterBindOutcome::Bound(producer) = session
                .open_producer(
                    instance(37),
                    RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
                )
                .unwrap()
            else {
                panic!("installed producer must bind")
            };
            let submission = session
                .submit(
                    fixture.producer_contract().binding_id(),
                    instance(37),
                    PartitionId::new(0),
                    ProducerSequence::new(0),
                    fixture.membership_contribution_with_values([3, 9]),
                )
                .unwrap();
            assert!(submission.publication().is_none());
            if budget == 128 {
                let typed = fixture.membership_contribution_with_values([3, 9]);
                let decoded = session.policy().decode_contribution(&typed).unwrap();
                let novarocks_execution::runtime_filter::contribution::RuntimeFilterContribution::Membership(domain) = decoded else {
                    panic!("expected membership contribution");
                };
                let encoded =
                    leaf::encode_membership_leaf(&domain, &schema, LogicalVersion::FIRST).unwrap();
                assert!(
                    encoded.len() <= budget,
                    "encoded leaf fits the frozen budget"
                );
                let decoded = leaf::decode_leaf(
                    &encoded,
                    leaf::ArtifactDecodeExpectations {
                        expected_kind: ArtifactKind::ValueSet,
                        schema: &schema,
                        expected_logical_version: LogicalVersion::FIRST,
                        expected_hash_contract: None,
                    },
                    budget,
                )
                .unwrap();
                assert!(
                    crate::runtime_filter::artifact::ArtifactBundle::accounted_resident_bytes(
                        &profile,
                        &[(ArtifactKind::ValueSet, decoded)],
                    )
                    .unwrap()
                        > budget,
                    "only retained admission is exhausted"
                );
            }
            producer
                .close_partition(PartitionId::new(0), ProducerSequence::new(1))
                .unwrap();
            assert_eq!(
                session.availability_progress(),
                BackendCoverageProgress::Satisfied
            );
            let deliveries = deliveries.0.lock().unwrap();
            assert_eq!(deliveries.len(), 1);
            let delivery = &deliveries[0];
            let max_encoded = artifact::max_encoded_len_for_artifact_budget(budget).unwrap();
            if budget == 128 {
                assert!(matches!(
                    subscription.poll_after(None),
                    LivePollOutcome::Idle {
                        latest_version: None,
                        terminal: Some(LiveTerminal::Unavailable(UnavailableReason::ResourceLimit)),
                    }
                ));
                assert_eq!(delivery.kind(), BackendEnvelopeKind::Unavailable);
                assert_eq!(
                    artifact::decode_unavailable(
                        delivery.payload(),
                        &delivery.schema_digest(),
                        &profile,
                        max_encoded
                    )
                    .unwrap(),
                    UnavailableReason::ResourceLimit
                );
            } else {
                assert!(matches!(
                    subscription.poll_after(None),
                    LivePollOutcome::Updated {
                        terminal: Some(LiveTerminal::Completed),
                        ..
                    }
                ));
                assert_eq!(delivery.kind(), BackendEnvelopeKind::FinalArtifact);
                let bundle = artifact::decode_artifact_bundle(
                    delivery.payload(),
                    &delivery.schema_digest(),
                    artifact::ArtifactDecodeExpectation {
                        profile: &profile,
                        schema: &schema,
                        order_contract: None,
                    },
                    max_encoded,
                )
                .unwrap();
                assert_eq!(bundle.version(), LogicalVersion::FIRST);
            }
        }
    }

    #[test]
    fn complete_once_feedback_range_includes_keys_after_artifact_exhaustion() {
        use novarocks_execution::runtime_filter::contribution::{
            MembershipValues, ValueDomainDelta,
        };

        #[derive(Default)]
        struct Feedback(Mutex<Vec<WorkerCoordinatorFeedbackOutcome>>);
        impl WorkerCoordinatorFeedbackSink for Feedback {
            fn try_publish(
                &self,
                _channel_id: RuntimeFilterChannelId,
                _epoch: u64,
                _publication: &WorkerCoordinatorFeedbackPublication,
                outcome: WorkerCoordinatorFeedbackOutcome,
            ) {
                self.0.lock().unwrap().push(outcome);
            }
        }

        let budget = 192;
        let expected = RuntimeFilterFeedbackDomain::project(
            &ValueDomainDelta::new(MembershipValues::int64((0..32).chain([-100, 200])), false),
            budget,
        )
        .unwrap();
        assert!(matches!(
            expected,
            RuntimeFilterFeedbackDomain::EnclosingRange { .. }
        ));
        let expected = expected.encode(budget).unwrap();
        for reverse in [false, true] {
            let profile =
                ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None)
                    .unwrap();
            let (session, fixture, deliveries) =
                owned_complete_once_session(128, profile.clone(), Some(budget));
            let feedback = Arc::new(Feedback::default());
            let sink: Arc<dyn WorkerCoordinatorFeedbackSink> = feedback.clone();
            session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
            let RuntimeFilterBindOutcome::Bound(producer) = session
                .open_producer(
                    instance(37),
                    RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
                )
                .unwrap()
            else {
                panic!("installed producer must bind");
            };
            let partition = PartitionId::new(0);
            let mut contributions = [
                fixture.membership_contribution_with_values(0..32),
                fixture.membership_contribution_with_values([-100, 200]),
            ];
            if reverse {
                contributions.reverse();
            }
            for (sequence, contribution) in contributions.into_iter().enumerate() {
                producer
                    .submit(
                        partition,
                        ProducerSequence::new(sequence as u64),
                        contribution,
                    )
                    .unwrap();
            }
            assert!(feedback.0.lock().unwrap().is_empty());

            producer
                .close_partition(partition, ProducerSequence::new(2))
                .unwrap();
            let receipts = feedback.0.lock().unwrap();
            let [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] = receipts.as_slice()
            else {
                panic!("one canonical range must be published");
            };
            assert_eq!(bytes.as_ref(), expected);
            let deliveries = deliveries.0.lock().unwrap();
            let [delivery] = deliveries.as_slice() else {
                panic!("one unavailable artifact must be sent");
            };
            assert_eq!(
                delivery.kind(),
                super::super::BackendEnvelopeKind::Unavailable
            );
            use crate::runtime_filter::codec::artifact;
            assert_eq!(
                artifact::decode_unavailable(
                    delivery.payload(),
                    &delivery.schema_digest(),
                    &profile,
                    artifact::max_encoded_len_for_artifact_budget(128).unwrap(),
                )
                .unwrap(),
                UnavailableReason::ResourceLimit,
            );
        }
    }

    #[test]
    fn completed_materialization_rejects_artifact_query_contract_violation() {
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
        let (session, fixture, deliveries) = owned_complete_once_session(4096, profile, None);
        let RuntimeFilterBindOutcome::Bound(producer) = session
            .open_producer(
                instance(37),
                RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
            )
            .unwrap()
        else {
            panic!("installed producer must bind")
        };
        producer
            .submit(
                PartitionId::new(0),
                ProducerSequence::new(0),
                fixture.membership_contribution_with_values([3, 9]),
            )
            .unwrap();
        let error = producer
            .close_partition(PartitionId::new(0), ProducerSequence::new(1))
            .unwrap_err();
        assert_eq!(
            error.kind(),
            RuntimeFilterContractViolationKind::ContractMismatch
        );
        assert!(
            deliveries.0.lock().unwrap().is_empty(),
            "contract failure cannot publish unavailable"
        );
    }

    struct BlockingFirstPublicationObserver {
        blocked: AtomicBool,
        entered: mpsc::SyncSender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl WorkerRuntimeFilterEventObserver for BlockingFirstPublicationObserver {
        fn record(&self, event: WorkerRuntimeFilterEvent) {
            if matches!(
                event,
                WorkerRuntimeFilterEvent::LogicalVersionPublished {
                    version: LogicalVersion::FIRST,
                    ..
                }
            ) && !self.blocked.swap(true, Ordering::AcqRel)
            {
                self.entered
                    .send(())
                    .expect("publication test must observe the first version");
                self.release
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .recv()
                    .expect("publication test must release the first version");
            }
        }
    }

    #[test]
    fn monotonic_reduction_and_publication_share_one_ordered_critical_section() {
        let (channel, fixture) = channel_with_lifecycle(BackendChannelLifecycle::MonotonicUpdates);
        let (entered_tx, entered_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let observer = Arc::new(BlockingFirstPublicationObserver {
            blocked: AtomicBool::new(false),
            entered: entered_tx,
            release: Mutex::new(release_rx),
        });
        let session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(fixture.identity(), channel, observer)
                .unwrap(),
        );
        let RuntimeFilterBindOutcome::Bound(producer) = session
            .open_producer(
                instance(37),
                RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 2),
            )
            .unwrap()
        else {
            panic!("installed producer must bind")
        };

        let first_producer = Arc::clone(&producer);
        let first_contribution = fixture.membership_contribution_with_values([3]);
        let first = thread::spawn(move || {
            first_producer.submit(
                PartitionId::new(0),
                ProducerSequence::new(0),
                first_contribution,
            )
        });
        entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("first publication must reach the controlled observer");

        let second_producer = Arc::clone(&producer);
        let second_contribution = fixture.membership_contribution_with_values([9]);
        let (second_done_tx, second_done_rx) = mpsc::sync_channel(1);
        let second = thread::spawn(move || {
            let result = second_producer.submit(
                PartitionId::new(1),
                ProducerSequence::new(0),
                second_contribution,
            );
            second_done_tx
                .send(())
                .expect("test receiver must remain alive");
            result
        });

        let published_out_of_order = second_done_rx
            .recv_timeout(Duration::from_millis(50))
            .is_ok();
        release_tx
            .send(())
            .expect("blocked publication must still be waiting");
        first
            .join()
            .expect("first producer thread must join")
            .unwrap();
        second
            .join()
            .expect("second producer thread must join")
            .unwrap();
        assert!(
            !published_out_of_order,
            "v2 publication must not overtake a blocked v1 publication"
        );
    }

    #[test]
    fn producer_without_materialization_ownership_does_not_publish_local_snapshot() {
        let (session, fixture) = session();
        let consumer_contract = RuntimeFilterConsumerContract::membership_blocking(
            RuntimeFilterBindingId::new(70),
            RuntimeFilterChannelId::new(11),
            session.channel().execution_contract().clone(),
        )
        .unwrap();
        let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(subscription)) =
            session
                .subscribe(
                    instance(51),
                    RuntimeFilterSubscriptionRequest::new(consumer_contract),
                )
                .unwrap()
        else {
            panic!("installed blocking consumer must bind")
        };

        for producer_instance in [instance(37), instance(41)] {
            let RuntimeFilterBindOutcome::Bound(producer) = session
                .open_producer(
                    producer_instance,
                    RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
                )
                .unwrap()
            else {
                panic!("installed producer must bind")
            };
            producer
                .submit(
                    PartitionId::new(0),
                    ProducerSequence::new(0),
                    fixture.membership_contribution(),
                )
                .unwrap();
            producer
                .close_partition(PartitionId::new(0), ProducerSequence::new(1))
                .unwrap();
        }
        let second_contract =
            novarocks_execution::runtime_filter::RuntimeFilterProducerContract::membership(
                RuntimeFilterBindingId::new(8),
                RuntimeFilterChannelId::new(11),
                session.channel().execution_contract().clone(),
            )
            .unwrap();
        let RuntimeFilterBindOutcome::Bound(second) = session
            .open_producer(
                instance(43),
                RuntimeFilterProducerOpenRequest::new(second_contract, 1),
            )
            .unwrap()
        else {
            panic!("second installed producer binding must bind")
        };
        second
            .close_partition(PartitionId::new(0), ProducerSequence::new(0))
            .unwrap();

        assert!(
            subscription.try_outcome().is_none(),
            "no snapshot is published while a producer route stays open"
        );
    }

    #[test]
    fn multiple_consumer_bindings_resolve_their_own_blocking_and_live_slots() {
        let (session, _) = session();
        let blocking = RuntimeFilterConsumerContract::membership_blocking(
            RuntimeFilterBindingId::new(70),
            RuntimeFilterChannelId::new(11),
            session.channel().execution_contract().clone(),
        )
        .unwrap();
        let live = RuntimeFilterConsumerContract::membership_live(
            RuntimeFilterBindingId::new(71),
            RuntimeFilterChannelId::new(11),
            RuntimeFilterLateApplyGranularity::Row,
            session.channel().execution_contract().clone(),
        )
        .unwrap();
        assert!(matches!(
            session
                .subscribe(
                    instance(51),
                    RuntimeFilterSubscriptionRequest::new(blocking)
                )
                .unwrap(),
            RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(_))
        ));
        assert!(matches!(
            session
                .subscribe(instance(53), RuntimeFilterSubscriptionRequest::new(live))
                .unwrap(),
            RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Live(_))
        ));
    }

    #[test]
    fn producer_failure_fail_opens_every_consumer_binding() {
        let (session, fixture) = session();
        let RuntimeFilterBindOutcome::Bound(producer) = session
            .open_producer(
                instance(37),
                RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
            )
            .unwrap()
        else {
            panic!("installed producer must bind")
        };
        let blocking = RuntimeFilterConsumerContract::membership_blocking(
            RuntimeFilterBindingId::new(70),
            RuntimeFilterChannelId::new(11),
            session.channel().execution_contract().clone(),
        )
        .unwrap();
        let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(subscription)) =
            session
                .subscribe(
                    instance(51),
                    RuntimeFilterSubscriptionRequest::new(blocking),
                )
                .unwrap()
        else {
            panic!("installed blocking consumer must bind")
        };
        producer
            .fail(RuntimeFilterProducerFailure::ExecutionFailed)
            .unwrap();
        assert!(matches!(
            subscription.try_outcome(),
            Some(SnapshotAcquireOutcome::Unavailable(
                UnavailableReason::ProducerFailed
            ))
        ));
    }
}
