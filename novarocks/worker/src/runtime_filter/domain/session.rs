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
    BackendMaterializationOwner, BackendOutboundMaterializationGroup, BackendParticipantIdentity,
    BackendProducerInstall, BackendProducerStreamIdentity, BackendReducedLogicalDomain,
    BackendReducedLogicalSnapshot, BackendReductionApply, BackendReductionState,
    BackendReductionStateError, BackendRouteEdgeId, BackendSubscriptionError,
    BackendSubscriptionGroup, MAX_RUNTIME_FILTER_PRODUCER_PARTITIONS_PER_INSTANCE,
    WorkerCoordinatorFeedbackPublication, WorkerRuntimeFilterEvent,
    WorkerRuntimeFilterEventObserver,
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
            None => return self.abandon(install, UnavailableReason::IncompleteCoverage),
            Some(false) => return Ok(RuntimeFilterSubmitOutcome::CoverageStillPossible),
            Some(true) => {}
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

    /// Fails one producer binding and fail-opens its consumers via the typed
    /// Execution unavailable outcome. No evaluator effect is made. An expected
    /// task may fail before it opened a partition or sent a batch.
    pub fn fail(
        &self,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        _reason: RuntimeFilterProducerFailure,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let install = self.producer_install(binding_id)?;
        if !install.expected_tasks().contains(&task_key) {
            return Err(contract_violation(
                RuntimeFilterContractViolationKind::UnauthorizedBinding,
                "producer fragment instance is not authorized by the Backend installation",
            ));
        }
        {
            let mut progress = self
                .producer_progress
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(binding) = progress.get_mut(&binding_id) {
                if binding.terminal.is_some() {
                    return Ok(RuntimeFilterSubmitOutcome::TerminalNoop);
                }
                binding.terminal = Some(BackendProducerBindingTerminal::Failed);
            } else {
                self.prepare_delivery(|| {
                    progress.reserve(1);
                    Ok(())
                })?;
                progress.insert(
                    binding_id,
                    BackendProducerBindingProgress {
                        terminal: Some(BackendProducerBindingTerminal::Failed),
                        ..Default::default()
                    },
                );
            }
        }
        self.abandon(install, UnavailableReason::ProducerFailed)
    }

    /// Announces that this filter will never have a complete result. The
    /// aggregator is the only source for its remote consumers, so it tells them
    /// too. A direct sender stays silent because another participant may still
    /// send them a complete copy.
    fn abandon(
        &self,
        install: &BackendProducerInstall,
        reason: UnavailableReason,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        self.mark_impossible(install.coverage_witness());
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
        self.send_terminal_to_groups(terminal, |_| true)
    }

    fn send_terminal_to_groups(
        &self,
        terminal: LiveTerminal,
        notifies: impl Fn(&BackendOutboundMaterializationGroup) -> bool,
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
mod tests;
