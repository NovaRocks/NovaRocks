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

//! Join memberships require one complete result from each partition and
//! Task. Content demand still requires each batch named by the close.
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::filter_domain::MembershipValues;
use novarocks_execution_types::filter_domain::ValueDomainDelta;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, lane::CoverageError,
};

use super::*;
use crate::runtime_filter::codec::artifact;
use crate::runtime_filter::domain::{
    BackendEnvelopeKind, BackendMaterializationOwner, BackendOutboundMaterializationGroup,
};

const LOCAL_ROUTE: BackendRouteEdgeId = BackendRouteEdgeId::new(101);
const REMOTE_ROUTE: BackendRouteEdgeId = BackendRouteEdgeId::new(102);
const OTHER_REMOTE_ROUTE: BackendRouteEdgeId = BackendRouteEdgeId::new(103);
const FEEDBACK_BUDGET: usize = 1024;
/// The key carried by the contribution with the same sequence.
const KEYS: [i64; 3] = [7, 19, 23];

#[derive(Default)]
struct CollectingFeedback(Mutex<Vec<WorkerCoordinatorFeedbackOutcome>>);

impl WorkerCoordinatorFeedbackSink for CollectingFeedback {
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

/// What a consumer learned, without the artifact's encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Learned {
    Artifact,
    WithoutArtifact,
    Unavailable(UnavailableReason),
}

/// One channel with a consumer on this participant and another
/// consumer behind a remote route.
struct Filter {
    session: Arc<WorkerRuntimeFilterSession>,
    fixture: WorkerRuntimeFilterFixture,
    profiles: Vec<ConsumerArtifactProfile>,
    local: SharedRuntimeFilterSubscription,
    deliveries: Arc<CollectingMaterializedDeliveries>,
    feedback: Arc<CollectingFeedback>,
}

impl Filter {
    fn new(owner: BackendMaterializationOwner, tasks: &[UniqueId]) -> Self {
        Self::with(owner, tasks, ArtifactKind::ValueSet, None)
    }

    /// `other` is the only representation the second remote group accepts.
    fn with(
        owner: BackendMaterializationOwner,
        tasks: &[UniqueId],
        other: ArtifactKind,
        memory: Option<RuntimeFilterMemoryDelivery>,
    ) -> Self {
        Self::install(owner, tasks, other, memory, None)
    }

    fn join(tasks: &[UniqueId]) -> Self {
        Self::install(
            BackendMaterializationOwner::Aggregator,
            tasks,
            ArtifactKind::ValueSet,
            None,
            Some(false),
        )
    }

    fn install(
        owner: BackendMaterializationOwner,
        tasks: &[UniqueId],
        other: ArtifactKind,
        memory: Option<RuntimeFilterMemoryDelivery>,
        broadcast: Option<bool>,
    ) -> Self {
        let fixture = WorkerRuntimeFilterFixture::membership();
        let schema = fixture.producer_contract().contract().clone();
        let RuntimeFilterExecutionContract::Membership(membership) = &schema else {
            panic!("the fixture declares a membership")
        };
        let digest = membership.digest();
        let exact = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .unwrap();
        let other = ConsumerArtifactProfile::new(BTreeSet::from([other]), None).unwrap();
        let consumer_contract = RuntimeFilterConsumerContract::new(
            RuntimeFilterBindingId::new(70),
            RuntimeFilterChannelId::new(11),
            schema.clone(),
        );
        let channel = BackendChannelInstall::new(
            RuntimeFilterChannelId::new(11),
            schema,
            4096,
            Some(
                BackendProducerInstall::new(
                    fixture.producer_contract(),
                    tasks.iter().copied(),
                    1024,
                )
                .unwrap(),
            ),
            [BackendConsumerInstall::new(
                consumer_contract.clone(),
                exact.clone(),
                [LOCAL_ROUTE],
                [instance(51)],
            )
            .unwrap()],
            [
                BackendOutboundMaterializationGroup::new(
                    owner,
                    exact.clone(),
                    [LOCAL_ROUTE, REMOTE_ROUTE],
                )
                .unwrap(),
                BackendOutboundMaterializationGroup::new(
                    owner,
                    other.clone(),
                    [OTHER_REMOTE_ROUTE],
                )
                .unwrap(),
            ],
        )
        .unwrap()
        .with_coordinator_feedback_publication(
            WorkerCoordinatorFeedbackPublication::new(tasks[0], owner, digest, FEEDBACK_BUDGET)
                .unwrap(),
        )
        .unwrap();
        let channel = if let Some(broadcast) = broadcast {
            channel
                .with_membership_collection(broadcast, false, FEEDBACK_BUDGET, true)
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
            .unwrap()
            .with_memory_delivery(memory),
        );
        let deliveries = Arc::new(CollectingMaterializedDeliveries::default());
        session.set_filter_delivery_sink(deliveries.clone());
        let feedback = Arc::new(CollectingFeedback::default());
        let sink: Arc<dyn WorkerCoordinatorFeedbackSink> = feedback.clone();
        session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
        let RuntimeFilterBindOutcome::Bound(local) = session
            .subscribe(
                instance(51),
                RuntimeFilterSubscriptionRequest::new(consumer_contract),
            )
            .unwrap()
        else {
            panic!("the installed consumer binds")
        };
        Self {
            session,
            fixture,
            profiles: vec![exact, other],
            local,
            deliveries,
            feedback,
        }
    }

    fn open(&self, task: UniqueId, partitions: u32) -> SharedRuntimeFilterProducer {
        let RuntimeFilterBindOutcome::Bound(producer) = self
            .session
            .open_producer(
                task,
                RuntimeFilterProducerOpenRequest::new(self.fixture.producer_contract(), partitions),
            )
            .unwrap()
        else {
            panic!("the installed producer binds")
        };
        producer
    }

    /// Delivers one batch whose only key is `KEYS[sequence]`.
    fn deliver(
        &self,
        producer: &SharedRuntimeFilterProducer,
        partition: u32,
        sequence: u64,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        producer.submit(
            PartitionId::new(partition),
            ProducerSequence::new(sequence),
            self.fixture
                .membership_contribution_with_values([KEYS[sequence as usize]]),
        )
    }

    fn part(
        &self,
        producer: &SharedRuntimeFilterProducer,
        partition: u32,
        keys: &[i64],
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let RuntimeFilterExecutionContract::Membership(schema) =
            self.fixture.producer_contract().contract().clone()
        else {
            unreachable!()
        };
        let members = MembershipCollector::from_domain(
            schema,
            producer.membership_limits().unwrap(),
            domain(keys),
        )
        .unwrap();
        producer.finish_membership(PartitionId::new(partition), members)
    }

    /// Ends one partition the way a collector that gave up does.
    fn unconstrained(
        &self,
        producer: &SharedRuntimeFilterProducer,
        partition: u32,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let RuntimeFilterExecutionContract::Membership(schema) =
            self.fixture.producer_contract().contract().clone()
        else {
            unreachable!()
        };
        let members = MembershipCollector::from_domain(
            schema,
            producer.membership_limits().unwrap(),
            RuntimeFilterFeedbackDomain::All,
        )
        .unwrap();
        producer.finish_membership(PartitionId::new(partition), members)
    }

    fn receive(
        &self,
        task: UniqueId,
        domain: RuntimeFilterFeedbackDomain,
    ) -> Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation> {
        let contract = self.fixture.producer_contract();
        let RuntimeFilterExecutionContract::Membership(schema) = contract.contract() else {
            unreachable!()
        };
        self.session.receive_membership(
            contract.binding_id(),
            task,
            schema.digest(),
            &domain.encode_task_result(1024).unwrap(),
        )
    }

    fn local(&self) -> Option<Learned> {
        match self.local.poll_after(None) {
            LivePollOutcome::Updated {
                terminal: Some(LiveTerminal::Completed),
                ..
            } => Some(Learned::Artifact),
            LivePollOutcome::Idle {
                latest_version: None,
                terminal,
            } => terminal.map(|terminal| match terminal {
                LiveTerminal::CompletedWithoutArtifact => Learned::WithoutArtifact,
                LiveTerminal::Unavailable(reason) => Learned::Unavailable(reason),
                LiveTerminal::Completed => panic!("completed without its artifact"),
                LiveTerminal::Cancelled => panic!("cancelled"),
            }),
            LivePollOutcome::Updated { terminal, .. } => {
                panic!("a membership is published only once complete, got {terminal:?}")
            }
            LivePollOutcome::Idle { latest_version, .. } => {
                panic!("an unobserved artifact must be delivered, got {latest_version:?}")
            }
        }
    }

    /// The routes and conclusion of every outbound delivery, ordered by route.
    fn remote(&self) -> Vec<(Vec<BackendRouteEdgeId>, Learned)> {
        let mut remote = self
            .deliveries
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|delivery| {
                let learned = match delivery.kind() {
                    BackendEnvelopeKind::FinalArtifact => Learned::Artifact,
                    BackendEnvelopeKind::CompletedWithoutArtifact => Learned::WithoutArtifact,
                    BackendEnvelopeKind::Unavailable => {
                        let profile = self
                            .profiles
                            .iter()
                            .find(|profile| profile.id().bytes() == delivery.schema_digest())
                            .expect("a delivery names one installed profile");
                        Learned::Unavailable(
                            artifact::decode_unavailable(
                                delivery.payload(),
                                &delivery.schema_digest(),
                                profile,
                                artifact::max_encoded_len_for_artifact_budget(4096).unwrap(),
                            )
                            .unwrap(),
                        )
                    }
                    kind => panic!("unexpected delivery {kind:?}"),
                };
                (delivery.route_edge_ids().to_vec(), learned)
            })
            .collect::<Vec<_>>();
        remote.sort_by(|left, right| left.0.cmp(&right.0));
        remote
    }

    fn feedback(&self) -> Vec<WorkerCoordinatorFeedbackOutcome> {
        self.feedback.0.lock().unwrap().clone()
    }

    /// Whether the Coordinator learned, exactly once, that nothing is constrained.
    fn reported_unconstrained(&self) -> bool {
        matches!(
            self.feedback().as_slice(),
            [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)]
                if RuntimeFilterFeedbackDomain::decode(bytes, &DataType::Int64, FEEDBACK_BUDGET)
                    .unwrap()
                    == RuntimeFilterFeedbackDomain::All
        )
    }

    /// The exact keys reported to the Coordinator by a completed membership.
    fn published_keys(&self) -> MembershipValues {
        let feedback = self.feedback();
        let [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] = feedback.as_slice() else {
            panic!("one completed membership must be reported, got {feedback:?}")
        };
        match RuntimeFilterFeedbackDomain::decode(bytes, &DataType::Int64, FEEDBACK_BUDGET).unwrap()
        {
            RuntimeFilterFeedbackDomain::Exact(domain) => domain.values().clone(),
            domain => panic!("the small membership stays exact, got {domain:?}"),
        }
    }
}

/// Every outbound group learns `learned` exactly once.
fn every_remote_group(learned: Learned) -> Vec<(Vec<BackendRouteEdgeId>, Learned)> {
    vec![
        (vec![LOCAL_ROUTE, REMOTE_ROUTE], learned),
        (vec![OTHER_REMOTE_ROUTE], learned),
    ]
}

#[test]
fn a_membership_missing_any_batch_is_abandoned() {
    let remote = |owner| match owner {
        BackendMaterializationOwner::Aggregator => {
            every_remote_group(Learned::Unavailable(UnavailableReason::IncompleteCoverage))
        }
        // Another participant may still send a complete copy.
        BackendMaterializationOwner::DirectSource => Vec::new(),
    };
    let mut observed = Vec::new();
    let mut expected = Vec::new();
    for owner in [
        BackendMaterializationOwner::Aggregator,
        BackendMaterializationOwner::DirectSource,
    ] {
        for (arrived, announced) in [
            (&[1][..], 2), // the first batch is lost
            (&[0, 2], 3),  // a middle batch is lost
            (&[0], 2),     // the last batch is lost
            (&[], 1),      // every batch is lost, which is not an empty set
        ] {
            let filter = Filter::new(owner, &[instance(37)]);
            let producer = filter.open(instance(37), 1);
            for &sequence in arrived {
                filter.deliver(&producer, 0, sequence).unwrap();
            }
            let close =
                producer.close_partition(PartitionId::new(0), ProducerSequence::new(announced));
            observed.push((
                (owner, arrived, announced),
                close.unwrap(),
                filter.local(),
                filter.remote(),
                filter.feedback(),
            ));
            expected.push((
                (owner, arrived, announced),
                RuntimeFilterSubmitOutcome::CompletedWithoutArtifact,
                Some(Learned::Unavailable(UnavailableReason::IncompleteCoverage)),
                remote(owner),
                vec![WorkerCoordinatorFeedbackOutcome::ProducerUnavailable],
            ));
        }
    }
    assert_eq!(observed, expected);
}

#[test]
fn a_membership_with_every_batch_is_published_once() {
    // Per partition: the sequences in arrival order and the announced count.
    type Partition = (&'static [u64], u64);
    let rows: [(&[Partition], &[i64]); 3] = [
        (&[(&[0, 1], 2)], &[7, 19]),
        (&[(&[0, 0, 1], 2)], &[7, 19]),
        (&[(&[], 0), (&[0], 1)], &[7]),
    ];
    for (partitions, keys) in rows {
        let filter = Filter::new(BackendMaterializationOwner::Aggregator, &[instance(37)]);
        let producer = filter.open(instance(37), partitions.len() as u32);
        let mut last = None;
        for (partition, (arrived, announced)) in partitions.iter().enumerate() {
            assert_eq!(filter.local(), None);
            for &sequence in *arrived {
                filter
                    .deliver(&producer, partition as u32, sequence)
                    .unwrap();
            }
            last = Some(
                producer
                    .close_partition(
                        PartitionId::new(partition as u32),
                        ProducerSequence::new(*announced),
                    )
                    .unwrap(),
            );
        }
        assert_eq!(last, Some(RuntimeFilterSubmitOutcome::PendingFinalSnapshot));
        assert_eq!(filter.local(), Some(Learned::Artifact));
        assert_eq!(filter.remote(), every_remote_group(Learned::Artifact));
        assert_eq!(
            filter.published_keys(),
            MembershipValues::int64(keys.iter().copied())
        );
    }

    // An ordinary join filter has nothing to publish without any key.
    let filter = Filter::new(BackendMaterializationOwner::Aggregator, &[instance(37)]);
    let producer = filter.open(instance(37), 2);
    for partition in 0..2 {
        assert_eq!(filter.local(), None);
        producer
            .close_partition(PartitionId::new(partition), ProducerSequence::new(0))
            .unwrap();
    }
    assert_eq!(filter.local(), Some(Learned::WithoutArtifact));
    assert_eq!(
        filter.remote(),
        every_remote_group(Learned::WithoutArtifact)
    );
    assert_eq!(
        filter.feedback(),
        [WorkerCoordinatorFeedbackOutcome::ReductionUnavailable]
    );
}

#[test]
fn a_membership_waits_for_every_partition_of_every_expected_task() {
    let filter = Filter::new(
        BackendMaterializationOwner::Aggregator,
        &[instance(37), instance(41)],
    );
    let first = filter.open(instance(37), 2);
    filter.deliver(&first, 0, 0).unwrap();
    for (partition, announced) in [(0, 1), (1, 0)] {
        assert_eq!(
            first
                .close_partition(
                    PartitionId::new(partition),
                    ProducerSequence::new(announced)
                )
                .unwrap(),
            RuntimeFilterSubmitOutcome::AwaitingProducers
        );
        assert_eq!(
            (filter.local(), filter.remote(), filter.feedback()),
            (None, Vec::new(), Vec::new())
        );
    }

    let second = filter.open(instance(41), 1);
    second
        .submit(
            PartitionId::new(0),
            ProducerSequence::new(0),
            filter.fixture.membership_contribution_with_values([19]),
        )
        .unwrap();
    assert_eq!(filter.local(), None);
    second
        .close_partition(PartitionId::new(0), ProducerSequence::new(1))
        .unwrap();
    assert_eq!(filter.local(), Some(Learned::Artifact));
    assert_eq!(filter.remote(), every_remote_group(Learned::Artifact));
    assert_eq!(filter.published_keys(), MembershipValues::int64([7, 19]));
}

#[test]
fn a_direct_sender_completes_with_only_its_own_task() {
    // Every participant of a broadcast build holds the complete key set, so its
    // roster names only the local task.
    let filter = Filter::new(BackendMaterializationOwner::DirectSource, &[instance(37)]);
    let producer = filter.open(instance(37), 1);
    for sequence in 0..2 {
        filter.deliver(&producer, 0, sequence).unwrap();
    }
    assert_eq!(filter.local(), None);
    producer
        .close_partition(PartitionId::new(0), ProducerSequence::new(2))
        .unwrap();
    assert_eq!(filter.local(), Some(Learned::Artifact));
    assert_eq!(filter.remote(), every_remote_group(Learned::Artifact));
    assert_eq!(filter.published_keys(), MembershipValues::int64([7, 19]));
}

#[test]
fn a_missing_batch_abandons_the_filter_before_other_tasks_close() {
    let filter = Filter::new(
        BackendMaterializationOwner::Aggregator,
        &[instance(37), instance(41)],
    );
    let first = filter.open(instance(37), 1);
    let second = filter.open(instance(41), 1);
    filter.deliver(&first, 0, 1).unwrap();
    assert_eq!(
        first
            .close_partition(PartitionId::new(0), ProducerSequence::new(2))
            .unwrap(),
        RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
    );
    let abandoned = (
        Some(Learned::Unavailable(UnavailableReason::IncompleteCoverage)),
        every_remote_group(Learned::Unavailable(UnavailableReason::IncompleteCoverage)),
        vec![WorkerCoordinatorFeedbackOutcome::ProducerUnavailable],
    );
    assert_eq!(
        (filter.local(), filter.remote(), filter.feedback()),
        abandoned
    );

    assert_eq!(
        filter.deliver(&second, 0, 0).unwrap_err().kind(),
        RuntimeFilterContractViolationKind::SessionClosed
    );
    assert_eq!(
        second
            .close_partition(PartitionId::new(0), ProducerSequence::new(1))
            .unwrap(),
        RuntimeFilterSubmitOutcome::TerminalNoop
    );
    assert_eq!(
        (filter.local(), filter.remote(), filter.feedback()),
        abandoned
    );
}

#[test]
fn an_expected_task_may_fail_before_its_first_batch() {
    for another_task_opened in [false, true] {
        let filter = Filter::new(
            BackendMaterializationOwner::Aggregator,
            &[instance(37), instance(41)],
        );
        if another_task_opened {
            filter.open(instance(37), 1);
        }
        let binding = filter.fixture.producer_contract().binding_id();
        let fail = || {
            filter.session.fail(
                binding,
                instance(41),
                RuntimeFilterProducerFailure::UpstreamUnavailable,
            )
        };
        assert_eq!(
            fail().unwrap(),
            RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
        );
        assert_eq!(
            filter.local(),
            Some(Learned::Unavailable(UnavailableReason::ProducerFailed))
        );
        assert_eq!(
            filter.feedback(),
            [WorkerCoordinatorFeedbackOutcome::ProducerUnavailable]
        );
        assert_eq!(fail().unwrap(), RuntimeFilterSubmitOutcome::TerminalNoop);
        assert_eq!(
            filter
                .session
                .register_producer(
                    binding,
                    instance(37),
                    RuntimeFilterProducerOpenRequest::new(filter.fixture.producer_contract(), 1),
                )
                .unwrap_err()
                .kind(),
            RuntimeFilterContractViolationKind::SessionClosed
        );
    }
}

#[test]
fn the_aggregator_announces_failure_to_remote_consumers() {
    // A group that accepts no exact set only learns that it gets no artifact.
    for (other, other_reason) in [
        (ArtifactKind::ValueSet, UnavailableReason::ProducerFailed),
        (
            ArtifactKind::Bitset,
            UnavailableReason::MaterializationFailed,
        ),
    ] {
        let filter = Filter::with(
            BackendMaterializationOwner::Aggregator,
            &[instance(37)],
            other,
            None,
        );
        let producer = filter.open(instance(37), 1);
        filter.deliver(&producer, 0, 0).unwrap();
        for _ in 0..2 {
            producer
                .fail(RuntimeFilterProducerFailure::ExecutionFailed)
                .unwrap();
            assert_eq!(
                filter.remote(),
                [
                    (
                        vec![LOCAL_ROUTE, REMOTE_ROUTE],
                        Learned::Unavailable(UnavailableReason::ProducerFailed)
                    ),
                    (vec![OTHER_REMOTE_ROUTE], Learned::Unavailable(other_reason)),
                ]
            );
        }
    }
}

#[test]
fn a_direct_sender_keeps_its_failure_local() {
    let filter = Filter::new(BackendMaterializationOwner::DirectSource, &[instance(37)]);
    let producer = filter.open(instance(37), 1);
    filter.deliver(&producer, 0, 0).unwrap();
    producer
        .fail(RuntimeFilterProducerFailure::ExecutionFailed)
        .unwrap();
    assert_eq!(
        filter.local(),
        Some(Learned::Unavailable(UnavailableReason::ProducerFailed))
    );
    assert_eq!(filter.remote(), []);
}

#[test]
fn a_task_outside_the_roster_cannot_fail_the_filter() {
    let filter = Filter::new(BackendMaterializationOwner::Aggregator, &[instance(37)]);
    let fail = || {
        filter
            .session
            .fail(
                filter.fixture.producer_contract().binding_id(),
                instance(99),
                RuntimeFilterProducerFailure::ExecutionFailed,
            )
            .unwrap_err()
            .kind()
    };
    assert_eq!(
        fail(),
        RuntimeFilterContractViolationKind::UnauthorizedBinding
    );
    let producer = filter.open(instance(37), 1);
    assert_eq!(
        fail(),
        RuntimeFilterContractViolationKind::UnauthorizedBinding
    );
    filter.deliver(&producer, 0, 0).unwrap();
    producer
        .close_partition(PartitionId::new(0), ProducerSequence::new(1))
        .unwrap();
    assert_eq!(filter.local(), Some(Learned::Artifact));
    assert_eq!(filter.published_keys(), MembershipValues::int64([7]));
}

#[test]
fn a_recorded_memory_failure_outranks_a_missing_batch() {
    let manager = LocalMemoryManager::for_worker(1 << 25, 0, 1 << 24).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let memory = RuntimeFilterMemoryDelivery::for_context(
        query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Named("RuntimeFilter"),
            )
            .unwrap(),
    );
    let filter = Filter::with(
        BackendMaterializationOwner::Aggregator,
        &[instance(37)],
        ArtifactKind::ValueSet,
        Some(memory.clone()),
    );
    let producer = filter.open(instance(37), 1);
    filter.deliver(&producer, 0, 1).unwrap();
    memory.report_context_failure(CoverageError::ScopeRefused);
    let original = memory.failure().unwrap().failure_fact();

    let error = producer
        .close_partition(PartitionId::new(0), ProducerSequence::new(2))
        .unwrap_err();
    assert_eq!(
        error.kind(),
        RuntimeFilterContractViolationKind::ResourceLimit
    );
    assert_eq!(error.failure_fact(), original);
    // The query fails with the original cause instead of losing its filter.
    assert_eq!(filter.local(), None);
    assert_eq!(filter.remote(), []);
    assert_eq!(filter.feedback(), []);
}

#[test]
fn an_ordered_bound_completes_after_a_lost_update() {
    let fixture = OrderedRuntimeFilterFixture::ascending_int64();
    let producer_contract = fixture.producer_contract();
    let consumer_contract = fixture.consumer_contract();
    let profile = ConsumerArtifactProfile::new_ordered_range(fixture.order().digest()).unwrap();
    let channel = BackendChannelInstall::new(
        producer_contract.channel_id(),
        fixture.contract(),
        4096,
        Some(BackendProducerInstall::new(producer_contract.clone(), [instance(37)], 1024).unwrap()),
        [BackendConsumerInstall::new(
            consumer_contract.clone(),
            profile.clone(),
            [LOCAL_ROUTE],
            [instance(53)],
        )
        .unwrap()],
        [BackendOutboundMaterializationGroup::new(
            BackendMaterializationOwner::Aggregator,
            profile,
            [LOCAL_ROUTE],
        )
        .unwrap()],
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
    let RuntimeFilterBindOutcome::Bound(live) = session
        .subscribe(
            instance(53),
            RuntimeFilterSubscriptionRequest::new(consumer_contract),
        )
        .unwrap()
    else {
        panic!("the installed consumer binds")
    };
    let RuntimeFilterBindOutcome::Bound(producer) = session
        .open_producer(
            instance(37),
            RuntimeFilterProducerOpenRequest::new(producer_contract, 1),
        )
        .unwrap()
    else {
        panic!("the installed producer binds")
    };
    // The update with sequence 1 never arrives.
    for (sequence, bound) in [(0, 9), (2, 5)] {
        producer
            .submit(
                PartitionId::new(0),
                ProducerSequence::new(sequence),
                fixture.update(bound),
            )
            .unwrap();
    }
    assert_eq!(
        producer
            .close_partition(PartitionId::new(0), ProducerSequence::new(3))
            .unwrap(),
        RuntimeFilterSubmitOutcome::PendingFinalSnapshot
    );
    let LivePollOutcome::Updated { snapshot, terminal } = live.poll_after(None) else {
        panic!("the received bounds stay published")
    };
    assert_eq!(snapshot.logical_version(), LogicalVersion::new(2));
    assert_eq!(terminal, Some(LiveTerminal::Completed));
}

fn domain(keys: &[i64]) -> RuntimeFilterFeedbackDomain {
    RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
        MembershipValues::int64(keys.iter().copied()),
        false,
    ))
}

#[test]
fn membership_waits_for_partitions_and_tasks_and_rejects_changed_results() {
    let a = instance(37);
    let b = instance(41);
    for remote_first in [false, true] {
        let f = Filter::join(&[a, b]);
        let local = f.open(a, 2);
        let remote = || {
            f.receive(b, domain(&[19, 23])).unwrap();
            assert_eq!(
                f.receive(b, domain(&[19, 23])).unwrap(),
                RuntimeFilterSubmitOutcome::Duplicate
            );
            assert!(f.receive(b, domain(&[42])).is_err());
            assert!(
                f.session
                    .fail(
                        f.fixture.producer_contract().binding_id(),
                        b,
                        RuntimeFilterProducerFailure::Cancelled
                    )
                    .is_err()
            );
        };
        if remote_first {
            remote();
        }
        f.part(&local, 0, &[7, 19]).unwrap();
        assert_eq!(
            f.part(&local, 0, &[7, 19]).unwrap(),
            RuntimeFilterSubmitOutcome::Duplicate
        );
        assert!(f.part(&local, 0, &[]).is_err());
        assert!(f.part(&local, 2, &[]).is_err());
        let pending = || {
            assert_eq!(f.local(), None);
            assert!(f.remote().is_empty() && f.feedback().is_empty());
        };
        pending();
        f.part(&local, 1, &[]).unwrap();
        if !remote_first {
            pending();
            remote();
        }
        assert_eq!(f.local(), Some(Learned::Artifact));
        assert_eq!(f.remote(), every_remote_group(Learned::Artifact));
        assert_eq!(f.published_keys(), MembershipValues::int64([7, 19, 23]));
        assert_eq!(
            f.part(&local, 1, &[]).unwrap(),
            RuntimeFilterSubmitOutcome::Duplicate
        );
        assert_eq!(f.feedback().len(), 1);
    }
}

#[test]
fn ordinary_empty_is_exact_only_after_complete_coverage() {
    let a = instance(37);
    let f = Filter::join(&[a]);
    let producer = f.open(a, 2);
    f.part(&producer, 1, &[]).unwrap();
    assert!(f.feedback().is_empty());
    f.part(&producer, 0, &[]).unwrap();
    assert_eq!(f.local(), Some(Learned::Artifact));
    assert_eq!(f.published_keys(), MembershipValues::int64([]));
    assert!(
        !f.session
            .channel()
            .coordinator_feedback_publication()
            .unwrap()
            .publishes_exact_empty_membership()
    );
}

#[test]
fn one_unusable_task_prevents_partial_membership_and_late_success() {
    let a = instance(37);
    let b = instance(41);
    for failed in [true, false] {
        let f = Filter::join(&[a, b]);
        let local = f.open(a, 2);
        f.part(&local, 0, &[7]).unwrap();
        let binding = f.fixture.producer_contract().binding_id();
        if failed {
            let fail = |reason| f.session.fail(binding, b, reason);
            fail(RuntimeFilterProducerFailure::Cancelled).unwrap();
            assert_eq!(
                fail(RuntimeFilterProducerFailure::Cancelled).unwrap(),
                RuntimeFilterSubmitOutcome::Duplicate
            );
            assert!(fail(RuntimeFilterProducerFailure::ExecutionFailed).is_err());
            assert!(matches!(
                f.feedback().as_slice(),
                [WorkerCoordinatorFeedbackOutcome::ProducerUnavailable]
            ));
        } else {
            f.receive(b, RuntimeFilterFeedbackDomain::All).unwrap();
            let feedback = f.feedback();
            let [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] = feedback.as_slice()
            else {
                panic!("missing All")
            };
            assert_eq!(
                RuntimeFilterFeedbackDomain::decode(bytes, &DataType::Int64, FEEDBACK_BUDGET)
                    .unwrap(),
                RuntimeFilterFeedbackDomain::All
            );
        }
        assert!(f.receive(b, domain(&[7])).is_err());
        f.part(&local, 1, &[19]).unwrap();
        assert_eq!(f.feedback().len(), 1);
        assert!(
            f.remote()
                .iter()
                .all(|(_, outcome)| !matches!(outcome, Learned::Artifact))
        );
    }
}

#[test]
fn broadcast_sends_complete_artifacts_but_keeps_unavailable_groups_local() {
    let a = instance(37);
    for broadcast in [false, true] {
        let f = Filter::install(
            BackendMaterializationOwner::DirectSource,
            &[a],
            ArtifactKind::Bitset,
            None,
            Some(broadcast),
        );
        let producer = f.open(a, 1);
        f.part(&producer, 0, &[7]).unwrap();
        assert_eq!(f.local(), Some(Learned::Artifact));
        assert_eq!(f.published_keys(), MembershipValues::int64([7]));
        let mut expected = vec![(vec![LOCAL_ROUTE, REMOTE_ROUTE], Learned::Artifact)];
        if !broadcast {
            expected.push((
                vec![OTHER_REMOTE_ROUTE],
                Learned::Unavailable(UnavailableReason::MaterializationFailed),
            ));
        }
        assert_eq!(f.remote(), expected);
    }
}
#[test]
fn local_membership_publication_checks_query_memory_before_visibility() {
    use crate::runtime_filter::participant::tests::with_publication_memory;

    for over_limit in [false, true] {
        with_publication_memory(over_limit, |memory| {
            let filter = Filter::with(
                BackendMaterializationOwner::DirectSource,
                &[instance(37)],
                ArtifactKind::ValueSet,
                Some(memory.clone()),
            );
            // Enter the local publication boundary after reduction has completed.
            let reduced = BackendReducedLogicalSnapshot::membership(
                filter.session.channel().channel_id(),
                LogicalVersion::FIRST,
                ValueDomainDelta::new(MembershipValues::int64(KEYS), false),
            );
            let result = filter
                .session
                .publish_snapshot_to_consumers(&reduced, Some(LiveTerminal::Completed));
            if over_limit {
                let error = result.unwrap_err();
                assert_eq!(
                    error.kind(),
                    RuntimeFilterContractViolationKind::ResourceLimit
                );
                assert_eq!(
                    error.failure_fact(),
                    memory.failure().unwrap().failure_fact()
                );
                assert_eq!(filter.local(), None);
                assert!(filter.remote().is_empty());
            } else {
                result.unwrap();
                assert_eq!(filter.local(), Some(Learned::Artifact));
                assert_eq!(filter.remote(), every_remote_group(Learned::Artifact));
            }
        });
    }
}

#[test]
fn a_recorded_memory_failure_refuses_a_complete_partition() {
    let manager = LocalMemoryManager::for_worker(1 << 25, 0, 1 << 24).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let memory = RuntimeFilterMemoryDelivery::for_context(
        query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Named("RuntimeFilter"),
            )
            .unwrap(),
    );
    let filter = Filter::install(
        BackendMaterializationOwner::Aggregator,
        &[instance(37)],
        ArtifactKind::ValueSet,
        Some(memory.clone()),
        Some(false),
    );
    let producer = filter.open(instance(37), 1);

    memory.report_context_failure(CoverageError::ScopeRefused);
    let original = memory.failure().unwrap().failure_fact();

    let error = filter.part(&producer, 0, &[7]).unwrap_err();
    assert_eq!(
        error.kind(),
        RuntimeFilterContractViolationKind::ResourceLimit
    );
    assert_eq!(error.failure_fact(), original);
    // The query fails with the original cause instead of losing its filter.
    assert_eq!(filter.local(), None);
    assert_eq!(filter.remote(), []);
    assert_eq!(filter.feedback(), []);
}

#[test]
fn an_absorbing_partition_ends_only_its_own_union() {
    let f = Filter::join(&[instance(37), instance(41)]);
    let a = f.open(instance(37), 2);
    let b = f.open(instance(41), 1);
    f.unconstrained(&a, 0).unwrap();
    assert_eq!(
        a.fail(RuntimeFilterProducerFailure::Cancelled).unwrap(),
        RuntimeFilterSubmitOutcome::TerminalNoop
    );
    assert_eq!(
        f.part(&b, 0, &[230]).unwrap(),
        RuntimeFilterSubmitOutcome::TerminalNoop
    );
    assert_eq!(f.feedback().len(), 1);
    assert_eq!(
        f.local(),
        Some(Learned::Unavailable(UnavailableReason::ResourceLimit))
    );
}

#[test]
fn an_unconstrained_partition_concludes_while_the_rest_still_builds() {
    let a = instance(37);
    let b = instance(41);
    for others_first in [false, true] {
        let f = Filter::join(&[a, b]);
        let local = f.open(a, 3);
        if others_first {
            f.part(&local, 1, &[7]).unwrap();
            f.receive(b, domain(&[19])).unwrap();
        }
        assert!(f.local().is_none() && f.feedback().is_empty());
        f.unconstrained(&local, 0).unwrap();
        let concluded = || {
            assert!(f.reported_unconstrained());
            assert_eq!(
                f.local(),
                Some(Learned::Unavailable(UnavailableReason::ResourceLimit))
            );
            assert_eq!(
                f.remote(),
                every_remote_group(Learned::Unavailable(UnavailableReason::ResourceLimit))
            );
        };
        concluded();
        // Replays and later partitions meet the original terminal rules.
        assert_eq!(
            f.unconstrained(&local, 0).unwrap(),
            RuntimeFilterSubmitOutcome::Duplicate
        );
        assert!(f.part(&local, 0, &[7]).is_err());
        assert_eq!(
            f.part(&local, 2, &[]).unwrap(),
            RuntimeFilterSubmitOutcome::TerminalNoop
        );
        // A Driver of the same Task that binds now finds its channel closed.
        let contract = f.fixture.producer_contract();
        assert_eq!(
            f.session
                .register_producer(
                    contract.binding_id(),
                    a,
                    RuntimeFilterProducerOpenRequest::new(contract, 3),
                )
                .unwrap_err()
                .kind(),
            RuntimeFilterContractViolationKind::SessionClosed
        );
        concluded();
    }
}

#[test]
fn an_unconstrained_broadcast_replica_leaves_remote_groups_to_other_replicas() {
    let a = instance(37);
    let f = Filter::install(
        BackendMaterializationOwner::DirectSource,
        &[a],
        ArtifactKind::ValueSet,
        None,
        Some(true),
    );
    let producer = f.open(a, 2);
    f.unconstrained(&producer, 1).unwrap();
    assert!(f.reported_unconstrained());
    assert_eq!(
        f.local(),
        Some(Learned::Unavailable(UnavailableReason::ResourceLimit))
    );
    assert!(f.remote().is_empty());
}
