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

mod completeness;

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::Duration;

use novarocks_execution::runtime_filter::{
    LogicalVersion, RuntimeFilterChannelId, RuntimeFilterConsumerContract,
    RuntimeFilterLateApplyGranularity, RuntimeFilterSubscriptionRequest,
};

use super::*;
use crate::runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile};
use crate::runtime_filter::{
    domain::{BackendProducerInstall, CollectingWorkerRuntimeFilterEventObserver},
    fixture::{OrderedRuntimeFilterFixture, WorkerRuntimeFilterFixture},
};

fn instance(raw: i64) -> UniqueId {
    UniqueId::new(raw, raw + 1)
}

fn channel() -> (BackendChannelInstall, WorkerRuntimeFilterFixture) {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let schema = fixture.producer_contract().contract().clone();
    let producer = BackendProducerInstall::new(
        fixture.producer_contract(),
        [instance(37), instance(41), instance(43)],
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
    let channel = BackendChannelInstall::new(
        RuntimeFilterChannelId::new(11),
        schema,
        1024,
        Some(producer),
        [blocking, live],
        [],
    )
    .unwrap();
    (channel, fixture)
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
        1024,
        None,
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
    let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Blocking(subscription_pin)) =
        session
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
        1024,
        None,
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
fn only_authorized_content_demand_emits_empty_after_every_producer_closes() {
    use crate::runtime_filter::domain::{
        BackendMaterializationOwner, BackendOutboundMaterializationGroup,
        WorkerCoordinatorFeedbackPublication,
    };
    use novarocks_execution::runtime_filter::{
        RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics, RuntimeFilterProducerContract,
    };
    use novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain;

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

    for (authorized, announced) in [(false, 0), (true, 0), (true, 1)] {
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
        let profile =
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::EmptyDomain]), None)
                .unwrap();
        let channel = BackendChannelInstall::new(
            id,
            schema,
            1024,
            Some(
                BackendProducerInstall::new(producer.clone(), [instance(37), instance(41)], 1024)
                    .unwrap(),
            ),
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
                instance(37),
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
        if announced != 0 {
            // Every batch was lost in transit. Reporting the exact empty set
            // would prune content that the lost batches demanded.
            session
                .register_producer(
                    producer.binding_id(),
                    instance(37),
                    RuntimeFilterProducerOpenRequest::new(producer.clone(), 1),
                )
                .unwrap();
            session
                .close_partition(
                    producer.binding_id(),
                    instance(37),
                    PartitionId::new(0),
                    ProducerSequence::new(announced),
                )
                .unwrap();
            assert_eq!(
                feedback.0.lock().unwrap().as_slice(),
                [WorkerCoordinatorFeedbackOutcome::ProducerUnavailable]
            );
            continue;
        }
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
            let [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] = outcomes.as_slice()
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
            ContributionCodecExpectation, RuntimeFilterContribution as TypedContribution,
            encode_contribution,
        },
    };
    use novarocks_execution_types::{
        feedback_domain::RuntimeFilterFeedbackDomain, filter_domain::MembershipValues,
        filter_domain::ValueDomainDelta,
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
        let canonical =
            FilterMembershipSchema::try_new(&DataType::Boolean, FilterNullSemantics::NullSafeEqual)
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
        let task = instance(37);
        let identity = WorkerRuntimeFilterFixture::membership().identity();
        let channel = BackendChannelInstall::new(
            id,
            schema,
            1024,
            Some(BackendProducerInstall::new(producer.clone(), [task], 1024).unwrap()),
            [],
            [],
        )
        .unwrap();
        let publication = WorkerCoordinatorFeedbackPublication::new(
            task,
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
            let install = BackendParticipantInstall::new(identity, 1, [channel.clone()], routing);
            if owner == 1 {
                assert_eq!(
                    install.unwrap().channels()[&id]
                        .coordinator_feedback_publication()
                        .unwrap()
                        .task_key(),
                    task
                );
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
            RuntimeFilterContribution::new(RuntimeFilterContributionKind::Membership, digest, bytes)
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
                    RuntimeFilterFeedbackDomain::decode(bytes, &DataType::Boolean, budget).unwrap(),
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
        owned_complete_once_session(4096, profile.clone(), None, true);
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

impl BackendFilterDeliverySink for CollectingMaterializedDeliveries {
    fn send_membership(
        &self,
        _: novarocks_execution::runtime_filter::RuntimeFilterChannelId,
        _: RuntimeFilterBindingId,
        _: UniqueId,
        _: [u8; 32],
        _: Arc<[u8]>,
    ) -> Result<(), RuntimeFilterContractViolation> {
        panic!("test fixture has no remote aggregator")
    }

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
    local_consumer: bool,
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
    let route = BackendRouteEdgeId::new(101);
    let producer =
        BackendProducerInstall::new(fixture.producer_contract(), [instance(37)], 1024).unwrap();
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
        max_artifact_bytes,
        Some(producer),
        local_consumer.then_some(consumer),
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
            instance(37),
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
    session.set_filter_delivery_sink(deliveries.clone());
    (session, fixture, deliveries)
}

#[test]
fn complete_once_final_artifact_or_resource_unavailable_agrees_locally_and_remotely() {
    use crate::runtime_filter::artifact_query::WorkerMembershipQuery;
    use crate::runtime_filter::{
        codec::{artifact, leaf},
        domain::BackendEnvelopeKind,
    };
    use novarocks_connector_types::ConnectorScalarValue::Int64;
    use novarocks_execution::runtime_filter::{
        LivePollOutcome, MembershipBatchQuery, MembershipValuesRef, RuntimeFilterQuery,
    };

    for budget in [128, 4096] {
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .unwrap();
        let (session, fixture, deliveries) =
            owned_complete_once_session(budget, profile.clone(), None, true);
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
            let LivePollOutcome::Updated {
                snapshot,
                terminal: Some(LiveTerminal::Completed),
            } = subscription.poll_after(None)
            else {
                panic!("the complete artifact must reach the local consumer")
            };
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
            let RuntimeFilterQuery::Membership(local) = snapshot.query() else {
                panic!("expected a membership snapshot")
            };
            let remote = WorkerMembershipQuery::membership_typed(&bundle, &schema).unwrap();
            for query in [local.as_ref(), &remote as &dyn MembershipBatchQuery] {
                let mut hits = [0];
                query
                    .probe(MembershipValuesRef::Int64(&[9, 4, 3, 10]), &mut hits, None)
                    .unwrap();
                assert_eq!(hits, [0b0101]);
                assert_eq!(
                    query.non_null_range_may_match(&Int64(4), &Int64(8)),
                    Ok(false)
                );
                assert_eq!(
                    query.non_null_range_may_match(&Int64(4), &Int64(9)),
                    Ok(true)
                );
            }
        }
    }
}

#[test]
fn live_consumers_share_an_index_until_the_last_reader_of_a_version_exits() {
    use novarocks_execution::runtime_filter::{
        LivePollOutcome, MembershipValuesRef, RuntimeFilterQuery,
    };
    use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};

    let profile = ConsumerArtifactProfile::new(
        BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
        None,
    )
    .unwrap();
    let (session, fixture, _) = owned_complete_once_session(4096, profile, None, true);
    let subscribe = || {
        let contract = RuntimeFilterConsumerContract::membership_live(
            RuntimeFilterBindingId::new(71),
            RuntimeFilterChannelId::new(11),
            RuntimeFilterLateApplyGranularity::Batch,
            fixture.producer_contract().contract().clone(),
        )
        .unwrap();
        let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Live(subscription)) =
            session
                .subscribe(
                    instance(53),
                    RuntimeFilterSubscriptionRequest::new(contract),
                )
                .unwrap()
        else {
            panic!("installed consumer must bind")
        };
        subscription
    };
    let first = subscribe();
    let second = subscribe();
    // Start at the private publication boundary to supply two reduced versions
    // without changing completion policy for a real join.
    let publish = |version, keys: [i64; 2]| {
        session
            .publish_snapshot_to_consumers(
                &BackendReducedLogicalSnapshot::membership(
                    session.channel().channel_id(),
                    version,
                    ValueDomainDelta::new(MembershipValues::int64(keys), false),
                ),
                None,
            )
            .unwrap();
    };
    publish(LogicalVersion::FIRST, [3, 9]);
    let LivePollOutcome::Updated { snapshot: old, .. } = first.poll_after(None) else {
        panic!("missing first version")
    };
    let LivePollOutcome::Updated { snapshot: peer, .. } = second.poll_after(None) else {
        panic!("missing shared version")
    };
    assert!(Arc::ptr_eq(&old, &peer));
    let RuntimeFilterQuery::Membership(query) = old.query() else {
        panic!("expected membership")
    };
    let weak = Arc::downgrade(query);
    let probe = |snapshot: &RuntimeFilterSnapshot| {
        let RuntimeFilterQuery::Membership(query) = snapshot.query() else {
            panic!("expected membership")
        };
        let mut hits = [0];
        query
            .probe(MembershipValuesRef::Int64(&[3, 9, 11]), &mut hits, None)
            .unwrap();
        hits
    };
    assert_eq!(probe(&old), [0b011]);
    publish(LogicalVersion::new(2), [9, 11]);
    let LivePollOutcome::Updated { snapshot: new, .. } =
        first.poll_after(Some(LogicalVersion::FIRST))
    else {
        panic!("missing second version")
    };
    assert_eq!(probe(&new), [0b110]);
    drop(old);
    assert_eq!(probe(&peer), [0b011]);
    drop(peer);
    assert!(weak.upgrade().is_none());
}

#[test]
fn complete_once_feedback_range_includes_keys_after_artifact_exhaustion() {
    use novarocks_execution_types::{
        filter_domain::MembershipValues, filter_domain::ValueDomainDelta,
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
            ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
        let (session, fixture, deliveries) =
            owned_complete_once_session(128, profile.clone(), Some(budget), true);
        let feedback = Arc::new(Feedback::default());
        let sink: Arc<dyn WorkerCoordinatorFeedbackSink> = feedback.clone();
        if !reverse {
            session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
        }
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
        if reverse {
            assert!(feedback.0.lock().unwrap().is_empty());
            session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
        }
        session.set_coordinator_feedback_sink(Arc::downgrade(&sink));
        let receipts = feedback.0.lock().unwrap();
        let [WorkerCoordinatorFeedbackOutcome::CanonicalDomain(bytes)] = receipts.as_slice() else {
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
fn outbound_only_materialization_needs_no_local_membership_query() {
    use crate::runtime_filter::domain::BackendEnvelopeKind;
    use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};

    // This wire profile admits a value set but cannot install a local query.
    let profile =
        ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
    let (session, _, deliveries) = owned_complete_once_session(4096, profile, None, false);
    let reduced = BackendReducedLogicalSnapshot::membership(
        session.channel().channel_id(),
        LogicalVersion::FIRST,
        ValueDomainDelta::new(MembershipValues::int64([3, 9]), false),
    );
    session
        .publish_snapshot_to_consumers(&reduced, Some(LiveTerminal::Completed))
        .unwrap();
    let sent = deliveries.0.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].kind(), BackendEnvelopeKind::FinalArtifact);
}

#[test]
fn completed_materialization_rejects_artifact_query_contract_violation() {
    let profile =
        ConsumerArtifactProfile::new(BTreeSet::from([ArtifactKind::ValueSet]), None).unwrap();
    let (session, fixture, deliveries) = owned_complete_once_session(4096, profile, None, true);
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
    let fixture = OrderedRuntimeFilterFixture::ascending_int64();
    let channel = BackendChannelInstall::new(
        RuntimeFilterChannelId::new(11),
        fixture.contract(),
        4096,
        Some(
            BackendProducerInstall::new(fixture.producer_contract(), [instance(37)], 1024).unwrap(),
        ),
        [],
        [],
    )
    .unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let observer = Arc::new(BlockingFirstPublicationObserver {
        blocked: AtomicBool::new(false),
        entered: entered_tx,
        release: Mutex::new(release_rx),
    });
    let session = Arc::new(
        WorkerRuntimeFilterSession::from_channel_install(
            WorkerRuntimeFilterFixture::membership().identity(),
            channel,
            observer,
        )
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
    let first_contribution = fixture.update(9);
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
    let second_contribution = fixture.update(3);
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
fn a_partition_outside_its_task_or_already_closed_is_refused() {
    let (session, fixture) = session();
    let RuntimeFilterBindOutcome::Bound(producer) = session
        .open_producer(
            instance(37),
            RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 2),
        )
        .unwrap()
    else {
        panic!("installed producer must bind")
    };
    let (first, outside) = (PartitionId::new(0), PartitionId::new(2));
    let zero = ProducerSequence::new(0);
    let refused = |result: Result<RuntimeFilterSubmitOutcome, RuntimeFilterContractViolation>| {
        result.unwrap_err().kind()
    };
    assert_eq!(
        refused(producer.submit(outside, zero, fixture.membership_contribution())),
        RuntimeFilterContractViolationKind::InvalidPartitionCount
    );
    assert_eq!(
        refused(producer.close_partition(outside, zero)),
        RuntimeFilterContractViolationKind::InvalidPartitionCount
    );

    assert_eq!(
        producer.close_partition(first, zero).unwrap(),
        RuntimeFilterSubmitOutcome::AwaitingProducers
    );
    assert_eq!(
        refused(producer.submit(first, zero, fixture.membership_contribution())),
        RuntimeFilterContractViolationKind::SessionClosed
    );
    assert_eq!(
        refused(producer.close_partition(first, ProducerSequence::new(1))),
        RuntimeFilterContractViolationKind::SessionClosed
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

    for producer_instance in [instance(37), instance(41), instance(43)] {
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
    // A task that already closed does not turn the failure into a result.
    for another_task_closed in [false, true] {
        let (session, fixture) = session();
        let open = |task| {
            let RuntimeFilterBindOutcome::Bound(producer) = session
                .open_producer(
                    task,
                    RuntimeFilterProducerOpenRequest::new(fixture.producer_contract(), 1),
                )
                .unwrap()
            else {
                panic!("installed producer must bind")
            };
            producer
        };
        let producer = open(instance(37));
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
        if another_task_closed {
            assert_eq!(
                open(instance(41))
                    .close_partition(PartitionId::new(0), ProducerSequence::new(0))
                    .unwrap(),
                RuntimeFilterSubmitOutcome::AwaitingProducers
            );
        }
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
