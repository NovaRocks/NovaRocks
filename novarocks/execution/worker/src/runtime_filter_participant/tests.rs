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
    RuntimeFilterConsumerContract, RuntimeFilterExecutionContract, RuntimeFilterMembershipSchema,
    RuntimeFilterNullSemantics, RuntimeFilterProducerContract, RuntimeFilterProducerFailure,
    RuntimeFilterProducerOpenRequest, RuntimeFilterSubscriptionPin,
    RuntimeFilterSubscriptionRequest, SharedRuntimeFilterProducer, SnapshotAcquireOutcome,
    UnavailableReason,
};
use novarocks_execution_types::QueryId;
use novarocks_rpc_codec::lifecycle::AttemptId;

use super::*;
use crate::runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile};
use crate::runtime_filter::codec::artifact as artifact_codec;
use crate::runtime_filter::domain::{
    BackendChannelInstall, BackendConsumerInstall, BackendIngressDedupe,
    BackendMaterializationOwner, BackendOutboundMaterializationGroup, BackendParticipantIdentity,
    BackendProducerOpenMetadata, BackendRemoteRoute, BackendRouteEdgeId, BackendRouteEndpoint,
    BackendRoutePeer, BackendRouteRole, BackendRoutingChannel, BackendRoutingEdge,
    BackendRoutingShard, WorkerRuntimeFilterSession,
};
use crate::runtime_filter::fixture::WorkerRuntimeFilterFixture;
use crate::runtime_filter_sender::{
    WorkerRuntimeFilterSinkCompletion, WorkerRuntimeFilterSinkSubmitOutcome,
};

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
                crate::runtime_filter::domain::BackendAcceptStatus::Accepted
                    | crate::runtime_filter::domain::BackendAcceptStatus::Duplicate
            ),
            "remote envelope rejected: {:?}",
            result.rejection_reason()
        );
        let replay = self.target.dispatch_envelope((*envelope).clone());
        assert!(
            matches!(
                replay.status(),
                crate::runtime_filter::domain::BackendAcceptStatus::Accepted
                    | crate::runtime_filter::domain::BackendAcceptStatus::Duplicate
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
    WorkerRuntimeFilterRetryPolicy::new(Duration::from_millis(1), 3, Duration::from_secs(1))
        .expect("test transport policy")
}

fn endpoint(port: i32) -> RuntimeEndpoint {
    RuntimeEndpoint::new("127.0.0.1", port).expect("valid endpoint")
}

fn membership_channel(
    binding_id: u32,
    channel_id: u32,
    tasks: impl IntoIterator<Item = UniqueId>,
) -> (RuntimeFilterProducerContract, BackendChannelInstall) {
    let schema = RuntimeFilterMembershipSchema::new(
        &DataType::Int64,
        RuntimeFilterNullSemantics::NeverMatches,
    )
    .expect("Int64 membership schema is supported");
    let contract = RuntimeFilterExecutionContract::Membership(schema);
    let producer = RuntimeFilterProducerContract::membership(
        novarocks_execution::runtime_filter::RuntimeFilterBindingId::new(binding_id),
        RuntimeFilterChannelId::new(channel_id),
        contract.clone(),
    )
    .expect("membership producer contract is valid");
    let channel = BackendChannelInstall::new(
        producer.channel_id(),
        contract,
        4096,
        Some(
            crate::runtime_filter::domain::BackendProducerInstall::new(
                producer.clone(),
                tasks,
                1024,
            )
            .expect("membership producer install"),
        ),
        [],
        [],
    )
    .expect("membership channel install");
    (producer, channel)
}

fn membership_participant() -> (
    Arc<RuntimeFilterParticipant>,
    RuntimeFilterProducerContract,
    UniqueId,
) {
    let participant_identity = BackendParticipantIdentity::new(UniqueId::new(701, 703), 23);
    let task_key = UniqueId::new(709, 711);
    let (producer, channel) = membership_channel(71, 73, [task_key]);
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
        .expect("membership routing channel")],
    )
    .expect("membership routing install");
    let install = BackendParticipantInstall::new(participant_identity, 1, [channel], routing)
        .expect("membership participant install");
    let observation = RuntimeFilterObservationEmitter::from_install(&install, None);
    let session = Arc::new(
        WorkerRuntimeFilterSession::from_channel_install(
            participant_identity,
            install.channels()[&producer.channel_id()].clone(),
            observation.clone(),
        )
        .expect("membership Backend session"),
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
    .expect("membership participant");
    (participant, producer, task_key)
}

fn open_producer(
    participant: &Arc<RuntimeFilterParticipant>,
    producer: RuntimeFilterProducerContract,
    task_key: UniqueId,
) -> RuntimeFilterBindOutcome<SharedRuntimeFilterProducer> {
    participant
        .session_for_task(execution_id(), task_key, true)
        .expect("participant session")
        .expect("required participant session")
        .open_producer(RuntimeFilterProducerOpenRequest::new(producer, 1))
        .expect("the installed producer is authorized")
}

// A compiled fragment binds the session only for exactly the bindings
// installed for its own instance: the participant hosts producer 71 for
// instance (709, 711) and nothing for any other instance.
#[test]
fn a_fragment_session_requires_exactly_the_bindings_installed_for_its_instance() {
    let (participant, producer, task_key) = membership_participant();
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
        let error = match participant.session_for_task_bindings(execution_id(), instance, &bindings)
        {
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
    let (left, left_channel) = membership_channel(71, 73, [first, shared]);
    let (right, right_channel) = membership_channel(u32::MAX, 97, [second, shared]);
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
            .open_producer(RuntimeFilterProducerOpenRequest::new(right, 1))
            .is_err()
    );

    let old_index = Arc::downgrade(&participant.bindings);
    participant
        .close(QueryTerminationReason::QueryTerminationLocalFailure)
        .unwrap();
    drop(participant);
    assert!(old_index.upgrade().is_none());
    let (replacement, producer, task) = membership_participant();
    assert!(
        replacement
            .session_for_task_bindings(execution_id(), second, &BTreeSet::new())
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        sessions[0]
            .open_producer(RuntimeFilterProducerOpenRequest::new(left, 1))
            .unwrap(),
        RuntimeFilterBindOutcome::Unavailable(UnavailableReason::RouteUnavailable)
    ));
    assert!(matches!(
        open_producer(&replacement, producer, task),
        RuntimeFilterBindOutcome::Bound(_)
    ));
}

#[test]
fn terminal_prepare_seals_one_idempotent_observation_proof() {
    let (participant, producer, _) = membership_participant();
    let first =
        participant.prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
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

    let second =
        participant.prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
    assert_eq!(second, first, "terminal proof is frozen exactly once");
    assert_eq!(
        participant.capture_runtime_filter_observation(),
        first,
        "late writes cannot alter the retained terminal proof"
    );
}

#[test]
fn terminal_prepare_preserves_completed_channel_during_cancellation() {
    let (participant, producer, _) = membership_participant();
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

    let first =
        participant.prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
    let channel = first
        .channels()
        .iter()
        .find(|candidate| candidate.identity() == channel)
        .expect("installed channel is retained");
    assert_eq!(
        channel.terminal(),
        Some(
            crate::runtime_filter::observation::RuntimeFilterChannelTerminal::Completed(
                LogicalVersion::FIRST
            )
        )
    );
    assert_eq!(channel.completed(), 1);
    assert_eq!(channel.cancelled(), 0);

    let second =
        participant.prepare_terminal_capture(QueryTerminationReason::QueryTerminationLocalFailure);
    assert_eq!(
        second, first,
        "repeated cancellation capture preserves the same completed proof"
    );
}

#[test]
fn a_cancelled_participant_opens_no_producer() {
    let (participant, producer, task_key) = membership_participant();
    let RuntimeFilterBindOutcome::Bound(opened) =
        open_producer(&participant, producer.clone(), task_key)
    else {
        panic!("the installed producer binds")
    };
    assert_eq!(
        opened
            .fail(RuntimeFilterProducerFailure::Cancelled)
            .expect("producer failure is admitted"),
        novarocks_execution::runtime_filter::RuntimeFilterSubmitOutcome::CompletedWithoutArtifact
    );

    participant
        .close(QueryTerminationReason::QueryTerminationLocalFailure)
        .expect("participant cancellation");
    assert!(matches!(
        open_producer(&participant, producer, task_key),
        RuntimeFilterBindOutcome::Unavailable(UnavailableReason::RouteUnavailable)
    ));
}

#[test]
fn direct_source_materialization_reaches_remote_blocking_consumer() {
    use crate::runtime_filter::domain::WorkerCoordinatorFeedbackPublication;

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
        source_instance,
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
        4096,
        Some(
            crate::runtime_filter::domain::BackendProducerInstall::new(
                producer.clone(),
                [source_instance],
                4096,
            )
            .expect("source producer"),
        ),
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
        4096,
        None,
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
    let target_observation = RuntimeFilterObservationEmitter::from_install(&target_install, None);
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
    let source_observation = RuntimeFilterObservationEmitter::from_install(&source_install, None);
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
    assert!(source.feedback_bindings(scan_instance).is_none());
    assert!(source.feedback_bindings(source_instance).is_some());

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
    let SnapshotAcquireOutcome::Published(first) = &outcome else {
        panic!("expected remote membership")
    };
    let Some(SnapshotAcquireOutcome::Published(second)) = subscription.try_outcome() else {
        panic!("the blocking subscription must retain the same artifact")
    };
    assert!(Arc::ptr_eq(first, &second));
    use novarocks_execution::runtime_filter::{MembershipValuesRef, RuntimeFilterQuery};
    for (snapshot, input, expected) in [(first, [3, 4], 1), (&second, [8, 9], 2)] {
        let RuntimeFilterQuery::Membership(query) = snapshot.query() else {
            panic!("expected membership")
        };
        let mut hits = [0];
        query
            .probe(MembershipValuesRef::Int64(&input), &mut hits, None)
            .unwrap();
        assert_eq!(hits, [expected]);
    }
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
                Some(crate::runtime_filter::observation::RuntimeFilterConsumerOutcome::Acquired)
            )
    }));
}

pub(crate) fn inbound_install(
    identity: BackendParticipantIdentity,
    membership: bool,
) -> (BackendParticipantInstall, WorkerRuntimeFilterEnvelope) {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let producer = fixture.producer_contract();
    let source_instance = UniqueId::new(101, 102);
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
        if membership {
            vec![
                BackendEnvelopeKind::TaskMembership,
                BackendEnvelopeKind::ProducerUnavailable,
            ]
        } else {
            vec![
                BackendEnvelopeKind::Contribution,
                BackendEnvelopeKind::ProducerClosed,
                BackendEnvelopeKind::ProducerUnavailable,
            ]
        },
    )
    .expect("inbound contribution route");
    let channel = BackendChannelInstall::new(
        producer.channel_id(),
        producer.contract().clone(),
        4096,
        Some(
            crate::runtime_filter::domain::BackendProducerInstall::new(
                producer.clone(),
                [source_instance],
                4096,
            )
            .expect("producer install"),
        ),
        [],
        [],
    )
    .expect("aggregator channel");
    let channel = if membership {
        channel
            .with_membership_collection(false, false, 0, false)
            .unwrap()
    } else {
        channel
    };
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
    let envelope = if membership {
        use novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain;
        WorkerRuntimeFilterEnvelope::new(
            BackendEnvelopeKind::TaskMembership,
            identity,
            producer.channel_id(),
            WorkerRpcRouteIdentity::producer_instance(
                BackendRpcProducerInstanceRouteIdentity::new(
                    producer.binding_id(),
                    source_instance,
                ),
            ),
            None,
            None,
            contribution.contract_digest(),
            RuntimeFilterFeedbackDomain::All
                .encode_task_result(4096)
                .unwrap(),
        )
        .unwrap()
    } else {
        WorkerRuntimeFilterEnvelope::new(
            BackendEnvelopeKind::Contribution,
            identity,
            producer.channel_id(),
            WorkerRpcRouteIdentity::contribution(WorkerRpcContributionRouteIdentity::new(
                producer.binding_id(),
                source_instance,
                novarocks_execution::runtime_filter::PartitionId::new(0),
                crate::runtime_filter::domain::BackendTransportSequence::new(0),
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
    inbound_participant(observer, false)
}
fn inbound_participant(
    observer: Option<Arc<dyn WorkerRuntimeFilterEventObserver>>,
    membership: bool,
) -> (Arc<RuntimeFilterParticipant>, WorkerRuntimeFilterEnvelope) {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let identity = fixture.identity();
    let (install, envelope) = inbound_install(identity, membership);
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
        crate::runtime_filter::domain::BackendAcceptStatus::Accepted
    );
    assert_eq!(
        participant.dispatch_envelope(envelope.clone()).status(),
        crate::runtime_filter::domain::BackendAcceptStatus::Duplicate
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
fn a_producer_failure_is_accepted_as_the_first_message() {
    let (participant, contribution) = inbound_contribution_participant(None);
    let route = contribution.route_identity().as_contribution().unwrap();
    let failure = WorkerRuntimeFilterEnvelope::new(
        BackendEnvelopeKind::ProducerUnavailable,
        WorkerRuntimeFilterFixture::membership().identity(),
        contribution.channel_id(),
        WorkerRpcRouteIdentity::producer_instance(BackendRpcProducerInstanceRouteIdentity::new(
            route.producer_binding_id(),
            route.task_key(),
        )),
        None,
        None,
        [0; 32],
        Arc::<[u8]>::from(producer_codec::encode_producer_failure(
            RuntimeFilterProducerFailure::UpstreamUnavailable,
        )),
    )
    .expect("producer failure envelope");

    assert_eq!(
        participant.dispatch_envelope(failure.clone()),
        BackendIngressResult::accepted()
    );
    assert_eq!(
        participant.dispatch_envelope(failure),
        BackendIngressResult::duplicate()
    );
    assert_eq!(
        participant.dispatch_envelope(contribution).status(),
        crate::runtime_filter::domain::BackendAcceptStatus::Rejected
    );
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
    let closed_before_callback_exited = close_done.recv_timeout(Duration::from_millis(50)).is_ok();
    // Release and join both original calls before asserting the negative
    // observation, including when a regression lets close finish early.
    proceed.send(()).unwrap();
    assert_eq!(
        dispatch.join().unwrap().status(),
        crate::runtime_filter::domain::BackendAcceptStatus::Accepted,
    );
    close.join().unwrap().unwrap();
    assert!(!closed_before_callback_exited);
    let refused = participant.dispatch_envelope(envelope);
    assert_eq!(
        refused.status(),
        crate::runtime_filter::domain::BackendAcceptStatus::Rejected,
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
        4096,
        None,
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
    let target_observation = RuntimeFilterObservationEmitter::from_install(&target_install, None);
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
            crate::runtime_filter::domain::BackendTransportSequence::new(1),
        )),
        None,
        None,
        *frame.profile_digest(),
        Arc::<[u8]>::from(frame.payload()),
    )
    .expect("delivery envelope");

    assert!(matches!(
        rejected_target.dispatch_envelope(envelope.clone()).status(),
        crate::runtime_filter::domain::BackendAcceptStatus::Rejected
    ));
    assert!(subscription.try_outcome().is_none());
    assert!(matches!(
        target.dispatch_envelope(envelope).status(),
        crate::runtime_filter::domain::BackendAcceptStatus::Accepted
    ));
    assert!(matches!(
        subscription.try_outcome(),
        Some(SnapshotAcquireOutcome::Unavailable(
            novarocks_execution::runtime_filter::UnavailableReason::MaterializationFailed
        ))
    ));
}

#[test]
fn membership_rejects_wrong_digests_malformed_bytes_and_conflicting_task_results() {
    use crate::runtime_filter::domain::BackendAcceptStatus;
    use novarocks_execution_types::{
        feedback_domain::RuntimeFilterFeedbackDomain as Domain,
        filter_domain::{MembershipValues, ValueDomainDelta},
    };
    let (participant, frame) = inbound_participant(None, true);
    let send = |digest, bytes: Vec<u8>| {
        participant
            .dispatch_envelope(
                WorkerRuntimeFilterEnvelope::new(
                    frame.kind(),
                    frame.participant(),
                    frame.channel_id(),
                    *frame.route_identity(),
                    None,
                    None,
                    digest,
                    bytes,
                )
                .unwrap(),
            )
            .status()
    };
    let digest = *frame.schema_digest();
    let mut wrong = digest;
    wrong[0] ^= 1;
    assert_eq!(
        send(wrong, frame.payload().to_vec()),
        BackendAcceptStatus::Rejected
    );
    assert_eq!(send(digest, vec![1]), BackendAcceptStatus::Rejected);
    let exact = Domain::Exact(ValueDomainDelta::new(
        MembershipValues::int64([7, 230]),
        false,
    ))
    .encode_task_result(4096)
    .unwrap();
    assert_eq!(send(digest, exact.clone()), BackendAcceptStatus::Accepted);
    assert_eq!(
        send(digest, frame.payload().to_vec()),
        BackendAcceptStatus::Rejected
    );
    assert_eq!(send(digest, exact), BackendAcceptStatus::Duplicate);
}

#[test]
fn one_task_delivery_for_any_page_count_and_no_ack_for_a_lost_result() {
    use crate::runtime_filter::domain::BackendAcceptStatus;
    use novarocks_execution::runtime_filter::{PartitionId, membership::MembershipCollector};
    use novarocks_execution_types::{
        feedback_domain::RuntimeFilterFeedbackDomain,
        filter_domain::{MembershipValues, ValueDomainDelta},
    };
    struct Buffer(std::sync::Mutex<Vec<WorkerRuntimeFilterEnvelope>>);
    impl WorkerRuntimeFilterEnvelopeSink for Buffer {
        fn try_send(
            &self,
            _: BackendRemoteRoute,
            item: BackendRpcRuntimeFilterTransportEnvelope,
        ) -> WorkerRuntimeFilterSinkSubmitOutcome {
            self.0.lock().unwrap().push((*item.into_parts().0).clone());
            WorkerRuntimeFilterSinkSubmitOutcome::Submitted
        }
        fn try_recv_completion(&self) -> Option<WorkerRuntimeFilterSinkCompletion> {
            None
        }
        fn shutdown(&self) {}
    }
    for pages in [1, 64] {
        let task = UniqueId::new(101, 102);
        let fixture = WorkerRuntimeFilterFixture::membership();
        let identity = fixture.identity();
        let producer = fixture.producer_contract();
        let binding = producer.binding_id();
        let channel_id = producer.channel_id();
        let source = BackendRouteRole::Producer(binding);
        let edge = BackendRoutingEdge::new(
            BackendRouteEdgeId::new(501),
            BackendRouteEndpoint::new(1, source).unwrap(),
            BackendRouteEndpoint::new(2, BackendRouteRole::Aggregator).unwrap(),
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: 2,
                endpoint: endpoint(9072),
            },
            [
                BackendEnvelopeKind::TaskMembership,
                BackendEnvelopeKind::ProducerUnavailable,
            ],
        )
        .unwrap();
        let routing =
            BackendRoutingShard::new(
                identity,
                1,
                [BackendRoutingChannel::new(
                    channel_id,
                    [source],
                    [],
                    [edge],
                    [((binding, task), 1)],
                )
                .unwrap()],
            )
            .unwrap();
        let channel = BackendChannelInstall::new(
            channel_id,
            producer.contract().clone(),
            4096,
            Some(
                crate::runtime_filter::domain::BackendProducerInstall::new(
                    producer.clone(),
                    [task],
                    4096,
                )
                .unwrap(),
            ),
            [],
            [],
        )
        .unwrap()
        .with_membership_collection(false, true, 0, false)
        .unwrap();
        let install =
            BackendParticipantInstall::new(identity, 1, [channel.clone()], routing).unwrap();
        let observation = RuntimeFilterObservationEmitter::from_install(&install, None);
        let session = Arc::new(
            WorkerRuntimeFilterSession::from_channel_install(
                identity,
                channel,
                observation.clone(),
            )
            .unwrap(),
        );
        let buffer = Arc::new(Buffer(Default::default()));
        let participant = RuntimeFilterParticipant::from_test_parts(
            execution_id(),
            install,
            observation,
            transport_policy(),
            BTreeMap::from([(binding, session)]),
            BTreeMap::new(),
            buffer.clone(),
        )
        .unwrap();
        let RuntimeFilterBindOutcome::Bound(handle) =
            open_producer(&participant, producer.clone(), task)
        else {
            panic!("missing sender")
        };
        let RuntimeFilterExecutionContract::Membership(schema) = producer.contract() else {
            unreachable!()
        };
        let mut members =
            MembershipCollector::new(schema.clone(), handle.membership_limits().unwrap()).unwrap();
        let page: arrow::array::ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![7, 230]));
        for _ in 0..pages {
            members.append(&page).unwrap();
        }
        handle
            .finish_membership(PartitionId::new(0), members)
            .unwrap();
        let mut buffered = buffer.0.lock().unwrap();
        assert_eq!(buffered.len(), 1);
        let frame = buffered.pop().unwrap();
        assert_eq!(frame.kind(), BackendEnvelopeKind::TaskMembership);
        assert!(frame.producer_open().is_none());
        assert_eq!(
            frame
                .route_identity()
                .as_producer_instance()
                .unwrap()
                .task_key(),
            task
        );
        assert_eq!(
            RuntimeFilterFeedbackDomain::decode_task_result(
                frame.payload(),
                &DataType::Int64,
                4096
            )
            .unwrap(),
            RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
                MembershipValues::int64([7, 230]),
                false
            ))
        );
        let snapshot = participant.capture_runtime_filter_observation();
        assert_eq!(snapshot.transport_routes().len(), 1);
        let route = &snapshot.transport_routes()[0];
        assert_eq!((route.sent(), route.acked()), (1, 0));
        let (receiver, _) = inbound_participant(None, true);
        if pages == 1 {
            drop(frame);
            receiver
                .close(QueryTerminationReason::QueryTerminationLocalFailure)
                .unwrap();
        } else {
            assert_eq!(
                receiver.dispatch_envelope(frame.clone()).status(),
                BackendAcceptStatus::Accepted
            );
            assert_eq!(
                receiver.dispatch_envelope(frame).status(),
                BackendAcceptStatus::Duplicate
            );
        }
    }
}
