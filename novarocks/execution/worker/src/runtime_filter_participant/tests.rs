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
    RuntimeFilterConsumerContract, RuntimeFilterExecutionContract, RuntimeFilterFinalDomain,
    RuntimeFilterFinalDomainOpenRequest, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
    RuntimeFilterProducerContract, RuntimeFilterProducerFailure, RuntimeFilterProducerOpenRequest,
    RuntimeFilterSubscriptionPin, RuntimeFilterSubscriptionRequest,
    SharedRuntimeFilterFinalDomainCompletion, SnapshotAcquireOutcome, UnavailableReason,
    contribution,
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
    BackendOutboundMaterializationGroup, BackendParticipantIdentity, BackendProducerOpenMetadata,
    BackendRemoteRoute, BackendRouteEdgeId, BackendRouteEndpoint, BackendRoutePeer,
    BackendRouteRole, BackendRoutingChannel, BackendRoutingEdge, BackendRoutingShard,
    WorkerRuntimeFilterSession,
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
        &contribution::ValueDomainDelta::new(contribution::MembershipValues::int64(values), false),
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
    assert!(
        snapshot.producer_streams().iter().all(|stream| {
            stream.latest_accepted_sequence() == Some(0) && stream.accepted() == 1
        })
    );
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
            novarocks_worker::runtime_filter::observation::RuntimeFilterChannelTerminal::Completed(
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
        [
            BackendEnvelopeKind::Contribution,
            BackendEnvelopeKind::ProducerClosed,
            BackendEnvelopeKind::ProducerUnavailable,
        ],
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
        novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Rejected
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
