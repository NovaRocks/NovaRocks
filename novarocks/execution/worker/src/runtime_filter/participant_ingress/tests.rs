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

//! Observe the private decode and reservation boundary with real delivery frames.
use super::*;
use crate::runtime_filter::{
    artifact::{ArtifactKind, ConsumerArtifactProfile},
    domain::{
        BackendAcceptStatus, BackendChannelInstall, BackendConsumerInstall, BackendRouteEndpoint,
        BackendRoutePeer, BackendRoutingChannel, BackendRoutingEdge, BackendRoutingShard,
        CollectingWorkerRuntimeFilterEventObserver,
    },
    fixture::WorkerRuntimeFilterFixture,
    materializer::{MaterializationAdmission, MaterializationOutcome, materialize_membership},
    participant::tests::with_publication_memory,
};
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution::runtime_filter::{
    LivePollOutcome, LogicalVersion, RuntimeFilterBindOutcome, RuntimeFilterConsumerContract,
    RuntimeFilterLateApplyGranularity, RuntimeFilterSubscriptionPin,
    RuntimeFilterSubscriptionRequest,
};
use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
use std::collections::BTreeSet;

const FIRST: BackendRouteEdgeId = BackendRouteEdgeId::new(501);
const SECOND: BackendRouteEdgeId = BackendRouteEdgeId::new(502);

#[test]
fn remote_membership_checks_memory_before_commit_and_retains_one_broadcast_copy() {
    let fixture = WorkerRuntimeFilterFixture::membership();
    let producer = fixture.producer_contract();
    let channel_id = producer.channel_id();
    let binding = RuntimeFilterBindingId::new(70);
    let task = UniqueId::new(201, 202);
    let contract = RuntimeFilterConsumerContract::membership_live(
        binding,
        channel_id,
        RuntimeFilterLateApplyGranularity::Batch,
        producer.contract().clone(),
    )
    .unwrap();
    let profile = ConsumerArtifactProfile::new(
        BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
        None,
    )
    .unwrap();
    let channel = BackendChannelInstall::new(
        channel_id,
        producer.contract().clone(),
        4096,
        None,
        [
            BackendConsumerInstall::new(contract.clone(), profile.clone(), [FIRST, SECOND], [task])
                .unwrap(),
        ],
        [],
    )
    .unwrap();
    let inbound = [(FIRST, 1), (SECOND, 3)].map(|(route, sender)| {
        BackendRoutingEdge::new(
            route,
            BackendRouteEndpoint::new(sender, BackendRouteRole::Producer(producer.binding_id()))
                .unwrap(),
            BackendRouteEndpoint::new(2, BackendRouteRole::Consumer(binding)).unwrap(),
            BackendRoutePeer::Remote {
                worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
                participant_id: sender,
                endpoint: RuntimeEndpoint::new("127.0.0.1", 9070 + sender as i32).unwrap(),
            },
            [BackendEnvelopeKind::FinalArtifact],
        )
        .unwrap()
    });
    let routes = BackendRoutingChannel::new(
        channel_id,
        [BackendRouteRole::Consumer(binding)],
        inbound,
        [],
        [],
    )
    .unwrap();
    let install = BackendParticipantInstall::new(
        fixture.identity(),
        2,
        [channel.clone()],
        BackendRoutingShard::new(fixture.identity(), 2, [routes]).unwrap(),
    )
    .unwrap();
    let RuntimeFilterExecutionContract::Membership(schema) = producer.contract() else {
        panic!("expected a membership contract")
    };
    let MaterializationOutcome::Published(bundle) = materialize_membership(
        channel_id.get(),
        &ValueDomainDelta::new(MembershipValues::int64([3, 9]), false),
        schema,
        LogicalVersion::FIRST,
        &profile,
        MaterializationAdmission::new(4096),
    ) else {
        panic!("the artifact must fit before testing query memory")
    };
    let encoded = artifact_codec::encode_artifact_bundle(
        &bundle,
        artifact_codec::ArtifactDecodeExpectation {
            profile: &profile,
            schema,
            order_contract: None,
        },
        4096,
    )
    .unwrap();
    let frame = || {
        DeliveryIngressFrame::new(
            BackendEnvelopeKind::FinalArtifact,
            *encoded.profile_digest(),
            encoded.payload(),
        )
    };
    let route = BackendDeliveryRouteIdentity::new(
        BackendChannelIdentity::new(install.participant(), binding, channel_id),
        FIRST,
        BackendTransportSequence::new(0),
    );
    let (exact, content) = delivery_digests(&frame());

    // Observe the query through a weak reference at the private prepare boundary.
    // The actual ingress verdict and subscription state are checked below.
    with_publication_memory(true, |memory| {
        let session = WorkerRuntimeFilterSession::from_channel_install(
            fixture.identity(),
            channel.clone(),
            Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
        )
        .unwrap();
        let consumer = &session.channel().consumers()[&binding];
        let mut prepared = None;
        let result = memory.prepare(|| {
            let candidate = decode_delivery(binding, &session, consumer, &frame())?;
            let SnapshotAcquireOutcome::Published(snapshot) = &candidate else {
                panic!("expected a decoded candidate")
            };
            let RuntimeFilterQuery::Membership(query) = snapshot.query() else {
                panic!("expected membership")
            };
            prepared = Some(Arc::downgrade(query));
            Ok::<_, BackendIngressResult>(candidate)
        });
        assert!(result.is_err());
        assert!(prepared.expect("candidate constructed").upgrade().is_none());
    });

    for over_limit in [true, false] {
        with_publication_memory(over_limit, |memory| {
            let session = Arc::new(
                WorkerRuntimeFilterSession::from_channel_install(
                    fixture.identity(),
                    channel.clone(),
                    Arc::new(CollectingWorkerRuntimeFilterEventObserver::default()),
                )
                .unwrap()
                .with_memory_delivery(Some(memory.clone())),
            );
            let RuntimeFilterBindOutcome::Bound(RuntimeFilterSubscriptionPin::Live(pin)) = session
                .subscribe(
                    task,
                    RuntimeFilterSubscriptionRequest::new(contract.clone()),
                )
                .unwrap()
            else {
                panic!("expected a live consumer")
            };
            let sessions = BTreeMap::from([(binding, session.clone())]);
            let dedupe = BackendIngressDedupe::new(16);
            let send = |edge, sequence| {
                dispatch_delivery_frame(
                    &install,
                    &sessions,
                    &dedupe,
                    Some(memory),
                    DeliveryIngressRoute::new(
                        channel_id,
                        edge,
                        BackendTransportSequence::new(sequence),
                    ),
                    frame(),
                )
            };
            if over_limit {
                let verdict = send(FIRST, 0);
                assert_eq!(verdict.status(), BackendAcceptStatus::Rejected);
                assert_eq!(verdict.rejection_reason(), Some(WORK_PUBLICATION_REJECTION));
                assert_eq!(dedupe.committed_replay(route, exact), None);
                assert!(matches!(
                    pin.poll_after(None),
                    LivePollOutcome::Idle {
                        latest_version: None,
                        terminal: None,
                    }
                ));
                return;
            }

            // Two deliveries get past the replay check before either commits.
            // Park the first decoded candidate across the other's publication.
            assert_eq!(dedupe.committed_replay(route, exact), None);
            let consumer = &session.channel().consumers()[&binding];
            let SnapshotAcquireOutcome::Published(loser) =
                decode_delivery(binding, &session, consumer, &frame()).unwrap()
            else {
                panic!("expected a decoded candidate")
            };
            let RuntimeFilterQuery::Membership(query) = loser.query() else {
                panic!("expected membership")
            };
            let discarded = Arc::downgrade(query);
            let verdict = send(FIRST, 0);
            assert_eq!(
                verdict.status(),
                BackendAcceptStatus::Accepted,
                "{:?}",
                verdict.rejection_reason()
            );
            let LivePollOutcome::Updated {
                snapshot: original,
                terminal: Some(LiveTerminal::Completed),
            } = pin.poll_after(None)
            else {
                panic!("expected a committed final snapshot")
            };
            assert!(matches!(
                dedupe.prepare_delivery(route, Some(loser.logical_version()), true, exact, content),
                BackendDeliveryPreparation::Duplicate
            ));
            drop(loser);
            assert!(discarded.upgrade().is_none());

            assert_eq!(send(FIRST, 0).status(), BackendAcceptStatus::Duplicate);
            assert_eq!(send(FIRST, 1).status(), BackendAcceptStatus::Duplicate);
            let alias = BackendDeliveryRouteIdentity::new(
                route.channel(),
                FIRST,
                BackendTransportSequence::new(1),
            );
            assert_eq!(
                dedupe.committed_replay(alias, exact),
                Some(BackendDeliveryAdmission::Duplicate)
            );
            assert_eq!(send(SECOND, 0).status(), BackendAcceptStatus::Accepted);
            let LivePollOutcome::Updated {
                snapshot: retained,
                terminal: Some(LiveTerminal::Completed),
            } = pin.poll_after(None)
            else {
                panic!("a replay must preserve completion")
            };
            assert!(Arc::ptr_eq(&original, &retained));
        });
    }
}
