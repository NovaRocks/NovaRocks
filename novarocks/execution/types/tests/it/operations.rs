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

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::task_execution::descriptor::{ExchangeTopology, TaskDescriptor};
use novarocks_execution_types::task_execution::domain::{
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, DomainVersion, ExchangeEdgeId, PlanNodeId, SplitOffer, SplitSequence,
    TaskDomainKind,
};
use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
use novarocks_execution_types::task_execution::status::{AbortCause, CancelReason};
use novarocks_execution_types::{
    AbortNodeExecution, AdvanceNodeExecutionDomain, CancelTask, CreateTask, CredentialUpdate,
    FetchTaskDynamicFilters, GetFinalTaskInfo, NodeExecutionCreationHeader,
    NodeExecutionDomainUpdate, OperationKind, ReleaseNodeExecution, RequestError,
    SplitAssignmentIntent, TaskDomainUpdate, UpdateTask,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug)]
struct FakeContent(u8);

impl CodecOwnedContent for FakeContent {
    fn fingerprint(&self) -> ContentFingerprint {
        ContentFingerprint::from_bytes([self.0; 16])
    }

    fn encoded_len(&self) -> usize {
        64
    }
}

/// A stand-in secret. The sentinel must never appear in any rendering.
struct FakeSecret(&'static str);

const SECRET_SENTINEL: &str = "NOVAROCKS_SECRET_SENTINEL";

impl ConfidentialContent for FakeSecret {
    fn encoded_len(&self) -> usize {
        self.0.len()
    }

    fn matches(&self, other: &dyn ConfidentialContent) -> bool {
        self.encoded_len() == other.encoded_len()
    }
}

fn content() -> Arc<dyn CodecOwnedContent> {
    content_with(5)
}

fn content_with(fingerprint: u8) -> Arc<dyn CodecOwnedContent> {
    Arc::new(FakeContent(fingerprint))
}

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).expect("nonzero"))
        .expect("nonzero query")
}

fn task(id: u32, backend: WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        execution(),
        StageId::new(1).expect("nonzero stage"),
        TaskId::new(id).expect("nonzero task"),
        backend,
    )
}

fn descriptor(identity: TaskIdentity) -> TaskDescriptor {
    TaskDescriptor::new(
        identity,
        novarocks_cluster_types::CoordinatorProcessId::try_from_bytes(
            identity.worker_process_id().to_bytes(),
        )
        .unwrap(),
        NonZeroUsize::new(1).expect("nonzero"),
        ExchangeTopology::default(),
    )
}

fn credential() -> CredentialUpdate {
    CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        Arc::new(FakeSecret(SECRET_SENTINEL)),
    )
}

#[test]
fn a_create_request_takes_its_identity_from_its_required_descriptor() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let coordinator =
        novarocks_cluster_types::CoordinatorProcessId::try_from_bytes(backend.to_bytes()).unwrap();
    let identity = task(1, backend);
    let node_execution = NodeExecutionRef::new(execution(), coordinator, backend);

    let request = CreateTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        descriptor(identity),
    );
    assert_eq!(request.identity(), identity);
    assert_eq!(request.node_execution(), node_execution);
    assert_eq!(request.envelope().kind(), OperationKind::CreateTask);
    assert_eq!(request.envelope().max_wait().get(), Duration::from_secs(15));
}

#[test]
fn a_create_deployment_does_not_match_a_different_worker() {
    let identity = task(1, novarocks_cluster_types::testkit::worker_process_id());
    let create = CreateTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        descriptor(identity),
    );
    let wrong = NodeExecutionRef::new(
        execution(),
        create.node_execution().coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    assert_ne!(create.node_execution(), wrong);
    assert!(create.identity().verify_node_execution(wrong).is_err());
}

#[test]
fn an_update_must_carry_at_least_one_domain_change() {
    let identity = task(1, novarocks_cluster_types::testkit::worker_process_id());
    assert_eq!(
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            TaskDomainUpdate::CloseExchangeDestination {
                destinations: vec![]
            }
        )
        .expect_err("an empty withdrawal is meaningless"),
        RequestError::EmptyDestinationSet
    );
    assert_eq!(
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            TaskDomainUpdate::OpenExchangeEdges { edges: Vec::new() }
        )
        .expect_err("an edge-open must name an edge"),
        RequestError::EmptyEdgeSet
    );

    let request = UpdateTask::try_new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity,
        TaskDomainUpdate::OpenExchangeEdges {
            edges: vec![ExchangeEdgeId::new(1).expect("nonzero")],
        },
    )
    .expect("legal update");
    assert_eq!(request.identity(), identity);
    assert_eq!(request.envelope().kind(), OperationKind::UpdateTask);
    assert_eq!(request.envelope().max_wait().get(), Duration::from_secs(5));
    assert_eq!(request.domain().kind(), TaskDomainKind::OpenExchangeEdges);
}

#[test]
fn a_split_intent_carries_neutral_tokens_and_a_codec_owned_payload() {
    let node = PlanNodeId::new(4).expect("nonnegative");
    let first = SplitSequence::new(1).expect("nonzero");
    let last = SplitSequence::new(3).expect("nonzero");
    assert!(
        SplitOffer::batch(last, first, false).is_none(),
        "a descending batch is not a batch"
    );
    let offer = SplitOffer::batch(first, last, true).expect("legal batch");
    let intent = SplitAssignmentIntent::new(node, offer, content());
    assert_eq!(intent.node(), node);
    assert_eq!(intent.offer().range(), Some((first, last)));
    assert!(intent.no_more_splits());

    // A standalone terminal marker names no range at all, so nothing about
    // it can be read as a claim to have delivered sequence 1.
    let seal = SplitAssignmentIntent::new(node, SplitOffer::Seal, content());
    assert_eq!(seal.offer().range(), None);
    assert!(seal.no_more_splits());
    assert_eq!(intent.payload().encoded_len(), 64);
    assert_eq!(
        TaskDomainUpdate::SplitAssignment(intent).kind(),
        TaskDomainKind::SplitAssignment
    );
}

#[test]
fn only_a_creation_header_may_create_a_node_execution() {
    let node_execution = NodeExecutionRef::new(
        execution(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let header = NodeExecutionCreationHeader::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        content(),
        content(),
        content(),
        credential(),
        novarocks_execution_types::OperationIdentity::Background,
        novarocks_execution_types::testkit::node_execution_timing(),
    );
    let advance = AdvanceNodeExecutionDomain::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        NodeExecutionDomainUpdate::SharedDynamicFilter {
            version: DomainVersion::FIRST,
            payload: content(),
        },
    );
    assert_eq!(header.node_execution(), node_execution);
    assert_eq!(advance.node_execution(), node_execution);
    assert_eq!(header.envelope().kind(), OperationKind::CreationHeader);
    assert_eq!(header.envelope().max_wait().get(), Duration::from_secs(15));
    assert_eq!(
        advance.envelope().kind(),
        OperationKind::UpdateNodeExecution
    );
    assert_eq!(advance.envelope().max_wait().get(), Duration::from_secs(5));
    assert_eq!(header.initial_credential().epoch(), CredentialEpoch::FIRST);
}
#[test]
fn creation_header_identity_tracks_each_public_semantic_fact() {
    let node_execution = NodeExecutionRef::new(
        execution(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let establish =
        |catalog, runtime_filter, query_options, credential_domain_id, credential_epoch, secret| {
            NodeExecutionCreationHeader::new(
                operation,
                node_execution,
                content_with(catalog),
                content_with(runtime_filter),
                content_with(query_options),
                CredentialUpdate::new(
                    credential_domain_id,
                    credential_epoch,
                    Arc::new(FakeSecret(secret)),
                ),
                novarocks_execution_types::OperationIdentity::Background,
                novarocks_execution_types::testkit::node_execution_timing(),
            )
        };
    let baseline = establish(
        1,
        2,
        3,
        CredentialDomainId::new(4),
        CredentialEpoch::FIRST,
        "a",
    )
    .semantic_identity();

    assert_ne!(
        baseline,
        establish(
            9,
            2,
            3,
            CredentialDomainId::new(4),
            CredentialEpoch::FIRST,
            "a",
        )
        .semantic_identity()
    );
    assert_ne!(
        baseline,
        establish(
            1,
            9,
            3,
            CredentialDomainId::new(4),
            CredentialEpoch::FIRST,
            "a",
        )
        .semantic_identity()
    );
    assert_ne!(
        baseline,
        establish(
            1,
            2,
            9,
            CredentialDomainId::new(4),
            CredentialEpoch::FIRST,
            "a",
        )
        .semantic_identity()
    );
    assert_ne!(
        baseline,
        establish(
            1,
            2,
            3,
            CredentialDomainId::new(9),
            CredentialEpoch::FIRST,
            "a",
        )
        .semantic_identity()
    );
    assert_ne!(
        baseline,
        establish(
            1,
            2,
            3,
            CredentialDomainId::new(4),
            CredentialEpoch::new(2).expect("nonzero"),
            "a",
        )
        .semantic_identity()
    );

    let same_facts_different_secret = establish(
        1,
        2,
        3,
        CredentialDomainId::new(4),
        CredentialEpoch::FIRST,
        SECRET_SENTINEL,
    );
    assert_eq!(baseline, same_facts_different_secret.semantic_identity());

    let different_routing_identity = NodeExecutionCreationHeader::new(
        novarocks_execution_types::testkit::task_operation_id(),
        NodeExecutionRef::new(
            QueryExecutionId::new(
                QueryId::new(8, 10),
                AttemptId::new(2).expect("nonzero attempt"),
            )
            .expect("nonzero query"),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        content_with(1),
        content_with(2),
        content_with(3),
        CredentialUpdate::new(
            CredentialDomainId::new(4),
            CredentialEpoch::FIRST,
            Arc::new(FakeSecret("different secret")),
        ),
        novarocks_execution_types::OperationIdentity::Background,
        novarocks_execution_types::testkit::node_execution_timing(),
    );
    assert_eq!(baseline, different_routing_identity.semantic_identity());

    assert_eq!(
        baseline.catalog_binding(),
        ContentFingerprint::from_bytes([1; 16])
    );
    assert_eq!(
        baseline.initial_runtime_filter(),
        ContentFingerprint::from_bytes([2; 16])
    );
    assert_eq!(
        baseline.query_options(),
        ContentFingerprint::from_bytes([3; 16])
    );
    assert_eq!(baseline.credential_domain_id(), CredentialDomainId::new(4));
    assert_eq!(baseline.credential_epoch(), CredentialEpoch::FIRST);
}
#[test]
fn credential_material_never_appears_in_any_rendering() {
    let update = credential();
    let rendered = format!("{update:?}");
    assert!(
        !rendered.contains(SECRET_SENTINEL),
        "credential material leaked into Debug: {rendered}"
    );
    assert!(rendered.contains("<redacted>"), "{rendered}");
    assert!(rendered.contains("epoch"), "{rendered}");

    let domain = NodeExecutionDomainUpdate::Credential(credential());
    let rendered = format!("{domain:?}");
    assert!(!rendered.contains(SECRET_SENTINEL), "{rendered}");

    // Same-epoch equality is answered by the owner of the live material,
    // never by a digest of it.
    assert!(update.matches_installed(&FakeSecret(SECRET_SENTINEL)));
    assert!(!update.matches_installed(&FakeSecret("shorter")));
}

#[test]
fn the_remaining_requests_carry_their_own_kind_and_deadline() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let identity = task(1, backend);
    let node_execution = NodeExecutionRef::new(
        execution(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );

    let cancel = CancelTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity,
        CancelReason::UpstreamNoLongerNeeded,
    );
    assert_eq!(cancel.envelope().kind(), OperationKind::CancelTask);
    assert_eq!(cancel.reason(), CancelReason::UpstreamNoLongerNeeded);

    let abort = AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        AbortCause::Abandoned,
        novarocks_execution_types::testkit::protocol_retention(),
    );
    assert_eq!(abort.envelope().kind(), OperationKind::AbortNodeExecution);
    assert_eq!(abort.cause(), AbortCause::Abandoned);

    let release = ReleaseNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        novarocks_execution_types::testkit::protocol_retention(),
    );
    assert_eq!(
        release.envelope().kind(),
        OperationKind::ReleaseNodeExecution
    );
    assert_eq!(release.node_execution(), node_execution);

    let fetch = FetchTaskDynamicFilters::new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity,
        Some(DomainVersion::FIRST),
    );
    assert_eq!(
        fetch.envelope().kind(),
        OperationKind::FetchTaskDynamicFilters
    );
    assert_eq!(fetch.acknowledged_version(), Some(DomainVersion::FIRST));
    assert_eq!(
        FetchTaskDynamicFilters::new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            None
        )
        .acknowledged_version(),
        None
    );

    let key = novarocks_execution_types::FinalTaskInfoKey::new(
        identity,
        novarocks_execution_types::TaskStopVersion::FIRST,
    );
    let info = GetFinalTaskInfo::new(novarocks_execution_types::testkit::task_operation_id(), key);
    assert_eq!(info.envelope().kind(), OperationKind::GetFinalTaskInfo);
    assert_eq!(info.identity(), identity);
    assert_eq!(info.key(), key);

    for wait in [
        cancel.envelope().max_wait(),
        abort.envelope().max_wait(),
        release.envelope().max_wait(),
        fetch.envelope().max_wait(),
        info.envelope().max_wait(),
    ] {
        assert_eq!(wait.get(), Duration::from_secs(5));
    }
}

#[test]
fn every_request_carries_a_distinct_operation_id() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let identity = task(1, backend);
    let first = CancelTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity,
        CancelReason::UpstreamNoLongerNeeded,
    );
    let second = CancelTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity,
        CancelReason::UpstreamNoLongerNeeded,
    );
    assert_ne!(
        first.envelope().operation_id(),
        second.envelope().operation_id()
    );
}

#[test]
fn remaining_wait_never_extends_the_original_budget() {
    use novarocks_execution_types::{MaxWait, OperationKind::*, OperationWaitCaps};
    let caps =
        OperationWaitCaps::new(Duration::from_millis(123), Duration::from_millis(17)).unwrap();
    for kind in [
        CreationHeader,
        CreateTask,
        UpdateNodeExecution,
        UpdateTask,
        AbortNodeExecution,
        CancelTask,
        ReleaseNodeExecution,
        GetFinalTaskInfo,
        GetFinalNodeExecutionInfo,
        FetchTaskDynamicFilters,
    ] {
        let expected = match kind {
            CreationHeader | CreateTask => 123,
            _ => 17,
        };
        assert_eq!(
            caps.remaining(kind, Duration::from_secs(1)).unwrap().get(),
            Duration::from_millis(expected)
        );
        assert_eq!(
            caps.remaining(kind, Duration::from_micros(2_999))
                .unwrap()
                .get(),
            Duration::from_millis(2)
        );
        assert_eq!(caps.remaining(kind, Duration::from_micros(999)), None);
        assert_eq!(
            caps.clamp(kind, MaxWait::new(Duration::from_millis(1)).unwrap()),
            Duration::from_millis(1)
        );
    }
}

#[test]
fn stop_versions_are_nonzero_and_advance_without_wrapping() {
    use novarocks_execution_types::TaskStopVersion;
    assert!(TaskStopVersion::new(0).is_err());
    assert_eq!(TaskStopVersion::FIRST.get(), 1);
    assert_eq!(TaskStopVersion::FIRST.next().unwrap().get(), 2);
    assert_eq!(TaskStopVersion::new(u64::MAX).unwrap().next(), None);
}

#[test]
fn protocol_retention_covers_the_retry_window_and_the_longest_call() {
    use novarocks_execution_types::{OperationWaitCaps, ProtocolRetention};
    use std::time::Duration;
    let window = Duration::from_secs(60);
    for (create, update) in [(15, 5), (5, 15)] {
        let caps = OperationWaitCaps::new(Duration::from_secs(create), Duration::from_secs(update))
            .unwrap();
        assert_eq!(
            caps.protocol_retention(window).get(),
            Duration::from_secs(75)
        );
    }
    // The wire carries whole milliseconds, so a fraction rounds up.
    let retention = ProtocolRetention::new(Duration::from_micros(1_001)).unwrap();
    assert_eq!(retention.as_millis(), 2);
    assert!(ProtocolRetention::new(Duration::ZERO).is_none());
}
