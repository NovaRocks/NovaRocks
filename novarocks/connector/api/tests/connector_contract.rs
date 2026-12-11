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

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorRefAction, ConnectorRefreshPublicationGuard, ConnectorRequestContext,
    ExternalMutationEvidence, StatisticsArtifactDraft,
};
use novarocks_connector_types::{
    ConnectorCommittedVersion, MAX_CONNECTOR_STATISTICS_COLUMNS, MAX_CONNECTOR_STATISTICS_METRICS,
    MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES, MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES,
    StatisticsDataVersion, StatisticsEvidenceRevision, StatisticsMetric, StatisticsMetricRequest,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorIdentityError, ConnectorInstanceDescriptor,
    ConnectorInstanceId, ConnectorMutationOperationId, ConnectorProviderId, ConnectorScanHandle,
    ConnectorSplit, ConnectorTableHandle, MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES, ProviderBindingEpoch,
};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[test]
fn provider_id_rejects_non_canonical_values() {
    assert_eq!(
        ConnectorProviderId::parse("iceberg")
            .expect("canonical provider ID")
            .as_str(),
        "iceberg"
    );
    for invalid in [
        "",
        "Iceberg",
        "iceberg/catalog",
        "iceberg catalog",
        "iceberg!",
    ] {
        assert!(matches!(
            ConnectorProviderId::parse(invalid).expect_err("non-canonical provider ID must fail"),
            ConnectorIdentityError::InvalidProviderId
        ));
    }
}

#[test]
fn provider_and_catalog_identities_keep_their_own_contracts() {
    let name = format!("café.catalog-{}", "東".repeat(64));
    let instance =
        ConnectorInstanceId::parse(&name.to_uppercase()).expect("valid SQL catalog name");
    assert_eq!(instance.as_str(), name);
    assert_eq!(
        ConnectorInstanceId::try_from_canonical(&name).expect("exact catalog name"),
        instance
    );

    assert_eq!(
        ConnectorProviderId::parse(&"a".repeat(65)),
        Err(ConnectorIdentityError::InvalidProviderId)
    );
    assert_eq!(
        ConnectorInstanceId::parse(""),
        Err(ConnectorIdentityError::InvalidInstanceId)
    );
}

#[test]
fn committed_version_is_bounded_and_redacted() {
    let version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"provider-private"), Some(42))
            .expect("bounded committed version");
    version.validate().expect("stable committed version digest");
    assert_eq!(version.snapshot_id(), Some(42));
    assert!(!format!("{version:?}").contains("provider-private"));
    assert_eq!(
        ConnectorCommittedVersion::try_new(Bytes::new(), Some(0))
            .expect_err("zero snapshot ID is invalid")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    assert_eq!(
        ConnectorCommittedVersion::try_new(
            Bytes::from(vec![0; MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES + 1]),
            None,
        )
        .expect_err("oversized version must fail")
        .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}

#[test]
fn guarded_publication_carries_the_provider_committed_version() {
    let committed_version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"provider-private"), Some(42))
            .expect("committed version");
    let guard = ConnectorRefreshPublicationGuard::new(
        novarocks_connector_types::testkit::lake_publication_id(),
    );
    let action = ConnectorRefAction::FastForwardBranch {
        source_branch: Arc::from("mv-refresh-3"),
        target_branch: Arc::from("main"),
        committed_version: committed_version.clone(),
        expected_target_snapshot_id: Some(41),
        expected_table_uuid: Arc::from("00000000-0000-0000-0000-000000000001"),
        guard,
    };

    match action {
        ConnectorRefAction::FastForwardBranch {
            committed_version: actual,
            ..
        } => assert_eq!(actual, committed_version),
        _ => panic!("guarded publication must retain the committed version"),
    }
}

#[test]
fn cleanup_context_never_replaces_the_primary_read_error() {
    let error = ConnectorError::new(ConnectorErrorKind::Unavailable, "reader failed")
        .with_retryable_before_progress()
        .with_cleanup_context("close failed");

    assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
    assert!(error.retryable_before_progress());
    assert!(error.to_string().contains("cleanup: close failed"));
}

#[test]
fn connector_handles_preserve_their_typed_owner() {
    let owner = ConnectorInstanceId::parse("lake.catalog").expect("instance ID");
    let table = ConnectorTableHandle::try_new(owner.clone(), Bytes::from_static(b"table-v1"))
        .expect("bounded table handle");
    let scan = ConnectorScanHandle::try_new(owner.clone(), Bytes::from_static(b"scan-v1"))
        .expect("bounded scan handle");
    let split = ConnectorSplit::try_new(
        owner.clone(),
        "split-0001",
        Bytes::from_static(b"split-v1"),
        Some(128),
    )
    .expect("bounded split");

    assert_eq!(table.owner(), &owner);
    assert_eq!(scan.owner(), &owner);
    assert_eq!(split.owner(), &owner);
    assert_eq!(split.split_id(), "split-0001");
    assert_eq!(split.estimated_bytes(), Some(128));
}

#[test]
fn handle_payload_over_the_hard_limit_is_rejected() {
    let owner = ConnectorInstanceId::parse("file").expect("instance ID");
    let oversized = Bytes::from(vec![0_u8; MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES + 1]);

    assert_eq!(
        ConnectorTableHandle::try_new(owner, oversized)
            .expect_err("oversized payload must not allocate into a handle")
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}

#[test]
fn request_context_rejects_an_unbounded_payload_budget() {
    let deadline = Instant::now() + Duration::from_secs(1);
    assert_eq!(
        ConnectorRequestContext::try_new(
            deadline,
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            0,
            MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        )
        .err()
        .expect("a zero handle budget would make admission ambiguous")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn request_context_allows_a_query_budget_for_multiple_handles() {
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(1),
        novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES * 2,
    )
    .expect("a query budget may cover more than one bounded handle");

    assert_eq!(
        context.max_total_payload_bytes(),
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES * 2
    );
}

#[test]
fn external_mutation_evidence_is_bounded_and_redacted() {
    let descriptor = ConnectorInstanceDescriptor {
        provider_id: ConnectorProviderId::parse("iceberg").expect("provider ID"),
        instance_id: ConnectorInstanceId::parse("lake.catalog").expect("instance ID"),
    };
    let evidence = ExternalMutationEvidence::try_new(
        1,
        descriptor,
        ProviderBindingEpoch::from_bytes([7; 16]),
        ConnectorMutationOperationId::from_bytes([9; 16]),
        "create-table",
        Bytes::from_static(b"secret-provider-payload"),
    )
    .expect("bounded evidence");
    assert_eq!(evidence.digest(), evidence.digest());
    let debug = format!("{evidence:?}");
    assert!(debug.contains("provider_payload_len"));
    assert!(!debug.contains("secret-provider-payload"));

    assert_eq!(
        ExternalMutationEvidence::try_new(
            1,
            evidence.descriptor().clone(),
            evidence.incarnation(),
            evidence.operation_id(),
            evidence.operation_kind(),
            Bytes::from(vec![0; MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES + 1]),
        )
        .expect_err("oversized evidence must fail")
        .kind(),
        ConnectorErrorKind::ResourceExhausted,
    );
}

#[test]
fn refresh_publication_guard_is_a_single_publication_identity() {
    let publication_id = novarocks_connector_types::testkit::lake_publication_id();
    let guard = ConnectorRefreshPublicationGuard::new(publication_id);
    let same = ConnectorRefreshPublicationGuard::new(publication_id);
    let different = ConnectorRefreshPublicationGuard::new(
        novarocks_connector_types::testkit::lake_publication_id(),
    );
    assert_eq!(guard.digest(), same.digest());
    assert_ne!(guard.digest(), different.digest());
    assert_eq!(guard.publication_id(), publication_id);
}

#[test]
fn statistics_tokens_are_bounded_and_redacted() {
    let version = StatisticsDataVersion::try_new(Bytes::from_static(b"snapshot-42"))
        .expect("bounded data version");
    let revision = StatisticsEvidenceRevision::try_new(Bytes::from_static(b"puffin-42"))
        .expect("bounded evidence revision");
    let debug = format!("{version:?} {revision:?}");
    assert!(debug.contains("digest"));
    assert!(!debug.contains("snapshot-42"));
    assert!(!debug.contains("puffin-42"));

    assert_eq!(
        StatisticsDataVersion::try_new(Bytes::from(vec![
            0;
            MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES + 1
        ]))
        .expect_err("oversized token must fail")
        .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}

#[test]
fn statistics_artifacts_allow_wide_bodies_and_still_bound_properties() {
    let body = Bytes::from(vec![0xaf; 24 << 20]);
    let artifact =
        StatisticsArtifactDraft::try_new(vec![1], "test", body.clone(), Default::default())
            .unwrap();
    assert_eq!(artifact.body().len(), body.len());

    let failure = StatisticsArtifactDraft::try_new(
        vec![1],
        "test",
        body,
        [(
            "key".into(),
            "x".repeat(MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES),
        )]
        .into(),
    )
    .unwrap_err();
    assert_eq!(failure.kind(), ConnectorErrorKind::ResourceExhausted);
}

#[test]
fn statistics_body_alias_releases_only_its_own_retained_backing() {
    use novarocks_connector_api::connector::StatisticsArtifactIdentity;
    use novarocks_connector_api::connector::{
        ConnectorPayloadByteBudget, ConnectorPayloadRetentionGuard,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Budget(Arc<AtomicUsize>);
    struct Receipt {
        live: Arc<AtomicUsize>,
        bytes: usize,
    }
    impl Drop for Receipt {
        fn drop(&mut self) {
            self.live.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
    impl ConnectorPayloadByteBudget for Budget {
        fn reserve_bytes(
            &self,
            bytes: usize,
        ) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
            self.0.fetch_add(bytes, Ordering::Relaxed);
            Ok(ConnectorPayloadRetentionGuard::new(Receipt {
                live: Arc::clone(&self.0),
                bytes,
            }))
        }
    }

    let live = Arc::new(AtomicUsize::new(0));
    let author = ConnectorPayloadRetentionGuard::from_byte_budget(Arc::new(Budget(live.clone())));
    let blob: Arc<str> = Arc::from("test");
    let identity_bytes = size_of::<i32>();
    let identity = author
        .allocate_owned(identity_bytes, || {
            StatisticsArtifactIdentity::try_new(vec![7], blob.clone()).unwrap()
        })
        .unwrap();
    let body_data = b"some statistics";
    let body_bytes = StatisticsArtifactDraft::copied_body_bytes(body_data.len()).unwrap();
    let body = author
        .allocate_owned(body_bytes, || Bytes::copy_from_slice(body_data))
        .unwrap();
    let artifact = StatisticsArtifactDraft::from_retained_parts(identity, body, None).unwrap();
    assert_eq!(artifact.identity().blob_type().as_ptr(), blob.as_ptr());
    assert_eq!(live.load(Ordering::Relaxed), identity_bytes + body_bytes);

    let alias = artifact.body().slice(5..);
    drop(artifact);
    assert_eq!(live.load(Ordering::Relaxed), body_bytes);
    assert_eq!(alias.as_ref(), b"statistics");
    drop(alias);
    assert_eq!(live.load(Ordering::Relaxed), 0);
}

#[test]
fn statistics_metric_request_requires_a_bounded_nonempty_typed_selection() {
    assert_eq!(
        StatisticsMetricRequest::try_new(vec![])
            .expect_err("empty statistics request must fail")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    let bounded_wide_request = std::iter::once(StatisticsMetric::RowCount)
        .chain(
            (0..MAX_CONNECTOR_STATISTICS_COLUMNS).map(|index| StatisticsMetric::ThetaNdv {
                column: Arc::from(format!("c{index}")),
            }),
        )
        .collect();
    StatisticsMetricRequest::try_new(bounded_wide_request)
        .expect("one table metric plus the maximum column metrics must fit");

    let mut all_metrics_wide_request = Vec::with_capacity(1 + MAX_CONNECTOR_STATISTICS_METRICS);
    all_metrics_wide_request.push(StatisticsMetric::RowCount);
    for index in 0..MAX_CONNECTOR_STATISTICS_COLUMNS {
        let column: Arc<str> = Arc::from(format!("c{index}"));
        all_metrics_wide_request.extend([
            StatisticsMetric::NullCount {
                column: Arc::clone(&column),
            },
            StatisticsMetric::Minimum {
                column: Arc::clone(&column),
            },
            StatisticsMetric::Maximum {
                column: Arc::clone(&column),
            },
            StatisticsMetric::AverageSize {
                column: Arc::clone(&column),
            },
            StatisticsMetric::ThetaNdv { column },
        ]);
    }
    StatisticsMetricRequest::try_new(all_metrics_wide_request)
        .expect("every metric for the maximum column count must fit");

    let oversized_column_request = (0..=MAX_CONNECTOR_STATISTICS_COLUMNS)
        .map(|index| StatisticsMetric::ThetaNdv {
            column: Arc::from(format!("c{index}")),
        })
        .collect();
    assert_eq!(
        StatisticsMetricRequest::try_new(oversized_column_request)
            .expect_err("oversized column metric request must fail")
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
    assert_eq!(
        StatisticsMetricRequest::try_new(vec![
            StatisticsMetric::RowCount,
            StatisticsMetric::RowCount,
        ])
        .expect_err("duplicate table metrics must fail")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}
