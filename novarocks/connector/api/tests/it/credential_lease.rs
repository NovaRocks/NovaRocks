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

use novarocks_connector_api::connector::{
    ConnectorPlanningContext, ConnectorRequestContext, CredentialLeaseDescriptor,
    CredentialLeaseId, CredentialLeaseProvider, CredentialLeaseSecretEnvelope,
    CredentialRenewalPath, CredentialRoutingContext, CredentialSetBinding, CredentialSetId,
    CredentialSource, CredentialTableIdentity, CredentialUserContext, StorageAccessRequest,
    StorageCredentialScope, VendedS3CredentialLeaseContribution, VendedS3CredentialLeaseEntry,
    VendedS3CredentialLeaseRefresh, select_s3_scope,
};
use novarocks_connector_types::{
    CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogHandle,
    CatalogName, CatalogStorageAccessDomainInput, CatalogVersion, ConnectorError,
    ConnectorErrorKind, ConnectorName, CredentialConsumerRole, StaticCredentialReference,
    StorageAccessDomainId,
};
use novarocks_secret::SecretValue;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn owner() -> CatalogHandle {
    CatalogHandle::new(
        CatalogName::parse("warehouse").unwrap(),
        CatalogVersion::from_bytes([1; 32]),
    )
}

fn prefix(raw: &str) -> StorageCredentialScope {
    StorageCredentialScope::try_from_prefix(raw).unwrap()
}

fn binding() -> CredentialSetBinding {
    CredentialSetBinding {
        set_id: CredentialSetId::new(),
        ordinal: 0,
        refresh_enabled: true,
        source: CredentialSource::RoleLocal,
    }
}

fn descriptor(
    binding: CredentialSetBinding,
    scopes: Vec<StorageCredentialScope>,
    expiry: Option<i64>,
    path: Option<CredentialRenewalPath>,
) -> Result<CredentialLeaseDescriptor, ConnectorError> {
    CredentialLeaseDescriptor::try_new(
        CredentialLeaseId::try_from_bytes([1; 16])?,
        1,
        owner(),
        CredentialLeaseProvider::S3,
        binding,
        scopes,
        expiry,
        path,
        StorageAccessDomainId::from_bytes([8; 32]),
    )
}

#[test]
fn descriptor_requires_nonempty_distinct_scopes_with_representable_ordinals() {
    let mut id = binding();
    assert!(descriptor(id, vec![], None, None).is_err());
    let a = prefix("s3://bucket/a");
    let b = prefix("s3://bucket/a/");
    assert!(descriptor(id, vec![a.clone(), b.clone(), a.clone()], None, None).is_err());
    id.ordinal = u64::MAX;
    assert!(descriptor(id, vec![a, b], None, None).is_err());
    assert!(descriptor(id, vec![StorageCredentialScope::Root], None, None).is_ok());
}

#[test]
fn contributions_descriptors_and_refreshes_keep_the_supplied_scope_order() {
    let id = CredentialSetBinding {
        ordinal: 7,
        ..binding()
    };
    let scopes = (0..65)
        .rev()
        .map(|i| prefix(&format!("s3://bucket/{i}")))
        .collect::<Vec<_>>();
    let entries = scopes
        .iter()
        .map(|scope| {
            VendedS3CredentialLeaseEntry::try_new(
                scope.clone(),
                None,
                SecretValue::new("key"),
                SecretValue::new("secret"),
                SecretValue::new("session"),
            )
            .unwrap()
        })
        .collect();
    let response = VendedS3CredentialLeaseContribution::try_new(id, entries, None).unwrap();
    assert_eq!(response.binding(), id);
    let announced = descriptor(id, scopes.clone(), None, None).unwrap();
    assert_eq!(announced.prefixes(), scopes.as_slice());
    assert_eq!(announced.ordinal(), 7);
    assert_eq!(announced.set_id(), id.set_id);
    let refreshed = VendedS3CredentialLeaseRefresh::try_new(response.into_parts().0).unwrap();
    assert!(
        refreshed
            .entries()
            .iter()
            .map(|entry| entry.prefix())
            .eq(scopes.iter())
    );
}

#[test]
fn each_request_uses_the_actual_scheme_and_only_then_the_table_root() {
    let root = StorageCredentialScope::Root;
    let scheme = prefix("s3://");
    let specific = prefix("s3a://bucket/path/");
    let legacy = prefix("s3n://bucket/");
    let candidates = [
        (&root, 0, 'A'),
        (&scheme, 1, 'B'),
        (&specific, 2, 'C'),
        (&legacy, 3, 'D'),
    ];
    for (location, expected) in [
        ("s3://bucket/path/f", Some('B')),
        ("s3a://bucket/path/f", Some('C')),
        ("s3a://bucket/other", Some('A')),
        ("s3n://bucket/other", Some('D')),
        ("gs://bucket/other", None),
    ] {
        assert_eq!(select_s3_scope(location, candidates), expected);
    }
    let error = StorageAccessRequest::try_new(owner(), CredentialSetId::new(), "s3n://bucket/f")
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn selection_strips_only_candidate_slashes_and_ranks_original_utf16_lengths() {
    let orders = prefix("s3://bucket/orders");
    let slash = prefix("s3://bucket/orders/");
    for location in [
        "s3://bucket/orders",
        "s3://bucket/orders/f",
        "s3://bucket/orders_old",
    ] {
        assert_eq!(
            select_s3_scope(location, [(&orders, 0, 1), (&slash, 1, 2)]),
            Some(2)
        );
    }
    let longer = prefix("s3://bucket/a//");
    let shorter = prefix("s3://bucket/a中");
    assert_eq!(
        select_s3_scope("s3://bucket/a中/f", [(&shorter, 0, 1), (&longer, 1, 2)]),
        Some(2)
    );
}

#[test]
fn equal_length_scopes_follow_first_encounter_even_after_transport_reordering() {
    let ab = prefix("s3://bucket/ab");
    let slash = prefix("s3://bucket/a/");
    let location = "s3://bucket/abc";
    assert_eq!(
        select_s3_scope(location, [(&slash, 2, "slash"), (&ab, 1, "ab")]),
        Some("ab")
    );
    assert_eq!(
        select_s3_scope(location, [(&ab, 2, "ab"), (&slash, 1, "slash")]),
        Some("slash")
    );
}

#[test]
fn only_the_requested_file_needs_a_matching_scope() {
    let metadata = prefix("s3://bucket/orders/metadata");
    let data = prefix("s3://bucket/orders/data");
    let entries = [(&metadata, 0, 1), (&data, 1, 2)];
    assert_eq!(select_s3_scope("s3://bucket/orders", entries), None);
    assert_eq!(
        select_s3_scope("s3://bucket/orders/metadata/m", entries),
        Some(1)
    );
    assert_eq!(
        select_s3_scope("s3://bucket/orders/data/f", entries),
        Some(2)
    );
}

#[test]
fn selection_precedes_expiration_and_role_checks_without_fallback() {
    let id = binding();
    let root = descriptor(id, vec![StorageCredentialScope::Root], None, None).unwrap();
    let specific = descriptor(
        CredentialSetBinding {
            source: CredentialSource::Prefix,
            ordinal: 1,
            ..id
        },
        vec![prefix("s3://bucket/orders")],
        Some(-1),
        None,
    )
    .unwrap();
    let chosen = select_s3_scope(
        "s3://bucket/orders/file",
        [&root, &specific]
            .into_iter()
            .map(|item| (&item.prefixes()[0], item.ordinal(), item)),
    )
    .unwrap();
    assert_eq!(chosen.not_after_unix_ms(), Some(-1));
    assert!(!chosen.source().is_role_local());
}

#[test]
fn refresh_cannot_change_the_set_priority_or_authority() {
    let id = binding();
    let original = descriptor(id, vec![StorageCredentialScope::Root], None, None).unwrap();
    for changed in [
        binding(),
        CredentialSetBinding { ordinal: 1, ..id },
        CredentialSetBinding {
            refresh_enabled: false,
            ..id
        },
        CredentialSetBinding {
            source: CredentialSource::CoordinatorOnly,
            ..id
        },
    ] {
        let replacement =
            descriptor(changed, vec![StorageCredentialScope::Root], None, None).unwrap();
        assert!(!original.has_same_refresh_scope(&replacement));
    }
}

#[test]
fn unknown_expiry_is_distinct_from_each_signed_timestamp() {
    let id = binding();
    for expiry in [None, Some(i64::MIN), Some(0), Some(i64::MAX)] {
        let lease = descriptor(id, vec![StorageCredentialScope::Root], expiry, None).unwrap();
        let envelope = CredentialLeaseSecretEnvelope::try_new_from_scalars(
            lease.lease_id(),
            lease.epoch(),
            "key".into(),
            "secret".into(),
            "session".into(),
            expiry,
        )
        .unwrap();
        assert_eq!(envelope.session_token_expires_at_unix_ms(), expiry);
        assert!(envelope.matches_descriptor(&lease));
    }
}

#[test]
fn disabled_refresh_keeps_initial_acquisition_and_user_snapshot() {
    let user = CredentialUserContext {
        user: "analyst".into(),
        groups: vec!["finance".into()],
        definer: true,
        query_id: "statement".into(),
        source: Some("cli".into()),
        node_version: "484".into(),
    };
    let routing = CredentialRoutingContext::try_new("https://catalog/v1/credentials", [])
        .unwrap()
        .with_user(user.clone());
    assert_eq!(routing.user(), Some(&user));
    assert!(!format!("{routing:?}").contains("analyst"));
    let path = CredentialRenewalPath::CredentialsEndpoint {
        routing,
        table: CredentialTableIdentity::try_new(
            vec![Arc::from("sales")],
            Arc::from("orders"),
            Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
        )
        .unwrap(),
    };
    let id = CredentialSetBinding {
        refresh_enabled: false,
        ..binding()
    };
    let lease = descriptor(
        id,
        vec![StorageCredentialScope::Root],
        None,
        Some(path.clone()),
    )
    .unwrap();
    assert!(!lease.refresh_enabled());
    assert_eq!(lease.renewal_path(), Some(&path));
    assert!(lease.source().is_role_local());
}

#[test]
fn file_requests_preserve_the_set_and_original_location_text() {
    let raw = format!("s3a://bucket/{}/../a %2f//", "中".repeat(800));
    let scope = prefix(&raw);
    assert_eq!(scope.prefix(), Some(raw.as_str()));
    let id = CredentialSetId::new();
    let request = StorageAccessRequest::try_new(owner(), id, &raw).unwrap();
    assert_eq!(request.location(), raw);
    assert_eq!(request.set_id(), id);
    assert_eq!(CredentialSetId::from_bytes(*id.as_bytes()), id);
    let other = StorageAccessRequest::try_new(owner(), CredentialSetId::new(), raw).unwrap();
    assert_ne!(request, other);
    for location in [
        "https://bucket/f",
        "s3://",
        "s3://bucket/",
        "s3:///f",
        "s3://user:secret@bucket/f",
        "s3://bucket/f?token=secret",
    ] {
        assert!(StorageAccessRequest::try_new(owner(), id, location).is_err());
    }
}

#[test]
fn planning_projection_removes_attempt_local_credential_set() {
    let id = CredentialSetId::new();
    let stop = novarocks_resource_api::stop::StopSource::new();
    let ctx = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_credential_set_id(id);
    assert_eq!(ctx.credential_set_id(), Some(id));
    assert!(ConnectorPlanningContext::try_from_request(ctx.clone()).is_err());
    let projected = ctx.without_attempt_capabilities();
    assert_eq!(projected.credential_set_id(), None);
    assert!(ConnectorPlanningContext::try_from_request(projected).is_ok());
}

#[test]
fn vended_domains_keep_order_and_identity_separate_from_static_storage() {
    let domain = |mode, set_id, scopes| {
        let binding = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Worker,
            mode,
        )
        .unwrap();
        CatalogStorageAccessDomainInput::try_new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogName::parse("warehouse").unwrap(),
            2,
            vec![],
            binding,
            Some((set_id, scopes)),
        )
        .map(|input| input.derive_access_domain())
    };
    let id = CredentialSetId::new();
    let ab = prefix("s3://bucket/ab");
    let slash = prefix("s3://bucket/a/");
    let scopes = vec![ab.clone(), slash.clone()];
    let first = domain(CatalogCredentialMode::Vended, id, scopes.clone()).unwrap();
    let second = domain(
        CatalogCredentialMode::Vended,
        CredentialSetId::new(),
        scopes.clone(),
    )
    .unwrap();
    let reversed = domain(CatalogCredentialMode::Vended, id, vec![slash, ab]).unwrap();
    assert_ne!(first, second);
    assert_ne!(first, reversed);
    let static_mode = CatalogCredentialMode::Static(
        StaticCredentialReference::try_new("warehouse-reader", "blue").unwrap(),
    );
    assert!(domain(static_mode, id, scopes).is_err());
}
