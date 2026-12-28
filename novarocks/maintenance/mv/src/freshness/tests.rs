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

//! Exercise persisted source identity and exact revision coverage using private codec fixtures.

mod binding;
use super::*;
use crate::persistence::identity::ObjectIdentity;
use crate::persistence::test_support::relation;

#[test]
fn named_grace_uses_the_original_query_time_at_nanosecond_precision() {
    let stale = MvReadFreshness::Stale {
        reason: MvStaleReason::SourcesOlder,
        refreshed_at_ms: 4,
    };
    let start = Duration::from_millis(4);
    let nanosecond = Duration::from_nanos(1);
    let policy =
        MvRefreshPolicy::from_view_properties(Some("PT0.000000001S"), Some("FAIL")).unwrap();
    let zero = MvRefreshPolicy::from_view_properties(Some("PT0S"), Some("FAIL")).unwrap();
    assert_eq!(route_named_read(stale, zero, start), MvNamedRead::Fail);
    assert_eq!(
        route_named_read(stale, policy, start + nanosecond),
        MvNamedRead::Storage
    );
    assert_eq!(
        route_named_read(stale, policy, start + nanosecond * 2),
        MvNamedRead::Fail
    );
    assert!(rewrite_eligible(stale, policy, start + nanosecond));

    let version_mismatch = MvReadFreshness::Stale {
        reason: MvStaleReason::DefinitionVersion,
        refreshed_at_ms: 4,
    };
    assert_eq!(
        route_named_read(version_mismatch, policy, start),
        MvNamedRead::Storage
    );
    assert!(!rewrite_eligible(version_mismatch, policy, start));
    assert_eq!(
        route_named_read(MvReadFreshness::Unavailable, policy, start),
        MvNamedRead::Fail
    );
}

#[test]
fn stored_grace_keeps_foreign_defaults_and_rejects_malformed_values() {
    let foreign = MvRefreshPolicy::from_view_properties(None, None).unwrap();
    assert_eq!(foreign.grace, None);
    assert_eq!(foreign.when_stale, MvWhenStale::Inline);
    let stale = MvReadFreshness::Stale {
        reason: MvStaleReason::SourcesOlder,
        refreshed_at_ms: 0,
    };
    assert_eq!(
        route_named_read(stale, foreign, Duration::MAX),
        MvNamedRead::Storage
    );
    assert!(!rewrite_eligible(stale, foreign, Duration::MAX));
    assert_eq!(
        parse_mv_grace_period("P1DT2H3M4.5S"),
        Some(Duration::new(93_784, 500_000_000))
    );
    for value in ["P", "P1M", "PT", "PT-1S", "PT1S1S", "PT1.0000000001S"] {
        assert!(MvRefreshPolicy::from_view_properties(Some(value), None).is_err());
    }
    assert!(MvRefreshPolicy::from_view_properties(None, Some("IGNORE")).is_err());
}

fn occurrence(id: u32) -> BindingOccurrence {
    let mut occurrence = relation(id, 1, "t");
    occurrence.object_id = ObjectIdentity::try_new(vec![1]).unwrap();
    occurrence
}
#[test]
fn binding_checks_the_object_and_each_publication_carries_its_own_snapshot() {
    use novarocks_connector_types::{ConnectorName, ConnectorTableObjectId};
    let object =
        ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"iceberg object")).unwrap();
    let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        ConnectorName::parse("iceberg").unwrap(),
        &object,
        Some(17),
    )
    .unwrap();
    let (object_id, native_data_version) = persist_exact_connector_revision(&revision).unwrap();
    let mut published = occurrence(1);
    published.object_id = object_id.clone();
    published.data_version = DataVersionFormat::from_issued_fact(revision.data_version()).unwrap();
    published.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
    let input = PublicationInput {
        relation_occurrence_id: 1,
        object_id,
        native_data_version,
    };
    assert_eq!(
        mv_read_source_from_revision(&published, &input, &published, &revision).unwrap(),
        Some(revision.clone())
    );
    let advanced = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        ConnectorName::parse("iceberg").unwrap(),
        &object,
        Some(18),
    )
    .unwrap();
    assert_eq!(
        mv_read_source_from_revision(&published, &input, &published, &advanced).unwrap(),
        Some(revision)
    );
    let mut current = published.clone();
    current.endpoint_visibility = None;
    assert_eq!(
        mv_read_source_from_revision(&published, &input, &current, &advanced).unwrap(),
        None
    );
}

#[test]
fn policy_marker_changes_rewrite_eligibility_without_rebinding_a_named_read() {
    use crate::persistence::keyed_documents::{keyed_view_fixture, resolve_current_view_documents};
    let (catalog, view, public) = keyed_view_fixture(Some(7), true);
    let mut current = resolve_current_view_documents(view, catalog, &public).unwrap();
    assert!(!current.publication_policy_applied());
    let declaration = current.versions.binding_document.clone();
    current
        .versions
        .binding_document
        .view
        .as_mut()
        .unwrap()
        .policy_applied = true;
    assert!(current.publication_policy_applied());
    assert!(mv_read_binding_matches(
        &current.versions.binding_document,
        &declaration
    ));
}

#[test]
fn inventory_merges_nested_changes_without_propagating_a_fallback_clock() {
    let mut child = DependencyChanges::default();
    child.record(Some(110));
    let mut parent = child.at_publication(100);
    parent.record(Some(120));
    assert_eq!(parent.at_publication(105).last_fresh_ms(105), Some(110));
    assert_eq!(parent.at_publication(115).last_fresh_ms(115), None);
    let unknown = DependencyChanges {
        unknown: true,
        ..Default::default()
    };
    assert_eq!(unknown.at_publication(100).last_fresh_ms(100), Some(100));
    assert_eq!(unknown.at_publication(105).last_fresh_ms(105), Some(105));
    parent.merge(unknown);
    assert!(parent.changed);
    assert_eq!(parent.at_publication(105).last_fresh_ms(105), Some(105));
    assert_eq!(parent.at_publication(115).last_fresh_ms(115), None);
    child.record(None);
    assert_eq!(child.at_publication(100).last_fresh_ms(100), Some(100));
}
