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

use super::*;
use bytes::Bytes;
use novarocks_connector_types::{ConnectorName, ConnectorTableObjectId};
fn revision(object_value: u8, snapshot_id: i64) -> ConnectorExactSemanticRevision {
    let object = ConnectorTableObjectId::try_new(Bytes::from(
        Uuid::from_bytes([object_value; 16]).to_string(),
    ))
    .expect("source object");
    ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        ConnectorName::parse("iceberg").expect("connector"),
        &object,
        Some(snapshot_id),
    )
    .expect("source revision")
}

/// The fixture's occurrences are bound at snapshot 9, so reading them
/// there is what "unchanged sources" looks like.
fn pinned_at_binding() -> BTreeMap<u32, ConnectorExactSemanticRevision> {
    BTreeMap::from([(7, revision(11, 9)), (8, revision(11, 9))])
}

#[test]
fn namespace_components_survive_binding_and_public_projection() {
    use crate::persistence::codec::keyed::{decode_binding, encode_binding};
    let facts = crate::persistence::test_support::sample_keyed_projection(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
    );
    for parts in [vec!["org", "sales"], vec!["org.sales"]] {
        let mut binding = facts.binding().clone();
        let occurrence = &mut binding.occurrences[0];
        occurrence.namespace_at_binding = "org.sales".into();
        occurrence.source_namespace = parts.iter().map(|p| p.to_string()).collect();
        let id = occurrence.occurrence_id;
        let encoded = encode_binding(&binding).unwrap();
        let decoded = decode_binding(encoded.as_bytes()).unwrap();
        assert_eq!(decoded.occurrences[0].namespace_at_binding, "org.sales");
        let inputs =
            MvPublicationInputs::freeze(&decoded, &BTreeMap::from([(id, revision(11, 9))]))
                .unwrap();
        let state = inputs.refresh_state(&decoded, 1, 42).unwrap();
        assert!(matches!(state.source_states.as_slice(),
            [ConnectorMvSourceState::Table { source, .. }] if source.namespace == parts));
    }
}

#[test]
fn empty_main_keeps_a_source_without_a_snapshot() {
    use crate::persistence::test_support::sample_keyed_projection;
    let facts = sample_keyed_projection(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
    );
    let binding = facts.binding();
    let occurrence = &binding.occurrences[0];
    let object = restore_persisted_object(&occurrence.object_id).unwrap();
    let empty = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        ConnectorName::parse("iceberg").unwrap(),
        &object,
        None,
    )
    .unwrap();
    let inputs = MvPublicationInputs::freeze(
        binding,
        &BTreeMap::from([(occurrence.occurrence_id, empty)]),
    )
    .unwrap();
    let state = inputs.refresh_state(binding, 1, 42).unwrap();
    assert!(matches!(state.source_states.as_slice(),
        [ConnectorMvSourceState::Table { snapshot_id: None, reference: Some(name), .. }] if name == "main"));
    let endpoints =
        MvPublicationInputs::check_projection(binding, inputs.inputs(), &state).unwrap();
    assert_eq!(
        MvPublicationInputs::restore(binding, &endpoints).unwrap(),
        inputs.inputs()
    );
}

#[test]
fn a_self_join_records_one_input_per_occurrence() {
    let fixture = crate::persistence::test_support::MvDocumentFixture::branch_layout();
    let inputs = MvPublicationInputs::freeze(&fixture.binding, &pinned_at_binding())
        .expect("every occurrence is pinned");

    assert_eq!(
        inputs
            .inputs()
            .iter()
            .map(|input| input.relation_occurrence_id)
            .collect::<Vec<_>>(),
        vec![7, 8],
        "both occurrences of one object must survive"
    );
    assert_eq!(inputs.inputs()[0].object_id, inputs.inputs()[1].object_id);
}

#[test]
fn identical_refresh_source_facts_can_share_a_watermark_but_conflicting_facts_cannot() {
    use crate::persistence::codec::SourceEndpointVisibility;
    let mut binding = crate::persistence::test_support::MvDocumentFixture::branch_layout().binding;
    let template = crate::persistence::test_support::sample_keyed_projection(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
    );
    binding.view = template.binding().view.clone();
    for occurrence in &mut binding.occurrences {
        occurrence.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
    }
    let inputs = MvPublicationInputs::freeze(&binding, &pinned_at_binding()).unwrap();
    let mut state = inputs.refresh_state(&binding, 1, 42).unwrap();
    assert_eq!(state.source_states.len(), 1);

    state.source_states.push(state.source_states[0].clone());
    let endpoints =
        MvPublicationInputs::check_projection(&binding, inputs.inputs(), &state).unwrap();
    assert_eq!(
        MvPublicationInputs::restore(&binding, &endpoints).unwrap(),
        inputs.inputs()
    );

    let ConnectorMvSourceState::Table { snapshot_id, .. } = &mut state.source_states[1] else {
        panic!("expected table source state");
    };
    *snapshot_id = Some(10);
    assert!(MvPublicationInputs::check_projection(&binding, inputs.inputs(), &state).is_err());
}

#[test]
fn an_unpinned_occurrence_fails_closed() {
    let fixture = crate::persistence::test_support::MvDocumentFixture::branch_layout();
    let error =
        MvPublicationInputs::freeze(&fixture.binding, &BTreeMap::from([(7, revision(11, 9))]))
            .expect_err("a partial watermark cannot describe this refresh");

    assert!(
        error.contains("one pinned revision per binding occurrence"),
        "{error}"
    );
}

#[test]
fn an_occurrence_read_at_another_object_fails_closed() {
    let fixture = crate::persistence::test_support::MvDocumentFixture::branch_layout();
    let error = MvPublicationInputs::freeze(
        &fixture.binding,
        &BTreeMap::from([(7, revision(11, 9)), (8, revision(12, 9))]),
    )
    .expect_err("a refresh that read elsewhere is not a refresh of this definition");

    assert!(
        error.contains("different object than binding occurrence 8"),
        "{error}"
    );
}

fn frozen_roundtrip(
    rows: Option<u64>,
) -> crate::persistence::codec::keyed::KeyedPublicationDocument {
    use crate::persistence::codec::keyed::{
        decode_publication_payload_with_state, encode_publication_payload,
    };
    let facts = crate::persistence::test_support::KeyedProjectionFixture::new(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(1),
    )
    .build()
    .unwrap();
    let mut inputs =
        MvPublicationInputs::freeze(facts.binding(), &BTreeMap::from([(7, revision(11, 9))]))
            .unwrap();
    let standard = inputs
        .refresh_state(facts.binding(), 1, 1_700_000_020_000)
        .unwrap();
    let source = PolicySource::View {
        source: ConnectorMvSourceName {
            catalog: "ice".into(),
            namespace: vec!["auth".into()],
            name: "rules".into(),
            uuid: Uuid::from_bytes([17; 16]),
        },
        version_id: 3,
    };
    inputs.set_policy_sources(vec![source.clone()], PolicyFreshness::UNVERSIONED);
    let mut frozen = freeze_keyed_publication_document(
        facts.source_revision(),
        novarocks_connector_types::testkit::lake_publication_id(),
        &inputs,
        rows,
        1_700_000_020_000,
    )
    .unwrap();
    frozen.refresh_state = Some(
        inputs
            .refresh_state(facts.binding(), 1, frozen.publication_prepared_at_ms)
            .unwrap(),
    );
    assert_eq!(frozen.policy_sources, vec![source]);
    assert_eq!(frozen.policy_freshness, PolicyFreshness::UNVERSIONED);
    assert_eq!(frozen.refresh_state.as_ref(), Some(&standard));
    let mut missing = frozen.clone();
    missing.logical_result_rows = None;
    assert!(encode_publication_payload(&missing, facts.binding()).is_err());
    let encoded = encode_publication_payload(&frozen, &facts.versions().binding_document).unwrap();
    let decoded = decode_publication_payload_with_state(
        &encoded,
        facts.source_revision().definition_revision,
        facts.source_revision().interpretation_revision,
        &facts.versions().binding_document,
        frozen.refresh_state.as_ref().unwrap(),
    )
    .unwrap();
    assert_eq!(decoded, frozen);
    decoded
}

#[test]
fn a_frozen_publication_completes_its_own_document_set() {
    let publication = frozen_roundtrip(Some(3));
    assert_eq!(publication.logical_result_rows, Some(3));
    assert_eq!(publication.inputs.len(), 1);
}

#[test]
fn a_publication_that_materialized_no_row_says_so() {
    assert_eq!(frozen_roundtrip(Some(0)).logical_result_rows, Some(0));
}
