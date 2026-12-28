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

//! Check the private choice of source vector and alignment before applying
//! each possible state write to the same observation.

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorAggregateStateSnapshot, aggregate_state_table_name,
};
use novarocks_connector_types::{
    ConnectorExactSemanticRevision, ConnectorMutationOperationId, ConnectorName,
};
use uuid::Uuid;

use super::*;
use crate::persistence::{
    aggregate_state::{
        AggregateStateBinding, AggregateStateHash, AggregateStateLayout,
        AggregateStateLayoutReference, AggregateStateRelation,
        build_aggregate_state_layout_version, build_aggregate_state_publication,
    },
    codec::keyed::{encode_binding, encode_view_interpretation},
    exact_revision::{persist_exact_connector_revision, restore_persisted_object},
    identity::PublicationIdentity,
    keyed_documents::keyed_view_fixture,
    test_support::{
        MvDocumentFixture, fixture_public_view, fixture_refresh_state, prepare_fixture_view_binding,
    },
};
use AggregateResultPublication as Publication;
use AggregateStateWrite as Write;
use ConnectorAggregateStateHistory as History;

fn identity(binding: &BindingDocument) -> DocumentIdentity {
    DocumentIdentity::from_bytes(*encode_binding(binding).unwrap().revision().as_bytes())
}

fn endpoints(binding: &BindingDocument, snapshot: i64) -> Vec<PublicationInput> {
    binding
        .occurrences
        .iter()
        .map(|occurrence| {
            let object = restore_persisted_object(&occurrence.object_id).unwrap();
            let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                ConnectorName::parse("iceberg").unwrap(),
                &object,
                Some(snapshot),
            )
            .unwrap();
            let (object_id, native_data_version) =
                persist_exact_connector_revision(&revision).unwrap();
            PublicationInput {
                relation_occurrence_id: occurrence.occurrence_id,
                object_id,
                native_data_version,
            }
        })
        .collect()
}

struct Fixture {
    binding: BindingDocument,
    publication: KeyedPublicationDocument,
    observation: ConnectorAggregateStateObservation,
}

impl Fixture {
    // P points at T5 with progress W10. The observed physical head is T6.
    fn new(writer: i64, source: i64, update: AggregateStateUpdate) -> Self {
        let layout = build_aggregate_state_layout_version(&AggregateStateLayout {
            hash: AggregateStateHash::ExchangeV1,
            relation_id_field: 1,
            group_hash_field: 2,
            relations: vec![AggregateStateRelation {
                relation_id: 1,
                group_keys: Vec::new(),
                calls: Vec::new(),
                row_count_field: 3,
            }],
        })
        .unwrap();
        let reference = AggregateStateLayoutReference::from_version(&layout).unwrap();
        let operation = ConnectorMutationOperationId::from_bytes([2; 16]);
        let fixture = MvDocumentFixture::aggregate();
        let (_, mut current, _) = keyed_view_fixture(Some(6), true);
        let public = fixture_public_view(
            &current.table,
            &fixture.definition,
            &fixture.binding,
            &fixture.interpretation,
        );
        let mut binding = fixture.binding;
        prepare_fixture_view_binding(&mut binding, &public).unwrap();
        binding.aggregate_state = Some(AggregateStateBinding {
            table_name: aggregate_state_table_name(operation),
            table_uuid: Uuid::from_bytes([3; 16]),
            storage_uuid: Uuid::from_bytes([4; 16]),
            layout: Some(reference),
        });
        binding.occurrences[0].complete_name_mapping = Some(Bytes::from_static(b"old map"));
        let inputs = endpoints(&binding, 10);
        let publication = KeyedPublicationDocument {
            policy_sources: Vec::new(),
            policy_freshness: crate::persistence::codec::keyed::PolicyFreshness::COMPARABLE,
            refresh_state: Some(fixture_refresh_state(&binding, &inputs, 1, 42)),
            publication_prepared_at_ms: 42,
            publication_id: PublicationIdentity::try_new(vec![0x11; 16]).unwrap(),
            definition_revision: fixture.interpretation.definition_revision,
            interpretation_revision: encode_view_interpretation(&fixture.interpretation)
                .unwrap()
                .revision(),
            inputs,
            logical_result_rows: Some(1),
            state_snapshot: Some(5),
        };
        let latest = AggregateStateRecord {
            generation: AggregateStateGeneration::from_binding(&binding).unwrap(),
            view_version_id: 1,
            operation,
            update,
            binding: identity(&binding),
            layout: reference,
            from: (update == AggregateStateUpdate::Incremental).then(|| endpoints(&binding, 10)),
            to: endpoints(&binding, source),
        };
        let state = build_aggregate_state_publication(&latest, &layout).unwrap();
        current.versions.insert(layout.identity(), layout);
        let snapshot = ConnectorAggregateStateSnapshot {
            snapshot_id: writer,
            record: state.records[0].clone(),
        };
        let history = if writer == 5 {
            History::Unchanged
        } else {
            History::Changes(vec![snapshot.clone()])
        };
        Self {
            binding,
            publication,
            observation: ConnectorAggregateStateObservation {
                current,
                head: ConnectorAggregateStateHead::Proven(snapshot),
                history,
            },
        }
    }

    fn observe(&self) -> Result<AggregateRefreshBaseline, MvDocumentError> {
        AggregateRefreshBaseline::observe(
            AggregateRefreshTarget::Published(&self.publication),
            &self.observation,
        )
    }

    fn baseline(&self) -> AggregateRefreshBaseline {
        let mut baseline = self.observe().unwrap();
        baseline
            .require_view_generation(
                identity(&self.binding),
                &self.binding,
                false,
                1,
                Some(1),
                true,
            )
            .unwrap();
        baseline
    }
}

fn publication(
    baseline: &AggregateRefreshBaseline,
    write: AggregateStateWrite,
    same_endpoints: bool,
    ordinary: bool,
) -> AggregateResultPublication {
    baseline.effects(write, same_endpoints, ordinary).unwrap()
}

fn assert_requires_complete(baseline: &AggregateRefreshBaseline) {
    assert_eq!(baseline.head, Some(6));
    assert!(baseline.from.is_none());
    for write in [Write::None, Write::Incremental] {
        assert!(baseline.effects(write, true, true).is_err());
    }
    assert_eq!(
        publication(baseline, Write::Complete, false, true),
        Publication::Replace
    );
}

#[test]
fn leading_state_must_have_used_the_current_complete_name_mapping() {
    let fixture = Fixture::new(6, 11, AggregateStateUpdate::Incremental);
    let mut baseline = fixture.observe().unwrap();
    let mut missing_view = fixture.binding.clone();
    missing_view.view = None;
    assert!(
        baseline
            .require_view_generation(
                identity(&fixture.binding),
                &missing_view,
                false,
                1,
                Some(1),
                true
            )
            .is_err()
    );
    assert_eq!(
        fixture.baseline().from,
        Some(endpoints(&fixture.binding, 11))
    );
    let mut changed = fixture.binding.clone();
    changed.occurrences[0].complete_name_mapping = Some(Bytes::from_static(b"new map"));
    baseline
        .require_view_generation(identity(&changed), &changed, false, 1, Some(1), true)
        .unwrap();
    assert_requires_complete(&baseline);
}

#[test]
fn leading_state_replaces_the_result_for_every_state_write_including_no_op() {
    let fixture = Fixture::new(6, 11, AggregateStateUpdate::Incremental);
    let baseline = fixture.baseline();
    assert_eq!(baseline.head, Some(6));
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 11)));
    for (write, same, ordinary) in [
        (Write::None, true, true),
        (Write::None, false, true),
        (Write::None, false, false),
        (Write::Incremental, false, true),
        (Write::Complete, false, true),
    ] {
        assert_eq!(
            publication(&baseline, write, same, ordinary),
            Publication::Replace
        );
    }
}

#[test]
fn a_content_preserving_rewrite_keeps_the_published_state_for_no_data_changes() {
    let fixture = Fixture::new(5, 8, AggregateStateUpdate::Complete);
    let baseline = fixture.baseline();
    assert_eq!(baseline.head, Some(6));
    assert_eq!(
        baseline.latest.as_ref().unwrap().to,
        endpoints(&fixture.binding, 8)
    );
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 10)));
    assert_eq!(
        publication(&baseline, Write::Incremental, false, true),
        Publication::ApplyChanges {
            from_state_snapshot: 6
        }
    );
    for (same, ordinary) in [(false, true), (false, false), (true, false)] {
        assert_eq!(
            publication(&baseline, Write::None, same, ordinary),
            Publication::AdvanceProgress { state_snapshot: 6 }
        );
    }
    assert_eq!(
        publication(&baseline, Write::None, true, true),
        Publication::NoChange
    );
    assert_eq!(
        publication(&baseline, Write::Complete, false, true),
        Publication::Replace
    );
}

#[test]
fn incomplete_but_proved_state_history_uses_a_full_result_replacement() {
    let mut fixture = Fixture::new(6, 11, AggregateStateUpdate::Incremental);
    fixture.observation.history = History::Incomplete;
    let baseline = fixture.baseline();
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 11)));
    assert_eq!(
        publication(&baseline, Write::None, true, true),
        Publication::Replace
    );
    assert_eq!(
        publication(&baseline, Write::Incremental, false, true),
        Publication::Replace
    );
    fixture.observation.head = ConnectorAggregateStateHead::Unproven;
    assert_requires_complete(&fixture.baseline());
}

#[test]
fn missing_publication_requires_an_independent_complete_state() {
    for update in [
        AggregateStateUpdate::Complete,
        AggregateStateUpdate::Incremental,
    ] {
        let mut fixture = Fixture::new(6, 11, update);
        fixture.observation.history = History::NoPublication;
        for (target, first) in [
            (AggregateRefreshTarget::FirstRefresh, true),
            (AggregateRefreshTarget::Replace, false),
        ] {
            let mut baseline =
                AggregateRefreshBaseline::observe(target, &fixture.observation).unwrap();
            baseline
                .require_view_generation(
                    identity(&fixture.binding),
                    &fixture.binding,
                    first,
                    1,
                    None,
                    false,
                )
                .unwrap();
            if update == AggregateStateUpdate::Complete {
                assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 11)));
                assert_eq!(
                    publication(&baseline, Write::None, true, true),
                    Publication::Replace
                );
                assert_eq!(
                    publication(&baseline, Write::Incremental, false, true),
                    Publication::Replace
                );
            } else {
                assert_requires_complete(&baseline);
            }
        }
    }
}

#[test]
fn a_reset_or_different_view_version_invalidates_the_source_basis_but_keeps_main() {
    let fixture = Fixture::new(6, 11, AggregateStateUpdate::Complete);
    let mut reset = fixture.binding.clone();
    reset.view.as_mut().unwrap().reset_operation_id = Some([7; 16]);
    for (binding, version) in [(&reset, 1), (&fixture.binding, 2)] {
        let mut baseline = fixture.observe().unwrap();
        baseline
            .require_view_generation(identity(binding), binding, false, version, Some(1), true)
            .unwrap();
        assert_requires_complete(&baseline);
    }
}

#[test]
fn corrupt_history_cannot_be_ignored_when_replacing_the_result() {
    let mut fixture = Fixture::new(6, 11, AggregateStateUpdate::Incremental);
    let History::Changes(changes) = &mut fixture.observation.history else {
        unreachable!()
    };
    let mut damaged = changes[0].clone();
    damaged.snapshot_id = 4;
    damaged.record.payload = Bytes::new();
    changes.insert(0, damaged);
    assert!(fixture.observe().is_err());
}

#[test]
fn losing_publication_eligibility_discards_only_its_progress() {
    let fixture = Fixture::new(5, 8, AggregateStateUpdate::Complete);
    let mut baseline = fixture.observe().unwrap();
    assert_eq!(baseline.published, PublishedState::Unchanged);
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 10)));
    baseline
        .require_view_generation(
            identity(&fixture.binding),
            &fixture.binding,
            false,
            1,
            None,
            true,
        )
        .unwrap();
    assert_eq!(baseline.published, PublishedState::Replace);
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 8)));
    assert_eq!(
        publication(&baseline, Write::None, true, true),
        Publication::Replace
    );
}

#[test]
fn inconsistent_occurrences_in_the_exact_state_binding_are_reported() {
    let fixture = Fixture::new(6, 11, AggregateStateUpdate::Complete);
    let mut baseline = fixture.observe().unwrap();
    baseline.latest.as_mut().unwrap().to[0].relation_occurrence_id += 1;
    assert!(
        baseline
            .require_view_generation(
                identity(&fixture.binding),
                &fixture.binding,
                false,
                1,
                Some(1),
                true,
            )
            .is_err()
    );
}

#[test]
fn leading_policy_state_is_recomputed_even_when_both_callers_have_the_same_mark() {
    let fixture = Fixture::new(6, 11, AggregateStateUpdate::Complete);
    let mut restricted = fixture.binding.clone();
    restricted.view.as_mut().unwrap().policy_applied = true;
    for (previous, next) in [
        (&restricted, &restricted),
        (&fixture.binding, &restricted),
        (&restricted, &fixture.binding),
    ] {
        let mut baseline = fixture.observe().unwrap();
        baseline.latest.as_mut().unwrap().binding = identity(previous);
        baseline
            .require_view_generation(identity(next), next, false, 1, Some(1), false)
            .unwrap();
        assert_requires_complete(&baseline);
    }
    assert_eq!(
        fixture.baseline().from,
        Some(endpoints(&fixture.binding, 11))
    );
}

#[test]
fn only_progress_keeps_the_policy_mark_of_the_stored_rows() {
    use MvRefreshPublicationTechnique::{Full, Incremental, MetadataOnly};

    let clean = Fixture::new(6, 11, AggregateStateUpdate::Complete).binding;
    let mut restricted = clean.clone();
    restricted.view.as_mut().unwrap().policy_applied = true;
    for (stored, current, stored_mark, current_mark) in [
        (&clean, &restricted, false, true),
        (&restricted, &clean, true, false),
    ] {
        for technique in [Full, Incremental] {
            assert_eq!(
                visible_rows_policy_applied(technique, stored, current),
                current_mark
            );
        }
        assert_eq!(
            visible_rows_policy_applied(MetadataOnly, stored, current),
            stored_mark
        );
    }
}

#[test]
fn aligned_but_ineligible_publication_does_not_lend_its_progress_to_the_state() {
    let fixture = Fixture::new(5, 8, AggregateStateUpdate::Complete);
    let mut baseline = fixture.observe().unwrap();
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 10)));
    assert!(baseline.aligned());
    // P gained a mapping and advanced. Removing it restores T's original B.
    baseline
        .require_view_generation(
            identity(&fixture.binding),
            &fixture.binding,
            false,
            1,
            Some(1),
            false,
        )
        .unwrap();
    assert_eq!(baseline.from, Some(endpoints(&fixture.binding, 8)));
    assert!(!baseline.aligned());
    assert_eq!(baseline.head, Some(6));
    for write in [Write::None, Write::Incremental] {
        assert_eq!(
            publication(&baseline, write, false, true),
            Publication::Replace
        );
    }

    let mut rebound = fixture.binding.clone();
    rebound.occurrences[0].complete_name_mapping = Some(Bytes::from_static(b"different alias"));
    let mut baseline = fixture.observe().unwrap();
    baseline
        .require_view_generation(identity(&rebound), &rebound, false, 1, Some(1), false)
        .unwrap();
    assert_eq!(baseline.head, Some(6));
    assert_requires_complete(&baseline);
}

#[test]
fn only_an_aligned_compatible_publication_can_carry_new_field_mappings() {
    let fixture = Fixture::new(5, 8, AggregateStateUpdate::Complete);
    let mut appended = fixture.binding.clone();
    appended.occurrences[0].complete_name_mapping =
        Some(Bytes::from_static(b"mapping including new field"));
    let mut aligned = fixture.observe().unwrap();
    aligned
        .require_view_generation(identity(&appended), &appended, false, 1, Some(1), true)
        .unwrap();
    assert_eq!(aligned.from, Some(endpoints(&fixture.binding, 10)));
    assert_eq!(
        publication(&aligned, Write::Incremental, false, true),
        Publication::ApplyChanges {
            from_state_snapshot: 6
        }
    );
    let leading = Fixture::new(6, 11, AggregateStateUpdate::Incremental);
    let mut independent = leading.observe().unwrap();
    independent
        .require_view_generation(
            identity(&leading.binding),
            &leading.binding,
            false,
            1,
            Some(1),
            false,
        )
        .unwrap();
    assert_eq!(independent.from, Some(endpoints(&leading.binding, 11)));
    assert_eq!(
        publication(&independent, Write::None, true, true),
        Publication::Replace
    );
    let mut next = leading.binding.clone();
    next.occurrences[0].complete_name_mapping =
        appended.occurrences[0].complete_name_mapping.clone();
    independent
        .require_view_generation(identity(&next), &next, false, 1, Some(1), false)
        .unwrap();
    assert_requires_complete(&independent);
}
