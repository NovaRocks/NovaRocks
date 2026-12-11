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

//! Freeze the exact occurrence watermark and the result carried by compact P.
use crate::persistence::codec::{
    BindingDependency, BindingDocument, PublicationInput, ReadSelection,
};
use crate::persistence::definition::MvAcceleratorSourceRevision;
use crate::persistence::documents::MvDocumentError;
use crate::persistence::exact_revision::{
    persist_exact_connector_revision, restore_exact_query_revision, restore_persisted_object,
};
use crate::persistence::identity::PublicationIdentity;
use novarocks_connector_api::connector::{
    ConnectorMvRefreshState, ConnectorMvSourceName, ConnectorMvSourceState,
};
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorExactSemanticRevision, ConnectorProviderId,
    LakePublicationId,
};
use novarocks_scalar_types::CanonicalFactWriter;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// One refresh's complete input watermark, in B's own occurrence order.
///
/// The order and multiplicity are B's, not a table's: a self-join occupies two
/// occurrences of one physical object and records two inputs, because the
/// publication has to be able to say what each occurrence read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvPublicationInputs {
    inputs: Vec<PublicationInput>,
    view_sources: Vec<(ConnectorMvSourceName, i32)>,
}

impl MvPublicationInputs {
    /// Freeze the watermark from the exact revision each B occurrence was
    /// pinned at.
    ///
    /// Every occurrence must be present and must still name the object B
    /// bound: a refresh that read something else is not a refresh of this
    /// definition, and saying so here is cheaper than discovering it when the
    /// document set is validated.
    pub fn freeze(
        binding: &BindingDocument,
        revision_by_occurrence: &BTreeMap<u32, ConnectorExactSemanticRevision>,
    ) -> Result<Self, String> {
        if revision_by_occurrence.len() != binding.occurrences.len() {
            return Err(format!(
                "MV publication needs one pinned revision per binding occurrence, but {} \
                 occurrences were pinned for {} occurrences",
                revision_by_occurrence.len(),
                binding.occurrences.len(),
            ));
        }
        let inputs = binding
            .occurrences
            .iter()
            .map(|occurrence| {
                let revision = revision_by_occurrence
                    .get(&occurrence.occurrence_id)
                    .ok_or_else(|| {
                        format!(
                            "MV publication has no pinned revision for binding occurrence {}",
                            occurrence.occurrence_id,
                        )
                    })?;
                let (object_id, native_data_version) = persist_exact_connector_revision(revision)
                    .map_err(|error| {
                    format!(
                        "persist the exact revision of binding occurrence {}: {error}",
                        occurrence.occurrence_id,
                    )
                })?;
                if object_id != occurrence.object_id {
                    return Err(format!(
                        "MV publication read a different object than binding occurrence {} \
                         binds",
                        occurrence.occurrence_id,
                    ));
                }
                Ok(PublicationInput {
                    relation_occurrence_id: occurrence.occurrence_id,
                    object_id,
                    native_data_version,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(Self {
            inputs,
            view_sources: Vec::new(),
        })
    }

    pub fn inputs(&self) -> &[PublicationInput] {
        &self.inputs
    }

    pub fn set_view_sources(&mut self, view_sources: Vec<(ConnectorMvSourceName, i32)>) {
        self.view_sources = view_sources;
    }

    pub fn refresh_state(
        &self,
        binding: &BindingDocument,
        view_version_id: i32,
        refresh_start_timestamp_ms: u64,
    ) -> Result<ConnectorMvRefreshState, MvDocumentError> {
        if view_version_id <= 0 || refresh_start_timestamp_ms > i64::MAX as u64 {
            return Err(source_error(
                "invalid MV refresh version or start timestamp",
            ));
        }
        super::codec::keyed::validate_publication_inputs(&self.inputs, binding)?;
        let mut sources = BTreeSet::new();
        for (occurrence, input) in binding.occurrences.iter().zip(&self.inputs) {
            let exact = restore_exact_query_revision(&input.object_id, &input.native_data_version)?;
            let Some(ConnectorCanonicalReadPoint::Snapshot(snapshot_id)) =
                exact.canonical_read_point()
            else {
                return Err(source_error(
                    "MV publication input is not an exact Iceberg snapshot",
                ));
            };
            let reference = match occurrence.selection {
                ReadSelection::Current => Some("main".to_owned()),
                ReadSelection::Snapshot => None,
                ReadSelection::Branch | ReadSelection::Tag => {
                    return Err(source_error(
                        "MV binding has no exact name for a source reference",
                    ));
                }
            };
            sources.insert(ConnectorMvSourceState::Table {
                source: ConnectorMvSourceName {
                    catalog: occurrence.catalog_at_binding.clone(),
                    namespace: vec![occurrence.namespace_at_binding.clone()],
                    name: occurrence.relation_at_binding.clone(),
                    uuid: iceberg_source_uuid(exact.object_identity().value())?,
                },
                snapshot_id,
                reference,
            });
        }
        sources.extend(self.view_sources.iter().map(|(source, version_id)| {
            ConnectorMvSourceState::View {
                source: source.clone(),
                version_id: *version_id,
            }
        }));
        let result = ConnectorMvRefreshState {
            view_version_id,
            refresh_start_timestamp_ms,
            source_states: sources.into_iter().collect(),
        };
        if Self::from_refresh_state(binding, &result)?.inputs != self.inputs {
            return Err(source_error(
                "MV refresh-state does not describe the frozen inputs",
            ));
        }
        Ok(result)
    }

    /// Recover the exact occurrence watermark from its B and the standard record.
    pub fn from_refresh_state(
        binding: &BindingDocument,
        state: &ConnectorMvRefreshState,
    ) -> Result<Self, MvDocumentError> {
        if state.view_version_id <= 0 || state.refresh_start_timestamp_ms > i64::MAX as u64 {
            return Err(source_error(
                "invalid MV refresh version or start timestamp",
            ));
        }
        let mut table_states = BTreeMap::new();
        let mut views_by_uuid = BTreeMap::<_, Vec<_>>::new();
        let mut identities = BTreeSet::new();
        let mut unique_sources = BTreeSet::new();
        for (index, source) in state.source_states.iter().enumerate() {
            if !unique_sources.insert(source) {
                continue;
            }
            match source {
                ConnectorMvSourceState::Table {
                    source,
                    snapshot_id,
                    reference,
                } => {
                    if !identities.insert((
                        source.catalog.as_str(),
                        source.uuid,
                        reference.as_deref(),
                        if reference.is_none() {
                            *snapshot_id
                        } else {
                            None
                        },
                    )) {
                        return Err(source_error("duplicate table identity in MV refresh-state"));
                    }
                    table_states
                        .entry((source.catalog.as_str(), source.uuid, reference.as_deref()))
                        .or_insert_with(Vec::new)
                        .push((index, *snapshot_id));
                }
                ConnectorMvSourceState::View { source, version_id } => {
                    let entries = views_by_uuid.entry((source.uuid, *version_id)).or_default();
                    if entries
                        .iter()
                        .any(|(_, name): &(usize, &ConnectorMvSourceName)| {
                            name.catalog == source.catalog
                        })
                    {
                        return Err(source_error("duplicate view identity in MV refresh-state"));
                    }
                    entries.push((index, source));
                }
                ConnectorMvSourceState::Unrecognized { source_type } => {
                    return Err(source_error(format!(
                        "unrecognized native MV refresh source type: {source_type}"
                    )));
                }
            }
        }
        let mut matched = BTreeSet::new();
        let provider = ConnectorProviderId::parse("iceberg")
            .map_err(|error| source_error(error.to_string()))?;
        let mut inputs = Vec::with_capacity(binding.occurrences.len());
        for occurrence in &binding.occurrences {
            let object = restore_persisted_object(&occurrence.object_id)?;
            let uuid = iceberg_source_uuid(object.as_bytes())?;
            let reference = match occurrence.selection {
                ReadSelection::Current => Some("main"),
                ReadSelection::Snapshot => None,
                ReadSelection::Branch | ReadSelection::Tag => {
                    return Err(source_error(
                        "MV binding has no exact name for a source reference",
                    ));
                }
            };
            let Some(&[(index, snapshot_id)]) = table_states
                .get(&(occurrence.catalog_at_binding.as_str(), uuid, reference))
                .map(Vec::as_slice)
            else {
                return Err(source_error(format!(
                    "MV refresh-state has no unique source for binding occurrence {}",
                    occurrence.occurrence_id,
                )));
            };
            let exact = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                provider.clone(),
                &object,
                snapshot_id,
            )?;
            if !crate::freshness::binding_covers_source_revision(occurrence, &exact)? {
                return Err(source_error(
                    "MV refresh-state source contradicts its binding",
                ));
            }
            let (object_id, native_data_version) = persist_exact_connector_revision(&exact)?;
            inputs.push(PublicationInput {
                relation_occurrence_id: occurrence.occurrence_id,
                object_id,
                native_data_version,
            });
            matched.insert(index);
        }
        let mut view_sources = BTreeSet::new();
        for dependency in &binding.dependencies {
            let (uuid, version, expected_object) = match dependency {
                BindingDependency::View {
                    iceberg_version: Some((uuid, version)),
                    ..
                } => (Uuid::from_bytes(*uuid), *version, None),
                BindingDependency::NestedMvView {
                    object_id,
                    view_uuid,
                    version_id,
                    ..
                } => (Uuid::from_bytes(*view_uuid), *version_id, Some(object_id)),
                _ => {
                    return Err(source_error(
                        "native MV binding dependency lacks an Iceberg view version",
                    ));
                }
            };
            let mut candidates = views_by_uuid.get(&(uuid, version)).into_iter().flatten().filter(
                |(_, source)| match expected_object {
                    Some(object) => nested_mv_view_dependency_fact(&source.catalog, object.as_bytes(), uuid, version)
                        .as_slice() == dependency.canonical_bytes(),
                    None => matches!(dependency, BindingDependency::View { identity, .. }
                        if ordinary_view_identity_fact(&source.catalog, uuid).as_slice() == identity.as_ref()),
                },
            );
            let Some((index, source)) = candidates.next().filter(|_| candidates.next().is_none())
            else {
                return Err(source_error(format!(
                    "MV refresh-state has no unique bound view {uuid} version {version}"
                )));
            };
            matched.insert(*index);
            view_sources.insert(((**source).clone(), version));
        }
        if matched.len() != unique_sources.len() {
            return Err(source_error(
                "MV refresh-state has sources outside its binding",
            ));
        }
        Ok(Self {
            inputs,
            view_sources: view_sources.into_iter().collect(),
        })
    }
}

fn iceberg_source_uuid(object: &[u8]) -> Result<Uuid, MvDocumentError> {
    std::str::from_utf8(object)
        .ok()
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or_else(|| source_error("MV source object lacks its exact Iceberg UUID"))
}

fn ordinary_view_identity_fact(catalog: &str, uuid: Uuid) -> Vec<u8> {
    let mut fact = CanonicalFactWriter::new("novarocks.mv.observed-view", 1);
    fact.text(catalog);
    fact.bytes(uuid.as_bytes());
    fact.finish()
}

fn nested_mv_view_dependency_fact(
    catalog: &str,
    object: &[u8],
    uuid: Uuid,
    version: i32,
) -> Vec<u8> {
    let mut fact = CanonicalFactWriter::new("novarocks.mv.nested-mv-binding", 2);
    fact.text(catalog);
    fact.bytes(object);
    fact.bytes(uuid.as_bytes());
    fact.i32(version);
    fact.text("trino");
    fact.finish()
}

fn source_error(message: impl Into<String>) -> MvDocumentError {
    MvDocumentError::Contract(message.into())
}

/// Freeze the actual layout-1 publication facts and exact occurrence watermark.
pub fn freeze_keyed_publication_document(
    source: &MvAcceleratorSourceRevision,
    publication_id: LakePublicationId,
    inputs: &MvPublicationInputs,
    logical_result_rows: Option<u64>,
    prepared_at_ms: u64,
) -> Result<crate::persistence::codec::keyed::KeyedPublicationDocument, String> {
    if prepared_at_ms > i64::MAX as u64 {
        return Err("publication frozen timestamp exceeds i64".into());
    }
    Ok(crate::persistence::codec::keyed::KeyedPublicationDocument {
        refresh_state: None,
        publication_prepared_at_ms: prepared_at_ms,
        publication_id: PublicationIdentity::try_new(publication_id.to_bytes().to_vec())
            .map_err(|e| e.to_string())?,
        definition_revision: source.definition_revision,
        interpretation_revision: source.interpretation_revision,
        inputs: inputs.inputs.clone(),
        logical_result_rows,
        state_snapshot: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use novarocks_connector_types::{ConnectorProviderId, ConnectorTableObjectId};
    fn revision(object_value: u8, snapshot_id: i64) -> ConnectorExactSemanticRevision {
        let object = ConnectorTableObjectId::try_new(Bytes::from(
            Uuid::from_bytes([object_value; 16]).to_string(),
        ))
        .expect("source object");
        ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            ConnectorProviderId::parse("iceberg").expect("provider"),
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
    fn a_self_join_records_one_input_per_occurrence() {
        let fixture = crate::persistence::test_support::MvDocumentFixture::new();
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
        let mut binding = crate::persistence::test_support::MvDocumentFixture::new().binding;
        for occurrence in &mut binding.occurrences {
            occurrence.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
        }
        let inputs = MvPublicationInputs::freeze(&binding, &pinned_at_binding()).unwrap();
        let mut state = inputs.refresh_state(&binding, 1, 42).unwrap();
        assert_eq!(state.source_states.len(), 1);

        state.source_states.push(state.source_states[0].clone());
        assert_eq!(
            MvPublicationInputs::from_refresh_state(&binding, &state).unwrap(),
            inputs
        );

        let ConnectorMvSourceState::Table { snapshot_id, .. } = &mut state.source_states[1] else {
            panic!("expected table source state");
        };
        *snapshot_id = Some(10);
        assert!(MvPublicationInputs::from_refresh_state(&binding, &state).is_err());
    }

    #[test]
    fn an_unpinned_occurrence_fails_closed() {
        let fixture = crate::persistence::test_support::MvDocumentFixture::new();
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
        let fixture = crate::persistence::test_support::MvDocumentFixture::new();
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
            decode_publication_payload, encode_publication_payload,
        };
        let facts = crate::persistence::test_support::KeyedProjectionFixture::new(
            crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
            Some(1),
        )
        .build()
        .unwrap();
        let inputs = MvPublicationInputs::freeze(facts.binding(), &pinned_at_binding()).unwrap();
        let frozen = freeze_keyed_publication_document(
            facts.source_revision(),
            novarocks_connector_types::testkit::lake_publication_id(),
            &inputs,
            rows,
            1_700_000_020_000,
        )
        .unwrap();
        let encoded =
            encode_publication_payload(&frozen, &facts.versions().binding_document).unwrap();
        let decoded = decode_publication_payload(
            &encoded,
            facts.source_revision().definition_revision,
            facts.source_revision().interpretation_revision,
            &facts.versions().binding_document,
        )
        .unwrap();
        assert_eq!(decoded, frozen);
        decoded
    }

    #[test]
    fn a_frozen_publication_completes_its_own_document_set() {
        let publication = frozen_roundtrip(Some(3));
        assert_eq!(publication.logical_result_rows, Some(3));
        assert_eq!(publication.inputs.len(), 2);
    }

    #[test]
    fn a_publication_that_materialized_no_row_says_so() {
        assert_eq!(frozen_roundtrip(Some(0)).logical_result_rows, Some(0));
        assert_eq!(frozen_roundtrip(None).logical_result_rows, None);
    }
}
