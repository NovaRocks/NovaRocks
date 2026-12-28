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
use crate::persistence::codec::keyed::PolicyFreshness;
use crate::persistence::codec::{
    BindingDependency, BindingDocument, PublicationInput, ReadSelection,
};
use crate::persistence::definition::MvSourceRevision;
use crate::persistence::documents::MvDocumentError;
use crate::persistence::exact_revision::{
    persist_exact_connector_revision, restore_exact_query_revision, restore_persisted_object,
};
use crate::persistence::identity::PublicationIdentity;
use novarocks_connector_api::connector::{
    ConnectorMvRefreshState, ConnectorMvSourceName, ConnectorMvSourceState,
};
use novarocks_connector_types::{
    ConnectorCanonicalReadPoint, ConnectorExactSemanticRevision, ConnectorName, LakePublicationId,
};
use novarocks_scalar_types::CanonicalFactWriter;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// One refresh's complete watermark in B's order of versioned occurrences.
/// B's unknown-only positions have no connector endpoints and never enter
/// the standard source list. A real cross-catalog binding still has a pin.
///
/// The order and multiplicity are B's, not a table's: a self-join occupies two
/// occurrences of one physical object and records two inputs, because the
/// publication has to be able to say what each occurrence read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvPublicationInputs {
    inputs: Vec<PublicationInput>,
    view_sources: Vec<(ConnectorMvSourceName, i32)>,
    policy_sources: Vec<ConnectorMvSourceState>,
    policy_freshness: PolicyFreshness,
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
            policy_sources: Vec::new(),
            policy_freshness: PolicyFreshness::COMPARABLE,
        })
    }

    pub fn inputs(&self) -> &[PublicationInput] {
        &self.inputs
    }

    pub fn set_view_sources(&mut self, view_sources: Vec<(ConnectorMvSourceName, i32)>) {
        self.view_sources = view_sources;
    }

    /// Private facts never change the standard source list or its order.
    pub fn set_policy_sources(
        &mut self,
        sources: Vec<ConnectorMvSourceState>,
        freshness: PolicyFreshness,
    ) {
        self.policy_sources = sources;
        self.policy_freshness = freshness;
    }

    pub fn policy_sources(&self) -> &[ConnectorMvSourceState] {
        &self.policy_sources
    }

    pub fn policy_freshness(&self) -> PolicyFreshness {
        self.policy_freshness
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
        let connector =
            ConnectorName::parse("iceberg").map_err(|error| source_error(error.to_string()))?;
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
                connector.clone(),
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
            policy_sources: Vec::new(),
            policy_freshness: PolicyFreshness::COMPARABLE,
        })
    }
}

pub fn iceberg_source_uuid(object: &[u8]) -> Result<Uuid, MvDocumentError> {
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
    source: &MvSourceRevision,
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
        policy_sources: inputs.policy_sources.clone(),
        policy_freshness: inputs.policy_freshness,
        logical_result_rows,
        state_snapshot: None,
    })
}

#[cfg(test)]
mod tests;
