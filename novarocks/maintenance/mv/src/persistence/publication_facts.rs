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
use crate::persistence::codec::keyed::{PolicyFreshness, PolicySource};
use crate::persistence::codec::{BindingDocument, PublicationInput, ReadSelection};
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
    policy_sources: Vec<PolicySource>,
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
            policy_sources: Vec::new(),
            policy_freshness: PolicyFreshness::COMPARABLE,
        })
    }

    pub fn inputs(&self) -> &[PublicationInput] {
        &self.inputs
    }

    /// Private facts never change the standard source list or its order.
    pub fn set_policy_sources(&mut self, sources: Vec<PolicySource>, freshness: PolicyFreshness) {
        self.policy_sources = sources;
        self.policy_freshness = freshness;
    }

    pub fn policy_sources(&self) -> &[PolicySource] {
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
        let (source_states, _) = Self::project(binding, &self.inputs)?;
        Ok(ConnectorMvRefreshState {
            view_uuid: target_uuid(binding)?,
            view_version_id,
            refresh_start_timestamp_ms,
            source_states: source_states.into_iter().collect(),
        })
    }

    // Design: ADR-0438 (docs/adr/ADR-0438-publish-materialized-view-inputs-by-occurrence.md)
    pub(crate) fn check_projection(
        binding: &BindingDocument,
        inputs: &[PublicationInput],
        state: &ConnectorMvRefreshState,
    ) -> Result<Vec<Option<i64>>, MvDocumentError> {
        if target_uuid(binding)? != state.view_uuid
            || state.view_version_id <= 0
            || state.refresh_start_timestamp_ms > i64::MAX as u64
        {
            return Err(source_error(
                "MV refresh-state has an invalid target, version or time",
            ));
        }
        let (expected, endpoints) = Self::project(binding, inputs)?;
        if expected != state.source_states.iter().cloned().collect() {
            return Err(source_error(
                "MV refresh-state contradicts the private publication",
            ));
        }
        Ok(endpoints)
    }

    fn project(
        binding: &BindingDocument,
        inputs: &[PublicationInput],
    ) -> Result<(BTreeSet<ConnectorMvSourceState>, Vec<Option<i64>>), MvDocumentError> {
        super::codec::keyed::validate_publication_inputs(inputs, binding)?;
        let mut sources = BTreeSet::new();
        let mut endpoints = Vec::with_capacity(inputs.len());
        for (occurrence, input) in binding.occurrences.iter().zip(inputs) {
            let exact = restore_exact_query_revision(&input.object_id, &input.native_data_version)?;
            let Some(ConnectorCanonicalReadPoint::Snapshot(snapshot_id)) =
                exact.canonical_read_point()
            else {
                return Err(source_error(
                    "MV publication input is not an exact Iceberg snapshot",
                ));
            };
            if !occurrence.selection.accepts(snapshot_id) {
                return Err(source_error(
                    "MV endpoint contradicts its original selection",
                ));
            }
            endpoints.push(snapshot_id);
            let reference = match &occurrence.selection {
                ReadSelection::Current => Some("main".to_owned()),
                ReadSelection::Branch(name) => Some(name.clone()),
                ReadSelection::Tag(_)
                | ReadSelection::Snapshot(_)
                | ReadSelection::TimestampMillis(_) => None,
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
        for dependency in &binding.dependencies {
            let (uuid, version_id) = dependency
                .iceberg_version
                .ok_or_else(|| source_error("MV dependency has no public version"))?;
            sources.insert(ConnectorMvSourceState::View {
                source: ConnectorMvSourceName {
                    catalog: dependency.catalog.clone(),
                    namespace: dependency.namespace.clone(),
                    name: dependency.name.clone(),
                    uuid: Uuid::from_bytes(uuid),
                },
                version_id,
            });
        }
        Ok((sources, endpoints))
    }

    pub(crate) fn restore(
        binding: &BindingDocument,
        endpoints: &[Option<i64>],
    ) -> Result<Vec<PublicationInput>, MvDocumentError> {
        if endpoints.len() != binding.occurrences.len() {
            return Err(source_error(
                "MV publication endpoint count differs from binding",
            ));
        }
        let connector =
            ConnectorName::parse("iceberg").map_err(|error| source_error(error.to_string()))?;
        let mut inputs = Vec::with_capacity(binding.occurrences.len());
        for (occurrence, &snapshot_id) in binding.occurrences.iter().zip(endpoints) {
            let object = restore_persisted_object(&occurrence.object_id)?;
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
        }
        Ok(inputs)
    }
}

fn target_uuid(binding: &BindingDocument) -> Result<Uuid, MvDocumentError> {
    binding
        .view
        .as_ref()
        .and_then(|view| view.view_uuid)
        .map(Uuid::from_bytes)
        .ok_or_else(|| source_error("MV publication binding lacks the public view UUID"))
}

pub fn iceberg_source_uuid(object: &[u8]) -> Result<Uuid, MvDocumentError> {
    std::str::from_utf8(object)
        .ok()
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or_else(|| source_error("MV source object lacks its exact Iceberg UUID"))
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
