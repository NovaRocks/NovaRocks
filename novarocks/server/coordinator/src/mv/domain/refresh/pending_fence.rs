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

//! Freeze the exact ContentLocate window and validate its one marker effect.

use crate::mv::domain::rewrite::context::IcebergMvRewriteContext;
use novarocks_connector_api::connector::{
    ConnectorMarkerKey, ConnectorMarkerValue, ConnectorSnapshotRecord, KeyedDocumentView,
};
use novarocks_mv::{
    persistence::{
        codec::{Marker, PendingEvidence, PendingVerificationRequirement, SourceVersionWindow},
        exact_revision::persist_exact_connector_revision,
        identity::{DocumentRevision, PublicationIdentity},
        keyed_documents::{MvKeyedObservedCurrentDocuments, MvStrictRecoveryPublication},
        resolution::ApplicablePublication,
    },
    product::MvRefreshAttemptIdentity,
};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct PendingFence {
    publication: PublicationIdentity,
    evidence: PendingEvidence,
    recovery: Option<Arc<MvStrictRecoveryPublication>>,
    baseline_rows: Option<u64>,
    baseline_record: ConnectorSnapshotRecord,
    before: KeyedDocumentView,
    key: ConnectorMarkerKey,
    value: ConnectorMarkerValue,
}

impl PendingFence {
    pub(crate) fn freeze(
        original: &MvKeyedObservedCurrentDocuments,
        rewrite: &IcebergMvRewriteContext,
        attempt: &MvRefreshAttemptIdentity,
        requirement: PendingVerificationRequirement,
        refresh_start_ms: u64,
    ) -> Result<Self, String> {
        let ApplicablePublication::Bound(publication) = original.applicable_publication() else {
            return Err("MV content location has no applicable original publication".into());
        };
        let applicability = original.eligibility();
        if !applicability.rewrite_serving || applicability.strict_recovery_required {
            return Err("MV original publication cannot start a new content verification".into());
        }
        if original.view.object_id
            != rewrite
                .mv_definition
                .facts
                .source_revision()
                .target_object_id
            || original.versions != *rewrite.mv_definition.facts.versions()
            || original.publication_revision
                != rewrite
                    .mv_definition
                    .facts
                    .source_revision()
                    .publication_revision
            || original.view.current_snapshot != rewrite.target_snapshot_id
        {
            return Err(
                "MV content fence and the immutable rewrite use different generations".into(),
            );
        }
        let baseline_snapshot = rewrite
            .target_snapshot_id
            .ok_or("MV content verification has no original main snapshot")?;
        let storage = uuid::Uuid::parse_str(&rewrite.target_table_uuid)
            .map_err(|error| format!("MV content storage identity is invalid: {error}"))?;
        if storage.to_string().as_bytes() != original.view.object_id.as_bytes().as_ref() {
            return Err("MV content UUID differs from the original object identity".into());
        }
        let mut source_windows = rewrite
            .base_refs
            .iter()
            .map(|base| {
                let from = rewrite.previous_revision(base)?;
                let to = rewrite
                    .pin
                    .get(&base.occurrence_id)
                    .ok_or("MV content fence lost its exact To observation")?;
                let (from_object, from) =
                    persist_exact_connector_revision(from).map_err(|error| error.to_string())?;
                let (to_object, to) = persist_exact_connector_revision(&to.semantic_revision)
                    .map_err(|error| error.to_string())?;
                if from_object != to_object {
                    return Err("MV content window spans different source objects".into());
                }
                Ok(SourceVersionWindow {
                    occurrence: base.occurrence_id.get(),
                    from,
                    to,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        source_windows.sort_by_key(|window| window.occurrence);
        let view = &original.public_view;
        let evidence = PendingEvidence {
            attempt: attempt.publication_id.to_bytes(),
            refresh_identity: uuid::Uuid::now_v7(),
            source_windows,
            storage_uuid: *storage.as_bytes(),
            baseline_snapshot,
            record_carrier: original
                .publication_snapshot
                .ok_or("Pending has no record carrier")?,
            binding_ref: original.versions.binding.identity(),
            view_uuid: view.version.uuid,
            view_version_id: view.version.version_id,
            refresh_start_ms,
            mapping_revision: DocumentRevision::try_from_bytes(
                &original.versions.mapping.identity().to_bytes(),
            )
            .map_err(|error| error.to_string())?,
            verification_requirement: requirement,
        };
        Self::from_window(original, publication, evidence)
    }

    fn from_window(
        original: &MvKeyedObservedCurrentDocuments,
        publication: &PublicationIdentity,
        evidence: PendingEvidence,
    ) -> Result<Self, String> {
        let (key, value) = (Marker::Pending {
            publication: publication.clone(),
            evidence: evidence.clone(),
        })
        .encode()
        .map_err(|error| error.to_string())?;
        if original.view.markers.contains_key(&key) {
            return Err("MV content attempt already has an original marker".into());
        }
        let baseline_record = original
            .publication_record
            .as_ref()
            .ok_or("MV content fence has no exact applicable publication record")?
            .clone();
        Ok(Self {
            publication: publication.clone(),
            evidence,
            recovery: None,
            baseline_record,
            baseline_rows: original
                .publication
                .as_ref()
                .and_then(|publication| publication.logical_result_rows),
            before: original.view.clone(),
            key,
            value,
        })
    }

    pub(crate) const fn refresh_start_ms(&self) -> u64 {
        self.evidence.refresh_start_ms
    }

    pub(crate) fn recover(
        observed: &MvKeyedObservedCurrentDocuments,
        publication: PublicationIdentity,
        evidence: PendingEvidence,
        baseline_rows: Option<u64>,
        baseline_record: ConnectorSnapshotRecord,
        recovery: MvStrictRecoveryPublication,
    ) -> Result<Self, String> {
        let (key, value) = (Marker::Pending {
            publication: publication.clone(),
            evidence: evidence.clone(),
        })
        .encode()
        .map_err(|error| error.to_string())?;
        let fence = Self {
            publication,
            evidence,
            before: observed.view.clone(),
            key,
            value,
            recovery: Some(Arc::new(recovery)),
            baseline_rows,
            baseline_record,
        };
        fence.verify(observed)?;
        Ok(fence)
    }

    pub(crate) fn baseline_record(&self) -> &ConnectorSnapshotRecord {
        &self.baseline_record
    }

    pub(crate) fn evidence(&self) -> &PendingEvidence {
        &self.evidence
    }

    pub(crate) const fn baseline_rows(&self) -> Option<u64> {
        self.baseline_rows
    }

    pub(crate) const fn is_recovery(&self) -> bool {
        self.recovery.is_some()
    }

    pub(crate) fn recovery_publication(&self) -> Option<Arc<MvStrictRecoveryPublication>> {
        self.recovery.clone()
    }

    pub(crate) fn marker(&self) -> Marker {
        Marker::Pending {
            publication: self.publication.clone(),
            evidence: self.evidence.clone(),
        }
    }

    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn marked_for_test(
        original: &MvKeyedObservedCurrentDocuments,
        evidence: PendingEvidence,
    ) -> Self {
        let ApplicablePublication::Bound(publication) = original.applicable_publication() else {
            panic!("missing baseline publication")
        };
        Self::from_window(original, publication, evidence).unwrap()
    }

    pub(crate) fn key(&self) -> &ConnectorMarkerKey {
        &self.key
    }

    pub(crate) fn publication(&self) -> &PublicationIdentity {
        &self.publication
    }

    pub(crate) fn requirement(&self) -> PendingVerificationRequirement {
        self.evidence.verification_requirement
    }

    pub(crate) fn verify(&self, documents: &MvKeyedObservedCurrentDocuments) -> Result<(), String> {
        let current_publication = match documents.applicable_publication() {
            ApplicablePublication::Bound(publication) => publication == &self.publication,
            ApplicablePublication::Unattributed => self.is_recovery(),
            _ => false,
        };
        if !current_publication
            || !documents.eligibility().strict_recovery_required
            || !matches_marked_current(
                &self.before,
                &self.key,
                &self.value,
                documents,
                !self.is_recovery(),
            )
        {
            return Err(
                "MV Current differs from the original plus its exact Pending marker".into(),
            );
        }
        Ok(())
    }
}

pub(crate) fn matches_marked_current(
    before: &KeyedDocumentView,
    key: &ConnectorMarkerKey,
    value: &ConnectorMarkerValue,
    current: &MvKeyedObservedCurrentDocuments,
    allow_peer_pending: bool,
) -> bool {
    if current.view.markers.get(key) != Some(value) {
        return false;
    }
    let mut expected = before.clone();
    expected.markers.insert(key.clone(), value.clone());
    expected.metadata_version = current.view.metadata_version.clone();
    if allow_peer_pending
        && let Some((
            _,
            Marker::Pending {
                publication,
                evidence,
            },
        )) = current
            .markers()
            .iter()
            .find(|(candidate, _)| candidate == key)
    {
        // An independently admitted writer may add its own active obligation
        // to the same publication without changing the original fence.
        let active = current.eligibility().active;
        for (peer_key, marker) in current.markers() {
            if let Marker::Pending {
                publication: peer_publication,
                evidence: peer,
            } = marker
                && !expected.markers.contains_key(peer_key)
                && peer_publication == publication
                && peer.storage_uuid == evidence.storage_uuid
                && peer.baseline_snapshot == evidence.baseline_snapshot
                && peer.mapping_revision == evidence.mapping_revision
                && active.contains(&marker)
                && let Some(value) = current.view.markers.get(peer_key)
            {
                expected.markers.insert(peer_key.clone(), value.clone());
            }
        }
    }
    current.view == expected
}
