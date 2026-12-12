// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Applicable publication from the exact current carrier and table markers.

use super::codec::keyed::KeyedPublicationDocument;
use super::codec::{
    Marker, PublicationEvidence, RECOVERY_RECORD_NAME, RETIREMENT_RECORD_NAME, RetirementRecord,
};
use super::documents::MvDocumentError;
use super::identity::{DocumentRevision, PublicationIdentity};
use super::keyed_documents::{MV_DOCUMENT_OWNER, never_published};
use novarocks_connector_api::connector::{
    ConnectorMarkerKey, ConnectorMvRefreshState, ConnectorSnapshotOperation,
    ConnectorSnapshotRecord, KeyedDocumentReadError, KeyedDocumentView, KeyedFullRefreshMarkers,
    KeyedSnapshotObservation,
};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvPublicationUnavailable {
    NoSnapshot,
    MissingSnapshot(i64),
    NoParent,
    ContentChange,
    Retired,
    Reset,
}

#[derive(Debug)]
pub struct MvPublicationSearch<T> {
    pub scan_snapshot: Option<i64>,
    pub visited: Vec<i64>,
    pub resolution: Result<T, MvPublicationUnavailable>,
}

#[derive(Debug)]
pub struct MvStandardPublication {
    pub carrier_snapshot: i64,
    pub refresh_state: ConnectorMvRefreshState,
}

pub(super) struct MvNativeCarrier {
    pub(super) observation: KeyedSnapshotObservation,
    pub(super) refresh_state: ConnectorMvRefreshState,
}

/// Resolve a standard-only reader using one retained table observation. The
/// caller projects snapshots with private record projection disabled.
pub fn resolve_standard_publication(
    start: Option<i64>,
    observe: impl FnMut(i64) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError>,
) -> Result<MvPublicationSearch<MvStandardPublication>, MvDocumentError> {
    let found = resolve_refresh_state(start, observe, false)?;
    Ok(MvPublicationSearch {
        scan_snapshot: found.scan_snapshot,
        visited: found.visited,
        resolution: found.resolution.map(|carrier| MvStandardPublication {
            carrier_snapshot: carrier.observation.snapshot_id,
            refresh_state: carrier.refresh_state,
        }),
    })
}

pub(super) fn resolve_refresh_state(
    start: Option<i64>,
    mut observe: impl FnMut(i64) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError>,
    native: bool,
) -> Result<MvPublicationSearch<MvNativeCarrier>, MvDocumentError> {
    let mut visited = Vec::new();
    let mut seen = BTreeSet::new();
    let resolution = match start {
        None => Err(MvPublicationUnavailable::NoSnapshot),
        Some(mut requested) => loop {
            if !seen.insert(requested) {
                return Err(MvDocumentError::Contract(
                    "cyclic MV snapshot history".into(),
                ));
            }
            let Some(observation) = observe(requested)? else {
                break Err(MvPublicationUnavailable::MissingSnapshot(requested));
            };
            if observation.snapshot_id != requested {
                return Err(MvDocumentError::Contract(
                    "MV snapshot projection returned a different identity".into(),
                ));
            }
            visited.push(requested);
            let refresh_state = observation.refresh_state.as_ref().map_err(Clone::clone)?;
            if native {
                let records = current_publication_records(Some(requested), &observation.records)?;
                check_publication_pair(refresh_state.is_some(), records.publication.is_some())?;
                if records.retirement.is_some() {
                    break Err(MvPublicationUnavailable::Retired);
                }
                if observation.records.iter().any(|record| {
                    record.owner == MV_DOCUMENT_OWNER
                        && record.name
                            == novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME
                }) {
                    if refresh_state.is_some() {
                        return Err(MvDocumentError::Contract(
                            "MV reset snapshot carries an active publication".into(),
                        ));
                    }
                    break Err(MvPublicationUnavailable::Reset);
                }
            }
            if let Some(refresh_state) = refresh_state.clone() {
                break Ok(MvNativeCarrier {
                    observation,
                    refresh_state,
                });
            }
            if observation.operation != ConnectorSnapshotOperation::Replace {
                break Err(MvPublicationUnavailable::ContentChange);
            }
            let Some(parent) = observation.parent else {
                break Err(MvPublicationUnavailable::NoParent);
            };
            requested = parent;
        },
    };
    Ok(MvPublicationSearch {
        scan_snapshot: start,
        visited,
        resolution,
    })
}

pub(super) fn check_publication_pair(standard: bool, private: bool) -> Result<(), MvDocumentError> {
    if standard == private {
        return Ok(());
    }
    Err(MvDocumentError::Contract(if standard {
        "MV refresh-state has no matching private publication record".into()
    } else {
        "MV private publication record has no matching refresh-state".into()
    }))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplicablePublication {
    Bound(PublicationIdentity),
    RetiredPublication(RetirementRecord),
    NeverPublished(DocumentRevision),
    Unattributed,
}

impl ApplicablePublication {
    pub fn evidence(&self) -> PublicationEvidence<'_> {
        match self {
            Self::Bound(publication) => PublicationEvidence::Current(publication),
            Self::RetiredPublication(retirement) => {
                PublicationEvidence::Retired(&retirement.retired_publication)
            }
            Self::NeverPublished(binding) => PublicationEvidence::Unpublished(binding),
            Self::Unattributed => PublicationEvidence::Unattributed,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenMvMarkerKeys(BTreeSet<ConnectorMarkerKey>);

impl FrozenMvMarkerKeys {
    pub fn capture(view: &KeyedDocumentView) -> Self {
        Self(current_mv_marker_keys(view).cloned().collect())
    }

    pub fn matches(&self, view: &KeyedDocumentView) -> bool {
        self.0.iter().eq(current_mv_marker_keys(view))
    }

    pub fn keys(&self) -> &BTreeSet<ConnectorMarkerKey> {
        &self.0
    }

    pub fn into_keys(self) -> BTreeSet<ConnectorMarkerKey> {
        self.0
    }

    pub fn into_full_refresh_policy(self) -> KeyedFullRefreshMarkers {
        KeyedFullRefreshMarkers::Fenced {
            owner: MV_DOCUMENT_OWNER.into(),
            keys: self.0,
        }
    }
}

pub fn rebuild_mv_marker_policy() -> KeyedFullRefreshMarkers {
    KeyedFullRefreshMarkers::ClearObserved {
        owner: MV_DOCUMENT_OWNER.into(),
        names: ["invalid", "pending", "pending-released"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
    }
}

fn current_mv_marker_keys(view: &KeyedDocumentView) -> impl Iterator<Item = &ConnectorMarkerKey> {
    view.markers
        .keys()
        .filter(|key| key.owner == MV_DOCUMENT_OWNER)
}

pub(super) struct CurrentPublicationRecords<'a> {
    pub(super) publication: Option<&'a ConnectorSnapshotRecord>,
    pub(super) retirement: Option<&'a ConnectorSnapshotRecord>,
    pub(super) recovery: Option<&'a ConnectorSnapshotRecord>,
}

pub(super) fn current_publication_records(
    snapshot: Option<i64>,
    snapshot_records: &[ConnectorSnapshotRecord],
) -> Result<CurrentPublicationRecords<'_>, MvDocumentError> {
    let mut records = CurrentPublicationRecords {
        publication: None,
        retirement: None,
        recovery: None,
    };
    for record in snapshot_records {
        if record.owner != MV_DOCUMENT_OWNER {
            continue;
        }
        let slot = match record.name.as_str() {
            "publication" => &mut records.publication,
            RETIREMENT_RECORD_NAME => &mut records.retirement,
            RECOVERY_RECORD_NAME => &mut records.recovery,
            _ => continue,
        };
        if slot.replace(record).is_some() {
            return Err(MvDocumentError::Contract(
                "duplicate MV record on one snapshot".into(),
            ));
        }
    }
    if records.publication.is_some() && records.retirement.is_some() {
        return Err(MvDocumentError::Contract(
            "MV current snapshot carries both publication and retirement records".into(),
        ));
    }
    if records.recovery.is_some() && records.publication.is_none() {
        return Err(MvDocumentError::Contract(
            "MV recovery record must accompany its publication".into(),
        ));
    }
    if (records.publication.is_some() || records.retirement.is_some()) && snapshot.is_none() {
        return Err(MvDocumentError::Contract(
            "MV publication or retirement record has no carrier snapshot".into(),
        ));
    }
    Ok(records)
}

pub(super) fn resolve_applicable_publication(
    view: &KeyedDocumentView,
    publication: Option<&KeyedPublicationDocument>,
    retirement: Option<&ConnectorSnapshotRecord>,
    root_binding: DocumentRevision,
    markers: &[(ConnectorMarkerKey, Marker)],
) -> Result<ApplicablePublication, MvDocumentError> {
    if let Some(publication) = publication {
        return Ok(ApplicablePublication::Bound(
            publication.publication_id.clone(),
        ));
    }
    if let Some(record) = retirement {
        let retirement = RetirementRecord::decode(record)?;
        let revision = retirement.revision()?;
        if !markers.iter().any(|(_, marker)| matches!(marker,
            Marker::Invalid { publication, retirement_record_revision }
                if publication == &retirement.retired_publication && *retirement_record_revision == revision
        )) {
            return Err(MvDocumentError::Contract(
                "MV retirement lacks its exact Invalid marker".into(),
            ));
        }
        return Ok(ApplicablePublication::RetiredPublication(retirement));
    }
    if never_published(view) {
        Ok(ApplicablePublication::NeverPublished(root_binding))
    } else {
        Ok(ApplicablePublication::Unattributed)
    }
}

#[cfg(test)]
mod tests;
