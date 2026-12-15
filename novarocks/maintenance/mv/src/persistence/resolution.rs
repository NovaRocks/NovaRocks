// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Publication lookup across content-preserving snapshot replacements.

use super::codec::{PublicationEvidence, RetirementRecord};
use super::documents::MvDocumentError;
use super::identity::{DocumentRevision, PublicationIdentity};
use super::keyed_documents::MV_DOCUMENT_OWNER;
use novarocks_connector_api::connector::{
    ConnectorMarkerKey, ConnectorMvRefreshState, ConnectorSnapshotOperation,
    ConnectorSnapshotRecord, DocumentIdentity, KeyedDocumentReadError, KeyedDocumentView,
    KeyedFullRefreshMarkers, KeyedSnapshotObservation, MV_STORAGE_RESET_RECORD_NAME,
};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvPublicationUnavailable {
    NoSnapshot,
    MissingSnapshot(i64),
    NoParent,
    ContentChange,
    Reset { binding: DocumentIdentity },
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
    pub(super) carrier_snapshot: i64,
    pub(super) publication: Option<ConnectorSnapshotRecord>,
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
            carrier_snapshot: carrier.carrier_snapshot,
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
            let refresh_state = observation.refresh_state?;
            let publication = if native {
                let records = current_publication_records(
                    Some(requested),
                    &observation.records,
                    refresh_state.is_some(),
                )?;
                if let Some(binding) = records.reset {
                    break Err(MvPublicationUnavailable::Reset { binding });
                }
                records.publication.cloned()
            } else {
                None
            };
            if let Some(refresh_state) = refresh_state {
                break Ok(MvNativeCarrier {
                    carrier_snapshot: requested,
                    publication,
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

fn check_publication_pair(standard: bool, private: bool) -> Result<(), MvDocumentError> {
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
    pub(super) reset: Option<DocumentIdentity>,
}

/// Only the native publication pair and the empty reset boundary participate
/// in this lookup. Other records retain their own owners and semantics.
pub(super) fn current_publication_records(
    snapshot: Option<i64>,
    snapshot_records: &[ConnectorSnapshotRecord],
    has_standard: bool,
) -> Result<CurrentPublicationRecords<'_>, MvDocumentError> {
    let mut publication = None;
    let mut reset = None;
    for record in snapshot_records {
        if record.owner != MV_DOCUMENT_OWNER {
            continue;
        }
        let slot = match record.name.as_str() {
            "publication" => &mut publication,
            MV_STORAGE_RESET_RECORD_NAME => &mut reset,
            _ => continue,
        };
        if slot.replace(record).is_some() {
            return Err(MvDocumentError::Contract(
                "duplicate MV record on one snapshot".into(),
            ));
        }
    }
    check_publication_pair(has_standard, publication.is_some())?;
    if (publication.is_some() || reset.is_some()) && snapshot.is_none() {
        return Err(MvDocumentError::Contract(
            "MV publication or reset has no carrier snapshot".into(),
        ));
    }
    let reset = if let Some(record) = reset {
        if publication.is_some() {
            return Err(MvDocumentError::Contract(
                "MV reset snapshot carries an active publication".into(),
            ));
        }
        if !record.payload.is_empty() || record.binding.is_none() {
            return Err(MvDocumentError::Contract(
                "MV storage reset requires a binding and an empty payload".into(),
            ));
        }
        record.binding
    } else {
        None
    };
    Ok(CurrentPublicationRecords { publication, reset })
}

#[cfg(test)]
mod tests;
