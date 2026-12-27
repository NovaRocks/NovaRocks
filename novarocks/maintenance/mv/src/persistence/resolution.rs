// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Publication lookup across content-preserving snapshot replacements.

use super::documents::MvDocumentError;
use super::identity::{DocumentRevision, PublicationIdentity};
#[cfg(test)]
use super::keyed_documents::MV_DOCUMENT_OWNER;
#[cfg(test)]
use novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME;
use novarocks_connector_api::connector::{
    ConnectorMvRefreshState, ConnectorSnapshotOperation, ConnectorSnapshotRecord, DocumentIdentity,
    KeyedDocumentReadError, KeyedSnapshotObservation,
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplicablePublication {
    Bound(PublicationIdentity),
    NeverPublished(DocumentRevision),
    Unattributed,
}

pub(super) fn current_publication_records(
    snapshot: Option<i64>,
    snapshot_records: &[ConnectorSnapshotRecord],
    has_standard: bool,
) -> Result<novarocks_connector_api::connector::MvPublicationRecords<'_>, MvDocumentError> {
    novarocks_connector_api::connector::mv_publication_records(
        snapshot,
        snapshot_records,
        has_standard,
    )
    .map_err(|error| MvDocumentError::Contract(error.message().to_owned()))
}

#[cfg(test)]
mod tests;
