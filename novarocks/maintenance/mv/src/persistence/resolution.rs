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
use novarocks_connector_api::connector::ConnectorSnapshotOperation;
#[cfg(test)]
use novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME;
use novarocks_connector_api::connector::{
    ConnectorMvRefreshState, ConnectorSnapshotRecord, DocumentIdentity, KeyedDocumentReadError,
    KeyedMvPublicationPath, KeyedSnapshotObservation, MvHistoryEnd,
};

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
    let path = KeyedMvPublicationPath::observe(
        start,
        |id| observe(id).map_err(MvDocumentError::from),
        |message| MvDocumentError::Contract(message.into()),
    )?;
    resolve_path(path, native)
}

pub(super) fn resolve_path(
    path: KeyedMvPublicationPath,
    native: bool,
) -> Result<MvPublicationSearch<MvNativeCarrier>, MvDocumentError> {
    let resolution = match path.boundary {
        Err(MvHistoryEnd::NoSnapshot) => Err(MvPublicationUnavailable::NoSnapshot),
        Err(MvHistoryEnd::NoParent) => Err(MvPublicationUnavailable::NoParent),
        Err(MvHistoryEnd::MissingSnapshot(id)) => {
            Err(MvPublicationUnavailable::MissingSnapshot(id))
        }
        Ok(observation) => {
            let carrier_snapshot = observation.snapshot_id;
            let refresh_state = observation.refresh_state?;
            let records = native
                .then(|| {
                    current_publication_records(
                        Some(carrier_snapshot),
                        &observation.records,
                        refresh_state.is_some(),
                    )
                })
                .transpose()?;
            if let Some(binding) = records.as_ref().and_then(|records| records.reset) {
                Err(MvPublicationUnavailable::Reset { binding })
            } else if let Some(refresh_state) = refresh_state {
                Ok(MvNativeCarrier {
                    carrier_snapshot,
                    publication: records.and_then(|r| r.publication.cloned()),
                    refresh_state,
                })
            } else {
                Err(MvPublicationUnavailable::ContentChange)
            }
        }
    };
    Ok(MvPublicationSearch {
        scan_snapshot: path.scan_snapshot,
        visited: path.visited,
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
