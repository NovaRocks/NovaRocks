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

use super::{
    envelope::{decode_marker, decode_slot, decode_version},
    keys::{DocumentKey, corrupt, is_legacy_key, parse_key, version_key},
    record::decode_record,
};
use crate::document_storage::refresh_state;
use crate::iceberg::spec::{Operation, TableMetadata};
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorDocumentVersion, ConnectorObservedSlot, ConnectorSlotName, ConnectorSnapshotOperation,
    ConnectorSnapshotRecord, DocumentIdentity, FullKeyedDocumentView, FullObservationToken,
    KeyedDocumentObservationRequest, KeyedDocumentReadError, KeyedDocumentRoot, KeyedDocumentView,
    KeyedSnapshotObservation, SnapshotFileTotals,
};
use novarocks_connector_types::ConnectorCommittedVersion;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(crate) use novarocks_connector_api::connector::MV_RESULT_DOCUMENT_OWNER as MV_DOCUMENT_OWNER;

/// Resolve semantic links without observing any historical snapshot. All IDs in
/// the returned set have an available version; missing links and cycles fail.
pub(crate) fn reference_closure(
    versions: &BTreeMap<DocumentIdentity, ConnectorDocumentVersion>,
    roots: impl IntoIterator<Item = DocumentIdentity>,
) -> Result<BTreeSet<DocumentIdentity>, ConnectorError> {
    let mut live = BTreeSet::new();
    let mut active = BTreeSet::new();
    let mut pending: Vec<_> = roots.into_iter().map(|id| (id, false)).collect();
    while let Some((id, exit)) = pending.pop() {
        if exit {
            active.remove(&id);
            live.insert(id);
            continue;
        }
        if live.contains(&id) {
            continue;
        }
        if !active.insert(id) {
            return Err(corrupt(&version_key(id), "cyclic document references"));
        }
        let version = versions
            .get(&id)
            .ok_or_else(|| corrupt(&version_key(id), "missing referenced document version"))?;
        pending.push((id, true));
        for target in version.references().values().rev() {
            pending.push((*target, false));
        }
    }
    Ok(live)
}

fn skip_mv_copy(operation: &Operation, owner: &str, name: &str) -> bool {
    *operation == Operation::Replace
        && owner == MV_DOCUMENT_OWNER
        && matches!(
            name,
            "publication" | novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME
        )
}

pub(crate) fn parse_snapshot_records(
    snapshot: &crate::iceberg::spec::Snapshot,
    detect_legacy: bool,
) -> Result<Vec<ConnectorSnapshotRecord>, KeyedDocumentReadError> {
    parse_summary_records(
        &snapshot.summary().additional_properties,
        &snapshot.summary().operation,
        detect_legacy,
    )
}

pub(crate) fn parse_summary_records(
    summary: &HashMap<String, String>,
    operation: &Operation,
    detect_legacy: bool,
) -> Result<Vec<ConnectorSnapshotRecord>, KeyedDocumentReadError> {
    let mut entries: Vec<_> = summary.iter().collect();
    entries.sort_by_key(|(key, _)| *key);
    let mut records = Vec::new();
    for (key, value) in entries {
        // Legacy detection is defined on table properties and the current
        // summary. Historical summaries never become a current interpretation.
        if !detect_legacy && is_legacy_key(key) {
            continue;
        }
        if let Some(DocumentKey::Record { owner, name }) = parse_key(key, true)?
            && !skip_mv_copy(operation, &owner, &name)
        {
            records.push(decode_record(key, value)?);
        }
    }
    Ok(records)
}

/// Pure table-property projection for commit preparation on its exact staged
/// baseline. It does not fabricate an observation request or load metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct KeyedProperties {
    pub slots: BTreeMap<ConnectorSlotName, ConnectorObservedSlot>,
    pub versions: BTreeMap<DocumentIdentity, ConnectorDocumentVersion>,
    pub roots: BTreeMap<String, KeyedDocumentRoot>,
}

pub(crate) fn parse_properties(
    properties: &HashMap<String, String>,
) -> Result<KeyedProperties, KeyedDocumentReadError> {
    parse_properties_scope(properties, false)
}

fn parse_properties_scope(
    properties: &HashMap<String, String>,
    defer_unreferenced_version_errors: bool,
) -> Result<KeyedProperties, KeyedDocumentReadError> {
    if let Some(key) = properties.keys().filter(|key| is_legacy_key(key)).min() {
        return Err(KeyedDocumentReadError::LegacyFormat { key: key.clone() });
    }
    let mut slots = BTreeMap::new();
    let mut versions = BTreeMap::new();
    let mut roots = BTreeMap::new();
    let mut entries: Vec<_> = properties.iter().collect();
    entries.sort_by_key(|(key, _)| *key);
    for (key, value) in entries {
        match parse_key(key, false)? {
            Some(DocumentKey::Version(id)) => match decode_version(key, value) {
                Ok(version) => {
                    versions.insert(id, version);
                }
                Err(_error) if defer_unreferenced_version_errors => {}
                Err(error) => return Err(error.into()),
            },
            Some(DocumentKey::Slot(_)) => {
                let (name, slot) = decode_slot(key, value)?;
                slots.insert(name, slot);
            }
            Some(DocumentKey::Marker(_)) => {
                // Check the shared envelope without interpreting its owner's payload.
                // Ordinary document writes leave this property untouched.
                decode_marker(key, value)?;
            }
            Some(DocumentKey::Root(owner)) => {
                let identity = DocumentIdentity::parse_hex(value).map_err(|e| corrupt(key, e))?;
                roots.insert(
                    owner,
                    KeyedDocumentRoot {
                        identity,
                        dangling: false,
                    },
                );
            }
            Some(DocumentKey::Record { .. }) => unreachable!("parse_key validates location"),
            None => {}
        }
    }
    for root in roots.values_mut() {
        root.dangling = reference_closure(&versions, Some(root.identity)).is_err();
    }
    Ok(KeyedProperties {
        slots,
        versions,
        roots,
    })
}

/// Recognize a managed MV from the reserved binding root and its exact
/// document graph. A root for another application does not identify an MV.
pub(crate) fn mv_binding_root(
    metadata: &TableMetadata,
) -> Result<Option<DocumentIdentity>, KeyedDocumentReadError> {
    let properties = parse_properties_scope(metadata.properties(), true)?;
    let Some(root) = properties.roots.get(MV_DOCUMENT_OWNER) else {
        return Ok(None);
    };
    let key = super::keys::root_key(MV_DOCUMENT_OWNER);
    let document = |identity, name| {
        properties
            .versions
            .get(&identity)
            .filter(|version| {
                version.owner() == MV_DOCUMENT_OWNER
                    && version.name() == name
                    && version.format().owner() == MV_DOCUMENT_OWNER
                    && version.format().name() == name
            })
            .ok_or_else(|| corrupt(&key, format!("invalid MV {name} document envelope")))
    };
    // A rollback can leave the table property pointing at an expired binding.
    // Only the current snapshot's own complete publication can identify it.
    let binding_identity = if root.dangling {
        crate::commit::slot_change::result_publication_carrier(metadata, || Ok(()))
            .map_err(|error| crate::catalog::error::map_read_error(&error))?
            .and_then(|carrier| carrier.publication.binding)
            .ok_or_else(|| corrupt(&key, "MV binding root is dangling"))?
    } else {
        root.identity
    };
    let binding = document(binding_identity, "binding")?;
    let reference = |name| {
        binding
            .references()
            .get(name)
            .copied()
            .ok_or_else(|| corrupt(&key, format!("missing MV {name} reference")))
    };
    if binding.format().version() != 7 {
        return Err(corrupt(&key, "unsupported MV binding version").into());
    }
    let interpretation = document(reference("interpretation")?, "interpretation")?;
    let mapping = document(reference("mapping")?, "mapping")?;
    let has_aggregate_layout = binding.references().contains_key("aggregate-layout");
    if !interpretation.references().is_empty()
        || !mapping.references().is_empty()
        || binding.references().len() != 2 + usize::from(has_aggregate_layout)
    {
        return Err(corrupt(&key, "invalid view-based MV binding references").into());
    }
    reference_closure(&properties.versions, [binding_identity])?;
    Ok(Some(binding_identity))
}

pub(crate) fn project_view(
    metadata: &TableMetadata,
    request: &KeyedDocumentObservationRequest,
    metadata_version: ConnectorCommittedVersion,
) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
    let (view, damage) = project_observed_view(metadata, request, metadata_version)?;
    if let Some(error) = damage {
        return Err(error.into());
    }
    Ok(view)
}

/// Keep the independently verified root available to ownership and historical
/// reads. A damaged current publication remains an error on the head itself.
pub(crate) fn project_observed_view(
    metadata: &TableMetadata,
    request: &KeyedDocumentObservationRequest,
    metadata_version: ConnectorCommittedVersion,
) -> Result<(KeyedDocumentView, Option<ConnectorError>), KeyedDocumentReadError> {
    request.validate()?;
    metadata_version.validate()?;
    let current_properties = metadata
        .current_snapshot()
        .map(|s| &s.summary().additional_properties);
    if let Some(key) = metadata
        .properties()
        .keys()
        .chain(current_properties.into_iter().flat_map(|p| p.keys()))
        .filter(|key| is_legacy_key(key))
        .min()
    {
        return Err(KeyedDocumentReadError::LegacyFormat { key: key.clone() });
    }
    if metadata_version.snapshot_id() != metadata.current_snapshot_id() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "keyed observation metadata version has a different current snapshot",
        )
        .into());
    }
    if request.object_id.as_bytes().as_ref() != metadata.uuid().to_string().as_bytes() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "keyed document observation belongs to a different physical table",
        )
        .into());
    }
    let KeyedProperties {
        slots,
        versions,
        roots,
    } = parse_properties_scope(metadata.properties(), true)?;
    let mut damage = None;
    let mut current_records = Vec::new();
    if let Some(head) = metadata.current_snapshot() {
        let summary = &head.summary().additional_properties;
        let mut entries: Vec<_> = summary.iter().collect();
        entries.sort_by_key(|(key, _)| *key);
        for (key, value) in entries {
            let Some(DocumentKey::Record { owner, name }) = parse_key(key, true)? else {
                continue;
            };
            if skip_mv_copy(&head.summary().operation, &owner, &name) {
                continue;
            }
            let decoded = decode_record(key, value).and_then(|record| {
                if reference_closure(&versions, record.binding).is_err() {
                    validate_record_binding(metadata, &record)?;
                }
                Ok(record)
            });
            match decoded {
                Ok(record) => current_records.push(record),
                Err(error)
                    if error.kind() == ConnectorErrorKind::CorruptData
                        && owner == MV_DOCUMENT_OWNER
                        && name == "publication"
                        && roots.contains_key(MV_DOCUMENT_OWNER) =>
                {
                    damage = Some(error)
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
    let totals = metadata
        .current_snapshot()
        .map(|snapshot| {
            let values = &snapshot.summary().additional_properties;
            let total = |name: &str| {
                values
                    .get(name)
                    .map(|value| value.parse::<u64>().map_err(|error| corrupt(name, error)))
                    .transpose()
            };
            Ok::<_, ConnectorError>(SnapshotFileTotals {
                data_files: total("total-data-files")?,
                delete_files: total("total-delete-files")?,
            })
        })
        .transpose()?
        .unwrap_or_default();
    Ok((
        KeyedDocumentView {
            owner: request.owner.clone(),
            table: request.target.clone(),
            object_id: request.object_id.clone(),
            metadata_version,
            current_snapshot: metadata.current_snapshot_id(),
            current_snapshot_file_totals: totals,
            before_first_data_publication: proves_initial_slot_history(metadata),
            slots,
            versions,
            roots,
            current_records,
            current_refresh_state: match &damage {
                Some(error) => Err(error.clone()),
                None => metadata
                    .current_snapshot()
                    .filter(|head| head.summary().operation != Operation::Replace)
                    .and_then(|head| {
                        head.summary()
                            .additional_properties
                            .get(refresh_state::SUMMARY_KEY)
                    })
                    .map(|raw| refresh_state::decode(raw))
                    .transpose(),
            },
        },
        damage,
    ))
}

fn proves_initial_slot_history(metadata: &TableMetadata) -> bool {
    use crate::commit::slot_change::SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY;
    let mut sequence = metadata.last_sequence_number();
    let mut next = metadata.current_snapshot_id();
    while let Some(id) = next {
        let Some(snapshot) = metadata.snapshot_by_id(id) else {
            return false;
        };
        if sequence <= 0
            || snapshot.sequence_number() != sequence
            || snapshot
                .summary()
                .additional_properties
                .get(SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY)
                .map(String::as_str)
                != Some("true")
        {
            return false;
        }
        sequence -= 1;
        next = snapshot.parent_snapshot_id();
    }
    sequence == 0
}

pub(crate) fn project_snapshot(
    snapshot: &crate::iceberg::spec::Snapshot,
    current: bool,
) -> Result<KeyedSnapshotObservation, KeyedDocumentReadError> {
    project_snapshot_scope(snapshot, current, true)
}

/// Check a visited publication against exactly the envelopes its frame references.
pub(crate) fn validate_record_binding(
    metadata: &TableMetadata,
    record: &ConnectorSnapshotRecord,
) -> Result<(), ConnectorError> {
    let mut decoded = BTreeMap::new();
    let mut pending = record.binding.into_iter().collect::<Vec<_>>();
    while let Some(id) = pending.pop() {
        if decoded.contains_key(&id) {
            continue;
        }
        let key = version_key(id);
        let raw = metadata
            .properties()
            .get(&key)
            .ok_or_else(|| corrupt(&key, "missing referenced document version"))?;
        let version = decode_version(&key, raw)?;
        pending.extend(version.references().values().copied());
        decoded.insert(id, version);
    }
    reference_closure(&decoded, record.binding)?;
    Ok(())
}

pub(crate) fn snapshot_operation(operation: &Operation) -> ConnectorSnapshotOperation {
    match operation {
        Operation::Append => ConnectorSnapshotOperation::Append,
        Operation::Delete => ConnectorSnapshotOperation::Delete,
        Operation::Overwrite => ConnectorSnapshotOperation::Overwrite,
        Operation::Replace => ConnectorSnapshotOperation::Replace,
    }
}

pub(crate) fn project_snapshot_scope(
    snapshot: &crate::iceberg::spec::Snapshot,
    current: bool,
    include_private_records: bool,
) -> Result<KeyedSnapshotObservation, KeyedDocumentReadError> {
    let summary = &snapshot.summary().additional_properties;
    let standard = if snapshot.summary().operation == Operation::Replace {
        None
    } else {
        summary.get(refresh_state::SUMMARY_KEY)
    };
    let operation = snapshot_operation(&snapshot.summary().operation);
    let records = if include_private_records {
        parse_snapshot_records(snapshot, current)?
    } else {
        Vec::new()
    };
    Ok(KeyedSnapshotObservation {
        snapshot_id: snapshot.snapshot_id(),
        parent: snapshot.parent_snapshot_id(),
        operation,
        refresh_state: standard
            .map(|value| refresh_state::decode(value))
            .transpose(),
        refresh_state_digest: standard.map(|value| Sha256::digest(value).into()),
        records,
        slot_storage_effect_digest: summary
            .get(crate::commit::slot_change::SLOT_STORAGE_EFFECT_SUMMARY_KEY)
            .and_then(|value| DocumentIdentity::parse_hex(value).ok())
            .map(DocumentIdentity::to_bytes),
        managed_repartition_effect: summary
            .get(crate::commit::write_stack::control::MANAGED_REPARTITION_EFFECT_SUMMARY_KEY)
            .cloned(),
    })
}

pub(crate) fn project_full_view(
    metadata: &TableMetadata,
    request: &KeyedDocumentObservationRequest,
    metadata_version: ConnectorCommittedVersion,
) -> Result<FullKeyedDocumentView, KeyedDocumentReadError> {
    let current = project_view(metadata, request, metadata_version.clone())?;
    let mut snapshots = Vec::new();
    let mut diagnostics = Vec::new();
    for snapshot in metadata.snapshots() {
        let observed = project_snapshot(
            snapshot,
            Some(snapshot.snapshot_id()) == metadata.current_snapshot_id(),
        )?;
        if Some(snapshot.snapshot_id()) != metadata.current_snapshot_id() {
            for record in &observed.records {
                if let Err(error) = reference_closure(&current.versions, record.binding) {
                    diagnostics.push(format!(
                        "history cannot be interpreted: snapshot {} record {}: {error}",
                        snapshot.snapshot_id(),
                        super::keys::record_key(&record.owner, &record.name)
                    ));
                }
            }
        }
        snapshots.push(observed);
    }
    snapshots.sort_by_key(|s| s.snapshot_id);
    diagnostics.sort();
    let payload = serde_json::to_vec(metadata).map(Bytes::from).map_err(|e| {
        ConnectorError::new(
            ConnectorErrorKind::Internal,
            format!("serialize full document observation: {e}"),
        )
    })?;
    let token = FullObservationToken::try_new(
        request.owner.clone(),
        request.target.clone(),
        request.object_id.clone(),
        metadata_version,
        payload,
    )?;
    let refs = metadata
        .refs()
        .iter()
        .map(|(name, reference)| (name.clone(), reference.snapshot_id))
        .collect();
    Ok(FullKeyedDocumentView {
        current,
        snapshots,
        refs,
        diagnostics,
        token,
    })
}

/// Exact same-load metadata retained by a full token. Admission validates its
/// connector/table scope before use; this function never fetches a newer base.
pub(crate) fn metadata_from_token(
    token: &FullObservationToken,
) -> Result<TableMetadata, ConnectorError> {
    let metadata: TableMetadata =
        serde_json::from_slice(token.payload()).map_err(|e| corrupt("full observation", e))?;
    if token.object_id().as_bytes().as_ref() != metadata.uuid().to_string().as_bytes()
        || token.metadata_version().snapshot_id() != metadata.current_snapshot_id()
    {
        return Err(corrupt(
            "full observation",
            "physical object scope mismatch",
        ));
    }
    Ok(metadata)
}
