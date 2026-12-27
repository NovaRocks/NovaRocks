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

use bytes::{BufMut, BytesMut};
use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_LATEST_SLOT, AGGREGATE_STATE_LAYOUT_NAME,
    AGGREGATE_STATE_OWNER_SLOT, AGGREGATE_STATE_RECORD_NAME, ConnectorAggregateStateHead,
    ConnectorAggregateStateHistory, ConnectorAggregateStateObservation,
    ConnectorAggregateStateSnapshot, ConnectorObservedSlot, ConnectorOperationControl,
    ConnectorSlotName, ConnectorSlotValue, ConnectorSnapshotRecord, DocumentIdentity,
    KeyedDocumentReadError, KeyedDocumentView, aggregate_state_storage_owner,
};
use novarocks_connector_types::ConnectorDocumentFormat;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorTableObjectBindingFailure, ConnectorTableObjectId,
};
use std::collections::BTreeMap;

use crate::iceberg::spec::{FormatVersion, Operation, Snapshot, TableMetadata};

#[cfg(test)]
mod tests;

const BINDING_BYTES: usize = 32;

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

fn latest_name() -> Result<ConnectorSlotName, ConnectorError> {
    ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_LATEST_SLOT)
}

fn latest_format() -> Result<ConnectorDocumentFormat, ConnectorError> {
    ConnectorDocumentFormat::try_new(
        AGGREGATE_STATE_DOCUMENT_OWNER,
        AGGREGATE_STATE_LATEST_SLOT,
        1,
    )
}

pub(crate) fn validate_owner(
    metadata: &TableMetadata,
    slots: &BTreeMap<ConnectorSlotName, ConnectorObservedSlot>,
    storage: &ConnectorTableObjectId,
) -> Result<(), ConnectorError> {
    if metadata.format_version() != FormatVersion::V3
        || aggregate_state_storage_owner(slots)?.as_ref() != Some(storage)
    {
        return Err(ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Replaced,
            "Iceberg aggregate state table does not belong to the expected materialized view",
        ));
    }
    Ok(())
}

/// Derive the private read projection from the actual managed owner slot.
/// A similarly named relation without this connector-authored fact stays SQL.
pub(crate) fn read_storage_owner(
    metadata: &TableMetadata,
) -> Result<Option<uuid::Uuid>, ConnectorError> {
    let name =
        ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)?;
    let key = super::keys::slot_key(&name);
    let Some(value) = metadata.properties().get(&key) else {
        return Ok(None);
    };
    let slot = super::envelope::decode_slot(&key, value)?;
    let object = aggregate_state_storage_owner(&BTreeMap::from([slot]))?
        .ok_or_else(|| corrupt("Iceberg private read lost its original state ownership slot"))?;
    let owner = std::str::from_utf8(object.as_bytes())
        .map_err(|_| corrupt("Iceberg private read has a malformed storage owner"))?;
    let owner = parse_read_storage_owner(owner)?;
    if metadata.format_version() != FormatVersion::V3 || owner == metadata.uuid() {
        return Err(corrupt("Iceberg private read has invalid state ownership"));
    }
    Ok(Some(owner))
}

/// The same canonical Iceberg table UUID representation used by object IDs.
pub(crate) fn parse_read_storage_owner(value: &str) -> Result<uuid::Uuid, ConnectorError> {
    let uuid = uuid::Uuid::parse_str(value)
        .map_err(|_| corrupt("Iceberg private read has a malformed storage owner UUID"))?;
    if uuid.hyphenated().to_string() != value {
        return Err(corrupt("Iceberg private read owner UUID is not canonical"));
    }
    Ok(uuid)
}

/// The snapshot record has the same payload and layout identity as the latest
/// slot. The connector owns the slot's writer ID and never derives it from bytes
/// supplied by the application.
pub(super) fn latest_property(
    record: &ConnectorSnapshotRecord,
    snapshot_id: i64,
) -> Result<(String, String), ConnectorError> {
    let name = latest_name()?;
    let binding = record
        .binding
        .ok_or_else(|| corrupt("Iceberg aggregate state record has no layout reference"))?;
    let mut content = BytesMut::with_capacity(BINDING_BYTES + record.payload.len());
    content.put_slice(&binding.to_bytes());
    content.put_slice(&record.payload);
    let value = ConnectorSlotValue {
        format: latest_format()?,
        content: content.freeze(),
    };
    Ok((
        super::keys::slot_key(&name),
        super::envelope::encode_slot(&name, &value, Some(snapshot_id))?,
    ))
}

fn latest_snapshot(
    slots: &BTreeMap<ConnectorSlotName, ConnectorObservedSlot>,
) -> Result<Option<ConnectorAggregateStateSnapshot>, ConnectorError> {
    let Some(latest) = slots.get(&latest_name()?) else {
        return Ok(None);
    };
    if latest.value.format != latest_format()? {
        return Err(corrupt(
            "Iceberg aggregate state latest slot has an unknown format",
        ));
    }
    let snapshot_id = latest
        .writer
        .filter(|id| *id > 0)
        .ok_or_else(|| corrupt("Iceberg aggregate state latest slot has no writer snapshot"))?;
    let mut content = latest.value.content.clone();
    if content.len() <= BINDING_BYTES {
        return Err(corrupt(
            "Iceberg aggregate state latest slot has a truncated payload",
        ));
    }
    let binding = content.split_to(BINDING_BYTES);
    Ok(Some(ConnectorAggregateStateSnapshot {
        snapshot_id,
        record: ConnectorSnapshotRecord {
            owner: AGGREGATE_STATE_DOCUMENT_OWNER.to_owned(),
            name: AGGREGATE_STATE_RECORD_NAME.to_owned(),
            binding: Some(DocumentIdentity::from_bytes(
                binding.as_ref().try_into().expect("exact binding width"),
            )),
            payload: content,
        },
    }))
}

pub(crate) fn latest_layout_binding(
    slots: &BTreeMap<ConnectorSlotName, ConnectorObservedSlot>,
) -> Result<Option<DocumentIdentity>, ConnectorError> {
    Ok(latest_snapshot(slots)?.and_then(|latest| latest.record.binding))
}

pub(crate) fn observe(
    metadata: &TableMetadata,
    current: KeyedDocumentView,
    storage: &ConnectorTableObjectId,
    published: Option<i64>,
    control: &dyn ConnectorOperationControl,
) -> Result<ConnectorAggregateStateObservation, KeyedDocumentReadError> {
    control.check_active()?;
    validate_owner(metadata, &current.slots, storage)?;
    let mut latest = latest_snapshot(&current.slots)?;
    if let Some(recent) = &latest {
        let binding = recent.record.binding;
        let root = current.roots.get(AGGREGATE_STATE_DOCUMENT_OWNER);
        if let Some(root) = root
            && Some(root.identity) != binding
        {
            return Err(
                corrupt("Iceberg aggregate state latest slot and layout root disagree").into(),
            );
        }
        if let Some(snapshot) = metadata.snapshot_by_id(recent.snapshot_id)
            && state_record(snapshot)?.as_ref() != Some(recent)
        {
            return Err(corrupt(
                "Iceberg aggregate state latest slot and writer snapshot disagree",
            )
            .into());
        }
        // The matching slot alone cannot prove the layout is readable.
        if let Some(root) = root.filter(|root| !root.dangling) {
            let version = current.versions.get(&root.identity).ok_or_else(|| {
                corrupt("Iceberg aggregate state layout root has no exact document version")
            })?;
            if version.owner() != AGGREGATE_STATE_DOCUMENT_OWNER
                || version.name() != AGGREGATE_STATE_LAYOUT_NAME
            {
                return Err(corrupt(
                    "Iceberg aggregate state layout has an incompatible owner or name",
                )
                .into());
            }
        } else {
            latest = None;
        }
    }
    let head = observe_head(metadata, &current, latest, control)?;
    let history = observe_history(metadata, published, control)?;
    Ok(ConnectorAggregateStateObservation {
        current,
        head,
        history,
    })
}

fn observe_head(
    metadata: &TableMetadata,
    current: &KeyedDocumentView,
    latest: Option<ConnectorAggregateStateSnapshot>,
    control: &dyn ConnectorOperationControl,
) -> Result<ConnectorAggregateStateHead, KeyedDocumentReadError> {
    let Some(mut next) = current.current_snapshot else {
        return Ok(
            if current.before_first_data_publication && latest.is_none() {
                ConnectorAggregateStateHead::Empty
            } else {
                ConnectorAggregateStateHead::Unproven
            },
        );
    };
    while let Some(snapshot) = metadata.snapshot_by_id(next) {
        control.check_active()?;
        let record = state_record(snapshot)?;
        if let Some(latest) = &latest
            && latest.snapshot_id == next
        {
            return Ok(ConnectorAggregateStateHead::Proven(latest.clone()));
        }
        if record.is_some() {
            break;
        }
        let Some(parent) = checked_parent(metadata, snapshot)? else {
            break;
        };
        if let Some(latest) = &latest
            && latest.snapshot_id == parent
        {
            // The replace snapshot itself proves this edge even if the
            // original state snapshot is no longer retained.
            return Ok(ConnectorAggregateStateHead::Proven(latest.clone()));
        }
        next = parent;
    }
    Ok(ConnectorAggregateStateHead::Unproven)
}

fn observe_history(
    metadata: &TableMetadata,
    published: Option<i64>,
    control: &dyn ConnectorOperationControl,
) -> Result<ConnectorAggregateStateHistory, KeyedDocumentReadError> {
    let Some(published) = published else {
        return Ok(ConnectorAggregateStateHistory::NoPublication);
    };
    let mut records = Vec::new();
    let mut next = metadata.current_snapshot_id();
    while let Some(id) = next {
        control.check_active()?;
        if id == published {
            if records.is_empty() {
                return Ok(ConnectorAggregateStateHistory::Unchanged);
            }
            // A Replace edge can prove no state change without reopening the
            // base, but recovering a nonempty change window needs that base.
            if metadata.snapshot_by_id(published).is_none() {
                break;
            }
            records.reverse();
            return Ok(ConnectorAggregateStateHistory::Changes(records));
        }
        let Some(snapshot) = metadata.snapshot_by_id(id) else {
            break;
        };
        records.extend(state_record(snapshot)?);
        next = checked_parent(metadata, snapshot)?;
    }
    Ok(ConnectorAggregateStateHistory::Incomplete)
}

fn checked_parent(
    metadata: &TableMetadata,
    snapshot: &Snapshot,
) -> Result<Option<i64>, ConnectorError> {
    let parent = snapshot.parent_snapshot_id();
    if let Some(previous) = parent.and_then(|id| metadata.snapshot_by_id(id))
        && previous.sequence_number() >= snapshot.sequence_number()
    {
        return Err(corrupt(
            "Iceberg aggregate state snapshots have invalid parent sequence",
        ));
    }
    Ok(parent)
}

fn state_record(
    snapshot: &Snapshot,
) -> Result<Option<ConnectorAggregateStateSnapshot>, KeyedDocumentReadError> {
    use crate::commit::write_stack::control::ICEBERG_WRITE_SESSION_MARKER_PROPERTY;

    let summary = snapshot.summary();
    let records = super::view::parse_snapshot_records(&summary.additional_properties, true)?;
    let managed_record = |record: &ConnectorSnapshotRecord| {
        record.owner == AGGREGATE_STATE_DOCUMENT_OWNER
            && record.name == AGGREGATE_STATE_RECORD_NAME
            && record.binding.is_some()
            && !record.payload.is_empty()
    };
    if summary.operation == Operation::Replace
        && (records.is_empty() || matches!(records.as_slice(), [record] if managed_record(record)))
    {
        // Ordinary manifest rewrites may carry the original summary frame.
        // Only a state-changing operation authors a new state record.
        return Ok(None);
    }
    if let [record] = records.as_slice()
        && summary.operation != Operation::Replace
        && managed_record(record)
        && summary
            .additional_properties
            .get("engine-name")
            .is_some_and(|name| name == "novarocks")
        && summary
            .additional_properties
            .get(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
    {
        return Ok(Some(ConnectorAggregateStateSnapshot {
            snapshot_id: snapshot.snapshot_id(),
            record: record.clone(),
        }));
    }
    Err(
        corrupt("Iceberg aggregate state table has a snapshot outside its managed state history")
            .into(),
    )
}
