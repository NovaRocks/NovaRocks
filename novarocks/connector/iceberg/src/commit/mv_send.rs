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

//! Same-send facts for a full materialized view refresh.

use super::{
    model::{BaseIdentity, FrozenRequest},
    write_stack::control::{
        ICEBERG_WRITE_SESSION_MARKER_PROPERTY, MANAGED_REPARTITION_EFFECT_SUMMARY_KEY,
    },
};
use crate::document_storage::{
    keyed::keys::{DocumentKey, RECORD_PREFIX, parse_key},
    refresh_state::SUMMARY_KEY as REFRESH_STATE_KEY,
};
use crate::iceberg::{
    Error, ErrorKind, Result, TableUpdate,
    spec::{Operation, Snapshot, TableMetadata},
};
use novarocks_connector_api::connector::{
    KeyedSendRecord, KeyedSnapshotSend, UnknownCommitEvidence, UnknownCommitIdentity,
};
use novarocks_connector_types::ConnectorTableObjectId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use uuid::Uuid;

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KeyedSnapshotSelection {
    pub(crate) table_uuid: Uuid,
    pub(crate) parent: Option<i64>,
    pub(crate) snapshot: i64,
    operation: Operation,
    records: BTreeMap<String, [u8; 32]>,
    refresh_state_digest: Option<[u8; 32]>,
    effect: Option<String>,
}

/// Read-only facts from one observed Iceberg snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyedSnapshotObservation {
    snapshot: i64,
    parent: Option<i64>,
    operation: Operation,
    records: BTreeMap<String, [u8; 32]>,
    refresh_state_digest: Option<[u8; 32]>,
    effect: Option<String>,
}

impl KeyedSnapshotSelection {
    pub(crate) fn frozen(request: &FrozenRequest) -> Result<Option<Self>> {
        let BaseIdentity::Existing { uuid, parent, .. } = request.base() else {
            return Ok(None);
        };
        if request.target_ref() != "main" {
            return Ok(None);
        }
        let Some(snapshot) = request.ref_snapshot_after("main") else {
            return Ok(None);
        };
        let Some(selected) = request.updates().iter().find_map(|update| match update {
            TableUpdate::AddSnapshot { snapshot: value } if value.snapshot_id() == snapshot => {
                Some(value)
            }
            _ => None,
        }) else {
            return Ok(None);
        };
        let summary = &selected.summary().additional_properties;
        let has_write_session = summary.contains_key(ICEBERG_WRITE_SESSION_MARKER_PROPERTY);
        let mut records = BTreeMap::new();
        for (key, value) in summary
            .iter()
            .filter(|(key, _)| key.starts_with(RECORD_PREFIX))
        {
            let Some(DocumentKey::Record { name, .. }) =
                parse_key(key, true).map_err(|error| invalid(error.to_string()))?
            else {
                continue;
            };
            if has_write_session
                || (name == novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME
                    && selected.summary().operation == Operation::Delete)
            {
                records.insert(key.clone(), Sha256::digest(value).into());
            }
        }
        if records.is_empty() {
            return Ok(None);
        }
        if selected.parent_snapshot_id() != *parent {
            return Err(invalid(
                "Keyed publication does not descend from its asserted parent",
            ));
        }
        Ok(Some(Self {
            table_uuid: *uuid,
            parent: *parent,
            snapshot,
            operation: selected.summary().operation.clone(),
            records,
            refresh_state_digest: summary
                .get(REFRESH_STATE_KEY)
                .map(|value| Sha256::digest(value).into()),
            effect: summary.get(MANAGED_REPARTITION_EFFECT_SUMMARY_KEY).cloned(),
        }))
    }

    pub(crate) fn to_evidence(
        &self,
        operation_id: [u8; 16],
        target: ConnectorTableObjectId,
        frames: &BTreeMap<String, String>,
    ) -> Result<UnknownCommitEvidence> {
        let mut records = Vec::with_capacity(self.records.len());
        for (key, digest) in &self.records {
            let frame = frames
                .get(key)
                .ok_or_else(|| invalid("keyed send lost its exact record frame"))?;
            let actual: [u8; 32] = Sha256::digest(frame).into();
            if &actual != digest {
                return Err(invalid(
                    "keyed send record does not match the original frozen request",
                ));
            }
            let Some(DocumentKey::Record { owner, name }) =
                parse_key(key, true).map_err(|error| invalid(error.to_string()))?
            else {
                return Err(invalid("keyed send record has no exact snapshot key"));
            };
            records.push(KeyedSendRecord {
                owner,
                name,
                envelope: bytes::Bytes::copy_from_slice(frame.as_bytes()),
            });
        }
        let refresh_state_digest: Option<[u8; 32]> = frames
            .get(REFRESH_STATE_KEY)
            .map(|value| Sha256::digest(value).into());
        if refresh_state_digest != self.refresh_state_digest {
            return Err(invalid(
                "keyed send refresh-state does not match the original frozen request",
            ));
        }
        Ok(UnknownCommitEvidence {
            asserted_parent: self.parent,
            preselected_snapshot: self.snapshot,
            identity: UnknownCommitIdentity::SnapshotSend(Box::new(KeyedSnapshotSend {
                target,
                operation_id: novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
                    operation_id,
                ),
                operation: crate::document_storage::keyed::view::snapshot_operation(
                    &self.operation,
                ),
                records,
                refresh_state_digest,
                repartition_effect: self.effect.clone(),
            })),
        })
    }

    pub(crate) fn observe(&self, metadata: &TableMetadata) -> Option<KeyedSnapshotObservation> {
        if self.table_uuid != metadata.uuid() {
            return None;
        }
        if let Some(snapshot) = metadata.snapshot_by_id(self.snapshot) {
            return self.observe_records(snapshot);
        }
        if self.effect.is_none() {
            for snapshot in metadata.snapshots() {
                if snapshot.parent_snapshot_id() == Some(self.snapshot)
                    && let Some(observed) = self.observe_records(snapshot)
                {
                    return Some(observed);
                }
            }
        }
        None
    }

    fn observe_records(&self, snapshot: &Snapshot) -> Option<KeyedSnapshotObservation> {
        let summary = &snapshot.summary().additional_properties;
        let mut records = BTreeMap::new();
        for key in self.records.keys() {
            records.insert(key.clone(), Sha256::digest(summary.get(key)?).into());
        }
        let observed = KeyedSnapshotObservation {
            operation: snapshot.summary().operation.clone(),
            snapshot: snapshot.snapshot_id(),
            parent: snapshot.parent_snapshot_id(),
            records,
            refresh_state_digest: summary
                .get(REFRESH_STATE_KEY)
                .map(|value| Sha256::digest(value).into()),
            effect: summary.get(MANAGED_REPARTITION_EFFECT_SUMMARY_KEY).cloned(),
        };
        self.matches(&observed).then_some(observed)
    }

    pub(crate) fn matches(&self, observed: &KeyedSnapshotObservation) -> bool {
        observed.records == self.records
            && observed.refresh_state_digest == self.refresh_state_digest
            && if observed.snapshot == self.snapshot {
                observed.parent == self.parent
                    && observed.operation == self.operation
                    && observed.effect == self.effect
            } else {
                self.effect.is_none() && observed.parent == Some(self.snapshot)
            }
    }
}
