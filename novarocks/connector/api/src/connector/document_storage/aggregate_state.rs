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

//! Private aggregate state ownership and provider snapshot observations.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::document::invalid;
use super::{
    ConnectorObservedSlot, ConnectorSlotName, ConnectorSlotValue, ConnectorSnapshotRecord,
    KeyedCreate, KeyedDocumentView, KeyedPublicationIntent,
};
use crate::connector::{
    ConnectorColumnDefinition, ConnectorCommittedPartitioning, ConnectorError, ConnectorErrorKind,
    ConnectorMutationOperationId, ConnectorPreparedCreateFieldBinding,
    ConnectorProcessLocalPayload, ConnectorTableObjectId, ConnectorWriteFieldRequest,
};
use novarocks_connector_types::ConnectorDocumentFormat;

pub const AGGREGATE_STATE_DOCUMENT_OWNER: &str = "novarocks.mv.aggregate-state";
pub const AGGREGATE_STATE_RECORD_NAME: &str = "aggregate-state";
pub const AGGREGATE_STATE_LAYOUT_NAME: &str = "layout";
pub const AGGREGATE_STATE_OWNER_SLOT: &str = "owner";
pub const AGGREGATE_STATE_LATEST_SLOT: &str = "latest-state";
const TABLE_PREFIX: &str = "__novarocks_mv_state_";

/// One physical state component to replace while retaining the private table.
/// The original field identity prevents a component name from binding another slot.
#[derive(Clone, Debug)]
pub struct ConnectorAggregateStateFieldReplacement {
    pub original_field_id: bytes::Bytes,
    pub column: ConnectorColumnDefinition,
    pub value_type: novarocks_scalar_types::ValueTypeRef,
}

/// The complete private layout for a fresh generation of state on the same T.
#[derive(Clone, Debug)]
pub struct ConnectorAggregateStateLayoutDefinition {
    pub columns: Vec<ConnectorColumnDefinition>,
    pub declarations: Vec<novarocks_scalar_types::ValueTypeRef>,
    pub partitioning: Vec<Option<String>>,
    pub sort_columns: Vec<Option<String>>,
}

/// The provider's prospective storage for a complete state publication. Clones
/// retain the same process-local preview used to bind the new keyed layout.
#[derive(Clone, Debug)]
pub struct ConnectorPreparedAggregateStateLayout(Arc<AggregateStateLayoutPreview>);

#[derive(Debug)]
struct AggregateStateLayoutPreview {
    original: super::ConnectorDocumentPublicationDeclaration,
    fields: Vec<ConnectorPreparedCreateFieldBinding>,
    write_fields: Arc<[ConnectorWriteFieldRequest]>,
    partitioning: ConnectorCommittedPartitioning,
    payload: ConnectorProcessLocalPayload,
}

impl PartialEq for ConnectorPreparedAggregateStateLayout {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ConnectorPreparedAggregateStateLayout {}

impl ConnectorPreparedAggregateStateLayout {
    pub fn try_new(
        original: &super::ConnectorDocumentPublicationDeclaration,
        fields: Vec<ConnectorPreparedCreateFieldBinding>,
        write_fields: Arc<[ConnectorWriteFieldRequest]>,
        partitioning: ConnectorCommittedPartitioning,
        payload: ConnectorProcessLocalPayload,
    ) -> Result<Self, ConnectorError> {
        original.validate_aggregate_state_layout_preparation()?;
        partitioning.validate()?;
        payload.validate_owner(original.admission().owner())?;
        Ok(Self(Arc::new(AggregateStateLayoutPreview {
            original: original.clone(),
            fields,
            write_fields,
            partitioning,
            payload,
        })))
    }

    pub fn fields(&self) -> &[ConnectorPreparedCreateFieldBinding] {
        &self.0.fields
    }

    pub fn write_fields(&self) -> &Arc<[ConnectorWriteFieldRequest]> {
        &self.0.write_fields
    }

    pub fn partitioning(&self) -> &ConnectorCommittedPartitioning {
        &self.0.partitioning
    }

    pub fn payload(&self) -> &ConnectorProcessLocalPayload {
        &self.0.payload
    }

    pub(super) fn validate_for(
        &self,
        declaration: &super::ConnectorDocumentPublicationDeclaration,
    ) -> Result<(), ConnectorError> {
        if &self.0.original != declaration {
            return Err(invalid(
                "aggregate state layout preview belongs to another publication",
            ));
        }
        Ok(())
    }
}

pub fn aggregate_state_table_name(operation: ConnectorMutationOperationId) -> String {
    format!(
        "{TABLE_PREFIX}{}",
        uuid::Uuid::from_bytes(operation.to_bytes()).simple()
    )
}

/// Give private creation its own staged operation in the original statement.
/// The reversible version nibble maps ordinary UUIDv7 operations into a
/// separate UUIDv8 domain without losing the identity that names the state.
pub fn aggregate_state_create_operation(
    origin: ConnectorMutationOperationId,
) -> ConnectorMutationOperationId {
    let mut bytes = origin.to_bytes();
    bytes[6] ^= 0xf0;
    ConnectorMutationOperationId::from_bytes(bytes)
}

pub fn is_aggregate_state_create_target(
    operation: ConnectorMutationOperationId,
    table: &str,
) -> bool {
    table == aggregate_state_table_name(aggregate_state_create_operation(operation))
}

pub fn is_aggregate_state_table_name(table: &str) -> bool {
    table
        .get(..TABLE_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(TABLE_PREFIX))
}

pub fn aggregate_state_create_documents(
    storage: &ConnectorTableObjectId,
) -> Result<KeyedCreate, ConnectorError> {
    Ok(KeyedCreate {
        slots: BTreeMap::from([(
            ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)?,
            ConnectorSlotValue {
                format: ConnectorDocumentFormat::try_new(
                    AGGREGATE_STATE_DOCUMENT_OWNER,
                    AGGREGATE_STATE_OWNER_SLOT,
                    1,
                )?,
                content: storage.as_bytes().clone(),
            },
        )]),
        ..Default::default()
    })
}

pub fn aggregate_state_storage_owner(
    slots: &BTreeMap<ConnectorSlotName, ConnectorObservedSlot>,
) -> Result<Option<ConnectorTableObjectId>, ConnectorError> {
    let name =
        ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)?;
    slots
        .get(&name)
        .map(|slot| {
            if slot.writer.is_some()
                || slot.value.format.owner() != AGGREGATE_STATE_DOCUMENT_OWNER
                || slot.value.format.name() != AGGREGATE_STATE_OWNER_SLOT
                || slot.value.format.version() != 1
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "Invalid aggregate state table ownership slot",
                ));
            }
            ConnectorTableObjectId::try_new(slot.value.content.clone())
        })
        .transpose()
}

pub(super) fn validate_aggregate_state_create(
    table: &str,
    operation: ConnectorMutationOperationId,
    object: &ConnectorTableObjectId,
    documents: &KeyedCreate,
) -> Result<(), ConnectorError> {
    let name =
        ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT)?;
    match documents.slots.get(&name) {
        Some(slot) if is_aggregate_state_create_target(operation, table) => {
            let owner = ConnectorTableObjectId::try_new(slot.content.clone())?;
            if &owner == object || *documents != aggregate_state_create_documents(&owner)? {
                return Err(invalid("Invalid aggregate state table creation ownership"));
            }
            Ok(())
        }
        Some(_) => Err(invalid(
            "Aggregate state table name does not match its creation operation",
        )),
        None if is_aggregate_state_table_name(table) => Err(invalid(
            "Aggregate state table creation requires its private ownership slot",
        )),
        None => Ok(()),
    }
}

pub(super) fn validate_aggregate_state_publication(
    intent: &KeyedPublicationIntent,
) -> Result<(), ConnectorError> {
    let documents = &intent.documents;
    if intent.declaration.aggregate_state_storage().is_none() {
        if documents.roots.contains_key(AGGREGATE_STATE_DOCUMENT_OWNER)
            || documents
                .records
                .iter()
                .any(|record| record.owner == AGGREGATE_STATE_DOCUMENT_OWNER)
        {
            return Err(invalid(
                "aggregate state records require a private state publication",
            ));
        }
        return Ok(());
    }
    let [record] = documents.records.as_slice() else {
        return Err(invalid(
            "aggregate state publication requires one state record",
        ));
    };
    let layout = documents.roots.get(AGGREGATE_STATE_DOCUMENT_OWNER);
    if record.owner != AGGREGATE_STATE_DOCUMENT_OWNER
        || record.name != AGGREGATE_STATE_RECORD_NAME
        || layout.is_none()
        || record.binding.as_ref() != layout
        || documents.roots.len() != 1
        || !documents.markers_set.is_empty()
        || !documents.markers_remove.is_empty()
        || intent.full_refresh_markers.is_some()
        || intent.partition_replace.is_some()
        || !documents.versions.iter().any(|version| {
            Some(&version.identity()) == layout
                && version.owner() == AGGREGATE_STATE_DOCUMENT_OWNER
                && version.name() == AGGREGATE_STATE_LAYOUT_NAME
        })
    {
        return Err(invalid(
            "aggregate state record and layout root do not match",
        ));
    }
    if let Some((_, next_layout)) = intent.declaration.aggregate_state_layout()
        && layout != Some(&next_layout)
    {
        return Err(invalid(
            "aggregate state publication lost its prepared new layout",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorAggregateStateSnapshot {
    pub snapshot_id: i64,
    pub record: ConnectorSnapshotRecord,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorAggregateStateHead {
    /// The exact object has never had a state snapshot.
    Empty,
    /// The current head lacks sufficient retained proof for the latest state.
    Unproven,
    /// The head is this snapshot or its descendant by content-preserving rewrites.
    Proven(ConnectorAggregateStateSnapshot),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorAggregateStateHistory {
    NoPublication,
    Unchanged,
    /// A complete parent chain and its state-update records, oldest first.
    Changes(Vec<ConnectorAggregateStateSnapshot>),
    Incomplete,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorAggregateStateObservation {
    pub current: KeyedDocumentView,
    pub head: ConnectorAggregateStateHead,
    pub history: ConnectorAggregateStateHistory,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn state_creation_keeps_the_original_uuid_in_the_name_and_uses_a_distinct_effect() {
        let original = novarocks_connector_types::testkit::connector_mutation_operation_id();
        let child = aggregate_state_create_operation(original);
        assert_eq!(
            uuid::Uuid::from_bytes(child.to_bytes()).get_version_num(),
            8
        );
        let name = aggregate_state_table_name(original);
        assert!(is_aggregate_state_create_target(child, &name));
        assert!(!is_aggregate_state_create_target(original, &name));

        let object = |name| ConnectorTableObjectId::try_new(Bytes::from_static(name)).unwrap();
        let state = object(b"state object");
        let storage = object(b"result object");
        let documents = aggregate_state_create_documents(&storage).unwrap();
        assert!(validate_aggregate_state_create(&name, child, &state, &documents).is_ok());
        assert!(validate_aggregate_state_create(&name, child, &storage, &documents).is_err());
        assert!(validate_aggregate_state_create(&name, original, &state, &documents).is_err());
        assert!(
            validate_aggregate_state_create(&name, child, &state, &KeyedCreate::default()).is_err()
        );
    }
}
