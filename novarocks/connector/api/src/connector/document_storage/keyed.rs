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

//! Inline document vocabulary. Applications own payloads; providers own storage.

use super::document::invalid;
use crate::connector::{
    ConnectorCommittedVersion, ConnectorError, ConnectorErrorKind, ConnectorProviderBindingKey,
    ConnectorTableIdentity, ConnectorTableObjectId, DdlPropertyChange,
};
use bytes::Bytes;
use novarocks_connector_types::ConnectorDocumentFormat;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub fn validate_document_token(value: &str) -> Result<(), ConnectorError> {
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(b))
    {
        return Err(invalid(format!("invalid document token: {value:?}")));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DocumentIdentity([u8; 32]);
impl DocumentIdentity {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
    pub const fn to_bytes(self) -> [u8; 32] {
        self.0
    }
    pub fn to_hex(self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    pub fn parse_hex(value: &str) -> Result<Self, ConnectorError> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid(
                "document identity must be 64 lowercase hexadecimal digits",
            ));
        }
        let mut bytes = [0; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16)
                .map_err(|_| invalid("invalid document identity"))?;
        }
        Ok(Self(bytes))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDocumentVersion {
    owner: String,
    name: String,
    format: ConnectorDocumentFormat,
    references: BTreeMap<String, DocumentIdentity>,
    content: Bytes,
}
impl ConnectorDocumentVersion {
    pub fn try_new(
        owner: impl Into<String>,
        name: impl Into<String>,
        format: ConnectorDocumentFormat,
        references: Vec<(String, DocumentIdentity)>,
        content: Bytes,
    ) -> Result<Self, ConnectorError> {
        let owner = owner.into();
        let name = name.into();
        validate_document_token(&owner)?;
        validate_document_token(&name)?;
        validate_format(&format)?;
        let mut sorted = BTreeMap::new();
        for (relationship, target) in references {
            validate_document_token(&relationship)?;
            if sorted.insert(relationship, target).is_some() {
                return Err(invalid("duplicate document relationship"));
            }
        }
        Ok(Self {
            owner,
            name,
            format,
            references: sorted,
            content,
        })
    }
    pub fn owner(&self) -> &str {
        &self.owner
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn format(&self) -> &ConnectorDocumentFormat {
        &self.format
    }
    pub fn references(&self) -> &BTreeMap<String, DocumentIdentity> {
        &self.references
    }
    pub fn content(&self) -> &Bytes {
        &self.content
    }
    pub fn identity(&self) -> DocumentIdentity {
        let mut hash = Sha256::new();
        hash.update(b"novarocks-document-identity/v2\0");
        hash_value_header(&mut hash, &self.owner, &self.name, &self.format);
        hash.update((self.references.len() as u32).to_be_bytes());
        for (relationship, target) in &self.references {
            hash_lp32(&mut hash, relationship.as_bytes());
            hash.update(target.to_bytes());
        }
        hash_content(&mut hash, &self.content);
        DocumentIdentity(hash.finalize().into())
    }
}

fn validate_format(format: &ConnectorDocumentFormat) -> Result<(), ConnectorError> {
    validate_document_token(format.owner())?;
    validate_document_token(format.name())
}
fn hash_lp32(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u32).to_be_bytes());
    hash.update(bytes);
}
fn hash_value_header(hash: &mut Sha256, owner: &str, name: &str, format: &ConnectorDocumentFormat) {
    hash_lp32(hash, owner.as_bytes());
    hash_lp32(hash, name.as_bytes());
    hash_lp32(hash, format.owner().as_bytes());
    hash_lp32(hash, format.name().as_bytes());
    hash.update(format.version().to_be_bytes());
}
fn hash_content(hash: &mut Sha256, content: &[u8]) {
    hash.update((content.len() as u64).to_be_bytes());
    hash.update(content);
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorSlotName {
    pub owner: String,
    pub name: String,
}
impl ConnectorSlotName {
    pub fn try_new(
        owner: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<Self, ConnectorError> {
        let value = Self {
            owner: owner.into(),
            name: name.into(),
        };
        value.validate()?;
        Ok(value)
    }
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_document_token(&self.owner)?;
        validate_document_token(&self.name)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorSlotValue {
    pub format: ConnectorDocumentFormat,
    pub content: Bytes,
}
impl ConnectorSlotValue {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_format(&self.format)
    }
    pub fn digest(&self, name: &ConnectorSlotName, writer: Option<i64>) -> DocumentIdentity {
        let mut hash = Sha256::new();
        hash.update(b"novarocks-document-slot/v2\0");
        hash_value_header(&mut hash, &name.owner, &name.name, &self.format);
        hash.update([u8::from(writer.is_some())]);
        if let Some(writer) = writer {
            hash.update(writer.to_be_bytes());
        }
        hash_content(&mut hash, &self.content);
        DocumentIdentity(hash.finalize().into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorObservedSlot {
    pub value: ConnectorSlotValue,
    pub writer: Option<i64>,
}
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorMarkerKey {
    pub owner: String,
    pub name: String,
    pub binding: String,
}
impl ConnectorMarkerKey {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_document_token(&self.owner)?;
        validate_document_token(&self.name)?;
        validate_document_token(&self.binding)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMarkerValue {
    pub format: ConnectorDocumentFormat,
    pub content: Bytes,
}
impl ConnectorMarkerValue {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_format(&self.format)
    }
    pub fn digest(&self, key: &ConnectorMarkerKey) -> DocumentIdentity {
        let mut hash = Sha256::new();
        hash.update(b"novarocks-document-marker/v2\0");
        hash_value_header(&mut hash, &key.owner, &key.name, &self.format);
        hash_lp32(&mut hash, key.binding.as_bytes());
        hash_content(&mut hash, &self.content);
        DocumentIdentity(hash.finalize().into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorSnapshotRecord {
    pub owner: String,
    pub name: String,
    pub binding: Option<DocumentIdentity>,
    pub payload: Bytes,
}
impl ConnectorSnapshotRecord {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_document_token(&self.owner)?;
        validate_document_token(&self.name)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct KeyedCreate {
    pub versions: Vec<ConnectorDocumentVersion>,
    pub slots: BTreeMap<ConnectorSlotName, ConnectorSlotValue>,
    pub roots: BTreeMap<String, DocumentIdentity>,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct KeyedMarkerWrite {
    pub markers: BTreeMap<ConnectorMarkerKey, ConnectorMarkerValue>,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct KeyedPublication {
    pub records: Vec<ConnectorSnapshotRecord>,
    pub versions: Vec<ConnectorDocumentVersion>,
    pub roots: BTreeMap<String, DocumentIdentity>,
    pub markers_set: BTreeMap<ConnectorMarkerKey, ConnectorMarkerValue>,
    pub markers_remove: BTreeSet<ConnectorMarkerKey>,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct KeyedSlotChange {
    pub slots: BTreeMap<ConnectorSlotName, ConnectorSlotValue>,
    pub markers_remove: BTreeSet<ConnectorMarkerKey>,
}

/// Atomically retires one observed publication without writing data files.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedRetirement {
    pub operation_id: crate::connector::ConnectorMutationOperationId,
    pub retired_publication: crate::connector::LakePublicationId,
    /// The snapshot known to carry the exact retired publication.
    pub baseline_snapshot_id: i64,
    pub expected_root: DocumentIdentity,
    pub retired_record: ConnectorSnapshotRecord,
    pub record: ConnectorSnapshotRecord,
    pub invalid_marker: (ConnectorMarkerKey, ConnectorMarkerValue),
}

impl KeyedRetirement {
    fn validate(&self) -> Result<(), ConnectorError> {
        self.retired_record.validate()?;
        self.record.validate()?;
        self.invalid_marker.0.validate()?;
        self.invalid_marker.1.validate()?;
        if self.baseline_snapshot_id < 0
            || self.retired_record.owner != self.record.owner
            || self.retired_record.owner != self.invalid_marker.0.owner
            || self.retired_record.name == self.record.name
            || self.retired_record.binding != Some(self.expected_root)
            || self.record.binding.is_some()
            || self.invalid_marker.0.name != "invalid"
        {
            return Err(invalid(
                "retirement requires its admitted publication, record and Invalid marker",
            ));
        }
        Ok(())
    }
}

fn validate_slots(
    slots: &BTreeMap<ConnectorSlotName, ConnectorSlotValue>,
) -> Result<(), ConnectorError> {
    for (name, value) in slots {
        name.validate()?;
        value.validate()?;
    }
    Ok(())
}
fn validate_markers(
    markers: &BTreeMap<ConnectorMarkerKey, ConnectorMarkerValue>,
) -> Result<(), ConnectorError> {
    for (key, value) in markers {
        key.validate()?;
        value.validate()?;
    }
    Ok(())
}
fn validate_versions(versions: &[ConnectorDocumentVersion]) -> Result<(), ConnectorError> {
    let mut seen = BTreeSet::new();
    for version in versions {
        if !seen.insert(version.identity()) {
            return Err(invalid("duplicate document version"));
        }
    }
    Ok(())
}
impl KeyedCreate {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_versions(&self.versions)?;
        validate_slots(&self.slots)?;
        for owner in self.roots.keys() {
            validate_document_token(owner)?;
        }
        Ok(())
    }
}
impl KeyedMarkerWrite {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.markers.is_empty() {
            return Err(invalid("marker write must contain a marker"));
        }
        validate_markers(&self.markers)
    }
}
impl KeyedSlotChange {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.slots.is_empty() {
            return Err(invalid("slot change must contain a slot"));
        }
        validate_slots(&self.slots)?;
        for marker in &self.markers_remove {
            marker.validate()?;
        }
        Ok(())
    }
}
impl KeyedPublication {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_versions(&self.versions)?;
        validate_markers(&self.markers_set)?;
        let mut names = BTreeSet::new();
        for record in &self.records {
            record.validate()?;
            if !names.insert((&record.owner, &record.name)) {
                return Err(invalid("duplicate snapshot record"));
            }
        }
        for owner in self.roots.keys() {
            validate_document_token(owner)?;
        }
        for key in &self.markers_remove {
            key.validate()?;
            if self.markers_set.contains_key(key) {
                return Err(invalid(
                    "marker cannot be set and removed in one publication",
                ));
            }
        }
        Ok(())
    }
}

/// Provider-owned representation of one full load. The payload must retain the
/// exact loaded metadata; expiry must not reload or substitute a newer base.
#[derive(Clone, Eq, PartialEq)]
pub struct FullObservationToken {
    owner: ConnectorProviderBindingKey,
    table: ConnectorTableIdentity,
    object_id: ConnectorTableObjectId,
    metadata_version: ConnectorCommittedVersion,
    payload: Bytes,
    sealed: bool,
}
impl std::fmt::Debug for FullObservationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullObservationToken")
            .field("table", &self.table)
            .field("metadata_version", &self.metadata_version)
            .finish_non_exhaustive()
    }
}
impl FullObservationToken {
    pub fn try_new(
        owner: ConnectorProviderBindingKey,
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
        metadata_version: ConnectorCommittedVersion,
        payload: Bytes,
    ) -> Result<Self, ConnectorError> {
        super::observation::validate_table(&table)?;
        metadata_version.validate()?;
        if table.instance_id != owner.instance_id || payload.is_empty() {
            return Err(invalid(
                "full document observation owner or payload is invalid",
            ));
        }
        Ok(Self {
            owner,
            table,
            object_id,
            metadata_version,
            payload,
            sealed: false,
        })
    }
    pub(crate) fn seal(&mut self) {
        self.sealed = true;
    }
    pub fn validate_sealed(&self) -> Result<(), ConnectorError> {
        if !self.sealed {
            return Err(invalid(
                "full observation was not returned by its retained document lease",
            ));
        }
        Ok(())
    }
    pub fn owner(&self) -> &ConnectorProviderBindingKey {
        &self.owner
    }
    pub fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }
    pub fn metadata_version(&self) -> &ConnectorCommittedVersion {
        &self.metadata_version
    }
    pub fn payload(&self) -> &Bytes {
        &self.payload
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedExpiry {
    pub observation: FullObservationToken,
    pub remove_snapshots: BTreeSet<i64>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SnapshotFileTotals {
    pub data_files: Option<u64>,
    pub delete_files: Option<u64>,
}
impl SnapshotFileTotals {
    pub fn is_empty(self) -> bool {
        self.data_files == Some(0) && self.delete_files == Some(0)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedDocumentRoot {
    pub identity: DocumentIdentity,
    pub dangling: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedDocumentView {
    pub owner: ConnectorProviderBindingKey,
    pub table: ConnectorTableIdentity,
    pub object_id: ConnectorTableObjectId,
    pub metadata_version: ConnectorCommittedVersion,
    pub current_snapshot: Option<i64>,
    pub current_snapshot_file_totals: SnapshotFileTotals,
    /// Provider proof that the object has no data publication in its history.
    /// An empty current snapshot alone cannot establish this fact.
    pub before_first_data_publication: bool,
    pub slots: BTreeMap<ConnectorSlotName, ConnectorObservedSlot>,
    pub markers: BTreeMap<ConnectorMarkerKey, ConnectorMarkerValue>,
    pub versions: BTreeMap<DocumentIdentity, ConnectorDocumentVersion>,
    pub roots: BTreeMap<String, KeyedDocumentRoot>,
    pub current_records: Vec<ConnectorSnapshotRecord>,
    pub current_refresh_state: Result<Option<super::ConnectorMvRefreshState>, ConnectorError>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedSnapshotObservation {
    pub snapshot_id: i64,
    pub parent: Option<i64>,
    pub operation: super::ConnectorSnapshotOperation,
    pub refresh_state: Result<Option<super::ConnectorMvRefreshState>, ConnectorError>,
    pub refresh_state_digest: Option<[u8; 32]>,
    pub records: Vec<ConnectorSnapshotRecord>,
    /// Immutable provider witness on a combined slot and table-property snapshot.
    pub slot_storage_effect_digest: Option<[u8; 32]>,
    pub full_refresh_stage_witness: Option<String>,
    pub managed_repartition_effect: Option<String>,
}
pub struct KeyedMvPublicationObservation {
    pub view: KeyedDocumentView,
    pub snapshot_path: Vec<KeyedSnapshotObservation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FullKeyedDocumentView {
    pub current: KeyedDocumentView,
    pub snapshots: Vec<KeyedSnapshotObservation>,
    pub refs: BTreeMap<String, i64>,
    pub diagnostics: Vec<String>,
    pub token: FullObservationToken,
}
/// The exact opaque snapshot record frame authored by a managed dispatch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedDispatchRecord {
    pub owner: String,
    pub name: String,
    pub envelope: Bytes,
}

/// The non-receipt snapshot selected alongside the final append.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedDispatchDeleteStage {
    pub snapshot: i64,
    pub witness: String,
}

/// The original operation and group. Individual snapshot IDs do not prove
/// publication. The sealed record or stage witness must also be observed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedSnapshotDispatch {
    pub target: ConnectorTableObjectId,
    pub operation_id: crate::connector::ConnectorMutationOperationId,
    pub delete_stage: Option<KeyedDispatchDeleteStage>,
    pub records: Vec<KeyedDispatchRecord>,
    pub repartition_effect: Option<String>,
    pub refresh_state_digest: Option<[u8; 32]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnknownCommitIdentity {
    SlotWriter {
        slot: ConnectorSlotName,
    },
    SlotStorageEffect {
        effect_digest: [u8; 32],
        request_fingerprint: [u8; 32],
    },
    RecordBytes {
        owner: String,
        name: String,
        bytes: Bytes,
    },
    SnapshotDispatch(Box<KeyedSnapshotDispatch>),
    None,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnknownCommitEvidence {
    pub asserted_parent: Option<i64>,
    pub preselected_snapshot: i64,
    pub identity: UnknownCommitIdentity,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommitProof {
    Main,
    SlotWriter,
    Snapshot,
    ParentPointer,
    CarriedRecord,
    NegativeProof,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommitConclusion {
    Committed(CommitProof),
    NotCommitted(CommitProof),
    InvalidatedUndetermined,
    StillUnknown,
}
/// Read-only recovery facts from the original write session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedWriteObservation {
    pub publication_id: crate::connector::LakePublicationId,
    pub evidence: UnknownCommitEvidence,
    pub conclusion: CommitConclusion,
    pub observed_current_snapshot: Option<i64>,
}

/// A version-only update to an applicable result publication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMvVersionCarry {
    pub view: crate::connector::ConnectorMvViewVersionChange,
    pub publication_snapshot: i64,
    pub publication: ConnectorSnapshotRecord,
    pub refresh_state: super::ConnectorMvRefreshState,
}

/// The exact admission remains attached to every catalog mutation.
#[derive(Clone, Debug, PartialEq)]
pub enum KeyedMutation {
    Markers(KeyedMarkerWrite),
    /// Update markers on the exact observed metadata base and main.
    FencedMarkers(KeyedMarkerWrite),
    SlotChange(KeyedSlotChange),
    /// A single admitted slot change and evaluated user property update.
    SlotChangeWithTableProperties {
        change: KeyedSlotChange,
        properties: Arc<[(Arc<str>, DdlPropertyChange)]>,
    },
    Expiry(KeyedExpiry),
    Retirement(Box<KeyedRetirement>),
    StorageReset(Box<super::KeyedMvStorageReset>),
    CarryMvViewVersion(Box<ConnectorMvVersionCarry>),
}
#[derive(Clone, Debug, PartialEq)]
pub struct KeyedMutationIntent {
    pub admission: super::ConnectorDocumentManagementAdmission,
    pub expected_metadata: ConnectorCommittedVersion,
    pub expected_snapshot: Option<i64>,
    pub mutation: KeyedMutation,
}
impl KeyedMutationIntent {
    pub const fn management_operation(&self) -> super::ConnectorDocumentManagementOperation {
        match self.mutation {
            KeyedMutation::Retirement(_) | KeyedMutation::StorageReset(_) => {
                super::ConnectorDocumentManagementOperation::Publication
            }
            KeyedMutation::CarryMvViewVersion(_) => {
                super::ConnectorDocumentManagementOperation::CarryMvViewVersion
            }
            _ => super::ConnectorDocumentManagementOperation::SingleTargetUpdate,
        }
    }

    pub fn validate_for(
        &self,
        owner: &ConnectorProviderBindingKey,
        operation_id: crate::connector::ConnectorMutationOperationId,
    ) -> Result<(), ConnectorError> {
        self.admission.validate()?;
        self.expected_metadata.validate()?;
        if self.admission.owner() != owner
            || self.admission.operation_id() != operation_id
            || self.admission.operation() != self.management_operation()
        {
            return Err(invalid(
                "keyed mutation does not match its exact management admission",
            ));
        }
        match &self.mutation {
            KeyedMutation::Markers(write) => write.validate(),
            KeyedMutation::FencedMarkers(write) => {
                write.validate()?;
                if self.expected_snapshot != self.expected_metadata.snapshot_id() {
                    return Err(invalid(
                        "fenced markers require their exact metadata base and main",
                    ));
                }
                Ok(())
            }
            KeyedMutation::SlotChange(change) => change.validate(),
            KeyedMutation::SlotChangeWithTableProperties { change, properties } => {
                change.validate()?;
                if properties.is_empty() {
                    return Err(invalid(
                        "combined slot and table-property mutation requires evaluated properties",
                    ));
                }
                if properties
                    .iter()
                    .any(|(name, _)| name.as_ref() == "partitioning")
                {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "combined slot change cannot replace partitioning without its managed write",
                    ));
                }
                Ok(())
            }
            KeyedMutation::Retirement(retirement) => {
                retirement.validate()?;
                if retirement.operation_id != operation_id
                    || self.expected_snapshot.is_none()
                    || self.expected_snapshot != self.expected_metadata.snapshot_id()
                {
                    return Err(invalid(
                        "retirement does not match its exact operation and parent observation",
                    ));
                }
                Ok(())
            }
            KeyedMutation::StorageReset(reset) => {
                reset.validate()?;
                let base = reset.layout.base();
                if base.admission != self.admission
                    || base.metadata != self.expected_metadata
                    || base.metadata.snapshot_id() != self.expected_snapshot
                {
                    return Err(invalid(
                        "MV storage reset changed its original prepared base",
                    ));
                }
                Ok(())
            }
            KeyedMutation::CarryMvViewVersion(carry) => {
                carry.publication.validate()?;
                let view = &carry.view;
                if self.expected_snapshot.is_none()
                    || self.expected_snapshot != self.expected_metadata.snapshot_id()
                    || view.view_operation_id == operation_id
                    || view.storage_table.catalog.is_some()
                    || view.storage_table.name != self.admission.target().table
                    || carry.publication_snapshot <= 0
                    || carry.publication.owner != super::MV_RESULT_DOCUMENT_OWNER
                    || carry.publication.name != "publication"
                    || carry.publication.binding.is_none()
                    || carry.refresh_state.view_version_id != view.template_version_id
                    || view.committed_version_id == view.template_version_id
                {
                    return Err(invalid(
                        "MV view version carry differs from its exact publication or operation",
                    ));
                }
                Ok(())
            }
            KeyedMutation::Expiry(expiry) => {
                expiry.observation.validate_sealed()?;
                if expiry.observation.owner() != owner
                    || expiry.observation.table() != self.admission.target()
                    || Some(expiry.observation.object_id()) != self.admission.expected_object_id()
                    || expiry.observation.metadata_version() != &self.expected_metadata
                {
                    return Err(invalid("expiry does not match its full observation"));
                }
                Ok(())
            }
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedCreateIntent {
    pub target: crate::connector::ConnectorPreparedCreateDocumentTarget,
    pub admission: super::ConnectorDocumentManagementAdmission,
    pub documents: KeyedCreate,
}
impl KeyedCreateIntent {
    pub fn validate_for_handle(
        &self,
        handle: &crate::connector::ConnectorStagedTableHandle,
    ) -> Result<(), ConnectorError> {
        self.admission.validate()?;
        self.documents.validate()?;
        if handle.document_target() != Some(&self.target)
            || self.admission.operation() != super::ConnectorDocumentManagementOperation::Create
            || self.admission.target() != self.target.target()
            || self.admission.owner() != self.target.owner()
        {
            return Err(invalid(
                "keyed create does not match its exact staged target",
            ));
        }
        super::aggregate_state::validate_aggregate_state_create(
            &self.target.target().table,
            self.admission.operation_id(),
            self.target.object_id(),
            &self.documents,
        )?;
        if super::is_mv_storage_table_name(&self.target.target().table)
            && (self.target.target().table.as_ref()
                != super::mv_storage_table_name(self.admission.operation_id())
                || !self
                    .documents
                    .roots
                    .contains_key(super::MV_RESULT_DOCUMENT_OWNER))
        {
            return Err(invalid(
                "MV storage creation requires its exact name and binding root",
            ));
        }
        Ok(())
    }
}
/// Owner-scoped marker behavior evaluated on the metadata of each full-write
/// attempt. Marker keys and names belong to the document owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KeyedFullRefreshMarkers {
    Fenced {
        owner: String,
        keys: BTreeSet<ConnectorMarkerKey>,
    },
    ClearObserved {
        owner: String,
        names: BTreeSet<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedPublicationIntent {
    pub declaration: super::ConnectorDocumentPublicationDeclaration,
    pub documents: KeyedPublication,
    pub refresh_state: Option<super::ConnectorMvRefreshState>,
    pub full_refresh_markers: Option<KeyedFullRefreshMarkers>,
    pub partition_replace:
        Option<crate::connector::read_stack::ConnectorMvTargetPartitionSelection>,
    pub partition_removal: Option<super::ConnectorMvPartitionRemoval>,
}
impl KeyedPublicationIntent {
    pub fn validate_for(
        &self,
        declaration: &super::ConnectorDocumentPublicationDeclaration,
    ) -> Result<(), ConnectorError> {
        self.documents.validate()?;
        if &self.declaration != declaration {
            return Err(invalid(
                "keyed publication does not match its write declaration",
            ));
        }
        super::aggregate_state::validate_aggregate_state_publication(self)?;
        let is_result_storage =
            super::is_mv_storage_table_name(&declaration.admission().target().table);
        let has_publication = self.documents.records.iter().any(|record| {
            record.owner == super::MV_RESULT_DOCUMENT_OWNER && record.name == "publication"
        });
        if is_result_storage != self.refresh_state.is_some() || is_result_storage != has_publication
        {
            return Err(invalid(
                "an MV result publication requires paired standard and private records",
            ));
        }
        if self
            .partition_removal
            .as_ref()
            .map(|evidence| evidence.selection())
            != self.partition_replace.as_ref()
        {
            return Err(invalid(
                "partition replacement requires its exact visible removal evidence",
            ));
        }
        if let Some(evidence) = &self.partition_removal {
            evidence
                .payload()
                .validate_owner(declaration.admission().owner())?;
        }
        if let Some(selection) = &self.partition_replace
            && (declaration.technique()
                != crate::connector::ConnectorManagedPublicationTechnique::Full
                || declaration.empty_input()
                    != crate::connector::ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite
                || selection.object_id() != declaration.target_object_id()
                || declaration.partition_spec_replacement().is_some()
                || matches!(self.full_refresh_markers, Some(KeyedFullRefreshMarkers::ClearObserved { .. })))
        {
            return Err(invalid("invalid partition replacement on a keyed publication"));
        }
        if let Some(policy) = &self.full_refresh_markers {
            if declaration.technique()
                != crate::connector::ConnectorManagedPublicationTechnique::Full
            {
                return Err(invalid("marker policy requires a full keyed publication"));
            }
            match policy {
                KeyedFullRefreshMarkers::Fenced { owner, keys } => {
                    validate_document_token(owner)?;
                    for key in keys {
                        key.validate()?;
                        if &key.owner != owner {
                            return Err(invalid(
                                "marker fence contains a different document owner",
                            ));
                        }
                    }
                }
                KeyedFullRefreshMarkers::ClearObserved { owner, names } => {
                    validate_document_token(owner)?;
                    for name in names {
                        validate_document_token(name)?;
                    }
                    if names.is_empty()
                        || self
                            .documents
                            .markers_set
                            .keys()
                            .any(|key| &key.owner == owner && names.contains(&key.name))
                    {
                        return Err(invalid("invalid observed marker removal policy"));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct KeyedDocumentObservationRequest {
    pub owner: ConnectorProviderBindingKey,
    pub catalog_handle: crate::connector::CatalogHandle,
    pub target: ConnectorTableIdentity,
    pub object_id: ConnectorTableObjectId,
    pub context: crate::connector::ConnectorRequestContext,
}
impl KeyedDocumentObservationRequest {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_keyed_observation(&self.owner, &self.catalog_handle, &self.target)
    }
}

/// Observe the current named object's documents and declared table properties
/// from one metadata version. This request carries no management authority.
pub struct KeyedDocumentDefinitionRequest {
    pub owner: ConnectorProviderBindingKey,
    pub catalog_handle: crate::connector::CatalogHandle,
    pub target: ConnectorTableIdentity,
    pub context: crate::connector::ConnectorRequestContext,
}

impl KeyedDocumentDefinitionRequest {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_keyed_observation(&self.owner, &self.catalog_handle, &self.target)
    }
}

pub struct KeyedDocumentDefinition {
    pub view: KeyedDocumentView,
    pub properties: Vec<(String, crate::connector::DdlPropertyValue)>,
}

fn validate_keyed_observation(
    owner: &ConnectorProviderBindingKey,
    catalog_handle: &crate::connector::CatalogHandle,
    target: &ConnectorTableIdentity,
) -> Result<(), ConnectorError> {
    super::observation::validate_table(target)?;
    if owner.instance_id != target.instance_id
        || catalog_handle.catalog_name() != &owner.instance_id
    {
        return Err(invalid(
            "keyed observation does not match its catalog owner",
        ));
    }
    Ok(())
}

/// A legacy table is distinguishable from damaged data and may still be dropped.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KeyedDocumentReadError {
    LegacyFormat { key: String },
    Invalid(ConnectorError),
}
impl From<ConnectorError> for KeyedDocumentReadError {
    fn from(error: ConnectorError) -> Self {
        Self::Invalid(error)
    }
}
impl std::fmt::Display for KeyedDocumentReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LegacyFormat { key } => {
                write!(f, "LegacyFormat: {key}; only DROP TABLE is supported")
            }
            Self::Invalid(error) => write!(f, "{error}"),
        }
    }
}
impl std::error::Error for KeyedDocumentReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(error) => Some(error),
            Self::LegacyFormat { .. } => None,
        }
    }
}

/// The keyed-document codec authors this format rejection. It is not a
/// compiled-plan capability or a synthetic Connector operation failure.
pub const LEGACY_KEYED_DOCUMENT_FORMAT: std::num::NonZeroU16 =
    std::num::NonZeroU16::new(916).unwrap();

impl novarocks_failure_types::FailureProjection for KeyedDocumentReadError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        match self {
            Self::Invalid(error) => novarocks_failure_types::FailureProjection::failure_fact(error),
            Self::LegacyFormat { .. } => FailureFact::new(
                FailureClass::Unsupported,
                FailureReason::new(domain::METADATA, LEGACY_KEYED_DOCUMENT_FORMAT),
            ),
        }
    }
}

impl KeyedDocumentView {
    pub fn validate_for(
        &self,
        request: &KeyedDocumentObservationRequest,
    ) -> Result<(), ConnectorError> {
        self.metadata_version.validate()?;
        if self.owner != request.owner
            || self.table != request.target
            || self.object_id != request.object_id
        {
            return Err(invalid(
                "keyed observation returned a different table or control generation",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn version(refs: Vec<(String, DocumentIdentity)>) -> ConnectorDocumentVersion {
        ConnectorDocumentVersion::try_new(
            "novarocks.mv",
            "definition",
            ConnectorDocumentFormat::try_new("novarocks.mv", "definition", 1).unwrap(),
            refs,
            Bytes::from_static(b"abc"),
        )
        .unwrap()
    }
    #[test]
    fn identity_matches_independent_length_prefixed_golden() {
        assert_eq!(
            version(vec![]).identity().to_hex(),
            "b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e"
        );
        assert_eq!(
            DocumentIdentity::parse_hex(
                "b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e"
            )
            .unwrap(),
            version(vec![]).identity()
        );
    }
    #[test]
    fn identity_covers_format_references_names_and_content() {
        let base = version(vec![]);
        let reference = version(vec![(
            "definition".into(),
            DocumentIdentity::from_bytes([1; 32]),
        )]);
        assert_ne!(base.identity(), reference.identity());
        let make = |owner, name, format, content| {
            ConnectorDocumentVersion::try_new(owner, name, format, vec![], content)
                .unwrap()
                .identity()
        };
        assert_ne!(
            base.identity(),
            make(
                "another",
                "definition",
                base.format().clone(),
                base.content().clone()
            )
        );
        assert_ne!(
            base.identity(),
            make(
                "novarocks.mv",
                "another",
                base.format().clone(),
                base.content().clone()
            )
        );
        assert_ne!(
            base.identity(),
            make(
                "novarocks.mv",
                "definition",
                ConnectorDocumentFormat::try_new("novarocks.mv", "definition", 2).unwrap(),
                base.content().clone()
            )
        );
        assert_ne!(
            base.identity(),
            make(
                "novarocks.mv",
                "definition",
                base.format().clone(),
                Bytes::from_static(b"abcd")
            )
        );
    }
    #[test]
    fn references_are_sorted_and_relationships_are_unique() {
        let a = ("a".into(), DocumentIdentity::from_bytes([1; 32]));
        let b = ("b".into(), DocumentIdentity::from_bytes([2; 32]));
        assert_eq!(
            version(vec![a.clone(), b.clone()]),
            version(vec![b, a.clone()])
        );
        assert!(
            ConnectorDocumentVersion::try_new(
                "novarocks.mv",
                "definition",
                version(vec![]).format().clone(),
                vec![a.clone(), a],
                Bytes::new()
            )
            .is_err()
        );
    }
    #[test]
    fn key_tokens_follow_the_frozen_grammar() {
        for valid in ["a", "0", "novarocks.mv", "a_b-c.d"] {
            validate_document_token(valid).unwrap();
        }
        for invalid in ["", "A", "a~b", "a/b", "a b", "-a", "é"] {
            assert!(validate_document_token(invalid).is_err());
        }
        assert!(validate_document_token(&"a".repeat(65)).is_err());
        assert!(DocumentIdentity::parse_hex(&"A".repeat(64)).is_err());
    }
    #[test]
    fn slot_writer_and_marker_binding_are_integrity_facts() {
        let value = ConnectorSlotValue {
            format: version(vec![]).format().clone(),
            content: Bytes::from_static(b"value"),
        };
        let name = ConnectorSlotName::try_new("novarocks.mv", "configuration").unwrap();
        assert_ne!(value.digest(&name, None), value.digest(&name, Some(1)));
        assert_ne!(value.digest(&name, Some(1)), value.digest(&name, Some(2)));
        let marker = ConnectorMarkerValue {
            format: value.format.clone(),
            content: value.content.clone(),
        };
        let key = ConnectorMarkerKey {
            owner: name.owner,
            name: name.name,
            binding: "first".into(),
        };
        let mut other = key.clone();
        other.binding = "second".into();
        assert_ne!(marker.digest(&key), marker.digest(&other));
    }
    #[test]
    fn slot_change_accepts_same_value_and_has_no_caller_writer() {
        let mut change = KeyedSlotChange::default();
        assert!(change.validate().is_err());
        change.slots.insert(
            ConnectorSlotName::try_new("novarocks.mv", "configuration").unwrap(),
            ConnectorSlotValue {
                format: version(vec![]).format().clone(),
                content: Bytes::from_static(b"same"),
            },
        );
        change.validate().unwrap();
        change.clone().validate().unwrap();
        assert!(KeyedMarkerWrite::default().validate().is_err());
    }
    #[test]
    fn empty_snapshot_totals_must_be_known() {
        assert!(!SnapshotFileTotals::default().is_empty());
        assert!(
            !SnapshotFileTotals {
                data_files: Some(0),
                delete_files: None
            }
            .is_empty()
        );
        assert!(
            SnapshotFileTotals {
                data_files: Some(0),
                delete_files: Some(0)
            }
            .is_empty()
        );
    }

    #[test]
    fn invalid_keyed_read_delegates_the_actual_connector_fact() {
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        let connector = ConnectorError::compile_interruption(
            novarocks_scalar_types::CompileControlError::Cancelled,
        );
        let original = std::error::Error::source(&connector)
            .and_then(|source| source.downcast_ref::<SharedFailureCause>())
            .unwrap()
            .clone();
        let expected = connector.failure_fact();
        let keyed = KeyedDocumentReadError::Invalid(connector);
        assert_eq!(keyed.failure_fact(), expected);
        let actual = std::error::Error::source(&keyed)
            .unwrap()
            .downcast_ref::<ConnectorError>()
            .unwrap();
        assert_eq!(
            std::error::Error::source(actual)
                .and_then(|source| source.downcast_ref::<SharedFailureCause>()),
            Some(&original),
        );
        assert_eq!(actual.failure_fact(), original.failure_fact());
    }

    #[test]
    fn legacy_keyed_format_authors_its_own_unsupported_metadata_fact() {
        use novarocks_failure_types::{
            FailureClass, FailureProjection, SharedFailureCause, domain,
        };
        let legacy = KeyedDocumentReadError::LegacyFormat {
            key: "original-legacy-key".into(),
        };
        let fact = legacy.failure_fact();
        assert_eq!(fact.class(), FailureClass::Unsupported);
        assert_eq!(fact.reason().domain(), domain::METADATA.get());
        assert_eq!(fact.reason().code(), LEGACY_KEYED_DOCUMENT_FORMAT.get());
        let cause = SharedFailureCause::new(legacy.clone());
        assert_eq!(cause.failure_fact(), fact);
        assert_eq!(
            cause.downcast_ref::<KeyedDocumentReadError>(),
            Some(&legacy)
        );
        assert_eq!(cause.clone(), cause);
        assert!(cause.detail().contains("original-legacy-key"));
        assert!(cause.downcast_ref::<ConnectorError>().is_none());
    }
}
