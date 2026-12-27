// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Persistent aggregate state in a private Iceberg table.

use std::collections::BTreeMap;

use bytes::Bytes;
pub(crate) use novarocks_connector_api::connector::AGGREGATE_STATE_LAYOUT_NAME as LAYOUT_NAME;
pub use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_RECORD_NAME,
};
use novarocks_connector_api::connector::{
    ConnectorDocumentVersion, ConnectorSnapshotRecord, DocumentIdentity, KeyedDocumentView,
    KeyedPublication,
};
use novarocks_connector_types::ConnectorDocumentFormat;
use novarocks_connector_types::{
    ConnectorMutationOperationId, ConnectorSourceType, ConnectorTableIdentity,
    ConnectorTableObjectId,
};
pub use novarocks_functions::AggregateMaintenanceEncoding as AggregateStateEncoding;
use novarocks_functions::{AggregateStateFormatIdentity, PersistentAggregateContract};
use novarocks_scalar_types::{FunctionValueType, PartitionHashAlgorithm};
use uuid::Uuid;

use super::codec::{
    BindingDocument, PublicationInput, decode_aggregate_state_layout,
    decode_aggregate_state_payload, encode_aggregate_state_layout, encode_aggregate_state_payload,
};
use super::documents::MvDocumentError;
use super::identity::DocumentRevision;

pub const AGGREGATE_STATE_LAYOUT_ROOT: &str = AGGREGATE_STATE_DOCUMENT_OWNER;
pub(crate) const BINDING_LAYOUT_REFERENCE: &str = "aggregate-layout";
pub(crate) const LAYOUT_FORMAT_VERSION: u32 = 1;
pub const AGGREGATE_GROUP_HASH_SEED: u64 = 0xcbf2_9ce4_8422_2325;

/// The UUIDs bind the private table and its owning result table in the same
/// catalog and namespace as S. The layout reference is independent of a
/// particular physical partition spec.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateBinding {
    pub table_name: String,
    pub table_uuid: Uuid,
    pub storage_uuid: Uuid,
    /// Absent while maintenance is suspended. The private table still belongs to S.
    pub layout: Option<AggregateStateLayoutReference>,
}

impl AggregateStateBinding {
    pub fn state_table(&self, storage: &ConnectorTableIdentity) -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            catalog_name: storage.catalog_name.clone(),
            namespace: storage.namespace.clone(),
            table: self.table_name.as_str().into(),
        }
    }

    pub fn matches_state_table(
        &self,
        storage: &ConnectorTableIdentity,
        observed_table: &ConnectorTableIdentity,
        observed_object: &ConnectorTableObjectId,
        observed_storage_owner: &ConnectorTableObjectId,
    ) -> bool {
        self.state_table(storage) == *observed_table
            && object_uuid(observed_object.as_bytes()) == Some(self.table_uuid)
            && self.matches_storage_object(observed_storage_owner.as_bytes())
    }

    pub(super) fn matches_storage_object(&self, object: &[u8]) -> bool {
        object_uuid(object) == Some(self.storage_uuid)
    }
}

fn object_uuid(object: &[u8]) -> Option<Uuid> {
    Uuid::parse_str(std::str::from_utf8(object).ok()?).ok()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AggregateStateLayoutReference {
    pub revision: DocumentIdentity,
    pub digest: DocumentRevision,
}

impl AggregateStateLayoutReference {
    pub fn from_version(version: &ConnectorDocumentVersion) -> Result<Self, MvDocumentError> {
        validate_layout_envelope(version)?;
        Ok(Self {
            revision: version.identity(),
            digest: DocumentRevision::from_canonical_bytes(version.content()),
        })
    }

    pub fn decode(
        self,
        version: &ConnectorDocumentVersion,
    ) -> Result<AggregateStateLayout, MvDocumentError> {
        if Self::from_version(version)? != self {
            return contract("aggregate state layout differs from its revision or digest");
        }
        Ok(decode_aggregate_state_layout(version.content())?)
    }
}

/// Grouping equivalence, ordered tuple combination, and the raw pre-modulo
/// 64-bit result use the frozen ordinary exchange definitions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateStateHash {
    ExchangeV1,
    ExchangeV2,
}

impl AggregateStateHash {
    pub fn for_grouping_keys(keys: &[FunctionValueType]) -> Result<Self, MvDocumentError> {
        let algorithm = PartitionHashAlgorithm::for_grouping_keys(
            keys.iter().map(FunctionValueType::data_type),
        );
        if keys
            .iter()
            .any(|key| !algorithm.supports_partition_value_type(key))
        {
            return contract("aggregate state hash cannot encode a bound grouping type");
        }
        Self::from_algorithm(algorithm)
    }

    pub fn from_algorithm(algorithm: PartitionHashAlgorithm) -> Result<Self, MvDocumentError> {
        match algorithm {
            PartitionHashAlgorithm::ExchangeV1 => Ok(Self::ExchangeV1),
            PartitionHashAlgorithm::ExchangeV2 => Ok(Self::ExchangeV2),
            _ => contract("aggregate state requires an ordinary grouping hash"),
        }
    }

    pub const fn algorithm(self) -> PartitionHashAlgorithm {
        match self {
            Self::ExchangeV1 => PartitionHashAlgorithm::ExchangeV1,
            Self::ExchangeV2 => PartitionHashAlgorithm::ExchangeV2,
        }
    }

    /// A global group has no key components. A one-column NULL key still
    /// uses the original type and one ordinary exchange hash component.
    pub const fn empty_tuple(self) -> i64 {
        self.as_bigint(AGGREGATE_GROUP_HASH_SEED)
    }

    pub const fn as_bigint(self, hash: u64) -> i64 {
        i64::from_be_bytes(hash.to_be_bytes())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateLayout {
    pub hash: AggregateStateHash,
    pub relation_id_field: i32,
    pub group_hash_field: i32,
    pub relations: Vec<AggregateStateRelation>,
}

impl AggregateStateLayout {
    /// Physical columns can be reused when the SQL grouping expression or
    /// argument binding changes without changing its representation.
    pub fn same_physical_layout(&self, other: &Self) -> bool {
        self.relation_id_field == other.relation_id_field
            && self.group_hash_field == other.group_hash_field
            && self.relations.len() == other.relations.len()
            && self.relations.iter().zip(&other.relations).all(|(a, b)| {
                a.row_count_field == b.row_count_field
                    && a.group_keys
                        .iter()
                        .map(|k| &k.field)
                        .eq(b.group_keys.iter().map(|k| &k.field))
                    && a.calls
                        .iter()
                        .flat_map(|c| &c.components)
                        .map(|c| &c.field)
                        .eq(b.calls.iter().flat_map(|c| &c.components).map(|c| &c.field))
            })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateRelation {
    pub relation_id: u32,
    /// In the original grouping expression order, including non-output keys.
    pub group_keys: Vec<AggregateStateGroupKey>,
    /// In the original bound call order.
    pub calls: Vec<AggregateStateCall>,
    pub row_count_field: i32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateGroupKey {
    pub expression_identity: Bytes,
    pub field: AggregateStateField,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateField {
    pub field_id: i32,
    pub logical_type_identity: Bytes,
    pub storage_type: ConnectorSourceType,
    pub nullable: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateCall {
    pub binding_signature: Bytes,
    /// The exact selected ordinary call, including its own exchange format.
    pub contract: PersistentAggregateContract,
    pub maintenance_format: AggregateStateFormatIdentity,
    pub components: Vec<AggregateStateComponent>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateComponent {
    pub field: AggregateStateField,
    pub encoding: AggregateStateEncoding,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateStateUpdate {
    Incremental,
    Complete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AggregateStateGeneration {
    pub reset_operation_id: Option<[u8; 16]>,
}

impl AggregateStateGeneration {
    pub fn from_binding(binding: &BindingDocument) -> Result<Self, MvDocumentError> {
        let view = binding.view.as_ref().ok_or_else(|| {
            MvDocumentError::Contract("aggregate state requires a public view binding".into())
        })?;
        Ok(Self {
            reset_operation_id: view.reset_operation_id,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateStateRecord {
    pub generation: AggregateStateGeneration,
    pub view_version_id: i32,
    pub operation: ConnectorMutationOperationId,
    pub update: AggregateStateUpdate,
    pub binding: DocumentIdentity,
    pub layout: AggregateStateLayoutReference,
    /// Absent when the complete replacement has no proved previous basis.
    pub from: Option<Vec<PublicationInput>>,
    pub to: Vec<PublicationInput>,
}

impl AggregateStateRecord {
    /// Check the independently readable vector against the binding that
    /// authored it whenever that binding is also available.
    pub fn validate_against_binding(
        &self,
        binding_revision: DocumentIdentity,
        binding: &BindingDocument,
    ) -> Result<(), MvDocumentError> {
        if self.binding != binding_revision
            || self.generation != AggregateStateGeneration::from_binding(binding)?
            || binding.active_state_layout() != Some(self.layout)
        {
            return contract(
                "aggregate state update names a different binding, generation, or layout",
            );
        }
        super::codec::keyed::validate_publication_inputs(&self.to, binding)?;
        if self.update == AggregateStateUpdate::Incremental {
            let from = self.from.as_deref().ok_or_else(|| {
                MvDocumentError::Contract("incremental aggregate state lacks From".into())
            })?;
            super::codec::keyed::validate_publication_inputs(from, binding)?;
        }
        Ok(())
    }
}

pub fn build_aggregate_state_layout_version(
    layout: &AggregateStateLayout,
) -> Result<ConnectorDocumentVersion, MvDocumentError> {
    Ok(ConnectorDocumentVersion::try_new(
        AGGREGATE_STATE_DOCUMENT_OWNER,
        LAYOUT_NAME,
        layout_format()?,
        Vec::new(),
        Bytes::from(encode_aggregate_state_layout(layout)?.into_bytes()),
    )?)
}

/// The caller writes the same payload to the latest-state property in this
/// snapshot's commit. Historical snapshot records hold their layout as an
/// ordinary keyed reference; the named root independently holds the latest.
pub fn build_aggregate_state_publication(
    record: &AggregateStateRecord,
    layout: &ConnectorDocumentVersion,
) -> Result<KeyedPublication, MvDocumentError> {
    record.layout.decode(layout)?;
    Ok(KeyedPublication {
        records: vec![ConnectorSnapshotRecord {
            owner: AGGREGATE_STATE_DOCUMENT_OWNER.into(),
            name: AGGREGATE_STATE_RECORD_NAME.into(),
            binding: Some(record.layout.revision),
            payload: Bytes::from(encode_aggregate_state_payload(record)?.into_bytes()),
        }],
        versions: vec![layout.clone()],
        roots: BTreeMap::from([(AGGREGATE_STATE_LAYOUT_ROOT.into(), record.layout.revision)]),
    })
}

pub fn decode_aggregate_state_record(
    record: &ConnectorSnapshotRecord,
) -> Result<AggregateStateRecord, MvDocumentError> {
    if record.owner != AGGREGATE_STATE_DOCUMENT_OWNER || record.name != AGGREGATE_STATE_RECORD_NAME
    {
        return contract("snapshot record does not belong to aggregate state");
    }
    let value = decode_aggregate_state_payload(&record.payload)?;
    if Some(value.layout.revision) != record.binding {
        return contract("aggregate state record envelope differs from its payload layout");
    }
    Ok(value)
}

pub fn resolve_aggregate_state_layout(
    view: &KeyedDocumentView,
    reference: AggregateStateLayoutReference,
) -> Result<AggregateStateLayout, MvDocumentError> {
    let version = view.versions.get(&reference.revision).ok_or_else(|| {
        MvDocumentError::Contract("missing aggregate state layout document".into())
    })?;
    reference.decode(version)
}

pub fn decode_latest_aggregate_state(
    view: &KeyedDocumentView,
    latest: &ConnectorSnapshotRecord,
) -> Result<(AggregateStateRecord, AggregateStateLayout), MvDocumentError> {
    let record = decode_aggregate_state_record(latest)?;
    if !view
        .roots
        .get(AGGREGATE_STATE_LAYOUT_ROOT)
        .is_some_and(|root| !root.dangling && root.identity == record.layout.revision)
    {
        return contract("latest aggregate state differs from the layout root");
    }
    let layout = resolve_aggregate_state_layout(view, record.layout)?;
    Ok((record, layout))
}

fn layout_format() -> Result<ConnectorDocumentFormat, MvDocumentError> {
    Ok(ConnectorDocumentFormat::try_new(
        AGGREGATE_STATE_DOCUMENT_OWNER,
        LAYOUT_NAME,
        LAYOUT_FORMAT_VERSION,
    )?)
}

fn validate_layout_envelope(version: &ConnectorDocumentVersion) -> Result<(), MvDocumentError> {
    if version.owner() != AGGREGATE_STATE_DOCUMENT_OWNER
        || version.name() != LAYOUT_NAME
        || *version.format() != layout_format()?
        || !version.references().is_empty()
    {
        return contract("invalid aggregate state layout envelope");
    }
    Ok(())
}

fn contract<T>(message: &str) -> Result<T, MvDocumentError> {
    Err(MvDocumentError::Contract(message.into()))
}

#[cfg(test)]
mod tests;
