// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::BTreeSet;

use bytes::Bytes;
use novarocks_connector_api::connector::{DocumentIdentity, is_aggregate_state_table_name};
use novarocks_connector_types::{
    ConnectorMutationOperationId, IcebergSourcePrimitive, IcebergSourceTypeNode, ProviderSourceType,
};
use novarocks_functions::AggregateStateFormatIdentity;
use prost::Message;
use uuid::Uuid;

use super::{
    EncodedDocument, PersistenceCodecError, PublicationInput, decode_persistent_aggregate,
    encode_message, encode_persistent_aggregate, proto, required, wire,
};
use crate::persistence::{
    aggregate_state::{
        AGGREGATE_GROUP_HASH_SEED, AggregateStateBinding, AggregateStateCall,
        AggregateStateComponent, AggregateStateEncoding, AggregateStateField,
        AggregateStateGeneration, AggregateStateGroupKey, AggregateStateHash, AggregateStateLayout,
        AggregateStateLayoutReference, AggregateStateRecord, AggregateStateRelation,
        AggregateStateUpdate, LAYOUT_FORMAT_VERSION,
    },
    exact_revision::restore_exact_query_revision,
    identity::{DocumentRevision, NativeDataVersion, ObjectIdentity},
};

const STATE_RECORD_FORMAT_VERSION: u32 = 1;
const VIEW_STATE_RECORD_FORMAT_VERSION: u32 = 3;

pub(super) fn encode_binding(value: &AggregateStateBinding) -> proto::AggregateStateBinding {
    proto::AggregateStateBinding {
        table_name: Some(value.table_name.clone()),
        table_uuid: Some(value.table_uuid.as_bytes().to_vec()),
        storage_uuid: Some(value.storage_uuid.as_bytes().to_vec()),
        layout: Some(encode_reference(value.layout)),
    }
}

pub(super) fn decode_binding(
    value: proto::AggregateStateBinding,
) -> Result<AggregateStateBinding, PersistenceCodecError> {
    let value = AggregateStateBinding {
        table_name: required(value.table_name, "binding.aggregate_state.table_name")?,
        table_uuid: Uuid::from_bytes(fixed(
            value.table_uuid,
            "binding.aggregate_state.table_uuid",
        )?),
        storage_uuid: Uuid::from_bytes(fixed(
            value.storage_uuid,
            "binding.aggregate_state.storage_uuid",
        )?),
        layout: decode_reference(required(value.layout, "binding.aggregate_state.layout")?)?,
    };
    validate_binding(&value)?;
    Ok(value)
}

pub(super) fn validate_binding(value: &AggregateStateBinding) -> Result<(), PersistenceCodecError> {
    if !is_aggregate_state_table_name(&value.table_name)
        || value.table_name.contains('\0')
        || value.table_uuid.is_nil()
        || value.storage_uuid.is_nil()
        || value.table_uuid == value.storage_uuid
    {
        return malformed("invalid aggregate state table identity");
    }
    validate_reference(value.layout)
}

fn encode_reference(value: AggregateStateLayoutReference) -> proto::AggregateStateLayoutReference {
    proto::AggregateStateLayoutReference {
        revision: Some(value.revision.to_bytes().to_vec()),
        digest: Some(value.digest.as_bytes().to_vec()),
    }
}

fn decode_reference(
    value: proto::AggregateStateLayoutReference,
) -> Result<AggregateStateLayoutReference, PersistenceCodecError> {
    let reference = AggregateStateLayoutReference {
        revision: DocumentIdentity::from_bytes(fixed(value.revision, "aggregate_layout.revision")?),
        digest: DocumentRevision::try_from_bytes(&required(
            value.digest,
            "aggregate_layout.digest",
        )?)?,
    };
    validate_reference(reference)?;
    Ok(reference)
}

fn validate_reference(value: AggregateStateLayoutReference) -> Result<(), PersistenceCodecError> {
    if value.revision.to_bytes() == [0; 32] || *value.digest.as_bytes() == [0; 32] {
        return malformed("aggregate state layout reference lacks a revision or digest");
    }
    Ok(())
}

pub fn encode_aggregate_state_layout(
    value: &AggregateStateLayout,
) -> Result<EncodedDocument, PersistenceCodecError> {
    validate_layout(value)?;
    encode_message(proto::AggregateStateLayout {
        format_version: Some(LAYOUT_FORMAT_VERSION),
        hash: Some(encode_hash(value.hash)),
        relation_id_field: Some(value.relation_id_field),
        group_hash_field: Some(value.group_hash_field),
        relations: value.relations.iter().map(encode_relation).collect(),
    })
}

pub(crate) fn preflight_aggregate_state_layout(bytes: &[u8]) -> Result<(), PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::AggregateStateLayout)
}

pub fn decode_aggregate_state_layout(
    bytes: &[u8],
) -> Result<AggregateStateLayout, PersistenceCodecError> {
    preflight_aggregate_state_layout(bytes)?;
    let dto = proto::AggregateStateLayout::decode(bytes)
        .map_err(PersistenceCodecError::ProtobufDecode)?;
    require_format(
        dto.format_version,
        LAYOUT_FORMAT_VERSION,
        "aggregate state layout",
    )?;
    let value = AggregateStateLayout {
        hash: decode_hash(required(dto.hash, "aggregate_layout.hash")?)?,
        relation_id_field: required(dto.relation_id_field, "aggregate_layout.relation_id_field")?,
        group_hash_field: required(dto.group_hash_field, "aggregate_layout.group_hash_field")?,
        relations: dto
            .relations
            .into_iter()
            .map(decode_relation)
            .collect::<Result<_, _>>()?,
    };
    if encode_aggregate_state_layout(&value)?.as_bytes() != bytes {
        return malformed("non-canonical aggregate state layout");
    }
    Ok(value)
}

fn encode_hash(value: AggregateStateHash) -> proto::AggregateStateHash {
    proto::AggregateStateHash {
        algorithm: Some(match value {
            AggregateStateHash::ExchangeV1 => 1,
            AggregateStateHash::ExchangeV2 => 2,
        }),
        seed: Some(AGGREGATE_GROUP_HASH_SEED.to_be_bytes().to_vec()),
        // Raw two's complement BIGINT bits, before any Iceberg bucket mapping.
        bigint_mapping: Some(1),
    }
}

fn decode_hash(
    value: proto::AggregateStateHash,
) -> Result<AggregateStateHash, PersistenceCodecError> {
    if u64::from_be_bytes(fixed(value.seed, "aggregate_layout.hash.seed")?)
        != AGGREGATE_GROUP_HASH_SEED
        || required(value.bigint_mapping, "aggregate_layout.hash.bigint_mapping")? != 1
    {
        return malformed("unknown aggregate state hash seed or BIGINT mapping");
    }
    match required(value.algorithm, "aggregate_layout.hash.algorithm")? {
        1 => Ok(AggregateStateHash::ExchangeV1),
        2 => Ok(AggregateStateHash::ExchangeV2),
        _ => malformed("unknown aggregate state hash algorithm"),
    }
}

fn encode_relation(value: &AggregateStateRelation) -> proto::AggregateStateRelation {
    proto::AggregateStateRelation {
        relation_id: Some(value.relation_id),
        group_keys: value
            .group_keys
            .iter()
            .map(|key| proto::AggregateStateGroupKey {
                expression_identity: Some(key.expression_identity.to_vec()),
                field: Some(encode_field(&key.field)),
            })
            .collect(),
        calls: value
            .calls
            .iter()
            .map(|call| proto::AggregateStateCall {
                binding_signature: Some(call.binding_signature.to_vec()),
                contract: Some(encode_persistent_aggregate(&call.contract)),
                components: call.components.iter().map(encode_component).collect(),
                maintenance_format: Some(call.maintenance_format.as_str().into()),
            })
            .collect(),
        row_count_field: Some(value.row_count_field),
    }
}

fn decode_relation(
    value: proto::AggregateStateRelation,
) -> Result<AggregateStateRelation, PersistenceCodecError> {
    Ok(AggregateStateRelation {
        relation_id: required(value.relation_id, "aggregate_layout.relation_id")?,
        group_keys: value
            .group_keys
            .into_iter()
            .map(|key| {
                Ok(AggregateStateGroupKey {
                    expression_identity: Bytes::from(required(
                        key.expression_identity,
                        "aggregate_layout.group_key.expression",
                    )?),
                    field: decode_field(required(key.field, "aggregate_layout.group_key.field")?)?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        calls: value
            .calls
            .into_iter()
            .map(|call| {
                Ok(AggregateStateCall {
                    binding_signature: Bytes::from(required(
                        call.binding_signature,
                        "aggregate_layout.call.binding_signature",
                    )?),
                    contract: decode_persistent_aggregate(required(
                        call.contract,
                        "aggregate_layout.call.contract",
                    )?)?,
                    components: call
                        .components
                        .into_iter()
                        .map(decode_component)
                        .collect::<Result<_, _>>()?,
                    maintenance_format: AggregateStateFormatIdentity::try_new(required(
                        call.maintenance_format,
                        "aggregate_layout.call.maintenance_format",
                    )?)
                    .map_err(|cause| PersistenceCodecError::MalformedWire(cause.to_string()))?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        row_count_field: required(value.row_count_field, "aggregate_layout.row_count_field")?,
    })
}

fn encode_field(value: &AggregateStateField) -> proto::AggregateStateField {
    proto::AggregateStateField {
        field_id: Some(value.field_id),
        logical_type_identity: Some(value.logical_type_identity.to_vec()),
        storage_type: Some(value.storage_type.canonical_bytes()),
        nullable: Some(value.nullable),
    }
}

fn decode_field(
    value: proto::AggregateStateField,
) -> Result<AggregateStateField, PersistenceCodecError> {
    let storage = required(value.storage_type, "aggregate_layout.field.storage_type")?;
    Ok(AggregateStateField {
        field_id: required(value.field_id, "aggregate_layout.field.field_id")?,
        logical_type_identity: Bytes::from(required(
            value.logical_type_identity,
            "aggregate_layout.field.logical_type",
        )?),
        storage_type: ProviderSourceType::from_canonical_bytes(&storage)
            .map_err(|cause| PersistenceCodecError::MalformedWire(cause.to_string()))?,
        nullable: required(value.nullable, "aggregate_layout.field.nullable")?,
    })
}

fn encode_component(value: &AggregateStateComponent) -> proto::AggregateStateComponent {
    let (encoding, precision, scale, sketch_hash_identity) = match value.encoding {
        AggregateStateEncoding::IcebergValueV1 => (1, None, None, None),
        AggregateStateEncoding::WideSumI128V1 => (2, None, None, None),
        AggregateStateEncoding::WideSumI256V1 { scale } => {
            (3, Some(76), Some(i32::from(scale)), None)
        }
        AggregateStateEncoding::Sketch {
            precision,
            hash_identity,
        } => (
            4,
            Some(u32::from(precision)),
            None,
            Some(hash_identity.into()),
        ),
    };
    proto::AggregateStateComponent {
        field: Some(encode_field(&value.field)),
        encoding: Some(encoding),
        precision,
        scale,
        sketch_hash_identity,
    }
}

fn decode_component(
    value: proto::AggregateStateComponent,
) -> Result<AggregateStateComponent, PersistenceCodecError> {
    let encoding = match (
        required(value.encoding, "aggregate_layout.component.encoding")?,
        value.precision,
        value.scale,
        value.sketch_hash_identity.as_deref(),
    ) {
        (1, None, None, None) => AggregateStateEncoding::IcebergValueV1,
        (2, None, None, None) => AggregateStateEncoding::WideSumI128V1,
        (3, Some(76), Some(scale), None) => AggregateStateEncoding::WideSumI256V1 {
            scale: i8::try_from(scale).map_err(|_| {
                PersistenceCodecError::MalformedWire("wide sum scale exceeds i8".into())
            })?,
        },
        (4, Some(precision), None, Some(hash_identity)) => {
            let precision = u8::try_from(precision).map_err(|_| {
                PersistenceCodecError::MalformedWire("sketch precision exceeds u8".into())
            })?;
            AggregateStateEncoding::restore_sketch(precision, hash_identity).ok_or_else(|| {
                PersistenceCodecError::MalformedWire(
                    "unknown aggregate state sketch identity or precision".into(),
                )
            })?
        }
        _ => return malformed("invalid aggregate state component encoding or parameters"),
    };
    Ok(AggregateStateComponent {
        field: decode_field(required(value.field, "aggregate_layout.component.field")?)?,
        encoding,
    })
}

fn validate_layout(layout: &AggregateStateLayout) -> Result<(), PersistenceCodecError> {
    // Version 1 serves one relation of per-group state.
    let [relation] = layout.relations.as_slice() else {
        return malformed("aggregate state layout v1 requires one group state relation");
    };
    if relation.group_keys.is_empty() && layout.hash != AggregateStateHash::ExchangeV1 {
        return malformed("global aggregate state requires the empty tuple hash contract");
    }
    let mut fields = BTreeSet::new();
    for id in [
        layout.relation_id_field,
        layout.group_hash_field,
        relation.row_count_field,
    ] {
        insert_field(&mut fields, id)?;
    }
    for key in &relation.group_keys {
        if key.expression_identity.is_empty() {
            return malformed("aggregate state group key lacks its expression identity");
        }
        validate_field(&mut fields, &key.field)?;
    }
    for call in &relation.calls {
        if call.binding_signature.is_empty() || call.components.is_empty() {
            return malformed("aggregate state call lacks its exact binding or state");
        }
        for component in &call.components {
            validate_field(&mut fields, &component.field)?;
            let ProviderSourceType::Iceberg(storage) = &component.field.storage_type;
            match component.encoding {
                AggregateStateEncoding::IcebergValueV1 => {}
                AggregateStateEncoding::WideSumI128V1
                    if matches!(
                        storage.nodes(),
                        [IcebergSourceTypeNode::Primitive(
                            IcebergSourcePrimitive::Fixed(16)
                        )]
                    ) => {}
                AggregateStateEncoding::WideSumI256V1 { scale }
                    if scale <= 76
                        && matches!(
                            storage.nodes(),
                            [IcebergSourceTypeNode::Primitive(
                                IcebergSourcePrimitive::Fixed(32)
                            )]
                        ) => {}
                AggregateStateEncoding::Sketch {
                    precision,
                    hash_identity,
                } if AggregateStateEncoding::restore_sketch(precision, hash_identity).is_some()
                    && (hash_identity != "trino-xxhash64-type-recipe-v2"
                        || !component.field.nullable)
                    && matches!(
                        storage.nodes(),
                        [IcebergSourceTypeNode::Primitive(
                            IcebergSourcePrimitive::Binary
                        )]
                    ) => {}
                _ => {
                    return malformed(
                        "aggregate state encoding is incompatible with its declared type or precision",
                    );
                }
            }
        }
    }
    Ok(())
}

fn validate_field(
    fields: &mut BTreeSet<i32>,
    field: &AggregateStateField,
) -> Result<(), PersistenceCodecError> {
    if field.logical_type_identity.is_empty() {
        return malformed("aggregate state field lacks its logical type identity");
    }
    insert_field(fields, field.field_id)
}

fn insert_field(fields: &mut BTreeSet<i32>, id: i32) -> Result<(), PersistenceCodecError> {
    if id <= 0 || !fields.insert(id) {
        return malformed("aggregate state has an invalid or repeated Iceberg field ID");
    }
    Ok(())
}

pub fn encode_aggregate_state_payload(
    value: &AggregateStateRecord,
) -> Result<EncodedDocument, PersistenceCodecError> {
    validate_record(value)?;
    let (format_version, reset_operation_id) = match value.generation {
        AggregateStateGeneration::DefinitionDocument => (STATE_RECORD_FORMAT_VERSION, None),
        AggregateStateGeneration::PublicView { reset_operation_id } => (
            VIEW_STATE_RECORD_FORMAT_VERSION,
            reset_operation_id.map(|operation| operation.to_vec()),
        ),
    };
    encode_message(proto::AggregateStateRecord {
        format_version: Some(format_version),
        operation: Some(value.operation.to_bytes().to_vec()),
        update: Some(match value.update {
            AggregateStateUpdate::Incremental => 1,
            AggregateStateUpdate::Complete => 2,
        }),
        binding: Some(value.binding.to_bytes().to_vec()),
        layout: Some(encode_reference(value.layout)),
        from: value.from.as_deref().map(encode_endpoints),
        to: Some(encode_endpoints(&value.to)),
        reset_operation_id,
        view_version_id: value.view_version_id,
    })
}

pub fn decode_aggregate_state_payload(
    bytes: &[u8],
) -> Result<AggregateStateRecord, PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::AggregateStateRecord)?;
    let dto = proto::AggregateStateRecord::decode(bytes)
        .map_err(PersistenceCodecError::ProtobufDecode)?;
    let version = required(dto.format_version, "aggregate_state.format_version")?;
    let generation = match (version, dto.reset_operation_id) {
        (STATE_RECORD_FORMAT_VERSION, None) => AggregateStateGeneration::DefinitionDocument,
        (STATE_RECORD_FORMAT_VERSION, Some(_)) => {
            return malformed("a retired state record cannot carry a reset operation");
        }
        (VIEW_STATE_RECORD_FORMAT_VERSION, value) => AggregateStateGeneration::PublicView {
            reset_operation_id: value
                .map(|value| fixed(Some(value), "aggregate_state.reset_operation_id"))
                .transpose()?,
        },
        (version, _) => {
            return Err(PersistenceCodecError::UnknownFormatVersion {
                document: "aggregate state record",
                version,
            });
        }
    };
    let update = match required(dto.update, "aggregate_state.update")? {
        1 => AggregateStateUpdate::Incremental,
        2 => AggregateStateUpdate::Complete,
        _ => return malformed("unknown aggregate state update"),
    };
    let record = AggregateStateRecord {
        generation,
        view_version_id: dto.view_version_id,
        operation: ConnectorMutationOperationId::from_bytes(fixed(
            dto.operation,
            "aggregate_state.operation",
        )?),
        update,
        binding: DocumentIdentity::from_bytes(fixed(dto.binding, "aggregate_state.binding")?),
        layout: decode_reference(required(dto.layout, "aggregate_state.layout")?)?,
        from: dto.from.map(decode_endpoints).transpose()?,
        to: decode_endpoints(required(dto.to, "aggregate_state.to")?)?,
    };
    if encode_aggregate_state_payload(&record)?.as_bytes() != bytes {
        return malformed("non-canonical aggregate state record");
    }
    Ok(record)
}

fn encode_endpoints(inputs: &[PublicationInput]) -> proto::AggregateStateEndpoints {
    proto::AggregateStateEndpoints {
        occurrence: inputs
            .iter()
            .map(|input| proto::AggregateStateEndpoint {
                occurrence_id: Some(input.relation_occurrence_id),
                object_id: Some(input.object_id.as_bytes().to_vec()),
                native_data_version: Some(input.native_data_version.as_bytes().to_vec()),
            })
            .collect(),
    }
}

fn decode_endpoints(
    endpoints: proto::AggregateStateEndpoints,
) -> Result<Vec<PublicationInput>, PersistenceCodecError> {
    endpoints
        .occurrence
        .into_iter()
        .map(|input| {
            Ok(PublicationInput {
                relation_occurrence_id: required(
                    input.occurrence_id,
                    "aggregate_state.endpoint.occurrence_id",
                )?,
                object_id: ObjectIdentity::try_new(required(
                    input.object_id,
                    "aggregate_state.endpoint.object_id",
                )?)?,
                native_data_version: NativeDataVersion::try_new(required(
                    input.native_data_version,
                    "aggregate_state.endpoint.version",
                )?)?,
            })
        })
        .collect()
}

fn validate_record(value: &AggregateStateRecord) -> Result<(), PersistenceCodecError> {
    if value.operation.to_bytes() == [0; 16] || value.binding.to_bytes() == [0; 32] {
        return malformed("aggregate state record lacks its operation or binding identity");
    }
    match (value.generation, value.view_version_id) {
        (AggregateStateGeneration::DefinitionDocument, None) => {}
        (AggregateStateGeneration::PublicView { .. }, Some(version)) if version > 0 => {}
        _ => return malformed("aggregate state record lacks its exact view calculation version"),
    }
    validate_reference(value.layout)?;
    validate_endpoints(&value.to)?;
    if let Some(from) = &value.from {
        validate_endpoints(from)?;
    }
    if value.update == AggregateStateUpdate::Incremental
        && !value.from.as_ref().is_some_and(|from| {
            from.len() == value.to.len()
                && from.iter().zip(&value.to).all(|(old, new)| {
                    old.relation_occurrence_id == new.relation_occurrence_id
                        && old.object_id == new.object_id
                })
        })
    {
        return malformed("incremental aggregate state requires matching From and To occurrences");
    }
    Ok(())
}

fn validate_endpoints(inputs: &[PublicationInput]) -> Result<(), PersistenceCodecError> {
    if inputs.is_empty() || inputs.len() > u16::MAX as usize {
        return malformed("aggregate endpoint vector violates binding occurrence count");
    }
    let mut occurrences = BTreeSet::new();
    for input in inputs {
        if !occurrences.insert(input.relation_occurrence_id) {
            return malformed("duplicate aggregate state occurrence");
        }
        restore_exact_query_revision(&input.object_id, &input.native_data_version)
            .map_err(|cause| PersistenceCodecError::MalformedWire(cause.to_string()))?;
    }
    Ok(())
}

fn fixed<const N: usize>(
    value: Option<Vec<u8>>,
    subject: &'static str,
) -> Result<[u8; N], PersistenceCodecError> {
    required(value, subject)?
        .try_into()
        .map_err(|_| PersistenceCodecError::MalformedWire(format!("invalid length for {subject}")))
}

fn require_format(
    version: Option<u32>,
    expected: u32,
    document: &'static str,
) -> Result<(), PersistenceCodecError> {
    let version = required(version, "aggregate_state.format_version")?;
    if version != expected {
        return Err(PersistenceCodecError::UnknownFormatVersion { document, version });
    }
    Ok(())
}

fn malformed<T>(message: &str) -> Result<T, PersistenceCodecError> {
    Err(PersistenceCodecError::MalformedWire(message.into()))
}
